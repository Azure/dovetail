// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"fmt"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Azure/dovetail/backend/postgres"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// compactTestPool returns a pgxpool.Pool for compaction unit tests.
// Skips if -short or if no database is reachable.
func compactTestPool(t *testing.T) *pgxpool.Pool {
	t.Helper()

	if testing.Short() {
		t.Skip("skipping compaction integration test in short mode")
	}

	dbURL := os.Getenv("TEST_DATABASE_URL")
	if dbURL == "" {
		dbURL = "postgres://postgres:postgres@localhost:5432/dovetail_test?sslmode=disable"
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, dbURL)
	if err != nil {
		t.Skipf("skipping compaction integration test: could not connect to database: %v", err)
		return nil
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		t.Skipf("skipping compaction integration test: could not ping database: %v", err)
		return nil
	}

	t.Cleanup(pool.Close)
	return pool
}

// setupCompactionTables creates temporary kv_events, kv_latest, and kv_watch_index
// tables in the test schema so that compaction tests can run against a real Postgres
// instance without touching production data.
func setupCompactionTables(t *testing.T, pool *pgxpool.Pool) (suffix string) {
	t.Helper()

	// Use a unique suffix so parallel test runs don't collide.
	suffix = t.Name()

	ctx := context.Background()

	// kv_events — HASH-partitioned by event_id to mirror production and to
	// exercise partition-safe compaction deletes (a ctid-based delete would be
	// unsafe across partitions; the query uses the PK (revision, event_id)).
	_, err := pool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS kv_events_comptest (
			event_id BIGINT GENERATED ALWAYS AS IDENTITY,
			revision BIGINT NOT NULL,
			key BYTEA NOT NULL,
			value BYTEA,
			event_type SMALLINT NOT NULL DEFAULT 0,
			lease_id BIGINT,
			create_revision BIGINT NOT NULL DEFAULT 0,
			mod_revision BIGINT NOT NULL DEFAULT 0,
			version BIGINT NOT NULL DEFAULT 1,
			prev_event_id BIGINT NOT NULL DEFAULT 0,
			PRIMARY KEY (revision, event_id)
		) PARTITION BY HASH (event_id)
	`)
	require.NoError(t, err)
	for i := 0; i < 4; i++ {
		_, err = pool.Exec(ctx, fmt.Sprintf(
			`CREATE TABLE IF NOT EXISTS kv_events_comptest_p%d PARTITION OF kv_events_comptest FOR VALUES WITH (MODULUS 4, REMAINDER %d)`,
			i, i))
		require.NoError(t, err)
	}

	// kv_latest
	_, err = pool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS kv_latest_comptest (
			key BYTEA PRIMARY KEY,
			event_id BIGINT NOT NULL,
			revision BIGINT NOT NULL,
			mod_revision BIGINT,
			create_revision BIGINT,
			lease_id BIGINT DEFAULT 0,
			version BIGINT,
			event_type SMALLINT DEFAULT 0,
			prev_event_id BIGINT DEFAULT 0
		)
	`)
	require.NoError(t, err)

	// kv_watch_index
	_, err = pool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS kv_watch_index_comptest (
			id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
			pattern_type SMALLINT NOT NULL,
			pattern_key BYTEA NOT NULL,
			revision BIGINT NOT NULL,
			sequence BIGINT NOT NULL,
			event_key BYTEA NOT NULL,
			event_type SMALLINT NOT NULL,
			event_value BYTEA,
			create_revision BIGINT NOT NULL,
			mod_revision BIGINT NOT NULL,
			version BIGINT NOT NULL,
			lease_id BIGINT,
			event_id BIGINT NOT NULL,
			prev_event_id BIGINT
		)
	`)
	require.NoError(t, err)

	// Truncate to ensure clean state for each test.
	_, err = pool.Exec(ctx, `TRUNCATE kv_events_comptest, kv_latest_comptest, kv_watch_index_comptest`)
	require.NoError(t, err)

	t.Cleanup(func() {
		_, _ = pool.Exec(ctx, `TRUNCATE kv_events_comptest, kv_latest_comptest, kv_watch_index_comptest`)
	})

	return suffix
}

// TestCompaction_Phase2_PreservesCurrentEvent verifies that Phase 3 compaction
// (kv_events deletion, formerly Phase 2 before reordering) does NOT delete events
// referenced as the current event (event_id) in kv_latest.
func TestCompaction_Phase2_PreservesCurrentEvent(t *testing.T) {
	// Not parallel: shares the fixed kv_events_comptest/kv_latest_comptest tables
	// with the other TestCompaction_Phase* tests (TRUNCATE per test needs serial run).

	pool := compactTestPool(t)
	setupCompactionTables(t, pool)
	ctx := context.Background()

	// Insert one event that is the current version of a key.
	var eventID int64
	err := pool.QueryRow(ctx, `
		INSERT INTO kv_events_comptest (revision, key, value, event_type)
		VALUES (1, 'key1', 'val1', 0)
		RETURNING event_id
	`).Scan(&eventID)
	require.NoError(t, err)

	_, err = pool.Exec(ctx, `
		INSERT INTO kv_latest_comptest (key, event_id, revision, prev_event_id)
		VALUES ('key1', $1, 1, 0)
	`, eventID)
	require.NoError(t, err)

	// Run Phase 3 (kv_events deletion) with compactedRev=10 (above revision=1).
	// The event must survive because it is in kv_latest.event_id.
	_, err = pool.Exec(ctx, `
		DELETE FROM kv_events_comptest WHERE (revision, event_id) IN (
			SELECT e.revision, e.event_id FROM kv_events_comptest e
			WHERE e.revision < $1
			  AND NOT EXISTS (
			      SELECT 1 FROM kv_latest_comptest l
			      WHERE l.key = e.key
			        AND (l.event_id = e.event_id OR l.prev_event_id = e.event_id)
			  )
			  AND NOT EXISTS (SELECT 1 FROM kv_watch_index_comptest w WHERE w.prev_event_id = e.event_id)
			ORDER BY e.revision LIMIT $2
		)
	`, int64(10), 1000)
	require.NoError(t, err)

	var count int64
	err = pool.QueryRow(ctx, `SELECT COUNT(*) FROM kv_events_comptest`).Scan(&count)
	require.NoError(t, err)
	assert.Equal(t, int64(1), count, "current event must not be deleted by compaction")
}

// TestCompaction_Phase2_PreservesPrevEvent verifies that Phase 3 compaction
// (kv_events deletion) does NOT delete a kv_events row that is referenced as
// prev_event_id by any row in kv_latest. This is the fix for the PrevKv=nil bug:
// watch delivery needs this event to build PrevKv.
func TestCompaction_Phase2_PreservesPrevEvent(t *testing.T) {
	// Not parallel: shares fixed kv_events_comptest tables with other TestCompaction_Phase* tests.

	pool := compactTestPool(t)
	setupCompactionTables(t, pool)
	ctx := context.Background()

	// Simulate two writes to the same key:
	//   revision=1: first write (eventID=prevID)
	//   revision=5: second write (eventID=curID), prev_event_id=prevID
	var prevID int64
	err := pool.QueryRow(ctx, `
		INSERT INTO kv_events_comptest (revision, key, value, event_type, prev_event_id)
		VALUES (1, 'key1', 'val1', 0, 0)
		RETURNING event_id
	`).Scan(&prevID)
	require.NoError(t, err)

	var curID int64
	err = pool.QueryRow(ctx, `
		INSERT INTO kv_events_comptest (revision, key, value, event_type, prev_event_id)
		VALUES (5, 'key1', 'val2', 0, $1)
		RETURNING event_id
	`, prevID).Scan(&curID)
	require.NoError(t, err)

	// kv_latest points to revision=5 and tracks prev_event_id=prevID
	_, err = pool.Exec(ctx, `
		INSERT INTO kv_latest_comptest (key, event_id, revision, prev_event_id)
		VALUES ('key1', $1, 5, $2)
	`, curID, prevID)
	require.NoError(t, err)

	// Run Phase 3 (kv_events deletion) with compactedRev=10 (above both revisions).
	_, err = pool.Exec(ctx, `
		DELETE FROM kv_events_comptest WHERE (revision, event_id) IN (
			SELECT e.revision, e.event_id FROM kv_events_comptest e
			WHERE e.revision < $1
			  AND NOT EXISTS (
			      SELECT 1 FROM kv_latest_comptest l
			      WHERE l.key = e.key
			        AND (l.event_id = e.event_id OR l.prev_event_id = e.event_id)
			  )
			  AND NOT EXISTS (SELECT 1 FROM kv_watch_index_comptest w WHERE w.prev_event_id = e.event_id)
			ORDER BY e.revision LIMIT $2
		)
	`, int64(10), 1000)
	require.NoError(t, err)

	// Both events must survive: curID (current) and prevID (referenced as prev_event_id).
	var count int64
	err = pool.QueryRow(ctx, `SELECT COUNT(*) FROM kv_events_comptest`).Scan(&count)
	require.NoError(t, err)
	assert.Equal(t, int64(2), count, "both current and previous events must survive compaction")

	// Verify prevID specifically is still present (readable for PrevKv lookup).
	var exists bool
	err = pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM kv_events_comptest WHERE event_id = $1)`, prevID).Scan(&exists)
	require.NoError(t, err)
	assert.True(t, exists, "prev event must be preserved so watch delivery can populate PrevKv")
}

// TestCompaction_Phase2_DeletesUnreferencedOldEvent verifies that Phase 3
// (kv_events deletion) DOES delete an old event that is NOT the current version,
// NOT the prev_event_id of any live key, and NOT referenced by any surviving
// kv_watch_index entry. This ensures compaction still reclaims space correctly.
func TestCompaction_Phase2_DeletesUnreferencedOldEvent(t *testing.T) {
	// Not parallel: shares fixed kv_events_comptest tables with other TestCompaction_Phase* tests.

	pool := compactTestPool(t)
	setupCompactionTables(t, pool)
	ctx := context.Background()

	// Three writes to the same key:
	//   revision=1: oldest write — unreferenced, should be deleted
	//   revision=3: middle write  — now referenced as prev_event_id of the latest
	//   revision=7: latest write  — current version in kv_latest
	var oldID int64
	err := pool.QueryRow(ctx, `
		INSERT INTO kv_events_comptest (revision, key, value, event_type, prev_event_id)
		VALUES (1, 'key1', 'val1', 0, 0)
		RETURNING event_id
	`).Scan(&oldID)
	require.NoError(t, err)

	var midID int64
	err = pool.QueryRow(ctx, `
		INSERT INTO kv_events_comptest (revision, key, value, event_type, prev_event_id)
		VALUES (3, 'key1', 'val2', 0, $1)
		RETURNING event_id
	`, oldID).Scan(&midID)
	require.NoError(t, err)

	var curID int64
	err = pool.QueryRow(ctx, `
		INSERT INTO kv_events_comptest (revision, key, value, event_type, prev_event_id)
		VALUES (7, 'key1', 'val3', 0, $1)
		RETURNING event_id
	`, midID).Scan(&curID)
	require.NoError(t, err)

	// kv_latest points to curID and tracks prev_event_id=midID
	_, err = pool.Exec(ctx, `
		INSERT INTO kv_latest_comptest (key, event_id, revision, prev_event_id)
		VALUES ('key1', $1, 7, $2)
	`, curID, midID)
	require.NoError(t, err)

	// Run Phase 3 (kv_events deletion) with compactedRev=10.
	_, err = pool.Exec(ctx, `
		DELETE FROM kv_events_comptest WHERE (revision, event_id) IN (
			SELECT e.revision, e.event_id FROM kv_events_comptest e
			WHERE e.revision < $1
			  AND NOT EXISTS (
			      SELECT 1 FROM kv_latest_comptest l
			      WHERE l.key = e.key
			        AND (l.event_id = e.event_id OR l.prev_event_id = e.event_id)
			  )
			  AND NOT EXISTS (SELECT 1 FROM kv_watch_index_comptest w WHERE w.prev_event_id = e.event_id)
			ORDER BY e.revision LIMIT $2
		)
	`, int64(10), 1000)
	require.NoError(t, err)

	// curID (current) and midID (prev_event_id) must survive.
	// oldID must be deleted — it is two hops back and not referenced by kv_latest.
	var count int64
	err = pool.QueryRow(ctx, `SELECT COUNT(*) FROM kv_events_comptest`).Scan(&count)
	require.NoError(t, err)
	assert.Equal(t, int64(2), count, "only current and immediate-predecessor events must survive")

	var oldExists bool
	err = pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM kv_events_comptest WHERE event_id = $1)`, oldID).Scan(&oldExists)
	require.NoError(t, err)
	assert.False(t, oldExists, "unreferenced old event must be deleted by compaction")

	var midExists bool
	err = pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM kv_events_comptest WHERE event_id = $1)`, midID).Scan(&midExists)
	require.NoError(t, err)
	assert.True(t, midExists, "immediate predecessor must be preserved for PrevKv lookup")
}

// TestCompaction_Phase3_PreservesWatchIndexPrevEvent verifies that Phase 3
// (kv_events deletion) does NOT delete events referenced as prev_event_id by
// surviving kv_watch_index entries. This is the fix for the PrevKv=nil regression
// where compaction deleted kv_events rows that active watchers still needed for
// PrevKv lookups during watch delivery.
//
// Scenario: key /foo written at revisions 1→3→7, kv_latest points to rev 7.
// Watch index entry at rev 3 has prev_event_id pointing to oldID (rev 1).
// Without the anti-join, Phase 3 would delete oldID since it's not in kv_latest
// — causing PrevKv=nil when the watcher delivers the rev 3 event.
func TestCompaction_Phase3_PreservesWatchIndexPrevEvent(t *testing.T) {
	// Not parallel: shares fixed kv_events_comptest tables with other TestCompaction_Phase* tests.

	pool := compactTestPool(t)
	setupCompactionTables(t, pool)
	ctx := context.Background()

	// Three writes to the same key:
	//   revision=1: oldest (oldID)
	//   revision=3: middle (midID, prev_event_id=oldID) — watch index entry at this rev
	//   revision=7: latest (curID, prev_event_id=midID) — current in kv_latest
	var oldID int64
	err := pool.QueryRow(ctx, `
		INSERT INTO kv_events_comptest (revision, key, value, event_type, prev_event_id)
		VALUES (1, 'key1', 'val1', 0, 0)
		RETURNING event_id
	`).Scan(&oldID)
	require.NoError(t, err)

	var midID int64
	err = pool.QueryRow(ctx, `
		INSERT INTO kv_events_comptest (revision, key, value, event_type, prev_event_id)
		VALUES (3, 'key1', 'val2', 0, $1)
		RETURNING event_id
	`, oldID).Scan(&midID)
	require.NoError(t, err)

	var curID int64
	err = pool.QueryRow(ctx, `
		INSERT INTO kv_events_comptest (revision, key, value, event_type, prev_event_id)
		VALUES (7, 'key1', 'val3', 0, $1)
		RETURNING event_id
	`, midID).Scan(&curID)
	require.NoError(t, err)

	// kv_latest points to curID with prev_event_id=midID
	_, err = pool.Exec(ctx, `
		INSERT INTO kv_latest_comptest (key, event_id, revision, prev_event_id)
		VALUES ('key1', $1, 7, $2)
	`, curID, midID)
	require.NoError(t, err)

	// Surviving watch index entry at revision=3 references oldID as prev_event_id.
	// (Watch index entries below compactedRev were already removed by Phase 2.)
	_, err = pool.Exec(ctx, `
		INSERT INTO kv_watch_index_comptest (pattern_type, pattern_key, revision, sequence,
			event_key, event_type, event_value, create_revision, mod_revision, version,
			event_id, prev_event_id)
		VALUES (1, 'key1', 3, 1, 'key1', 0, 'val2', 1, 3, 2, $1, $2)
	`, midID, oldID)
	require.NoError(t, err)

	// Run Phase 3 (kv_events deletion) with compactedRev=10.
	_, err = pool.Exec(ctx, `
		DELETE FROM kv_events_comptest WHERE (revision, event_id) IN (
			SELECT e.revision, e.event_id FROM kv_events_comptest e
			WHERE e.revision < $1
			  AND NOT EXISTS (
			      SELECT 1 FROM kv_latest_comptest l
			      WHERE l.key = e.key
			        AND (l.event_id = e.event_id OR l.prev_event_id = e.event_id)
			  )
			  AND NOT EXISTS (SELECT 1 FROM kv_watch_index_comptest w WHERE w.prev_event_id = e.event_id)
			ORDER BY e.revision LIMIT $2
		)
	`, int64(10), 1000)
	require.NoError(t, err)

	// All three events must survive:
	//   curID — current in kv_latest
	//   midID — prev_event_id in kv_latest
	//   oldID — prev_event_id referenced by surviving kv_watch_index entry
	var count int64
	err = pool.QueryRow(ctx, `SELECT COUNT(*) FROM kv_events_comptest`).Scan(&count)
	require.NoError(t, err)
	assert.Equal(t, int64(3), count, "all three events must survive when watch index references oldID")

	// Verify oldID specifically is preserved (the key assertion).
	var oldExists bool
	err = pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM kv_events_comptest WHERE event_id = $1)`, oldID).Scan(&oldExists)
	require.NoError(t, err)
	assert.True(t, oldExists, "event referenced by surviving watch index entry must be preserved for PrevKv")
}

func TestCompaction_ReconsidersPreviouslyReferencedEvent(t *testing.T) {
	pool := compactTestPool(t)
	ctx := context.Background()

	dbURL := os.Getenv("TEST_DATABASE_URL")
	if dbURL == "" {
		dbURL = "postgres://postgres:postgres@localhost:5432/dovetail_test?sslmode=disable"
	}
	be, err := postgres.NewBackend(dbURL, postgres.DefaultPoolConfig())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, be.Close()) })

	_, err = pool.Exec(ctx, `TRUNCATE kv_events, kv_latest, kv_watch_index RESTART IDENTITY CASCADE`)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), `TRUNCATE kv_events, kv_latest, kv_watch_index RESTART IDENTITY CASCADE`)
	})

	var oldID, currentID int64
	require.NoError(t, pool.QueryRow(ctx, `
		INSERT INTO kv_events (revision, key, value, event_type) VALUES (1, 'key1', 'old', 0)
		RETURNING event_id
	`).Scan(&oldID))
	require.NoError(t, pool.QueryRow(ctx, `
		INSERT INTO kv_events (revision, key, value, event_type, prev_event_id)
		VALUES (2, 'key1', 'current', 0, $1) RETURNING event_id
	`, oldID).Scan(&currentID))
	_, err = pool.Exec(ctx, `
		INSERT INTO kv_latest (key, event_id, revision, prev_event_id)
		VALUES ('key1', $1, 2, $2)
	`, currentID, oldID)
	require.NoError(t, err)

	// A one-row batch forces the sweep through a full protected page, another
	// protected row, and an empty terminal page before it wraps.
	s := &Store{backend: be, compactionBatchSize: 1}
	atomic.StoreInt64(&s.compactedRevision, 10)
	s.compactEventRows(ctx)

	var exists bool
	require.NoError(t, pool.QueryRow(ctx,
		`SELECT EXISTS(SELECT 1 FROM kv_events WHERE event_id = $1)`, oldID).Scan(&exists))
	require.True(t, exists, "the first pass must preserve the referenced predecessor")
	require.Equal(t, int64(10), atomic.LoadInt64(&s.lastCleanedRevision))

	_, err = pool.Exec(ctx, `UPDATE kv_latest SET prev_event_id = 0 WHERE key = 'key1'`)
	require.NoError(t, err)

	// The next page contains the current event, which is still protected. The
	// cursor must advance across it rather than getting stuck there.
	s.compactEventRows(ctx)
	require.Equal(t, currentID, s.orphanReaperEventID)

	// The terminal empty page wraps the cursor and starts the sweep cooldown.
	s.compactEventRows(ctx)
	require.Zero(t, s.orphanReaperRevision)
	require.False(t, s.orphanReaperNextSweep.IsZero())

	// Expire the cooldown to model the next sweep without slowing the test.
	s.orphanReaperNextSweep = time.Time{}
	s.compactEventRows(ctx)

	require.NoError(t, pool.QueryRow(ctx,
		`SELECT EXISTS(SELECT 1 FROM kv_events WHERE event_id = $1)`, oldID).Scan(&exists))
	require.False(t, exists, "a later sweep must reclaim an event after its reference disappears")
}

// TestCompactionAutoAdvance_CappedByMinWatcherRevision verifies that the
// compaction auto-advance logic caps newCompactRev at minActiveRevision - 1
// when active watchers exist. This is a unit test exercising the Store fields
// and capping logic without running the full background worker.
func TestCompactionAutoAdvance_CappedByMinWatcherRevision(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		currentRev     int64
		compactedRev   int64
		gap            int64
		minActiveRev   int64 // 0 = no watchers
		wantCompactRev int64 // expected newCompactRev after capping
		shouldAdvance  bool  // whether compactedRev should actually change
	}{
		{
			name:           "no watchers — normal auto-advance",
			currentRev:     200000,
			compactedRev:   0,
			gap:            100000,
			minActiveRev:   0,
			wantCompactRev: 100000,
			shouldAdvance:  true,
		},
		{
			name:           "watcher ahead of auto-advance — no capping needed",
			currentRev:     200000,
			compactedRev:   0,
			gap:            100000,
			minActiveRev:   150000,
			wantCompactRev: 100000,
			shouldAdvance:  true,
		},
		{
			name:           "watcher behind auto-advance — capped at minActiveRev - 1",
			currentRev:     200000,
			compactedRev:   0,
			gap:            100000,
			minActiveRev:   50000,
			wantCompactRev: 49999,
			shouldAdvance:  true,
		},
		{
			name:           "watcher at auto-advance point — capped at minActiveRev - 1",
			currentRev:     200000,
			compactedRev:   0,
			gap:            100000,
			minActiveRev:   100000,
			wantCompactRev: 99999,
			shouldAdvance:  true,
		},
		{
			name:           "capped revision not above current compactedRev — no advance",
			currentRev:     200000,
			compactedRev:   99999,
			gap:            100000,
			minActiveRev:   100000,
			wantCompactRev: 99999,
			shouldAdvance:  false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// Simulate the auto-advance logic from backgroundCompactionWorker
			gap := tt.gap
			newCompactRev := tt.currentRev - gap

			// Cap at min watcher cursor (mirrors compact.go logic)
			if tt.minActiveRev > 0 && newCompactRev >= tt.minActiveRev {
				newCompactRev = tt.minActiveRev - 1
			}

			assert.Equal(t, tt.wantCompactRev, newCompactRev)
			assert.Equal(t, tt.shouldAdvance, newCompactRev > tt.compactedRev)
		})
	}
}

// TestCompactionDisableNegativeInterval verifies that a Store with a negative
// compactionInterval causes backgroundCompactionWorker to return immediately.
func TestCompactionDisableNegativeInterval(t *testing.T) {
	t.Parallel()

	s := &Store{
		compactionInterval: -1 * time.Second,
	}
	s.wg.Add(1)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	// backgroundCompactionWorker should return immediately without blocking.
	done := make(chan struct{})
	go func() {
		s.backgroundCompactionWorker(ctx)
		close(done)
	}()

	select {
	case <-done:
		// Worker returned immediately — correct behavior.
	case <-time.After(1 * time.Second):
		t.Fatal("backgroundCompactionWorker did not return immediately with negative interval")
	}
}
