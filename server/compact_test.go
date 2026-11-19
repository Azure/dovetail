// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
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

// setupCompactionTables creates temporary kv_events and kv_latest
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
	for i := range 4 {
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

	_, err = pool.Exec(ctx, `CREATE INDEX IF NOT EXISTS kv_events_comptest_key_revision_idx ON kv_events_comptest (key, revision)`)
	require.NoError(t, err)

	// Truncate to ensure clean state for each test.
	_, err = pool.Exec(ctx, `TRUNCATE kv_events_comptest, kv_latest_comptest`)
	require.NoError(t, err)

	t.Cleanup(func() {
		_, _ = pool.Exec(ctx, `TRUNCATE kv_events_comptest, kv_latest_comptest`)
	})

	return suffix
}

// TestCompaction_Phase2_PreservesCurrentEvent verifies that Phase 2 compaction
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

	// Run Phase 2 (kv_events deletion) with compactedRev=10 (above revision=1).
	// The event must survive because it is in kv_latest.event_id.
	err = runEventSweep(ctx, pool, compactionTestTables, 10, 1000)
	require.NoError(t, err)

	var count int64
	err = pool.QueryRow(ctx, `SELECT COUNT(*) FROM kv_events_comptest`).Scan(&count)
	require.NoError(t, err)
	assert.Equal(t, int64(1), count, "current event must not be deleted by compaction")
}

// TestCompaction_Phase2_PreservesPrevEvent verifies that Phase 2 compaction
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

	// Run Phase 2 (kv_events deletion) with compactedRev=10 (above both revisions).
	err = runEventSweep(ctx, pool, compactionTestTables, 10, 1000)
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

// TestCompaction_Phase2_DeletesUnreferencedOldEvent verifies that Phase 2
// (kv_events deletion) DOES delete an old event that is NOT the current version
// and NOT the prev_event_id of any live key. This ensures compaction still reclaims space correctly.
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

	// Run Phase 2 (kv_events deletion) with compactedRev=10.
	err = runEventSweep(ctx, pool, compactionTestTables, 10, 1000)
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

// TestCompaction_Phase2_PreservesRetainedEventPrev verifies that Phase 2 keeps
// a key's last event below the compacted revision when the key's first
// retained event names it as its previous value, so watch delivery and replay
// of that event still find PrevKv, whether or not any watch matches the key:
// the key below is matched by no watch.
func TestCompaction_Phase2_PreservesRetainedEventPrev(t *testing.T) {
	// Not parallel: shares fixed kv_events_comptest tables with other TestCompaction_Phase* tests.

	pool := compactTestPool(t)
	setupCompactionTables(t, pool)
	ctx := context.Background()

	// key1 is written at revisions 1, 3, 11 and 15; compaction runs at 10.
	// kv_latest protects 15 and its predecessor 11; 3 is the previous value
	// of 11, the first retained event; 1 is needed by nothing.
	insert := func(rev int64, prev int64) int64 {
		var id int64
		require.NoError(t, pool.QueryRow(ctx, `
			INSERT INTO kv_events_comptest (revision, key, value, event_type, prev_event_id)
			VALUES ($1, 'key1', 'v', 0, $2) RETURNING event_id
		`, rev, prev).Scan(&id))
		return id
	}
	r1 := insert(1, 0)
	r3 := insert(3, r1)
	r11 := insert(11, r3)
	r15 := insert(15, r11)
	_, err := pool.Exec(ctx, `
		INSERT INTO kv_latest_comptest (key, event_id, revision, prev_event_id)
		VALUES ('key1', $1, 15, $2)
	`, r15, r11)
	require.NoError(t, err)
	// A deleted key: put at 2, tombstone at 4, kv_latest row already removed
	// by Phase 1. Nothing retained follows it, so both rows go, the put
	// first: the tombstone is kept while an older put of its key remains,
	// so it goes on the next sweep.
	var put, tomb int64
	require.NoError(t, pool.QueryRow(ctx, `INSERT INTO kv_events_comptest (revision, key, value, event_type) VALUES (2, 'gone', 'v', 0) RETURNING event_id`).Scan(&put))
	require.NoError(t, pool.QueryRow(ctx, `INSERT INTO kv_events_comptest (revision, key, value, event_type, prev_event_id) VALUES (4, 'gone', 'v', 1, $1) RETURNING event_id`, put).Scan(&tomb))

	err = runEventSweep(ctx, pool, compactionTestTables, 10, 1000)
	require.NoError(t, err)

	tests := []struct {
		name string
		id   int64
		want bool
	}{
		{"needed by nothing", r1, false},
		{"previous value of the first retained event", r3, true},
		{"retained", r11, true},
		{"current", r15, true},
		{"deleted key put", put, false},
		{"deleted key tombstone kept until its put is gone", tomb, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { requireCompactionEvent(t, pool, tt.id, tt.want) })
	}

	require.NoError(t, runEventSweep(ctx, pool, compactionTestTables, 10, 1000))
	t.Run("deleted key tombstone on the next sweep", func(t *testing.T) { requireCompactionEvent(t, pool, tomb, false) })
	t.Run("previous value still retained", func(t *testing.T) { requireCompactionEvent(t, pool, r3, true) })
}

// TestCompactionAutoAdvance_CappedByMinWatcherRevision verifies that the
// compaction auto-advance logic caps newCompactRev at minActiveRevision - 1
// when active watchers exist and only the legacy callback is installed.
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

			s := &Store{}
			s.SetMinActiveRevisionFn(func() int64 { return tt.minActiveRev })
			newCompactRev := s.capAutoCompactionRevision(tt.currentRev - tt.gap)

			assert.Equal(t, tt.wantCompactRev, newCompactRev)
			assert.Equal(t, tt.shouldAdvance, newCompactRev > tt.compactedRev)
		})
	}
}

func TestCapAutoCompactionRevision(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name      string
		candidate int64
		bound     int64
		present   bool
		newAPI    bool
		legacy    int64
		want      int64
	}{
		{name: "no callbacks", candidate: 100, want: 100},
		{name: "new absent", candidate: 100, newAPI: true, want: 100},
		{name: "new absent ignores legacy", candidate: 100, newAPI: true, legacy: 10, want: 100},
		{name: "active zero ignores legacy", candidate: 100, newAPI: true, present: true, legacy: 10, want: 0},
		{name: "inclusive positive", candidate: 100, newAPI: true, present: true, bound: 40, want: 40},
		{name: "equal bound no subtraction", candidate: 40, newAPI: true, present: true, bound: 40, want: 40},
		{name: "candidate below bound", candidate: 30, newAPI: true, present: true, bound: 40, want: 30},
		{name: "new positive precedes lower legacy", candidate: 100, newAPI: true, present: true, bound: 40, legacy: 10, want: 40},
		{name: "legacy positive", candidate: 100, legacy: 40, want: 39},
		{name: "legacy zero", candidate: 100, want: 100},
		{name: "legacy negative", candidate: 100, legacy: -1, want: 100},
		{name: "negative candidate stays negative", candidate: -5, newAPI: true, present: true, want: -5},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			s := &Store{}
			if tt.name != "no callbacks" {
				s.SetMinActiveRevisionFn(func() int64 {
					assert.False(t, tt.newAPI, "new callback must prevent even invoking legacy")
					return tt.legacy
				})
			}
			if tt.newAPI {
				s.SetMinActiveCompactionBoundFn(func() (int64, bool) { return tt.bound, tt.present })
			}
			assert.Equal(t, tt.want, s.capAutoCompactionRevision(tt.candidate))
		})
	}
}

func TestCompactionAutoAdvance_PersistedRevisionMonotonic(t *testing.T) {
	t.Parallel()
	for _, bound := range []int64{0, 40, 50, 60} {
		t.Run(strconv.FormatInt(bound, 10), func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			s := &Store{compactionGap: 100, compactionInterval: time.Millisecond}
			s.maxCommittedRevision.Store(200)
			s.compactedRevision.Store(50)
			var samples, writes atomic.Int64
			s.SetMinActiveCompactionBoundFn(func() (int64, bool) {
				if samples.Add(1) == 3 {
					cancel()
				}
				return bound, true
			})
			s.setCompactedRevisionFn = func(context.Context, int64) error { writes.Add(1); return nil }
			s.backgroundCompactionWorker(ctx)
			assert.Equal(t, max(int64(50), bound), s.CompactedRevision())
			wantWrites := int64(0)
			if bound > 50 {
				wantWrites = 1
			}
			assert.Equal(t, wantWrites, writes.Load(), "equal or lower bounds must not rewrite persisted compaction")
			require.ErrorIs(t, s.SetCompactedRevision(t.Context(), 49), errAlreadyCompacted)
		})
	}
}

// TestAutoCompactionHookObservesEachPass checks that the automatic compaction
// hook runs on every pass, after the pass has persisted its revision or
// skipped it, with the candidate, the capped revision and only a real
// persistence error. The revision advances by 10 between passes, so each
// pass has a new candidate.
func TestAutoCompactionHookObservesEachPass(t *testing.T) {
	t.Parallel()
	errBoom := errors.New("boom")
	// pass is one hook call, with the writes and compacted revision as of it.
	type pass struct {
		candidate, capped, writes, compacted int64
		err                                  error
	}
	tests := []struct {
		name        string
		bound       int64   // active watcher cap; 0 for none
		persistErrs []error // returned by successive writes; nil past the end
		want        []pass
	}{
		{name: "advances", want: []pass{{100, 100, 1, 100, nil}, {110, 110, 2, 110, nil}, {120, 120, 3, 120, nil}}},
		{name: "capped by watcher", bound: 70, want: []pass{{100, 70, 1, 70, nil}, {110, 70, 1, 70, nil}, {120, 70, 1, 70, nil}}},
		{name: "cap not above compacted", bound: 40, want: []pass{{100, 40, 0, 50, nil}, {110, 40, 0, 50, nil}, {120, 40, 0, 50, nil}}},
		{
			name:        "already compacted elsewhere",
			persistErrs: []error{errAlreadyCompacted, errAlreadyCompacted, errAlreadyCompacted},
			want:        []pass{{100, 100, 1, 50, nil}, {110, 110, 2, 50, nil}, {120, 120, 3, 50, nil}},
		},
		{
			name:        "persistence fails",
			persistErrs: []error{errBoom, errBoom, errBoom},
			want:        []pass{{100, 100, 1, 50, errBoom}, {110, 110, 2, 50, errBoom}, {120, 120, 3, 50, errBoom}},
		},
		{
			name:        "recovers after a failed pass",
			persistErrs: []error{errBoom},
			want:        []pass{{100, 100, 1, 50, errBoom}, {110, 110, 2, 110, nil}, {120, 120, 3, 120, nil}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				// The hook cancels after the last expected pass; the deadline,
				// on synctest's clock, ends a worker that stops calling it.
				ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
				defer cancel()
				s := &Store{compactionGap: 100, compactionInterval: time.Second}
				s.maxCommittedRevision.Store(200)
				s.compactedRevision.Store(50)
				if tt.bound > 0 {
					s.SetMinActiveCompactionBoundFn(func() (int64, bool) { return tt.bound, true })
				}
				var writes atomic.Int64
				s.setCompactedRevisionFn = func(context.Context, int64) error {
					if n := int(writes.Add(1)); n <= len(tt.persistErrs) {
						return tt.persistErrs[n-1]
					}
					return nil
				}
				var passes []pass
				hook := func(candidate, capped int64, err error) {
					passes = append(passes, pass{candidate, capped, writes.Load(), s.CompactedRevision(), err})
					if len(passes) == len(tt.want) {
						cancel()
					}
					s.maxCommittedRevision.Add(10)
				}
				s.autoCompactionHook.Store(&hook)
				s.backgroundCompactionWorker(ctx)
				require.Equal(t, tt.want, passes)
			})
		})
	}
}

func TestCapAutoCompactionRevision_DefaultBroadcasterObligations(t *testing.T) {
	t.Parallel()
	var safe atomic.Int64
	safe.Store(20)
	b := NewBroadcaster(&mockBroadcasterStorer{safeRevisionFn: safe.Load}).(*DefaultBroadcaster)
	s := &Store{}
	s.SetMinActiveCompactionBoundFn(b.MinActiveCompactionBound)
	s.SetMinActiveRevisionFn(b.MinActiveRevision)
	assert.Equal(t, int64(100), s.capAutoCompactionRevision(100), "absent")
	w := NewWatcherInfo(1, 1, nil, nil, false, false, nil)
	defer w.Cancel()
	b.watchers.Store(w.watchID, w)
	assert.Zero(t, s.capAutoCompactionRevision(100), "active without producer proof")
	// Two events at one storage revision, with a different client ModRevision.
	for range 2 {
		require.True(t, w.tryPublish(frontierEvent(10, 8)))
	}
	w.SetLastDeliveredRevision(20)
	w.advanceProducerComplete(20)
	assert.Equal(t, int64(9), s.capAutoCompactionRevision(100), "queued obligations cap below storage revision")
	for range 2 {
		_, ok := w.tryReceive()
		require.True(t, ok)
	}
	assert.Empty(t, w.ch)
	assert.Equal(t, int64(9), s.capAutoCompactionRevision(100), "in-flight obligations survive dequeue")
	w.completeDelivery([]int64{10})
	assert.Equal(t, int64(9), s.capAutoCompactionRevision(100), "one same-revision obligation remains")
	w.completeDelivery([]int64{10})
	assert.Equal(t, int64(20), s.capAutoCompactionRevision(100), "inclusive completion, no subtraction")
	safe.Store(0)
	assert.Zero(t, s.capAutoCompactionRevision(100), "active safe zero")
	b.Unregister(w.watchID)
	assert.Equal(t, int64(100), s.capAutoCompactionRevision(100), "no retention after unregister")
}

// TestCompactionDisableNegativeInterval verifies that a Store with a negative
// compactionInterval causes backgroundCompactionWorker to return immediately.
func TestCompactionDisableNegativeInterval(t *testing.T) {
	t.Parallel()

	s := &Store{
		compactionInterval: -1 * time.Second,
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	// backgroundCompactionWorker should return immediately without blocking.
	done := make(chan struct{})
	s.wg.Go(func() {
		s.backgroundCompactionWorker(ctx)
		close(done)
	})

	select {
	case <-done:
		// Worker returned immediately — correct behavior.
	case <-time.After(1 * time.Second):
		t.Fatal("backgroundCompactionWorker did not return immediately with negative interval")
	}
	s.wg.Wait()
}

func TestCompactionWorkerImmediateStop(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		store := &Store{}
		for range 2 {
			store.startCompactionWorker()
			store.stopCompactionWorker()
			store.wg.Wait()
			require.Nil(t, store.compactionCtx)
		}
	})
}

var compactionTestTables = compactionTables{
	events: "kv_events_comptest",
	latest: "kv_latest_comptest",
}

func insertCompactionEvent(t *testing.T, pool *pgxpool.Pool, revision int64, key string) int64 {
	t.Helper()
	var eventID int64
	err := pool.QueryRow(context.Background(), `
		INSERT INTO kv_events_comptest (revision, key, value, event_type)
		VALUES ($1, $2, 'value', 0)
		RETURNING event_id
	`, revision, key).Scan(&eventID)
	require.NoError(t, err)
	return eventID
}

func requireCompactionEvent(t *testing.T, pool *pgxpool.Pool, eventID int64, exists bool) {
	t.Helper()
	var actual bool
	err := pool.QueryRow(context.Background(), `
		SELECT EXISTS(SELECT 1 FROM kv_events_comptest WHERE event_id = $1)
	`, eventID).Scan(&actual)
	require.NoError(t, err)
	assert.Equal(t, exists, actual)
}

func TestOrphanSweep_RevisitsReleasedReferences(t *testing.T) {
	pool := compactTestPool(t)

	tests := []struct {
		name       string
		addRef     func(*testing.T, *pgxpool.Pool, int64)
		releaseRef func(*testing.T, *pgxpool.Pool)
	}{
		{
			name: "latest current event",
			addRef: func(t *testing.T, pool *pgxpool.Pool, eventID int64) {
				_, err := pool.Exec(context.Background(), `
					INSERT INTO kv_latest_comptest (key, event_id, revision, prev_event_id)
					VALUES ('key', $1, 1, 0)
				`, eventID)
				require.NoError(t, err)
			},
			releaseRef: func(t *testing.T, pool *pgxpool.Pool) {
				_, err := pool.Exec(context.Background(), `DELETE FROM kv_latest_comptest`)
				require.NoError(t, err)
			},
		},
		{
			name: "latest previous event",
			addRef: func(t *testing.T, pool *pgxpool.Pool, eventID int64) {
				_, err := pool.Exec(context.Background(), `
					INSERT INTO kv_latest_comptest (key, event_id, revision, prev_event_id)
					VALUES ('key', 999999, 2, $1)
				`, eventID)
				require.NoError(t, err)
			},
			releaseRef: func(t *testing.T, pool *pgxpool.Pool) {
				_, err := pool.Exec(context.Background(), `DELETE FROM kv_latest_comptest`)
				require.NoError(t, err)
			},
		},
		{
			name: "previous value of a retained event",
			addRef: func(t *testing.T, pool *pgxpool.Pool, eventID int64) {
				_, err := pool.Exec(context.Background(), `
					INSERT INTO kv_events_comptest (revision, key, value, event_type, prev_event_id)
					VALUES (12, 'key', 'value', 0, $1)
				`, eventID)
				require.NoError(t, err)
			},
			releaseRef: func(t *testing.T, pool *pgxpool.Pool) {
				_, err := pool.Exec(context.Background(), `DELETE FROM kv_events_comptest WHERE revision = 12`)
				require.NoError(t, err)
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			setupCompactionTables(t, pool)
			store := &Store{compactionWorkMem: "4MB"}
			eventID := insertCompactionEvent(t, pool, 1, "key")
			test.addRef(t, pool, eventID)

			require.NoError(t, store.sweepOrphanEventRows(context.Background(), pool, compactionTestTables, 10, 1))
			requireCompactionEvent(t, pool, eventID, true)
			assert.Equal(t, int64(1), store.orphanSweepRevision)
			assert.Equal(t, eventID, store.orphanSweepEventID)

			test.releaseRef(t, pool)
			// The first unchanged-boundary call reaches the end and wraps. The
			// second starts a new pass and revisits the released row.
			require.NoError(t, store.sweepOrphanEventRows(context.Background(), pool, compactionTestTables, 10, 1))
			assert.Zero(t, store.orphanSweepBoundary)
			require.NoError(t, store.sweepOrphanEventRows(context.Background(), pool, compactionTestTables, 10, 1))
			requireCompactionEvent(t, pool, eventID, false)
		})
	}
}

func TestOrphanSweep_BatchesWrapAndCaptureBoundary(t *testing.T) {
	pool := compactTestPool(t)
	setupCompactionTables(t, pool)
	store := &Store{compactionWorkMem: "4MB"}

	firstID := insertCompactionEvent(t, pool, 1, "first")
	secondID := insertCompactionEvent(t, pool, 1, "second")
	boundaryID := insertCompactionEvent(t, pool, 10, "boundary")
	futureID := insertCompactionEvent(t, pool, 20, "future")

	require.NoError(t, store.sweepOrphanEventRows(context.Background(), pool, compactionTestTables, 10, 1))
	assert.Equal(t, firstID, store.orphanSweepEventID)
	requireCompactionEvent(t, pool, firstID, false)
	requireCompactionEvent(t, pool, secondID, true)

	// Advancing compaction does not expand the boundary captured for this pass.
	require.NoError(t, store.sweepOrphanEventRows(context.Background(), pool, compactionTestTables, 30, 1))
	assert.Equal(t, int64(10), store.orphanSweepBoundary)
	assert.Equal(t, secondID, store.orphanSweepEventID)
	requireCompactionEvent(t, pool, secondID, false)
	requireCompactionEvent(t, pool, boundaryID, true)
	requireCompactionEvent(t, pool, futureID, true)

	require.NoError(t, store.sweepOrphanEventRows(context.Background(), pool, compactionTestTables, 30, 1))
	assert.Zero(t, store.orphanSweepBoundary)
	require.NoError(t, store.sweepOrphanEventRows(context.Background(), pool, compactionTestTables, 30, 1))
	requireCompactionEvent(t, pool, boundaryID, false)
	require.NoError(t, store.sweepOrphanEventRows(context.Background(), pool, compactionTestTables, 30, 1))
	requireCompactionEvent(t, pool, futureID, false)
}

func TestOrphanSweep_ConcurrentLatestTransitionProtectsEvent(t *testing.T) {
	pool := compactTestPool(t)
	setupCompactionTables(t, pool)
	ctx := context.Background()
	store := &Store{compactionWorkMem: "4MB"}

	oldID := insertCompactionEvent(t, pool, 1, "key")
	_, err := pool.Exec(ctx, `
		INSERT INTO kv_latest_comptest (key, event_id, revision, prev_event_id)
		VALUES ('key', $1, 1, 0)
	`, oldID)
	require.NoError(t, err)

	tx, err := pool.Begin(ctx)
	require.NoError(t, err)
	defer tx.Rollback(ctx) //nolint:errcheck // rollback is a test safety net
	var newID int64
	err = tx.QueryRow(ctx, `
		INSERT INTO kv_events_comptest (revision, key, value, event_type)
		VALUES (2, 'key', 'new', 0)
		RETURNING event_id
	`).Scan(&newID)
	require.NoError(t, err)
	_, err = tx.Exec(ctx, `
		UPDATE kv_latest_comptest
		SET event_id = $1, revision = 2, prev_event_id = $2
		WHERE key = 'key'
	`, newID, oldID)
	require.NoError(t, err)

	// While the writer transaction is in flight, the sweep sees the prior
	// committed current-event reference and must preserve the event.
	require.NoError(t, store.sweepOrphanEventRows(ctx, pool, compactionTestTables, 10, 10))
	requireCompactionEvent(t, pool, oldID, true)
	require.NoError(t, tx.Commit(ctx))
	requireCompactionEvent(t, pool, oldID, true)
	requireCompactionEvent(t, pool, newID, true)
}

func TestOrphanSweep_ResetAndCancellation(t *testing.T) {
	t.Parallel()

	store := &Store{
		orphanSweepRevision: 10,
		orphanSweepEventID:  20,
		orphanSweepBoundary: 30,
	}
	store.resetOrphanSweep()
	assert.Zero(t, store.orphanSweepRevision)
	assert.Zero(t, store.orphanSweepEventID)
	assert.Zero(t, store.orphanSweepBoundary)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := store.sweepOrphanEventRows(ctx, nil, productionCompactionTables, 100, 10)
	require.ErrorIs(t, err, context.Canceled)
	assert.Zero(t, store.orphanSweepBoundary)
}

func TestOrphanSweep_CancellationDuringQueryPreservesCursor(t *testing.T) {
	pool := compactTestPool(t)
	setupCompactionTables(t, pool)
	store := &Store{compactionWorkMem: "4MB"}
	insertCompactionEvent(t, pool, 1, "key")

	lockTx, err := pool.Begin(context.Background())
	require.NoError(t, err)
	defer lockTx.Rollback(context.Background()) //nolint:errcheck // rollback is a test safety net
	_, err = lockTx.Exec(context.Background(), `LOCK TABLE kv_events_comptest IN ACCESS EXCLUSIVE MODE`)
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	err = store.sweepOrphanEventRows(ctx, pool, compactionTestTables, 10, 1)
	require.Error(t, err)
	assert.Zero(t, store.orphanSweepRevision)
	assert.Zero(t, store.orphanSweepEventID)
	assert.Equal(t, int64(10), store.orphanSweepBoundary)

	require.NoError(t, lockTx.Rollback(context.Background()))
	require.NoError(t, store.sweepOrphanEventRows(context.Background(), pool, compactionTestTables, 10, 1))
	assert.Equal(t, int64(1), store.orphanSweepRevision)
}

// TestCompactionTimeoutGUCs verifies that SET LOCAL lock_timeout/statement_timeout
// statements are emitted only when the corresponding duration is > 0, rendered as
// integer milliseconds, and omitted when the duration is 0. This is the core
// GUC-application logic and needs no live database.
func TestCompactionTimeoutGUCs(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name             string
		statementTimeout time.Duration
		lockTimeout      time.Duration
		want             []string
	}{
		{
			name: "both disabled",
			want: nil,
		},
		{
			name:        "lock only",
			lockTimeout: 5 * time.Second,
			want:        []string{"SET LOCAL lock_timeout = '5000ms'"},
		},
		{
			name:             "statement only",
			statementTimeout: 60 * time.Second,
			want:             []string{"SET LOCAL statement_timeout = '60000ms'"},
		},
		{
			name:             "both set, lock first",
			statementTimeout: 60 * time.Second,
			lockTimeout:      5 * time.Second,
			want: []string{
				"SET LOCAL lock_timeout = '5000ms'",
				"SET LOCAL statement_timeout = '60000ms'",
			},
		},
		{
			name:             "sub-second durations round to milliseconds",
			statementTimeout: 1500 * time.Millisecond,
			lockTimeout:      250 * time.Millisecond,
			want: []string{
				"SET LOCAL lock_timeout = '250ms'",
				"SET LOCAL statement_timeout = '1500ms'",
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			store := &Store{
				compactionStatementTimeout: test.statementTimeout,
				compactionLockTimeout:      test.lockTimeout,
			}
			assert.Equal(t, test.want, store.compactionTimeoutGUCs())
		})
	}
}

func TestDurationMillisAtLeastOne(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		in   time.Duration
		want int64
	}{
		{
			name: "zero stays zero",
			in:   0,
			want: 0,
		},
		{
			name: "sub-millisecond rounds up to one",
			in:   500 * time.Nanosecond,
			want: 1,
		},
		{
			name: "exactly one millisecond",
			in:   1 * time.Millisecond,
			want: 1,
		},
		{
			name: "multiple milliseconds",
			in:   250 * time.Millisecond,
			want: 250,
		},
		{
			name: "seconds",
			in:   5 * time.Second,
			want: 5000,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, test.want, durationMillisAtLeastOne(test.in))
		})
	}
}

// TestStoreStoresCompactionTimeoutOptions verifies that a Store constructed with
// the new compaction timeout options retains them.
func TestStoreStoresCompactionTimeoutOptions(t *testing.T) {
	t.Parallel()

	store := &Store{
		compactionStatementTimeout: 60 * time.Second,
		compactionLockTimeout:      5 * time.Second,
	}
	assert.Equal(t, 60*time.Second, store.compactionStatementTimeout)
	assert.Equal(t, 5*time.Second, store.compactionLockTimeout)
}

// TestIsCompactionTimeoutErr verifies detection of statement_timeout (57014) and
// lock_timeout (55P03) SQLSTATEs, and non-detection of other errors.
func TestIsCompactionTimeoutErr(t *testing.T) {
	t.Parallel()

	assert.True(t, isCompactionTimeoutErr(&pgconn.PgError{Code: "57014"}))
	assert.True(t, isCompactionTimeoutErr(&pgconn.PgError{Code: "55P03"}))
	assert.False(t, isCompactionTimeoutErr(&pgconn.PgError{Code: "23505"}))
	assert.False(t, isCompactionTimeoutErr(errors.New("some other error")))
	assert.False(t, isCompactionTimeoutErr(nil))
}

// runEventSweep runs the Phase 2 and orphan sweep query over every event below
// compacted, one batch at a time.
func runEventSweep(ctx context.Context, pool *pgxpool.Pool, tables compactionTables, compacted int64, batchSize int) error {
	var cursorRevision, cursorEventID int64
	for {
		var lastRevision, lastEventID pgtype.Int8
		var candidates, deleted int64
		if err := pool.QueryRow(ctx, buildOrphanSweepQuery(tables), compacted, cursorRevision, cursorEventID, batchSize).
			Scan(&lastRevision, &lastEventID, &candidates, &deleted); err != nil {
			return err
		}
		if candidates < int64(batchSize) {
			return nil
		}
		cursorRevision, cursorEventID = lastRevision.Int64, lastEventID.Int64
	}
}
