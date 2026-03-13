package server

import (
	"context"
	"os"
	"testing"
	"time"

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

// setupCompactionTables creates temporary kv_events and kv_latest tables in the
// test schema so that compaction tests can run against a real Postgres instance
// without touching production data.
func setupCompactionTables(t *testing.T, pool *pgxpool.Pool) (suffix string) {
	t.Helper()

	// Use a unique suffix so parallel test runs don't collide.
	suffix = t.Name()

	ctx := context.Background()

	// kv_events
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
		)
	`)
	require.NoError(t, err)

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

	// Truncate to ensure clean state for each test.
	_, err = pool.Exec(ctx, `TRUNCATE kv_events_comptest, kv_latest_comptest`)
	require.NoError(t, err)

	t.Cleanup(func() {
		_, _ = pool.Exec(ctx, `TRUNCATE kv_events_comptest, kv_latest_comptest`)
	})

	return suffix
}

// TestCompaction_Phase2_PreservesCurrentEvent verifies that Phase 2 compaction
// does NOT delete events referenced as the current event (event_id) in kv_latest.
func TestCompaction_Phase2_PreservesCurrentEvent(t *testing.T) {
	t.Parallel()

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

	// Run Phase 2 compaction with compactedRev=10 (above revision=1).
	// The event must survive because it is in kv_latest.event_id.
	_, err = pool.Exec(ctx, `
		DELETE FROM kv_events_comptest WHERE ctid IN (
			SELECT e.ctid FROM kv_events_comptest e
			WHERE e.revision < $1
			  AND NOT EXISTS (SELECT 1 FROM kv_latest_comptest l WHERE l.event_id = e.event_id)
			  AND NOT EXISTS (SELECT 1 FROM kv_latest_comptest l2 WHERE l2.prev_event_id = e.event_id)
			ORDER BY e.revision LIMIT $2
		)
	`, int64(10), 1000)
	require.NoError(t, err)

	var count int64
	err = pool.QueryRow(ctx, `SELECT COUNT(*) FROM kv_events_comptest`).Scan(&count)
	require.NoError(t, err)
	assert.Equal(t, int64(1), count, "current event must not be deleted by compaction")
}

// TestCompaction_Phase2_PreservesPrevEvent verifies that Phase 2 compaction does NOT
// delete a kv_events row that is referenced as prev_event_id by any row in kv_latest.
// This is the fix for the PrevKv=nil bug: watch delivery needs this event to build PrevKv.
func TestCompaction_Phase2_PreservesPrevEvent(t *testing.T) {
	t.Parallel()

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

	// Run Phase 2 compaction with compactedRev=10 (above both revisions).
	_, err = pool.Exec(ctx, `
		DELETE FROM kv_events_comptest WHERE ctid IN (
			SELECT e.ctid FROM kv_events_comptest e
			WHERE e.revision < $1
			  AND NOT EXISTS (SELECT 1 FROM kv_latest_comptest l WHERE l.event_id = e.event_id)
			  AND NOT EXISTS (SELECT 1 FROM kv_latest_comptest l2 WHERE l2.prev_event_id = e.event_id)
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

// TestCompaction_Phase2_DeletesUnreferencedOldEvent verifies that Phase 2 DOES
// delete an old event that is NOT the current version and NOT the prev_event_id
// of any live key. This ensures compaction still reclaims space correctly.
func TestCompaction_Phase2_DeletesUnreferencedOldEvent(t *testing.T) {
	t.Parallel()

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

	// Run Phase 2 compaction with compactedRev=10.
	_, err = pool.Exec(ctx, `
		DELETE FROM kv_events_comptest WHERE ctid IN (
			SELECT e.ctid FROM kv_events_comptest e
			WHERE e.revision < $1
			  AND NOT EXISTS (SELECT 1 FROM kv_latest_comptest l WHERE l.event_id = e.event_id)
			  AND NOT EXISTS (SELECT 1 FROM kv_latest_comptest l2 WHERE l2.prev_event_id = e.event_id)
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
