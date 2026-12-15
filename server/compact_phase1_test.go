// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func phase1Pool(t *testing.T) (context.Context, *pgxpool.Pool) {
	t.Helper()
	return phase1PoolTraced(t, nil)
}

// phase1PoolTraced is phase1Pool with an optional query tracer.
func phase1PoolTraced(t *testing.T, tracer pgx.QueryTracer) (context.Context, *pgxpool.Pool) {
	t.Helper()
	if testing.Short() || os.Getenv("DOVETAIL_TEST_DSN") == "" {
		t.Skip("requires explicit isolated DOVETAIL_TEST_DSN; skipped in short mode")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	cfg, err := pgxpool.ParseConfig(os.Getenv("DOVETAIL_TEST_DSN"))
	require.NoError(t, err)
	schema := "phase1_" + rand.Text()
	cfg.MaxConns = 8
	cfg.MinConns, cfg.MinIdleConns = 0, 0
	cfg.ConnConfig.RuntimeParams["search_path"] = pgx.Identifier{schema}.Sanitize()
	cfg.ConnConfig.RuntimeParams["statement_timeout"] = "10s"
	cfg.ConnConfig.Tracer = tracer
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	_, err = pool.Exec(ctx, "CREATE SCHEMA "+pgx.Identifier{schema}.Sanitize())
	require.NoError(t, err)
	t.Cleanup(func() {
		cleanup, done := context.WithTimeout(context.Background(), 5*time.Second)
		defer done()
		_, err := pool.Exec(cleanup, "DROP SCHEMA "+pgx.Identifier{schema}.Sanitize()+" CASCADE")
		assert.NoError(t, err)
	})
	_, err = pool.Exec(ctx, `CREATE TABLE kv_latest (
		key BYTEA PRIMARY KEY, revision BIGINT NOT NULL, event_type SMALLINT NOT NULL,
		event_id BIGINT NOT NULL, prev_event_id BIGINT NOT NULL DEFAULT 0);
		CREATE TABLE kv_events (key BYTEA, revision BIGINT, event_id BIGINT, prev_event_id BIGINT NOT NULL DEFAULT 0, event_type SMALLINT NOT NULL DEFAULT 0, PRIMARY KEY(revision,event_id))`)
	require.NoError(t, err)
	return ctx, pool
}

func phase1Rollback(t *testing.T, tx pgx.Tx) {
	t.Helper()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		err := tx.Rollback(ctx)
		if !errors.Is(err, pgx.ErrTxClosed) {
			assert.NoError(t, err)
		}
	})
}

func TestCompactionPhase1DeferredFrontier(t *testing.T) {
	t.Parallel()
	for _, resurrect := range []bool{false, true} {
		t.Run(fmt.Sprintf("resurrect=%t", resurrect), func(t *testing.T) {
			t.Parallel()
			ctx, pool := phase1Pool(t)
			_, err := pool.Exec(ctx, `INSERT INTO kv_latest VALUES ('A',5,1,5,0),('B',6,1,6,0),('C',10,1,10,0),('D',1,0,1,0);
				INSERT INTO kv_events VALUES ('A',5,5),('Z',7,7)`)
			require.NoError(t, err)
			writer, err := pool.Begin(ctx)
			require.NoError(t, err)
			phase1Rollback(t, writer)
			_, err = writer.Exec(ctx, "UPDATE kv_latest SET revision=revision WHERE key='A'")
			require.NoError(t, err)
			s := &Store{}
			s.lastCleanedRevision.Store(3)
			short, cancel := context.WithTimeout(ctx, 2*time.Second)
			defer cancel()
			s.compactIncrementalEventRows(short, pool, 3, 10, 1)
			require.NoError(t, short.Err(), "locked rows must be skipped, not waited on")
			require.Equal(t, int64(3), s.lastCleanedRevision.Load())
			require.Equal(t, int64(1), s.compactionDeletedTotal.Load())
			var latest, events int
			require.NoError(t, pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM kv_latest),(SELECT count(*) FROM kv_events)`).Scan(&latest, &events))
			require.Equal(t, 3, latest)
			require.Equal(t, 2, events, "Phase 2 must not run after deferral")
			if resurrect {
				_, err = writer.Exec(ctx, "UPDATE kv_latest SET revision=20,event_type=0 WHERE key='A'")
				require.NoError(t, err)
			}
			require.NoError(t, writer.Commit(ctx))
			s.compactIncrementalEventRows(ctx, pool, 3, 10, 1)
			require.Equal(t, int64(10), s.lastCleanedRevision.Load())
			var exists bool
			require.NoError(t, pool.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM kv_latest WHERE key='A')").Scan(&exists))
			require.Equal(t, resurrect, exists)
		})
	}
}

func phase1WaitEdge(t *testing.T, ctx context.Context, pool *pgxpool.Pool, blocked, blocker uint32) {
	t.Helper()
	require.Eventually(t, func() bool {
		var edge bool
		err := pool.QueryRow(ctx, "SELECT $2::int = ANY(pg_blocking_pids($1::int))", blocked, blocker).Scan(&edge)
		return err == nil && edge
	}, 3*time.Second, 10*time.Millisecond)
}

func TestCompactionPhase1KeyOrder(t *testing.T) {
	t.Parallel()
	ctx, pool := phase1Pool(t)
	_, err := pool.Exec(ctx, `CREATE TABLE audit (seq BIGINT GENERATED ALWAYS AS IDENTITY, key BYTEA);
		CREATE FUNCTION audit_delete() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN INSERT INTO audit(key) VALUES(OLD.key); RETURN OLD; END $$;
		CREATE TRIGGER audit_delete BEFORE DELETE ON kv_latest FOR EACH ROW EXECUTE FUNCTION audit_delete();
		INSERT INTO kv_latest VALUES ('C',1,1,1,0),('B',2,1,2,0),('A',3,1,3,0)`)
	require.NoError(t, err)
	// One-row batches demonstrate candidate order without assuming DELETE USING
	// executes a multi-row selected set in any particular order.
	s := &Store{}
	complete, err := s.compactLatestTombstones(ctx, pool, 10, 1)
	require.NoError(t, err)
	require.True(t, complete)
	var keys []string
	require.NoError(t, pool.QueryRow(ctx, "SELECT array_agg(convert_from(key,'UTF8') ORDER BY seq) FROM audit").Scan(&keys))
	require.Equal(t, []string{"A", "B", "C"}, keys)
}

func TestCompactionPhase1InverseLockOrder(t *testing.T) {
	t.Parallel()
	for _, timeout := range []time.Duration{0, 5 * time.Second} {
		t.Run(timeout.String(), func(t *testing.T) {
			t.Parallel()
			ctx, pool := phase1Pool(t)
			_, err := pool.Exec(ctx, "INSERT INTO kv_latest VALUES ('A',2,1,2,0),('B',1,1,1,0)")
			require.NoError(t, err)
			var barrierKey int64
			require.NoError(t, pool.QueryRow(ctx, "SELECT oid::bigint FROM pg_namespace WHERE nspname=current_schema()").Scan(&barrierKey))
			_, err = pool.Exec(ctx, fmt.Sprintf(`CREATE FUNCTION pause_delete() RETURNS trigger LANGUAGE plpgsql AS $$
				BEGIN IF OLD.key=decode('41','hex') THEN PERFORM pg_advisory_xact_lock(%d::bigint); END IF; RETURN OLD; END $$;
				CREATE TRIGGER pause_delete BEFORE DELETE ON kv_latest FOR EACH ROW EXECUTE FUNCTION pause_delete()`, barrierKey))
			require.NoError(t, err)
			barrier, err := pool.Begin(ctx)
			require.NoError(t, err)
			phase1Rollback(t, barrier)
			_, err = barrier.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", barrierKey)
			require.NoError(t, err)
			writer, err := pool.Begin(ctx)
			require.NoError(t, err)
			phase1Rollback(t, writer)
			_, err = writer.Exec(ctx, "SELECT key FROM kv_latest WHERE key='B' FOR UPDATE")
			require.NoError(t, err)
			cfg := pool.Config()
			cfg.MaxConns, cfg.MinConns = 1, 0
			compactor, err := pgxpool.NewWithConfig(ctx, cfg)
			require.NoError(t, err)
			t.Cleanup(compactor.Close)
			var pid uint32
			require.NoError(t, compactor.QueryRow(ctx, "SELECT pg_backend_pid()").Scan(&pid))
			workerCtx, cancel := context.WithCancel(ctx)
			var wg sync.WaitGroup
			t.Cleanup(func() { cancel(); wg.Wait() })
			compacted := make(chan error, 1)
			written := make(chan error, 1)
			s := &Store{compactionStatementTimeout: timeout}
			// Shutdown: test cleanup cancels bounded SQL and joins before pool cleanup.
			wg.Go(func() {
				complete, err := s.compactLatestTombstones(workerCtx, compactor, 10, 2)
				if err == nil && complete {
					err = errors.New("locked tombstone incorrectly considered complete")
				}
				compacted <- err
			})
			phase1WaitEdge(t, ctx, pool, pid, barrier.Conn().PgConn().PID())
			writerPID := writer.Conn().PgConn().PID()
			// Shutdown: cancellation interrupts the UPSERT; cleanup joins then rolls back.
			wg.Go(func() {
				_, err := writer.Exec(workerCtx, `INSERT INTO kv_latest VALUES ('A',20,0,20,0)
					ON CONFLICT(key) DO UPDATE SET revision=EXCLUDED.revision,event_type=0,event_id=20`)
				if err == nil {
					err = writer.Commit(workerCtx)
				}
				written <- err
			})
			phase1WaitEdge(t, ctx, pool, writerPID, pid)
			require.NoError(t, barrier.Commit(ctx))
			for _, done := range []chan error{compacted, written} {
				select {
				case err := <-done:
					require.NoError(t, err, "must resolve without 40P01")
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
			complete, err := s.compactLatestTombstones(ctx, compactor, 10, 2)
			require.NoError(t, err)
			require.True(t, complete)
			var live int
			require.NoError(t, pool.QueryRow(ctx, "SELECT count(*) FROM kv_latest WHERE key='A' AND revision=20 AND event_type=0").Scan(&live))
			require.Equal(t, 1, live)
		})
	}
}

func TestCompactionPhase1FailurePreservesFrontier(t *testing.T) {
	t.Parallel()
	for _, probe := range []bool{false, true} {
		for _, kind := range []string{"lock", "statement", "canceled"} {
			t.Run(fmt.Sprintf("probe=%t/%s", probe, kind), func(t *testing.T) {
				t.Parallel()
				ctx, pool := phase1Pool(t)
				_, err := pool.Exec(ctx, "INSERT INTO kv_latest VALUES ('A',1,1,1,0)")
				require.NoError(t, err)
				locker, err := pool.Begin(ctx)
				require.NoError(t, err)
				phase1Rollback(t, locker)
				_, err = locker.Exec(ctx, "LOCK kv_latest IN ACCESS EXCLUSIVE MODE")
				require.NoError(t, err)
				s := &Store{}
				s.lastCleanedRevision.Store(3)
				work, cancel := context.WithCancel(ctx)
				defer cancel()
				switch kind {
				case "lock":
					s.compactionLockTimeout = 100 * time.Millisecond
				case "statement":
					s.compactionStatementTimeout = 100 * time.Millisecond
				case "canceled":
					cancel()
				}
				var complete bool
				if probe {
					_, err = s.latestTombstonesRemain(work, pool, 10)
				} else {
					complete, err = s.compactLatestTombstones(work, pool, 10, 2)
				}
				require.Error(t, err)
				require.False(t, complete)
				if kind == "lock" {
					var pgErr *pgconn.PgError
					require.ErrorAs(t, err, &pgErr)
					require.Equal(t, "55P03", pgErr.Code)
				}
				s.compactIncrementalEventRows(work, pool, 3, 10, 2)
				require.Equal(t, int64(3), s.lastCleanedRevision.Load())
				require.NoError(t, locker.Rollback(ctx))
				s.compactIncrementalEventRows(ctx, pool, 3, 10, 2)
				require.Equal(t, int64(10), s.lastCleanedRevision.Load())
			})
		}
	}
}

// sweepCursorTracer records the cursor arguments of each event sweep batch.
type sweepCursorTracer struct {
	mu      sync.Mutex
	cursors [][2]int64
}

func (r *sweepCursorTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	if strings.Contains(data.SQL, "WITH candidates AS MATERIALIZED") && len(data.Args) == 4 {
		rev, _ := data.Args[1].(int64)
		eid, _ := data.Args[2].(int64)
		r.mu.Lock()
		r.cursors = append(r.cursors, [2]int64{rev, eid})
		r.mu.Unlock()
	}
	return ctx
}

func (r *sweepCursorTracer) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

// Phase 2 pages past the events it keeps instead of rescanning them in every
// later batch, and still deletes everything eligible.
func TestCompactionPhase2PagesPastKeptEvents(t *testing.T) {
	t.Parallel()
	tracer := &sweepCursorTracer{}
	ctx, pool := phase1PoolTraced(t, tracer)
	// K1..K4: events 1..4 are the previous values of their keys' first events
	// at or after the compaction revision (11..14), so they are kept; the
	// latest events 21..24 reference 11..14. D1..D4: events 5..8 nothing
	// references, so they are deleted.
	_, err := pool.Exec(ctx, `
		INSERT INTO kv_events VALUES
			('K1',1,1,0),('K2',2,2,0),('K3',3,3,0),('K4',4,4,0),
			('D1',5,5,0),('D2',6,6,0),('D3',7,7,0),('D4',8,8,0),
			('K1',11,11,1),('K2',12,12,2),('K3',13,13,3),('K4',14,14,4),
			('K1',21,21,11),('K2',22,22,12),('K3',23,23,13),('K4',24,24,14);
		INSERT INTO kv_latest VALUES ('K1',21,0,21,11),('K2',22,0,22,12),('K3',23,0,23,13),('K4',24,0,24,14)`)
	require.NoError(t, err)

	s := &Store{}
	s.compactIncrementalEventRows(ctx, pool, 0, 10, 2)

	require.Equal(t, int64(10), s.lastCleanedRevision.Load())
	require.Equal(t, int64(4), s.compactionDeletedTotal.Load())
	var left []int64
	require.NoError(t, pool.QueryRow(ctx, "SELECT array_agg(event_id ORDER BY event_id) FROM kv_events").Scan(&left))
	require.Equal(t, []int64{1, 2, 3, 4, 11, 12, 13, 14, 21, 22, 23, 24}, left)
	tracer.mu.Lock()
	defer tracer.mu.Unlock()
	require.Equal(t, [][2]int64{{0, 0}, {2, 2}, {4, 4}, {6, 6}, {8, 8}}, tracer.cursors,
		"each batch resumes after the last event the previous one examined")
}

// Fenced compaction selects deletable events outside the epoch guard and
// deletes them under it; the delete re-checks kv_latest.
func TestCompactionSweepSelectThenDelete(t *testing.T) {
	t.Parallel()
	ctx, pool := phase1Pool(t)
	_, err := pool.Exec(ctx, `
		INSERT INTO kv_events VALUES
			('K1',1,1,0),('K2',2,2,0),
			('D1',5,5,0),('D2',6,6,0),('D3',7,7,0),
			('K1',11,11,1),('K2',12,12,2),
			('K1',21,21,11),('K2',22,22,12);
		INSERT INTO kv_latest VALUES ('K1',21,0,21,11),('K2',22,0,22,12)`)
	require.NoError(t, err)

	var lastRevision, lastEventID *int64
	var candidates int64
	var revisions, eventIDs []int64
	require.NoError(t, pool.QueryRow(ctx, buildEventSweepSelectionQuery(productionCompactionTables), int64(10), int64(0), int64(0), 100).
		Scan(&lastRevision, &lastEventID, &candidates, &revisions, &eventIDs))
	require.Equal(t, int64(5), candidates)
	require.Equal(t, int64(7), *lastRevision)
	require.Equal(t, []int64{5, 6, 7}, eventIDs, "kept: 1 and 2 are previous values of retained events")
	require.Equal(t, []int64{5, 6, 7}, revisions)

	// A selected event that kv_latest references by the time of the delete
	// survives it.
	_, err = pool.Exec(ctx, `INSERT INTO kv_latest VALUES ('D2',6,0,6,0)`)
	require.NoError(t, err)
	tag, err := pool.Exec(ctx, buildEventSweepDeleteQuery(productionCompactionTables), revisions, eventIDs)
	require.NoError(t, err)
	require.Equal(t, int64(2), tag.RowsAffected())
	var left []int64
	require.NoError(t, pool.QueryRow(ctx, "SELECT array_agg(event_id ORDER BY event_id) FROM kv_events").Scan(&left))
	require.Equal(t, []int64{1, 2, 6, 11, 12, 21, 22}, left)

	var none []int64
	require.NoError(t, pool.QueryRow(ctx, buildEventSweepSelectionQuery(productionCompactionTables), int64(10), *lastRevision, *lastEventID, 100).
		Scan(&lastRevision, &lastEventID, &candidates, &revisions, &none))
	require.Zero(t, candidates)
	require.Nil(t, lastRevision)
	require.Empty(t, none)
}

// A tombstone stays until the event before it is gone or is a tombstone,
// in every compaction query: a read at or after the compacted revision
// takes a key's last event at or before it, and must not find a put the
// tombstone covered. The delete re-checks, whatever it was asked to delete.
func TestCompactionKeepsTombstoneAfterPut(t *testing.T) {
	t.Parallel()
	ctx, pool := phase1Pool(t)
	// Z: put 1, tombstone 2. W: put 3, tombstone 4, put 5, tombstone 6.
	// V: tombstone 7 (its puts already compacted). No kv_latest rows.
	_, err := pool.Exec(ctx, `INSERT INTO kv_events (key, revision, event_id, prev_event_id, event_type) VALUES
		('Z',1,1,0,0),('Z',2,2,1,1),
		('W',3,3,0,0),('W',4,4,3,1),('W',5,5,0,0),('W',6,6,5,1),
		('V',7,7,0,1)`)
	require.NoError(t, err)
	left := func() []int64 {
		t.Helper()
		var ids []int64
		require.NoError(t, pool.QueryRow(ctx, "SELECT COALESCE(array_agg(event_id ORDER BY event_id), '{}') FROM kv_events").Scan(&ids))
		return ids
	}

	// The delete keeps tombstones whose previous event is a put, even when
	// asked to delete them in the same statement as that put.
	all := []int64{1, 2, 3, 4, 5, 6, 7}
	tx, err := pool.Begin(ctx)
	require.NoError(t, err)
	phase1Rollback(t, tx)
	_, err = tx.Exec(ctx, buildEventSweepDeleteQuery(productionCompactionTables), all, all)
	require.NoError(t, err)
	var afterDelete []int64
	require.NoError(t, tx.QueryRow(ctx, "SELECT array_agg(event_id ORDER BY event_id) FROM kv_events").Scan(&afterDelete))
	require.Equal(t, []int64{2, 4, 6}, afterDelete)
	require.NoError(t, tx.Rollback(ctx))

	// The selections leave them out.
	var lastRevision, lastEventID *int64
	var candidates int64
	var revisions, eventIDs []int64
	require.NoError(t, pool.QueryRow(ctx, buildEventSweepSelectionQuery(productionCompactionTables), int64(10), int64(0), int64(0), 100).
		Scan(&lastRevision, &lastEventID, &candidates, &revisions, &eventIDs))
	require.Equal(t, int64(7), candidates)
	require.Equal(t, []int64{1, 3, 5, 7}, eventIDs)
	var keys [][]byte
	require.NoError(t, pool.QueryRow(ctx, buildUnreferencedCandidatesQuery(productionCompactionTables), int64(10), int64(0), int64(0), 100).
		Scan(&lastRevision, &lastEventID, &candidates, &revisions, &eventIDs, &keys))
	require.Equal(t, []int64{1, 3, 5, 7}, eventIDs)

	// The probe used where the statements leave tombstone order out keeps
	// the same tombstones back.
	probed := compactionTables{events: "kv_events", latest: "kv_latest", probeTombstoneOrder: true}
	gotRevisions, gotIDs, err := probeTombstoneOrder(ctx, pool, probed, slices.Clone(all), slices.Clone(all))
	require.NoError(t, err)
	require.Equal(t, []int64{1, 3, 5, 7}, gotIDs)
	require.Equal(t, []int64{1, 3, 5, 7}, gotRevisions)
	gotRevisions, gotIDs, err = probeTombstoneOrder(ctx, pool, probed, []int64{2, 7}, []int64{2, 7})
	require.NoError(t, err)
	require.Equal(t, []int64{7}, gotIDs, "only the tombstone right after a put is kept back")
	require.Equal(t, []int64{7}, gotRevisions)
	_, gotIDs, err = probeTombstoneOrder(ctx, pool, probed, nil, nil)
	require.NoError(t, err)
	require.Empty(t, gotIDs)

	// The orphan sweep (also the unfenced incremental path) deletes the
	// puts and V's lone tombstone, then the remaining tombstones.
	var deleted int64
	require.NoError(t, pool.QueryRow(ctx, buildOrphanSweepQuery(productionCompactionTables), int64(10), int64(0), int64(0), 100).
		Scan(&lastRevision, &lastEventID, &candidates, &deleted))
	require.Equal(t, int64(4), deleted)
	require.Equal(t, []int64{2, 4, 6}, left())
	require.NoError(t, pool.QueryRow(ctx, buildOrphanSweepQuery(productionCompactionTables), int64(10), int64(0), int64(0), 100).
		Scan(&lastRevision, &lastEventID, &candidates, &deleted))
	require.Equal(t, int64(3), deleted, "a tombstone after another tombstone, or after nothing, goes")
	require.Empty(t, left())
}

// Fenced compaction deletes tombstones under the shared epoch guard, so a
// writer may hold a tombstoned key, or make it live, while the delete runs.
// The delete must neither wait for the writer (a multi-key batch could
// deadlock with it) nor delete the writer's live row; the earlier
// key IN (subquery) form did both.
func TestFencedTombstoneDeleteSkipsRevivedKey(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		query    string
		arg      any
		blocks   bool
		wantLive int
	}{
		{"production", fencedTombstoneDeleteQuery, [][]byte{[]byte("A"), []byte("B")}, false, 1},
		{"key IN subquery", `DELETE FROM kv_latest WHERE key IN (SELECT key FROM kv_latest WHERE event_type=1 AND revision<$1 ORDER BY key LIMIT $2)`, 10, true, 0},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx, pool := phase1Pool(t)
			_, err := pool.Exec(ctx, "INSERT INTO kv_latest VALUES ('A',5,1,5,0),('B',4,1,4,0)")
			require.NoError(t, err)
			writer, err := pool.Begin(ctx)
			require.NoError(t, err)
			phase1Rollback(t, writer)
			_, err = writer.Exec(ctx, `INSERT INTO kv_latest VALUES ('A',20,0,20,0)
				ON CONFLICT(key) DO UPDATE SET revision=EXCLUDED.revision,event_type=0,event_id=20`)
			require.NoError(t, err)
			compactor, err := pool.Acquire(ctx)
			require.NoError(t, err)
			defer compactor.Release()
			deleted := make(chan error, 1)
			var rows int64
			go func() { // Shutdown: the writer commits below, unblocking a waiting delete.
				tag, err := compactor.Exec(ctx, tc.query, int64(10), tc.arg)
				rows = tag.RowsAffected()
				deleted <- err
			}()
			if tc.blocks {
				phase1WaitEdge(t, ctx, pool, compactor.Conn().PgConn().PID(), writer.Conn().PgConn().PID())
			} else {
				select {
				case err := <-deleted:
					require.NoError(t, err)
					deleted <- nil
				case <-time.After(3 * time.Second):
					t.Fatal("the delete must not wait for the writer")
				}
			}
			require.NoError(t, writer.Commit(ctx))
			require.NoError(t, <-deleted)
			var live int
			require.NoError(t, pool.QueryRow(ctx, "SELECT count(*) FROM kv_latest WHERE key='A' AND revision=20 AND event_type=0").Scan(&live))
			require.Equal(t, tc.wantLive, live)
			require.Equal(t, int64(2-tc.wantLive), rows, "B is deleted either way")
		})
	}
}

// A writer that commits after the delete's snapshot but before the delete
// reaches the row: the delete must re-check the row it deletes, not the
// snapshot's tombstone. The production query does, through its key join
// and FOR UPDATE; the earlier key IN (subquery) form deleted the revived row.
func TestFencedTombstoneDeleteRechecksCommittedRevival(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, query, pauseAt string
		arg                  any
		wantLive             int
	}{
		{"production", fencedTombstoneDeleteQuery, "WHERE event_type = 1", [][]byte{[]byte("A"), []byte("B")}, 1},
		{"key IN subquery", `DELETE FROM kv_latest WHERE key IN (SELECT key FROM kv_latest WHERE event_type=1 AND revision<$1 ORDER BY key LIMIT $2)`, "WHERE event_type=1", 10, 0},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx, pool := phase1Pool(t)
			_, err := pool.Exec(ctx, "INSERT INTO kv_latest VALUES ('A',5,1,5,0),('B',4,1,4,0)")
			require.NoError(t, err)
			var barrierKey int64
			require.NoError(t, pool.QueryRow(ctx, "SELECT oid::bigint FROM pg_namespace WHERE nspname=current_schema()").Scan(&barrierKey))
			// Pause the delete's candidate scan after it has taken its snapshot,
			// before it locks or deletes any row.
			_, err = pool.Exec(ctx, fmt.Sprintf(`CREATE FUNCTION pause_scan() RETURNS boolean LANGUAGE plpgsql VOLATILE AS $$
				BEGIN PERFORM pg_advisory_lock_shared(%d::bigint); PERFORM pg_advisory_unlock_shared(%d::bigint); RETURN true; END $$`, barrierKey, barrierKey))
			require.NoError(t, err)
			barrier, err := pool.Acquire(ctx)
			require.NoError(t, err)
			defer barrier.Release()
			_, err = barrier.Exec(ctx, "SELECT pg_advisory_lock($1)", barrierKey)
			require.NoError(t, err)
			defer func() { _, _ = barrier.Exec(context.Background(), "SELECT pg_advisory_unlock_all()") }()
			paused := strings.Replace(tc.query, tc.pauseAt, "WHERE pause_scan() AND "+strings.TrimPrefix(tc.pauseAt, "WHERE "), 1)
			require.NotEqual(t, tc.query, paused)
			compactor, err := pool.Acquire(ctx)
			require.NoError(t, err)
			defer compactor.Release()
			deleted := make(chan error, 1)
			var rows int64
			go func() { // Shutdown: the barrier is released below.
				tag, err := compactor.Exec(ctx, paused, int64(10), tc.arg)
				rows = tag.RowsAffected()
				deleted <- err
			}()
			phase1WaitEdge(t, ctx, pool, compactor.Conn().PgConn().PID(), barrier.Conn().PgConn().PID())
			_, err = pool.Exec(ctx, `UPDATE kv_latest SET revision=20,event_type=0,event_id=20 WHERE key='A'`)
			require.NoError(t, err)
			_, err = barrier.Exec(ctx, "SELECT pg_advisory_unlock($1)", barrierKey)
			require.NoError(t, err)
			require.NoError(t, <-deleted)
			var live int
			require.NoError(t, pool.QueryRow(ctx, "SELECT count(*) FROM kv_latest WHERE key='A' AND revision=20 AND event_type=0").Scan(&live))
			require.Equal(t, tc.wantLive, live)
			require.Equal(t, int64(2-tc.wantLive), rows, "B is deleted either way")
		})
	}
}
