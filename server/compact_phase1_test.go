// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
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
		CREATE TABLE kv_events (key BYTEA, revision BIGINT, event_id BIGINT, PRIMARY KEY(revision,event_id));
		CREATE TABLE kv_watch_index (revision BIGINT, prev_event_id BIGINT)`)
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
				INSERT INTO kv_events VALUES ('A',5,5),('Z',7,7);
				INSERT INTO kv_watch_index VALUES (6,0)`)
			require.NoError(t, err)
			writer, err := pool.Begin(ctx)
			require.NoError(t, err)
			phase1Rollback(t, writer)
			_, err = writer.Exec(ctx, "UPDATE kv_latest SET revision=revision WHERE key='A'")
			require.NoError(t, err)
			s := &Store{lastCleanedRevision: 3}
			short, cancel := context.WithTimeout(ctx, 2*time.Second)
			defer cancel()
			s.compactIncrementalEventRows(short, pool, 3, 10, 1)
			require.NoError(t, short.Err(), "locked rows must be skipped, not waited on")
			require.Equal(t, int64(3), atomic.LoadInt64(&s.lastCleanedRevision))
			require.Equal(t, int64(1), atomic.LoadInt64(&s.compactionDeletedTotal))
			var latest, events, watches int
			require.NoError(t, pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM kv_latest),(SELECT count(*) FROM kv_events),(SELECT count(*) FROM kv_watch_index)`).Scan(&latest, &events, &watches))
			require.Equal(t, 3, latest)
			require.Equal(t, 2, events, "Phase 3 must not run after deferral")
			require.Equal(t, 1, watches, "Phase 2 must not run after deferral")
			if resurrect {
				_, err = writer.Exec(ctx, "UPDATE kv_latest SET revision=20,event_type=0 WHERE key='A'")
				require.NoError(t, err)
			}
			require.NoError(t, writer.Commit(ctx))
			s.compactIncrementalEventRows(ctx, pool, 3, 10, 1)
			require.Equal(t, int64(10), atomic.LoadInt64(&s.lastCleanedRevision))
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
			wg.Add(1)
			// Shutdown: test cleanup cancels bounded SQL and joins before pool cleanup.
			go func() {
				defer wg.Done()
				complete, err := s.compactLatestTombstones(workerCtx, compactor, 10, 2)
				if err == nil && complete {
					err = errors.New("locked tombstone incorrectly considered complete")
				}
				compacted <- err
			}()
			phase1WaitEdge(t, ctx, pool, pid, barrier.Conn().PgConn().PID())
			writerPID := writer.Conn().PgConn().PID()
			wg.Add(1)
			// Shutdown: cancellation interrupts the UPSERT; cleanup joins then rolls back.
			go func() {
				defer wg.Done()
				_, err := writer.Exec(workerCtx, `INSERT INTO kv_latest VALUES ('A',20,0,20,0)
					ON CONFLICT(key) DO UPDATE SET revision=EXCLUDED.revision,event_type=0,event_id=20`)
				if err == nil {
					err = writer.Commit(workerCtx)
				}
				written <- err
			}()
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
				s := &Store{lastCleanedRevision: 3}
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
				require.Equal(t, int64(3), atomic.LoadInt64(&s.lastCleanedRevision))
				require.NoError(t, locker.Rollback(ctx))
				s.compactIncrementalEventRows(ctx, pool, 3, 10, 2)
				require.Equal(t, int64(10), atomic.LoadInt64(&s.lastCleanedRevision))
			})
		}
	}
}
