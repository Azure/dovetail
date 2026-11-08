// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// All candidate qualification exercises the production query, not a SQL copy.
func candidateOrphanQuery(t compactionTables) string {
	return buildOrphanSweepQuery(t)
}

// Frozen pre-optimization SQL keeps before/after comparisons independent. It
// predates the removal of the watch index, so it still anti-joins the
// fixture's kv_watch_index table (created only in these isolated test schemas).
func legacyOrphanQuery(t compactionTables) string {
	return fmt.Sprintf(`WITH candidates AS MATERIALIZED (
		SELECT revision,event_id FROM %s WHERE revision<$1 AND (revision,event_id)>($2,$3)
		ORDER BY revision,event_id LIMIT $4
	), deleted AS (
		DELETE FROM %s e USING candidates c WHERE e.revision=c.revision AND e.event_id=c.event_id
		AND NOT EXISTS(SELECT 1 FROM %s l WHERE l.key=e.key AND (l.event_id=e.event_id OR l.prev_event_id=e.event_id))
		AND NOT EXISTS(SELECT 1 FROM %s w WHERE w.prev_event_id=e.event_id)
		RETURNING e.revision,e.event_id
	) SELECT
		(SELECT revision FROM candidates ORDER BY revision DESC,event_id DESC LIMIT 1),
		(SELECT event_id FROM candidates ORDER BY revision DESC,event_id DESC LIMIT 1),
		(SELECT count(*) FROM candidates),(SELECT count(*) FROM deleted)`, t.events, t.events, t.latest, "kv_watch_index")
}

func TestOrphanSweepQueryShape(t *testing.T) {
	t.Parallel()
	query := buildOrphanSweepQuery(productionCompactionTables)
	require.NotEqual(t, legacyOrphanQuery(productionCompactionTables), query)
	require.Contains(t, query, "eligible AS MATERIALIZED")
	require.Contains(t, query, "SELECT e.revision, e.event_id, e.key")
	require.Contains(t, query, "USING eligible c")
	require.Contains(t, query, "SELECT COUNT(*) FROM candidates")
	require.Contains(t, query, "SELECT COUNT(*) FROM deleted")
}

type orphanQueryPool struct {
	*pgxpool.Pool
	expected, replacement string
	calls                 int
	failCommit            bool
}

func (p *orphanQueryPool) Begin(ctx context.Context) (pgx.Tx, error) {
	tx, err := p.Pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return &orphanQueryTx{Tx: tx, pool: p}, nil
}

type orphanQueryTx struct {
	pgx.Tx
	pool *orphanQueryPool
}

func (t *orphanQueryTx) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	if sql != t.pool.expected {
		panic("unexpected SQL in orphan query substitution")
	}
	t.pool.calls++
	return t.Tx.QueryRow(ctx, t.pool.replacement, args...)
}

func (t *orphanQueryTx) Commit(ctx context.Context) error {
	if t.pool.failCommit {
		return errors.New("injected commit failure")
	}
	return t.Tx.Commit(ctx)
}

func orphanQueryFixture(t *testing.T, ctx context.Context, partitions bool) *pgxpool.Pool {
	t.Helper()
	if testing.Short() || os.Getenv("DOVETAIL_TEST_DSN") == "" {
		t.Skip("requires explicit isolated PostgreSQL DSN")
	}
	cfg, err := pgxpool.ParseConfig(os.Getenv("DOVETAIL_TEST_DSN"))
	require.NoError(t, err)
	for _, host := range append([]string{cfg.ConnConfig.Host}, func() []string {
		var hosts []string
		for _, f := range cfg.ConnConfig.Fallbacks {
			hosts = append(hosts, f.Host)
		}
		return hosts
	}()...) {
		require.True(t, host == "localhost" || host == "127.0.0.1" || host == "::1" || strings.HasPrefix(host, "/"), "local test database required")
	}
	schema := "orphan_query_" + rand.Text()
	cfg.ConnConfig.RuntimeParams["search_path"] = pgx.Identifier{schema}.Sanitize()
	cfg.ConnConfig.RuntimeParams["statement_timeout"] = "10s"
	cfg.MaxConns, cfg.MinConns, cfg.MinIdleConns = 4, 0, 0
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	_, err = pool.Exec(ctx, "CREATE SCHEMA "+pgx.Identifier{schema}.Sanitize())
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, err := pool.Exec(ctx, "DROP SCHEMA "+pgx.Identifier{schema}.Sanitize()+" CASCADE")
		assert.NoError(t, err)
	})
	suffix := ""
	if partitions {
		suffix = " PARTITION BY HASH(event_id)"
	}
	_, err = pool.Exec(ctx, `CREATE TABLE kv_events(revision bigint,event_id bigint,key bytea,value bytea,prev_event_id bigint NOT NULL DEFAULT 0,PRIMARY KEY(revision,event_id))`+suffix)
	require.NoError(t, err)
	if partitions {
		for i := range 32 {
			_, err = pool.Exec(ctx, fmt.Sprintf("CREATE TABLE events_p%d PARTITION OF kv_events FOR VALUES WITH(MODULUS 32,REMAINDER %d)", i, i))
			require.NoError(t, err)
		}
	}
	_, err = pool.Exec(ctx, `CREATE INDEX ON kv_events(key); CREATE INDEX ON kv_events(key,revision);
		CREATE INDEX ON kv_events(revision); CREATE INDEX ON kv_events(event_id);
		CREATE TABLE kv_latest(key bytea PRIMARY KEY,event_id bigint,prev_event_id bigint) WITH(fillfactor=70);
		CREATE TABLE kv_watch_index(prev_event_id bigint); CREATE INDEX ON kv_watch_index(prev_event_id)`)
	require.NoError(t, err)
	return pool
}

func TestOrphanCandidateCursorAndReferences(t *testing.T) {
	t.Parallel()
	for _, partitioned := range []bool{false, true} {
		for _, candidate := range []bool{false, true} {
			t.Run(fmt.Sprintf("partitioned=%t/candidate=%t", partitioned, candidate), func(t *testing.T) {
				t.Parallel()
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancel()
				pool := orphanQueryFixture(t, ctx, partitioned)
				_, err := pool.Exec(ctx, `INSERT INTO kv_events VALUES(1,1,'A','x',0),(1,2,'B','x',0),(2,3,'C','x',0),(2,4,'D','x',0),(10,5,'C','x',3);
					INSERT INTO kv_latest VALUES('A',1,0),('B',999,2); INSERT INTO kv_watch_index VALUES(3)`)
				require.NoError(t, err)
				q := buildOrphanSweepQuery(productionCompactionTables)
				wrapped := &orphanQueryPool{Pool: pool, expected: q, replacement: legacyOrphanQuery(productionCompactionTables)}
				if candidate {
					wrapped.replacement = candidateOrphanQuery(productionCompactionTables)
				}
				s := &Store{compactionWorkMem: "4MB"}
				for i, wantID := range []int64{2, 4, 0} {
					require.NoError(t, s.sweepOrphanEventRows(ctx, wrapped, productionCompactionTables, int64(10+i), 2))
					require.Equal(t, wantID, s.orphanSweepEventID)
					require.Equal(t, []int64{1, 2, 0}[i], s.orphanSweepRevision)
					if i < 2 {
						require.Equal(t, int64(10), s.orphanSweepBoundary)
					}
				}
				var survivors []int64
				require.NoError(t, pool.QueryRow(ctx, "SELECT array_agg(event_id ORDER BY event_id) FROM kv_events").Scan(&survivors))
				require.Equal(t, []int64{1, 2, 3, 5}, survivors)
				require.Equal(t, 3, wrapped.calls)
				_, err = pool.Exec(ctx, "DELETE FROM kv_latest; DELETE FROM kv_watch_index")
				require.NoError(t, err)
				wrapped.failCommit = true
				require.ErrorContains(t, s.sweepOrphanEventRows(ctx, wrapped, productionCompactionTables, 20, 10), "injected commit")
				require.Zero(t, s.orphanSweepEventID)
				require.Zero(t, s.orphanSweepRevision)
				require.Equal(t, int64(1), s.compactionDeletedTotal.Load())
				require.Equal(t, int64(20), s.orphanSweepBoundary)
				require.NoError(t, pool.QueryRow(ctx, "SELECT array_agg(event_id ORDER BY event_id) FROM kv_events").Scan(&survivors))
				require.Equal(t, []int64{1, 2, 3, 5}, survivors, "failed commit must roll back all candidate deletions")
				wrapped.failCommit = false
				require.NoError(t, s.sweepOrphanEventRows(ctx, wrapped, productionCompactionTables, 20, 10))
				var n int
				require.NoError(t, pool.QueryRow(ctx, "SELECT count(*) FROM kv_events").Scan(&n))
				require.Zero(t, n)
			})
		}
	}
}

// The previous value of a key's first event at or after the boundary
// survives without any watch index row; an older version does not.
func TestOrphanSweepKeepsRetainedPrevious(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	pool := orphanQueryFixture(t, ctx, true)
	_, err := pool.Exec(ctx, `INSERT INTO kv_events VALUES(1,1,'K','x',0),(2,2,'K','x',1),(12,3,'K','x',2),(13,4,'K','x',3);
		INSERT INTO kv_latest VALUES('K',4,3)`)
	require.NoError(t, err)
	s := &Store{compactionWorkMem: "4MB"}
	require.NoError(t, s.sweepOrphanEventRows(ctx, pool, productionCompactionTables, 12, 10))
	var survivors []int64
	require.NoError(t, pool.QueryRow(ctx, "SELECT array_agg(event_id ORDER BY event_id) FROM kv_events").Scan(&survivors))
	require.Equal(t, []int64{2, 3, 4}, survivors)
}

func TestOrphanCandidateConcurrentTransitionAndCancel(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	pool := orphanQueryFixture(t, ctx, true)
	_, err := pool.Exec(ctx, "INSERT INTO kv_events VALUES(1,1,'A','x'); INSERT INTO kv_latest VALUES('A',1,0)")
	require.NoError(t, err)
	writer, err := pool.Begin(ctx)
	require.NoError(t, err)
	defer writer.Rollback(context.Background()) //nolint:errcheck
	_, err = writer.Exec(ctx, "INSERT INTO kv_events VALUES(2,2,'A','y'); UPDATE kv_latest SET event_id=2,prev_event_id=1 WHERE key='A'")
	require.NoError(t, err)
	wrapped := &orphanQueryPool{Pool: pool, expected: buildOrphanSweepQuery(productionCompactionTables), replacement: candidateOrphanQuery(productionCompactionTables)}
	s := &Store{}
	require.NoError(t, s.sweepOrphanEventRows(ctx, wrapped, productionCompactionTables, 10, 10))
	require.NoError(t, writer.Commit(ctx))
	s.resetOrphanSweep()
	require.NoError(t, s.sweepOrphanEventRows(ctx, wrapped, productionCompactionTables, 10, 10))
	var n int
	require.NoError(t, pool.QueryRow(ctx, "SELECT count(*) FROM kv_events").Scan(&n))
	require.Equal(t, 2, n, "current-to-previous transition must remain protected after commit")
	lock, err := pool.Begin(ctx)
	require.NoError(t, err)
	defer lock.Rollback(context.Background()) //nolint:errcheck
	_, err = lock.Exec(ctx, "LOCK kv_events IN ACCESS EXCLUSIVE MODE")
	require.NoError(t, err)
	short, done := context.WithTimeout(ctx, 50*time.Millisecond)
	defer done()
	before := s.orphanSweepEventID
	beforeRevision, beforeBoundary, beforeDeleted := s.orphanSweepRevision, s.orphanSweepBoundary, s.compactionDeletedTotal.Load()
	require.ErrorIs(t, s.sweepOrphanEventRows(short, wrapped, productionCompactionTables, 10, 10), context.DeadlineExceeded)
	require.Equal(t, before, s.orphanSweepEventID)
	require.Equal(t, beforeRevision, s.orphanSweepRevision)
	require.Equal(t, beforeBoundary, s.orphanSweepBoundary)
	require.Equal(t, beforeDeleted, s.compactionDeletedTotal.Load())
	require.NoError(t, lock.Rollback(ctx))
	require.NoError(t, s.sweepOrphanEventRows(ctx, wrapped, productionCompactionTables, 10, 10))
	require.Zero(t, s.orphanSweepBoundary, "retry of the empty final page must wrap")
}

func runOrphanPreparedSample(ctx context.Context, conn *pgxpool.Conn, name int, batch, cursor int, explain bool) (time.Duration, []byte, [4]int64, error) {
	var result [4]int64
	tx, err := conn.Begin(ctx)
	if err != nil {
		return 0, nil, result, err
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = tx.Rollback(cleanup)
	}()
	if _, err := tx.Exec(ctx, "SET LOCAL work_mem='256MB'; SET LOCAL statement_timeout='10s'"); err != nil {
		return 0, nil, result, err
	}
	query := fmt.Sprintf("EXECUTE orphan%d(100001,%d,%d,%d)", name, cursor, cursor, batch)
	started := time.Now()
	var plan []byte
	if explain {
		err = tx.QueryRow(ctx, "EXPLAIN (ANALYZE,BUFFERS,SETTINGS,FORMAT JSON) "+query, pgx.QueryExecModeSimpleProtocol).Scan(&plan)
	} else {
		var rev, id pgtype.Int8
		err = tx.QueryRow(ctx, query, pgx.QueryExecModeSimpleProtocol).Scan(&rev, &id, &result[2], &result[3])
		result[0], result[1] = rev.Int64, id.Int64
	}
	return time.Since(started), plan, result, err
}

// Timings roll back each DELETE to preserve logical rows, NOT physical/cache
// state. Alternate query order; these exploratory samples are not production SLOs.
func TestOrphanCandidatePreparedQualification(t *testing.T) {
	if testing.Short() || os.Getenv("DOVETAIL_ORPHAN_QUALIFY") != "1" {
		t.Skip("opt-in orphan qualification")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 9*time.Minute)
	defer cancel()
	for _, percent := range []int{0, 23, 100} {
		t.Run(fmt.Sprintf("orphans=%d", percent), func(t *testing.T) {
			pool := orphanQueryFixture(t, ctx, true)
			// Fixture generation is not a measured serving query. Permit two
			// minutes for deterministic payload generation, then restore 10s.
			setupConn, err := pool.Acquire(ctx)
			require.NoError(t, err)
			defer setupConn.Release()
			_, err = setupConn.Exec(ctx, "SET statement_timeout='120s'")
			require.NoError(t, err)
			_, err = setupConn.Exec(ctx, `INSERT INTO kv_events SELECT i,i,convert_to('key'||i,'UTF8'),
				decode((SELECT string_agg(md5(i::text||':'||j::text),'') FROM generate_series(1,128) j),'hex')
				FROM generate_series(1,100000) i`)
			require.NoError(t, err)
			_, err = setupConn.Exec(ctx, "SET statement_timeout='10s'")
			require.NoError(t, err)
			setupConn.Release()
			_, err = pool.Exec(ctx, `INSERT INTO kv_latest SELECT key,CASE WHEN event_id%3=0 THEN event_id ELSE -event_id END,
				CASE WHEN event_id%3=1 THEN event_id ELSE 0 END FROM kv_events WHERE event_id%100 >= $1 AND event_id%3<>2`, percent)
			require.NoError(t, err)
			_, err = pool.Exec(ctx, "INSERT INTO kv_watch_index SELECT event_id FROM kv_events WHERE event_id%100 >= $1 AND event_id%3=2", percent)
			require.NoError(t, err)
			// The same rows are protected for the current query by a retained
			// successor naming them as its previous value.
			_, err = pool.Exec(ctx, `INSERT INTO kv_events SELECT 100001+event_id,200000+event_id,key,'',event_id
				FROM kv_events WHERE event_id%100 >= $1 AND event_id%3=2`, percent)
			require.NoError(t, err)
			for i := range 32 {
				_, err = pool.Exec(ctx, fmt.Sprintf("ANALYZE events_p%d", i))
				require.NoError(t, err)
			}
			_, err = pool.Exec(ctx, "ANALYZE kv_events; ANALYZE kv_latest; ANALYZE kv_watch_index")
			require.NoError(t, err)
			conn, err := pool.Acquire(ctx)
			require.NoError(t, err)
			defer conn.Release()
			for _, mode := range []string{"force_custom_plan", "force_generic_plan"} {
				_, err = conn.Exec(ctx, "DEALLOCATE ALL; SET plan_cache_mode="+mode)
				require.NoError(t, err)
				queries := []string{legacyOrphanQuery(productionCompactionTables), candidateOrphanQuery(productionCompactionTables)}
				for i, q := range queries {
					_, err = conn.Exec(ctx, fmt.Sprintf("PREPARE orphan%d(bigint,bigint,bigint,int) AS %s", i, q))
					require.NoError(t, err)
				}
				for _, batch := range []int{1000, 10000} {
					for sample := range 7 {
						for order := range 2 {
							i := (sample + order) % 2
							cursor := 0
							if sample > 3 {
								cursor = 50000
							}
							elapsed, _, result, err := runOrphanPreparedSample(ctx, conn, i, batch, cursor, false)
							require.NoError(t, err)
							require.Equal(t, [4]int64{int64(cursor + batch), int64(cursor + batch), int64(batch), int64(batch * percent / 100)}, result)
							t.Logf("mode=%s batch=%d query=%d sample=%d cursor=%d ms=%.3f deleted=%d", mode, batch, i, sample, cursor, float64(elapsed.Microseconds())/1000, result[3])
						}
					}
					for i := range queries {
						_, plan, _, err := runOrphanPreparedSample(ctx, conn, i, batch, 50000, true)
						require.NoError(t, err)
						t.Logf("mode=%s batch=%d query=%d cursor=50000 plan=%s", mode, batch, i, plan)
					}
				}
			}
		})
	}
}
