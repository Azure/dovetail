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
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/backend/postgres"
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
	_, err = pool.Exec(ctx, `CREATE TABLE kv_events(revision bigint,event_id bigint,key bytea,value bytea,prev_event_id bigint NOT NULL DEFAULT 0,event_type smallint NOT NULL DEFAULT 0,PRIMARY KEY(revision,event_id))`+suffix)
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

// The PrevKv successor lookup must stay one (key, revision) index probe per
// distinct candidate key, with eligibility probed as a hashed set, without
// statistics, with fresh statistics and with statistics from before the
// newest revisions, as custom and generic plans, with and without the
// selection's planner settings, and with a hot key in the batch. It catches
// per-candidate lookups (hot-key candidates x hot-key events) and bitmap or
// revision-index probes; it does not reproduce the primary-key plan that an
// equality on the key received on a loaded database without statistics
// (see firstSuccessorsCTE), which this fixture plans well.
func TestEventSweepSelectionHotKeyPlan(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	pool := orphanQueryFixture(t, ctx, true)
	// Four in five events are on one hot key; prev_event_id chains each key.
	insert := func(from, to int) {
		t.Helper()
		// Each key's latest existing event is computed once; a correlated
		// max() per inserted row timed out under -race with parallel tests.
		_, err := pool.Exec(ctx, `WITH prior AS (SELECT key, max(event_id) AS event_id FROM kv_events GROUP BY key)
			INSERT INTO kv_events(revision,event_id,key,value,prev_event_id)
			SELECT i, i, k, 'v', COALESCE(lag(i) OVER (PARTITION BY k ORDER BY i), p.event_id, 0)
			FROM (SELECT i, CASE WHEN i%5=0 THEN convert_to('k'||((i/5)%500),'UTF8') ELSE 'hot'::bytea END AS k
			      FROM generate_series($1::int,$2::int) i) s
			LEFT JOIN prior p ON p.key = s.k`, from, to)
		require.NoError(t, err)
		_, err = pool.Exec(ctx, `TRUNCATE kv_latest;
			INSERT INTO kv_latest SELECT DISTINCT ON (key) key, event_id, prev_event_id FROM kv_events ORDER BY key, revision DESC`)
		require.NoError(t, err)
	}
	insert(1, 20000)
	query := buildEventSweepSelectionQuery(productionCompactionTables)
	const batch = 1000

	requirePlan := func(t *testing.T, state string, production bool, explain func() []string) {
		t.Helper()
		text := strings.Join(explain(), "\n")
		start, end, last := strings.Index(text, "CTE firsts"), strings.Index(text, "CTE ordered"), strings.Index(text, "CTE eligible")
		require.True(t, start >= 0 && end > start && last > end, "%s: plan must resolve successors in the firsts CTE, then tombstone order:\n%s", state, text)
		firsts := text[start:end]
		require.Contains(t, firsts, "Limit", "%s:\n%s", state, firsts)
		require.NotContains(t, firsts, "Bitmap", "%s:\n%s", state, firsts)
		require.Contains(t, text, "hashed SubPlan", "%s: eligibility must probe the firsts as a hashed set:\n%s", state, text)
		// A tombstone's previous event is found per candidate by a row
		// comparison on the (key, revision) index too (see
		// tombstoneOrderedCTE).
		ordered := text[end:last]
		require.Contains(t, ordered, "Nested Loop Left Join", "%s: the tombstone guard must probe per candidate:\n%s", state, ordered)
		require.Contains(t, ordered, "ROW(key, revision) < ROW(c.key, c.revision)", "%s: the tombstone guard must probe by row comparison:\n%s", state, ordered)
		for _, line := range strings.Split(ordered, "\n") {
			if production && strings.Contains(line, " on events_p") && strings.Contains(line, " o_") {
				require.Contains(t, line, "key_revision_idx", "%s: the tombstone guard must be a (key, revision) index scan:\n%s", state, ordered)
			}
		}
		for _, line := range strings.Split(firsts, "\n") {
			// n finds the first revision; m then reads the event at an exact
			// (key, revision), which any of the indexes serves.
			if production && strings.Contains(line, " on events_p") && strings.Contains(line, " n_") {
				require.Contains(t, line, "key_revision_idx", "%s: the first-revision probe must be a (key, revision) index scan:\n%s", state, firsts)
			}
			if strings.Contains(line, " n_") && strings.Contains(line, "_revision_idx") && !strings.Contains(line, "key_revision_idx") {
				require.Fail(t, "the successor lookup must not use the revision index", "%s:\n%s", state, firsts)
			}
		}
	}
	explainRows := func(conn interface {
		Query(context.Context, string, ...any) (pgx.Rows, error)
	}, sql string, args ...any) []string {
		rows, err := conn.Query(ctx, sql, args...)
		require.NoError(t, err)
		lines, err := pgx.CollectRows(rows, pgx.RowTo[string])
		require.NoError(t, err)
		return lines
	}
	// explainIn runs EXPLAIN in a transaction with the selection's planner
	// settings (production) or the defaults, as a custom or a generic plan.
	explainIn := func(production, generic bool, compacted int64) []string {
		tx, err := pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(ctx) }()
		if production {
			for _, guc := range fencedSelectionPlannerGUCs {
				_, err := tx.Exec(ctx, guc)
				require.NoError(t, err)
			}
		}
		if !generic {
			return explainRows(tx, "EXPLAIN (COSTS off) "+query, compacted, int64(0), int64(0), batch)
		}
		_, err = tx.Exec(ctx, "SET LOCAL plan_cache_mode = force_generic_plan")
		require.NoError(t, err)
		_, err = tx.Exec(ctx, "PREPARE sweep_generic(bigint,bigint,bigint,int) AS "+query)
		require.NoError(t, err)
		defer func() { _, _ = tx.Exec(ctx, "DEALLOCATE sweep_generic") }()
		return explainRows(tx, fmt.Sprintf("EXPLAIN (COSTS off) EXECUTE sweep_generic(%d,0,0,%d)", compacted, batch))
	}
	check := func(t *testing.T, state string, compacted int64) {
		t.Helper()
		for _, production := range []bool{true, false} {
			for _, generic := range []bool{false, true} {
				requirePlan(t, fmt.Sprintf("%s/production=%t/generic=%t", state, production, generic), production, func() []string {
					return explainIn(production, generic, compacted)
				})
			}
		}
		begin := time.Now()
		s := &Store{compactionWorkMem: "4MB"}
		last, lastID, candidates, _, eventIDs, err := selectCompactedEvents(ctx, pool, s.fencedSelectionGUCs(postgres.PGFlavorVanilla), productionCompactionTables, compacted, 0, 0, batch)
		require.NoError(t, err)
		require.Less(t, time.Since(begin), 5*time.Second, state)
		require.Equal(t, int64(batch), candidates, state)
		// Revisions 1..1000 each have a later event of their key below the
		// boundary, so none is a retained event's previous value.
		require.Len(t, eventIDs, batch, state)

		// Just below the boundary: the predecessor of each key's first event at
		// or after it is kept, and nothing else.
		var kept []int64
		require.NoError(t, pool.QueryRow(ctx, `SELECT array_agg(f.prev_event_id ORDER BY f.prev_event_id) FROM (
			SELECT DISTINCT ON (key) prev_event_id FROM kv_events WHERE revision >= $1 ORDER BY key, revision, event_id) f
			WHERE f.prev_event_id > $1 - 1000`, compacted).Scan(&kept))
		require.NotEmpty(t, kept, state)
		_, _, candidates, _, eventIDs, err = selectCompactedEvents(ctx, pool, s.fencedSelectionGUCs(postgres.PGFlavorVanilla), productionCompactionTables, compacted, compacted-1000, compacted-1000, 2*batch)
		require.NoError(t, err)
		_, _ = last, lastID
		require.Equal(t, int64(999), candidates, state)
		for _, id := range kept {
			require.NotContains(t, eventIDs, id, "%s: retained previous value %d selected", state, id)
		}
		require.Len(t, eventIDs, 999-len(kept), state)

		// The per-pass map path selects exactly what the single statement does,
		// with every key mapped, with none mapped (all probed), and with half.
		gucs := s.fencedSelectionGUCs(postgres.PGFlavorVanilla)
		firsts, err := firstSuccessorMap(ctx, pool, gucs, productionCompactionTables, compacted, fencedFirstSuccessorMapMaxKeys)
		require.NoError(t, err)
		half := make(map[string]int64)
		for key, prev := range firsts {
			if len(half) < len(firsts)/2 {
				half[key] = prev
			}
		}
		for _, cursor := range []int64{0, compacted - 1000} {
			_, _, wantCandidates, wantRevisions, wantIDs, err := selectCompactedEvents(ctx, pool, gucs, productionCompactionTables, compacted, cursor, cursor, 2*batch)
			require.NoError(t, err)
			for name, m := range map[string]map[string]int64{"mapped": firsts, "probed": {}, "half": half} {
				_, _, gotCandidates, gotRevisions, gotIDs, _, err := selectUnprotectedEvents(ctx, pool, gucs, productionCompactionTables, m, compacted, cursor, cursor, 2*batch)
				require.NoError(t, err)
				require.Equal(t, wantCandidates, gotCandidates, "%s/%s", state, name)
				require.Equal(t, wantIDs, gotIDs, "%s/%s", state, name)
				require.Equal(t, wantRevisions, gotRevisions, "%s/%s", state, name)
			}
		}
	}

	check(t, "no statistics", 15000)
	_, err := pool.Exec(ctx, "ANALYZE kv_events; ANALYZE kv_latest")
	require.NoError(t, err)
	check(t, "analyzed", 15000)
	// Statistics from before the newest revisions: the histogram ends at
	// 20000 while the boundary moves past it.
	insert(20001, 60000)
	check(t, "stale statistics", 50000)
}

// Reproduces the mid-load plan flip seen under sustained uniform CAS load:
// autovacuum analyzes each kv_events partition (never the partitioned
// parent) early, revisions keep growing past the histogram, and the boundary
// then lies where the statistics predict almost no rows. A revision-bounded
// successor lookup was then planned on the revision index and read every
// event at or after the boundary for each key, for longer than a test step.
func TestEventSweepSelectionStaleStatistics(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	pool := orphanQueryFixture(t, ctx, false)
	// Production's layout: eight hash partitions of kv_events.
	_, err := pool.Exec(ctx, `DROP TABLE kv_events;
		CREATE TABLE kv_events(revision bigint,event_id bigint,key bytea,value bytea,prev_event_id bigint NOT NULL DEFAULT 0,event_type smallint NOT NULL DEFAULT 0,PRIMARY KEY(revision,event_id)) PARTITION BY HASH(event_id)`)
	require.NoError(t, err)
	for i := range 8 {
		_, err := pool.Exec(ctx, fmt.Sprintf("CREATE TABLE kv_events_p%02d PARTITION OF kv_events FOR VALUES WITH (MODULUS 8, REMAINDER %d) WITH (autovacuum_enabled=false)", i, i))
		require.NoError(t, err)
	}
	_, err = pool.Exec(ctx, `CREATE INDEX ON kv_events(revision); CREATE INDEX ON kv_events(key);
		CREATE INDEX ON kv_events(key,revision); CREATE INDEX ON kv_events(event_id)`)
	require.NoError(t, err)
	const keys = 10000
	insert := func(from, to int) {
		t.Helper()
		_, err := pool.Exec(ctx, `INSERT INTO kv_events(revision,event_id,key,value,prev_event_id)
			SELECT i, i, convert_to('/micro/cas/'||lpad((i%$3::int)::text,6,'0'),'UTF8'), repeat('x',100)::bytea,
			       CASE WHEN i > $3::int THEN i-$3::int ELSE 0 END
			FROM generate_series($1::int,$2::int) i`, from, to, keys)
		require.NoError(t, err)
	}
	insert(1, 150000)
	rows, err := pool.Query(ctx, `SELECT c.relname FROM pg_inherits i JOIN pg_class c ON c.oid=i.inhrelid
		WHERE i.inhparent = 'kv_events'::regclass`)
	require.NoError(t, err)
	partitions, err := pgx.CollectRows(rows, pgx.RowTo[string])
	require.NoError(t, err)
	require.Len(t, partitions, 8)
	for _, partition := range partitions {
		_, err := pool.Exec(ctx, "ANALYZE "+pgx.Identifier{partition}.Sanitize())
		require.NoError(t, err)
	}
	insert(150001, 373000)
	_, err = pool.Exec(ctx, `INSERT INTO kv_latest SELECT DISTINCT ON (key) key, event_id, prev_event_id FROM kv_events ORDER BY key, revision DESC`)
	require.NoError(t, err)

	s := &Store{compactionWorkMem: "64MB"}
	begin := time.Now()
	_, _, candidates, _, eventIDs, err := selectCompactedEvents(ctx, pool, s.fencedSelectionGUCs(postgres.PGFlavorVanilla), productionCompactionTables, 326421, 0, 0, 10000)
	require.NoError(t, err, "the selection must finish within its timeout")
	t.Logf("selection took %s", time.Since(begin))
	require.Equal(t, int64(10000), candidates)
	require.Len(t, eventIDs, 10000, "revisions 1..10000 each have a later event below the boundary")

	// The per-pass first-successor map reads every event at or after the
	// boundary once; it too must finish within the selection timeout on stale
	// statistics, and the map path must select what the single statement
	// does, here at the boundary where the protected events are.
	gucs := s.fencedSelectionGUCs(postgres.PGFlavorVanilla)
	begin = time.Now()
	firsts, err := firstSuccessorMap(ctx, pool, gucs, productionCompactionTables, 326421, fencedFirstSuccessorMapMaxKeys)
	require.NoError(t, err)
	t.Logf("first-successor map took %s", time.Since(begin))
	require.Len(t, firsts, keys)
	_, _, want, _, wantIDs, err := selectCompactedEvents(ctx, pool, gucs, productionCompactionTables, 326421, 316421, 316421, 20000)
	require.NoError(t, err)
	_, _, got, _, gotIDs, _, err := selectUnprotectedEvents(ctx, pool, gucs, productionCompactionTables, firsts, 326421, 316421, 316421, 20000)
	require.NoError(t, err)
	require.Equal(t, want, got)
	require.Equal(t, wantIDs, gotIDs)
	require.Len(t, gotIDs, 0, "the last event of each key below the boundary is protected")
}

// Fenced compaction must run on every supported flavour: PostgreSQL settings
// go only to vanilla PostgreSQL and Citus (CockroachDB rejects work_mem and
// enable_incremental_sort), and no fenced compaction SQL may use ctid, which
// CockroachDB and YugabyteDB do not expose.
func TestFencedSelectionPortability(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		flavor  postgres.PGFlavor
		timeout time.Duration
		want    []string
	}{
		{"vanilla default", postgres.PGFlavorVanilla, 0, []string{
			"SET LOCAL work_mem = '256MB'", "SET LOCAL statement_timeout = '5000ms'", "SET LOCAL enable_incremental_sort = off"}},
		{"citus capped", postgres.PGFlavorCitus, time.Minute, []string{
			"SET LOCAL work_mem = '256MB'", "SET LOCAL statement_timeout = '60000ms'", "SET LOCAL statement_timeout = '5000ms'", "SET LOCAL enable_incremental_sort = off"}},
		{"vanilla lower", postgres.PGFlavorVanilla, 2 * time.Second, []string{
			"SET LOCAL work_mem = '256MB'", "SET LOCAL statement_timeout = '2000ms'", "SET LOCAL statement_timeout = '2000ms'", "SET LOCAL enable_incremental_sort = off"}},
		{"cockroach", postgres.PGFlavorCockroach, time.Minute, nil},
		{"yugabyte", postgres.PGFlavorYugabyte, time.Minute, nil},
		{"unknown", postgres.PGFlavorUnknown, time.Minute, nil},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s := &Store{compactionStatementTimeout: tc.timeout}
			require.Equal(t, tc.want, s.fencedSelectionGUCs(tc.flavor))
		})
	}
	for _, query := range []string{fencedTombstoneDeleteQuery, buildEventSweepSelectionQuery(productionCompactionTables), buildEventSweepDeleteQuery(productionCompactionTables)} {
		require.NotContains(t, strings.ToLower(query), "ctid")
	}
}

func TestNextFencedSelectionBatch(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name      string
		batch     int
		slowest   time.Duration
		batchSize int
		full      bool
		want      int
	}{
		{"overrun shrinks proportionally", 1000, 4 * fencedStatementTarget, 10000, true, 250},
		{"overrun stops at the minimum", 150, 10 * fencedStatementTarget, 10000, true, minFencedSelectionBatch},
		{"fast full batch doubles", 1000, fencedStatementTarget / 4, 10000, true, 2000},
		{"doubling stops at the batch size", 8000, fencedStatementTarget / 4, 10000, true, 10000},
		{"fast partial batch keeps its size", 1000, fencedStatementTarget / 4, 10000, false, 1000},
		{"on target keeps its size", 1000, fencedStatementTarget * 3 / 4, 10000, true, 1000},
		{"batch size below the minimum wins", 1000, 10 * fencedStatementTarget, 50, true, 50},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tc.want, nextFencedSelectionBatch(tc.batch, tc.slowest, tc.batchSize, tc.full))
		})
	}
}

// A key whose first event at or after the compacted revision is exactly at
// it, with an earlier event below it and a later one above: the earlier event
// is that first event's previous value, which only the first-successor map
// (not kv_latest) protects. A strict > in the map would lose it.
func TestFirstSuccessorMapBoundary(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	pool := orphanQueryFixture(t, ctx, true)
	_, err := pool.Exec(ctx, `INSERT INTO kv_events(revision,event_id,key,value,prev_event_id) VALUES
			(3,3,'K','x',0),(5,5,'K','x',3),(10,10,'K','x',5),(12,12,'K','x',10),
			(4,4,'M','x',0),(6,6,'M','x',4),(11,11,'M','x',6),
			(1,1,'L','x',0),(2,2,'L','x',1);
		INSERT INTO kv_latest VALUES ('K',12,10),('M',11,6),('L',2,1)`)
	require.NoError(t, err)
	s := &Store{compactionWorkMem: "4MB"}
	gucs := s.fencedSelectionGUCs(postgres.PGFlavorVanilla)
	firsts, err := firstSuccessorMap(ctx, pool, gucs, productionCompactionTables, 10, fencedFirstSuccessorMapMaxKeys)
	require.NoError(t, err)
	require.Equal(t, map[string]int64{"K": 5, "M": 6}, firsts)
	_, _, candidates, _, ids, _, err := selectUnprotectedEvents(ctx, pool, gucs, productionCompactionTables, firsts, 10, 0, 0, 100)
	require.NoError(t, err)
	require.Equal(t, int64(6), candidates)
	require.Equal(t, []int64{3, 4}, ids, "5 is the previous value of K's first event at the boundary; 6 and 1 are kv_latest's previous values, 2 its current event")
	_, _, _, _, want, err := selectCompactedEvents(ctx, pool, gucs, productionCompactionTables, 10, 0, 0, 100)
	require.NoError(t, err)
	require.Equal(t, want, ids)

	// The map's memory is bounded by keys.
	_, err = firstSuccessorMap(ctx, pool, gucs, productionCompactionTables, 10, 1)
	require.ErrorContains(t, err, "more than 1 keys")
}

func TestFencedPassFatal(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		err   error
		fatal bool
	}{
		{"admission closed", fmt.Errorf("delete: %w", backend.ErrRevisionAdmissionClosed), true},
		{"superseded token", backend.ErrRevisionToken, true},
		{"fencing inactive", backend.ErrRevisionFencingInactive, true},
		{"unknown outcome", fmt.Errorf("%w: %w", errFencedDelete, &backend.RevisionOutcomeError{Outcome: backend.RevisionOutcomeUnknown, Err: errors.New("commit")}), true},
		{"aborted delete", fmt.Errorf("%w: %w", errFencedDelete, &backend.RevisionOutcomeError{Outcome: backend.RevisionOutcomeAborted, Err: errors.New("statement")}), false},
		{"selection timeout", &pgconn.PgError{Code: "57014"}, false},
		{"cancelled", context.Canceled, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tc.fatal, fencedPassFatal(tc.err))
		})
	}
}
