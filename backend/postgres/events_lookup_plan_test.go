// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"
)

// planRecorder records the statements a pool runs that read kv_events.
type planRecorder struct {
	mu         sync.Mutex
	statements []recordedStatement
}

type recordedStatement struct {
	sql  string
	args []any
}

func (r *planRecorder) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	if strings.Contains(data.SQL, "kv_events") {
		r.mu.Lock()
		r.statements = append(r.statements, recordedStatement{sql: data.SQL, args: data.Args})
		r.mu.Unlock()
	}
	return ctx
}

func (r *planRecorder) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func (r *planRecorder) take() []recordedStatement {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := r.statements
	r.statements = nil
	return out
}

// kvEventsSeqScan matches a sequential scan of kv_events or any partition.
var kvEventsSeqScan = regexp.MustCompile(`Seq Scan on kv_events(_r\d+|_live|_retained)?\b`)

// kvEventsLeafScan matches a scan of a tier-0 leaf.
var kvEventsLeafScan = regexp.MustCompile(`on kv_events_r\d`)

// populateRangeLookupFixture fills kv_events and kv_latest as the
// write path would: versions events of each of keys keys, spread over every initial tier-0 leaf,
// each naming its previous event (prev_event_id, prev_revision).
func populateRangeLookupFixture(t *testing.T, pool *pgxpool.Pool, keys, versions int) {
	t.Helper()
	ctx := t.Context()
	n := keys * versions
	// Revisions step so that the events span all the initial leaves.
	step := kvEventsRangeInitialPartitions * kvEventsRangeMinWidth / int64(n+1)
	_, err := pool.Exec(ctx, `
		INSERT INTO kv_events (event_id, revision, key, value, event_type, create_revision, mod_revision, version, prev_event_id, prev_revision)
		OVERRIDING SYSTEM VALUE
		SELECT i, i * $3, convert_to('k/' || lpad((i % $1)::text, 6, '0'), 'UTF8'), convert_to(repeat('v', 100), 'UTF8'), 0,
		       ((i - 1) % $1 + 1) * $3, i * $3, (i - 1) / $1 + 1,
		       CASE WHEN i > $1 THEN i - $1 ELSE 0 END, CASE WHEN i > $1 THEN (i - $1) * $3 ELSE 0 END
		FROM generate_series(1, $2::bigint) i`, keys, n, step)
	require.NoError(t, err)
	_, err = pool.Exec(ctx, `SELECT setval(pg_get_serial_sequence('kv_events', 'event_id'), $1)`, n)
	require.NoError(t, err)
	_, err = pool.Exec(ctx, `
		INSERT INTO kv_latest (key, event_id, revision, mod_revision, create_revision, lease_id, version, event_type, prev_event_id)
		SELECT DISTINCT ON (key) key, event_id, revision, mod_revision, create_revision, 0, version, event_type, prev_event_id
		FROM kv_events ORDER BY key, revision DESC`)
	require.NoError(t, err)
	// Survivors of retired leaves live in the retained partition: move the
	// first versions there, which kv_latest no longer names.
	_, err = pool.Exec(ctx, `UPDATE kv_events SET tier = 1 WHERE tier = 0 AND version = 1`)
	require.NoError(t, err)
	_, err = pool.Exec(ctx, `ANALYZE kv_events; ANALYZE kv_latest`)
	require.NoError(t, err)
}

// explainRecorded runs EXPLAIN ANALYZE of each recorded statement, in a
// transaction rolled back afterwards, and returns the plans.
func explainRecorded(t *testing.T, pool *pgxpool.Pool, statements []recordedStatement) []string {
	t.Helper()
	ctx := t.Context()
	var plans []string
	for _, st := range statements {
		tx, err := pool.Begin(ctx)
		require.NoError(t, err)
		args := st.args
		mode := []any{}
		if len(args) > 0 {
			if m, ok := args[0].(pgx.QueryExecMode); ok {
				mode, args = []any{m}, args[1:]
			}
		}
		rows, err := tx.Query(ctx, "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) "+st.sql, append(mode, args...)...)
		require.NoError(t, err, st.sql)
		lines, err := pgx.CollectRows(rows, pgx.RowTo[string])
		require.NoError(t, err, st.sql)
		require.NoError(t, tx.Rollback(ctx))
		plans = append(plans, strings.Join(lines, "\n"))
	}
	return plans
}

// TestRangeLayoutLookupPlans runs the read and maintenance paths that look
// up kv_events rows by event_id on a populated range-layout database, which
// has no index on event_id alone, and checks with EXPLAIN ANALYZE that each
// statement reads kv_events through indexes only, and that a point lookup by
// (revision, event_id) reads one tier-0 leaf: the others are pruned at
// planning or never executed.
func TestRangeLayoutLookupPlans(t *testing.T) {
	t.Parallel()
	base := schemaTestDatabase(t)
	require.NoError(t, createSchema(base, 1000, kvEventsLayoutRangePartitioned))
	const keys, versions = 20000, 6
	populateRangeLookupFixture(t, base, keys, versions)

	recorder := &planRecorder{}
	config := base.Config().Copy()
	config.ConnConfig.Tracer = recorder
	pool, err := pgxpool.NewWithConfig(t.Context(), config)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	b := &Backend{ctx: context.Background(), pool: pool, readPool: pool, kvEventsLayout: kvEventsLayoutRangePartitioned, acquireTimeout: 10 * time.Second}
	ctx := t.Context()

	var latestRevision, latestEventID, midRevision int64
	require.NoError(t, base.QueryRow(ctx, `SELECT revision, event_id FROM kv_latest WHERE key = 'k/000042'`).Scan(&latestRevision, &latestEventID))
	require.NoError(t, base.QueryRow(ctx, `SELECT revision FROM kv_events WHERE event_id = $1`, int64(keys*versions/2)).Scan(&midRevision))
	key := []byte("k/000042")

	type path struct {
		name string
		run  func(t *testing.T)
		// point marks a lookup of single events, which must read one leaf.
		point bool
	}
	snapshot := func(t *testing.T) *Snapshot {
		s, err := b.GetSnapshot(ctx)
		require.NoError(t, err)
		t.Cleanup(func() { _ = s.Close() })
		return s.(*Snapshot)
	}
	txn := func(t *testing.T) *Transaction {
		tx, err := pool.Begin(ctx)
		require.NoError(t, err)
		t.Cleanup(func() { _ = tx.Rollback(context.Background()) })
		return &Transaction{tx: tx, ctx: ctx, rangeLayout: true}
	}
	paths := []path{
		{name: "get latest direct", point: true, run: func(t *testing.T) {
			ev, ok, err := b.GetLatestEventDirect(ctx, key)
			require.NoError(t, err)
			require.True(t, ok)
			require.Equal(t, latestEventID, ev.EventID)
		}},
		{name: "range latest direct", run: func(t *testing.T) {
			rows, _, _, err := b.RangeLatestDirect(ctx, &backend.RangeQueryOptions{StartKey: []byte("k/0001"), EndKey: []byte("k/0002"), Limit: 50}, 0)
			require.NoError(t, err)
			require.Len(t, rows, 50)
		}},
		{name: "range latest direct at safe revision", run: func(t *testing.T) {
			rows, _, _, err := b.RangeLatestDirect(ctx, &backend.RangeQueryOptions{StartKey: []byte("k/0001"), EndKey: []byte("k/0002"), Limit: 50}, midRevision)
			require.NoError(t, err)
			require.Len(t, rows, 50)
		}},
		{name: "txn get latest", point: true, run: func(t *testing.T) {
			ev, err := txn(t).GetLatestEvent(ctx, key)
			require.NoError(t, err)
			require.Equal(t, latestEventID, ev.EventID)
		}},
		{name: "txn batch get latest", run: func(t *testing.T) {
			events, err := txn(t).BatchGetLatestEvents(ctx, [][]byte{key, []byte("k/000043")})
			require.NoError(t, err)
			require.Len(t, events, 2)
		}},
		{name: "txn events by ref", point: true, run: func(t *testing.T) {
			events, err := txn(t).BatchGetEventsByIDs(ctx, []backend.EventRef{{Revision: latestRevision, EventID: latestEventID}})
			require.NoError(t, err)
			require.Contains(t, events, latestEventID)
		}},
		{name: "snapshot range at revision", run: func(t *testing.T) {
			s := snapshot(t)
			entries, _, _, err := s.RangeAtRevisionWithOptions(ctx, midRevision, &backend.RangeQueryOptions{StartKey: []byte("k/0001"), EndKey: []byte("k/0002"), Limit: 20})
			require.NoError(t, err)
			require.Len(t, entries, 20)
			refs := make([]backend.EventRef, len(entries))
			for i, e := range entries {
				require.NotZero(t, e.Revision)
				refs[i] = backend.EventRef{Revision: e.Revision, EventID: e.EventID}
			}
			events, err := s.BatchGetEventsByIDs(ctx, refs)
			require.NoError(t, err)
			require.Len(t, events, len(entries))
		}},
		{name: "snapshot range at revision by mod revision", run: func(t *testing.T) {
			s := snapshot(t)
			entries, _, _, err := s.RangeAtRevisionWithOptions(ctx, midRevision, &backend.RangeQueryOptions{StartKey: []byte("k/0001"), EndKey: []byte("k/0002"), Limit: 20, SortTarget: backend.SortByMod})
			require.NoError(t, err)
			require.Len(t, entries, 20)
			for _, e := range entries {
				require.NotZero(t, e.Revision)
			}
		}},
		{name: "snapshot event by ref", point: true, run: func(t *testing.T) {
			ev, err := snapshot(t).GetEventByID(ctx, backend.EventRef{Revision: latestRevision, EventID: latestEventID})
			require.NoError(t, err)
			require.NotNil(t, ev)
		}},
		{name: "watch replay with prev kv", run: func(t *testing.T) {
			n := 0
			require.NoError(t, snapshot(t).ForEachEventInRevisionRange(ctx, midRevision, midRevision+2000, 0, func(ev *Event) bool {
				n++
				return true
			}))
			require.NotZero(t, n)
		}},
		{name: "watch replay filtered with prev kv", run: func(t *testing.T) {
			require.NoError(t, snapshot(t).ForEachEventInRevisionRangeFiltered(ctx, 1, midRevision*2, 0, key, nil, func(*Event) bool { return true }))
		}},
		{name: "delete candidates with prev kv", run: func(t *testing.T) {
			n, err := snapshot(t).ForEachDeleteCandidate(ctx, []byte("k/0001"), []byte("k/0002"), true, 50, func(*backend.DeleteCandidate) bool { return true })
			require.NoError(t, err)
			require.Equal(t, int64(50), n)
		}},
		{name: "survivor move and check", run: func(t *testing.T) {
			parts, err := b.KVEventsTierZeroPartitions(ctx)
			require.NoError(t, err)
			tx, err := pool.Begin(ctx)
			require.NoError(t, err)
			defer func() { _ = tx.Rollback(context.Background()) }()
			_, err = KVEventsMoveChunk(ctx, tx, KVEventsMoveCheckSQL, parts[0], parts[1].Lo, nil, 100, 0)
			require.NoError(t, err)
			_, err = KVEventsMoveChunk(ctx, tx, KVEventsSurvivorMoveSQL, parts[0], parts[1].Lo, nil, 100, 0)
			require.NoError(t, err)
		}},
	}
	for _, p := range paths {
		t.Run(p.name, func(t *testing.T) {
			recorder.take()
			p.run(t)
			statements := recorder.take()
			require.NotEmpty(t, statements)
			for i, plan := range explainRecorded(t, base, statements) {
				t.Logf("%s\n%s", statements[i].sql, plan)
				require.NotRegexp(t, kvEventsSeqScan, plan, "kv_events is read through indexes only")
				if p.point {
					// One tier-0 leaf and the retained partition are read.
					executed := 0
					for line := range strings.SplitSeq(plan, "\n") {
						if kvEventsLeafScan.MatchString(line) && !strings.Contains(line, "never executed") {
							executed++
						}
					}
					require.Equal(t, 1, executed, "a lookup by (revision, event_id) reads one tier-0 leaf:\n%s", plan)
					require.Contains(t, plan, "_pkey", "through the primary key")
				}
			}
		})
	}
}
