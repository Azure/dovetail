// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"
)

func TestHistoryLimitBucket(t *testing.T) {
	t.Parallel()
	tests := []struct {
		limit, want int
	}{
		{limit: -1, want: -1},
		{limit: 0, want: 0},
		{limit: 1, want: 1},
		{limit: 4, want: 4},
		{limit: 5, want: 6},
		{limit: 6, want: 6},
		{limit: 7, want: 8},
		{limit: 9, want: 12},
		{limit: 13, want: 16},
		{limit: 511, want: 512},
		{limit: 512, want: 512},
		{limit: 513, want: 768},
		{limit: 769, want: 1024},
		{limit: 2049, want: 3072},
		{limit: 3073, want: 4096},
		{limit: 4095, want: 4096},
		{limit: 4096, want: 4096},
		{limit: 5000, want: 5000},
		{limit: 1 << 40, want: 1 << 40},
	}
	for _, tt := range tests {
		require.Equal(t, tt.want, historyLimitBucket(tt.limit), "limit %d", tt.limit)
	}
}

func TestHistoryLimitBucketInvariants(t *testing.T) {
	t.Parallel()
	buckets := map[int]struct{}{}
	for limit := 1; limit < historyLimitBucketMax; limit++ {
		bucket := historyLimitBucket(limit)
		require.GreaterOrEqual(t, bucket, limit)
		require.LessOrEqual(t, bucket, historyLimitBucketMax)
		require.Less(t, 2*(bucket-limit), limit, "less than limit/2 more rows")
		require.Equal(t, bucket, historyLimitBucket(bucket), "a bucket is its own bucket")
		buckets[bucket] = struct{}{}
	}
	require.LessOrEqual(t, len(buckets), 25)
}

func TestLimitHistorySQL(t *testing.T) {
	t.Parallel()
	const q = "SELECT x FROM t WHERE a > $1 AND b <= $2 ORDER BY a"
	tests := []struct {
		name     string
		limit    int
		wantSQL  string
		wantArgs []any
	}{
		{name: "unlimited", limit: 0, wantSQL: q, wantArgs: []any{1, 2}},
		{name: "small limit exact", limit: 3, wantSQL: q + " LIMIT 3", wantArgs: []any{1, 2}},
		{name: "bucket exact", limit: 512, wantSQL: q + " LIMIT 512", wantArgs: []any{1, 2}},
		{name: "rounded through CTE", limit: 511, wantSQL: "WITH h AS MATERIALIZED (" + q + " LIMIT 512) SELECT * FROM h LIMIT $3", wantArgs: []any{1, 2, 511}},
		{name: "rounded to 3*2^k", limit: 5, wantSQL: "WITH h AS MATERIALIZED (" + q + " LIMIT 6) SELECT * FROM h LIMIT $3", wantArgs: []any{1, 2, 5}},
		{name: "scan limit exact", limit: 5000, wantSQL: q + " LIMIT 5000", wantArgs: []any{1, 2}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			gotSQL, gotArgs := limitHistorySQL(q, []any{1, 2}, tt.limit)
			require.Equal(t, tt.wantSQL, gotSQL)
			require.Equal(t, tt.wantArgs, gotArgs)
		})
	}
}

func TestForEachEventInRevisionRangeFilteredAfterLimitsQuery(t *testing.T) {
	t.Parallel()
	tx := &replayCursorTestTx{rows: &replayCursorTestRows{}}
	snapshot := &Snapshot{tx: tx}
	err := snapshot.ForEachEventInRevisionRangeFilteredAfter(t.Context(), 10, 20, 7, 300, []byte("/a/"), []byte("/a0"), func(*backend.Event) bool { return true })
	require.NoError(t, err)
	require.True(t, strings.HasPrefix(tx.query, "WITH h AS MATERIALIZED ("), tx.query)
	require.True(t, strings.HasSuffix(tx.query, " ORDER BY e.revision, e.event_id LIMIT 384) SELECT * FROM h LIMIT $6"), tx.query)
	require.Equal(t, []any{int64(10), int64(20), int64(7), []byte("/a/"), []byte("/a0"), 300}, tx.args)
}

// populateHashHistoryFixture fills a hash-layout kv_events with versions
// events of each of keys keys at consecutive revisions, each naming its
// previous event.
func populateHashHistoryFixture(t *testing.T, pool *pgxpool.Pool, keys, versions int) {
	t.Helper()
	ctx := t.Context()
	_, err := pool.Exec(ctx, `
		INSERT INTO kv_events (event_id, revision, key, value, event_type, create_revision, mod_revision, version, prev_event_id)
		OVERRIDING SYSTEM VALUE
		SELECT i, i, convert_to('k/' || lpad((i % $1)::text, 6, '0'), 'UTF8'), convert_to(repeat('v', 100), 'UTF8'), 0,
		       ((i - 1) % $1 + 1), i, (i - 1) / $1 + 1,
		       CASE WHEN i > $1 THEN i - $1 ELSE 0 END
		FROM generate_series(1, $2::bigint) i`, keys, keys*versions)
	require.NoError(t, err)
	_, err = pool.Exec(ctx, `ANALYZE kv_events`)
	require.NoError(t, err)
}

// TestForEachEventInRevisionRangeFilteredAfterPagesExactly pages through real
// kv_events layouts with limits that are and are not their own buckets. Each
// page must return exactly its limit's rows, as a literal LIMIT would, even
// when its query's LIMIT is the larger bucket; and page sizes from 1 to 700
// must prepare few distinct statements.
func TestForEachEventInRevisionRangeFilteredAfterPagesExactly(t *testing.T) {
	t.Parallel()
	for _, layout := range []kvEventsLayout{kvEventsLayoutRangePartitioned, kvEventsLayoutHashPartitioned} {
		t.Run(string(layout), func(t *testing.T) {
			t.Parallel()
			pool := schemaTestDatabase(t)
			require.NoError(t, createSchema(pool, 1000, layout))
			if layout == kvEventsLayoutRangePartitioned {
				populateRangeLookupFixture(t, pool, 50, 16)
			} else {
				populateHashHistoryFixture(t, pool, 50, 16)
			}
			ctx := t.Context()
			conn, err := pool.Acquire(ctx)
			require.NoError(t, err)
			defer conn.Release()
			tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
			require.NoError(t, err)
			defer func() { _ = tx.Rollback(ctx) }()
			snapshot := &Snapshot{tx: tx, rangeLayout: layout == kvEventsLayoutRangePartitioned}
			type cursor struct{ revision, eventID int64 }
			scan := func(after cursor, limit int, key, rangeEnd []byte) []cursor {
				var got []cursor
				require.NoError(t, snapshot.ForEachEventInRevisionRangeFilteredAfter(ctx, after.revision, 1<<40, after.eventID, limit, key, rangeEnd, func(e *backend.Event) bool {
					got = append(got, cursor{e.Revision, e.EventID})
					return true
				}))
				return got
			}
			for _, shape := range []struct {
				name          string
				key, rangeEnd []byte
			}{
				{name: "all"},
				{name: "prefix", key: []byte("k/00001"), rangeEnd: []byte("k/00002")},
			} {
				all := scan(cursor{}, 0, shape.key, shape.rangeEnd)
				require.NotEmpty(t, all)
				for _, limit := range []int{1, 4, 5, 7, 100, 383, 385, 511, 700, 5000} {
					var paged []cursor
					after := cursor{}
					for {
						page := scan(after, limit, shape.key, shape.rangeEnd)
						require.Len(t, page, min(limit, len(all)-len(paged)), "%s limit %d", shape.name, limit)
						paged = append(paged, page...)
						if len(page) < limit {
							break
						}
						after = page[len(page)-1]
					}
					require.Equal(t, all, paged, "%s limit %d", shape.name, limit)
				}
			}

			countStatements := func() int {
				var n int
				require.NoError(t, tx.QueryRow(ctx, `SELECT count(*) FROM pg_prepared_statements`).Scan(&n))
				return n
			}
			before := countStatements()
			for limit := 1; limit <= 700; limit++ {
				require.Len(t, scan(cursor{}, limit, nil, nil), limit)
			}
			require.LessOrEqual(t, countStatements()-before, 40, "700 page sizes share few statements")
		})
	}
}
