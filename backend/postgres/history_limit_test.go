// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"math/bits"
	"net/url"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"
)

func TestLiteralHistoryLimit(t *testing.T) {
	t.Parallel()
	for _, limit := range []int{-1, 0, 1, 2, 3, 4, 6, 8, 12, 16, 24, 384, 512, 768, 2048, 3072, 4096, 6144, 8192, 1 << 40} {
		require.True(t, literalHistoryLimit(limit), "limit %d", limit)
	}
	for _, limit := range []int{5, 7, 9, 10, 11, 13, 18, 36, 383, 385, 511, 513, 1000, 2047, 4095, 4097, 5000, 8191} {
		require.False(t, literalHistoryLimit(limit), "limit %d", limit)
	}
	// Literal page limits stay few at any watcher buffer size.
	for _, n := range []int{4096, 1 << 20} {
		literal := 0
		for limit := 1; limit < n; limit++ {
			if literalHistoryLimit(limit) {
				literal++
			}
		}
		require.LessOrEqual(t, literal, 2*bits.Len(uint(n)), "literal limits below %d", n)
	}
}

func TestLimitHistorySQL(t *testing.T) {
	t.Parallel()
	const q = "SELECT x FROM t WHERE a > $1 AND b <= $2 ORDER BY a"
	tests := []struct {
		name     string
		limit    int
		fixed    bool
		mode     pgx.QueryExecMode
		wantSQL  string
		wantArgs []any
	}{
		{name: "unlimited", limit: 0, wantSQL: q, wantArgs: []any{1, 2}},
		{name: "small limit literal", limit: 3, wantSQL: q + " LIMIT 3", wantArgs: []any{1, 2}},
		{name: "power of two literal", limit: 512, wantSQL: q + " LIMIT 512", wantArgs: []any{1, 2}},
		{name: "three times a power of two literal", limit: 384, wantSQL: q + " LIMIT 384", wantArgs: []any{1, 2}},
		{name: "fixed scan limit literal", limit: 5000, fixed: true, wantSQL: q + " LIMIT 5000", wantArgs: []any{1, 2}},
		{name: "small fixed scan limit literal", limit: 1000, fixed: true, wantSQL: q + " LIMIT 1000", wantArgs: []any{1, 2}},
		{name: "other limit unnamed parameter", limit: 511, mode: pgx.QueryExecModeCacheDescribe, wantSQL: q + " LIMIT $3", wantArgs: []any{pgx.QueryExecModeCacheDescribe, 1, 2, 511}},
		{name: "large page limit unnamed parameter", limit: 5000, mode: pgx.QueryExecModeCacheDescribe, wantSQL: q + " LIMIT $3", wantArgs: []any{pgx.QueryExecModeCacheDescribe, 1, 2, 5000}},
		{name: "unnamed parameter without description cache", limit: 511, mode: pgx.QueryExecModeDescribeExec, wantSQL: q + " LIMIT $3", wantArgs: []any{pgx.QueryExecModeDescribeExec, 1, 2, 511}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			gotSQL, gotArgs := limitHistorySQL(q, []any{1, 2}, tt.limit, tt.fixed, tt.mode)
			require.Equal(t, tt.wantSQL, gotSQL)
			require.Equal(t, tt.wantArgs, gotArgs)
		})
	}
}

func TestForEachEventInRevisionRangeFilteredAfterLimitsQuery(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name     string
		ctx      context.Context
		snapshot Snapshot
		wantSQL  string
		wantArgs []any
	}{
		{name: "page", ctx: t.Context(), wantSQL: " LIMIT $6", wantArgs: []any{pgx.QueryExecModeCacheDescribe, int64(10), int64(20), int64(7), []byte("/a/"), []byte("/a0"), 300}},
		{name: "page without description cache", ctx: t.Context(), snapshot: Snapshot{noDescriptionCache: true}, wantSQL: " LIMIT $6", wantArgs: []any{pgx.QueryExecModeDescribeExec, int64(10), int64(20), int64(7), []byte("/a/"), []byte("/a0"), 300}},
		{name: "fixed scan limit", ctx: backend.WithFixedScanLimit(t.Context()), wantSQL: " LIMIT 300", wantArgs: []any{int64(10), int64(20), int64(7), []byte("/a/"), []byte("/a0")}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			tx := &replayCursorTestTx{rows: &replayCursorTestRows{}}
			snapshot := tt.snapshot
			snapshot.tx = tx
			err := snapshot.ForEachEventInRevisionRangeFilteredAfter(tt.ctx, 10, 20, 7, 300, []byte("/a/"), []byte("/a0"), func(*backend.Event) bool { return true })
			require.NoError(t, err)
			require.True(t, strings.HasSuffix(tx.query, " ORDER BY e.revision, e.event_id"+tt.wantSQL), tx.query)
			require.Equal(t, tt.wantArgs, tx.args)
		})
	}
}

// TestForEachEventInRevisionRangeFilteredAfterWithoutDescriptionCache reads
// a parameter-limit page through the read pool and the dedicated watch pool
// of a backend whose DSN disables pgx's description cache, which
// QueryExecModeCacheDescribe rejects.
func TestForEachEventInRevisionRangeFilteredAfterWithoutDescriptionCache(t *testing.T) {
	t.Parallel()
	pool := schemaTestDatabase(t)
	u, err := url.Parse(pool.Config().ConnString())
	require.NoError(t, err)
	query := u.Query()
	query.Set("description_cache_capacity", "0")
	u.RawQuery = query.Encode()
	b, err := NewBackend(u.String(), PoolConfig{WriteMaxConns: 2, ReadMaxConns: 1, WatchPoolMaxConns: 1, LeasePoolMaxConns: 1})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, b.Close()) })
	require.NotNil(t, b.watchPool, "a dedicated watch pool")
	for _, tt := range []struct {
		name string
		get  func(context.Context) (backend.Snapshot, error)
		pool *pgxpool.Pool
	}{
		{name: "read", get: b.GetSnapshot, pool: b.readPool},
		{name: "watch", get: b.GetWatchSnapshot, pool: b.watchPool},
	} {
		t.Run(tt.name, func(t *testing.T) {
			snap, err := tt.get(t.Context())
			require.NoError(t, err)
			cursor, ok := snap.(*Snapshot)
			require.True(t, ok)
			config := cursor.conn.Conn().Config()
			require.Equal(t, tt.pool.Config().ConnConfig.RuntimeParams["application_name"], config.RuntimeParams["application_name"], "snapshot from the %s pool", tt.name)
			require.Zero(t, config.DescriptionCacheCapacity)
			err = cursor.ForEachEventInRevisionRangeFilteredAfter(t.Context(), 0, 1<<40, 0, 511, nil, nil, func(*backend.Event) bool { return true })
			require.NoError(t, snap.Close())
			require.NoError(t, err)
		})
	}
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
// kv_events layouts with literal and parameter limits. Each page must return
// exactly its limit's rows, in order; page sizes from 1 to 700 must prepare
// few statements, none with a LIMIT parameter.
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
			require.LessOrEqual(t, countStatements()-before, 25, "700 page sizes prepare few statements")
			// A cached LIMIT $n could switch to a generic plan.
			var parameterLimits int
			require.NoError(t, tx.QueryRow(ctx, `SELECT count(*) FROM pg_prepared_statements WHERE statement ~ 'LIMIT \$[0-9]'`).Scan(&parameterLimits))
			require.Zero(t, parameterLimits, "parameter limits run unnamed")
		})
	}
}
