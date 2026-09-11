// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"bytes"
	"context"
	"runtime"
	"strings"
	"testing"

	"github.com/Azure/dovetail/backend"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

// selectDirectLatestCols is the 9-column projection (same order as
// buildDirectLatestQuery) used to exercise scanDirectLatestRows against an
// arbitrary temp table.
const selectDirectLatestCols = `SELECT key, value, event_id, revision, mod_revision,
	create_revision, COALESCE(lease_id,0), COALESCE(version,1), event_type
	FROM arena_scan_test ORDER BY key`

type arenaRow struct {
	key, value                                  []byte
	eventID, rev, modRev, createRev, lease, ver int64
	eventType                                   int16
}

func setupArenaScanTable(t *testing.T, ctx context.Context, conn *pgx.Conn, rows []arenaRow) {
	t.Helper()
	_, err := conn.Exec(ctx, `DROP TABLE IF EXISTS arena_scan_test`)
	if err != nil {
		t.Fatalf("drop: %v", err)
	}
	_, err = conn.Exec(ctx, `CREATE TABLE arena_scan_test (
		key bytea, value bytea, event_id int8, revision int8, mod_revision int8,
		create_revision int8, lease_id int8, version int8, event_type int2)`)
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	for _, r := range rows {
		if _, err := conn.Exec(ctx, `INSERT INTO arena_scan_test VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)`,
			r.key, r.value, r.eventID, r.rev, r.modRev, r.createRev, r.lease, r.ver, r.eventType); err != nil {
			t.Fatalf("insert: %v", err)
		}
	}
}

func assertScanned(t *testing.T, got []DirectLatestRow, want []arenaRow) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("row count: got %d want %d", len(got), len(want))
	}
	for i := range want {
		g, w := got[i], want[i]
		if !bytes.Equal(g.Key, w.key) {
			t.Errorf("row %d key: got %q want %q", i, g.Key, w.key)
		}
		if !bytes.Equal(g.Value, w.value) {
			t.Errorf("row %d value: got %d bytes want %d bytes", i, len(g.Value), len(w.value))
		}
		if g.EventID != w.eventID || g.Revision != w.rev || g.ModRevision != w.modRev ||
			g.CreateRevision != w.createRev || g.LeaseID != w.lease || g.Version != w.ver ||
			g.EventType != w.eventType {
			t.Errorf("row %d scalars mismatch: got %+v want %+v", i, g, w)
		}
	}
}

// TestScanDirectLatestRows_ArenaMatchesGeneric verifies the arena/binary fast path
// produces identical results to the generic allocating fallback, across value
// shapes that exercise arena growth (large values force reallocation), an empty
// value, and an empty result set. It runs the query in both binary (extended
// protocol, hits the fast path) and simple protocol (text, hits the fallback).
func TestScanDirectLatestRows_ArenaMatchesGeneric(t *testing.T) {
	pool := testPool(t)
	defer pool.Close()
	ctx := context.Background()

	big := bytes.Repeat([]byte("x"), 4096) // multi-KB value to force arena realloc
	rows := []arenaRow{
		{key: []byte("/registry/cm/a"), value: []byte("v1"), eventID: 10, rev: 100, modRev: 100, createRev: 90, lease: 0, ver: 1, eventType: 0},
		{key: []byte("/registry/cm/b"), value: big, eventID: 11, rev: 101, modRev: 101, createRev: 91, lease: 7, ver: 3, eventType: 0},
		{key: []byte("/registry/cm/c"), value: []byte{}, eventID: 12, rev: 102, modRev: 102, createRev: 92, lease: 0, ver: 1, eventType: 0},
		{key: []byte("/registry/cm/d"), value: bytes.Repeat([]byte("y"), 2048), eventID: 13, rev: 103, modRev: 103, createRev: 93, lease: 42, ver: 9, eventType: 0},
	}

	conn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}
	defer conn.Release()
	setupArenaScanTable(t, ctx, conn.Conn(), rows)

	// Binary/extended protocol -> hits the arena fast path.
	r1, err := conn.Query(ctx, selectDirectLatestCols)
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	fastPath, err := scanDirectLatestRows(r1)
	if err != nil {
		t.Fatalf("scan (fast): %v", err)
	}
	assertScanned(t, fastPath, rows)

	// Simple protocol -> text format -> hits the generic fallback.
	r2, err := conn.Query(ctx, selectDirectLatestCols, pgx.QueryExecModeSimpleProtocol)
	if err != nil {
		t.Fatalf("query (simple): %v", err)
	}
	fallback, err := scanDirectLatestRows(r2)
	if err != nil {
		t.Fatalf("scan (fallback): %v", err)
	}
	assertScanned(t, fallback, rows)

	// Empty result.
	if _, err := conn.Conn().Exec(ctx, `DELETE FROM arena_scan_test`); err != nil {
		t.Fatalf("delete: %v", err)
	}
	r3, err := conn.Query(ctx, selectDirectLatestCols)
	if err != nil {
		t.Fatalf("query (empty): %v", err)
	}
	empty, err := scanDirectLatestRows(r3)
	if err != nil {
		t.Fatalf("scan (empty): %v", err)
	}
	if len(empty) != 0 {
		t.Fatalf("empty: got %d rows", len(empty))
	}
}

func TestBuildDirectLatestQuery_Shape(t *testing.T) {
	opts := &backend.RangeQueryOptions{
		StartKey: []byte("/a"), EndKey: []byte("/b"), Limit: 500,
		MinModRevision: 10, SortTarget: backend.SortByKey, SortOrder: backend.SortAscend,
	}
	q, args := buildDirectLatestQuery(opts, 0)
	if !strings.Contains(q, "FROM kv_latest") || !strings.Contains(q, "ORDER BY") {
		t.Fatalf("unexpected query: %s", q)
	}
	// Fetches Limit+1 to detect pagination.
	if got := args[len(args)-1]; got != int64(501) {
		t.Fatalf("limit arg = %v, want 501", got)
	}
	// key range + min mod revision + limit = 4 args.
	if len(args) != 4 {
		t.Fatalf("args = %d (%v), want 4", len(args), args)
	}
}

func TestBuildCountQuery_Shape(t *testing.T) {
	opts := &backend.RangeQueryOptions{StartKey: []byte("/p"), EndKey: []byte("/q")}
	q, args := buildCountQuery(opts, 0)
	if !strings.Contains(q, "SELECT COUNT(*)") {
		t.Fatalf("unexpected count query: %s", q)
	}
	if len(args) != 2 {
		t.Fatalf("args = %d, want 2", len(args))
	}
}

func TestDirectLatestRowCapacityHint(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		limit int64
		want  int
	}{
		{name: "unlimited", limit: 0, want: initialLatestEntryCapacity},
		{name: "negative", limit: -1, want: initialLatestEntryCapacity},
		{name: "small page includes lookahead", limit: 10, want: 11},
		{name: "large page capped", limit: int64(maxLatestEntryCapacityHint), want: maxLatestEntryCapacityHint},
		{name: "int64 overflow avoided", limit: int64(^uint64(0) >> 1), want: maxLatestEntryCapacityHint},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tt.want, directLatestRowCapacityHint(tt.limit))
		})
	}
}

func TestArenaHintsAreBounded(t *testing.T) {
	t.Parallel()

	require.Equal(t, 0, clampArenaHint(-1, 100))
	require.Equal(t, 50, clampArenaHint(50, 100))
	require.Equal(t, 100, clampArenaHint(1_000, 100))
	require.Equal(t, int64(62), updateArenaHint(50, 100, 1_000))
	require.Equal(t, int64(100), updateArenaHint(50, 10_000, 100))
}

func TestDirectValueArenaBoundariesAndOwnership(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		size int
	}{
		{name: "empty", size: 0},
		{name: "initial chunk boundary", size: initialValueChunkSize},
		{name: "maximum chunk boundary", size: maxValueChunkSize},
		{name: "dedicated oversized value", size: maxValueChunkSize + 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			arena := newDirectValueArena()
			source := bytes.Repeat([]byte{0x5a}, tt.size)
			got := arena.copyValue(source)
			require.NotNil(t, got)
			require.Equal(t, len(got), cap(got))
			require.Equal(t, source, got)

			for i := range source {
				source[i] = 0
			}
			runtime.GC()
			require.Equal(t, bytes.Repeat([]byte{0x5a}, tt.size), got)
		})
	}
}

func TestDirectValueArenaFragmentationBound(t *testing.T) {
	t.Parallel()

	arena := newDirectValueArena()
	var values [][]byte
	for i := 0; i < 64; i++ {
		size := maxValueChunkSize/2 + i%2
		values = append(values, arena.copyValue(bytes.Repeat([]byte{byte(i)}, size)))
	}

	// Every adversarial value remains intact even though next-fit placement leaves
	// nearly half of each regular chunk unused. Benchmark B/op tracks the formal
	// regular-capacity bound of less than 2*payload plus one maximum chunk.
	for i, value := range values {
		require.Equal(t, bytes.Repeat([]byte{byte(i)}, len(value)), value)
		require.Equal(t, len(value), cap(value))
	}
}

func TestScanDirectLatestRowsHintedRetainsCopiedBuffers(t *testing.T) {
	t.Parallel()

	rows := newBenchmarkDirectRows(directLatestRowSlabSize+1, 32, 3)
	result, _, _, err := scanDirectLatestRowsHinted(rows, initialLatestEntryCapacity, 0, true)
	require.NoError(t, err)
	require.Len(t, result, directLatestRowSlabSize+1)
	require.True(t, rows.closed)

	wantFirstKey := append([]byte(nil), result[0].Key...)
	wantBeforeSlabKey := append([]byte(nil), result[directLatestRowSlabSize-1].Key...)
	wantAfterSlabKey := append([]byte(nil), result[directLatestRowSlabSize].Key...)
	wantLastKey := append([]byte(nil), result[len(result)-1].Key...)
	wantValue := append([]byte(nil), result[1].Value...)
	for _, value := range rows.values {
		clear(value)
	}
	clear(rows.key)
	runtime.GC()

	require.Equal(t, wantFirstKey, result[0].Key)
	require.Equal(t, wantBeforeSlabKey, result[directLatestRowSlabSize-1].Key)
	require.Equal(t, wantAfterSlabKey, result[directLatestRowSlabSize].Key)
	require.Equal(t, wantLastKey, result[len(result)-1].Key)
	require.Nil(t, result[0].Value)
	require.NotNil(t, result[1].Value)
	require.Equal(t, wantValue, result[1].Value)
	require.Equal(t, len(result[1].Value), cap(result[1].Value))
}

func TestScanDirectLatestRowsHintedPreservesEmptyAndNullValues(t *testing.T) {
	t.Parallel()

	emptyRows := newBenchmarkDirectRows(1, 0, 0)
	empty, _, _, err := scanDirectLatestRowsHinted(emptyRows, 1, 0, false)
	require.NoError(t, err)
	require.Len(t, empty, 1)
	require.NotNil(t, empty[0].Value)
	require.Empty(t, empty[0].Value)

	nullRows := newBenchmarkDirectRows(1, 1, 1)
	nullValue, _, _, err := scanDirectLatestRowsHinted(nullRows, 1, 0, false)
	require.NoError(t, err)
	require.Len(t, nullValue, 1)
	require.Nil(t, nullValue[0].Value)
}

func TestScanDirectLatestRowsHintedReturnsRowsError(t *testing.T) {
	t.Parallel()

	rows := newBenchmarkDirectRows(10, 32, 0)
	rows.errAfter = 3
	rows.terminalErr = context.Canceled
	result, _, _, err := scanDirectLatestRowsHinted(rows, initialLatestEntryCapacity, 0, true)
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, result)
}

func TestBuildDirectLatestQuery_SafeRevisionReconstructsBeforeFiltering(t *testing.T) {
	t.Parallel()

	opts := &backend.RangeQueryOptions{
		StartKey:       []byte("/registry/"),
		EndKey:         []byte("/registry0"),
		MaxModRevision: 100,
		Limit:          10,
	}
	q, args := buildDirectLatestQuery(opts, 90)

	require.Contains(t, q, "WITH reconstructed AS")
	require.Contains(t, q, "l.revision <= $3")
	require.Contains(t, q, "current.revision > $3")
	require.Contains(t, q, "e.revision <= $3")
	require.Contains(t, q, "l.key >= $1 AND l.key < $2 AND l.revision <= $3")
	require.Contains(t, q, "current.key >= $1 AND current.key < $2 AND current.revision > $3")
	require.Contains(t, q, "FROM reconstructed l")
	require.Contains(t, q, "l.mod_revision <= $4")
	require.Contains(t, q, "LIMIT $5")
	require.Equal(t, []interface{}{opts.StartKey, opts.EndKey, int64(90), int64(100), int64(11)}, args)
}

func TestBuildDirectLatestQuery_OrdersSafeRevisionBranchesOnlyForKeyAscending(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		sortTarget   backend.SortTarget
		sortOrder    backend.SortOrder
		safeRevision int64
		wantOrdered  bool
	}{
		{name: "default key ascending", safeRevision: 90, wantOrdered: true},
		{name: "explicit key ascending", sortTarget: backend.SortByKey, sortOrder: backend.SortAscend, safeRevision: 90, wantOrdered: true},
		{name: "key descending", sortTarget: backend.SortByKey, sortOrder: backend.SortDescend, safeRevision: 90},
		{name: "create ascending", sortTarget: backend.SortByCreate, sortOrder: backend.SortAscend, safeRevision: 90},
		{name: "create descending", sortTarget: backend.SortByCreate, sortOrder: backend.SortDescend, safeRevision: 90},
		{name: "mod ascending", sortTarget: backend.SortByMod, sortOrder: backend.SortAscend, safeRevision: 90},
		{name: "mod descending", sortTarget: backend.SortByMod, sortOrder: backend.SortDescend, safeRevision: 90},
		{name: "version ascending", sortTarget: backend.SortByVersion, sortOrder: backend.SortAscend, safeRevision: 90},
		{name: "version descending", sortTarget: backend.SortByVersion, sortOrder: backend.SortDescend, safeRevision: 90},
		{name: "value ascending", sortTarget: backend.SortByValue, sortOrder: backend.SortAscend, safeRevision: 90},
		{name: "value descending", sortTarget: backend.SortByValue, sortOrder: backend.SortDescend, safeRevision: 90},
		{name: "latest without safe revision", safeRevision: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			query, _ := buildDirectLatestQuery(&backend.RangeQueryOptions{
				StartKey:   []byte("/registry/"),
				EndKey:     []byte("/registry0"),
				SortTarget: tt.sortTarget,
				SortOrder:  tt.sortOrder,
			}, tt.safeRevision)

			if tt.wantOrdered {
				require.Contains(t, query, "(SELECT l.key")
				require.Contains(t, query, "ORDER BY l.key ASC)")
				require.Contains(t, query, "ORDER BY current.key ASC)")
				return
			}
			require.NotContains(t, query, "(SELECT l.key")
			require.NotContains(t, query, "ORDER BY current.key ASC)")
		})
	}
}

func TestBuildCountQuery_SafeRevisionReconstructsBeforeFiltering(t *testing.T) {
	t.Parallel()

	opts := &backend.RangeQueryOptions{
		StartKey:          []byte("/registry/"),
		MinCreateRevision: 20,
	}
	q, args := buildCountQuery(opts, 90)

	require.Contains(t, q, "WITH reconstructed AS")
	require.Contains(t, q, "FROM reconstructed l")
	require.NotContains(t, q, "create_revision >=")
	require.NotContains(t, q, "(SELECT l.key")
	require.NotContains(t, q, "ORDER BY current.key ASC)")
	require.Equal(t, []interface{}{opts.StartKey, int64(90)}, args)
}

func TestBuildDirectLatestQuery_NonzeroRevisionFilters(t *testing.T) {
	t.Parallel()

	opts := &backend.RangeQueryOptions{
		StartKey:          []byte("/a"),
		EndKey:            []byte("/z"),
		MinModRevision:    -1,
		MaxModRevision:    -2,
		MinCreateRevision: -3,
		MaxCreateRevision: -4,
	}
	query, args := buildDirectLatestQuery(opts, 0)
	require.Contains(t, query, "l.mod_revision >= $3")
	require.Contains(t, query, "l.mod_revision <= $4")
	require.Contains(t, query, "l.create_revision >= $5")
	require.Contains(t, query, "l.create_revision <= $6")
	require.Equal(t, []interface{}{opts.StartKey, opts.EndKey, int64(-1), int64(-2), int64(-3), int64(-4)}, args)
}

func TestRangeLatestDirect_SafeRevisionReconstruction(t *testing.T) {
	pool := testPool(t)
	defer pool.Close()

	ctx := context.Background()
	conn, err := pool.Acquire(ctx)
	require.NoError(t, err)
	defer conn.Release()

	_, err = conn.Exec(ctx, `
		CREATE TEMP TABLE kv_events (
			event_id BIGINT, revision BIGINT, key BYTEA, value BYTEA,
			event_type SMALLINT, lease_id BIGINT, create_revision BIGINT,
			mod_revision BIGINT, version BIGINT
		);
		CREATE INDEX ON kv_events (key, revision);
		CREATE INDEX ON kv_events (event_id);
		CREATE TEMP TABLE kv_latest (
			key BYTEA PRIMARY KEY, event_id BIGINT, revision BIGINT,
			mod_revision BIGINT, create_revision BIGINT, lease_id BIGINT,
			version BIGINT, event_type SMALLINT
		);
		INSERT INTO kv_events VALUES
			(1, 10, '/safe', 'safe-v1', 0, 0, 10, 10, 1),
			(2, 20, '/safe', 'safe-v2', 0, 0, 10, 20, 2),
			(3, 11, '/deleted', 'deleted-v1', 0, 0, 11, 11, 1),
			(4, 21, '/deleted', NULL, 1, 0, 11, 21, 2),
			(5, 22, '/new', 'new-v1', 0, 0, 22, 22, 1),
			(6, 12, '/recreated', 'old', 0, 0, 12, 12, 1),
			(7, 13, '/recreated', NULL, 1, 0, 12, 13, 2),
			(8, 23, '/recreated', 'new', 0, 0, 23, 23, 1),
			(9, 14, '/updated', 'old', 0, 0, 14, 14, 1),
			(10, 24, '/updated', 'new', 0, 0, 14, 24, 2);
		INSERT INTO kv_latest VALUES
			('/safe', 2, 20, 20, 10, 0, 2, 0),
			('/deleted', 4, 21, 21, 11, 0, 2, 1),
			('/new', 5, 22, 22, 22, 0, 1, 0),
			('/recreated', 8, 23, 23, 23, 0, 1, 0),
			('/updated', 10, 24, 24, 14, 0, 2, 0)
	`)
	require.NoError(t, err)

	queryRows := func(opts *backend.RangeQueryOptions, orderedBranches bool) []DirectLatestRow {
		t.Helper()
		query, args := buildDirectLatestQueryWithBranchOrder(opts, 15, orderedBranches)
		rows, err := conn.Query(ctx, query, args...)
		require.NoError(t, err)
		got, err := scanDirectLatestRows(rows)
		require.NoError(t, err)
		return got
	}

	for _, tt := range []struct {
		name string
		opts backend.RangeQueryOptions
	}{
		{
			name: "unlimited bounded range",
			opts: backend.RangeQueryOptions{StartKey: []byte("/"), EndKey: []byte("0")},
		},
		{
			name: "unbounded end",
			opts: backend.RangeQueryOptions{StartKey: []byte("/")},
		},
		{
			name: "limit one",
			opts: backend.RangeQueryOptions{StartKey: []byte("/"), EndKey: []byte("0"), Limit: 1},
		},
		{
			name: "limit exact result count",
			opts: backend.RangeQueryOptions{StartKey: []byte("/"), EndKey: []byte("0"), Limit: 4},
		},
		{
			name: "limit beyond result count",
			opts: backend.RangeQueryOptions{StartKey: []byte("/"), EndKey: []byte("0"), Limit: 5},
		},
		{
			name: "mod revision filter",
			opts: backend.RangeQueryOptions{StartKey: []byte("/"), EndKey: []byte("0"), MinModRevision: 12, MaxModRevision: 14},
		},
		{
			name: "create revision filter",
			opts: backend.RangeQueryOptions{StartKey: []byte("/"), EndKey: []byte("0"), MinCreateRevision: 11, MaxCreateRevision: 13},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			tt.opts.SortTarget = backend.SortByKey
			tt.opts.SortOrder = backend.SortAscend
			require.Equal(t, queryRows(&tt.opts, false), queryRows(&tt.opts, true))
		})
	}

	opts := &backend.RangeQueryOptions{
		StartKey:       []byte("/"),
		EndKey:         []byte("0"),
		MaxModRevision: 15,
		SortTarget:     backend.SortByKey,
		SortOrder:      backend.SortAscend,
	}
	got := queryRows(opts, true)

	require.Len(t, got, 3)
	require.Equal(t, []byte("/deleted"), got[0].Key)
	require.Equal(t, []byte("deleted-v1"), got[0].Value)
	require.Equal(t, []byte("/safe"), got[1].Key)
	require.Equal(t, []byte("safe-v1"), got[1].Value)
	require.Equal(t, []byte("/updated"), got[2].Key)
	require.Equal(t, []byte("old"), got[2].Value)

	countQuery, countArgs := buildCountQuery(opts, 15)
	var count int64
	require.NoError(t, conn.QueryRow(ctx, countQuery, countArgs...).Scan(&count))
	require.Equal(t, int64(3), count)
}

func TestRangeLatestDirect_LimitedRangeReturnsExactCount(t *testing.T) {
	pool := testPool(t)
	defer pool.Close()

	ctx := context.Background()
	pool.Config().MaxConns = 1
	conn, err := pool.Acquire(ctx)
	require.NoError(t, err)

	_, err = conn.Exec(ctx, `
		CREATE TEMP TABLE kv_events (event_id BIGINT PRIMARY KEY, value BYTEA);
		CREATE TEMP TABLE kv_latest (
			key BYTEA PRIMARY KEY, event_id BIGINT, revision BIGINT,
			mod_revision BIGINT, create_revision BIGINT, lease_id BIGINT,
			version BIGINT, event_type SMALLINT
		);
		INSERT INTO kv_events VALUES
			(1, 'a'), (2, 'b'), (3, 'c'), (4, NULL);
		INSERT INTO kv_latest VALUES
			('/a', 1, 1, 1, 1, 0, 1, 0),
			('/b', 2, 2, 2, 2, 0, 1, 0),
			('/c', 3, 3, 3, 3, 0, 1, 0),
			('/d', 4, 4, 4, 4, 0, 1, 1)
	`)
	require.NoError(t, err)
	conn.Release()

	b := &Backend{readPool: pool}
	rows, count, more, err := b.RangeLatestDirect(ctx, &backend.RangeQueryOptions{
		StartKey:                  []byte("/"),
		EndKey:                    []byte("0"),
		Limit:                     2,
		SortTarget:                backend.SortByKey,
		SortOrder:                 backend.SortAscend,
		CanonicalKubernetesPrefix: true,
	}, 0)
	require.NoError(t, err)
	require.Len(t, rows, 2)
	require.True(t, more)
	require.Equal(t, int64(3), count)
	canonical, other := b.RangeCountMetrics()
	require.Equal(t, uint64(1), canonical.Calls)
	require.Zero(t, canonical.Failures)
	require.Positive(t, canonical.DurationNanos)
	require.Equal(t, uint64(3), canonical.ResultTotal)
	require.Zero(t, other.Calls)
}

func TestRangeLatestDirect_RevisionFiltersDoNotChangeCount(t *testing.T) {
	pool := testPool(t)
	defer pool.Close()

	ctx := context.Background()
	pool.Config().MaxConns = 1
	conn, err := pool.Acquire(ctx)
	require.NoError(t, err)
	_, err = conn.Exec(ctx, `
		CREATE TEMP TABLE kv_events (event_id BIGINT PRIMARY KEY, value BYTEA);
		CREATE TEMP TABLE kv_latest (
			key BYTEA PRIMARY KEY, event_id BIGINT, revision BIGINT,
			mod_revision BIGINT, create_revision BIGINT, lease_id BIGINT,
			version BIGINT, event_type SMALLINT
		);
		INSERT INTO kv_events VALUES
			(1, 'a'), (2, 'b'), (3, 'c');
		INSERT INTO kv_latest VALUES
			('/a', 1, 1, 1, 1, 0, 1, 0),
			('/b', 2, 2, 2, 2, 0, 1, 0),
			('/c', 3, 3, 3, 3, 0, 1, 0);
	`)
	require.NoError(t, err)
	conn.Release()

	b := &Backend{readPool: pool}
	rows, count, more, err := b.RangeLatestDirect(ctx, &backend.RangeQueryOptions{
		StartKey:       []byte("/"),
		EndKey:         []byte("0"),
		MaxModRevision: 1,
		Limit:          2,
	}, 0)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.False(t, more)
	require.Equal(t, int64(3), count)

	rows, count, more, err = b.RangeLatestDirect(ctx, &backend.RangeQueryOptions{
		StartKey:       []byte("/"),
		EndKey:         []byte("0"),
		MaxModRevision: -1,
	}, 0)
	require.NoError(t, err)
	require.Empty(t, rows)
	require.False(t, more)
	require.Equal(t, int64(3), count)
	canonical, other := b.RangeCountMetrics()
	require.Zero(t, canonical.Calls)
	require.Equal(t, uint64(2), other.Calls)
	require.Zero(t, other.Failures)
	require.Positive(t, other.DurationNanos)
	require.Equal(t, uint64(6), other.ResultTotal)
}
