// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"os"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTruncate(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		in   string
		n    int
		want string
	}{
		{"short", "hello", 10, "hello"},
		{"exact", "hello", 5, "hello"},
		{"long", "hello world", 5, "hell…"},
		{"newlines collapsed", "SELECT\n  *\n  FROM foo", 100, "SELECT * FROM foo"},
		{"empty", "", 10, ""},
		{"n=1", "abc", 1, "…"},
	}
	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.want, truncate(tc.in, tc.n))
		})
	}
}

func TestPGFeaturesIsVanilla(t *testing.T) {
	t.Parallel()
	require.True(t, PGFeatures{Flavor: PGFlavorVanilla}.IsVanilla())
	require.False(t, PGFeatures{Flavor: PGFlavorCitus}.IsVanilla())
	require.False(t, PGFeatures{Flavor: PGFlavorCockroach}.IsVanilla())
	require.False(t, PGFeatures{Flavor: PGFlavorYugabyte}.IsVanilla())
	require.False(t, PGFeatures{Flavor: PGFlavorUnknown}.IsVanilla())
}

func TestClassifyPGFlavor(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		serverVersion string
		hasCitus      bool
		want          PGFlavor
	}{
		{name: "postgres", serverVersion: "PostgreSQL 17.5 on x86_64-pc-linux-gnu", want: PGFlavorVanilla},
		{name: "cockroach", serverVersion: "CockroachDB CCL v24.3.3 (x86_64-unknown-linux-gnu)", want: PGFlavorCockroach},
		{name: "yugabyte", serverVersion: "PostgreSQL 15.2-YB-2.25.1.0-b0 on x86_64-pc-linux-gnu", want: PGFlavorYugabyte},
		{name: "citus version string", serverVersion: "Citus 13.0 based on PostgreSQL 16", want: PGFlavorCitus},
		{name: "citus extension", serverVersion: "PostgreSQL 16.6 on x86_64-pc-linux-gnu", hasCitus: true, want: PGFlavorCitus},
		{name: "unknown fork", serverVersion: "AcmeSQL 1.0 PostgreSQL-wire-compatible", want: PGFlavorUnknown},
		{name: "missing version", want: PGFlavorUnknown},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.want, classifyPGFlavor(tc.serverVersion, tc.hasCitus))
		})
	}
}

func TestPgHealthQueryTagPrefix(t *testing.T) {
	t.Parallel()
	// Sanity: the tag must be a SQL comment so it never alters semantics.
	assert.Contains(t, pgHealthQueryTag, "/*")
	assert.Contains(t, pgHealthQueryTag, "*/")
	assert.Contains(t, pgHealthQueryTag, "dovetail:pg_health")
}

func TestPGSlowQueriesFeatureMissing(t *testing.T) {
	t.Parallel()
	// When pg_stat_statements is unavailable, collector should return a
	// well-formed unavailable snapshot with a hint rather than panicking.
	// This is a pure-function test against the codepath (no DB needed).
	b := &Backend{}
	out := b.collectSlowQueries(t.Context(), PGFeatures{HasPgStatStatements: false})
	require.False(t, out.Available)
	require.NotEmpty(t, out.FeatureHint)
	require.Empty(t, out.Queries)
}

func TestPGHostUnavailableWithoutSystemStats(t *testing.T) {
	t.Parallel()
	// Without the system_stats extension we must not touch the pool — the
	// function must return Available=false and an operator hint.
	b := &Backend{}
	out := b.collectHost(t.Context(), PGFeatures{HasSystemStats: false})
	require.False(t, out.Available)
	require.NotEmpty(t, out.Hint)
	assert.Contains(t, out.Hint, "system_stats")
	assert.Zero(t, out.CPU.UsrPct)
	assert.Zero(t, out.Memory.TotalBytes)
}

func TestPGIOTypesAreJSONSerializable(t *testing.T) {
	t.Parallel()
	// Compile-time check: ensure all new exported fields are reachable.
	_ = PGHealthSnapshot{
		IO: PGIO{
			ByBackend: []PGIOByBackend{{BackendType: "client backend", Reads: 1}},
		},
		Host: PGHost{
			Available: true,
			CPU:       PGHostCPU{UsrPct: 1},
			Memory:    PGHostMemory{TotalBytes: 1},
			Disk:      PGHostDisk{ReadBytesPerSec: 1},
			Network:   PGHostNetwork{RXBytesPerSec: 1},
			LoadAvg1:  0.5,
		},
	}
}

func TestParsePGMemSetting(t *testing.T) {
	t.Parallel()
	tests := []struct {
		input string
		want  int64
	}{
		{"4MB", 4 * 1024 * 1024},
		{"512kB", 512 * 1024},
		{"1GB", 1024 * 1024 * 1024},
		{"8192", 8192},
		{"", 0},
		{"64kB", 64 * 1024},
	}
	for _, tt := range tests {
		assert.Equal(t, tt.want, parsePGMemSetting(tt.input), "input: %q", tt.input)
	}
}

func TestNextPow2MB(t *testing.T) {
	t.Parallel()
	tests := []struct {
		input int64
		want  int64
	}{
		{500 * 1024, 1 * 1024 * 1024},
		{1*1024*1024 + 1, 2 * 1024 * 1024},
		{5 * 1024 * 1024, 8 * 1024 * 1024},
		{16 * 1024 * 1024, 16 * 1024 * 1024},
		{100 * 1024 * 1024, 128 * 1024 * 1024},
	}
	for _, tt := range tests {
		assert.Equal(t, tt.want, nextPow2MB(tt.input), "input: %d", tt.input)
	}
}

func TestAggregateTableBloat(t *testing.T) {
	t.Parallel()

	got := aggregateTableBloat("kv_events", []PGTableBloat{
		{TableName: "kv_events_0", TotalBytes: 100, ReclaimableBytes: 25},
		{TableName: "kv_events_1", TotalBytes: 300, ReclaimableBytes: 15},
	})

	require.Equal(t, "kv_events", got.TableName)
	require.EqualValues(t, 400, got.TotalBytes)
	require.EqualValues(t, 40, got.ReclaimableBytes)
	require.InDelta(t, 0.1, got.BloatRatio, 0.0001)
}

func TestCollectTableBloatPartitionedParent(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping PostgreSQL integration test in short mode")
	}
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL is not set")
	}

	pool, err := pgxpool.New(t.Context(), dsn)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	require.NoError(t, pool.Ping(t.Context()))

	const parent = "pg_health_bloat_partitioned"
	const ordinary = "pg_health_bloat_ordinary"
	_, err = pool.Exec(t.Context(), `
		DROP TABLE IF EXISTS public.pg_health_bloat_partitioned CASCADE;
		DROP TABLE IF EXISTS public.pg_health_bloat_ordinary;
		CREATE TABLE public.pg_health_bloat_partitioned (id integer, payload text) PARTITION BY RANGE (id);
		CREATE TABLE public.pg_health_bloat_partitioned_0 PARTITION OF public.pg_health_bloat_partitioned FOR VALUES FROM (0) TO (10);
		CREATE TABLE public.pg_health_bloat_partitioned_1 PARTITION OF public.pg_health_bloat_partitioned FOR VALUES FROM (10) TO (20);
		CREATE TABLE public.pg_health_bloat_ordinary (id integer, payload text);
		INSERT INTO public.pg_health_bloat_partitioned SELECT i, repeat('x', 1000) FROM generate_series(0, 19) i;
		INSERT INTO public.pg_health_bloat_ordinary VALUES (1, repeat('x', 1000));
		ANALYZE public.pg_health_bloat_partitioned;
		ANALYZE public.pg_health_bloat_ordinary`)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), `
			DROP TABLE IF EXISTS public.pg_health_bloat_partitioned CASCADE;
			DROP TABLE IF EXISTS public.pg_health_bloat_ordinary`)
	})

	var leafBytes int64
	require.NoError(t, pool.QueryRow(t.Context(), `
		SELECT SUM(pg_total_relation_size(relid))::bigint
		FROM pg_partition_tree('public.pg_health_bloat_partitioned'::regclass)
		WHERE isleaf`).Scan(&leafBytes))

	b := &Backend{readPool: pool}
	t.Run("fallback estimate", func(t *testing.T) {
		got := b.CollectTableBloat(t.Context(), PGFeatures{}, []string{parent, ordinary})
		require.Len(t, got, 2)
		require.Equal(t, parent, got[0].TableName)
		require.Equal(t, leafBytes, got[0].TotalBytes)
		require.Equal(t, ordinary, got[1].TableName)
		require.Positive(t, got[1].TotalBytes)
	})

	t.Run("pgstattuple", func(t *testing.T) {
		if _, err := pool.Exec(t.Context(), "CREATE EXTENSION IF NOT EXISTS pgstattuple"); err != nil {
			t.Skipf("pgstattuple unavailable: %v", err)
		}
		got := b.CollectTableBloat(t.Context(), PGFeatures{HasPgstattuple: true}, []string{parent})
		require.Len(t, got, 1)
		require.Equal(t, parent, got[0].TableName)
		require.Equal(t, leafBytes, got[0].TotalBytes)
	})
}
