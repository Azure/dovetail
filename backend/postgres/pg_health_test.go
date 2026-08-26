// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type pgHealthQueryFunc func(context.Context, string, ...any) pgx.Row

func (f pgHealthQueryFunc) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	return f(ctx, sql, args...)
}

type pgHealthTestRow struct {
	values []any
	err    error
}

func (r pgHealthTestRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	if len(dest) != len(r.values) {
		return fmt.Errorf("scan destination count %d, values %d", len(dest), len(r.values))
	}
	for i, value := range r.values {
		switch target := dest[i].(type) {
		case *bool:
			*target = value.(bool)
		case *float64:
			*target = value.(float64)
		case *int64:
			*target = value.(int64)
		case *string:
			*target = value.(string)
		default:
			return fmt.Errorf("unsupported scan destination %T", dest[i])
		}
	}
	return nil
}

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

func TestPGFeaturesPgstattupleCapabilities(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		hasPgstatindex bool
		hasApprox      bool
		wantAggregate  bool
	}{
		{name: "neither"},
		{name: "index only", hasPgstatindex: true},
		{name: "table only", hasApprox: true},
		{name: "both", hasPgstatindex: true, hasApprox: true, wantAggregate: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cache := &pgHealthFeatureCache{features: PGFeatures{
				HasPgstatindex:       tc.hasPgstatindex,
				HasPgstattupleApprox: tc.hasApprox,
			}}
			features := cache.effectiveFeatures()
			assert.Equal(t, tc.hasPgstatindex, features.HasPgstatindex)
			assert.Equal(t, tc.hasApprox, features.HasPgstattupleApprox)
			assert.Equal(t, tc.wantAggregate, features.HasPgstattuple)
		})
	}
}

func TestDetectPgstattupleCapabilities(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		index      bool
		approx     bool
		rowErr     error
		wantSchema string
		wantIndex  bool
		wantApprox bool
	}{
		{name: "both", index: true, approx: true, wantSchema: "metrics", wantIndex: true, wantApprox: true},
		{name: "index only", index: true, wantSchema: "metrics", wantIndex: true},
		{name: "table only", approx: true, wantSchema: "metrics", wantApprox: true},
		{name: "neither", wantSchema: "metrics"},
		{name: "extension missing", rowErr: pgx.ErrNoRows},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var query string
			queryer := pgHealthQueryFunc(func(_ context.Context, sql string, _ ...any) pgx.Row {
				query = sql
				if tc.rowErr != nil {
					return pgHealthTestRow{err: tc.rowErr}
				}
				return pgHealthTestRow{values: []any{"metrics", tc.index, tc.approx}}
			})

			got, err := detectPgstattupleCapabilities(t.Context(), queryer)
			require.NoError(t, err)
			assert.Equal(t, tc.wantSchema, got.schema)
			assert.Equal(t, tc.wantIndex, got.hasPgstatindex)
			assert.Equal(t, tc.wantApprox, got.hasPgstattupleApprox)
			assert.Contains(t, query, "has_function_privilege")
			assert.Contains(t, query, "has_schema_privilege")
			assert.Contains(t, query, "pg_depend")
			assert.Contains(t, query, "p.proargtypes[0] = 'regclass'::regtype")
		})
	}
}

func TestDetectPgstattupleCapabilitiesRetriesTransientFailure(t *testing.T) {
	t.Parallel()

	var calls int
	queryer := pgHealthQueryFunc(func(ctx context.Context, _ string, _ ...any) pgx.Row {
		calls++
		_, hasDeadline := ctx.Deadline()
		assert.True(t, hasDeadline)
		if calls == 1 {
			return pgHealthTestRow{err: context.DeadlineExceeded}
		}
		return pgHealthTestRow{values: []any{"metrics", true, true}}
	})

	got := detectPgstattupleCapabilitiesWithRetry(t.Context(), queryer)
	assert.Equal(t, 2, calls)
	assert.Equal(t, "metrics", got.schema)
	assert.True(t, got.hasPgstatindex)
	assert.True(t, got.hasPgstattupleApprox)
}

func TestIsPgstattupleCapabilityError(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		err  error
		want bool
	}{
		{name: "insufficient privilege", err: &pgconn.PgError{Code: "42501"}, want: true},
		{name: "wrapped undefined function", err: fmt.Errorf("query failed: %w", &pgconn.PgError{Code: "42883"}), want: true},
		{name: "indeterminate datatype", err: &pgconn.PgError{Code: "42P18"}},
		{name: "non postgres", err: fmt.Errorf("timeout")},
		{name: "nil"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.want, isPgstattupleCapabilityError(tc.err))
		})
	}
}

func TestPGHealthFeatureCacheConcurrentDowngrade(t *testing.T) {
	t.Parallel()

	cache := &pgHealthFeatureCache{features: PGFeatures{
		HasPgstatindex:       true,
		HasPgstattupleApprox: true,
		HasPgstattuple:       true,
	}}
	capabilityErr := &pgconn.PgError{Code: "42501"}
	start := make(chan struct{})
	var workers sync.WaitGroup
	for range 8 {
		workers.Add(1)
		go func() {
			defer workers.Done()
			<-start
			for range 100 {
				_ = cache.effectiveFeatures()
			}
		}()
	}
	workers.Add(2)
	go func() {
		defer workers.Done()
		<-start
		cache.disablePgstatindex(t.Context(), capabilityErr)
	}()
	go func() {
		defer workers.Done()
		<-start
		cache.disablePgstattupleApprox(t.Context(), capabilityErr)
	}()
	close(start)
	workers.Wait()

	features := cache.effectiveFeatures()
	assert.False(t, features.HasPgstatindex)
	assert.False(t, features.HasPgstattupleApprox)
	assert.False(t, features.HasPgstattuple)
}

func TestEstimateIndexBloatCapabilityFallback(t *testing.T) {
	t.Parallel()

	var exactCalls, heuristicCalls int
	var exactQuery string
	var exactArgs []any
	queryer := pgHealthQueryFunc(func(_ context.Context, sql string, args ...any) pgx.Row {
		if strings.Contains(sql, "pgstatindex") {
			exactCalls++
			exactQuery = sql
			exactArgs = args
			return pgHealthTestRow{err: fmt.Errorf("wrapped: %w", &pgconn.PgError{Code: "42501"})}
		}
		heuristicCalls++
		return pgHealthTestRow{values: []any{int64(100), float64(5)}}
	})
	cache := &pgHealthFeatureCache{
		features:          PGFeatures{HasPgstatindex: true, HasPgstattupleApprox: true, HasPgstattuple: true},
		pgstattupleSchema: "metrics",
	}
	staleFeatures := cache.effectiveFeatures()

	assert.InDelta(t, 0.6, estimateIndexBloat(t.Context(), queryer, cache, staleFeatures, "idx_name"), 0.001)
	assert.Equal(t, 1, exactCalls)
	assert.Equal(t, 1, heuristicCalls)
	assert.Contains(t, exactQuery, `"metrics"."pgstatindex"`)
	require.Len(t, exactArgs, 1)
	assert.Equal(t, `"public"."idx_name"`, exactArgs[0])

	features := cache.effectiveFeatures()
	assert.False(t, features.HasPgstatindex)
	assert.True(t, features.HasPgstattupleApprox)
	assert.False(t, features.HasPgstattuple)

	assert.InDelta(t, 0.6, estimateIndexBloat(t.Context(), queryer, cache, staleFeatures, "idx_name"), 0.001)
	assert.Equal(t, 1, exactCalls, "stale features must not re-enable pgstatindex")
	assert.Equal(t, 2, heuristicCalls)
}

func TestEstimateIndexBloatNonCapabilityError(t *testing.T) {
	t.Parallel()

	var heuristicCalls int
	queryer := pgHealthQueryFunc(func(_ context.Context, sql string, _ ...any) pgx.Row {
		if strings.Contains(sql, "pgstatindex") {
			return pgHealthTestRow{err: fmt.Errorf("connection reset")}
		}
		heuristicCalls++
		return pgHealthTestRow{values: []any{int64(100), float64(5)}}
	})
	cache := &pgHealthFeatureCache{
		features:          PGFeatures{HasPgstatindex: true, HasPgstattupleApprox: true, HasPgstattuple: true},
		pgstattupleSchema: "public",
	}

	assert.Zero(t, estimateIndexBloat(t.Context(), queryer, cache, cache.effectiveFeatures(), "idx_name"))
	assert.False(t, cache.pgstatindexDisabled.Load())
	assert.Zero(t, heuristicCalls)
}

func TestCollectBloatSamplesCapabilityFallback(t *testing.T) {
	t.Parallel()

	leaves := []pgBloatLeaf{
		{table: 0, oid: 10, totalBytes: 120, heapBytes: 100, liveTuples: 80, deadTuples: 20},
		{table: 0, oid: 11, totalBytes: 220, heapBytes: 200, liveTuples: 90, deadTuples: 10},
		{table: 1, oid: 20, totalBytes: 300, heapBytes: 300},
	}
	var exactCalls int
	var firstQuery string
	var firstArgs []any
	queryer := pgHealthQueryFunc(func(_ context.Context, sql string, args ...any) pgx.Row {
		exactCalls++
		if exactCalls == 1 {
			firstQuery = sql
			firstArgs = args
			return pgHealthTestRow{values: []any{float64(10), float64(5)}}
		}
		return pgHealthTestRow{err: &pgconn.PgError{Code: "42883"}}
	})
	cache := &pgHealthFeatureCache{
		features:          PGFeatures{HasPgstatindex: true, HasPgstattupleApprox: true, HasPgstattuple: true},
		pgstattupleSchema: "metrics",
	}
	staleFeatures := cache.effectiveFeatures()

	samples, method := collectBloatSamples(t.Context(), queryer, cache, staleFeatures, leaves)
	assert.Equal(t, "pg_stat_user_tables", method)
	assert.Equal(t, []pgBloatSample{
		{table: 0, totalBytes: 120, reclaimable: 20},
		{table: 0, totalBytes: 220, reclaimable: 20},
		{table: 1, totalBytes: 300},
	}, samples)
	assert.Equal(t, 2, exactCalls)
	assert.Contains(t, firstQuery, `"metrics"."pgstattuple_approx"`)
	assert.Equal(t, []any{uint32(10)}, firstArgs)

	features := cache.effectiveFeatures()
	assert.True(t, features.HasPgstatindex)
	assert.False(t, features.HasPgstattupleApprox)
	assert.False(t, features.HasPgstattuple)

	samples, method = collectBloatSamples(t.Context(), queryer, cache, staleFeatures, leaves)
	assert.Equal(t, "pg_stat_user_tables", method)
	assert.Len(t, samples, 3)
	assert.Equal(t, 2, exactCalls, "stale features must not re-enable pgstattuple_approx")
}

func TestCollectBloatSamplesNonCapabilityError(t *testing.T) {
	t.Parallel()

	leaves := []pgBloatLeaf{
		{table: 0, oid: 10, totalBytes: 100},
		{table: 0, oid: 11, totalBytes: 200},
	}
	var calls int
	queryer := pgHealthQueryFunc(func(_ context.Context, _ string, _ ...any) pgx.Row {
		calls++
		if calls == 1 {
			return pgHealthTestRow{err: fmt.Errorf("temporary failure")}
		}
		return pgHealthTestRow{values: []any{float64(12), float64(8)}}
	})
	cache := &pgHealthFeatureCache{
		features:          PGFeatures{HasPgstatindex: true, HasPgstattupleApprox: true, HasPgstattuple: true},
		pgstattupleSchema: "public",
	}

	samples, method := collectBloatSamples(t.Context(), queryer, cache, cache.effectiveFeatures(), leaves)
	assert.Equal(t, "pgstattuple_approx", method)
	assert.Equal(t, []pgBloatSample{{table: 0, totalBytes: 200, reclaimable: 20}}, samples)
	assert.False(t, cache.pgstattupleApproxDisabled.Load())
}

func TestDetectPgstattupleCapabilitiesLivePrivileges(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	if os.Getenv("DOVETAIL_TEST_PGSTAT_PRIVILEGES") != "1" {
		t.Skip("set DOVETAIL_TEST_PGSTAT_PRIVILEGES=1 to run")
	}

	pool := testPool(t)
	defer pool.Close()
	ctx := t.Context()
	conn, err := pool.Acquire(ctx)
	require.NoError(t, err)
	defer conn.Release()
	tx, err := conn.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(context.Background()) }()

	if _, err := tx.Exec(ctx, "CREATE EXTENSION IF NOT EXISTS pgstattuple"); err != nil {
		t.Skipf("pgstattuple cannot be installed: %v", err)
	}
	ownerCapabilities, err := detectPgstattupleCapabilities(ctx, tx)
	require.NoError(t, err)
	if ownerCapabilities.schema == "" {
		t.Skip("pgstattuple extension functions are unavailable")
	}

	roleName := fmt.Sprintf("dovetail_pg_health_%d", time.Now().UnixNano())
	role := pgx.Identifier{roleName}.Sanitize()
	if _, err := tx.Exec(ctx, "CREATE ROLE "+role+" NOLOGIN"); err != nil {
		t.Skipf("test role cannot be created: %v", err)
	}
	schema := pgx.Identifier{ownerCapabilities.schema}.Sanitize()
	pgstatindex := pgx.Identifier{ownerCapabilities.schema, "pgstatindex"}.Sanitize()
	pgstattupleApprox := pgx.Identifier{ownerCapabilities.schema, "pgstattuple_approx"}.Sanitize()
	for _, function := range []string{pgstatindex, pgstattupleApprox} {
		if _, err := tx.Exec(ctx, "REVOKE EXECUTE ON FUNCTION "+function+"(regclass) FROM PUBLIC"); err != nil {
			t.Skipf("function privileges cannot be isolated: %v", err)
		}
	}
	if _, err := tx.Exec(ctx, "GRANT USAGE ON SCHEMA "+schema+" TO "+role); err != nil {
		t.Skipf("schema usage cannot be granted: %v", err)
	}
	setRole := func() {
		t.Helper()
		if _, err := tx.Exec(ctx, "SET LOCAL ROLE "+role); err != nil {
			t.Skipf("test role cannot be assumed: %v", err)
		}
	}
	resetRole := func() {
		t.Helper()
		_, err := tx.Exec(ctx, "RESET ROLE")
		require.NoError(t, err)
	}

	setRole()
	withoutGrants, err := detectPgstattupleCapabilities(ctx, tx)
	require.NoError(t, err)
	resetRole()
	assert.False(t, withoutGrants.hasPgstatindex)
	assert.False(t, withoutGrants.hasPgstattupleApprox)

	_, err = tx.Exec(ctx, "GRANT EXECUTE ON FUNCTION "+pgstatindex+"(regclass) TO "+role)
	require.NoError(t, err)
	setRole()
	indexOnly, err := detectPgstattupleCapabilities(ctx, tx)
	require.NoError(t, err)
	resetRole()
	assert.True(t, indexOnly.hasPgstatindex)
	assert.False(t, indexOnly.hasPgstattupleApprox)

	_, err = tx.Exec(ctx, "GRANT EXECUTE ON FUNCTION "+pgstattupleApprox+"(regclass) TO "+role)
	require.NoError(t, err)
	setRole()
	both, err := detectPgstattupleCapabilities(ctx, tx)
	require.NoError(t, err)
	resetRole()
	assert.True(t, both.hasPgstatindex)
	assert.True(t, both.hasPgstattupleApprox)

	var relocatable bool
	if err := tx.QueryRow(ctx, "SELECT extrelocatable FROM pg_extension WHERE extname = 'pgstattuple'").Scan(&relocatable); err != nil || !relocatable {
		return
	}
	relocatedSchemaName := roleName + "_schema"
	relocatedSchema := pgx.Identifier{relocatedSchemaName}.Sanitize()
	_, err = tx.Exec(ctx, "CREATE SCHEMA "+relocatedSchema)
	require.NoError(t, err)
	_, err = tx.Exec(ctx, "ALTER EXTENSION pgstattuple SET SCHEMA "+relocatedSchema)
	require.NoError(t, err)
	_, err = tx.Exec(ctx, "GRANT USAGE ON SCHEMA "+relocatedSchema+" TO "+role)
	require.NoError(t, err)
	setRole()
	relocated, err := detectPgstattupleCapabilities(ctx, tx)
	require.NoError(t, err)
	resetRole()
	assert.Equal(t, relocatedSchemaName, relocated.schema)
	assert.True(t, relocated.hasPgstatindex)
	assert.True(t, relocated.hasPgstattupleApprox)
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

func TestPGHealthTableNameParameter_LivePostgres(t *testing.T) {
	pool := testPool(t)
	t.Cleanup(pool.Close)

	tableName := fmt.Sprintf("pg_health format test %d", time.Now().UnixNano())
	qualifiedTable := pgx.Identifier{"public", tableName}.Sanitize()
	_, err := pool.Exec(t.Context(), "CREATE TABLE "+qualifiedTable+" (id bigint)")
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := pool.Exec(ctx, "DROP TABLE IF EXISTS "+qualifiedTable)
		assert.NoError(t, err)
	})

	backend := &Backend{readPool: pool}
	t.Run("estimate logical rows", func(t *testing.T) {
		rows, err := backend.EstimateLogicalTableRows(t.Context(), tableName)
		require.NoError(t, err)
		assert.Zero(t, rows)
	})
	t.Run("collect table bloat", func(t *testing.T) {
		results, nextCursor := backend.CollectTableBloatRoundRobin(t.Context(), PGFeatures{}, []string{tableName}, 1, 0)
		require.Len(t, results, 1)
		assert.Equal(t, tableName, results[0].TableName)
		assert.True(t, results[0].Available)
		assert.Equal(t, "pg_stat_user_tables", results[0].Method)
		assert.Equal(t, 1, results[0].LeafCount)
		assert.Equal(t, 1, results[0].SampledLeafCount)
		assert.Zero(t, nextCursor)
	})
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

func TestSelectBloatLeavesRoundRobin(t *testing.T) {
	t.Parallel()

	leaves := [][]pgBloatLeaf{
		{{table: 0, oid: 10}, {table: 0, oid: 11}, {table: 0, oid: 12}},
		{{table: 1, oid: 20}},
		{{table: 2, oid: 30}, {table: 2, oid: 31}},
	}
	selected, cursor := selectBloatLeaves(leaves, 2, 0)
	require.Len(t, selected, 2)
	assert.Equal(t, []uint32{10, 20}, []uint32{selected[0].oid, selected[1].oid})
	assert.Equal(t, 2, cursor)

	selected, cursor = selectBloatLeaves(leaves, 2, cursor)
	require.Len(t, selected, 2)
	assert.Equal(t, []uint32{30, 11}, []uint32{selected[0].oid, selected[1].oid})
	assert.Equal(t, 4, cursor)

	selected, _ = selectBloatLeaves(leaves, 0, cursor)
	assert.Empty(t, selected)
}

func TestSummarizeBloatMetadata(t *testing.T) {
	t.Parallel()

	tables := []string{"partitioned", "ordinary", "unavailable"}
	leaves := [][]pgBloatLeaf{
		{{table: 0, totalBytes: 100}, {table: 0, totalBytes: 300}},
		{{table: 1, totalBytes: 200}},
		nil,
	}
	samples := []pgBloatSample{
		{table: 0, totalBytes: 100, reclaimable: 25},
		{table: 1, totalBytes: 200, reclaimable: 20},
	}

	results := summarizeBloat(tables, leaves, samples, "pgstattuple_approx")
	require.Len(t, results, 3)
	assert.Equal(t, PGTableBloat{
		TableName: "partitioned", TotalBytes: 400, ReclaimableBytes: 100, BloatRatio: 0.25,
		Available: true, Estimated: true, Method: "pgstattuple_approx", LeafCount: 2, SampledLeafCount: 1,
	}, results[0])
	assert.True(t, results[1].Available)
	assert.False(t, results[1].Estimated)
	assert.Equal(t, 1, results[1].LeafCount)
	assert.Equal(t, 1, results[1].SampledLeafCount)
	assert.False(t, results[2].Available)

	estimated := summarizeBloat([]string{"ordinary"}, leaves[1:2], []pgBloatSample{{table: 0, totalBytes: 200}}, "pg_stat_user_tables")
	assert.True(t, estimated[0].Estimated)
}

type pgHealthQueryRowerFunc func(context.Context, string, ...any) pgx.Row

func (query pgHealthQueryRowerFunc) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	return query(ctx, sql, args...)
}

type pgHealthRowFunc func(...any) error

func (row pgHealthRowFunc) Scan(dest ...any) error {
	return row(dest...)
}

func TestDetectPGStatWALSchema(t *testing.T) {
	t.Parallel()

	probeErr := errors.New("probe failed")
	tests := []struct {
		name              string
		legacyColumnCount int64
		probeErr          error
		serverVersionNum  int
		want              pgStatWALSchema
	}{
		{name: "legacy catalog shape", legacyColumnCount: 4, serverVersionNum: 180000, want: pgStatWALSchemaLegacy},
		{name: "modern catalog shape", serverVersionNum: 170000, want: pgStatWALSchemaModern},
		{name: "partial catalog shape", legacyColumnCount: 2, serverVersionNum: 170000, want: pgStatWALSchemaUnknown},
		{name: "dropped legacy attribute excluded", legacyColumnCount: 3, serverVersionNum: 170000, want: pgStatWALSchemaUnknown},
		{name: "probe failure falls back to PG17", probeErr: probeErr, serverVersionNum: 170005, want: pgStatWALSchemaLegacy},
		{name: "probe failure falls back to PG18", probeErr: probeErr, serverVersionNum: 180001, want: pgStatWALSchemaModern},
		{name: "probe and version unknown", probeErr: probeErr, want: pgStatWALSchemaUnknown},
	}

	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			var queryText string
			queryer := pgHealthQueryRowerFunc(func(_ context.Context, sql string, args ...any) pgx.Row {
				queryText = sql
				require.Empty(t, args)
				return pgHealthRowFunc(func(dest ...any) error {
					if tc.probeErr != nil {
						return tc.probeErr
					}
					if len(dest) != 1 {
						return fmt.Errorf("got %d scan destinations, want 1", len(dest))
					}
					columnCount, ok := dest[0].(*int64)
					if !ok {
						return fmt.Errorf("scan destination is %T, want *int64", dest[0])
					}
					*columnCount = tc.legacyColumnCount
					return nil
				})
			})

			got := detectPGStatWALSchema(t.Context(), queryer, tc.serverVersionNum)
			assert.Equal(t, tc.want, got)

			queryText = compactPGHealthSQL(queryText)
			assert.Contains(t, queryText, "dovetail:pg_health")
			assert.Contains(t, queryText, "FROM pg_catalog.pg_attribute")
			assert.Contains(t, queryText, "NOT attisdropped")
			assert.Contains(t, queryText, "attnum > 0")
			for _, column := range []string{"wal_write", "wal_sync", "wal_write_time", "wal_sync_time"} {
				assert.Contains(t, queryText, "'"+column+"'")
			}
		})
	}
}

func TestCollectPGStatWALSchemaShapes(t *testing.T) {
	t.Parallel()

	legacyStats := pgStatWALStats{
		records: 11, fullPageImgs: 12, bytes: 13, buffersFull: 14,
		writes: 15, syncs: 16, writeTimeMs: 17.5, syncTimeMs: 18.5,
	}
	modernStats := pgStatWALStats{
		records: 21, fullPageImgs: 22, bytes: 23, buffersFull: 24,
		writes: 25, syncs: 26, writeTimeMs: 27.5, syncTimeMs: 28.5,
	}
	modernEmptyStats := pgStatWALStats{records: 31, fullPageImgs: 32, bytes: 33, buffersFull: 34}
	coreStats := pgStatWALStats{records: 41, fullPageImgs: 42, bytes: 43, buffersFull: 44}

	tests := []struct {
		name     string
		features PGFeatures
		row      pgStatWALStats
		query    string
	}{
		{
			name:     "PG14 through PG17 legacy columns",
			features: PGFeatures{statWALSchema: pgStatWALSchemaLegacy},
			row:      legacyStats,
			query:    "legacy",
		},
		{
			name:     "PG18 WAL IO columns",
			features: PGFeatures{statWALSchema: pgStatWALSchemaModern, HasPgStatIO: true},
			row:      modernStats,
			query:    "modern",
		},
		{
			name:     "PG18 empty WAL IO aggregate",
			features: PGFeatures{statWALSchema: pgStatWALSchemaModern, HasPgStatIO: true},
			row:      modernEmptyStats,
			query:    "modern",
		},
		{
			name:     "modern schema without pg_stat_io",
			features: PGFeatures{statWALSchema: pgStatWALSchemaModern},
			row:      coreStats,
			query:    "core",
		},
		{
			name:     "unknown schema stays on core query",
			features: PGFeatures{statWALSchema: pgStatWALSchemaUnknown, HasPgStatIO: true},
			row:      coreStats,
			query:    "core",
		},
	}

	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			var queryText string
			queryer := pgHealthQueryRowerFunc(func(_ context.Context, sql string, args ...any) pgx.Row {
				queryText = sql
				require.Empty(t, args)
				return pgHealthRowFunc(func(dest ...any) error {
					return scanPGStatWALStats(dest, tc.row)
				})
			})

			got, err := collectPGStatWAL(t.Context(), queryer, tc.features)
			require.NoError(t, err)
			assert.Equal(t, tc.row, got)

			queryText = compactPGHealthSQL(queryText)
			assert.Contains(t, queryText, "dovetail:pg_health")
			switch tc.query {
			case "legacy":
				for _, column := range []string{"wal_write", "wal_sync", "wal_write_time", "wal_sync_time"} {
					assert.Contains(t, queryText, "COALESCE("+column+", 0)")
				}
				assert.NotContains(t, queryText, "pg_catalog.pg_stat_io")
			case "modern":
				assertModernPGStatWALQuery(t, queryText)
			case "core":
				assert.NotContains(t, queryText, "pg_catalog.pg_stat_io")
				assert.Contains(t, queryText, "0::bigint")
				assert.Contains(t, queryText, "0::double precision")
				assertNoLegacyPGStatWALColumns(t, queryText)
			default:
				t.Fatalf("unknown query kind %q", tc.query)
			}
		})
	}
}

func TestCollectPGStatWALWrapsQueryError(t *testing.T) {
	t.Parallel()

	queryErr := errors.New("query failed")
	queryer := pgHealthQueryRowerFunc(func(_ context.Context, _ string, _ ...any) pgx.Row {
		return pgHealthRowFunc(func(_ ...any) error { return queryErr })
	})

	_, err := collectPGStatWAL(t.Context(), queryer, PGFeatures{})
	require.ErrorIs(t, err, queryErr)
	assert.Contains(t, err.Error(), "query pg_stat_wal")
}

func TestPGStatIOByBackendQueryExcludesWAL(t *testing.T) {
	t.Parallel()

	queryText := compactPGHealthSQL(pgStatIOByBackendQuery)
	assert.Contains(t, queryText, "WHERE object IS DISTINCT FROM 'wal'")
}

func assertModernPGStatWALQuery(t *testing.T, queryText string) {
	t.Helper()
	assert.Contains(t, queryText, "FROM pg_catalog.pg_stat_io")
	assert.Contains(t, queryText, "WHERE object = 'wal'")
	assert.Contains(t, queryText, "COALESCE(SUM(writes), 0)::bigint")
	assert.Contains(t, queryText, "COALESCE(SUM(fsyncs), 0)::bigint")
	assert.Contains(t, queryText, "COALESCE(SUM(write_time), 0::double precision)")
	assert.Contains(t, queryText, "COALESCE(SUM(fsync_time), 0::double precision)")
	assertNoLegacyPGStatWALColumns(t, queryText)
}

func assertNoLegacyPGStatWALColumns(t *testing.T, queryText string) {
	t.Helper()
	for _, column := range []string{"wal_write", "wal_sync", "wal_write_time", "wal_sync_time"} {
		assert.NotContains(t, queryText, column)
	}
}

func scanPGStatWALStats(dest []any, stats pgStatWALStats) error {
	if len(dest) != 8 {
		return fmt.Errorf("got %d scan destinations, want 8", len(dest))
	}
	integerValues := []int64{
		stats.records,
		stats.fullPageImgs,
		stats.bytes,
		stats.buffersFull,
		stats.writes,
		stats.syncs,
	}
	for index, value := range integerValues {
		target, ok := dest[index].(*int64)
		if !ok {
			return fmt.Errorf("scan destination %d is %T, want *int64", index, dest[index])
		}
		*target = value
	}
	for index, value := range []float64{stats.writeTimeMs, stats.syncTimeMs} {
		destIndex := index + len(integerValues)
		target, ok := dest[destIndex].(*float64)
		if !ok {
			return fmt.Errorf("scan destination %d is %T, want *float64", destIndex, dest[destIndex])
		}
		*target = value
	}
	return nil
}

func compactPGHealthSQL(query string) string {
	return strings.Join(strings.Fields(query), " ")
}
