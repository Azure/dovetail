// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package test

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	postgresbackend "github.com/Azure/dovetail/backend/postgres"
)

func TestPostgresKVEventsPartitionTopology(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test")
	}
	if os.Getenv("ETCD") == "1" || os.Getenv("BACKEND") == "etcd" {
		t.Skip("PostgreSQL schema test")
	}
	checkDockerRunning(t)

	testMutex.Lock()
	defer testMutex.Unlock()

	ctx := context.Background()
	pg := GetSharedPostgres(ctx)
	require.NoError(t, pg.ClearData())
	if strategy := kvEventsPartitionStrategy(t, pg.Pool()); strategy != "h" {
		t.Skipf("kv_events partition strategy %q: the hash layout is tested with %s=hash", strategy, "DOVETAIL_KV_EVENTS_LAYOUT")
	}

	// New hash-layout databases get 8 hash partitions.
	const partitions = 8
	assertKVEventsPartitionTopology(t, ctx, pg.Pool(), partitions)
	assertKVEventsStorageReloptions(t, ctx, pg.Pool(), partitions)

	_, err := pg.Pool().Exec(ctx, `DROP TABLE kv_events_p07`)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = pg.Pool().Exec(context.Background(), `
			CREATE TABLE IF NOT EXISTS kv_events_p07 PARTITION OF kv_events
			FOR VALUES WITH (MODULUS 8, REMAINDER 7)
		`)
	})

	backend, err := postgresbackend.NewBackend(pg.DSN(), postgresbackend.DefaultPoolConfig())
	require.NoError(t, err)
	backend.Close()

	assertKVEventsPartitionTopology(t, ctx, pg.Pool(), partitions)
	assertKVEventsStorageReloptions(t, ctx, pg.Pool(), partitions)
}

const partitionFixtureDatabase = "dovetail_partitions32"

// TestPostgresKVEventsKeepsExistingPartitionCount starts a backend on a
// database whose kv_events was created with 32 hash partitions, as earlier
// releases did, and requires the 32-partition layout to be kept as is.
func TestPostgresKVEventsKeepsExistingPartitionCount(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test")
	}
	if os.Getenv("ETCD") == "1" || os.Getenv("BACKEND") == "etcd" {
		t.Skip("PostgreSQL schema test")
	}
	checkDockerRunning(t)

	testMutex.Lock()
	defer testMutex.Unlock()

	ctx := context.Background()
	pg := GetSharedPostgres(ctx)

	const name = partitionFixtureDatabase
	_, _ = pg.Pool().Exec(ctx, "DROP DATABASE IF EXISTS "+name+" WITH (FORCE)")
	_, err := pg.Pool().Exec(ctx, "CREATE DATABASE "+name)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = pg.Pool().Exec(context.Background(), "DROP DATABASE IF EXISTS "+name+" WITH (FORCE)")
	})
	dsn := partitionFixtureDSN(pg.DSN())

	conn, err := pgx.Connect(ctx, dsn)
	require.NoError(t, err)
	_, err = conn.Exec(ctx, `
		CREATE TABLE kv_events (
			event_id BIGINT GENERATED ALWAYS AS IDENTITY,
			revision BIGINT NOT NULL,
			key BYTEA NOT NULL,
			value BYTEA,
			event_type SMALLINT NOT NULL,
			lease_id BIGINT,
			create_revision BIGINT NOT NULL DEFAULT 0,
			mod_revision BIGINT NOT NULL DEFAULT 0,
			version BIGINT NOT NULL DEFAULT 1,
			prev_event_id BIGINT NOT NULL DEFAULT 0,
			created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
			PRIMARY KEY (revision, event_id)
		) PARTITION BY HASH (event_id)`)
	require.NoError(t, err)
	for i := range 32 {
		_, err = conn.Exec(ctx, fmt.Sprintf(
			`CREATE TABLE kv_events_p%02d PARTITION OF kv_events FOR VALUES WITH (MODULUS 32, REMAINDER %d)`, i, i))
		require.NoError(t, err)
	}
	require.NoError(t, conn.Close(ctx))

	backend, err := postgresbackend.NewBackend(dsn, postgresbackend.DefaultPoolConfig())
	require.NoError(t, err)
	backend.Close()

	pool, err := pgxpool.New(ctx, dsn)
	require.NoError(t, err)
	defer pool.Close()
	assertKVEventsPartitionTopology(t, ctx, pool, 32)
	assertKVEventsStorageReloptions(t, ctx, pool, 32)

	// A restart takes the fast path on the complete 32-partition schema.
	backend, err = postgresbackend.NewBackend(dsn, postgresbackend.DefaultPoolConfig())
	require.NoError(t, err)
	backend.Close()
	assertKVEventsPartitionTopology(t, ctx, pool, 32)
}

// Override only the database. pgx uses the last occurrence in both keyword
// connection strings and URL query options; a URL option also overrides its path.
func partitionFixtureDSN(dsn string) string {
	if strings.HasPrefix(dsn, "postgres://") || strings.HasPrefix(dsn, "postgresql://") {
		separator := "?"
		if _, query, ok := strings.Cut(dsn, "?"); ok {
			separator = ""
			if query != "" && !strings.HasSuffix(query, "&") {
				separator = "&"
			}
		}
		return dsn + separator + "dbname=" + partitionFixtureDatabase
	}
	return dsn + " dbname=" + partitionFixtureDatabase
}

func TestPartitionFixtureDSN(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name string
		dsn  string
	}{
		{name: "keyword", dsn: "host=localhost user=tester password='secret dbname=dovetail' dbname=dovetail sslmode=disable"},
		{name: "URI", dsn: "postgres://tester:secret@localhost:5433/dovetail"},
		{name: "URI with options", dsn: "postgresql://tester:secret@localhost:5433/alt?dbname=dovetail&sslmode=disable"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			before, err := pgx.ParseConfig(tt.dsn)
			require.NoError(t, err)
			after, err := pgx.ParseConfig(partitionFixtureDSN(tt.dsn))
			require.NoError(t, err)
			require.Equal(t, "dovetail_partitions32", after.Database)
			require.Equal(t, before.Host, after.Host)
			require.Equal(t, before.Port, after.Port)
			require.Equal(t, before.User, after.User)
			require.Equal(t, before.Password, after.Password)
			require.Equal(t, before.TLSConfig == nil, after.TLSConfig == nil)
		})
	}
}

// kvEventsPartitionStrategy returns pg_partitioned_table.partstrat of
// kv_events: "h" for the hash layout, "l" for the range layout (by tier,
// then by revision), "" when it is not partitioned.
func kvEventsPartitionStrategy(t *testing.T, pool *pgxpool.Pool) string {
	t.Helper()
	var strategy string
	require.NoError(t, pool.QueryRow(t.Context(), `
		SELECT COALESCE((SELECT partstrat::text FROM pg_partitioned_table WHERE partrelid = 'kv_events'::regclass), '')
	`).Scan(&strategy))
	return strategy
}

// TestPostgresKVEventsRangeTopology checks the range layout of a new
// database: the retained partition and contiguous tier-0 partitions from
// MINVALUE to the horizon, each with the storage parameters, and that a
// restart changes nothing.
func TestPostgresKVEventsRangeTopology(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test")
	}
	if os.Getenv("ETCD") == "1" || os.Getenv("BACKEND") == "etcd" {
		t.Skip("PostgreSQL schema test")
	}
	checkDockerRunning(t)

	testMutex.Lock()
	defer testMutex.Unlock()

	ctx := context.Background()
	pg := GetSharedPostgres(ctx)
	require.NoError(t, pg.ClearData())
	if strategy := kvEventsPartitionStrategy(t, pg.Pool()); strategy != "l" {
		t.Skipf("kv_events partition strategy %q: the range layout needs a new database on PostgreSQL 16 or later", strategy)
	}
	before := assertKVEventsRangeTopology(t, ctx, pg.Pool())

	backend, err := postgresbackend.NewBackend(pg.DSN(), postgresbackend.DefaultPoolConfig())
	require.NoError(t, err)
	backend.Close()
	require.Equal(t, before, assertKVEventsRangeTopology(t, ctx, pg.Pool()), "a restart must not change the partitions")
}

// assertKVEventsRangeTopology checks the range layout's partitions:
// kv_events_live and kv_events_retained by tier, and tier-0 leaves of
// kv_events_live contiguous from the lowest one to the horizon, each with
// the storage parameters. It returns the leaves' bounds by name.
func assertKVEventsRangeTopology(t *testing.T, ctx context.Context, pool *pgxpool.Pool) map[string]string {
	t.Helper()
	children := func(parent string) map[string]string {
		rows, err := pool.Query(ctx, `
			SELECT c.relname, pg_get_expr(c.relpartbound, c.oid), COALESCE(c.reloptions, '{}'::text[])
			FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid
			WHERE i.inhparent = $1::regclass`, parent)
		require.NoError(t, err)
		bounds := map[string]string{}
		for rows.Next() {
			var name, bound string
			var options []string
			require.NoError(t, rows.Scan(&name, &bound, &options))
			bounds[name] = bound
			if name != "kv_events_live" {
				require.Contains(t, options, "autovacuum_vacuum_scale_factor=0.01", name)
				require.Contains(t, options, "toast_tuple_target=8160", name)
			}
		}
		require.NoError(t, rows.Err())
		return bounds
	}
	require.Equal(t, map[string]string{
		"kv_events_live":     "FOR VALUES IN ('0')",
		"kv_events_retained": "FOR VALUES IN ('1')",
	}, children("kv_events"))
	leaves := children("kv_events_live")
	his := map[string]string{}
	lowest := ""
	for name, bound := range leaves {
		var from, to string
		_, err := fmt.Sscanf(strings.NewReplacer("(", " ", ")", " ", "'", "").Replace(bound), "FOR VALUES FROM %s TO %s", &from, &to)
		require.NoError(t, err, "partition %s bound %q", name, bound)
		if from == "MINVALUE" {
			from = "0"
		}
		require.Equal(t, fmt.Sprintf("kv_events_r%020s", from), name)
		his[from] = to
		if lowest == "" || len(from) < len(lowest) || (len(from) == len(lowest) && from < lowest) {
			lowest = from
		}
	}
	var horizon int64
	require.NoError(t, pool.QueryRow(ctx, `SELECT horizon FROM kv_events_partition_state WHERE id`).Scan(&horizon))
	at := lowest
	for range his {
		next, ok := his[at]
		require.True(t, ok, "no partition starts at %s: %v", at, leaves)
		at = next
	}
	require.Equal(t, strconv.FormatInt(horizon, 10), at, "the partitions must end at the horizon")
	return leaves
}

func assertKVEventsStorageReloptions(t *testing.T, ctx context.Context, pool *pgxpool.Pool, partitions int) {
	t.Helper()

	var parentOptions []string
	require.NoError(t, pool.QueryRow(ctx, `
		SELECT COALESCE(reloptions, '{}'::text[])
		FROM pg_class
		WHERE oid = 'kv_events'::regclass
	`).Scan(&parentOptions))
	require.NotContains(t, parentOptions, "autovacuum_vacuum_scale_factor=0.01")
	require.NotContains(t, parentOptions, "autovacuum_analyze_scale_factor=0.01")
	require.NotContains(t, parentOptions, "toast_tuple_target=8160")

	for i := range partitions {
		name := fmt.Sprintf("kv_events_p%02d", i)
		var options []string
		require.NoError(t, pool.QueryRow(ctx, `
			SELECT COALESCE(reloptions, '{}'::text[])
			FROM pg_class
			WHERE oid = $1::regclass
		`, name).Scan(&options))
		require.Contains(t, options, "autovacuum_vacuum_scale_factor=0.01", name)
		require.Contains(t, options, "autovacuum_analyze_scale_factor=0.01", name)
		require.Contains(t, options, "toast_tuple_target=8160", name)
	}
}

func assertKVEventsPartitionTopology(t *testing.T, ctx context.Context, pool *pgxpool.Pool, partitions int) {
	t.Helper()

	rows, err := pool.Query(ctx, `
		SELECT child.relname, pg_get_expr(child.relpartbound, child.oid)
		FROM pg_inherits i
		JOIN pg_class parent ON parent.oid = i.inhparent
		JOIN pg_class child ON child.oid = i.inhrelid
		JOIN pg_namespace n ON n.oid = parent.relnamespace
		WHERE n.nspname = 'public' AND parent.relname = 'kv_events'
	`)
	require.NoError(t, err)

	seen := make(map[string]string, partitions)
	for rows.Next() {
		var name, bound string
		require.NoError(t, rows.Scan(&name, &bound))
		seen[name] = strings.Join(strings.Fields(strings.ToLower(bound)), "")
	}
	require.NoError(t, rows.Err())
	rows.Close()

	require.Len(t, seen, partitions)
	for i := range partitions {
		name := fmt.Sprintf("kv_events_p%02d", i)
		want := fmt.Sprintf("forvalueswith(modulus%d,remainder%d)", partitions, i)
		require.Equal(t, want, seen[name], "partition %s has unexpected bounds", name)
	}
}
