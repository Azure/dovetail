// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package test

import (
	"context"
	"fmt"
	"os"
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

	// New databases get 8 hash partitions.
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

	const name = "dovetail_partitions32"
	_, _ = pg.Pool().Exec(ctx, "DROP DATABASE IF EXISTS "+name+" WITH (FORCE)")
	_, err := pg.Pool().Exec(ctx, "CREATE DATABASE "+name)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = pg.Pool().Exec(context.Background(), "DROP DATABASE IF EXISTS "+name+" WITH (FORCE)")
	})
	dsn := strings.Replace(pg.DSN(), "dbname=dovetail", "dbname="+name, 1)
	require.NotEqual(t, pg.DSN(), dsn)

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
