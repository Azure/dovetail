// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package test

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"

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

	assertKVEventsPartitionTopology(t, ctx, pg)
	assertKVEventsStorageReloptions(t, ctx, pg)

	_, err := pg.Pool().Exec(ctx, `DROP TABLE kv_events_p31`)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = pg.Pool().Exec(context.Background(), `
			CREATE TABLE IF NOT EXISTS kv_events_p31 PARTITION OF kv_events
			FOR VALUES WITH (MODULUS 32, REMAINDER 31)
		`)
	})

	backend, err := postgresbackend.NewBackend(pg.DSN(), postgresbackend.DefaultPoolConfig())
	require.NoError(t, err)
	backend.Close()

	assertKVEventsPartitionTopology(t, ctx, pg)
	assertKVEventsStorageReloptions(t, ctx, pg)
}

func assertKVEventsStorageReloptions(t *testing.T, ctx context.Context, pg *postgres) {
	t.Helper()

	var parentOptions []string
	require.NoError(t, pg.Pool().QueryRow(ctx, `
		SELECT COALESCE(reloptions, '{}'::text[])
		FROM pg_class
		WHERE oid = 'kv_events'::regclass
	`).Scan(&parentOptions))
	require.NotContains(t, parentOptions, "autovacuum_vacuum_scale_factor=0.01")
	require.NotContains(t, parentOptions, "autovacuum_analyze_scale_factor=0.01")
	require.NotContains(t, parentOptions, "toast_tuple_target=8160")

	for i := range 32 {
		name := fmt.Sprintf("kv_events_p%02d", i)
		var options []string
		require.NoError(t, pg.Pool().QueryRow(ctx, `
			SELECT COALESCE(reloptions, '{}'::text[])
			FROM pg_class
			WHERE oid = $1::regclass
		`, name).Scan(&options))
		require.Contains(t, options, "autovacuum_vacuum_scale_factor=0.01", name)
		require.Contains(t, options, "autovacuum_analyze_scale_factor=0.01", name)
		require.Contains(t, options, "toast_tuple_target=8160", name)
	}
}

func assertKVEventsPartitionTopology(t *testing.T, ctx context.Context, pg *postgres) {
	t.Helper()

	rows, err := pg.Pool().Query(ctx, `
		SELECT child.relname, pg_get_expr(child.relpartbound, child.oid)
		FROM pg_inherits i
		JOIN pg_class parent ON parent.oid = i.inhparent
		JOIN pg_class child ON child.oid = i.inhrelid
		JOIN pg_namespace n ON n.oid = parent.relnamespace
		WHERE n.nspname = 'public' AND parent.relname = 'kv_events'
	`)
	require.NoError(t, err)

	seen := make(map[string]string, 32)
	for rows.Next() {
		var name, bound string
		require.NoError(t, rows.Scan(&name, &bound))
		seen[name] = strings.Join(strings.Fields(strings.ToLower(bound)), "")
	}
	require.NoError(t, rows.Err())
	rows.Close()

	require.Len(t, seen, 32)
	for i := range 32 {
		name := fmt.Sprintf("kv_events_p%02d", i)
		want := fmt.Sprintf("forvalueswith(modulus32,remainder%d)", i)
		require.Equal(t, want, seen[name], "partition %s has unexpected bounds", name)
	}
}
