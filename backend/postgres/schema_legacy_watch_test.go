// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

// legacyWatchTablesDDL recreates the tables of the removed watch-index
// delivery path as older versions created them, with a row in each.
const legacyWatchTablesDDL = `
	CREATE TABLE kv_watch_registry (
		pattern_type SMALLINT NOT NULL, pattern_key BYTEA NOT NULL, instance_id TEXT NOT NULL,
		heartbeat_at TIMESTAMPTZ NOT NULL DEFAULT now(),
		PRIMARY KEY (pattern_type, pattern_key, instance_id));
	CREATE INDEX kv_watch_registry_heartbeat_idx ON kv_watch_registry (heartbeat_at);
	CREATE TABLE kv_watch_index (
		id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY, pattern_type SMALLINT NOT NULL,
		pattern_key BYTEA NOT NULL, revision BIGINT NOT NULL, sequence BIGINT NOT NULL,
		event_key BYTEA NOT NULL, event_type SMALLINT NOT NULL, event_value BYTEA,
		create_revision BIGINT NOT NULL, mod_revision BIGINT NOT NULL, version BIGINT NOT NULL,
		lease_id BIGINT, event_id BIGINT NOT NULL, prev_event_id BIGINT);
	CREATE INDEX kv_watch_index_scan_idx ON kv_watch_index (pattern_type, pattern_key, revision, sequence);
	CREATE INDEX kv_watch_index_revision_idx ON kv_watch_index (revision);
	CREATE INDEX kv_watch_index_prev_event_id_idx ON kv_watch_index (prev_event_id);
	CREATE TABLE kv_watch_sequences (
		pattern_type SMALLINT NOT NULL, pattern_key BYTEA NOT NULL,
		next_sequence BIGINT NOT NULL DEFAULT 1, PRIMARY KEY (pattern_type, pattern_key));
	CREATE TABLE watch_registry_version (
		id BOOLEAN PRIMARY KEY DEFAULT true CHECK (id = true), version BIGINT NOT NULL DEFAULT 0);
	INSERT INTO kv_watch_registry (pattern_type, pattern_key, instance_id) VALUES (1, '/registry/', 'old');
	INSERT INTO kv_watch_index (pattern_type, pattern_key, revision, sequence, event_key, event_type,
		create_revision, mod_revision, version, event_id) VALUES (1, '/registry/', 1, 1, '/registry/a', 0, 1, 1, 1, 1);
	INSERT INTO kv_watch_sequences (pattern_type, pattern_key) VALUES (1, '/registry/');
	INSERT INTO watch_registry_version (id, version) VALUES (true, 7);`

// schemaTestDatabase creates a disposable database (schema checks inspect the
// public schema, so an isolated database is required) and returns a pool on it.
func schemaTestDatabase(t *testing.T) *pgxpool.Pool {
	t.Helper()
	if testing.Short() {
		t.Skip("disposable PostgreSQL required")
	}
	dsn := os.Getenv("DOVETAIL_REVISION_TEST_DSN")
	if dsn == "" {
		t.Skip("set DOVETAIL_REVISION_TEST_DSN")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	admin, err := pgx.Connect(ctx, dsn)
	require.NoError(t, err)
	name := "schema_" + uuid.NewString()
	_, err = admin.Exec(ctx, "CREATE DATABASE "+pgx.Identifier{name}.Sanitize())
	require.NoError(t, err)
	t.Cleanup(func() {
		// Many parallel tests create and drop databases; each drop waits for
		// a checkpoint, so allow for a queue of them.
		cleanup, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		_, err := admin.Exec(cleanup, "DROP DATABASE "+pgx.Identifier{name}.Sanitize()+" WITH (FORCE)")
		require.NoError(t, err)
		require.NoError(t, admin.Close(cleanup))
	})
	u, err := url.Parse(dsn)
	require.NoError(t, err)
	u.Path = "/" + name
	pool, err := pgxpool.New(ctx, u.String())
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	return pool
}

func requireSchemaTables(t *testing.T, pool *pgxpool.Pool, wantLegacy, wantAck int) {
	t.Helper()
	ctx := t.Context()
	var legacy, ack int
	require.NoError(t, pool.QueryRow(ctx, `SELECT
		(SELECT count(*) FROM pg_tables WHERE schemaname = 'public' AND tablename = ANY($1::text[])),
		(SELECT count(*) FROM pg_attribute a JOIN pg_class c ON a.attrelid = c.oid
		 WHERE c.relname = 'watch_registry_ack' AND a.attname = 'compacted_revision' AND NOT a.attisdropped)`,
		legacyWatchTables).Scan(&legacy, &ack))
	require.Equal(t, wantLegacy, legacy, "legacy watch tables")
	require.Equal(t, wantAck, ack, "watch_registry_ack with compacted_revision")
}

// TestCreateSchemaDropsLegacyWatchTables verifies that schema setup removes
// the legacy watch-index tables from a database created by an older version,
// through either the targeted watch-table upgrade or the full DDL path, and
// that every database ends in the same complete state as a fresh one.
func TestCreateSchemaDropsLegacyWatchTables(t *testing.T) {
	t.Parallel()
	for _, layout := range []kvEventsLayout{kvEventsLayoutHashPartitioned, kvEventsLayoutRangePartitioned} {
		t.Run(string(layout), func(t *testing.T) {
			t.Parallel()
			testCreateSchemaDropsLegacyWatchTables(t, layout)
		})
	}
}

func testCreateSchemaDropsLegacyWatchTables(t *testing.T, layout kvEventsLayout) {
	const blockSize = 1000
	tests := []struct {
		name string
		// prepare turns a freshly created current schema into an older one.
		prepare        string
		wantTargeted   bool
		wantIncomplete bool
	}{
		{name: "fresh database"},
		{name: "legacy watch tables", prepare: legacyWatchTablesDDL, wantTargeted: true, wantIncomplete: true},
		{
			name:    "legacy watch tables without ack table",
			prepare: `DROP TABLE watch_registry_ack;` + legacyWatchTablesDDL, wantTargeted: true, wantIncomplete: true,
		},
		{
			name:    "legacy watch tables with other migration pending",
			prepare: `DROP INDEX kv_key_leases_key_idx;` + legacyWatchTablesDDL, wantIncomplete: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			pool := schemaTestDatabase(t)
			ctx := t.Context()

			require.NoError(t, createSchema(pool, blockSize, layout))
			complete, err := schemaIsComplete(ctx, pool, layout)
			require.NoError(t, err)
			require.True(t, complete, "fresh schema is complete")
			requireSchemaTables(t, pool, 0, 1)

			if tt.prepare != "" {
				_, err := pool.Exec(ctx, tt.prepare)
				require.NoError(t, err)
			}
			complete, err = schemaIsComplete(ctx, pool, layout)
			require.NoError(t, err)
			require.Equal(t, !tt.wantIncomplete, complete)
			targeted, err := onlyWatchTablesOutdated(ctx, pool, layout)
			require.NoError(t, err)
			require.Equal(t, tt.wantTargeted, targeted)

			require.NoError(t, createSchema(pool, blockSize, layout))
			complete, err = schemaIsComplete(ctx, pool, layout)
			require.NoError(t, err)
			require.True(t, complete, "schema setup must end complete")
			requireSchemaTables(t, pool, 0, 1)
			state, err := querySchemaState(ctx, pool, layout)
			require.NoError(t, err)
			rangeTables := 0
			if layout == kvEventsLayoutRangePartitioned {
				rangeTables = len(rangeSchemaTables)
			}
			indexes := len(schemaIndexes(layout))
			require.Equal(t, schemaState{
				coreTables: len(coreSchemaTables), ackTables: 1, rangeTables: rangeTables, indexes: indexes,
				sequences: expectedSequenceCount, columns: state.columns,
				wantRangeTables: rangeTables, wantIndexes: indexes,
			}, state)
			require.GreaterOrEqual(t, state.columns, expectedMigrationColumnCount)

			// Setup is idempotent once complete.
			require.NoError(t, createSchema(pool, blockSize, layout))
			requireSchemaTables(t, pool, 0, 1)
		})
	}
}
