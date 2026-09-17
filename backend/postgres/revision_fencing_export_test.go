// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// NewRevisionFencingTestBackend is exported only in the test build. It avoids
// NewBackend's full bootstrap and workers, and owns only its UUID schema/pool.
func NewRevisionFencingTestBackend(t *testing.T) (*Backend, *pgxpool.Pool, string) {
	t.Helper()
	if testing.Short() {
		t.Skip("revision fencing SQL tests require non-short mode")
	}
	dsn := os.Getenv("DOVETAIL_REVISION_TEST_DSN")
	if dsn == "" {
		t.Skip("set DOVETAIL_REVISION_TEST_DSN to a disposable PostgreSQL database")
	}
	config, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal("invalid DOVETAIL_REVISION_TEST_DSN (details suppressed to protect credentials)")
	}
	schema := uuid.NewString()
	quotedSchema := pgx.Identifier{schema}.Sanitize()
	config.MaxConns = 4
	config.MinConns = 0
	config.MinIdleConns = 0
	config.ConnConfig.ConnectTimeout = 5 * time.Second
	config.ConnConfig.RuntimeParams["search_path"] = quotedSchema
	config.ConnConfig.RuntimeParams["statement_timeout"] = "10000"
	config.ConnConfig.RuntimeParams["lock_timeout"] = "5000"
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	admin, err := pgx.ConnectConfig(ctx, config.ConnConfig.Copy())
	if err != nil {
		t.Fatal("cannot connect using DOVETAIL_REVISION_TEST_DSN (details suppressed to protect credentials)")
	}
	t.Cleanup(func() {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer closeCancel()
		require.NoError(t, admin.Close(closeCtx))
	})
	_, err = admin.Exec(ctx, "CREATE SCHEMA "+quotedSchema)
	require.NoError(t, err)
	var pool *pgxpool.Pool
	t.Cleanup(func() {
		// Keep schema cleanup independent of leak assertions and pool shutdown.
		defer func() {
			cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cleanupCancel()
			_, err := admin.Exec(cleanupCtx, "DROP SCHEMA "+quotedSchema+" CASCADE")
			assert.NoError(t, err)
		}()
		// Transaction cleanups registered by callers run first (LIFO), including
		// explicit Release after successful pipelined commits.
		if pool != nil {
			closeRevisionTestPool(t, pool)
		}
	})
	pool, err = pgxpool.NewWithConfig(ctx, config)
	require.NoError(t, err)
	var currentSchema, searchPath string
	require.NoError(t, pool.QueryRow(ctx, `SELECT current_schema(), current_setting('search_path')`).Scan(&currentSchema, &searchPath))
	require.Equal(t, schema, currentSchema)
	require.Equal(t, quotedSchema, searchPath)
	_, err = pool.Exec(ctx, `
		CREATE TABLE kv_events (
			event_id BIGINT GENERATED ALWAYS AS IDENTITY,
			revision BIGINT NOT NULL, key BYTEA NOT NULL, value BYTEA,
			event_type SMALLINT NOT NULL, lease_id BIGINT,
			create_revision BIGINT NOT NULL DEFAULT 0,
			mod_revision BIGINT NOT NULL DEFAULT 0,
			version BIGINT NOT NULL DEFAULT 1,
			prev_event_id BIGINT NOT NULL DEFAULT 0,
			created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
			PRIMARY KEY (revision, event_id)
		);
		CREATE TABLE kv_latest (
			key BYTEA PRIMARY KEY, event_id BIGINT NOT NULL, revision BIGINT NOT NULL,
			mod_revision BIGINT, create_revision BIGINT, lease_id BIGINT DEFAULT 0,
			version BIGINT, event_type SMALLINT DEFAULT 0, prev_event_id BIGINT DEFAULT 0
		);
		CREATE SEQUENCE revision_seq AS BIGINT START WITH 0 MINVALUE 0
			INCREMENT BY 100000 NO CYCLE CACHE 1;
		CREATE TABLE revision_watermark (
			id BOOLEAN PRIMARY KEY DEFAULT true CHECK (id = true),
			visible_revision BIGINT NOT NULL DEFAULT 0,
			updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
		);
		INSERT INTO revision_watermark (id, visible_revision) VALUES (true, 0);
	`)
	require.NoError(t, err)
	for _, relation := range []string{"kv_events", "kv_latest", "revision_seq", "revision_watermark"} {
		var resolvedSchema string
		require.NoError(t, pool.QueryRow(ctx, `
			SELECT n.nspname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
			WHERE c.oid = to_regclass($1)`, relation).Scan(&resolvedSchema))
		require.Equal(t, schema, resolvedSchema)
	}
	// Prefix keys too: advisory locks hash keys database-wide, not per schema.
	return &Backend{pool: pool, readPool: pool, ctx: t.Context(), acquireTimeout: 3 * time.Second}, pool, schema + "/"
}

func closeRevisionTestPool(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	assert.Zero(t, pool.Stat().AcquiredConns(), "connection leak before cleanup; cleanup is not proof of rollback")
	done := make(chan struct{})
	// Close exits once all registered transaction cleanups release their handles.
	// A regression leaking a handle must fail, not hang the engine diagnostic.
	go func() { pool.Close(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Error("pool close timed out waiting for leaked connection handles")
	}
}
