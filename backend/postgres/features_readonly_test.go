// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Azure/dovetail/backend"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

type featureSQLTrace struct {
	mu      sync.Mutex
	queries []string
}

func (t *featureSQLTrace) TraceQueryStart(ctx context.Context, _ *pgx.Conn, d pgx.TraceQueryStartData) context.Context {
	t.mu.Lock()
	t.queries = append(t.queries, d.SQL)
	t.mu.Unlock()
	return ctx
}
func (*featureSQLTrace) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func TestFeaturesAndCurrentBackendDoNotDDL(t *testing.T) {
	if testing.Short() {
		t.Skip("disposable PostgreSQL required")
	}
	dsn := os.Getenv("DOVETAIL_REVISION_TEST_DSN")
	if dsn == "" {
		t.Skip("set DOVETAIL_REVISION_TEST_DSN")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	admin, err := pgx.Connect(ctx, dsn)
	require.NoError(t, err)
	defer admin.Close(context.Background())
	name := "features_" + uuid.NewString()
	_, err = admin.Exec(ctx, "CREATE DATABASE "+pgx.Identifier{name}.Sanitize())
	require.NoError(t, err)
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := admin.Exec(cleanup, "DROP DATABASE "+pgx.Identifier{name}.Sanitize())
		require.NoError(t, err)
	}()
	u, err := url.Parse(dsn)
	require.NoError(t, err)
	u.Path = "/" + name
	cfg := PoolConfig{WriteMaxConns: 2, ReadMaxConns: 2}
	first, err := NewBackend(u.String(), cfg)
	require.NoError(t, err)
	defer first.Close()
	manager, err := NewRevisionCoordinator(ctx, first.GetControlPool(), backend.RevisionExecutionLimits{MaxStatements: 21, StatementTimeout: time.Second, IdleTimeout: time.Second})
	require.NoError(t, err)
	_, err = manager.BootstrapRevisionFencing(ctx, true)
	require.NoError(t, err)
	trace := &featureSQLTrace{}
	cfg.queryTracer = trace
	second, err := NewBackend(u.String(), cfg)
	require.NoError(t, err)
	defer second.Close()
	_ = second.Features(ctx) // uncached discovery on a live, current schema
	trace.mu.Lock()
	defer trace.mu.Unlock()
	require.NotEmpty(t, trace.queries)
	for _, sql := range trace.queries {
		upper := strings.ToUpper(sql)
		for _, ddl := range []string{"CREATE ", "ALTER ", "DROP "} {
			require.NotContains(t, upper, ddl, "live discovery and current constructor must not execute DDL")
		}
	}
}
