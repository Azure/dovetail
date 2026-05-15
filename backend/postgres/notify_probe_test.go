// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestClassifyProbeErr exercises the classifier directly with synthetic errors
// covering every recognised path.
func TestClassifyProbeErr(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		err      error
		expected NotifyProbeResult
	}{
		{
			name:     "nil error reports supported",
			err:      nil,
			expected: NotifyProbeResult{Supported: true},
		},
		{
			name:     "0A000 feature_not_supported",
			err:      &pgconn.PgError{Code: sqlstateFeatureNotSupported, Message: "LISTEN is not supported"},
			expected: NotifyProbeResult{Supported: false, Reason: "feature_not_supported"},
		},
		{
			name:     "42883 pg_notify undefined",
			err:      &pgconn.PgError{Code: sqlstateUndefinedFunction, Message: "function pg_notify does not exist"},
			expected: NotifyProbeResult{Supported: false, Reason: "pg_notify_undefined"},
		},
		{
			name:     "wrapped 0A000 still classifies",
			err:      fmt.Errorf("listen failed: %w", &pgconn.PgError{Code: sqlstateFeatureNotSupported}),
			expected: NotifyProbeResult{Supported: false, Reason: "feature_not_supported"},
		},
		{
			name:     "CRDB unimplemented substring",
			err:      errors.New("ERROR: at or near \"listen\": syntax error: unimplemented: this syntax"),
			expected: NotifyProbeResult{Supported: false, Reason: "crdb_unimplemented"},
		},
		{
			name:     "case-insensitive Unimplemented",
			err:      errors.New("Unimplemented in this distribution"),
			expected: NotifyProbeResult{Supported: false, Reason: "crdb_unimplemented"},
		},
		{
			name:     "unknown error becomes probe error",
			err:      errors.New("kaboom"),
			expected: NotifyProbeResult{Supported: false, Reason: "probe error: kaboom"},
		},
	}

	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := classifyProbeErr(tc.err)
			assert.Equal(t, tc.expected, got)
		})
	}
}

// TestProbeNotifySupport_Live runs the full probe against a live PostgreSQL
// pool. Requires DOVETAIL_TEST_DSN to be set; otherwise the test is skipped.
// This validates the happy path on a backend that actually implements
// LISTEN/NOTIFY (vanilla Postgres).
func TestProbeNotifySupport_Live(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test")
	}
	dsn := os.Getenv("DOVETAIL_TEST_DSN")
	if dsn == "" {
		dsn = os.Getenv("DATABASE_URL")
	}
	if dsn == "" {
		t.Skip("set DOVETAIL_TEST_DSN to run")
	}

	cfg, err := pgxpool.ParseConfig(dsn)
	require.NoError(t, err)
	cfg.MaxConns = 2

	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	require.NoError(t, err)
	defer pool.Close()

	res := ProbeNotifySupport(context.Background(), pool, 2*time.Second)
	assert.True(t, res.Supported, "vanilla Postgres should support LISTEN/NOTIFY (reason=%q)", res.Reason)
	assert.Empty(t, res.Reason)
}
