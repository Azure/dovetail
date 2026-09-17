// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"
)

func TestRevisionRefreshRequiresOfflineConfirmation(t *testing.T) {
	t.Parallel()
	// Uninitialized pools would panic if false confirmation touched pool state.
	b := &Backend{pool: &pgxpool.Pool{}, readPool: &pgxpool.Pool{}, watchPool: &pgxpool.Pool{}, leasePool: &pgxpool.Pool{}}
	require.ErrorIs(t, b.RefreshRevisionFencingConnections(false), backend.ErrRevisionOfflineRequired)
}

func TestRevisionRefreshNilAndAliasedIdlePools(t *testing.T) {
	t.Parallel()
	require.NoError(t, (&Backend{}).RefreshRevisionFencingConnections(true))
	// pgxpool constructs lazily: this test neither connects nor sends SQL.
	config, err := pgxpool.ParseConfig("postgres://localhost/unused")
	require.NoError(t, err)
	config.MinConns = 0
	config.MinIdleConns = 0
	pool, err := pgxpool.NewWithConfig(t.Context(), config)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	for _, b := range []*Backend{
		{pool: pool},
		{pool: pool, readPool: pool},
		{pool: pool, readPool: pool, watchPool: pool, leasePool: pool},
	} {
		require.NoError(t, b.RefreshRevisionFencingConnections(true))
		require.Zero(t, pool.Stat().TotalConns())
	}
}
