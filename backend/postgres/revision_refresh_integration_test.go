// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"
)

type revisionRefreshPool struct {
	pool       *pgxpool.Pool
	closed     chan *pgconn.PgConn
	closeCount atomic.Int32
}

func newRevisionRefreshPool(t *testing.T, config *pgxpool.Config) *revisionRefreshPool {
	t.Helper()
	p := &revisionRefreshPool{closed: make(chan *pgconn.PgConn, 64)}
	config = config.Copy()
	config.MaxConns = 2
	config.MinConns = 0
	config.MinIdleConns = 0
	config.MaxConnLifetime = time.Hour
	config.MaxConnIdleTime = time.Hour
	config.BeforeClose = func(conn *pgx.Conn) { p.closeCount.Add(1); p.closed <- conn.PgConn() }
	var err error
	p.pool, err = pgxpool.NewWithConfig(coreTestContext(t), config)
	require.NoError(t, err)
	t.Cleanup(func() { closeRevisionTestPool(t, p.pool) })
	return p
}

// Hold both connections simultaneously so the returned set proves both physical
// sessions were inspected, rather than reacquiring the same idle handle twice.
func revisionRefreshConnections(t *testing.T, ctx context.Context, pool *pgxpool.Pool, warm bool) map[*pgconn.PgConn]bool {
	t.Helper()
	result := make(map[*pgconn.PgConn]bool)
	for range 2 {
		conn, err := pool.Acquire(ctx)
		if conn != nil {
			defer conn.Release()
		}
		require.NoError(t, err)
		if warm {
			// Cache relation/column metadata on each session before ALTER adds the
			// fencing columns. Select every legacy column without depending on rows.
			for _, sql := range []string{
				`SELECT id,instance_id,grpc_address,acquired_at,heartbeat_at FROM cluster_leader`,
				`SELECT id,visible_revision,updated_at FROM revision_watermark`,
				`SELECT id,compacted_revision,updated_at FROM kv_compaction`,
				`SELECT event_id,revision,key,value,event_type,lease_id,create_revision,mod_revision,version,prev_event_id,created_at FROM kv_events`,
				`SELECT key,event_id,revision,mod_revision,create_revision,lease_id,version,event_type,prev_event_id FROM kv_latest`,
			} {
				rows, err := conn.Query(ctx, sql)
				require.NoError(t, err)
				for rows.Next() {
				}
				rows.Close()
				require.NoError(t, rows.Err())
			}
		}
		result[conn.Conn().PgConn()] = true
	}
	require.Len(t, result, 2)
	return result
}

func revisionRefreshRetired(t *testing.T, p *revisionRefreshPool, old map[*pgconn.PgConn]bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	seen := make(map[*pgconn.PgConn]bool)
	for range old {
		select {
		case conn := <-p.closed:
			require.True(t, old[conn], "only the pre-refresh session should retire")
			require.False(t, seen[conn], "physical session retired once")
			seen[conn] = true
		case <-ctx.Done():
			t.Fatal("timed out waiting for BeforeClose evidence")
		}
	}
	require.Equal(t, int32(len(old)), p.closeCount.Load())
}

func TestRevisionCoreConnectionRefresh(t *testing.T) {
	_, original, fixturePool, _ := newRevisionCoreUninitialized(t)
	ctx := coreTestContext(t)
	roles := []string{"write", "read", "watch", "lease"}
	pools := make([]*revisionRefreshPool, 4)
	old := make([]map[*pgconn.PgConn]bool, 4)
	for i := range pools {
		pools[i] = newRevisionRefreshPool(t, fixturePool.Config())
		old[i] = revisionRefreshConnections(t, ctx, pools[i].pool, true)
	}
	control := newRevisionRefreshPool(t, fixturePool.Config())
	controlOld := revisionRefreshConnections(t, ctx, control.pool, true)
	c, err := NewRevisionCoordinator(ctx, control.pool, coreTestLimits())
	require.NoError(t, err)
	require.Equal(t, original.schema, c.schema)
	b := &Backend{pool: pools[0].pool, readPool: pools[1].pool, watchPool: pools[2].pool, leasePool: pools[3].pool, ctx: ctx, acquireTimeout: 3 * time.Second}
	unchanged := func(t *testing.T) {
		t.Helper()
		for i, p := range pools {
			require.Equal(t, old[i], revisionRefreshConnections(t, ctx, p.pool, false), "no partial reset: %s", roles[i])
			require.Zero(t, p.closeCount.Load())
		}
	}
	require.ErrorIs(t, b.RefreshRevisionFencingConnections(false), backend.ErrRevisionOfflineRequired)
	unchanged(t)
	for i, role := range roles {
		t.Run("busy-"+role, func(t *testing.T) {
			busy, err := pools[i].pool.Acquire(ctx)
			if busy != nil {
				defer busy.Release()
			}
			require.NoError(t, err)
			require.ErrorIs(t, b.RefreshRevisionFencingConnections(true), backend.ErrRevisionConnectionsBusy)
			busy.Release()
			unchanged(t)
		})
	}
	// Explicit rejection and a statement-budget failure must not reset control.
	_, err = c.BootstrapRevisionFencing(ctx, false)
	require.ErrorIs(t, err, backend.ErrRevisionOfflineRequired)
	c.limits.MaxStatements = 20
	_, err = c.BootstrapRevisionFencing(ctx, true)
	require.ErrorIs(t, err, backend.ErrRevisionLimit)
	require.Equal(t, controlOld, revisionRefreshConnections(t, ctx, control.pool, false))
	require.Zero(t, control.closeCount.Load())
	c.limits = coreTestLimits()
	state, err := c.BootstrapRevisionFencing(ctx, true)
	require.NoError(t, err)
	require.True(t, state.Active)
	require.False(t, state.Open)
	require.False(t, state.Ready)
	revisionRefreshRetired(t, control, controlOld)
	controlNew := revisionRefreshConnections(t, ctx, control.pool, false)
	for conn := range controlNew {
		require.False(t, controlOld[conn])
	}
	// A post-BEGIN bootstrap error also leaves the replacement sessions intact.
	_, err = c.BootstrapRevisionFencing(ctx, true)
	require.Error(t, err)
	require.Equal(t, controlNew, revisionRefreshConnections(t, ctx, control.pool, false))
	require.Equal(t, int32(2), control.closeCount.Load())
	unchanged(t) // Coordinator must not reset caller-owned backend pools.
	require.NoError(t, b.RefreshRevisionFencingConnections(true))
	for i, p := range pools {
		revisionRefreshRetired(t, p, old[i])
		for conn := range revisionRefreshConnections(t, ctx, p.pool, false) {
			require.False(t, old[i][conn], "stale session reused: %s", roles[i])
		}
	}
	after, err := c.LoadRevisionState(ctx)
	require.NoError(t, err)
	require.Equal(t, state, after)
	_, r := coreTestActivate(t, c, "refreshed-owner")
	tx, err := b.BeginFenced(ctx, r.Token, coreTestLimits())
	coreTestCleanupTxn(t, tx)
	require.NoError(t, err)
	require.NoError(t, tx.GrantLease(ctx, 700, 30))
	require.NoError(t, tx.Commit(ctx))
}

func TestRevisionCoreConnectionRefreshAliases(t *testing.T) {
	_, _, fixturePool, _ := newRevisionCoreUninitialized(t)
	ctx := coreTestContext(t)
	for _, name := range []string{"all-aliased", "read-alias-nil-optionals", "nil-write"} {
		t.Run(name, func(t *testing.T) {
			p := newRevisionRefreshPool(t, fixturePool.Config())
			old := revisionRefreshConnections(t, ctx, p.pool, true)
			b := &Backend{pool: p.pool, readPool: p.pool}
			if name == "all-aliased" {
				b.watchPool = p.pool
				b.leasePool = p.pool
			}
			if name == "nil-write" {
				b.pool = nil
				b.watchPool = p.pool
			}
			require.NoError(t, b.RefreshRevisionFencingConnections(true))
			revisionRefreshRetired(t, p, old)
			for conn := range revisionRefreshConnections(t, ctx, p.pool, false) {
				require.False(t, old[conn])
			}
			require.Equal(t, int32(2), p.closeCount.Load())
		})
	}
}
