// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"
)

func TestResolveReadPoolShards(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name      string
		requested int
		maxConns  int32
		want      int
	}{
		{name: "no connections", requested: 0, maxConns: 0, want: 1},
		{name: "explicit with no connections", requested: 4, maxConns: 0, want: 1},
		{name: "auto small pool", requested: 0, maxConns: 10, want: 1},
		{name: "auto below two shards", requested: 0, maxConns: 47, want: 1},
		{name: "auto rounds up to two shards", requested: 0, maxConns: 48, want: 2},
		{name: "auto rounds down", requested: 0, maxConns: 79, want: 2},
		{name: "auto fallback budget", requested: 0, maxConns: 149, want: 5},
		{name: "auto 150", requested: 0, maxConns: 150, want: 5},
		{name: "auto large pool", requested: 0, maxConns: 1000, want: 31},
		{name: "negative is auto", requested: -3, maxConns: 150, want: 5},
		{name: "explicit one", requested: 1, maxConns: 150, want: 1},
		{name: "explicit kept below min shard size", requested: 30, maxConns: 150, want: 30},
		{name: "explicit capped at max conns", requested: 8, maxConns: 3, want: 3},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := resolveReadPoolShards(tt.requested, tt.maxConns)
			assert.Equal(t, tt.want, got)
			if tt.requested <= 0 && got > 1 {
				assert.GreaterOrEqual(t, int(tt.maxConns)/got, readPoolShardMinConns)
			}
		})
	}
}

func TestSplitConns(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		total int32
		n     int
		want  []int32
	}{
		{name: "one shard", total: 150, n: 1, want: []int32{150}},
		{name: "even", total: 150, n: 5, want: []int32{30, 30, 30, 30, 30}},
		{name: "remainder to first shards", total: 149, n: 5, want: []int32{30, 30, 30, 30, 29}},
		{name: "remainder of three", total: 23, n: 4, want: []int32{6, 6, 6, 5}},
		{name: "fewer than shards", total: 3, n: 5, want: []int32{1, 1, 1, 0, 0}},
		{name: "zero", total: 0, n: 3, want: []int32{0, 0, 0}},
		{name: "non-positive shards is one", total: 7, n: 0, want: []int32{7}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := splitConns(tt.total, tt.n)
			assert.Equal(t, tt.want, got)
			var sum int32
			for _, v := range got {
				sum += v
			}
			assert.Equal(t, max(tt.total, 0), sum)
		})
	}
}

// TestSplitConnsMinNeverExceedsMax checks every shard's MinConns <= MaxConns
// when the pool's MinConns <= MaxConns, so no shard config is invalid.
func TestSplitConnsMinNeverExceedsMax(t *testing.T) {
	t.Parallel()
	for maxConns := int32(1); maxConns <= 80; maxConns++ {
		for minConns := int32(0); minConns <= maxConns; minConns++ {
			for _, requested := range []int{0, 1, 2, 3, 7, 16} {
				n := resolveReadPoolShards(requested, maxConns)
				maxes, mins := splitConns(maxConns, n), splitConns(minConns, n)
				for i := range maxes {
					require.GreaterOrEqual(t, maxes[i], int32(1), "max=%d n=%d shard %d", maxConns, n, i)
					require.LessOrEqual(t, mins[i], maxes[i], "max=%d min=%d n=%d shard %d", maxConns, minConns, n, i)
				}
			}
		}
	}
}

func TestReadShardRoundRobin(t *testing.T) {
	t.Parallel()
	shards := []*pgxpool.Pool{{}, {}, {}}
	b := &Backend{readPool: shards[0], readShards: shards}
	counts := make(map[*pgxpool.Pool]int)
	for range 3 * 100 {
		counts[b.readShard()]++
	}
	require.Len(t, counts, 3)
	for i, shard := range shards {
		assert.Equal(t, 100, counts[shard], "shard %d", i)
	}
	assert.Equal(t, shards, b.readPools())
}

func TestReadShardSinglePool(t *testing.T) {
	t.Parallel()
	pool := &pgxpool.Pool{}
	for _, b := range []*Backend{
		{readPool: pool},
		{readPool: pool, readShards: []*pgxpool.Pool{pool}},
	} {
		assert.Same(t, pool, b.readShard())
		assert.Equal(t, []*pgxpool.Pool{pool}, b.readPools())
		assert.Zero(t, b.readShardNext.Load(), "one shard must not touch the cursor")
	}
	assert.Nil(t, (&Backend{}).readPools())
}

func TestReadPoolStatsSumShards(t *testing.T) {
	t.Parallel()
	// Pools with MinConns 0 do not connect until acquired.
	newPool := func(maxConns, minConns int32) *pgxpool.Pool {
		config, err := pgxpool.ParseConfig("postgres://unused@127.0.0.1:1/unused?connect_timeout=1")
		require.NoError(t, err)
		config.MaxConns, config.MinConns = maxConns, minConns
		pool, err := pgxpool.NewWithConfig(context.Background(), config)
		require.NoError(t, err)
		t.Cleanup(pool.Close)
		return pool
	}
	write := newPool(10, 0)
	shards := []*pgxpool.Pool{newPool(30, 0), newPool(30, 0), newPool(29, 0)}
	b := &Backend{pool: write, readPool: shards[0], readShards: shards}

	writeStats, readStats := b.PoolStats()
	assert.EqualValues(t, 10, writeStats.MaxConns())
	assert.EqualValues(t, 89, readStats.MaxConns())
	assert.Equal(t, 3, readStats.Shards())
	assert.Zero(t, readStats.TotalConns())
	assert.Zero(t, readStats.AcquiredConns())
	assert.Zero(t, readStats.AcquireCount())

	single := &Backend{pool: write, readPool: shards[2]}
	_, readStats = single.PoolStats()
	assert.EqualValues(t, 29, readStats.MaxConns())
	assert.Equal(t, 1, readStats.Shards())
}

// TestNewBackendShardsReadPool checks the constructor splits the read pool's
// connections across shards and that stats, MinConns and the fencing refresh
// cover every shard.
func TestNewBackendShardsReadPool(t *testing.T) {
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
	name := "read_shards_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	_, err = admin.Exec(ctx, "CREATE DATABASE "+pgx.Identifier{name}.Sanitize())
	require.NoError(t, err)
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := admin.Exec(cleanup, "DROP DATABASE "+pgx.Identifier{name}.Sanitize()+" WITH (FORCE)")
		require.NoError(t, err)
	}()
	u, err := url.Parse(dsn)
	require.NoError(t, err)
	u.Path = "/" + name

	b, err := NewBackend(u.String(), PoolConfig{WriteMaxConns: 2, ReadMaxConns: 10, ReadMinConns: 5, ReadPoolShards: 3})
	require.NoError(t, err)
	defer b.Close()

	require.Len(t, b.readShards, 3)
	assert.Same(t, b.readShards[0], b.readPool)
	assert.Same(t, b.readPool, b.GetReadPool())
	wantMax, wantMin := []int32{4, 3, 3}, []int32{2, 2, 1}
	for i, shard := range b.readShards {
		config := shard.Config()
		assert.Equal(t, wantMax[i], config.MaxConns, "shard %d", i)
		assert.Equal(t, wantMin[i], config.MinConns, "shard %d", i)
		assert.Equal(t, "dovetail-read", config.ConnConfig.RuntimeParams["application_name"], "shard %d", i)
		assert.GreaterOrEqual(t, shard.Stat().TotalConns(), wantMin[i], "shard %d is prewarmed", i)
	}
	_, readMin, _, _ := b.PoolMinConns()
	assert.EqualValues(t, 5, readMin)
	_, readStats := b.PoolStats()
	assert.EqualValues(t, 10, readStats.MaxConns())
	assert.GreaterOrEqual(t, readStats.TotalConns(), int32(5))
	assert.Equal(t, 3, readStats.Shards())

	// A connection held on the last shard is visible to the aggregate and
	// blocks the fencing refresh.
	conn, err := b.readShards[2].Acquire(ctx)
	require.NoError(t, err)
	_, readStats = b.PoolStats()
	assert.EqualValues(t, 1, readStats.AcquiredConns())
	require.ErrorIs(t, b.RefreshRevisionFencingConnections(true), backend.ErrRevisionConnectionsBusy)
	conn.Release()
	require.NoError(t, b.RefreshRevisionFencingConnections(true))

	// The default single shard is the read pool itself.
	single, err := NewBackend(u.String(), PoolConfig{WriteMaxConns: 2, ReadMaxConns: 10, ReadMinConns: 5})
	require.NoError(t, err)
	defer single.Close()
	require.Len(t, single.readShards, 1)
	assert.Same(t, single.readPool, single.readShard())
	assert.EqualValues(t, 10, single.readPool.Config().MaxConns)
	assert.EqualValues(t, 5, single.readPool.Config().MinConns)
}
