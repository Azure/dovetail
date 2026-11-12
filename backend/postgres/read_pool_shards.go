// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	// readPoolShardTargetConns is the connection count per shard that automatic
	// sharding aims for. Every Acquire and Release takes its pool's mutex, so
	// a single pool of a few hundred connections serializes request goroutines
	// on that mutex long before PostgreSQL is busy.
	readPoolShardTargetConns = 32
	// readPoolShardMinConns is the smallest shard automatic sharding creates:
	// smaller shards would strand requests behind a busy shard while another
	// has idle connections.
	readPoolShardMinConns = 8
)

// resolveReadPoolShards returns the number of read pool shards for a read pool
// of maxConns connections. requested > 0 is an explicit count, capped so every
// shard has at least one connection; requested <= 0 picks maxConns/32 rounded
// to the nearest integer, capped so every shard has at least 8 connections.
// The result is always at least 1.
func resolveReadPoolShards(requested int, maxConns int32) int {
	if maxConns <= 0 {
		return 1
	}
	if requested > 0 {
		return max(1, min(requested, int(maxConns)))
	}
	n := int((maxConns + readPoolShardTargetConns/2) / readPoolShardTargetConns)
	n = min(n, int(maxConns/readPoolShardMinConns))
	return max(1, n)
}

// splitConns divides total connections across n shards as evenly as possible,
// giving the remainder to the first shards. Splitting MinConns and MaxConns of
// one pool this way keeps every shard's MinConns <= MaxConns.
func splitConns(total int32, n int) []int32 {
	if n < 1 {
		n = 1
	}
	shares := make([]int32, n)
	if total <= 0 {
		return shares
	}
	base, rem := total/int32(n), total%int32(n)
	for i := range shares {
		shares[i] = base
		if int32(i) < rem {
			shares[i]++
		}
	}
	return shares
}

// readPools returns every read pool shard; shard 0 is b.readPool. Backends
// built directly by tests set only readPool.
func (b *Backend) readPools() []*pgxpool.Pool {
	if len(b.readShards) > 0 {
		return b.readShards
	}
	if b.readPool == nil {
		return nil
	}
	return []*pgxpool.Pool{b.readPool}
}

// readShard picks the read pool shard for one request-path read, round-robin.
// It does not look for a shard with idle connections: pgxpool.Stat takes the
// pool mutex that sharding exists to spread out, and the counter is a single
// atomic add. With one shard it is b.readPool, as before sharding.
func (b *Backend) readShard() *pgxpool.Pool {
	n := uint64(len(b.readShards))
	if n <= 1 {
		return b.readPool
	}
	return b.readShards[b.readShardNext.Add(1)%n]
}

// PoolStat is a snapshot of connection pool statistics summed over one or
// more pgxpool pools. Its methods mirror pgxpool.Stat.
type PoolStat struct {
	acquireCount            int64
	acquireDuration         time.Duration
	acquiredConns           int32
	canceledAcquireCount    int64
	constructingConns       int32
	emptyAcquireCount       int64
	emptyAcquireWaitTime    time.Duration
	idleConns               int32
	maxConns                int32
	totalConns              int32
	newConnsCount           int64
	maxLifetimeDestroyCount int64
	maxIdleDestroyCount     int64
	shards                  int
}

// sumPoolStats adds the statistics of every pool.
func sumPoolStats(pools []*pgxpool.Pool) PoolStat {
	var sum PoolStat
	for _, pool := range pools {
		sum.add(pool.Stat())
	}
	return sum
}

func (s *PoolStat) add(st *pgxpool.Stat) {
	s.acquireCount += st.AcquireCount()
	s.acquireDuration += st.AcquireDuration()
	s.acquiredConns += st.AcquiredConns()
	s.canceledAcquireCount += st.CanceledAcquireCount()
	s.constructingConns += st.ConstructingConns()
	s.emptyAcquireCount += st.EmptyAcquireCount()
	s.emptyAcquireWaitTime += st.EmptyAcquireWaitTime()
	s.idleConns += st.IdleConns()
	s.maxConns += st.MaxConns()
	s.totalConns += st.TotalConns()
	s.newConnsCount += st.NewConnsCount()
	s.maxLifetimeDestroyCount += st.MaxLifetimeDestroyCount()
	s.maxIdleDestroyCount += st.MaxIdleDestroyCount()
	s.shards++
}

// AcquireCount returns the cumulative count of successful acquires.
func (s PoolStat) AcquireCount() int64 { return s.acquireCount }

// AcquireDuration returns the total duration of all successful acquires.
func (s PoolStat) AcquireDuration() time.Duration { return s.acquireDuration }

// AcquiredConns returns the number of currently acquired connections.
func (s PoolStat) AcquiredConns() int32 { return s.acquiredConns }

// CanceledAcquireCount returns the cumulative count of acquires canceled by a context.
func (s PoolStat) CanceledAcquireCount() int64 { return s.canceledAcquireCount }

// ConstructingConns returns the number of connections being constructed.
func (s PoolStat) ConstructingConns() int32 { return s.constructingConns }

// EmptyAcquireCount returns the cumulative count of acquires that waited for a
// connection because the pool was empty.
func (s PoolStat) EmptyAcquireCount() int64 { return s.emptyAcquireCount }

// EmptyAcquireWaitTime returns the total time acquires waited on an empty pool.
func (s PoolStat) EmptyAcquireWaitTime() time.Duration { return s.emptyAcquireWaitTime }

// IdleConns returns the number of idle connections.
func (s PoolStat) IdleConns() int32 { return s.idleConns }

// MaxConns returns the maximum size of the pools.
func (s PoolStat) MaxConns() int32 { return s.maxConns }

// TotalConns returns the number of idle, acquired and constructing connections.
func (s PoolStat) TotalConns() int32 { return s.totalConns }

// NewConnsCount returns the cumulative count of new connections opened.
func (s PoolStat) NewConnsCount() int64 { return s.newConnsCount }

// MaxLifetimeDestroyCount returns the cumulative count of connections destroyed
// for exceeding MaxConnLifetime.
func (s PoolStat) MaxLifetimeDestroyCount() int64 { return s.maxLifetimeDestroyCount }

// MaxIdleDestroyCount returns the cumulative count of connections destroyed
// for exceeding MaxConnIdleTime.
func (s PoolStat) MaxIdleDestroyCount() int64 { return s.maxIdleDestroyCount }

// Shards returns the number of pools summed.
func (s PoolStat) Shards() int { return s.shards }
