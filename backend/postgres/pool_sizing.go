// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import "fmt"

// Read pool connection budget sizing.
//
// Latest reads (both single-key GETs and prefix-range LISTs) are served by
// acquiring a connection directly from the shared read pool for the duration of
// the query — there are no dedicated per-worker connections and no read batcher.
// The budget therefore only needs to carve out the semaphore-gated / dedicated
// consumers and leave everything else as headroom for those direct reads:
//
//  1. Watch snapshot readers — a dedicated pgxpool (WatchPoolSize) so watch reads
//     cannot starve KV reads.
//  2. Historical replay snapshot readers — semaphore-gated (ReplayConcurrency).
//  3. Everything else (direct range + point-get queries, cleanup, compaction,
//     ad-hoc reads) shares the remaining Headroom, bounded only by the pool size.

const (
	// MinReadPoolHeadroom is the minimum number of connections that must remain
	// available for direct reads and dynamic/ungated consumers. If the budget
	// cannot satisfy this, startup fails.
	MinReadPoolHeadroom = 8

	// watchPoolRatio is the fraction of the total pool allocated to the watch
	// semaphore when auto-sizing. Produces 37 at pool=150.
	watchPoolRatio = 0.25

	// minWatchConcurrency is the minimum watch semaphore capacity.
	minWatchConcurrency = 4

	// replayPoolRatio is the fraction of the total pool allocated to the replay
	// semaphore when auto-sizing. Produces 10 at pool=100.
	replayPoolRatio = 0.10

	// minReplayConcurrency is the minimum replay semaphore capacity.
	minReplayConcurrency = 4
)

// PoolBudgetOverrides holds user-provided overrides for each budget component.
// A zero value means "auto-size from the pool". Non-zero means "use this exact
// value" (the budget will be validated to ensure it fits).
type PoolBudgetOverrides struct {
	WatchConcurrency  int
	ReplayConcurrency int
}

// PoolBudget holds the computed connection budget for the read pool.
type PoolBudget struct {
	// Transient semaphore-gated consumers
	WatchConcurrency  int
	ReplayConcurrency int

	// WatchPoolSize is the number of connections carved into a dedicated pgx pool
	// for watch snapshot reads. Equal to WatchConcurrency.
	WatchPoolSize int

	// Remaining connections shared by direct reads and dynamic consumers.
	Headroom int

	// Total pool size this budget was computed for.
	PoolSize int
}

// ReadPoolEffectiveSize returns the number of connections that remain in the
// shared read pool after carving out the dedicated watch pool.
func (b PoolBudget) ReadPoolEffectiveSize() int {
	return b.PoolSize - b.WatchPoolSize
}

// allocated returns the total number of connections reserved by the dedicated
// watch pool and the semaphore-gated replay consumers (everything except headroom).
func (b PoolBudget) allocated() int {
	return b.WatchPoolSize + b.ReplayConcurrency
}

// ComputePoolBudget derives read pool connection allocations from the total pool
// size. User-provided overrides (non-zero fields in overrides) replace the
// auto-computed values. Returns an error if the budget exceeds the pool or headroom
// falls below MinReadPoolHeadroom.
//
// The watch budget is carved into a dedicated pgx pool so its connections cannot
// starve direct reads or replay queries. Replay is sized against the effective read
// pool (PoolSize − WatchPoolSize).
func ComputePoolBudget(readMaxConns int, overrides PoolBudgetOverrides) (PoolBudget, error) {
	budget := PoolBudget{PoolSize: readMaxConns}

	// --- Watch pool (carved out first) ---
	if overrides.WatchConcurrency > 0 {
		budget.WatchConcurrency = overrides.WatchConcurrency
	} else {
		lp := int(float64(readMaxConns) * watchPoolRatio)
		if lp < minWatchConcurrency {
			lp = minWatchConcurrency
		}
		budget.WatchConcurrency = lp
	}
	budget.WatchPoolSize = budget.WatchConcurrency

	// Effective read pool: what remains after carving out the watch pool.
	effectivePool := readMaxConns - budget.WatchPoolSize

	// --- Replay concurrency (sized against effective pool) ---
	if overrides.ReplayConcurrency > 0 {
		budget.ReplayConcurrency = overrides.ReplayConcurrency
	} else {
		rc := int(float64(effectivePool) * replayPoolRatio)
		if rc < minReplayConcurrency {
			rc = minReplayConcurrency
		}
		budget.ReplayConcurrency = rc
	}

	// --- Headroom validation ---
	budget.Headroom = readMaxConns - budget.allocated()

	if budget.Headroom < MinReadPoolHeadroom {
		return PoolBudget{}, fmt.Errorf(
			"read pool budget exceeds capacity: pool=%d, allocated=%d, headroom=%d (min %d)\n"+
				"  breakdown: watch_pool=%d, replay=%d\n"+
				"  Increase --read-pool-max-conns or reduce watch/replay settings",
			readMaxConns, budget.allocated(), budget.Headroom, MinReadPoolHeadroom,
			budget.WatchPoolSize, budget.ReplayConcurrency,
		)
	}

	return budget, nil
}
