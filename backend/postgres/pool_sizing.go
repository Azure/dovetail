// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import "fmt"

// Read pool connection budget sizing.
//
// The read pool must accommodate three categories of consumers:
//
// 1. Permanent workers — goroutines that acquire a connection at startup and
//    hold it for the lifetime of the process:
//      - RangeQueryMultiplexer workers (default: 4)
//      - EventFetchBatcher workers    (default: 8 at pool=100)
//      - KeyLookupBatcher workers     (default: 40 at pool=100)
//
// 2. Transient semaphore-gated consumers — goroutines that acquire a
//    connection for the duration of a single operation, gated by a semaphore:
//      - Live-poll snapshot readers (dedicated livePollPool)
//      - Historical replay snapshot readers (replaySem)
//
// 3. Dynamic / ungated consumers — cleanup workers, compaction, ad-hoc Range
//    RPCs, etc. These share the remaining headroom.
//
// When the user does not explicitly override a parameter (CLI value = 0),
// ComputePoolBudget derives it from ReadMaxConns using the ratios below.
// If an explicit override is provided (non-zero), that value is used as-is
// and the budget is revalidated to ensure sufficient headroom remains.
//
// NOTE: The default ReadMaxConns of 100 plus DefaultWriteMaxConns of 30
// yields a total of 130 connections, which exceeds PostgreSQL's default
// max_connections=100. Production deployments must increase PostgreSQL's
// max_connections to at least ReadMaxConns + WriteMaxConns.

const (
	// MinReadPoolHeadroom is the minimum number of connections that must
	// remain available for dynamic/ungated consumers (cleanup, compaction,
	// ad-hoc reads). If the budget cannot satisfy this, startup fails.
	MinReadPoolHeadroom = 8

	// defaultRangeMuxBudget is the fixed number of connections reserved for
	// RangeQueryMultiplexer workers regardless of pool size.
	defaultRangeMuxBudget = 4

	// defaultEFBBudget is the fixed number of connections reserved for
	// EventFetchBatcher workers regardless of pool size.
	defaultEFBBudget = 8

	// klbPoolRatio is the fraction of the total pool allocated to
	// KeyLookupBatcher workers when auto-sizing. Produces 40 at pool=100.
	klbPoolRatio = 0.40

	// minKLBWorkers is the minimum KeyLookupBatcher workers when auto-sizing.
	minKLBWorkers = 8

	// livePollPoolRatio is the fraction of the total pool allocated to the
	// live-poll semaphore when auto-sizing. Produces 37 at pool=150.
	livePollPoolRatio = 0.25

	// minLivePollConcurrency is the minimum live-poll semaphore capacity.
	minLivePollConcurrency = 4

	// replayPoolRatio is the fraction of the total pool allocated to the
	// replay semaphore when auto-sizing. Produces 10 at pool=100.
	replayPoolRatio = 0.10

	// minReplayConcurrency is the minimum replay semaphore capacity.
	minReplayConcurrency = 4
)

// PoolBudgetOverrides holds user-provided overrides for each budget component.
// A zero value means "auto-size from the pool". Non-zero means "use this exact
// value" (the budget will be validated to ensure it fits).
type PoolBudgetOverrides struct {
	RangeMuxWorkers     int
	KeyLookupWorkers    int
	EventFetchWorkers   int
	LivePollConcurrency int
	ReplayConcurrency   int
}

// PoolBudget holds the computed connection budget for the read pool.
// All fields are guaranteed to be positive integers after a successful call
// to ComputePoolBudget.
type PoolBudget struct {
	// Permanent workers (hold connections for process lifetime)
	RangeMuxWorkers   int
	KeyLookupWorkers  int
	EventFetchWorkers int

	// Transient semaphore-gated consumers
	LivePollConcurrency int
	ReplayConcurrency   int

	// LivePollPoolSize is the number of connections carved into a dedicated
	// pgx pool for live-poll snapshot reads. Equal to LivePollConcurrency.
	LivePollPoolSize int

	// Remaining connections for dynamic/ungated consumers
	Headroom int

	// Total pool size this budget was computed for
	PoolSize int
}

// ReadPoolEffectiveSize returns the number of connections that remain in the
// shared read pool after carving out the dedicated live-poll pool.
func (b PoolBudget) ReadPoolEffectiveSize() int {
	return b.PoolSize - b.LivePollPoolSize
}

// allocated returns the total number of connections allocated to permanent
// workers, semaphore-gated consumers, and the live-poll pool (i.e. everything except headroom).
func (b PoolBudget) allocated() int {
	return b.RangeMuxWorkers + b.KeyLookupWorkers + b.EventFetchWorkers +
		b.LivePollPoolSize + b.ReplayConcurrency
}

// ComputePoolBudget derives read pool connection allocations from the total
// pool size. User-provided overrides (non-zero fields in overrides) replace
// the auto-computed values. Returns an error if the budget exceeds the pool
// or headroom falls below MinReadPoolHeadroom.
//
// The live-poll budget is carved into a dedicated pgx pool so its connections
// cannot starve permanent workers or replay queries. KLB and Replay are
// sized against the effective read pool (PoolSize − LivePollPoolSize).
func ComputePoolBudget(readMaxConns int, overrides PoolBudgetOverrides) (PoolBudget, error) {
	budget := PoolBudget{PoolSize: readMaxConns}

	// --- Permanent workers ---

	// RangeQueryMultiplexer: fixed allocation
	if overrides.RangeMuxWorkers > 0 {
		budget.RangeMuxWorkers = overrides.RangeMuxWorkers
	} else {
		budget.RangeMuxWorkers = defaultRangeMuxBudget
	}

	// EventFetchBatcher: fixed allocation
	if overrides.EventFetchWorkers > 0 {
		budget.EventFetchWorkers = overrides.EventFetchWorkers
	} else {
		budget.EventFetchWorkers = defaultEFBBudget
	}

	// --- Live-poll pool (carved out first, before KLB/Replay sizing) ---

	// Live-poll concurrency: proportional to total pool
	if overrides.LivePollConcurrency > 0 {
		budget.LivePollConcurrency = overrides.LivePollConcurrency
	} else {
		lp := int(float64(readMaxConns) * livePollPoolRatio)
		if lp < minLivePollConcurrency {
			lp = minLivePollConcurrency
		}
		budget.LivePollConcurrency = lp
	}
	budget.LivePollPoolSize = budget.LivePollConcurrency

	// Effective read pool: what remains after carving out the live-poll pool.
	// KLB and Replay are sized against this to avoid over-subscribing.
	effectivePool := readMaxConns - budget.LivePollPoolSize

	// --- Proportional workers (sized against effective pool) ---

	// KeyLookupBatcher: proportional allocation against effective pool
	if overrides.KeyLookupWorkers > 0 {
		budget.KeyLookupWorkers = overrides.KeyLookupWorkers
	} else {
		klb := int(float64(effectivePool) * klbPoolRatio)
		if klb < minKLBWorkers {
			klb = minKLBWorkers
		}
		budget.KeyLookupWorkers = klb
	}

	// Replay concurrency: proportional allocation against effective pool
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
				"  breakdown: range_mux=%d, klb=%d, efb=%d, live_poll_pool=%d, replay=%d\n"+
				"  Increase --read-pool-max-conns or reduce worker/concurrency settings",
			readMaxConns, budget.allocated(), budget.Headroom, MinReadPoolHeadroom,
			budget.RangeMuxWorkers, budget.KeyLookupWorkers, budget.EventFetchWorkers,
			budget.LivePollPoolSize, budget.ReplayConcurrency,
		)
	}

	return budget, nil
}
