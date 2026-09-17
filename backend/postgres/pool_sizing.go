// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import "fmt"

const (
	defaultPoolWeightTotal = int64(DefaultWriteMaxConns + DefaultReadMaxConns + DefaultLeasePoolMaxConns)
)

// PoolSizeOverride represents an optional int32 pool-size override.
type PoolSizeOverride struct {
	Value int32
	Set   bool
}

// PoolIntOverride represents an optional int pool-size or concurrency override.
type PoolIntOverride struct {
	Value int
	Set   bool
}

// PoolSizingOverrides contains operator-provided values applied after automatic sizing.
type PoolSizingOverrides struct {
	WriteMax PoolSizeOverride
	WriteMin PoolSizeOverride
	ReadMax  PoolSizeOverride
	ReadMin  PoolSizeOverride
	LeaseMax PoolSizeOverride
	LeaseMin PoolSizeOverride
	WatchMax PoolIntOverride
	WatchMin PoolIntOverride
	Replay   PoolIntOverride
}

// ResolvedPoolSizing is the validated pool configuration derived from one total budget.
// ReadEnvelopeMax includes ReadMax and WatchMax; it is counted once in Allocated.
type ResolvedPoolSizing struct {
	ControlMax        int32
	Total             int32
	WriteMax          int32
	WriteMin          int32
	ReadEnvelopeMax   int32
	ReadMax           int32
	ReadMin           int32
	WatchMax          int
	WatchMin          int
	LeaseMax          int32
	LeaseMin          int32
	ReplayConcurrency int
	Allocated         int32
	Unused            int32
}

// ResolvePoolSizing derives pool defaults from total, overlays explicit settings,
// and validates that the final pool footprint fits within total.
func ResolvePoolSizing(total int32, overrides PoolSizingOverrides) (ResolvedPoolSizing, error) {
	if total <= DefaultControlMaxConns {
		return ResolvedPoolSizing{}, fmt.Errorf("postgres max connections must be positive: %d", total)
	}

	maxima := apportionPoolMaxima(total - DefaultControlMaxConns)
	writeMax, readEnvelopeMax, leaseMax := maxima[0], maxima[1], maxima[2]
	if overrides.WriteMax.Set {
		writeMax = overrides.WriteMax.Value
	}
	if overrides.ReadMax.Set {
		readEnvelopeMax = overrides.ReadMax.Value
	}
	if overrides.LeaseMax.Set {
		leaseMax = overrides.LeaseMax.Value
	}
	if writeMax <= 0 {
		return ResolvedPoolSizing{}, fmt.Errorf("write pool maximum must be positive: %d", writeMax)
	}
	if readEnvelopeMax <= 0 {
		return ResolvedPoolSizing{}, fmt.Errorf("read pool maximum must be positive: %d", readEnvelopeMax)
	}
	if leaseMax < 0 {
		return ResolvedPoolSizing{}, fmt.Errorf("lease pool maximum must not be negative: %d", leaseMax)
	}

	allocated64 := int64(writeMax) + int64(readEnvelopeMax) + int64(leaseMax) + int64(DefaultControlMaxConns)
	if allocated64 > int64(total) {
		return ResolvedPoolSizing{}, fmt.Errorf(
			"connection pool budget exceeds --postgres-max-connections: total=%d allocated=%d (write=%d read_envelope=%d lease=%d control=%d)",
			total, allocated64, writeMax, readEnvelopeMax, leaseMax, DefaultControlMaxConns,
		)
	}

	budgetOverrides := PoolBudgetOverrides{}
	if overrides.WatchMax.Set {
		if overrides.WatchMax.Value < 0 {
			return ResolvedPoolSizing{}, fmt.Errorf("watch pool maximum must not be negative: %d", overrides.WatchMax.Value)
		}
		budgetOverrides.WatchConcurrency = overrides.WatchMax.Value
	}
	if overrides.Replay.Set {
		if overrides.Replay.Value < 0 {
			return ResolvedPoolSizing{}, fmt.Errorf("replay concurrency must not be negative: %d", overrides.Replay.Value)
		}
		budgetOverrides.ReplayConcurrency = overrides.Replay.Value
	}
	budget, err := ComputePoolBudget(int(readEnvelopeMax), budgetOverrides)
	if err != nil {
		return ResolvedPoolSizing{}, err
	}

	writeMin := minInt32(DefaultWriteMinConns, writeMax)
	readMin := minInt32(DefaultReadMinConns, int32(budget.ReadPoolEffectiveSize()))
	leaseMin := minInt32(DefaultLeasePoolMinConns, leaseMax)
	watchMin := budget.WatchPoolSize / 2
	if overrides.WriteMin.Set {
		writeMin = overrides.WriteMin.Value
	}
	if overrides.ReadMin.Set {
		readMin = overrides.ReadMin.Value
	}
	if overrides.LeaseMin.Set {
		leaseMin = overrides.LeaseMin.Value
	}
	if overrides.WatchMin.Set {
		watchMin = overrides.WatchMin.Value
	}

	if err := validatePoolMinimum("write", writeMin, writeMax); err != nil {
		return ResolvedPoolSizing{}, err
	}
	if err := validatePoolMinimum("read", readMin, int32(budget.ReadPoolEffectiveSize())); err != nil {
		return ResolvedPoolSizing{}, err
	}
	if err := validatePoolMinimum("watch", int32(watchMin), int32(budget.WatchPoolSize)); err != nil {
		return ResolvedPoolSizing{}, err
	}
	if err := validatePoolMinimum("lease", leaseMin, leaseMax); err != nil {
		return ResolvedPoolSizing{}, err
	}

	allocated := int32(allocated64)
	return ResolvedPoolSizing{
		ControlMax:        DefaultControlMaxConns,
		Total:             total,
		WriteMax:          writeMax,
		WriteMin:          writeMin,
		ReadEnvelopeMax:   readEnvelopeMax,
		ReadMax:           int32(budget.ReadPoolEffectiveSize()),
		ReadMin:           readMin,
		WatchMax:          budget.WatchPoolSize,
		WatchMin:          watchMin,
		LeaseMax:          leaseMax,
		LeaseMin:          leaseMin,
		ReplayConcurrency: budget.ReplayConcurrency,
		Allocated:         allocated,
		Unused:            total - allocated,
	}, nil
}

func apportionPoolMaxima(total int32) [3]int32 {
	weights := [3]int64{int64(DefaultWriteMaxConns), int64(DefaultReadMaxConns), int64(DefaultLeasePoolMaxConns)}
	var result [3]int32
	var remainders [3]int64
	var allocated int32
	for i, weight := range weights {
		scaled := int64(total) * weight
		result[i] = int32(scaled / defaultPoolWeightTotal)
		remainders[i] = scaled % defaultPoolWeightTotal
		allocated += result[i]
	}
	for remaining := total - allocated; remaining > 0; remaining-- {
		best := 0
		for i := 1; i < len(remainders); i++ {
			if remainders[i] > remainders[best] {
				best = i
			}
		}
		result[best]++
		remainders[best] = -1
	}
	return result
}

func minInt32(a, b int32) int32 {
	if a < b {
		return a
	}
	return b
}

func validatePoolMinimum(name string, minimum, maximum int32) error {
	if minimum < 0 {
		return fmt.Errorf("%s pool minimum must not be negative: %d", name, minimum)
	}
	if minimum > maximum {
		return fmt.Errorf("%s pool minimum (%d) exceeds maximum (%d)", name, minimum, maximum)
	}
	return nil
}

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
		lp := max(int(float64(readMaxConns)*watchPoolRatio), minWatchConcurrency)
		budget.WatchConcurrency = lp
	}
	budget.WatchPoolSize = budget.WatchConcurrency

	// Effective read pool: what remains after carving out the watch pool.
	effectivePool := readMaxConns - budget.WatchPoolSize

	// --- Replay concurrency (sized against effective pool) ---
	if overrides.ReplayConcurrency > 0 {
		budget.ReplayConcurrency = overrides.ReplayConcurrency
	} else {
		rc := max(int(float64(effectivePool)*replayPoolRatio), minReplayConcurrency)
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
