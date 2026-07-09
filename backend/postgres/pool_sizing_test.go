// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestComputePoolBudget_AutoSizing(t *testing.T) {
	tests := []struct {
		name          string
		pool          int
		wantWatchPool int
		wantReplay    int
	}{
		{name: "pool=100", pool: 100, wantWatchPool: 25, wantReplay: 7},  // watch=25, replay=10% of 75
		{name: "pool=150", pool: 150, wantWatchPool: 37, wantReplay: 11}, // watch=37, replay=10% of 113
		{name: "pool=350", pool: 350, wantWatchPool: 87, wantReplay: 26}, // watch=87, replay=10% of 263
		{name: "small pool floors", pool: 20, wantWatchPool: 5, wantReplay: 4},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			budget, err := ComputePoolBudget(tt.pool, PoolBudgetOverrides{})
			require.NoError(t, err)
			assert.Equal(t, tt.pool, budget.PoolSize)
			assert.Equal(t, tt.wantWatchPool, budget.WatchPoolSize, "WatchPoolSize")
			assert.Equal(t, tt.wantReplay, budget.ReplayConcurrency, "ReplayConcurrency")
			// Headroom = pool - watch - replay, and must be positive.
			assert.Equal(t, tt.pool-budget.WatchPoolSize-budget.ReplayConcurrency, budget.Headroom, "Headroom")
			assert.GreaterOrEqual(t, budget.Headroom, MinReadPoolHeadroom, "headroom >= min")
			// Effective read pool excludes the carved-out watch pool.
			assert.Equal(t, tt.pool-budget.WatchPoolSize, budget.ReadPoolEffectiveSize())
		})
	}
}

func TestComputePoolBudget_Overrides(t *testing.T) {
	budget, err := ComputePoolBudget(200, PoolBudgetOverrides{
		WatchConcurrency:  30,
		ReplayConcurrency: 12,
	})
	require.NoError(t, err)
	assert.Equal(t, 30, budget.WatchConcurrency)
	assert.Equal(t, 30, budget.WatchPoolSize)
	assert.Equal(t, 12, budget.ReplayConcurrency)
	assert.Equal(t, 200-30-12, budget.Headroom)
}

func TestComputePoolBudget_HeadroomExhausted(t *testing.T) {
	// A watch override consuming almost the whole pool must leave < MinReadPoolHeadroom.
	_, err := ComputePoolBudget(20, PoolBudgetOverrides{WatchConcurrency: 15, ReplayConcurrency: 4})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "read pool budget exceeds capacity")
}

func TestComputePoolBudget_LeavesLargeHeadroomForDirectReads(t *testing.T) {
	// The whole point of the refactor: most of the pool is headroom for direct
	// range + point-get queries (no dedicated range-mux / key-lookup reservations).
	budget, err := ComputePoolBudget(350, PoolBudgetOverrides{})
	require.NoError(t, err)
	// Headroom should be well over half the pool.
	assert.Greater(t, budget.Headroom, budget.PoolSize/2, "headroom should dominate the pool")
}
