// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestComputePoolBudget_DefaultSizing(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		poolSize int
		wantRMux int
		wantKLB  int
		wantEFB  int
		wantLP   int
		wantRC   int
		wantMin  int // minimum expected headroom
	}{
		{
			name:     "pool=32 (small)",
			poolSize: 32,
			wantRMux: 4,
			wantKLB:  9, // effective=24, 24*0.40=9
			wantEFB:  8,
			wantLP:   8, // 32*0.25=8
			wantRC:   4, // effective=24, 24*0.10=2 → clamped to min 4
			wantMin:  0, // 32-4-9-8-8-4=-1 < 8, expect error
		},
		{
			name:     "pool=64 (old default)",
			poolSize: 64,
			wantRMux: 4,
			wantKLB:  19, // effective=48, 48*0.40=19
			wantEFB:  8,
			wantLP:   16, // 64*0.25=16
			wantRC:   4,  // effective=48, 48*0.10=4
			wantMin:  8,  // 64-4-19-8-16-4=13
		},
		{
			name:     "pool=100 (previous default)",
			poolSize: 100,
			wantRMux: 4,
			wantKLB:  30, // effective=75, 75*0.40=30
			wantEFB:  8,
			wantLP:   25, // 100*0.25=25
			wantRC:   7,  // effective=75, 75*0.10=7
			wantMin:  8,  // 100-4-30-8-25-7=26
		},
		{
			name:     "pool=128",
			poolSize: 128,
			wantRMux: 4,
			wantKLB:  38, // effective=96, 96*0.40=38
			wantEFB:  8,
			wantLP:   32, // 128*0.25=32
			wantRC:   9,  // effective=96, 96*0.10=9
			wantMin:  8,  // 128-4-38-8-32-9=37
		},
		{
			name:     "pool=256 (large)",
			poolSize: 256,
			wantRMux: 4,
			wantKLB:  76, // effective=192, 192*0.40=76
			wantEFB:  8,
			wantLP:   64, // 256*0.25=64
			wantRC:   19, // effective=192, 192*0.10=19
			wantMin:  8,  // 256-4-76-8-64-19=85
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			budget, err := ComputePoolBudget(tt.poolSize, PoolBudgetOverrides{})

			if tt.poolSize < 52 {
				// Small pools may not have enough headroom
				require.Error(t, err, "expected error for small pool=%d", tt.poolSize)
				assert.Contains(t, err.Error(), "read pool budget exceeds capacity")
				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.wantRMux, budget.RangeMuxWorkers, "RangeMuxWorkers")
			assert.Equal(t, tt.wantKLB, budget.KeyLookupWorkers, "KeyLookupWorkers")
			assert.Equal(t, tt.wantEFB, budget.EventFetchWorkers, "EventFetchWorkers")
			assert.Equal(t, tt.wantLP, budget.LivePollConcurrency, "LivePollConcurrency")
			assert.Equal(t, tt.wantRC, budget.ReplayConcurrency, "ReplayConcurrency")
			assert.GreaterOrEqual(t, budget.Headroom, tt.wantMin, "Headroom")
			assert.Equal(t, tt.poolSize, budget.PoolSize, "PoolSize")
			assert.Equal(t, tt.wantLP, budget.LivePollPoolSize, "LivePollPoolSize")

			// Verify budget adds up
			total := budget.RangeMuxWorkers + budget.KeyLookupWorkers + budget.EventFetchWorkers +
				budget.LivePollPoolSize + budget.ReplayConcurrency + budget.Headroom
			assert.Equal(t, tt.poolSize, total, "budget must sum to pool size")

			// Verify effective read pool size
			assert.Equal(t, tt.poolSize-tt.wantLP, budget.ReadPoolEffectiveSize(), "ReadPoolEffectiveSize")

			// All values must be positive
			assert.Greater(t, budget.RangeMuxWorkers, 0, "RangeMuxWorkers > 0")
			assert.Greater(t, budget.KeyLookupWorkers, 0, "KeyLookupWorkers > 0")
			assert.Greater(t, budget.EventFetchWorkers, 0, "EventFetchWorkers > 0")
			assert.Greater(t, budget.LivePollConcurrency, 0, "LivePollConcurrency > 0")
			assert.Greater(t, budget.ReplayConcurrency, 0, "ReplayConcurrency > 0")
			assert.Greater(t, budget.Headroom, 0, "Headroom > 0")
		})
	}
}

func TestComputePoolBudget_Overrides(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		poolSize  int
		overrides PoolBudgetOverrides
		wantRMux  int
		wantKLB   int
		wantEFB   int
		wantLP    int
		wantRC    int
		wantErr   bool
	}{
		{
			name:      "override KLB only",
			poolSize:  100,
			overrides: PoolBudgetOverrides{KeyLookupWorkers: 45},
			wantRMux:  4,
			wantKLB:   45,
			wantEFB:   8,
			wantLP:    25, // 100*0.25=25
			wantRC:    7,  // effective=75, 75*0.10=7
		},
		{
			name:      "override RangeMux only",
			poolSize:  100,
			overrides: PoolBudgetOverrides{RangeMuxWorkers: 6},
			wantRMux:  6,
			wantKLB:   30, // effective=75, 75*0.40=30
			wantEFB:   8,
			wantLP:    25,
			wantRC:    7,
		},
		{
			name:      "override EFB only",
			poolSize:  100,
			overrides: PoolBudgetOverrides{EventFetchWorkers: 12},
			wantRMux:  4,
			wantKLB:   30, // effective=75
			wantEFB:   12,
			wantLP:    25,
			wantRC:    7,
		},
		{
			name:      "override live poll only",
			poolSize:  100,
			overrides: PoolBudgetOverrides{LivePollConcurrency: 20},
			wantRMux:  4,
			wantKLB:   32, // effective=80, 80*0.40=32
			wantEFB:   8,
			wantLP:    20,
			wantRC:    8, // effective=80, 80*0.10=8
		},
		{
			name:      "override replay only",
			poolSize:  100,
			overrides: PoolBudgetOverrides{ReplayConcurrency: 15},
			wantRMux:  4,
			wantKLB:   30, // effective=75
			wantEFB:   8,
			wantLP:    25,
			wantRC:    15,
		},
		{
			name:     "all overrides that fit",
			poolSize: 100,
			overrides: PoolBudgetOverrides{
				RangeMuxWorkers:     6,
				KeyLookupWorkers:    30,
				EventFetchWorkers:   10,
				LivePollConcurrency: 15,
				ReplayConcurrency:   15,
			},
			wantRMux: 6,
			wantKLB:  30,
			wantEFB:  10,
			wantLP:   15,
			wantRC:   15,
		},
		{
			name:     "overrides exceed pool",
			poolSize: 64,
			overrides: PoolBudgetOverrides{
				KeyLookupWorkers:    32,
				EventFetchWorkers:   8,
				LivePollConcurrency: 10,
				ReplayConcurrency:   10,
			},
			// 4+32+8+10+10=64, headroom=0 < 8
			wantErr: true,
		},
		{
			name:      "single large override blows budget",
			poolSize:  64,
			overrides: PoolBudgetOverrides{KeyLookupWorkers: 50},
			// LP=16, RC=4, 4+50+8+16+4=82 > 64
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			budget, err := ComputePoolBudget(tt.poolSize, tt.overrides)

			if tt.wantErr {
				require.Error(t, err)
				assert.Contains(t, err.Error(), "read pool budget exceeds capacity")
				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.wantRMux, budget.RangeMuxWorkers, "RangeMuxWorkers")
			assert.Equal(t, tt.wantKLB, budget.KeyLookupWorkers, "KeyLookupWorkers")
			assert.Equal(t, tt.wantEFB, budget.EventFetchWorkers, "EventFetchWorkers")
			assert.Equal(t, tt.wantLP, budget.LivePollConcurrency, "LivePollConcurrency")
			assert.Equal(t, tt.wantRC, budget.ReplayConcurrency, "ReplayConcurrency")
			assert.Equal(t, tt.wantLP, budget.LivePollPoolSize, "LivePollPoolSize")
			assert.GreaterOrEqual(t, budget.Headroom, MinReadPoolHeadroom, "Headroom >= MinReadPoolHeadroom")

			// Verify budget adds up
			total := budget.RangeMuxWorkers + budget.KeyLookupWorkers + budget.EventFetchWorkers +
				budget.LivePollPoolSize + budget.ReplayConcurrency + budget.Headroom
			assert.Equal(t, tt.poolSize, total, "budget must sum to pool size")
		})
	}
}

func TestComputePoolBudget_MinimumViablePool(t *testing.T) {
	t.Parallel()

	// Find the minimum pool size by brute force: try increasing sizes until
	// ComputePoolBudget succeeds with default overrides. The formula uses
	// proportional allocation so we can't compute it statically.
	var minViable int
	for n := 1; n <= 200; n++ {
		_, err := ComputePoolBudget(n, PoolBudgetOverrides{})
		if err == nil {
			minViable = n
			break
		}
	}
	require.Greater(t, minViable, 0, "should find a minimum viable pool size")

	t.Run("exactly minimum viable", func(t *testing.T) {
		t.Parallel()

		budget, err := ComputePoolBudget(minViable, PoolBudgetOverrides{})
		require.NoError(t, err)
		assert.GreaterOrEqual(t, budget.Headroom, MinReadPoolHeadroom, "headroom at minimum viable pool")

		// Verify budget adds up
		total := budget.RangeMuxWorkers + budget.KeyLookupWorkers + budget.EventFetchWorkers +
			budget.LivePollConcurrency + budget.ReplayConcurrency + budget.Headroom
		assert.Equal(t, minViable, total, "budget must sum to pool size")
	})

	t.Run("one below minimum viable", func(t *testing.T) {
		t.Parallel()

		_, err := ComputePoolBudget(minViable-1, PoolBudgetOverrides{})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "read pool budget exceeds capacity")
	})
}

func TestComputePoolBudget_ErrorMessage(t *testing.T) {
	t.Parallel()

	_, err := ComputePoolBudget(30, PoolBudgetOverrides{})
	require.Error(t, err)

	msg := err.Error()
	assert.Contains(t, msg, "pool=30")
	assert.Contains(t, msg, "Increase --read-pool-max-conns")
	assert.Contains(t, msg, "range_mux=")
	assert.Contains(t, msg, "klb=")
	assert.Contains(t, msg, "efb=")
	assert.Contains(t, msg, "live_poll_pool=")
	assert.Contains(t, msg, "replay=")
}

func TestComputePoolBudget_AllocatedMethod(t *testing.T) {
	t.Parallel()

	budget, err := ComputePoolBudget(100, PoolBudgetOverrides{})
	require.NoError(t, err)

	expected := budget.RangeMuxWorkers + budget.KeyLookupWorkers + budget.EventFetchWorkers +
		budget.LivePollPoolSize + budget.ReplayConcurrency
	assert.Equal(t, expected, budget.allocated())
	assert.Equal(t, budget.PoolSize-expected, budget.Headroom)
}
