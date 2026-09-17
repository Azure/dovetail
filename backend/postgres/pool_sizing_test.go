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

func TestResolvePoolSizing(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		total     int32
		overrides PoolSizingOverrides
		want      ResolvedPoolSizing
		wantErr   string
	}{
		{
			name:  "production 497 includes two control connections",
			total: 497,
			want: ResolvedPoolSizing{ControlMax: 2, Total: 497, WriteMax: 131, WriteMin: 10, ReadEnvelopeMax: 196,
				ReadMax: 147, ReadMin: 10, WatchMax: 49, WatchMin: 24, LeaseMax: 168, LeaseMin: 5, ReplayConcurrency: 14, Allocated: 497},
		},
		{
			name:  "current default budget preserves current pool sizes",
			total: 378,
			want: ResolvedPoolSizing{
				ControlMax: 2, Total: 378, WriteMax: 100, WriteMin: 10, ReadEnvelopeMax: 149,
				ReadMax: 112, ReadMin: 10, WatchMax: 37, WatchMin: 18,
				LeaseMax: 127, LeaseMin: 5, ReplayConcurrency: 11, Allocated: 378,
			},
		},
		{
			name:  "rounding preserves total",
			total: 100,
			want: ResolvedPoolSizing{
				ControlMax: 2, Total: 100, WriteMax: 26, WriteMin: 10, ReadEnvelopeMax: 39,
				ReadMax: 30, ReadMin: 10, WatchMax: 9, WatchMin: 4,
				LeaseMax: 33, LeaseMin: 5, ReplayConcurrency: 4, Allocated: 100,
			},
		},
		{
			name:  "explicit maxima overlay generated defaults without rebalancing",
			total: 100,
			overrides: PoolSizingOverrides{
				WriteMax: PoolSizeOverride{Value: 20, Set: true},
				LeaseMax: PoolSizeOverride{Value: 0, Set: true},
			},
			want: ResolvedPoolSizing{
				ControlMax: 2, Total: 100, WriteMax: 20, WriteMin: 10, ReadEnvelopeMax: 39,
				ReadMax: 30, ReadMin: 10, WatchMax: 9, WatchMin: 4,
				LeaseMax: 0, LeaseMin: 0, ReplayConcurrency: 4, Allocated: 61, Unused: 39,
			},
		},
		{
			name:  "explicit watch replay and minima overlay generated defaults",
			total: 100,
			overrides: PoolSizingOverrides{
				WatchMax: PoolIntOverride{Value: 8, Set: true},
				WatchMin: PoolIntOverride{Value: 3, Set: true},
				Replay:   PoolIntOverride{Value: 5, Set: true},
				ReadMin:  PoolSizeOverride{Value: 7, Set: true},
			},
			want: ResolvedPoolSizing{
				ControlMax: 2, Total: 100, WriteMax: 26, WriteMin: 10, ReadEnvelopeMax: 39,
				ReadMax: 31, ReadMin: 7, WatchMax: 8, WatchMin: 3,
				LeaseMax: 33, LeaseMin: 5, ReplayConcurrency: 5, Allocated: 100,
			},
		},
		{
			name:  "over budget override fails",
			total: 100,
			overrides: PoolSizingOverrides{
				WriteMax: PoolSizeOverride{Value: 50, Set: true},
			},
			wantErr: "connection pool budget exceeds --postgres-max-connections",
		},
		{
			name:  "explicit minimum above resolved maximum fails",
			total: 100,
			overrides: PoolSizingOverrides{
				LeaseMax: PoolSizeOverride{Value: 4, Set: true},
				LeaseMin: PoolSizeOverride{Value: 5, Set: true},
			},
			wantErr: "lease pool minimum",
		},
		{name: "negative total fails", total: -1, wantErr: "must be positive"},
		{
			name:  "negative watch maximum fails",
			total: 100,
			overrides: PoolSizingOverrides{
				WatchMax: PoolIntOverride{Value: -1, Set: true},
			},
			wantErr: "watch pool maximum",
		},
		{
			name:  "negative replay concurrency fails",
			total: 100,
			overrides: PoolSizingOverrides{
				Replay: PoolIntOverride{Value: -1, Set: true},
			},
			wantErr: "replay concurrency",
		},
		{name: "small total fails read headroom", total: 10, wantErr: "read pool budget"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := ResolvePoolSizing(tt.total, tt.overrides)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}
