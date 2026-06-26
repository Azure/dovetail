// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package main

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var (
	gib = int64(1024 * 1024 * 1024)
	mib = int64(1024 * 1024)
)

func TestParseCgroupLimit(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		input   string
		wantVal int64
		wantOK  bool
	}{
		{name: "empty", input: "", wantVal: 0, wantOK: false},
		{name: "v2 max sentinel", input: "max", wantVal: 0, wantOK: false},
		{name: "whitespace only is treated as empty by caller", input: "", wantVal: 0, wantOK: false},
		{name: "zero", input: "0", wantVal: 0, wantOK: false},
		{name: "negative", input: "-1", wantVal: 0, wantOK: false},
		{name: "non-numeric", input: "notanumber", wantVal: 0, wantOK: false},
		{name: "finite limit", input: "12345", wantVal: 12345, wantOK: true},
		{name: "typical 4 GiB", input: "4294967296", wantVal: 4 * gib, wantOK: true},
		{name: "v1 unlimited sentinel (>=2^62)", input: "9223372036854771712", wantVal: 0, wantOK: false},
		{name: "just below unlimited threshold", input: "4611686018427387903", wantVal: 4611686018427387903, wantOK: true},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			gotVal, gotOK := parseCgroupLimit(tt.input)
			assert.Equal(t, tt.wantOK, gotOK)
			assert.Equal(t, tt.wantVal, gotVal)
		})
	}
}

func TestDetectMemoryBudget(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		hostTotal   int64
		cgroupLimit int64
		cgroupOK    bool
		want        int64
	}{
		{name: "no cgroup -> host", hostTotal: 125 * gib, cgroupLimit: 0, cgroupOK: false, want: 125 * gib},
		{name: "cgroup smaller -> cgroup", hostTotal: 125 * gib, cgroupLimit: 8 * gib, cgroupOK: true, want: 8 * gib},
		{name: "cgroup larger -> host", hostTotal: 16 * gib, cgroupLimit: 64 * gib, cgroupOK: true, want: 16 * gib},
		{name: "cgroup equal -> host", hostTotal: 8 * gib, cgroupLimit: 8 * gib, cgroupOK: true, want: 8 * gib},
		{name: "cgroup ok but zero is ignored", hostTotal: 32 * gib, cgroupLimit: 0, cgroupOK: true, want: 32 * gib},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := detectMemoryBudget(tt.hostTotal, tt.cgroupLimit, tt.cgroupOK)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestDeriveMemLimit(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		budget int64
		want   int64
	}{
		{name: "tiny budget floors at 6 GiB", budget: 1 * gib, want: memLimitFloor},
		{name: "budget exactly at floor-producing size", budget: 7 * gib, want: memLimitFloor}, // 0.8*7=5.6 GiB < 6 GiB floor
		{name: "8 GiB -> floor (6.4 GiB > 6 GiB)", budget: 8 * gib, want: int64(float64(8*gib) * memLimitFraction)},
		{name: "16 GiB -> 12.8 GiB", budget: 16 * gib, want: int64(float64(16*gib) * memLimitFraction)},
		{name: "125 GiB host -> 100 GiB", budget: 125 * gib, want: int64(float64(125*gib) * memLimitFraction)},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := deriveMemLimit(tt.budget)
			assert.Equal(t, tt.want, got)
			assert.GreaterOrEqual(t, got, memLimitFloor, "must never drop below floor")
		})
	}
}

func TestDeriveBlockCacheSize(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		memLimit int64
		want     int64
	}{
		{name: "small limit floors at 256 MiB", memLimit: 1 * gib, want: blockCacheFloor}, // 0.2*1GiB=205 MiB < 256 MiB
		{name: "6 GiB -> 1.2 GiB mid-range", memLimit: 6 * gib, want: int64(float64(6*gib) * blockCacheFraction)},
		{name: "16 GiB -> 3.2 GiB mid-range", memLimit: 16 * gib, want: int64(float64(16*gib) * blockCacheFraction)},
		{name: "20 GiB -> 4 GiB mid-range (below cap)", memLimit: 20 * gib, want: int64(float64(20*gib) * blockCacheFraction)}, // 0.2*20=4 GiB
		{name: "40 GiB -> 8 GiB exactly at cap", memLimit: 40 * gib, want: blockCacheCap},                                      // 0.2*40=8 GiB
		{name: "100 GiB caps at 8 GiB", memLimit: 100 * gib, want: blockCacheCap},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := deriveBlockCacheSize(tt.memLimit)
			assert.Equal(t, tt.want, got)
			assert.GreaterOrEqual(t, got, blockCacheFloor, "must never drop below floor")
			assert.LessOrEqual(t, got, blockCacheCap, "must never exceed cap")
		})
	}
}

// TestDeriveChainComposition validates the exact math the auto branch of
// resolveMemoryDefaults performs, without invoking the impure host-memory seam.
func TestDeriveChainComposition(t *testing.T) {
	t.Parallel()

	// 125 GiB host, no cgroup: limit = 0.8*125 GiB = 100 GiB; cache caps at 8 GiB.
	budget := detectMemoryBudget(125*gib, 0, false)
	limit := deriveMemLimit(budget)
	cache := deriveBlockCacheSize(limit)
	assert.Equal(t, 125*gib, budget)
	assert.Equal(t, int64(float64(125*gib)*memLimitFraction), limit)
	assert.Equal(t, blockCacheCap, cache)

	// 8 GiB cgroup-capped host: budget=8 GiB, limit=6.4 GiB, cache=0.2*6.4=1.28 GiB (mid-range).
	budget = detectMemoryBudget(125*gib, 8*gib, true)
	limit = deriveMemLimit(budget)
	cache = deriveBlockCacheSize(limit)
	assert.Equal(t, 8*gib, budget)
	assert.Equal(t, int64(float64(8*gib)*memLimitFraction), limit)
	assert.Equal(t, int64(float64(limit)*blockCacheFraction), cache)
}

// TestResolveMemoryDefaults_NonAutoPaths covers the branches that do NOT call
// the impure hostTotalMemory seam: explicit and disabled mem-limit, combined
// with explicit and auto cache size.
func TestResolveMemoryDefaults_NonAutoPaths(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		memLimitFlag  int64
		cacheFlag     int64
		wantMemLimit  int64
		wantCacheSize int64
	}{
		{
			name:          "explicit mem-limit, explicit cache pass through",
			memLimitFlag:  16 * gib,
			cacheFlag:     3 * gib,
			wantMemLimit:  16 * gib,
			wantCacheSize: 3 * gib,
		},
		{
			name:          "explicit mem-limit, auto cache derives from it",
			memLimitFlag:  16 * gib,
			cacheFlag:     0,
			wantMemLimit:  16 * gib,
			wantCacheSize: deriveBlockCacheSize(16 * gib),
		},
		{
			name:          "disabled mem-limit, auto cache uses floor budget",
			memLimitFlag:  0,
			cacheFlag:     0,
			wantMemLimit:  0,
			wantCacheSize: deriveBlockCacheSize(memLimitFloor),
		},
		{
			name:          "disabled mem-limit, explicit cache pass through",
			memLimitFlag:  0,
			cacheFlag:     512 * mib,
			wantMemLimit:  0,
			wantCacheSize: 512 * mib,
		},
		{
			name:          "explicit small mem-limit, auto cache floors",
			memLimitFlag:  1 * gib,
			cacheFlag:     0,
			wantMemLimit:  1 * gib,
			wantCacheSize: blockCacheFloor,
		},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			gotMem, gotCache := resolveMemoryDefaults(tt.memLimitFlag, tt.cacheFlag)
			assert.Equal(t, tt.wantMemLimit, gotMem, "mem-limit")
			assert.Equal(t, tt.wantCacheSize, gotCache, "cache size")
		})
	}
}

// TestResolveMemoryDefaults_AutoNeverPanics exercises the auto (-1) branch which
// reads real host memory. It must never panic and must produce sane values
// (>= floor mem-limit, cache within clamp), regardless of the host it runs on.
func TestResolveMemoryDefaults_AutoNeverPanics(t *testing.T) {
	t.Parallel()

	gotMem, gotCache := resolveMemoryDefaults(memLimitAuto, 0)
	require.GreaterOrEqual(t, gotMem, memLimitFloor, "auto mem-limit must be >= floor")
	require.GreaterOrEqual(t, gotCache, blockCacheFloor, "auto cache must be >= floor")
	require.LessOrEqual(t, gotCache, blockCacheCap, "auto cache must be <= cap")
}
