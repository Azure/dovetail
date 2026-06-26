// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package main

import (
	"math"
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

func TestParseGoMemLimit(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		input   string
		wantVal int64
		wantOK  bool
	}{
		{name: "empty", input: "", wantVal: 0, wantOK: false},
		{name: "whitespace", input: "   ", wantVal: 0, wantOK: false},
		{name: "off means disabled", input: "off", wantVal: 0, wantOK: true},
		{name: "plain bytes", input: "1073741824", wantVal: 1 * gib, wantOK: true},
		{name: "B suffix", input: "1024B", wantVal: 1024, wantOK: true},
		{name: "KiB suffix", input: "1024KiB", wantVal: 1 * mib, wantOK: true},
		{name: "MiB suffix", input: "512MiB", wantVal: 512 * mib, wantOK: true},
		{name: "GiB suffix", input: "2GiB", wantVal: 2 * gib, wantOK: true},
		{name: "TiB suffix", input: "1TiB", wantVal: 1024 * gib, wantOK: true},
		{name: "trimmed", input: "  2GiB  ", wantVal: 2 * gib, wantOK: true},
		{name: "zero plain", input: "0", wantVal: 0, wantOK: false},
		{name: "zero GiB", input: "0GiB", wantVal: 0, wantOK: false},
		{name: "negative", input: "-5", wantVal: 0, wantOK: false},
		{name: "non-numeric", input: "notanumber", wantVal: 0, wantOK: false},
		{name: "float not supported", input: "12.5GiB", wantVal: 0, wantOK: false},
		{name: "unknown suffix", input: "5MB", wantVal: 0, wantOK: false},
		{name: "overflow TiB", input: "10000000TiB", wantVal: 0, wantOK: false},
		{name: "max int64 bytes with B", input: "9223372036854775807B", wantVal: math.MaxInt64, wantOK: true},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			gotVal, gotOK := parseGoMemLimit(tt.input)
			assert.Equal(t, tt.wantOK, gotOK)
			assert.Equal(t, tt.wantVal, gotVal)
		})
	}
}

func TestParseGoGCPercent(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		input   string
		wantVal int
		wantOK  bool
	}{
		{name: "empty", input: "", wantVal: 0, wantOK: false},
		{name: "whitespace", input: "  ", wantVal: 0, wantOK: false},
		{name: "off disables GC", input: "off", wantVal: -1, wantOK: true},
		{name: "default 100", input: "100", wantVal: 100, wantOK: true},
		{name: "higher 200", input: "200", wantVal: 200, wantOK: true},
		{name: "lower 50", input: "50", wantVal: 50, wantOK: true},
		{name: "trimmed", input: "  200  ", wantVal: 200, wantOK: true},
		{name: "zero invalid", input: "0", wantVal: 0, wantOK: false},
		{name: "negative invalid", input: "-1", wantVal: 0, wantOK: false},
		{name: "non-numeric", input: "abc", wantVal: 0, wantOK: false},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			gotVal, gotOK := parseGoGCPercent(tt.input)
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

func TestMemLimitFractionForBudget(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		budget int64
		want   float64
	}{
		{name: "4 GiB small tier", budget: 4 * gib, want: memLimitFractionSmall},
		{name: "8 GiB at small boundary", budget: 8 * gib, want: memLimitFractionSmall},
		{name: "just above small boundary", budget: 8*gib + 1, want: memLimitFractionMedium},
		{name: "16 GiB medium tier", budget: 16 * gib, want: memLimitFractionMedium},
		{name: "32 GiB at medium boundary", budget: 32 * gib, want: memLimitFractionMedium},
		{name: "just above medium boundary", budget: 32*gib + 1, want: memLimitFractionLarge},
		{name: "64 GiB large tier", budget: 64 * gib, want: memLimitFractionLarge},
		{name: "125 GiB large tier", budget: 125 * gib, want: memLimitFractionLarge},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := memLimitFractionForBudget(tt.budget)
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
		{name: "tiny budget floors at 6 GiB", budget: 1 * gib, want: memLimitFloor},    // 0.70*1=0.7 GiB < floor
		{name: "7 GiB floors", budget: 7 * gib, want: memLimitFloor},                   // 0.70*7=4.9 GiB < floor
		{name: "8 GiB floors (small tier 0.70)", budget: 8 * gib, want: memLimitFloor}, // 0.70*8=5.6 GiB < floor
		{name: "16 GiB medium tier -> 12 GiB", budget: 16 * gib, want: int64(float64(16*gib) * memLimitFractionMedium)},
		{name: "32 GiB medium tier -> 24 GiB", budget: 32 * gib, want: int64(float64(32*gib) * memLimitFractionMedium)},
		{name: "48 GiB large tier below cap", budget: 48 * gib, want: int64(float64(48*gib) * memLimitFractionLarge)},
		{name: "65 GiB large tier below cap", budget: 65 * gib, want: int64(float64(65*gib) * memLimitFractionLarge)},
		{name: "90 GiB caps at 64 GiB", budget: 90 * gib, want: memLimitCap},   // 0.80*90=72 GiB > cap
		{name: "125 GiB caps at 64 GiB", budget: 125 * gib, want: memLimitCap}, // 0.80*125=100 GiB > cap
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := deriveMemLimit(tt.budget)
			assert.Equal(t, tt.want, got)
			assert.GreaterOrEqual(t, got, memLimitFloor, "must never drop below floor")
			assert.LessOrEqual(t, got, memLimitCap, "must never exceed cap")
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

	// 125 GiB host, no cgroup: limit caps at 64 GiB; cache caps at 8 GiB.
	budget := detectMemoryBudget(125*gib, 0, false)
	limit := deriveMemLimit(budget)
	cache := deriveBlockCacheSize(limit)
	assert.Equal(t, 125*gib, budget)
	assert.Equal(t, memLimitCap, limit)
	assert.Equal(t, blockCacheCap, cache)

	// 48 GiB host, no cgroup: large tier below cap. limit=0.80*48=38.4 GiB;
	// cache=0.2*limit=7.68 GiB (below the 8 GiB cap).
	budget = detectMemoryBudget(48*gib, 0, false)
	limit = deriveMemLimit(budget)
	cache = deriveBlockCacheSize(limit)
	assert.Equal(t, 48*gib, budget)
	assert.Equal(t, int64(float64(48*gib)*memLimitFractionLarge), limit)
	assert.Equal(t, int64(float64(limit)*blockCacheFraction), cache)

	// 8 GiB cgroup-capped host: small tier 0.70*8=5.6 GiB floors to 6 GiB;
	// cache=0.2*6 GiB=1.2 GiB (mid-range).
	budget = detectMemoryBudget(125*gib, 8*gib, true)
	limit = deriveMemLimit(budget)
	cache = deriveBlockCacheSize(limit)
	assert.Equal(t, 8*gib, budget)
	assert.Equal(t, memLimitFloor, limit)
	assert.Equal(t, deriveBlockCacheSize(limit), cache)
}

// TestResolveMemoryDefaults_NonAutoPaths covers the branches that do NOT call
// the impure hostTotalMemory seam: explicit and disabled mem-limit, combined
// with explicit and auto cache size. The Go env vars are cleared so the flag
// always wins (these all pass an explicit, non-auto mem-limit).
func TestResolveMemoryDefaults_NonAutoPaths(t *testing.T) {
	t.Setenv(goEnvMemLimit, "")
	t.Setenv(goEnvGCPercent, "")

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
			// memLimitFlagSet=true: an explicit, non-auto flag value.
			gotMem, gotCache := resolveMemoryDefaults(tt.memLimitFlag, true, tt.cacheFlag)
			assert.Equal(t, tt.wantMemLimit, gotMem, "mem-limit")
			assert.Equal(t, tt.wantCacheSize, gotCache, "cache size")
		})
	}
}

// TestResolveMemoryDefaults_GoEnvPrecedence verifies the three-tier precedence:
// explicit flag > GOMEMLIMIT env > auto-derivation.
func TestResolveMemoryDefaults_GoEnvPrecedence(t *testing.T) {
	t.Run("explicit flag overrides GOMEMLIMIT env", func(t *testing.T) {
		t.Setenv(goEnvMemLimit, "32GiB")
		gotMem, _ := resolveMemoryDefaults(16*gib, true, 0)
		assert.Equal(t, 16*gib, gotMem)
	})

	t.Run("GOMEMLIMIT env used when flag not set", func(t *testing.T) {
		t.Setenv(goEnvMemLimit, "10GiB")
		gotMem, gotCache := resolveMemoryDefaults(memLimitAuto, false, 0)
		assert.Equal(t, 10*gib, gotMem)
		assert.Equal(t, deriveBlockCacheSize(10*gib), gotCache)
	})

	t.Run("GOMEMLIMIT off disables when flag not set", func(t *testing.T) {
		t.Setenv(goEnvMemLimit, "off")
		gotMem, gotCache := resolveMemoryDefaults(memLimitAuto, false, 0)
		assert.Equal(t, int64(0), gotMem)
		assert.Equal(t, deriveBlockCacheSize(memLimitFloor), gotCache)
	})

	t.Run("explicit auto flag (-1) ignores GOMEMLIMIT env and derives", func(t *testing.T) {
		t.Setenv(goEnvMemLimit, "10GiB")
		// memLimitFlagSet=true with value memLimitAuto forces derivation.
		gotMem, _ := resolveMemoryDefaults(memLimitAuto, true, 0)
		assert.NotEqual(t, 10*gib, gotMem, "must derive, not honor env")
		assert.GreaterOrEqual(t, gotMem, memLimitFloor)
		assert.LessOrEqual(t, gotMem, memLimitCap)
	})

	t.Run("no flag, no env, derives from host", func(t *testing.T) {
		t.Setenv(goEnvMemLimit, "")
		gotMem, _ := resolveMemoryDefaults(memLimitAuto, false, 0)
		assert.GreaterOrEqual(t, gotMem, memLimitFloor)
		assert.LessOrEqual(t, gotMem, memLimitCap)
	})
}

// TestResolveGCPercent verifies the GOGC precedence: explicit flag > GOGC env >
// compiled default.
func TestResolveGCPercent(t *testing.T) {
	t.Run("explicit flag overrides GOGC env", func(t *testing.T) {
		t.Setenv(goEnvGCPercent, "500")
		got, source := resolveGCPercent(100, true)
		assert.Equal(t, 100, got)
		assert.Equal(t, "flag", source)
	})

	t.Run("GOGC env used when flag not set", func(t *testing.T) {
		t.Setenv(goEnvGCPercent, "200")
		got, source := resolveGCPercent(defaultGCPercent, false)
		assert.Equal(t, 200, got)
		assert.Equal(t, "env", source)
	})

	t.Run("GOGC off disables GC when flag not set", func(t *testing.T) {
		t.Setenv(goEnvGCPercent, "off")
		got, source := resolveGCPercent(defaultGCPercent, false)
		assert.Equal(t, -1, got)
		assert.Equal(t, "env", source)
	})

	t.Run("compiled default when neither flag nor env set", func(t *testing.T) {
		t.Setenv(goEnvGCPercent, "")
		got, source := resolveGCPercent(defaultGCPercent, false)
		assert.Equal(t, defaultGCPercent, got)
		assert.Equal(t, "default", source)
	})

	t.Run("invalid GOGC falls back to default", func(t *testing.T) {
		t.Setenv(goEnvGCPercent, "notanumber")
		got, source := resolveGCPercent(defaultGCPercent, false)
		assert.Equal(t, defaultGCPercent, got)
		assert.Equal(t, "default", source)
	})
}

// TestResolveMemoryDefaults_AutoNeverPanics exercises the auto (-1) branch which
// reads real host memory. It must never panic and must produce sane values
// (>= floor, <= cap mem-limit, cache within clamp), regardless of the host.
func TestResolveMemoryDefaults_AutoNeverPanics(t *testing.T) {
	t.Setenv(goEnvMemLimit, "") // ensure derivation, not env path

	gotMem, gotCache := resolveMemoryDefaults(memLimitAuto, false, 0)
	require.GreaterOrEqual(t, gotMem, memLimitFloor, "auto mem-limit must be >= floor")
	require.LessOrEqual(t, gotMem, memLimitCap, "auto mem-limit must be <= cap")
	require.GreaterOrEqual(t, gotCache, blockCacheFloor, "auto cache must be >= floor")
	require.LessOrEqual(t, gotCache, blockCacheCap, "auto cache must be <= cap")
}
