// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package main

import (
	"fmt"
	"math"
	"os"
	"strconv"
	"strings"

	"github.com/shirou/gopsutil/v4/mem"

	"github.com/Azure/dovetail/pkg/logger"
)

// Memory auto-sizing constants. When --mem-limit is left at its auto sentinel
// and --cache-disk-cache-size is 0, both are derived at startup from the
// detected memory budget (min of host RAM and any cgroup limit).
const (
	// memLimitAuto is the sentinel flag value meaning "derive automatically".
	// 0 keeps its historical meaning ("disabled"); any positive value is an
	// explicit operator override.
	memLimitAuto int64 = -1

	// memLimitFloor is the minimum auto-derived GOMEMLIMIT. It matches the
	// historical static default so auto-sizing never shrinks the limit below
	// what shipped before on small hosts.
	memLimitFloor int64 = 6 * 1024 * 1024 * 1024 // 6 GiB

	// memLimitCap bounds the auto-derived GOMEMLIMIT. Go's GC rarely benefits
	// from limits beyond this, and very large bare-metal hosts otherwise get
	// nonsensical multi-hundred-GiB limits. Operators who genuinely want more
	// can set --mem-limit explicitly.
	memLimitCap int64 = 64 * 1024 * 1024 * 1024 // 64 GiB

	// Tiered GOMEMLIMIT fractions. Smaller budgets reserve proportionally more
	// headroom because fixed non-heap overhead (goroutine stacks, runtime
	// metadata, pgx buffers, kernel page cache on bare metal) is a larger share
	// of a small total. The thresholds bound the budget the fraction applies to.
	memLimitTierSmall  int64 = 8 * 1024 * 1024 * 1024  // budgets <= 8 GiB
	memLimitTierMedium int64 = 32 * 1024 * 1024 * 1024 // budgets <= 32 GiB

	memLimitFractionSmall  = 0.70 // budget <= 8 GiB
	memLimitFractionMedium = 0.75 // 8 GiB < budget <= 32 GiB
	memLimitFractionLarge  = 0.80 // budget > 32 GiB

	// blockCacheFraction is the share of the resolved GOMEMLIMIT budgeted for
	// the Pebble L2 block cache. Deriving from the limit (not raw host RAM)
	// makes cgroup-correctness propagate to the cache budget.
	blockCacheFraction = 0.20

	// blockCacheFloor is the minimum auto-derived block cache size and matches
	// the historical Pebble block-cache default.
	blockCacheFloor int64 = 256 * 1024 * 1024 // 256 MiB

	// blockCacheCap bounds the auto-derived block cache so very large hosts do
	// not dedicate an absurd amount of heap to SST blocks. It comfortably
	// covers the observed Range/LIST working set.
	blockCacheCap int64 = 8 * 1024 * 1024 * 1024 // 8 GiB
)

// Go runtime environment variables. These are read by the Go runtime itself at
// startup; Dovetail honors them as a middle precedence tier between explicit
// flags (highest) and auto-derivation (lowest).
const (
	goEnvMemLimit  = "GOMEMLIMIT"
	goEnvGCPercent = "GOGC"
)

// cgroup memory-limit paths. v2 is preferred; v1 is the fallback.
const (
	cgroupV2MemoryMax   = "/sys/fs/cgroup/memory.max"
	cgroupV1MemoryLimit = "/sys/fs/cgroup/memory/memory.limit_in_bytes"
)

// cgroupUnlimitedThreshold treats astronomically large v1 limits (the kernel
// reports a near-int64-max sentinel when no limit is set) as "unlimited".
const cgroupUnlimitedThreshold int64 = 1 << 62

// hostTotalMemory returns total physical memory in bytes via gopsutil. It is
// the single impure seam; the derivation logic is pure and unit-tested.
func hostTotalMemory() (int64, error) {
	vm, err := mem.VirtualMemory()
	if err != nil {
		return 0, fmt.Errorf("failed to read host memory: %w", err)
	}
	return int64(vm.Total), nil
}

// readCgroupMemoryLimit returns the cgroup memory limit in bytes and whether a
// finite limit was found. It tries cgroup v2 then v1. "max" (v2) or a sentinel
// (v1) means unlimited and yields ok=false.
func readCgroupMemoryLimit() (int64, bool) {
	if v, ok := parseCgroupLimit(readFileTrimmed(cgroupV2MemoryMax)); ok {
		return v, true
	}
	if v, ok := parseCgroupLimit(readFileTrimmed(cgroupV1MemoryLimit)); ok {
		return v, true
	}
	return 0, false
}

// readFileTrimmed reads a small pseudo-file, returning its trimmed contents or
// "" on any error (absent controller, permission, etc.).
func readFileTrimmed(path string) string {
	b, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(b))
}

// parseCgroupLimit interprets a cgroup memory-limit file's contents. It returns
// ok=false for empty input, the literal "max", non-numeric content, or values
// at/above the unlimited threshold.
func parseCgroupLimit(s string) (int64, bool) {
	if s == "" || s == "max" {
		return 0, false
	}
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil || v <= 0 || v >= cgroupUnlimitedThreshold {
		return 0, false
	}
	return v, true
}

// parseGoMemLimit interprets a GOMEMLIMIT environment value using Go's own
// grammar: a non-negative integer optionally suffixed with B, KiB, MiB, GiB, or
// TiB (powers of 1024). The literal "off" means "no limit" and maps to 0, which
// Dovetail treats as disabled (the runtime keeps its own unlimited default).
// Returns ok=false for empty, malformed, zero, or overflowing input. Pure.
func parseGoMemLimit(s string) (int64, bool) {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, false
	}
	if s == "off" {
		// Explicitly no limit: model as "disabled" so we skip SetMemoryLimit.
		return 0, true
	}

	// Suffixes must be checked with the bare "B" last, since the binary
	// suffixes all end in "B".
	units := []struct {
		suffix string
		mult   int64
	}{
		{"KiB", 1024},
		{"MiB", 1024 * 1024},
		{"GiB", 1024 * 1024 * 1024},
		{"TiB", 1024 * 1024 * 1024 * 1024},
		{"B", 1},
	}
	for _, u := range units {
		if !strings.HasSuffix(s, u.suffix) {
			continue
		}
		numStr := strings.TrimSpace(strings.TrimSuffix(s, u.suffix))
		n, err := strconv.ParseInt(numStr, 10, 64)
		if err != nil || n <= 0 {
			return 0, false
		}
		if n > math.MaxInt64/u.mult {
			return 0, false // would overflow
		}
		return n * u.mult, true
	}

	// No suffix: plain integer bytes.
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil || n <= 0 {
		return 0, false
	}
	return n, true
}

// readGoEnvMemLimit reads and parses the GOMEMLIMIT environment variable.
func readGoEnvMemLimit() (int64, bool) {
	return parseGoMemLimit(os.Getenv(goEnvMemLimit))
}

// parseGoGCPercent interprets a GOGC environment value: a positive integer, or
// the literal "off" (GC disabled), which maps to -1 for debug.SetGCPercent.
// Returns ok=false for empty, malformed, zero, or negative input. Pure.
func parseGoGCPercent(s string) (int, bool) {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, false
	}
	if s == "off" {
		return -1, true // GC disabled
	}
	n, err := strconv.Atoi(s)
	if err != nil || n <= 0 {
		return 0, false
	}
	return n, true
}

// readGoEnvGCPercent reads and parses the GOGC environment variable.
func readGoEnvGCPercent() (int, bool) {
	return parseGoGCPercent(os.Getenv(goEnvGCPercent))
}

// detectMemoryBudget returns the effective memory budget as the minimum of the
// host total and any finite cgroup limit. Pure for testability.
func detectMemoryBudget(hostTotal, cgroupLimit int64, cgroupOK bool) int64 {
	budget := hostTotal
	if cgroupOK && cgroupLimit > 0 && cgroupLimit < budget {
		budget = cgroupLimit
	}
	return budget
}

// memLimitFractionForBudget returns the GOMEMLIMIT fraction for a budget using a
// tiered schedule: smaller budgets reserve proportionally more headroom. Pure.
func memLimitFractionForBudget(budget int64) float64 {
	switch {
	case budget <= memLimitTierSmall:
		return memLimitFractionSmall
	case budget <= memLimitTierMedium:
		return memLimitFractionMedium
	default:
		return memLimitFractionLarge
	}
}

// deriveMemLimit computes GOMEMLIMIT from the memory budget: a tiered fraction
// of the budget, capped at memLimitCap and floored at memLimitFloor. Pure.
func deriveMemLimit(budget int64) int64 {
	derived := int64(float64(budget) * memLimitFractionForBudget(budget))
	if derived > memLimitCap {
		derived = memLimitCap
	}
	if derived < memLimitFloor {
		derived = memLimitFloor
	}
	return derived
}

// deriveBlockCacheSize computes the Pebble block cache size from the resolved
// GOMEMLIMIT: a fraction of the limit, clamped to [floor, cap]. Pure.
func deriveBlockCacheSize(memLimit int64) int64 {
	derived := int64(float64(memLimit) * blockCacheFraction)
	if derived < blockCacheFloor {
		return blockCacheFloor
	}
	if derived > blockCacheCap {
		return blockCacheCap
	}
	return derived
}

// resolveGCPercent determines the effective GOGC value honoring precedence:
//
//   - flagSet (explicit --gc-percent or DOVETAIL_GC_PERCENT): use the flag value.
//   - otherwise, a valid GOGC environment variable: use it.
//   - otherwise: the compiled default (the flag's default value).
//
// The returned source identifies which tier won, for logging. The value is
// always concrete and safe to pass to debug.SetGCPercent (-1 disables GC). Pure
// aside from reading the GOGC environment variable.
func resolveGCPercent(gcPercentFlag int, flagSet bool) (gcPercent int, source string) {
	if flagSet {
		return gcPercentFlag, "flag"
	}
	if v, ok := readGoEnvGCPercent(); ok {
		return v, "env"
	}
	return gcPercentFlag, "default"
}

// resolveMemoryDefaults turns the raw flag values into the concrete GOMEMLIMIT
// and Pebble block-cache size to apply, honoring this precedence for the limit:
//
//   - flag explicitly set (--mem-limit or DOVETAIL_MEM_LIMIT), value != auto:
//     0 disables GOMEMLIMIT; >0 is used verbatim; -1 forces auto-derivation.
//   - flag left at its auto default AND a valid GOMEMLIMIT env var is present:
//     honor the environment value.
//   - otherwise: auto-derive from the detected budget (tiered fraction, capped
//     at 64 GiB, floored at 6 GiB).
//
// The cache size resolves independently: cacheSizeFlag 0 derives (from the
// resolved limit, or the floor when the limit is disabled); >0 is used verbatim.
//
// It never fails: if host/cgroup detection is unavailable it falls back to the
// historical static defaults and logs a warning.
func resolveMemoryDefaults(memLimitFlag int64, memLimitFlagSet bool, cacheSizeFlag int64) (resolvedMemLimit, resolvedCacheSize int64) {
	envLimit, envOK := readGoEnvMemLimit()

	switch {
	case memLimitFlag != memLimitAuto:
		// Highest precedence: 0 (disabled) or an explicit positive override from
		// the --mem-limit flag or DOVETAIL_MEM_LIMIT. Use as-is.
		resolvedMemLimit = memLimitFlag
	case !memLimitFlagSet && envOK:
		// Flag left at its auto default and a Go-native GOMEMLIMIT is present:
		// honor it. ("off" parses to 0 here, i.e. disabled.)
		resolvedMemLimit = envLimit
		logger.Info("memory auto-sizing: honoring GOMEMLIMIT from environment",
			"mem-limit", resolvedMemLimit)
	default:
		// Auto-derive from the detected budget. Reached when the flag defaulted
		// to auto with no GOMEMLIMIT env, or when -1 was passed explicitly.
		hostTotal, err := hostTotalMemory()
		if err != nil {
			logger.Warn("memory auto-sizing: host memory detection failed; using static default",
				"error", err, "mem-limit", memLimitFloor)
			resolvedMemLimit = memLimitFloor
		} else {
			cgroupLimit, cgroupOK := readCgroupMemoryLimit()
			budget := detectMemoryBudget(hostTotal, cgroupLimit, cgroupOK)
			resolvedMemLimit = deriveMemLimit(budget)
			logger.Info("memory auto-sizing: derived GOMEMLIMIT",
				"mem-limit", resolvedMemLimit,
				"host-total", hostTotal,
				"cgroup-limit", cgroupLimit,
				"cgroup-detected", cgroupOK,
				"budget", budget,
				"fraction", memLimitFractionForBudget(budget),
				"cap", memLimitCap)
		}
	}

	if cacheSizeFlag > 0 {
		resolvedCacheSize = cacheSizeFlag
		return resolvedMemLimit, resolvedCacheSize
	}

	// Auto cache size: derive from the resolved limit, or the floor when the
	// limit is disabled (0) and thus carries no budget signal.
	limitForCache := resolvedMemLimit
	if limitForCache <= 0 {
		limitForCache = memLimitFloor
	}
	resolvedCacheSize = deriveBlockCacheSize(limitForCache)
	logger.Info("memory auto-sizing: derived Pebble block cache size",
		"cache-disk-cache-size", resolvedCacheSize,
		"mem-limit", resolvedMemLimit,
		"fraction", blockCacheFraction)

	return resolvedMemLimit, resolvedCacheSize
}
