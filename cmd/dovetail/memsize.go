// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package main

import (
	"fmt"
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

	// memLimitFraction is the share of the detected memory budget used for
	// GOMEMLIMIT. ~80% leaves headroom for non-heap and transient overshoot.
	memLimitFraction = 0.80

	// memLimitFloor is the minimum auto-derived GOMEMLIMIT. It matches the
	// historical static default so auto-sizing never shrinks the limit below
	// what shipped before on small hosts.
	memLimitFloor int64 = 6 * 1024 * 1024 * 1024 // 6 GiB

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

// detectMemoryBudget returns the effective memory budget as the minimum of the
// host total and any finite cgroup limit. Pure for testability.
func detectMemoryBudget(hostTotal, cgroupLimit int64, cgroupOK bool) int64 {
	budget := hostTotal
	if cgroupOK && cgroupLimit > 0 && cgroupLimit < budget {
		budget = cgroupLimit
	}
	return budget
}

// deriveMemLimit computes GOMEMLIMIT from the memory budget: a fraction of the
// budget, floored at the historical default. Pure.
func deriveMemLimit(budget int64) int64 {
	derived := int64(float64(budget) * memLimitFraction)
	if derived < memLimitFloor {
		return memLimitFloor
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

// resolveMemoryDefaults turns the raw flag values into the concrete GOMEMLIMIT
// and Pebble block-cache size to apply, honoring operator overrides:
//
//   - memLimitFlag: memLimitAuto (-1) derives; 0 disables GOMEMLIMIT; >0 is used verbatim.
//   - cacheSizeFlag: 0 derives (from the resolved limit, or the floor when the
//     limit is disabled); >0 is used verbatim.
//
// It never fails: if host/cgroup detection is unavailable it falls back to the
// historical static defaults and logs a warning.
func resolveMemoryDefaults(memLimitFlag, cacheSizeFlag int64) (resolvedMemLimit, resolvedCacheSize int64) {
	switch {
	case memLimitFlag == memLimitAuto:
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
				"fraction", memLimitFraction)
		}
	default:
		// 0 (disabled) or an explicit positive override: use as-is.
		resolvedMemLimit = memLimitFlag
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
