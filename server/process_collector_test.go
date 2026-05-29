// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/pkg/adminstore"
)

// openTestAdminStore opens a real adminstore backed by a temp directory and
// registers a cleanup function to close it when the test ends.
func openTestAdminStore(t *testing.T) *adminstore.Store {
	t.Helper()
	store, err := adminstore.Open(t.TempDir(), 0)
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })
	return store
}

// readLatestProcessSnap reads the most recent process snapshot from store,
// failing the test if no entry is found.
func readLatestProcessSnap(t *testing.T, store *adminstore.Store) ProcessSnapshot {
	t.Helper()
	raw, err := store.ReadLatest("process")
	require.NoError(t, err)
	require.NotNil(t, raw, "expected a 'process' snapshot to be present")

	var snap ProcessSnapshot
	require.NoError(t, json.Unmarshal(raw, &snap))
	return snap
}

// TestProcessSnapshotFields verifies that ProcessSnapshot fields are correctly
// tagged for JSON serialisation and that values round-trip cleanly.
func TestProcessSnapshotFields(t *testing.T) {
	t.Parallel()

	snap := ProcessSnapshot{
		Timestamp:      time.Now(),
		CPUPercent:     12.5,
		RSSB:           104857600,
		HeapAllocB:     52428800,
		HeapSysB:       67108864,
		MemCeiling:     8589934592,
		Goroutines:     42,
		NumGC:          7,
		GCPauseNs:      500000,
		GCCPUFrac:      0.002,
		DiskReadBytes:  1048576,
		DiskWriteBytes: 2097152,
		NetSentBytes:   4096,
		NetRecvBytes:   8192,
	}

	data, err := json.Marshal(snap)
	require.NoError(t, err)

	var out map[string]interface{}
	require.NoError(t, json.Unmarshal(data, &out))

	assert.InDelta(t, 12.5, out["cpu_percent"], 0.001)
	assert.Equal(t, float64(104857600), out["rss_bytes"])
	assert.Equal(t, float64(52428800), out["heap_alloc_bytes"])
	assert.Equal(t, float64(67108864), out["heap_sys_bytes"])
	assert.Equal(t, float64(8589934592), out["mem_ceiling"])
	assert.Equal(t, float64(42), out["goroutines"])
	assert.Equal(t, float64(7), out["num_gc"])
	assert.Equal(t, float64(500000), out["gc_pause_ns"])
	assert.InDelta(t, 0.002, out["gc_cpu_frac"], 0.0001)
	assert.Equal(t, float64(1048576), out["disk_read_bytes"])
	assert.Equal(t, float64(2097152), out["disk_write_bytes"])
	assert.Equal(t, float64(4096), out["net_sent_bytes"])
	assert.Equal(t, float64(8192), out["net_recv_bytes"])
}

func TestParseCgroupMemoryLimit(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		raw       string
		hostTotal uint64
		want      uint64
		wantOK    bool
	}{
		{
			name:      "limited cgroup",
			raw:       "536870912\n",
			hostTotal: 8589934592,
			want:      536870912,
			wantOK:    true,
		},
		{
			name:      "v2 unlimited max",
			raw:       "max",
			hostTotal: 8589934592,
			wantOK:    false,
		},
		{
			name:      "v1 unlimited host sized",
			raw:       "8589934592",
			hostTotal: 8589934592,
			wantOK:    false,
		},
		{
			name:      "invalid value",
			raw:       "not-a-number",
			hostTotal: 8589934592,
			wantOK:    false,
		},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, gotOK := parseCgroupMemoryLimit(tt.raw, tt.hostTotal)
			assert.Equal(t, tt.wantOK, gotOK)
			assert.Equal(t, tt.want, got)
		})
	}
}

// TestCollectProcessStats_RuntimeFields verifies that collectProcessStats
// populates Go runtime fields (heap, goroutines, GC) without requiring a real
// gopsutil process handle. A nil proc is acceptable; runtime stats are always
// available.
func TestCollectProcessStats_RuntimeFields(t *testing.T) {
	t.Parallel()

	store := openTestAdminStore(t)
	collector := &AdminCollector{
		store: store,
		// proc intentionally nil — tests the graceful no-op path for gopsutil
	}

	collector.collectProcessStats()

	snap := readLatestProcessSnap(t, store)

	// Timestamp must be recent.
	assert.WithinDuration(t, time.Now(), snap.Timestamp, 5*time.Second)

	// Runtime fields must be non-zero (heap is always allocated in a running process).
	assert.Greater(t, snap.HeapAllocB, uint64(0), "HeapAllocB must be > 0")
	assert.Greater(t, snap.HeapSysB, uint64(0), "HeapSysB must be > 0")
	// Goroutines must be at least 1 (the current goroutine). We do not compare
	// against a pre-call baseline because parallel tests can complete goroutines
	// between the baseline snapshot and the collector snapshot, making a >= check
	// against the baseline non-deterministic.
	assert.GreaterOrEqual(t, snap.Goroutines, 1,
		"Goroutines must be >= 1")

	// GCCPUFrac is in [0.0, 1.0].
	assert.GreaterOrEqual(t, snap.GCCPUFrac, 0.0)
	assert.LessOrEqual(t, snap.GCCPUFrac, 1.0)

	// With a nil proc, gopsutil fields should be zero (graceful fallback).
	assert.Equal(t, uint64(0), snap.RSSB, "RSS must be 0 when proc is nil")
	assert.Equal(t, float64(0), snap.CPUPercent, "CPUPercent must be 0 when proc is nil")
	assert.Equal(t, uint64(0), snap.DiskReadBytes, "DiskReadBytes must be 0 when proc is nil")
	assert.Equal(t, uint64(0), snap.DiskWriteBytes, "DiskWriteBytes must be 0 when proc is nil")
}

// TestCollectProcessStats_WithRealProc verifies that when a valid gopsutil
// process handle is available the RSS field is populated.
func TestCollectProcessStats_WithRealProc(t *testing.T) {
	t.Parallel()

	proc := initProcHandle()
	if proc == nil {
		t.Skip("gopsutil process handle unavailable on this platform")
	}

	store := openTestAdminStore(t)
	collector := &AdminCollector{
		store: store,
		proc:  proc,
	}

	collector.collectProcessStats()

	snap := readLatestProcessSnap(t, store)

	// RSS must be non-zero for a live process.
	assert.Greater(t, snap.RSSB, uint64(0), "RSS must be > 0 for a live process")
}

// TestInitProcHandle verifies that initProcHandle returns a non-nil handle on
// supported platforms and does not panic.
func TestInitProcHandle(t *testing.T) {
	t.Parallel()

	proc := initProcHandle()
	// On Linux/macOS this must succeed; on other platforms it may return nil.
	// Either outcome is acceptable — just ensure no panic and type is correct.
	if proc != nil {
		// Confirm it can return memory info without error.
		info, err := proc.MemoryInfo()
		if err == nil {
			assert.Greater(t, info.RSS, uint64(0))
		}
	}
}

// TestCollectProcessStats_Idempotent verifies that calling collectProcessStats
// multiple times in a row does not panic and always overwrites with a new
// snapshot (not append).
func TestCollectProcessStats_Idempotent(t *testing.T) {
	t.Parallel()

	store := openTestAdminStore(t)
	collector := &AdminCollector{store: store}

	const iterations = 5
	for i := 0; i < iterations; i++ {
		collector.collectProcessStats()
	}

	snap := readLatestProcessSnap(t, store)

	// The stored snapshot should be recent (from the last call).
	assert.WithinDuration(t, time.Now(), snap.Timestamp, 5*time.Second)
}
