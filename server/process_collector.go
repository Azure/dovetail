// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"encoding/json"
	"os"
	"runtime"
	"time"

	gopsnet "github.com/shirou/gopsutil/v4/net"
	"github.com/shirou/gopsutil/v4/process"

	"github.com/Azure/dovetail/pkg/logger"
)

const categoryProcess = "process"

// ProcessSnapshot is the JSON-serializable process-level resource metrics.
type ProcessSnapshot struct {
	// Omit unavailable OS measurements from Prometheus without changing the JSON API.
	rssAvailable, cpuAvailable, diskAvailable, networkAvailable bool

	Timestamp time.Time `json:"ts"`

	// CPU
	CPUPercent float64 `json:"cpu_percent"`
	NumCPU     int     `json:"num_cpu"`

	// Memory
	RSSB       uint64 `json:"rss_bytes"`
	HeapAllocB uint64 `json:"heap_alloc_bytes"`
	HeapInUseB uint64 `json:"heap_in_use_bytes"`
	HeapSysB   uint64 `json:"heap_sys_bytes"`

	// Goroutines
	Goroutines int `json:"goroutines"`

	// GC
	NumGC     uint32  `json:"num_gc"`
	GCPauseNs uint64  `json:"gc_pause_ns"` // most recent STW pause
	GCCPUFrac float64 `json:"gc_cpu_frac"`

	// GCEvents contains wall-clock millisecond timestamps of GC cycles that
	// completed since the previous snapshot (extracted from runtime.MemStats.PauseEnd).
	GCEvents []int64 `json:"gc_events,omitempty"`

	// Disk I/O (process-level, cumulative counters)
	DiskReadBytes  uint64 `json:"disk_read_bytes"`
	DiskWriteBytes uint64 `json:"disk_write_bytes"`

	// Network I/O (system-wide, cumulative counters)
	NetSentBytes uint64 `json:"net_sent_bytes"`
	NetRecvBytes uint64 `json:"net_recv_bytes"`
}

// collectProcessStats gathers CPU, memory, goroutine, GC, disk and network stats
// and writes a ProcessSnapshot to the admin store.
func (c *AdminCollector) collectProcessStats() {
	snap := ProcessSnapshot{Timestamp: time.Now(), NumCPU: runtime.NumCPU()}

	// --- Go runtime stats (always available) ---
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	snap.HeapAllocB = mem.HeapAlloc
	snap.HeapInUseB = mem.HeapInuse
	snap.HeapSysB = mem.HeapSys
	snap.Goroutines = runtime.NumGoroutine()
	snap.NumGC = mem.NumGC
	if mem.NumGC > 0 {
		// PauseNs is a circular buffer; index of most recent entry is (NumGC+255)%256
		snap.GCPauseNs = mem.PauseNs[(mem.NumGC+255)%256]
	}
	snap.GCCPUFrac = mem.GCCPUFraction

	// Extract precise GC timestamps since previous poll from PauseEnd circular buffer.
	if c.prevNumGC > 0 && mem.NumGC > c.prevNumGC {
		delta := min(mem.NumGC-c.prevNumGC,
			// buffer is only 256 entries
			256)
		events := make([]int64, 0, delta)
		for i := c.prevNumGC; i < c.prevNumGC+delta; i++ {
			nsEpoch := mem.PauseEnd[i%256]
			if nsEpoch > 0 {
				events = append(events, int64(nsEpoch/1e6)) // nanoseconds → milliseconds
			}
		}
		snap.GCEvents = events
	}
	c.prevNumGC = mem.NumGC

	// --- gopsutil process stats (RSS, CPU, disk I/O) ---
	if c.proc != nil {
		if rss, err := c.proc.MemoryInfo(); err == nil && rss != nil {
			snap.rssAvailable = true
			snap.RSSB = rss.RSS
		}
		// Zero-sleep interval: reads /proc/self/stat cheaply.
		if pct, err := c.proc.Percent(0); err == nil {
			snap.cpuAvailable = true
			snap.CPUPercent = pct
		}
		if io, err := c.proc.IOCounters(); err == nil && io != nil {
			snap.diskAvailable = true
			snap.DiskReadBytes = io.ReadBytes
			snap.DiskWriteBytes = io.WriteBytes
		}
	}

	// --- gopsutil system-wide network I/O ---
	// false = aggregate across all interfaces
	if counters, err := gopsnet.IOCounters(false); err == nil && len(counters) > 0 {
		snap.networkAvailable = true
		snap.NetSentBytes = counters[0].BytesSent
		snap.NetRecvBytes = counters[0].BytesRecv
	}

	data, err := json.Marshal(snap)
	if err != nil {
		return
	}
	c.metrics.publish(categoryProcess, snap.Timestamp, snap)
	if err := c.store.WriteSnapshot(categoryProcess, data); err != nil {
		logger.Debug("admin collector: failed to write process stats", "error", err)
	}
}

// initProcHandle creates and caches a gopsutil Process handle for the current process.
// Called once during AdminCollector initialization. Returns nil on error (non-fatal).
func initProcHandle() *process.Process {
	p, err := process.NewProcess(int32(os.Getpid()))
	if err != nil {
		return nil
	}
	return p
}
