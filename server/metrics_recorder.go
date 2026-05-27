// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	// ringBufferSize is the number of latency samples kept per gRPC method.
	// Must be a power of 2 for efficient modulo via bitmask.
	ringBufferSize = 1024

	// ringBufferMask is the bitmask for wrapping the ring buffer index.
	ringBufferMask = ringBufferSize - 1
)

// histogramBoundariesNs defines the upper boundaries (exclusive) of each
// latency histogram bucket, in nanoseconds. The final implicit bucket
// catches everything above the last boundary (≥ 1s).
//
// Buckets: [0,1ms) [1ms,5ms) [5ms,10ms) [10ms,50ms) [50ms,100ms) [100ms,500ms) [500ms,1s) [1s,+∞)
var histogramBoundariesNs = [...]int64{
	1e6,   // 1 ms
	5e6,   // 5 ms
	10e6,  // 10 ms
	50e6,  // 50 ms
	100e6, // 100 ms
	500e6, // 500 ms
	1e9,   // 1 s
}

// HistogramBucketsMs returns the bucket boundary labels in milliseconds,
// suitable for sending to the frontend. The returned slice has len =
// len(histogramBoundariesNs) + 1 entries representing the upper edge of
// each bucket: [0, 1, 5, 10, 50, 100, 500, 1000].
func HistogramBucketsMs() []float64 {
	return []float64{0, 1, 5, 10, 50, 100, 500, 1000}
}

// MethodSnapshot contains a point-in-time summary of metrics for a single gRPC method.
type MethodSnapshot struct {
	Method     string  `json:"method"`
	Count      int64   `json:"count"`
	ErrorCount int64   `json:"errors"`
	P50Ms      float64 `json:"p50_ms"`
	P95Ms      float64 `json:"p95_ms"`
	P99Ms      float64 `json:"p99_ms"`
	AvgMs      float64 `json:"avg_ms"`

	// Histogram contains per-bucket request counts for the most recent
	// ring-buffer window. Bucket boundaries are defined by
	// histogramBoundariesNs. The slice length is always
	// len(histogramBoundariesNs)+1 when samples are present.
	Histogram []int64 `json:"histogram,omitempty"`

	// ErrorsByCode maps gRPC status code names to counts
	ErrorsByCode map[string]int64 `json:"errors_by_code,omitempty"`
}

// methodMetrics tracks latency and error data for a single gRPC method.
// Designed for high-concurrency: the ring buffer uses an atomic write index
// and the reader (collector) tolerates stale reads since it's computing
// approximate percentiles.
type methodMetrics struct {
	count      atomic.Int64
	errorCount atomic.Int64
	ringIdx    atomic.Uint64

	// ring stores latency samples in nanoseconds. Written by interceptors,
	// read by the collector. Uses atomic.Int64 to avoid data races under the
	// Go race detector while maintaining lock-free performance.
	ring [ringBufferSize]atomic.Int64

	// lastSnapshotCount stores the value of count at the last Snapshot() call.
	// When count == lastSnapshotCount, no new RPCs have arrived and the
	// snapshot should report zero latencies/histograms (the ring buffer is stale).
	lastSnapshotCount atomic.Int64

	// errorsByCode tracks error counts per gRPC status code.
	errorsByCode sync.Map // codes.Code -> *atomic.Int64
}

// MetricsRecorder provides lock-free per-RPC latency and error recording.
// It is safe for concurrent use by multiple goroutines.
//
// Design: each gRPC method gets its own methodMetrics with a fixed-size ring
// buffer for latency samples. The gRPC interceptors call Record() on every RPC
// (hot path), and the admin collector calls Snapshot() every few seconds (cold path).
type MetricsRecorder struct {
	methods sync.Map // string -> *methodMetrics
}

// NewMetricsRecorder creates a new MetricsRecorder.
func NewMetricsRecorder() *MetricsRecorder {
	return &MetricsRecorder{}
}

// Record records a completed RPC call. This is the hot path called from gRPC
// interceptors. It performs no allocations after the method entry is created
// (first call for each method allocates).
func (r *MetricsRecorder) Record(method string, duration time.Duration, err error) {
	mm := r.getOrCreateMethod(method)

	// Record latency
	idx := mm.ringIdx.Add(1) - 1
	mm.ring[idx&ringBufferMask].Store(duration.Nanoseconds())
	mm.count.Add(1)

	// Record error
	if err != nil {
		mm.errorCount.Add(1)
		code := status.Code(err)
		r.incrementErrorCode(mm, code)
	}
}

// Snapshot returns a point-in-time summary of all recorded methods.
// This is the cold path called by the admin collector every few seconds.
// If no new RPCs have been recorded for a method since the last Snapshot()
// call, latency percentiles and histogram are reported as zero to avoid
// showing stale data from the ring buffer.
func (r *MetricsRecorder) Snapshot() []MethodSnapshot {
	var snapshots []MethodSnapshot

	r.methods.Range(func(key, value any) bool {
		method := key.(string)
		mm := value.(*methodMetrics)

		count := mm.count.Load()
		errorCount := mm.errorCount.Load()
		prevCount := mm.lastSnapshotCount.Swap(count)

		snap := MethodSnapshot{
			Method:     method,
			Count:      count,
			ErrorCount: errorCount,
		}

		// Only compute latency stats when new RPCs have arrived since the
		// last snapshot. Otherwise the ring buffer contains stale samples
		// from a previous workload and we'd misleadingly report non-zero
		// latencies for an idle method.
		newSamples := count - prevCount
		if newSamples > 0 {
			// Read exactly newSamples-many entries from the tail of the
			// ring buffer (capped to ringBufferSize for very busy
			// methods). Reading only what arrived since the previous
			// snapshot keeps stats fresh and also makes Seed() correct:
			// seeded counters bump count without writing ring entries,
			// so the next Snapshot legitimately sees newSamples equal to
			// the number of real Record() calls since seeding.
			sampleCount := newSamples
			if sampleCount > ringBufferSize {
				sampleCount = ringBufferSize
			}

			// Copy samples from ring buffer and sort for percentile computation
			samples := make([]int64, sampleCount)
			startIdx := mm.ringIdx.Load()
			for i := int64(0); i < sampleCount; i++ {
				idx := (startIdx - uint64(sampleCount) + uint64(i)) & ringBufferMask
				samples[i] = mm.ring[idx].Load()
			}

			sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })

			// Compute histogram bucket counts. Both the sorted samples
			// and the bucket boundaries are in ascending order, so a
			// single linear pass bins all samples in O(n).
			snap.Histogram = computeHistogram(samples)

			snap.P50Ms = nsToMs(percentile(samples, 0.50))
			snap.P95Ms = nsToMs(percentile(samples, 0.95))
			snap.P99Ms = nsToMs(percentile(samples, 0.99))

			// Compute average
			var sum int64
			for _, s := range samples {
				sum += s
			}
			snap.AvgMs = nsToMs(sum / sampleCount)
		}

		// Collect error codes
		errorsByCode := make(map[string]int64)
		mm.errorsByCode.Range(func(key, value any) bool {
			code := key.(codes.Code)
			counter := value.(*atomic.Int64)
			if c := counter.Load(); c > 0 {
				errorsByCode[code.String()] = c
			}
			return true
		})
		if len(errorsByCode) > 0 {
			snap.ErrorsByCode = errorsByCode
		}

		snapshots = append(snapshots, snap)
		return true
	})

	// Sort by method name for stable output
	sort.Slice(snapshots, func(i, j int) bool {
		return snapshots[i].Method < snapshots[j].Method
	})

	return snapshots
}

// grpcCodeByName maps gRPC status code names (as produced by codes.Code.String())
// back to their codes.Code value. Used by Seed to round-trip ErrorsByCode entries
// from a persisted MethodSnapshot. Unknown names are silently dropped so that
// future additions to grpc-go's code set do not cause restore failures.
var grpcCodeByName = map[string]codes.Code{
	"OK":                 codes.OK,
	"Canceled":           codes.Canceled,
	"Unknown":            codes.Unknown,
	"InvalidArgument":    codes.InvalidArgument,
	"DeadlineExceeded":   codes.DeadlineExceeded,
	"NotFound":           codes.NotFound,
	"AlreadyExists":      codes.AlreadyExists,
	"PermissionDenied":   codes.PermissionDenied,
	"ResourceExhausted":  codes.ResourceExhausted,
	"FailedPrecondition": codes.FailedPrecondition,
	"Aborted":            codes.Aborted,
	"OutOfRange":         codes.OutOfRange,
	"Unimplemented":      codes.Unimplemented,
	"Internal":           codes.Internal,
	"Unavailable":        codes.Unavailable,
	"DataLoss":           codes.DataLoss,
	"Unauthenticated":    codes.Unauthenticated,
}

// Seed initializes per-method cumulative counters from a previously persisted
// snapshot, typically the most recent "rpc" entry in adminstore. This restores
// continuity of the Count / ErrorCount / ErrorsByCode totals across a dovetail
// restart so the admin dashboard's per-second throughput chart (which computes
// delta(count) between adjacent history samples) does not produce a large
// negative spike at the restart boundary.
//
// Latency percentiles, histogram, and the ring buffer are NOT restored — they
// regenerate within a few seconds of new traffic. lastSnapshotCount is set
// equal to Count so the first post-restart Snapshot() correctly reports zero
// new samples and does not attempt to read from the empty ring buffer.
//
// Seed must be called before the first Record() call. It is not safe to call
// concurrently with Record or Snapshot.
func (r *MetricsRecorder) Seed(snapshots []MethodSnapshot) {
	for i := range snapshots {
		snap := snapshots[i]
		if snap.Method == "" {
			continue
		}
		mm := r.getOrCreateMethod(snap.Method)
		mm.count.Store(snap.Count)
		mm.errorCount.Store(snap.ErrorCount)
		mm.lastSnapshotCount.Store(snap.Count)
		for name, n := range snap.ErrorsByCode {
			code, ok := grpcCodeByName[name]
			if !ok {
				continue
			}
			counter := &atomic.Int64{}
			counter.Store(n)
			mm.errorsByCode.Store(code, counter)
		}
	}
}

// getOrCreateMethod returns the methodMetrics for the given method, creating
// it if it doesn't exist yet.
func (r *MetricsRecorder) getOrCreateMethod(method string) *methodMetrics {
	if mm, ok := r.methods.Load(method); ok {
		return mm.(*methodMetrics)
	}
	mm, _ := r.methods.LoadOrStore(method, &methodMetrics{})
	return mm.(*methodMetrics)
}

// incrementErrorCode increments the error counter for a specific gRPC status code.
func (r *MetricsRecorder) incrementErrorCode(mm *methodMetrics, code codes.Code) {
	val, ok := mm.errorsByCode.Load(code)
	if !ok {
		counter := &atomic.Int64{}
		val, _ = mm.errorsByCode.LoadOrStore(code, counter)
	}
	val.(*atomic.Int64).Add(1)
}

// percentile returns the value at the given percentile from a sorted slice.
func percentile(sorted []int64, p float64) int64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(float64(len(sorted)-1) * p)
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

// nsToMs converts nanoseconds to milliseconds.
func nsToMs(ns int64) float64 {
	return float64(ns) / 1e6
}

// computeHistogram bins sorted latency samples (in nanoseconds) into histogram
// buckets defined by histogramBoundariesNs. The input MUST be sorted ascending.
// Returns a slice of len(histogramBoundariesNs)+1 counts.
func computeHistogram(sortedSamples []int64) []int64 {
	numBuckets := len(histogramBoundariesNs) + 1
	counts := make([]int64, numBuckets)
	bi := 0
	for _, s := range sortedSamples {
		// Advance bucket index while the sample exceeds the current boundary.
		for bi < len(histogramBoundariesNs) && s >= histogramBoundariesNs[bi] {
			bi++
		}
		counts[bi]++
	}
	return counts
}
