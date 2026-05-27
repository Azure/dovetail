// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestMetricsRecorderRecord(t *testing.T) {
	t.Parallel()

	r := NewMetricsRecorder()

	r.Record("/etcdserverpb.KV/Range", 5*time.Millisecond, nil)
	r.Record("/etcdserverpb.KV/Range", 10*time.Millisecond, nil)
	r.Record("/etcdserverpb.KV/Put", 2*time.Millisecond, nil)

	snapshots := r.Snapshot()
	require.Len(t, snapshots, 2)

	// Snapshots are sorted by method name
	assert.Equal(t, "/etcdserverpb.KV/Put", snapshots[0].Method)
	assert.Equal(t, int64(1), snapshots[0].Count)

	assert.Equal(t, "/etcdserverpb.KV/Range", snapshots[1].Method)
	assert.Equal(t, int64(2), snapshots[1].Count)
}

func TestMetricsRecorderErrorTracking(t *testing.T) {
	t.Parallel()

	r := NewMetricsRecorder()

	r.Record("/etcdserverpb.KV/Range", 5*time.Millisecond, nil)
	r.Record("/etcdserverpb.KV/Range", 10*time.Millisecond, status.Error(codes.NotFound, "key not found"))
	r.Record("/etcdserverpb.KV/Range", 15*time.Millisecond, status.Error(codes.Internal, "db error"))
	r.Record("/etcdserverpb.KV/Range", 20*time.Millisecond, status.Error(codes.NotFound, "another missing"))

	snapshots := r.Snapshot()
	require.Len(t, snapshots, 1)

	snap := snapshots[0]
	assert.Equal(t, int64(4), snap.Count)
	assert.Equal(t, int64(3), snap.ErrorCount)
	assert.Equal(t, int64(2), snap.ErrorsByCode["NotFound"])
	assert.Equal(t, int64(1), snap.ErrorsByCode["Internal"])
}

func TestMetricsRecorderPercentiles(t *testing.T) {
	t.Parallel()

	r := NewMetricsRecorder()

	// Record 100 samples with known latencies (1ms to 100ms)
	for i := 1; i <= 100; i++ {
		r.Record("/test/Method", time.Duration(i)*time.Millisecond, nil)
	}

	snapshots := r.Snapshot()
	require.Len(t, snapshots, 1)

	snap := snapshots[0]
	assert.Equal(t, int64(100), snap.Count)

	// p50 should be around 50ms
	assert.InDelta(t, 50, snap.P50Ms, 2)
	// p95 should be around 95ms
	assert.InDelta(t, 95, snap.P95Ms, 2)
	// p99 should be around 99ms
	assert.InDelta(t, 99, snap.P99Ms, 2)
}

func TestMetricsRecorderRingBufferWraparound(t *testing.T) {
	t.Parallel()

	r := NewMetricsRecorder()

	// Write more samples than the ring buffer can hold
	for i := 0; i < ringBufferSize+500; i++ {
		r.Record("/test/Method", time.Duration(i)*time.Microsecond, nil)
	}

	snapshots := r.Snapshot()
	require.Len(t, snapshots, 1)

	snap := snapshots[0]
	assert.Equal(t, int64(ringBufferSize+500), snap.Count)
	// Percentiles should be computed from the most recent ringBufferSize samples
	assert.Greater(t, snap.P50Ms, 0.0)
}

func TestMetricsRecorderConcurrency(t *testing.T) {
	t.Parallel()

	r := NewMetricsRecorder()

	const goroutines = 10
	const recordsPerGoroutine = 1000

	var wg sync.WaitGroup
	wg.Add(goroutines)

	for g := 0; g < goroutines; g++ {
		go func() {
			defer wg.Done()
			for i := 0; i < recordsPerGoroutine; i++ {
				r.Record("/test/Concurrent", time.Millisecond, nil)
			}
		}()
	}

	wg.Wait()

	snapshots := r.Snapshot()
	require.Len(t, snapshots, 1)
	assert.Equal(t, int64(goroutines*recordsPerGoroutine), snapshots[0].Count)
}

func TestMetricsRecorderEmptySnapshot(t *testing.T) {
	t.Parallel()

	r := NewMetricsRecorder()
	snapshots := r.Snapshot()
	assert.Empty(t, snapshots)
}

func TestComputeHistogram(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		samples  []int64 // sorted nanoseconds
		expected []int64 // bucket counts
	}{
		{
			name:     "empty samples",
			samples:  nil,
			expected: []int64{0, 0, 0, 0, 0, 0, 0, 0},
		},
		{
			name:     "all in first bucket (< 1ms)",
			samples:  []int64{100, 500_000, 999_999},
			expected: []int64{3, 0, 0, 0, 0, 0, 0, 0},
		},
		{
			name:     "all in last bucket (>= 1s)",
			samples:  []int64{1_000_000_000, 2_000_000_000, 5_000_000_000},
			expected: []int64{0, 0, 0, 0, 0, 0, 0, 3},
		},
		{
			name: "one per bucket",
			samples: []int64{
				500_000,       // < 1ms       -> bucket 0
				2_000_000,     // 1ms-5ms     -> bucket 1
				7_000_000,     // 5ms-10ms    -> bucket 2
				30_000_000,    // 10ms-50ms   -> bucket 3
				80_000_000,    // 50ms-100ms  -> bucket 4
				200_000_000,   // 100ms-500ms -> bucket 5
				600_000_000,   // 500ms-1s    -> bucket 6
				2_000_000_000, // >= 1s       -> bucket 7
			},
			expected: []int64{1, 1, 1, 1, 1, 1, 1, 1},
		},
		{
			name: "boundary values land in upper bucket",
			samples: []int64{
				1_000_000,     // exactly 1ms  -> bucket 1 (>= 1ms boundary)
				5_000_000,     // exactly 5ms  -> bucket 2
				10_000_000,    // exactly 10ms -> bucket 3
				1_000_000_000, // exactly 1s -> bucket 7
			},
			expected: []int64{0, 1, 1, 1, 0, 0, 0, 1},
		},
		{
			name: "realistic distribution skewed to fast RPCs",
			samples: []int64{
				100_000, 200_000, 300_000, 400_000, 500_000, // 5 x < 1ms
				1_500_000, 2_000_000, 3_000_000, // 3 x 1-5ms
				8_000_000,   // 1 x 5-10ms
				120_000_000, // 1 x 100-500ms
			},
			expected: []int64{5, 3, 1, 0, 0, 1, 0, 0},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			result := computeHistogram(tt.samples)
			require.Len(t, result, len(histogramBoundariesNs)+1, "histogram must have %d buckets", len(histogramBoundariesNs)+1)
			assert.Equal(t, tt.expected, result)
		})
	}
}

func TestMetricsRecorderSnapshotIncludesHistogram(t *testing.T) {
	t.Parallel()

	r := NewMetricsRecorder()

	// Record samples spanning multiple buckets
	r.Record("/test/Method", 500*time.Microsecond, nil) // < 1ms
	r.Record("/test/Method", 3*time.Millisecond, nil)   // 1-5ms
	r.Record("/test/Method", 25*time.Millisecond, nil)  // 10-50ms
	r.Record("/test/Method", 2*time.Second, nil)        // >= 1s

	snapshots := r.Snapshot()
	require.Len(t, snapshots, 1)

	snap := snapshots[0]
	require.Len(t, snap.Histogram, 8, "histogram should have 8 buckets")

	// Verify total across all buckets matches sample count
	var total int64
	for _, c := range snap.Histogram {
		total += c
	}
	assert.Equal(t, int64(4), total)

	// Verify specific buckets
	assert.Equal(t, int64(1), snap.Histogram[0], "bucket 0: < 1ms")
	assert.Equal(t, int64(1), snap.Histogram[1], "bucket 1: 1-5ms")
	assert.Equal(t, int64(1), snap.Histogram[3], "bucket 3: 10-50ms")
	assert.Equal(t, int64(1), snap.Histogram[7], "bucket 7: >= 1s")
}

func TestHistogramBucketsMs(t *testing.T) {
	t.Parallel()

	buckets := HistogramBucketsMs()
	assert.Equal(t, []float64{0, 1, 5, 10, 50, 100, 500, 1000}, buckets)
	assert.Len(t, buckets, len(histogramBoundariesNs)+1)
}

func TestMetricsRecorderIdleMethodReportsZero(t *testing.T) {
	t.Parallel()

	r := NewMetricsRecorder()

	// Record some RPCs to populate the ring buffer
	for i := 0; i < 10; i++ {
		r.Record("/test/Method", 5*time.Millisecond, nil)
	}

	// First snapshot should report non-zero latencies
	snap1 := r.Snapshot()
	require.Len(t, snap1, 1)
	assert.Equal(t, int64(10), snap1[0].Count)
	assert.Greater(t, snap1[0].P50Ms, 0.0, "first snapshot should have non-zero p50")
	assert.Greater(t, snap1[0].P95Ms, 0.0, "first snapshot should have non-zero p95")
	assert.NotNil(t, snap1[0].Histogram, "first snapshot should have histogram")

	// Second snapshot without any new RPCs should report zero latencies
	snap2 := r.Snapshot()
	require.Len(t, snap2, 1)
	assert.Equal(t, int64(10), snap2[0].Count, "cumulative count should be preserved")
	assert.Equal(t, 0.0, snap2[0].P50Ms, "idle snapshot should have zero p50")
	assert.Equal(t, 0.0, snap2[0].P95Ms, "idle snapshot should have zero p95")
	assert.Equal(t, 0.0, snap2[0].P99Ms, "idle snapshot should have zero p99")
	assert.Equal(t, 0.0, snap2[0].AvgMs, "idle snapshot should have zero avg")
	assert.Nil(t, snap2[0].Histogram, "idle snapshot should have nil histogram")

	// Record more RPCs and verify latencies come back
	for i := 0; i < 5; i++ {
		r.Record("/test/Method", 10*time.Millisecond, nil)
	}

	snap3 := r.Snapshot()
	require.Len(t, snap3, 1)
	assert.Equal(t, int64(15), snap3[0].Count, "count should include all RPCs")
	assert.Greater(t, snap3[0].P50Ms, 0.0, "resumed snapshot should have non-zero p50")
	assert.NotNil(t, snap3[0].Histogram, "resumed snapshot should have histogram")
}

func TestSeed_RestoresCounters(t *testing.T) {
	t.Parallel()

	r := NewMetricsRecorder()
	r.Seed([]MethodSnapshot{{
		Method:     "/etcdserverpb.KV/Range",
		Count:      1000,
		ErrorCount: 5,
	}})

	snap := r.Snapshot()
	require.Len(t, snap, 1)
	assert.Equal(t, "/etcdserverpb.KV/Range", snap[0].Method)
	assert.Equal(t, int64(1000), snap[0].Count)
	assert.Equal(t, int64(5), snap[0].ErrorCount)
	// Latency stats must be zero because no ring data was restored and
	// lastSnapshotCount == Count means Snapshot sees zero new samples.
	assert.Equal(t, 0.0, snap[0].P50Ms)
	assert.Equal(t, 0.0, snap[0].P95Ms)
	assert.Equal(t, 0.0, snap[0].P99Ms)
	assert.Empty(t, snap[0].Histogram)

	// A second Snapshot() with no new traffic must not double-report counts.
	snap2 := r.Snapshot()
	require.Len(t, snap2, 1)
	assert.Equal(t, int64(1000), snap2[0].Count)
	assert.Equal(t, int64(5), snap2[0].ErrorCount)
}

func TestSeed_DoesNotPopulateRingBuffer(t *testing.T) {
	t.Parallel()

	r := NewMetricsRecorder()
	r.Seed([]MethodSnapshot{{
		Method: "/m",
		Count:  500,
		// Histogram value in the seed input must be ignored — we only
		// restore counters, not the ring buffer.
		Histogram: []int64{1, 2, 3, 4, 5, 6, 7, 8},
	}})

	snap := r.Snapshot()
	require.Len(t, snap, 1)
	assert.Empty(t, snap[0].Histogram, "ring buffer should be empty after Seed")
	assert.Equal(t, 0.0, snap[0].P50Ms)
}

func TestSeed_RoundtripsErrorsByCode(t *testing.T) {
	t.Parallel()

	r := NewMetricsRecorder()
	r.Seed([]MethodSnapshot{{
		Method: "/m",
		Count:  10,
		ErrorsByCode: map[string]int64{
			"NotFound":    7,
			"Unavailable": 3,
			"MadeUpCode":  99, // unknown name must be silently dropped
		},
	}})

	snap := r.Snapshot()
	require.Len(t, snap, 1)
	require.NotNil(t, snap[0].ErrorsByCode)
	assert.Equal(t, int64(7), snap[0].ErrorsByCode["NotFound"])
	assert.Equal(t, int64(3), snap[0].ErrorsByCode["Unavailable"])
	_, hasUnknown := snap[0].ErrorsByCode["MadeUpCode"]
	assert.False(t, hasUnknown, "unknown code names must be dropped")
}

func TestSeed_RecordAfterSeedIncrementsFromSeedValue(t *testing.T) {
	t.Parallel()

	r := NewMetricsRecorder()
	r.Seed([]MethodSnapshot{{
		Method: "/m",
		Count:  100,
	}})

	// One fresh RPC after restart.
	r.Record("/m", 5*time.Millisecond, nil)

	snap := r.Snapshot()
	require.Len(t, snap, 1)
	// Critical: counts continue from the seed value, not from zero.
	assert.Equal(t, int64(101), snap[0].Count)
	// And the single new sample populates the ring so percentiles are non-zero.
	assert.Greater(t, snap[0].P50Ms, 0.0)
	assert.NotEmpty(t, snap[0].Histogram)
}
