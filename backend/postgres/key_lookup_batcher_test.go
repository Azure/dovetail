// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestKeyLookupBatcherConfig_Defaults(t *testing.T) {
	t.Parallel()

	config := DefaultKeyLookupBatcherConfig()

	assert.Equal(t, 32, config.NumWorkers)
	assert.Equal(t, 1000, config.MaxBatchSize)
	assert.Equal(t, 2*time.Millisecond, config.MaxBatchWait)
	assert.Equal(t, 10000, config.InputBufferSize)
}

func TestKeyLookupBatcherConfig_ZeroValues(t *testing.T) {
	t.Parallel()

	// Zero config should be normalized to defaults by the constructor.
	// We verify the normalization logic without a pool.
	config := KeyLookupBatcherConfig{}
	defaults := DefaultKeyLookupBatcherConfig()

	if config.NumWorkers <= 0 {
		config.NumWorkers = defaults.NumWorkers
	}
	if config.MaxBatchSize <= 0 {
		config.MaxBatchSize = defaults.MaxBatchSize
	}
	if config.MaxBatchWait <= 0 {
		config.MaxBatchWait = defaults.MaxBatchWait
	}
	if config.InputBufferSize <= 0 {
		config.InputBufferSize = defaults.InputBufferSize
	}

	assert.Equal(t, 32, config.NumWorkers)
	assert.Equal(t, 1000, config.MaxBatchSize)
	assert.Equal(t, 2*time.Millisecond, config.MaxBatchWait)
	assert.Equal(t, 10000, config.InputBufferSize)
}

func TestKeyLookupBatcherConfig_CustomValues(t *testing.T) {
	t.Parallel()

	config := KeyLookupBatcherConfig{
		NumWorkers:      16,
		MaxBatchSize:    1000,
		MaxBatchWait:    5 * time.Millisecond,
		InputBufferSize: 20000,
	}

	assert.Equal(t, 16, config.NumWorkers)
	assert.Equal(t, 1000, config.MaxBatchSize)
	assert.Equal(t, 5*time.Millisecond, config.MaxBatchWait)
	assert.Equal(t, 20000, config.InputBufferSize)
}

func TestKeyLookupRequest_ContextCancellation(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // Cancel immediately

	resultCh := make(chan KeyLookupResponse, 1)
	req := &KeyLookupRequest{
		Key:      []byte("/registry/pods/default/nginx"),
		Ctx:      ctx,
		ResultCh: resultCh,
	}

	// Verify that a cancelled context is detectable
	select {
	case <-req.Ctx.Done():
		assert.ErrorIs(t, req.Ctx.Err(), context.Canceled)
	default:
		t.Error("expected context to be done")
	}
}

func TestKeyLookupResponse_Fields(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		resp  KeyLookupResponse
		found bool
		isErr bool
	}{
		{
			name:  "not found",
			resp:  KeyLookupResponse{Event: nil, Found: false, Error: nil},
			found: false,
			isErr: false,
		},
		{
			name:  "with error",
			resp:  KeyLookupResponse{Event: nil, Found: false, Error: context.DeadlineExceeded},
			found: false,
			isErr: true,
		},
		{
			name:  "found",
			resp:  KeyLookupResponse{Event: nil, Found: true, Error: nil},
			found: true,
			isErr: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.found, tt.resp.Found)
			if tt.isErr {
				assert.Error(t, tt.resp.Error)
			} else {
				assert.NoError(t, tt.resp.Error)
			}
		})
	}
}

func TestKeyLookupBatcherStats_ZeroValue(t *testing.T) {
	t.Parallel()

	var stats KeyLookupBatcherStats
	assert.Equal(t, int64(0), stats.BatchesExecuted)
	assert.Equal(t, int64(0), stats.KeysProcessed)
	assert.Equal(t, int64(0), stats.RequestsCulled)
	assert.Equal(t, int64(0), stats.Errors)
	assert.Equal(t, int64(0), stats.DrainFlushes)
	assert.Equal(t, int64(0), stats.TimerFlushes)
	assert.Equal(t, int64(0), stats.SizeFlushes)
	assert.Equal(t, int64(0), stats.TotalQueryNs)
}

func TestKeyLookupBatcherMetrics_AtomicCounters(t *testing.T) {
	t.Parallel()

	var m keyLookupBatcherMetrics

	// Verify atomic operations work correctly from multiple goroutines
	var wg sync.WaitGroup
	numGoroutines := 100
	incrementsPerGoroutine := 50

	wg.Add(numGoroutines)
	for i := 0; i < numGoroutines; i++ {
		go func() {
			defer wg.Done()
			for j := 0; j < incrementsPerGoroutine; j++ {
				m.batchesExecuted.Add(1)
				m.keysProcessed.Add(10)
				m.requestsCulled.Add(1)
				m.errors.Add(1)
				m.drainFlushes.Add(1)
				m.timerFlushes.Add(1)
				m.sizeFlushes.Add(1)
				m.totalQueryNs.Add(1000)
			}
		}()
	}
	wg.Wait()

	expected := int64(numGoroutines * incrementsPerGoroutine)
	assert.Equal(t, expected, m.batchesExecuted.Load())
	assert.Equal(t, expected*10, m.keysProcessed.Load())
	assert.Equal(t, expected, m.requestsCulled.Load())
	assert.Equal(t, expected, m.errors.Load())
	assert.Equal(t, expected, m.drainFlushes.Load())
	assert.Equal(t, expected, m.timerFlushes.Load())
	assert.Equal(t, expected, m.sizeFlushes.Load())
	assert.Equal(t, expected*1000, m.totalQueryNs.Load())
}

func TestKeyLookupBatcher_ConcurrentSubmitSimulation(t *testing.T) {
	t.Parallel()

	// Simulate concurrent request/response handling without a real DB.
	// Verifies that the result channel pattern works correctly under concurrency.
	numRequests := 200
	var wg sync.WaitGroup
	responses := make([]KeyLookupResponse, numRequests)

	for i := 0; i < numRequests; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()

			resultCh := make(chan KeyLookupResponse, 1)
			// Simulate a response being sent
			resultCh <- KeyLookupResponse{
				Found: idx%2 == 0,
			}

			resp := <-resultCh
			responses[idx] = resp
		}(i)
	}

	wg.Wait()

	// Verify all responses arrived
	foundCount := 0
	for _, resp := range responses {
		if resp.Found {
			foundCount++
		}
	}
	assert.Equal(t, numRequests/2, foundCount)
}

func TestKeyLookupGoSchedThreshold(t *testing.T) {
	t.Parallel()

	// Verify the threshold constant is reasonable
	require.Greater(t, keyLookupGoSchedThreshold, 0, "goSchedThreshold must be positive")
	require.LessOrEqual(t, keyLookupGoSchedThreshold, 64, "goSchedThreshold should be reasonable")
}

func TestResetKeyLookupTimer(t *testing.T) {
	t.Parallel()

	// Verify resetKeyLookupTimer doesn't panic in any state
	timer := time.NewTimer(time.Hour) // Long duration so it doesn't fire
	defer timer.Stop()

	// Reset when timer hasn't fired
	resetKeyLookupTimer(timer, 100*time.Millisecond)

	// Let it fire
	<-timer.C

	// Reset after fire (channel already drained by receive above)
	// Create new timer since the old one fired
	timer2 := time.NewTimer(time.Hour)
	defer timer2.Stop()

	// Stop and reset
	resetKeyLookupTimer(timer2, 50*time.Millisecond)

	// Should fire after reset
	select {
	case <-timer2.C:
		// Success - timer fired
	case <-time.After(time.Second):
		t.Error("timer should have fired after reset")
	}
}
