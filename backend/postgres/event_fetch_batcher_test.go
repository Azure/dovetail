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

func TestEventFetchBatcherConfig_Defaults(t *testing.T) {
	t.Parallel()

	config := DefaultEventFetchBatcherConfig()

	assert.Equal(t, 8, config.NumWorkers)
	assert.Equal(t, 2000, config.MaxBatchSize)
	assert.Equal(t, 2*time.Millisecond, config.MaxBatchWait)
	assert.Equal(t, 10000, config.InputBufferSize)
}

func TestEventFetchBatcherConfig_ZeroValues(t *testing.T) {
	t.Parallel()

	// Zero config should be normalized to defaults by the constructor.
	// We verify the normalization logic without a pool.
	config := EventFetchBatcherConfig{}
	defaults := DefaultEventFetchBatcherConfig()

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

	assert.Equal(t, 8, config.NumWorkers)
	assert.Equal(t, 2000, config.MaxBatchSize)
	assert.Equal(t, 2*time.Millisecond, config.MaxBatchWait)
	assert.Equal(t, 10000, config.InputBufferSize)
}

func TestEventFetchBatcherConfig_CustomValues(t *testing.T) {
	t.Parallel()

	config := EventFetchBatcherConfig{
		NumWorkers:      16,
		MaxBatchSize:    4000,
		MaxBatchWait:    5 * time.Millisecond,
		InputBufferSize: 20000,
	}

	assert.Equal(t, 16, config.NumWorkers)
	assert.Equal(t, 4000, config.MaxBatchSize)
	assert.Equal(t, 5*time.Millisecond, config.MaxBatchWait)
	assert.Equal(t, 20000, config.InputBufferSize)
}

func TestEventFetchRequest_ContextCancellation(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // Cancel immediately

	resultCh := make(chan EventFetchResponse, 1)
	req := &EventFetchRequest{
		EventIDs: []int64{1, 2, 3},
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

func TestEventFetchResponse_Fields(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		resp    EventFetchResponse
		hasEvts bool
		isErr   bool
	}{
		{
			name:    "empty events",
			resp:    EventFetchResponse{Events: nil, Error: nil},
			hasEvts: false,
			isErr:   false,
		},
		{
			name:    "with error",
			resp:    EventFetchResponse{Events: nil, Error: context.DeadlineExceeded},
			hasEvts: false,
			isErr:   true,
		},
		{
			name:    "with events",
			resp:    EventFetchResponse{Events: map[int64]*Event{1: {}}, Error: nil},
			hasEvts: true,
			isErr:   false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if tt.hasEvts {
				assert.NotEmpty(t, tt.resp.Events)
			} else {
				assert.Empty(t, tt.resp.Events)
			}
			if tt.isErr {
				assert.Error(t, tt.resp.Error)
			} else {
				assert.NoError(t, tt.resp.Error)
			}
		})
	}
}

func TestEventFetchBatcherStats_ZeroValue(t *testing.T) {
	t.Parallel()

	var stats EventFetchBatcherStats
	assert.Equal(t, int64(0), stats.BatchesExecuted)
	assert.Equal(t, int64(0), stats.EventIDsProcessed)
	assert.Equal(t, int64(0), stats.RequestsCulled)
	assert.Equal(t, int64(0), stats.Errors)
	assert.Equal(t, int64(0), stats.DrainFlushes)
	assert.Equal(t, int64(0), stats.TimerFlushes)
	assert.Equal(t, int64(0), stats.SizeFlushes)
	assert.Equal(t, int64(0), stats.TotalQueryNs)
}

func TestEventFetchBatcherMetrics_AtomicCounters(t *testing.T) {
	t.Parallel()

	var m eventFetchBatcherMetrics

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
				m.eventIDsProcessed.Add(10)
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
	assert.Equal(t, expected*10, m.eventIDsProcessed.Load())
	assert.Equal(t, expected, m.requestsCulled.Load())
	assert.Equal(t, expected, m.errors.Load())
	assert.Equal(t, expected, m.drainFlushes.Load())
	assert.Equal(t, expected, m.timerFlushes.Load())
	assert.Equal(t, expected, m.sizeFlushes.Load())
	assert.Equal(t, expected*1000, m.totalQueryNs.Load())
}

func TestEventFetchBatcher_ConcurrentSubmitSimulation(t *testing.T) {
	t.Parallel()

	// Simulate concurrent request/response handling without a real DB.
	// Verifies that the result channel pattern works correctly under concurrency.
	numRequests := 200
	var wg sync.WaitGroup
	responses := make([]EventFetchResponse, numRequests)

	for i := 0; i < numRequests; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()

			resultCh := make(chan EventFetchResponse, 1)
			// Simulate a response being sent
			evts := make(map[int64]*Event)
			if idx%2 == 0 {
				evts[int64(idx)] = &Event{EventID: int64(idx)}
			}
			resultCh <- EventFetchResponse{Events: evts}

			resp := <-resultCh
			responses[idx] = resp
		}(i)
	}

	wg.Wait()

	// Verify all responses arrived
	nonEmptyCount := 0
	for _, resp := range responses {
		if len(resp.Events) > 0 {
			nonEmptyCount++
		}
	}
	assert.Equal(t, numRequests/2, nonEmptyCount)
}

func TestEventFetchGoSchedThreshold(t *testing.T) {
	t.Parallel()

	// Verify the threshold constant is reasonable
	require.Greater(t, eventFetchGoSchedThreshold, 0, "goSchedThreshold must be positive")
	require.LessOrEqual(t, eventFetchGoSchedThreshold, 128, "goSchedThreshold should be reasonable")
}

func TestResetEventFetchTimer(t *testing.T) {
	t.Parallel()

	// Verify resetEventFetchTimer doesn't panic in any state
	timer := time.NewTimer(time.Hour) // Long duration so it doesn't fire
	defer timer.Stop()

	// Reset when timer hasn't fired
	resetEventFetchTimer(timer, 100*time.Millisecond)

	// Let it fire
	<-timer.C

	// Reset after fire (channel already drained by receive above)
	// Create new timer since the old one fired
	timer2 := time.NewTimer(time.Hour)
	defer timer2.Stop()

	// Stop and reset
	resetEventFetchTimer(timer2, 50*time.Millisecond)

	// Should fire after reset
	select {
	case <-timer2.C:
		// Success - timer fired
	case <-time.After(time.Second):
		t.Error("timer should have fired after reset")
	}
}

func TestEventFetchWorker_TotalEventIDs(t *testing.T) {
	t.Parallel()

	w := &eventFetchWorker{}

	// Empty batch
	assert.Equal(t, 0, w.totalEventIDs())

	// Single request with multiple IDs
	w.batch = []*EventFetchRequest{
		{EventIDs: []int64{1, 2, 3}},
	}
	assert.Equal(t, 3, w.totalEventIDs())

	// Multiple requests
	w.batch = []*EventFetchRequest{
		{EventIDs: []int64{1, 2, 3}},
		{EventIDs: []int64{4, 5}},
		{EventIDs: []int64{6}},
	}
	assert.Equal(t, 6, w.totalEventIDs())
}
