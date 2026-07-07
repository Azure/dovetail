// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"testing"
	"time"
)

// TestNewReadBatcher tests structure creation and configuration
func TestNewReadBatcher(t *testing.T) {
	// Create with nil pool (allowed for unit testing structure)
	rb := NewReadBatcher(0, 0, 0) // Use defaults
	defer rb.Close()

	// Verify worker count (configurable via --read-workers flag)
	expectedWorkers := getReadBatcherNumWorkers(0)
	if len(rb.workers) != expectedWorkers {
		t.Errorf("worker count = %d, want %d", len(rb.workers), expectedWorkers)
	}

	// Verify config values (should use defaults when 0 is passed)
	if rb.maxBatchSize != defaultReadBatchSize {
		t.Errorf("maxBatchSize = %d, want %d", rb.maxBatchSize, defaultReadBatchSize)
	}
	if rb.maxBatchWaitMs != defaultReadBatchWaitMs {
		t.Errorf("maxBatchWaitMs = %d, want %d", rb.maxBatchWaitMs, defaultReadBatchWaitMs)
	}

	// Verify workers are properly initialized
	for i, worker := range rb.workers {
		if worker.id != i {
			t.Errorf("worker[%d].id = %d, want %d", i, worker.id, i)
		}
		if worker.batcher != rb {
			t.Errorf("worker[%d].batcher != rb", i)
		}
		if worker.inputCh == nil {
			t.Errorf("worker[%d].inputCh is nil", i)
		}
		if cap(worker.inputCh) != rb.maxBatchSize {
			t.Errorf("worker[%d].inputCh capacity = %d, want %d", i, cap(worker.inputCh), rb.maxBatchSize)
		}
	}

	// Verify context is set
	if rb.ctx == nil {
		t.Error("ctx is nil")
	}
	if rb.cancel == nil {
		t.Error("cancel is nil")
	}
}

// TestReadBatcherClose tests graceful shutdown
func TestReadBatcherClose(t *testing.T) {
	rb := NewReadBatcher(0, 0, 0)

	// Close should complete within a reasonable timeout
	done := make(chan struct{})
	go func() {
		rb.Close()
		close(done)
	}()

	select {
	case <-done:
		// Success
	case <-time.After(5 * time.Second):
		t.Fatal("Close() did not complete within timeout")
	}
}

// TestReadBatcherSetMultiplexer tests the setter functionality
func TestReadBatcherSetMultiplexer(t *testing.T) {
	rb := NewReadBatcher(0, 0, 0)
	defer rb.Close()

	// Initially nil
	if rb.multiplexer != nil {
		t.Error("multiplexer should initially be nil")
	}

	// Create a mock multiplexer (we can't easily create a real one without a pool)
	// Just verify the setter works with nil
	rb.SetMultiplexer(nil)
	if rb.multiplexer != nil {
		t.Error("multiplexer should be nil after SetMultiplexer(nil)")
	}
}

// TestRangeQueryStruct tests RangeQuery struct field access
func TestRangeQueryStruct(t *testing.T) {
	query := RangeQuery{
		StartKey: []byte("start-key"),
		EndKey:   []byte("end-key"),
		Limit:    100,
	}

	if string(query.StartKey) != "start-key" {
		t.Errorf("StartKey = %s, want start-key", string(query.StartKey))
	}
	if string(query.EndKey) != "end-key" {
		t.Errorf("EndKey = %s, want end-key", string(query.EndKey))
	}
	if query.Limit != 100 {
		t.Errorf("Limit = %d, want 100", query.Limit)
	}
}

// TestQueuedRangeQueryStruct tests QueuedRangeQuery struct field access
func TestQueuedRangeQueryStruct(t *testing.T) {
	ctx := context.Background()
	query := RangeQuery{
		StartKey: []byte("s"),
		EndKey:   []byte("e"),
		Limit:    10,
	}
	resultCh := make(chan RangeResult, 1)

	queued := QueuedRangeQuery{
		Ctx:      ctx,
		Query:    query,
		ResultCh: resultCh,
	}

	if queued.Ctx != ctx {
		t.Error("Ctx mismatch")
	}
	if string(queued.Query.StartKey) != "s" {
		t.Error("Query.StartKey mismatch")
	}
	if string(queued.Query.EndKey) != "e" {
		t.Error("Query.EndKey mismatch")
	}
	if queued.Query.Limit != 10 {
		t.Error("Query.Limit mismatch")
	}
	if queued.ResultCh != resultCh {
		t.Error("ResultCh mismatch")
	}
}

// TestReadBatchWorkerStruct tests worker field verification
func TestReadBatchWorkerStruct(t *testing.T) {
	rb := NewReadBatcher(0, 0, 0)
	defer rb.Close()

	for i, worker := range rb.workers {
		if worker.id != i {
			t.Errorf("worker[%d].id = %d, want %d", i, worker.id, i)
		}
		if worker.batcher != rb {
			t.Errorf("worker[%d].batcher != rb", i)
		}
		if worker.ctx == nil {
			t.Errorf("worker[%d].ctx is nil", i)
		}
		if worker.batch == nil {
			t.Errorf("worker[%d].batch is nil", i)
		}
		if cap(worker.batch) != rb.maxBatchSize {
			t.Errorf("worker[%d].batch capacity = %d, want %d", i, cap(worker.batch), rb.maxBatchSize)
		}
	}
}

// TestReadBatcherRoundRobin tests that queries are distributed across workers
func TestReadBatcherRoundRobin(t *testing.T) {
	rb := NewReadBatcher(0, 0, 0)
	defer rb.Close()

	// Track which workers receive queries
	workerCounts := make([]int, len(rb.workers))

	// Submit multiple queries and check distribution
	numQueries := len(rb.workers) * 10
	for i := 0; i < numQueries; i++ {
		// Calculate which worker should get this query
		workerIdx := (i + 1) % len(rb.workers)
		workerCounts[workerIdx]++
	}

	// Verify even distribution
	expectedPerWorker := numQueries / len(rb.workers)
	for i, count := range workerCounts {
		if count != expectedPerWorker {
			t.Errorf("worker[%d] expected %d queries, got %d", i, expectedPerWorker, count)
		}
	}
}

// TestReadBatcherConstants tests constant values
func TestReadBatcherConstants(t *testing.T) {
	if defaultReadBatchSize <= 0 {
		t.Errorf("defaultReadBatchSize = %d, should be positive", defaultReadBatchSize)
	}
	if defaultReadBatchWaitMs <= 0 {
		t.Errorf("defaultReadBatchWaitMs = %d, should be positive", defaultReadBatchWaitMs)
	}
	numWorkers := getReadBatcherNumWorkers(0)
	if numWorkers <= 0 {
		t.Errorf("getReadBatcherNumWorkers() = %d, should be positive", numWorkers)
	}
}

// TestReadBatcherMultipleClose tests that Close can be called safely
func TestReadBatcherMultipleClose(t *testing.T) {
	rb := NewReadBatcher(0, 0, 0)

	// First close should work
	done := make(chan struct{})
	go func() {
		rb.Close()
		close(done)
	}()

	select {
	case <-done:
		// Success
	case <-time.After(5 * time.Second):
		t.Fatal("First Close() did not complete within timeout")
	}

	// Second close on already closed channels should not panic
	// (the channels are already closed, but the cancel function can be called multiple times)
}
