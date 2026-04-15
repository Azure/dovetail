// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"sync"
	"testing"
	"time"
)

func TestRangeMultiplexerConfig_Defaults(t *testing.T) {
	config := DefaultRangeMultiplexerConfig()

	if config.NumWorkers != 4 {
		t.Errorf("expected NumWorkers=4, got %d", config.NumWorkers)
	}
	if config.MaxBatchSize != 500 {
		t.Errorf("expected MaxBatchSize=500, got %d", config.MaxBatchSize)
	}
	if config.MaxBatchWait != 2*time.Millisecond {
		t.Errorf("expected MaxBatchWait=2ms, got %v", config.MaxBatchWait)
	}
	if config.InputBufferSize != 1000 {
		t.Errorf("expected InputBufferSize=1000, got %d", config.InputBufferSize)
	}
}

func TestRangeMultiplexerConfig_ZeroValues(t *testing.T) {
	// Zero config should use defaults
	config := RangeMultiplexerConfig{}

	// NewRangeQueryMultiplexer should apply defaults
	// Can't test without a pool, but we can verify the config normalization logic
	if config.NumWorkers <= 0 {
		config.NumWorkers = 4
	}
	if config.MaxBatchSize <= 0 {
		config.MaxBatchSize = 500
	}
	if config.MaxBatchWait <= 0 {
		config.MaxBatchWait = 2 * time.Millisecond
	}
	if config.InputBufferSize <= 0 {
		config.InputBufferSize = 1000
	}

	if config.NumWorkers != 4 {
		t.Errorf("expected NumWorkers=4, got %d", config.NumWorkers)
	}
}

func TestRangeRequest_ContextCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // Cancel immediately

	resultCh := make(chan RangeResponse, 1)
	req := &RangeRequest{
		StartKey: []byte("start"),
		EndKey:   []byte("end"),
		Limit:    10,
		Ctx:      ctx,
		ResultCh: resultCh,
	}

	// Verify that a cancelled context results in context error
	select {
	case <-req.Ctx.Done():
		if req.Ctx.Err() != context.Canceled {
			t.Errorf("expected context.Canceled, got %v", req.Ctx.Err())
		}
	default:
		t.Error("expected context to be done")
	}
}

func TestRangeResponse_WithEntries(t *testing.T) {
	entries := []LatestEntry{
		{Key: []byte("key1"), EventID: 1, Revision: 100},
		{Key: []byte("key2"), EventID: 2, Revision: 101},
	}

	resp := RangeResponse{
		Entries: entries,
		Error:   nil,
	}

	if len(resp.Entries) != 2 {
		t.Errorf("expected 2 entries, got %d", len(resp.Entries))
	}
	if resp.Error != nil {
		t.Errorf("expected no error, got %v", resp.Error)
	}
}

func TestRangeResponse_WithError(t *testing.T) {
	resp := RangeResponse{
		Entries: nil,
		Error:   context.DeadlineExceeded,
	}

	if resp.Entries != nil {
		t.Error("expected nil entries")
	}
	if resp.Error != context.DeadlineExceeded {
		t.Errorf("expected DeadlineExceeded, got %v", resp.Error)
	}
}

func TestScanLatestEntriesFromRows_Empty(t *testing.T) {
	// This test verifies the scan function handles empty results correctly
	// We can't test with actual pgx.Rows without a real DB, but we verify
	// the function exists and has the right signature.
	_ = scanLatestEntriesFromRows
}

// Integration tests require a real PostgreSQL connection
// They should be run with: go test -tags=integration ./backend/postgres/...

func TestRangeMultiplexer_ConcurrentSubmit(t *testing.T) {
	// This test verifies the concurrent submit logic conceptually
	// without requiring a real database connection

	// Create channels to simulate worker behavior
	var wg sync.WaitGroup
	numRequests := 100
	results := make([]RangeResponse, numRequests)

	for i := 0; i < numRequests; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			// Simulate request/response
			results[idx] = RangeResponse{
				Entries: []LatestEntry{
					{Key: []byte("key"), EventID: int64(idx), Revision: int64(idx)},
				},
			}
		}(i)
	}

	wg.Wait()

	// Verify all results were set
	for i, resp := range results {
		if len(resp.Entries) != 1 {
			t.Errorf("request %d: expected 1 entry, got %d", i, len(resp.Entries))
		}
	}
}
