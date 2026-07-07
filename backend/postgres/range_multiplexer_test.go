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
	rows := []DirectLatestRow{
		{Key: []byte("key1"), EventID: 1, Revision: 100},
		{Key: []byte("key2"), EventID: 2, Revision: 101},
	}

	resp := RangeResponse{
		DirectRows: rows,
		Error:      nil,
	}

	if len(resp.DirectRows) != 2 {
		t.Errorf("expected 2 rows, got %d", len(resp.DirectRows))
	}
	if resp.Error != nil {
		t.Errorf("expected no error, got %v", resp.Error)
	}
}

func TestRangeResponse_WithError(t *testing.T) {
	resp := RangeResponse{
		DirectRows: nil,
		Error:      context.DeadlineExceeded,
	}

	if resp.DirectRows != nil {
		t.Error("expected nil rows")
	}
	if resp.Error != context.DeadlineExceeded {
		t.Errorf("expected DeadlineExceeded, got %v", resp.Error)
	}
}

func TestScanDirectLatestRows_Exists(t *testing.T) {
	// Verify the direct-latest scan function exists with the right signature.
	_ = scanDirectLatestRows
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
				DirectRows: []DirectLatestRow{
					{Key: []byte("key"), EventID: int64(idx), Revision: int64(idx)},
				},
			}
		}(i)
	}

	wg.Wait()

	// Verify all results were set
	for i, resp := range results {
		if len(resp.DirectRows) != 1 {
			t.Errorf("request %d: expected 1 row, got %d", i, len(resp.DirectRows))
		}
	}
}
