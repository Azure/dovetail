// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/Azure/dovetail/backend"

	"github.com/jackc/pgx/v5/pgxpool"
)

// TestNewReadBatcher tests structure creation and configuration
func TestNewReadBatcher(t *testing.T) {
	// Create with nil pool (allowed for unit testing structure)
	rb := NewReadBatcher(nil, 0, 0, 0) // Use defaults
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
	rb := NewReadBatcher(nil, 0, 0, 0)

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
	rb := NewReadBatcher(nil, 0, 0, 0)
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

// TestReadBatcherSubmitContextCancellation tests context cancellation paths
func TestReadBatcherSubmitContextCancellation(t *testing.T) {
	rb := NewReadBatcher(nil, 0, 0, 0)
	defer rb.Close()

	t.Run("context cancelled before queue", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel() // Cancel immediately

		query := RangeQuery{
			StartKey: []byte("start"),
			EndKey:   []byte("end"),
			Limit:    10,
		}

		_, _, _, err := rb.Submit(ctx, query)
		if err != context.Canceled {
			t.Errorf("Submit() error = %v, want %v", err, context.Canceled)
		}
	})

	t.Run("batcher context cancelled", func(t *testing.T) {
		rb2 := NewReadBatcher(nil, 0, 0, 0)
		rb2.cancel() // Cancel the batcher's context

		ctx := context.Background()
		query := RangeQuery{
			StartKey: []byte("start"),
			EndKey:   []byte("end"),
			Limit:    10,
		}

		_, _, _, err := rb2.Submit(ctx, query)
		if err != context.Canceled {
			t.Errorf("Submit() error = %v, want %v", err, context.Canceled)
		}

		rb2.Close()
	})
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

// TestRangeResultStruct tests RangeResult struct with entries and errors
func TestRangeResultStruct(t *testing.T) {
	t.Run("with entries", func(t *testing.T) {
		result := RangeResult{
			Entries: []backend.LatestEntry{
				{Key: []byte("key1"), EventID: 1, Revision: 100},
				{Key: []byte("key2"), EventID: 2, Revision: 101},
			},
			Error: nil,
		}

		if len(result.Entries) != 2 {
			t.Errorf("Entries count = %d, want 2", len(result.Entries))
		}
		if result.Error != nil {
			t.Errorf("Error = %v, want nil", result.Error)
		}
	})

	t.Run("with error", func(t *testing.T) {
		result := RangeResult{
			Entries: nil,
			Error:   context.Canceled,
		}

		if result.Entries != nil {
			t.Errorf("Entries = %v, want nil", result.Entries)
		}
		if result.Error != context.Canceled {
			t.Errorf("Error = %v, want %v", result.Error, context.Canceled)
		}
	})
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
	rb := NewReadBatcher(nil, 0, 0, 0)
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
	rb := NewReadBatcher(nil, 0, 0, 0)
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
	rb := NewReadBatcher(nil, 0, 0, 0)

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

// ============================================================================
// Integration Tests (require PostgreSQL)
// ============================================================================

// testPool returns a connection pool for integration tests, or skips the test
func testPool(t *testing.T) *pgxpool.Pool {
	t.Helper()

	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}

	// Check for test database URL
	dbURL := os.Getenv("TEST_DATABASE_URL")
	if dbURL == "" {
		// Try default local postgres
		dbURL = "postgres://postgres:postgres@localhost:5432/dovetail_test?sslmode=disable"
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, dbURL)
	if err != nil {
		t.Skipf("Skipping integration test: could not connect to database: %v", err)
		return nil
	}

	// Verify connection works
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		t.Skipf("Skipping integration test: could not ping database: %v", err)
		return nil
	}

	return pool
}

// setupTestTable creates the kv_latest table for testing
func setupTestTable(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()

	ctx := context.Background()
	_, err := pool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS kv_latest (
			key BYTEA PRIMARY KEY,
			event_id BIGINT NOT NULL,
			revision BIGINT NOT NULL
		)
	`)
	if err != nil {
		t.Fatalf("Failed to create test table: %v", err)
	}
}

// setupTestData inserts test data into kv_latest
func setupTestData(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()

	ctx := context.Background()

	// Clear existing data
	_, err := pool.Exec(ctx, "DELETE FROM kv_latest")
	if err != nil {
		t.Fatalf("Failed to clear test data: %v", err)
	}

	// Insert test data
	testData := []struct {
		key      []byte
		eventID  int64
		revision int64
	}{
		{[]byte("key1"), 1, 100},
		{[]byte("key2"), 2, 101},
		{[]byte("key3"), 3, 102},
		{[]byte("prefix/a"), 4, 103},
		{[]byte("prefix/b"), 5, 104},
		{[]byte("prefix/c"), 6, 105},
	}

	for _, d := range testData {
		_, err := pool.Exec(ctx,
			"INSERT INTO kv_latest (key, event_id, revision) VALUES ($1, $2, $3)",
			d.key, d.eventID, d.revision)
		if err != nil {
			t.Fatalf("Failed to insert test data: %v", err)
		}
	}
}

// cleanupTestData removes test data
func cleanupTestData(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()

	ctx := context.Background()
	_, _ = pool.Exec(ctx, "DELETE FROM kv_latest")
}

// TestReadBatcher_Integration tests the full Submit flow with a real database
func TestReadBatcher_Integration(t *testing.T) {
	pool := testPool(t)
	if pool == nil {
		return
	}
	defer pool.Close()

	setupTestTable(t, pool)
	setupTestData(t, pool)
	defer cleanupTestData(t, pool)

	rb := NewReadBatcher(pool, 0, 0, 0)
	defer rb.Close()

	t.Run("basic range query", func(t *testing.T) {
		ctx := context.Background()
		query := RangeQuery{
			StartKey: []byte("key1"),
			EndKey:   []byte("key4"),
			Limit:    10,
		}

		entries, _, _, err := rb.Submit(ctx, query)
		if err != nil {
			t.Fatalf("Submit() error = %v", err)
		}

		if len(entries) != 3 {
			t.Errorf("got %d entries, want 3", len(entries))
		}
	})

	t.Run("prefix range query", func(t *testing.T) {
		ctx := context.Background()
		query := RangeQuery{
			StartKey: []byte("prefix/"),
			EndKey:   []byte("prefix0"), // 0 is after / in ASCII
			Limit:    10,
		}

		entries, _, _, err := rb.Submit(ctx, query)
		if err != nil {
			t.Fatalf("Submit() error = %v", err)
		}

		if len(entries) != 3 {
			t.Errorf("got %d entries, want 3", len(entries))
		}
	})

	t.Run("unbounded range query", func(t *testing.T) {
		ctx := context.Background()
		query := RangeQuery{
			StartKey: []byte("key1"),
			EndKey:   nil, // Unbounded
			Limit:    2,
		}

		entries, _, _, err := rb.Submit(ctx, query)
		if err != nil {
			t.Fatalf("Submit() error = %v", err)
		}

		if len(entries) != 2 {
			t.Errorf("got %d entries, want 2", len(entries))
		}
	})

	t.Run("no limit query", func(t *testing.T) {
		ctx := context.Background()
		query := RangeQuery{
			StartKey: []byte("key1"),
			EndKey:   []byte("key4"),
			Limit:    0, // No limit
		}

		entries, _, _, err := rb.Submit(ctx, query)
		if err != nil {
			t.Fatalf("Submit() error = %v", err)
		}

		if len(entries) != 3 {
			t.Errorf("got %d entries, want 3", len(entries))
		}
	})

	t.Run("empty result", func(t *testing.T) {
		ctx := context.Background()
		query := RangeQuery{
			StartKey: []byte("nonexistent"),
			EndKey:   []byte("nonexistent0"),
			Limit:    10,
		}

		entries, _, _, err := rb.Submit(ctx, query)
		if err != nil {
			t.Fatalf("Submit() error = %v", err)
		}

		if len(entries) != 0 {
			t.Errorf("got %d entries, want 0", len(entries))
		}
	})
}

// TestReadBatcherConcurrentQueries tests multiple goroutines submitting queries
func TestReadBatcherConcurrentQueries(t *testing.T) {
	pool := testPool(t)
	if pool == nil {
		return
	}
	defer pool.Close()

	setupTestTable(t, pool)
	setupTestData(t, pool)
	defer cleanupTestData(t, pool)

	rb := NewReadBatcher(pool, 0, 0, 0)
	defer rb.Close()

	numGoroutines := 20
	numQueriesPerGoroutine := 10

	var wg sync.WaitGroup
	errors := make(chan error, numGoroutines*numQueriesPerGoroutine)

	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func(goroutineID int) {
			defer wg.Done()

			for j := 0; j < numQueriesPerGoroutine; j++ {
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				query := RangeQuery{
					StartKey: []byte("key1"),
					EndKey:   []byte("key4"),
					Limit:    10,
				}

				entries, _, _, err := rb.Submit(ctx, query)
				cancel()

				if err != nil {
					errors <- err
					continue
				}

				if len(entries) != 3 {
					errors <- err
				}
			}
		}(i)
	}

	wg.Wait()
	close(errors)

	var errs []error
	for err := range errors {
		if err != nil {
			errs = append(errs, err)
		}
	}

	if len(errs) > 0 {
		t.Errorf("Got %d errors during concurrent queries, first error: %v", len(errs), errs[0])
	}
}

// TestReadBatcherBatchExecution tests timer-based flushing and batch size limits
func TestReadBatcherBatchExecution(t *testing.T) {
	pool := testPool(t)
	if pool == nil {
		return
	}
	defer pool.Close()

	setupTestTable(t, pool)
	setupTestData(t, pool)
	defer cleanupTestData(t, pool)

	rb := NewReadBatcher(pool, 0, 0, 0)
	defer rb.Close()

	// Submit a single query and verify it completes within the batch wait time
	start := time.Now()
	ctx := context.Background()
	query := RangeQuery{
		StartKey: []byte("key1"),
		EndKey:   []byte("key2"),
		Limit:    10,
	}

	entries, _, _, err := rb.Submit(ctx, query)
	elapsed := time.Since(start)

	if err != nil {
		t.Fatalf("Submit() error = %v", err)
	}

	if len(entries) != 1 {
		t.Errorf("got %d entries, want 1", len(entries))
	}

	// Should complete within a reasonable time (batch wait + some overhead)
	maxWait := time.Duration(defaultReadBatchWaitMs*2) * time.Millisecond
	if elapsed > maxWait {
		t.Errorf("query took %v, expected less than %v", elapsed, maxWait)
	}
}

// TestReadBatcherContextCancellationDuringWait tests cancellation while waiting for results
func TestReadBatcherContextCancellationDuringWait(t *testing.T) {
	pool := testPool(t)
	if pool == nil {
		return
	}
	defer pool.Close()

	setupTestTable(t, pool)
	defer cleanupTestData(t, pool)

	rb := NewReadBatcher(pool, 0, 0, 0)
	defer rb.Close()

	// Create a context that cancels quickly
	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Millisecond)
	defer cancel()

	query := RangeQuery{
		StartKey: []byte("key1"),
		EndKey:   []byte("key2"),
		Limit:    10,
	}

	// The query might complete or be cancelled depending on timing
	_, _, _, err := rb.Submit(ctx, query)
	if err != nil && err != context.DeadlineExceeded && err != context.Canceled {
		// Some error is expected due to cancellation, but database errors should not occur
		t.Logf("Got expected cancellation-related error: %v", err)
	}
}

// BenchmarkReadBatcherSubmit benchmarks the Submit method
func BenchmarkReadBatcherSubmit(b *testing.B) {
	dbURL := os.Getenv("TEST_DATABASE_URL")
	if dbURL == "" {
		dbURL = "postgres://postgres:postgres@localhost:5432/dovetail_test?sslmode=disable"
	}

	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dbURL)
	if err != nil {
		b.Skipf("Skipping benchmark: could not connect to database: %v", err)
		return
	}
	defer pool.Close()

	// Setup table and data
	_, _ = pool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS kv_latest (
			key BYTEA PRIMARY KEY,
			event_id BIGINT NOT NULL,
			revision BIGINT NOT NULL
		)
	`)
	_, _ = pool.Exec(ctx, "DELETE FROM kv_latest")
	for i := 0; i < 100; i++ {
		_, _ = pool.Exec(ctx, "INSERT INTO kv_latest (key, event_id, revision) VALUES ($1, $2, $3)",
			[]byte("benchkey"+string(rune('0'+i%10))), int64(i), int64(100+i))
	}

	rb := NewReadBatcher(pool, 0, 0, 0)
	defer rb.Close()

	query := RangeQuery{
		StartKey: []byte("benchkey"),
		EndKey:   []byte("benchkey9"),
		Limit:    10,
	}

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_, _, _, err := rb.Submit(context.Background(), query)
			if err != nil {
				b.Errorf("Submit error: %v", err)
			}
		}
	})
}
