// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// testPool creates a connection pool for testing.
// Requires a running PostgreSQL instance.
func testPool(t *testing.T) *pgxpool.Pool {
	t.Helper()

	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}

	dsn := os.Getenv("TEST_POSTGRES_DSN")
	if dsn == "" {
		dsn = "host=127.0.0.1 port=5432 user=postgres password=postgres dbname=dovetail sslmode=disable"
	}

	pool, err := pgxpool.New(context.Background(), dsn)
	if err != nil {
		t.Skipf("Skipping test: unable to connect to PostgreSQL: %v", err)
	}

	if err := pool.Ping(context.Background()); err != nil {
		pool.Close()
		t.Skipf("Skipping test: unable to ping PostgreSQL: %v", err)
	}

	return pool
}

// cleanupSequences removes test sequences
func cleanupSequences(pool *pgxpool.Pool, prefix string) {
	ctx := context.Background()
	pool.Exec(ctx, fmt.Sprintf(`
		DO $$
		DECLARE
			seq_name TEXT;
		BEGIN
			FOR seq_name IN
				SELECT sequencename FROM pg_sequences
				WHERE sequencename LIKE '%s%%'
			LOOP
				EXECUTE 'DROP SEQUENCE IF EXISTS ' || seq_name;
			END LOOP;
		END $$
	`, prefix))
}

func TestBatchingSequencer_Basic(t *testing.T) {
	pool := testPool(t)
	defer pool.Close()

	// Clean up any existing test sequences
	cleanupSequences(pool, "dovetail_seq_")

	config := BatchingSequencerConfig{BatchSize: 10}
	seq, err := NewBatchingSequencer(pool, []byte("test-basic"), config)
	if err != nil {
		t.Fatalf("Failed to create sequencer: %v", err)
	}
	defer seq.Close()

	ctx := context.Background()

	// Allocate first value - should trigger range allocation
	val1, err := seq.Next(ctx)
	if err != nil {
		t.Fatalf("Failed to get first value: %v", err)
	}
	if val1 != 1 {
		t.Errorf("Expected first value to be 1, got %d", val1)
	}

	// Allocate more values - should come from pre-allocated range
	for i := uint64(2); i <= 10; i++ {
		val, err := seq.Next(ctx)
		if err != nil {
			t.Fatalf("Failed to get value %d: %v", i, err)
		}
		if val != i {
			t.Errorf("Expected value %d, got %d", i, val)
		}
	}

	// Next value should trigger a new range allocation
	val11, err := seq.Next(ctx)
	if err != nil {
		t.Fatalf("Failed to get 11th value: %v", err)
	}
	if val11 != 11 {
		t.Errorf("Expected 11th value to be 11, got %d", val11)
	}

	// Verify Current() returns the highest allocated value
	if seq.Current() != 11 {
		t.Errorf("Expected Current() to be 11, got %d", seq.Current())
	}
}

func TestBatchingSequencer_Concurrent(t *testing.T) {
	pool := testPool(t)
	defer pool.Close()

	cleanupSequences(pool, "dovetail_seq_")

	config := BatchingSequencerConfig{BatchSize: 100}
	seq, err := NewBatchingSequencer(pool, []byte("test-concurrent"), config)
	if err != nil {
		t.Fatalf("Failed to create sequencer: %v", err)
	}
	defer seq.Close()

	ctx := context.Background()
	numGoroutines := 10
	numAllocations := 100

	var wg sync.WaitGroup
	results := make(chan uint64, numGoroutines*numAllocations)

	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < numAllocations; j++ {
				val, err := seq.Next(ctx)
				if err != nil {
					t.Errorf("Failed to allocate: %v", err)
					return
				}
				results <- val
			}
		}()
	}

	wg.Wait()
	close(results)

	// Collect all values and verify uniqueness
	seen := make(map[uint64]bool)
	for val := range results {
		if seen[val] {
			t.Errorf("Duplicate value allocated: %d", val)
		}
		seen[val] = true
	}

	expectedCount := numGoroutines * numAllocations
	if len(seen) != expectedCount {
		t.Errorf("Expected %d unique values, got %d", expectedCount, len(seen))
	}
}

func TestBatchingSequencer_SetCurrent(t *testing.T) {
	pool := testPool(t)
	defer pool.Close()

	cleanupSequences(pool, "dovetail_seq_")

	config := BatchingSequencerConfig{BatchSize: 10}
	seq, err := NewBatchingSequencer(pool, []byte("test-setcurrent"), config)
	if err != nil {
		t.Fatalf("Failed to create sequencer: %v", err)
	}
	defer seq.Close()

	ctx := context.Background()

	// Allocate a few values
	for i := 0; i < 5; i++ {
		seq.Next(ctx)
	}

	// Simulate observing a higher revision from another node
	seq.SetCurrent(100)

	if seq.Current() != 100 {
		t.Errorf("Expected Current() to be 100 after SetCurrent, got %d", seq.Current())
	}

	// Next allocation should be > 100
	nextVal, err := seq.Next(ctx)
	if err != nil {
		t.Fatalf("Failed to allocate after SetCurrent: %v", err)
	}
	if nextVal <= 100 {
		t.Errorf("Expected next value > 100 after SetCurrent(100), got %d", nextVal)
	}
}

func TestBatchingSequencer_Close(t *testing.T) {
	pool := testPool(t)
	defer pool.Close()

	cleanupSequences(pool, "dovetail_seq_")

	config := BatchingSequencerConfig{BatchSize: 10}
	seq, err := NewBatchingSequencer(pool, []byte("test-close"), config)
	if err != nil {
		t.Fatalf("Failed to create sequencer: %v", err)
	}

	// Close the sequencer
	if err := seq.Close(); err != nil {
		t.Fatalf("Failed to close sequencer: %v", err)
	}

	// Subsequent calls should fail
	_, err = seq.Next(context.Background())
	if err == nil {
		t.Error("Expected error after Close(), got nil")
	}
}

func TestBatchingSequencer_ReducesDBCalls(t *testing.T) {
	pool := testPool(t)
	defer pool.Close()

	cleanupSequences(pool, "dovetail_seq_")

	// Use a batch size of 1000 to demonstrate DB call reduction
	batchSize := uint64(1000)
	config := BatchingSequencerConfig{BatchSize: batchSize}
	seq, err := NewBatchingSequencer(pool, []byte("test-dbcalls"), config)
	if err != nil {
		t.Fatalf("Failed to create sequencer: %v", err)
	}
	defer seq.Close()

	ctx := context.Background()

	// Allocate 5000 values
	numAllocations := 5000
	start := time.Now()
	for i := 0; i < numAllocations; i++ {
		_, err := seq.Next(ctx)
		if err != nil {
			t.Fatalf("Failed to allocate value %d: %v", i, err)
		}
	}
	elapsed := time.Since(start)

	// With batching, we should have made only ~5 DB calls (5000 / 1000)
	// instead of 5000 calls. This should be very fast.
	t.Logf("Allocated %d values in %v (batch size %d)", numAllocations, elapsed, batchSize)

	// Verify the sequencer tracks the correct current value
	if seq.Current() != uint64(numAllocations) {
		t.Errorf("Expected Current() to be %d, got %d", numAllocations, seq.Current())
	}
}

// BenchmarkBatchingSequencer measures allocation throughput
func BenchmarkBatchingSequencer(b *testing.B) {
	dsn := os.Getenv("TEST_POSTGRES_DSN")
	if dsn == "" {
		dsn = "host=127.0.0.1 port=5432 user=postgres password=postgres dbname=dovetail sslmode=disable"
	}

	pool, err := pgxpool.New(context.Background(), dsn)
	if err != nil {
		b.Skipf("Skipping benchmark: unable to connect to PostgreSQL: %v", err)
	}
	defer pool.Close()

	cleanupSequences(pool, "dovetail_seq_")

	config := BatchingSequencerConfig{BatchSize: 1000}
	seq, err := NewBatchingSequencer(pool, []byte("bench-seq"), config)
	if err != nil {
		b.Fatalf("Failed to create sequencer: %v", err)
	}
	defer seq.Close()

	ctx := context.Background()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, err := seq.Next(ctx)
		if err != nil {
			b.Fatalf("Failed to allocate: %v", err)
		}
	}
}

// BenchmarkBatchingSequencerParallel measures concurrent allocation throughput
func BenchmarkBatchingSequencerParallel(b *testing.B) {
	dsn := os.Getenv("TEST_POSTGRES_DSN")
	if dsn == "" {
		dsn = "host=127.0.0.1 port=5432 user=postgres password=postgres dbname=dovetail sslmode=disable"
	}

	pool, err := pgxpool.New(context.Background(), dsn)
	if err != nil {
		b.Skipf("Skipping benchmark: unable to connect to PostgreSQL: %v", err)
	}
	defer pool.Close()

	cleanupSequences(pool, "dovetail_seq_")

	config := BatchingSequencerConfig{BatchSize: 1000}
	seq, err := NewBatchingSequencer(pool, []byte("bench-seq-parallel"), config)
	if err != nil {
		b.Fatalf("Failed to create sequencer: %v", err)
	}
	defer seq.Close()

	ctx := context.Background()

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_, err := seq.Next(ctx)
			if err != nil {
				b.Fatalf("Failed to allocate: %v", err)
			}
		}
	})
}

// BenchmarkRegularSequencer for comparison with the non-batching sequencer
func BenchmarkRegularSequencer(b *testing.B) {
	dsn := os.Getenv("TEST_POSTGRES_DSN")
	if dsn == "" {
		dsn = "host=127.0.0.1 port=5432 user=postgres password=postgres dbname=dovetail sslmode=disable"
	}

	pool, err := pgxpool.New(context.Background(), dsn)
	if err != nil {
		b.Skipf("Skipping benchmark: unable to connect to PostgreSQL: %v", err)
	}
	defer pool.Close()

	cleanupSequences(pool, "dovetail_seq_")

	seq, err := NewSequencer(pool, []byte("bench-regular-seq"))
	if err != nil {
		b.Fatalf("Failed to create sequencer: %v", err)
	}
	defer seq.Close()

	ctx := context.Background()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, err := seq.Next(ctx)
		if err != nil {
			b.Fatalf("Failed to allocate: %v", err)
		}
	}
}
