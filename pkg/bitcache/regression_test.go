// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package bitcache

import (
	"bytes"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// =============================================================================
// Memory Regression Tests
// These tests verify allocation counts don't increase beyond expected thresholds
// =============================================================================

// TestDiskCache_Get_AllocationCount verifies Get allocations stay within bounds
func TestDiskCache_Get_AllocationCount(t *testing.T) {
	if raceEnabled {
		t.Skip("allocation counts are unreliable under the race detector")
	}
	tmpDir := t.TempDir()

	cache, err := NewDiskCache(tmpDir, ByteSliceMarshaler{})
	if err != nil {
		t.Fatalf("Failed to create cache: %v", err)
	}
	defer cache.Close()

	// Pre-populate with keys
	numKeys := 100
	for i := 0; i < numKeys; i++ {
		key := int64(i)
		value := []byte(fmt.Sprintf("value_%06d_with_data", i))
		if err := cache.Set(key, value); err != nil {
			t.Fatalf("Failed to set key: %v", err)
		}
	}

	// Force a flush to ensure data is in Pebble
	if err := cache.Sync(); err != nil {
		t.Fatalf("Failed to sync: %v", err)
	}

	// Warm up
	for i := 0; i < numKeys; i++ {
		key := int64(i)
		if _, err := cache.Get(key); err != nil {
			t.Fatalf("Failed to get key: %v", err)
		}
	}

	// Measure allocations per Get
	// Pebble Get allocates: key encoding, value copy, closer
	maxAllocsPerOp := 16

	var totalAllocs uint64
	iterations := 100

	for i := 0; i < iterations; i++ {
		keyIdx := i % numKeys
		key := int64(keyIdx)

		var memStatsBefore, memStatsAfter runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&memStatsBefore)

		_, err := cache.Get(key)
		if err != nil {
			t.Fatalf("Failed to get key: %v", err)
		}

		runtime.ReadMemStats(&memStatsAfter)
		totalAllocs += memStatsAfter.Mallocs - memStatsBefore.Mallocs
	}

	avgAllocs := float64(totalAllocs) / float64(iterations)
	if avgAllocs > float64(maxAllocsPerOp) {
		t.Errorf("DiskCache.Get allocations exceeded threshold: got %.2f, max %d per operation", avgAllocs, maxAllocsPerOp)
	}
	t.Logf("DiskCache.Get average allocations: %.2f per operation", avgAllocs)
}

// TestDiskCache_Set_AllocationCount verifies Set allocations stay within bounds
func TestDiskCache_Set_AllocationCount(t *testing.T) {
	if raceEnabled {
		t.Skip("allocation counts are unreliable under the race detector")
	}
	tmpDir := t.TempDir()

	cache, err := NewDiskCache(tmpDir, ByteSliceMarshaler{})
	if err != nil {
		t.Fatalf("Failed to create cache: %v", err)
	}
	defer cache.Close()

	value := []byte("test_value_with_realistic_data_content")

	// Pebble Set allocates: key encoding, marshal buffer, batch entry
	maxAllocsPerOp := 25

	var totalAllocs uint64
	iterations := 100

	for i := 0; i < iterations; i++ {
		key := int64(i + 1000000) // Use unique keys

		var memStatsBefore, memStatsAfter runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&memStatsBefore)

		err := cache.Set(key, value)
		if err != nil {
			t.Fatalf("Failed to set key: %v", err)
		}

		runtime.ReadMemStats(&memStatsAfter)
		totalAllocs += memStatsAfter.Mallocs - memStatsBefore.Mallocs
	}

	avgAllocs := float64(totalAllocs) / float64(iterations)
	if avgAllocs > float64(maxAllocsPerOp) {
		t.Errorf("DiskCache.Set allocations exceeded threshold: got %.2f, max %d per operation", avgAllocs, maxAllocsPerOp)
	}
	t.Logf("DiskCache.Set average allocations: %.2f per operation", avgAllocs)
}

// TestMemCache_Get_AllocationCount verifies MemCache Get allocations (cache hit path)
func TestMemCache_Get_AllocationCount(t *testing.T) {
	if raceEnabled {
		t.Skip("allocation counts are unreliable under the race detector")
	}
	tmpDir := t.TempDir()

	diskCache, err := NewDiskCache(tmpDir, ByteSliceMarshaler{})
	if err != nil {
		t.Fatalf("Failed to create disk cache: %v", err)
	}
	defer diskCache.Close()

	memCache, err := NewMemCache(diskCache, MemCacheConfig{
		MaxMemoryBytes: 100 * 1024 * 1024,
		EvictionPolicy: EvictionLRU,
		ShardCount:     64,
	})
	if err != nil {
		t.Fatalf("Failed to create mem cache: %v", err)
	}
	defer memCache.Close()

	// Pre-populate
	numKeys := 100
	for i := 0; i < numKeys; i++ {
		key := int64(i)
		value := []byte(fmt.Sprintf("value_%06d", i))
		if err := memCache.Set(key, value); err != nil {
			t.Fatalf("Failed to set key: %v", err)
		}
	}

	// Expected: ~1-2 allocations per Get (cache hit path)
	maxAllocsPerOp := 5

	var totalAllocs uint64
	iterations := 100

	for i := 0; i < iterations; i++ {
		keyIdx := i % numKeys
		key := int64(keyIdx)

		var memStatsBefore, memStatsAfter runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&memStatsBefore)

		_, err := memCache.Get(key)
		if err != nil {
			t.Fatalf("Failed to get key: %v", err)
		}

		runtime.ReadMemStats(&memStatsAfter)
		totalAllocs += memStatsAfter.Mallocs - memStatsBefore.Mallocs
	}

	avgAllocs := float64(totalAllocs) / float64(iterations)
	if avgAllocs > float64(maxAllocsPerOp) {
		t.Errorf("MemCache.Get (hit) allocations exceeded threshold: got %.2f, max %d per operation", avgAllocs, maxAllocsPerOp)
	}
	t.Logf("MemCache.Get (hit) average allocations: %.2f per operation", avgAllocs)
}

// TestMemCache_Set_AllocationCount verifies MemCache Set allocations
func TestMemCache_Set_AllocationCount(t *testing.T) {
	if raceEnabled {
		t.Skip("allocation counts are unreliable under the race detector")
	}
	tmpDir := t.TempDir()

	diskCache, err := NewDiskCache(tmpDir, ByteSliceMarshaler{})
	if err != nil {
		t.Fatalf("Failed to create disk cache: %v", err)
	}
	defer diskCache.Close()

	memCache, err := NewMemCache(diskCache, MemCacheConfig{
		MaxMemoryBytes: 100 * 1024 * 1024,
		EvictionPolicy: EvictionLRU,
		ShardCount:     64,
	})
	if err != nil {
		t.Fatalf("Failed to create mem cache: %v", err)
	}
	defer memCache.Close()

	value := []byte("test_value_with_data")

	// Expected: higher allocations due to disk + memory cache
	maxAllocsPerOp := 25

	var totalAllocs uint64
	iterations := 100

	for i := 0; i < iterations; i++ {
		key := int64(i + 1000000) // Use unique keys

		var memStatsBefore, memStatsAfter runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&memStatsBefore)

		err := memCache.Set(key, value)
		if err != nil {
			t.Fatalf("Failed to set key: %v", err)
		}

		runtime.ReadMemStats(&memStatsAfter)
		totalAllocs += memStatsAfter.Mallocs - memStatsBefore.Mallocs
	}

	avgAllocs := float64(totalAllocs) / float64(iterations)
	if avgAllocs > float64(maxAllocsPerOp) {
		t.Errorf("MemCache.Set allocations exceeded threshold: got %.2f, max %d per operation", avgAllocs, maxAllocsPerOp)
	}
	t.Logf("MemCache.Set average allocations: %.2f per operation", avgAllocs)
}

// =============================================================================
// Resource Cleanup Tests
// =============================================================================

// TestDiskCache_CompactionCleanup verifies compaction properly removes data
func TestDiskCache_CompactionCleanup(t *testing.T) {
	tmpDir := t.TempDir()

	cache, err := NewDiskCache(tmpDir, ByteSliceMarshaler{})
	if err != nil {
		t.Fatalf("Failed to create cache: %v", err)
	}
	defer cache.Close()

	// Write data
	for i := int64(0); i < 100; i++ {
		value := []byte(fmt.Sprintf("value_%d", i))
		if err := cache.Set(i, value); err != nil {
			t.Fatalf("Failed to set key %d: %v", i, err)
		}
	}

	// Record keys before compaction
	statsBefore := cache.Stats()
	keysBefore := statsBefore.Keys
	t.Logf("Keys before compaction: %d", keysBefore)

	// Compact keys 0-49
	err = cache.Compact(50)
	if err != nil {
		t.Fatalf("Failed to compact: %v", err)
	}

	// Verify compacted keys are gone
	for i := int64(0); i < 50; i++ {
		_, err := cache.Get(i)
		if err != ErrKeyNotFound {
			t.Errorf("Key %d should be compacted, got error: %v", i, err)
		}
	}

	// Verify remaining keys still work
	for i := int64(50); i < 100; i++ {
		_, err := cache.Get(i)
		if err != nil {
			t.Errorf("Key %d should still exist: %v", i, err)
		}
	}
}

// TestMemCache_EvictionReleasesMemory verifies memory is released on eviction
func TestMemCache_EvictionReleasesMemory(t *testing.T) {
	tmpDir := t.TempDir()

	diskCache, err := NewDiskCache(tmpDir, ByteSliceMarshaler{})
	if err != nil {
		t.Fatalf("Failed to create disk cache: %v", err)
	}
	defer diskCache.Close()

	memoryLimit := int64(1 * 1024 * 1024) // 1MB
	memCache, err := NewMemCache(diskCache, MemCacheConfig{
		MaxMemoryBytes: memoryLimit,
		EvictionPolicy: EvictionLRU,
		ShardCount:     16,
	})
	if err != nil {
		t.Fatalf("Failed to create mem cache: %v", err)
	}
	defer memCache.Close()

	// Fill cache to capacity
	value := make([]byte, 10*1024) // 10KB values
	numEntries := int(memoryLimit / int64(len(value)))

	for i := 0; i < numEntries*2; i++ { // Write 2x to exceed memory
		key := int64(i)
		if err := memCache.Set(key, value); err != nil {
			t.Fatalf("Failed to set key: %v", err)
		}
	}

	// Check memory usage stays within limit
	memStats := memCache.MemStats()
	if memStats.MemoryUsed > memoryLimit {
		t.Errorf("Memory used (%d) exceeds limit (%d)", memStats.MemoryUsed, memoryLimit)
	}

	// With best-effort writes, entries are skipped instead of triggering evictions
	// Verify that some writes were skipped due to memory pressure
	if memStats.SkippedWrites == 0 {
		t.Error("Expected skipped writes to occur when memory is full")
	}

	t.Logf("Memory used: %d / %d bytes, skipped writes: %d",
		memStats.MemoryUsed, memoryLimit, memStats.SkippedWrites)
}

// =============================================================================
// Bounds Tests
// =============================================================================

// TestMemCache_MemoryLimitEnforced verifies memory limit is respected
func TestMemCache_MemoryLimitEnforced(t *testing.T) {
	tmpDir := t.TempDir()

	diskCache, err := NewDiskCache(tmpDir, ByteSliceMarshaler{})
	if err != nil {
		t.Fatalf("Failed to create disk cache: %v", err)
	}
	defer diskCache.Close()

	memoryLimit := int64(512 * 1024) // 512KB
	memCache, err := NewMemCache(diskCache, MemCacheConfig{
		MaxMemoryBytes: memoryLimit,
		EvictionPolicy: EvictionLRU,
		ShardCount:     16,
	})
	if err != nil {
		t.Fatalf("Failed to create mem cache: %v", err)
	}
	defer memCache.Close()

	// Try to exceed memory limit
	value := make([]byte, 1024) // 1KB values
	for i := 0; i < 1000; i++ {
		key := int64(i)
		if err := memCache.Set(key, value); err != nil {
			t.Fatalf("Failed to set key: %v", err)
		}

		// Check memory usage periodically
		if i%100 == 0 {
			memStats := memCache.MemStats()
			// Allow some overhead but should stay close to limit
			if memStats.MemoryUsed > memoryLimit*2 {
				t.Errorf("Memory usage (%d) significantly exceeds limit (%d) at iteration %d",
					memStats.MemoryUsed, memoryLimit, i)
			}
		}
	}

	finalStats := memCache.MemStats()
	if finalStats.MemoryUsed > memoryLimit {
		t.Errorf("Final memory usage (%d) exceeds limit (%d)",
			finalStats.MemoryUsed, memoryLimit)
	}

	t.Logf("Final memory: %d / %d bytes (%.1f%% utilization)",
		finalStats.MemoryUsed, memoryLimit, finalStats.Utilization*100)
}

// TestBufferPool_MaxSizeLimit verifies buffer pool discards oversized buffers
func TestBufferPool_MaxSizeLimit(t *testing.T) {
	pool := NewBufferPool(1024) // 1KB initial

	// Get a buffer and grow it beyond the max size
	buf := pool.Get()
	buf = append(buf, make([]byte, 2*1024*1024)...) // 2MB

	// Put it back - should be discarded
	pool.Put(buf)

	// Get another buffer - should be a new small one, not the oversized one
	newBuf := pool.Get()
	if cap(newBuf) >= 1024*1024 {
		t.Errorf("Expected small buffer from pool, got capacity %d", cap(newBuf))
	}
}

// =============================================================================
// Concurrency Safety Tests
// =============================================================================

// TestDiskCache_ConcurrentReadWrite verifies no races under concurrent access
func TestDiskCache_ConcurrentReadWrite(t *testing.T) {
	tmpDir := t.TempDir()

	cache, err := NewDiskCache(tmpDir, ByteSliceMarshaler{})
	if err != nil {
		t.Fatalf("Failed to create cache: %v", err)
	}
	defer cache.Close()

	// Pre-populate some keys
	for i := 0; i < 100; i++ {
		key := int64(i)
		value := []byte(fmt.Sprintf("initial_value_%04d", i))
		if err := cache.Set(key, value); err != nil {
			t.Fatalf("Failed to set initial key: %v", err)
		}
	}

	var wg sync.WaitGroup
	numWorkers := 10
	opsPerWorker := 1000
	errChan := make(chan error, numWorkers*opsPerWorker)

	// Readers
	for w := 0; w < numWorkers/2; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for i := 0; i < opsPerWorker; i++ {
				keyIdx := i % 100
				key := int64(keyIdx)
				_, err := cache.Get(key)
				if err != nil && err != ErrKeyNotFound {
					errChan <- fmt.Errorf("reader %d: %w", workerID, err)
					return
				}
			}
		}(w)
	}

	// Writers
	for w := numWorkers / 2; w < numWorkers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for i := 0; i < opsPerWorker; i++ {
				key := int64(workerID*opsPerWorker + i + 1000)
				value := []byte(fmt.Sprintf("worker%d_value_%06d", workerID, i))
				if err := cache.Set(key, value); err != nil && err != ErrCacheClosed {
					errChan <- fmt.Errorf("writer %d: %w", workerID, err)
					return
				}
			}
		}(w)
	}

	wg.Wait()
	close(errChan)

	// Check for errors
	for err := range errChan {
		t.Error(err)
	}
}

// TestMemCache_ConcurrentEviction verifies no races during eviction
func TestMemCache_ConcurrentEviction(t *testing.T) {
	tmpDir := t.TempDir()

	diskCache, err := NewDiskCache(tmpDir, ByteSliceMarshaler{})
	if err != nil {
		t.Fatalf("Failed to create disk cache: %v", err)
	}
	defer diskCache.Close()

	// Small memory limit to force frequent evictions
	memCache, err := NewMemCache(diskCache, MemCacheConfig{
		MaxMemoryBytes: 100 * 1024, // 100KB
		EvictionPolicy: EvictionLRU,
		ShardCount:     16,
	})
	if err != nil {
		t.Fatalf("Failed to create mem cache: %v", err)
	}
	defer memCache.Close()

	var wg sync.WaitGroup
	numWorkers := 20
	opsPerWorker := 500
	errChan := make(chan error, numWorkers*opsPerWorker)

	// Mix of readers and writers
	for w := 0; w < numWorkers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			value := make([]byte, 1024) // 1KB values

			for i := 0; i < opsPerWorker; i++ {
				if i%2 == 0 {
					// Write
					key := int64(workerID*opsPerWorker + i)
					if err := memCache.Set(key, value); err != nil && err != ErrCacheClosed {
						errChan <- fmt.Errorf("writer %d: %w", workerID, err)
						return
					}
				} else {
					// Read
					key := int64(workerID*opsPerWorker + i - 1)
					_, _ = memCache.Get(key) // Ignore not found errors
				}
			}
		}(w)
	}

	wg.Wait()
	close(errChan)

	for err := range errChan {
		t.Error(err)
	}

	// Verify cache is still functional
	testKey := int64(999999)
	testValue := []byte("final_test_value")
	if err := memCache.Set(testKey, testValue); err != nil {
		t.Errorf("Cache not functional after concurrent eviction: %v", err)
	}
}

// =============================================================================
// Data Integrity Tests
// =============================================================================

// TestDiskCache_DataIntegrity verifies data is correctly stored and retrieved
func TestDiskCache_DataIntegrity(t *testing.T) {
	tmpDir := t.TempDir()

	cache, err := NewDiskCache(tmpDir, ByteSliceMarshaler{})
	if err != nil {
		t.Fatalf("Failed to create cache: %v", err)
	}

	// Write various data patterns
	testCases := []struct {
		key   int64
		value []byte
	}{
		{1, []byte{}},
		{2, []byte("hello")},
		{3, bytes.Repeat([]byte("x"), 1000)},
		{4, bytes.Repeat([]byte("y"), 100000)},
		{5, []byte{0, 1, 2, 255, 254, 253}},
		{6, []byte("hello 世界")},
	}

	for _, tc := range testCases {
		if err := cache.Set(tc.key, tc.value); err != nil {
			t.Fatalf("Failed to set key %d: %v", tc.key, err)
		}
	}

	// Close and reopen to ensure persistence
	if err := cache.Close(); err != nil {
		t.Fatalf("Failed to close: %v", err)
	}

	cache, err = NewDiskCache(tmpDir, ByteSliceMarshaler{})
	if err != nil {
		t.Fatalf("Failed to reopen: %v", err)
	}
	defer cache.Close()

	// Verify all values
	for _, tc := range testCases {
		value, err := cache.Get(tc.key)
		if err != nil {
			t.Errorf("Failed to get key %d: %v", tc.key, err)
			continue
		}
		if !bytes.Equal(value, tc.value) {
			t.Errorf("Data mismatch for key %d: got %d bytes, expected %d bytes",
				tc.key, len(value), len(tc.value))
		}
	}
}

// =============================================================================
// Memory accounting underflow regression tests
//
// These guard against the MemoryUsed counter going negative. The counter is a
// single global atomic decremented by removeEntryFromPage; if any caller also
// subtracts the entry size, or if a page is swept twice, the counter underflows
// and the reported memory_used metric becomes negative.
// =============================================================================

// TestMemCache_OverwriteDoesNotUnderflowMemory verifies that repeatedly
// overwriting the same key does not drive MemoryUsed negative. Each overwrite
// releases the previous entry exactly once (via removeEntryFromPage) and
// reserves the new entry once, so the steady-state footprint must equal a
// single entry and must never drop below zero.
func TestMemCache_OverwriteDoesNotUnderflowMemory(t *testing.T) {
	tmpDir := t.TempDir()

	diskCache, err := NewDiskCache(tmpDir, ByteSliceMarshaler{})
	if err != nil {
		t.Fatalf("Failed to create disk cache: %v", err)
	}
	defer diskCache.Close()

	// Generous limit so no write is ever skipped due to memory pressure.
	// A very high FlushThreshold keeps the background coordinator from sweeping
	// entries to disk mid-test, so MemoryUsed reflects the exact in-memory
	// footprint and the overwrite accounting can be asserted deterministically.
	memCache, err := NewMemCache(diskCache, MemCacheConfig{
		MaxMemoryBytes: int64(64 * 1024 * 1024),
		EvictionPolicy: EvictionLFU,
		ShardCount:     16,
		FlushThreshold: int64(1 * 1024 * 1024 * 1024),
	})
	if err != nil {
		t.Fatalf("Failed to create mem cache: %v", err)
	}
	defer memCache.Close()

	const key = int64(42)
	value := make([]byte, 1024) // 1KB

	// Establish the single-entry footprint after the first insert.
	if err := memCache.Set(key, value); err != nil {
		t.Fatalf("Failed to set key: %v", err)
	}
	singleEntry := memCache.MemStats().MemoryUsed
	if singleEntry <= 0 {
		t.Fatalf("Single-entry MemoryUsed (%d) should be positive", singleEntry)
	}

	// Overwrite the same key many times. The footprint must stay at exactly one
	// entry and must never go negative.
	for i := 0; i < 5000; i++ {
		if err := memCache.Set(key, value); err != nil {
			t.Fatalf("Failed to overwrite key at iteration %d: %v", i, err)
		}
		used := memCache.MemStats().MemoryUsed
		if used < 0 {
			t.Fatalf("MemoryUsed went negative (%d) at overwrite iteration %d", used, i)
		}
		if used != singleEntry {
			t.Fatalf("MemoryUsed (%d) drifted from single-entry footprint (%d) at iteration %d",
				used, singleEntry, i)
		}
	}

	// Deleting the only key must return the counter to zero, not below.
	memCache.Invalidate(key)
	if used := memCache.MemStats().MemoryUsed; used != 0 {
		t.Fatalf("MemoryUsed (%d) should be zero after deleting the only key", used)
	}

	t.Logf("Single-entry footprint %d bytes held stable across 5000 overwrites", singleEntry)
}

// TestMemCache_BatchOverwriteDoesNotUnderflowMemory exercises the same
// overwrite-release accounting through the BatchSet path.
func TestMemCache_BatchOverwriteDoesNotUnderflowMemory(t *testing.T) {
	tmpDir := t.TempDir()

	diskCache, err := NewDiskCache(tmpDir, ByteSliceMarshaler{})
	if err != nil {
		t.Fatalf("Failed to create disk cache: %v", err)
	}
	defer diskCache.Close()

	memCache, err := NewMemCache(diskCache, MemCacheConfig{
		MaxMemoryBytes: int64(64 * 1024 * 1024),
		EvictionPolicy: EvictionLFU,
		ShardCount:     16,
		FlushThreshold: int64(1 * 1024 * 1024 * 1024),
	})
	if err != nil {
		t.Fatalf("Failed to create mem cache: %v", err)
	}
	defer memCache.Close()

	value := make([]byte, 512)
	makeBatch := func() []struct {
		Key   int64
		Value []byte
	} {
		batch := make([]struct {
			Key   int64
			Value []byte
		}, 100)
		for i := range batch {
			batch[i].Key = int64(i)
			batch[i].Value = value
		}
		return batch
	}

	if err := memCache.BatchSet(makeBatch()); err != nil {
		t.Fatalf("Failed initial BatchSet: %v", err)
	}
	baseline := memCache.MemStats().MemoryUsed
	if baseline <= 0 {
		t.Fatalf("Baseline MemoryUsed (%d) should be positive", baseline)
	}

	// Re-insert the same 100 keys repeatedly; footprint must stay flat and >= 0.
	for i := 0; i < 1000; i++ {
		if err := memCache.BatchSet(makeBatch()); err != nil {
			t.Fatalf("Failed BatchSet at iteration %d: %v", i, err)
		}
		used := memCache.MemStats().MemoryUsed
		if used < 0 {
			t.Fatalf("MemoryUsed went negative (%d) at batch iteration %d", used, i)
		}
		if used != baseline {
			t.Fatalf("MemoryUsed (%d) drifted from baseline (%d) at batch iteration %d",
				used, baseline, i)
		}
	}

	t.Logf("Batch footprint %d bytes held stable across 1000 re-inserts", baseline)
}

// TestMemCache_ConcurrentMutationDoesNotUnderflowMemory drives concurrent
// overwrites, deletes, and explicit flush swaps against the same key space and
// asserts MemoryUsed never goes negative. Run with -race, this also exercises
// the flush-sweep vs delete interaction on the inactive page: because
// swapAndCollect detaches the old page (installing a fresh page under the shard
// lock before sweeping), a concurrent delete cannot reach a swept entry, so the
// per-entry size is never decremented twice.
func TestMemCache_ConcurrentMutationDoesNotUnderflowMemory(t *testing.T) {
	if testing.Short() {
		// Still useful in -short, but keep it bounded; it is fast enough to run.
		t.Log("running concurrent mutation regression in short mode")
	}

	tmpDir := t.TempDir()

	diskCache, err := NewDiskCache(tmpDir, ByteSliceMarshaler{})
	if err != nil {
		t.Fatalf("Failed to create disk cache: %v", err)
	}
	defer diskCache.Close()

	memCache, err := NewMemCache(diskCache, MemCacheConfig{
		MaxMemoryBytes: int64(128 * 1024 * 1024),
		EvictionPolicy: EvictionLFU,
		ShardCount:     16,
	})
	if err != nil {
		t.Fatalf("Failed to create mem cache: %v", err)
	}
	defer memCache.Close()

	const keySpace = int64(256)
	value := make([]byte, 256)

	var stop atomic.Bool
	var negativeSeen atomic.Int64
	negativeSeen.Store(-1) // sentinel: no negative observed
	var wg sync.WaitGroup

	checkUsed := func() {
		if used := memCache.MemStats().MemoryUsed; used < 0 {
			negativeSeen.CompareAndSwap(-1, used)
			stop.Store(true)
		}
	}

	// Writers: continuously overwrite keys.
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(seed int64) {
			defer wg.Done()
			k := seed
			for !stop.Load() {
				k = (k + 1) % keySpace
				_ = memCache.Set(k, value)
				checkUsed()
			}
		}(int64(w))
	}

	// Deleters: continuously invalidate keys (hits active and inactive pages).
	for d := 0; d < 2; d++ {
		wg.Add(1)
		go func(seed int64) {
			defer wg.Done()
			k := seed
			for !stop.Load() {
				k = (k + 3) % keySpace
				memCache.Invalidate(k)
				checkUsed()
			}
		}(int64(d))
	}

	// Flusher: directly drive shard swaps to exercise the sweep-vs-delete path.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for !stop.Load() {
			for k := int64(0); k < keySpace; k++ {
				memCache.getShard(k).swapAndCollect()
			}
			checkUsed()
		}
	}()

	time.Sleep(500 * time.Millisecond)
	stop.Store(true)
	wg.Wait()

	if neg := negativeSeen.Load(); neg != -1 {
		t.Fatalf("MemoryUsed observed negative (%d) during concurrent mutation", neg)
	}

	// Final state must still be non-negative.
	if used := memCache.MemStats().MemoryUsed; used < 0 {
		t.Fatalf("Final MemoryUsed (%d) is negative", used)
	}

	t.Logf("Concurrent mutation kept MemoryUsed non-negative (final=%d)",
		memCache.MemStats().MemoryUsed)
}

// TestMemCache_ClearResetsMemoryToZero verifies a full lifecycle of inserts,
// overwrites, and deletes followed by Clear() leaves MemoryUsed at exactly zero.
func TestMemCache_ClearResetsMemoryToZero(t *testing.T) {
	tmpDir := t.TempDir()

	diskCache, err := NewDiskCache(tmpDir, ByteSliceMarshaler{})
	if err != nil {
		t.Fatalf("Failed to create disk cache: %v", err)
	}
	defer diskCache.Close()

	memCache, err := NewMemCache(diskCache, MemCacheConfig{
		MaxMemoryBytes: int64(64 * 1024 * 1024),
		EvictionPolicy: EvictionLFU,
		ShardCount:     16,
	})
	if err != nil {
		t.Fatalf("Failed to create mem cache: %v", err)
	}
	defer memCache.Close()

	value := make([]byte, 128)

	// Insert a spread of keys, overwrite half, delete a quarter.
	for i := int64(0); i < 1000; i++ {
		if err := memCache.Set(i, value); err != nil {
			t.Fatalf("Failed to set key %d: %v", i, err)
		}
	}
	for i := int64(0); i < 500; i++ {
		if err := memCache.Set(i, value); err != nil {
			t.Fatalf("Failed to overwrite key %d: %v", i, err)
		}
	}
	for i := int64(0); i < 250; i++ {
		memCache.Invalidate(i)
	}

	if used := memCache.MemStats().MemoryUsed; used < 0 {
		t.Fatalf("MemoryUsed (%d) is negative before Clear", used)
	}

	if err := memCache.Clear(); err != nil {
		t.Fatalf("Failed to clear cache: %v", err)
	}

	if used := memCache.MemStats().MemoryUsed; used != 0 {
		t.Fatalf("MemoryUsed (%d) should be zero after Clear", used)
	}

	t.Log("MemoryUsed reset to zero after Clear following mixed lifecycle")
}
