// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package bitcache

import (
	"bytes"
	"fmt"
	"runtime"
	"sync"
	"testing"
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
