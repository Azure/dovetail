// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package bitcache

import (
	"fmt"
	"runtime"
	"sync"
	"testing"
)

// =============================================================================
// Allocation Benchmarks
// =============================================================================

// BenchmarkDiskCache_Get_Allocations measures allocations per Get operation
func BenchmarkDiskCache_Get_Allocations(b *testing.B) {
	tmpDir := b.TempDir()

	cache, err := NewDiskCache(tmpDir, ByteSliceMarshaler{})
	if err != nil {
		b.Fatalf("Failed to create cache: %v", err)
	}
	defer cache.Close()

	// Pre-populate with keys
	numKeys := 1000
	for i := 0; i < numKeys; i++ {
		key := int64(i)
		value := []byte(fmt.Sprintf("value_%06d_with_some_data_to_make_it_realistic", i))
		if err := cache.Set(key, value); err != nil {
			b.Fatalf("Failed to set key: %v", err)
		}
	}

	// Force flush
	if err := cache.Sync(); err != nil {
		b.Fatalf("Failed to sync: %v", err)
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		key := int64(i % numKeys)
		_, _ = cache.Get(key)
	}
}

// BenchmarkDiskCache_Set_Allocations measures allocations per Set operation
func BenchmarkDiskCache_Set_Allocations(b *testing.B) {
	tmpDir := b.TempDir()

	cache, err := NewDiskCache(tmpDir, ByteSliceMarshaler{})
	if err != nil {
		b.Fatalf("Failed to create cache: %v", err)
	}
	defer cache.Close()

	value := []byte("value_data_with_some_realistic_content_here")

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		key := int64(i)
		_ = cache.Set(key, value)
	}
}

// BenchmarkDiskCache_Has_Allocations measures allocations per Has operation
func BenchmarkDiskCache_Has_Allocations(b *testing.B) {
	tmpDir := b.TempDir()

	cache, err := NewDiskCache(tmpDir, ByteSliceMarshaler{})
	if err != nil {
		b.Fatalf("Failed to create cache: %v", err)
	}
	defer cache.Close()

	// Pre-populate
	numKeys := 1000
	for i := 0; i < numKeys; i++ {
		key := int64(i)
		value := []byte(fmt.Sprintf("value_%06d", i))
		if err := cache.Set(key, value); err != nil {
			b.Fatalf("Failed to set key: %v", err)
		}
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		key := int64(i % numKeys)
		_ = cache.Has(key)
	}
}

// BenchmarkDiskCache_BatchSet_Allocations measures allocations per BatchSet operation
func BenchmarkDiskCache_BatchSet_Allocations(b *testing.B) {
	tmpDir := b.TempDir()

	cache, err := NewDiskCache(tmpDir, ByteSliceMarshaler{})
	if err != nil {
		b.Fatalf("Failed to create cache: %v", err)
	}
	defer cache.Close()

	// Prepare batch entries
	batchSize := 100
	entries := make([]struct {
		Key   int64
		Value []byte
	}, batchSize)

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		// Create unique keys for each iteration to avoid write-once no-op
		for j := 0; j < batchSize; j++ {
			entries[j].Key = int64(i*batchSize + j)
			entries[j].Value = []byte(fmt.Sprintf("batch_value_%08d_%03d", i, j))
		}
		_ = cache.BatchSet(entries)
	}
}

// BenchmarkDiskCache_BatchGet_Allocations measures allocations per BatchGet operation
func BenchmarkDiskCache_BatchGet_Allocations(b *testing.B) {
	tmpDir := b.TempDir()

	cache, err := NewDiskCache(tmpDir, ByteSliceMarshaler{})
	if err != nil {
		b.Fatalf("Failed to create cache: %v", err)
	}
	defer cache.Close()

	// Pre-populate
	numKeys := 1000
	for i := 0; i < numKeys; i++ {
		key := int64(i)
		value := []byte(fmt.Sprintf("value_%06d", i))
		if err := cache.Set(key, value); err != nil {
			b.Fatalf("Failed to set key: %v", err)
		}
	}

	// Prepare keys
	keys := make([]int64, 100)
	for i := range keys {
		keys[i] = int64(i)
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		cache.BatchGet(keys)
	}
}

// BenchmarkMemCache_Get_Allocations measures allocations for MemCache Get
func BenchmarkMemCache_Get_Allocations(b *testing.B) {
	tmpDir := b.TempDir()

	diskCache, err := NewDiskCache(tmpDir, ByteSliceMarshaler{})
	if err != nil {
		b.Fatalf("Failed to create disk cache: %v", err)
	}
	defer diskCache.Close()

	memCache, err := NewMemCache(diskCache, MemCacheConfig{
		MaxMemoryBytes: 100 * 1024 * 1024, // 100MB
		EvictionPolicy: EvictionLRU,
		ShardCount:     64,
	})
	if err != nil {
		b.Fatalf("Failed to create mem cache: %v", err)
	}
	defer memCache.Close()

	// Pre-populate
	numKeys := 1000
	for i := 0; i < numKeys; i++ {
		key := int64(i)
		value := []byte(fmt.Sprintf("value_%06d_with_some_data", i))
		if err := memCache.Set(key, value); err != nil {
			b.Fatalf("Failed to set key: %v", err)
		}
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		key := int64(i % numKeys)
		_, _ = memCache.Get(key)
	}
}

// BenchmarkMemCache_Set_Allocations measures allocations for MemCache Set
func BenchmarkMemCache_Set_Allocations(b *testing.B) {
	tmpDir := b.TempDir()

	diskCache, err := NewDiskCache(tmpDir, ByteSliceMarshaler{})
	if err != nil {
		b.Fatalf("Failed to create disk cache: %v", err)
	}
	defer diskCache.Close()

	memCache, err := NewMemCache(diskCache, MemCacheConfig{
		MaxMemoryBytes: 100 * 1024 * 1024, // 100MB
		EvictionPolicy: EvictionLRU,
		ShardCount:     64,
	})
	if err != nil {
		b.Fatalf("Failed to create mem cache: %v", err)
	}
	defer memCache.Close()

	value := []byte("value_data_with_some_realistic_content")

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		key := int64(i)
		_ = memCache.Set(key, value)
	}
}

// =============================================================================
// Concurrent Performance Benchmarks
// =============================================================================

// BenchmarkDiskCache_ConcurrentReads measures concurrent read performance
func BenchmarkDiskCache_ConcurrentReads(b *testing.B) {
	tmpDir := b.TempDir()

	cache, err := NewDiskCache(tmpDir, ByteSliceMarshaler{})
	if err != nil {
		b.Fatalf("Failed to create cache: %v", err)
	}
	defer cache.Close()

	// Pre-populate
	numKeys := 10000
	for i := 0; i < numKeys; i++ {
		key := int64(i)
		value := []byte(fmt.Sprintf("value_%06d", i))
		if err := cache.Set(key, value); err != nil {
			b.Fatalf("Failed to set key: %v", err)
		}
	}

	b.ResetTimer()

	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			key := int64(i % numKeys)
			_, _ = cache.Get(key)
			i++
		}
	})
}

// BenchmarkDiskCache_ConcurrentWrites measures concurrent write performance
func BenchmarkDiskCache_ConcurrentWrites(b *testing.B) {
	tmpDir := b.TempDir()

	cache, err := NewDiskCache(tmpDir, ByteSliceMarshaler{})
	if err != nil {
		b.Fatalf("Failed to create cache: %v", err)
	}
	defer cache.Close()

	value := []byte("value_data_with_some_realistic_content")

	b.ResetTimer()

	var counter int64
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			localID := int64(runtime.NumCPU())
			key := int64(localID*1000000 + counter)
			counter++
			_ = cache.Set(key, value)
		}
	})
}

// BenchmarkMemCache_ConcurrentReads measures concurrent MemCache read performance
func BenchmarkMemCache_ConcurrentReads(b *testing.B) {
	tmpDir := b.TempDir()

	diskCache, err := NewDiskCache(tmpDir, ByteSliceMarshaler{})
	if err != nil {
		b.Fatalf("Failed to create disk cache: %v", err)
	}
	defer diskCache.Close()

	memCache, err := NewMemCache(diskCache, MemCacheConfig{
		MaxMemoryBytes: 100 * 1024 * 1024,
		EvictionPolicy: EvictionLRU,
		ShardCount:     64,
	})
	if err != nil {
		b.Fatalf("Failed to create mem cache: %v", err)
	}
	defer memCache.Close()

	// Pre-populate
	numKeys := 10000
	for i := 0; i < numKeys; i++ {
		key := int64(i)
		value := []byte(fmt.Sprintf("value_%06d", i))
		if err := memCache.Set(key, value); err != nil {
			b.Fatalf("Failed to set key: %v", err)
		}
	}

	b.ResetTimer()

	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			key := int64(i % numKeys)
			_, _ = memCache.Get(key)
			i++
		}
	})
}

// =============================================================================
// Throughput Benchmarks
// =============================================================================

// BenchmarkDiskCache_Throughput measures overall throughput
func BenchmarkDiskCache_Throughput(b *testing.B) {
	tmpDir := b.TempDir()

	cache, err := NewDiskCache(tmpDir, ByteSliceMarshaler{})
	if err != nil {
		b.Fatalf("Failed to create cache: %v", err)
	}
	defer cache.Close()

	value := make([]byte, 1024) // 1KB values
	for i := range value {
		value[i] = byte(i % 256)
	}

	b.SetBytes(int64(len(value)))
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		key := int64(i)
		_ = cache.Set(key, value)
	}
}

// BenchmarkMemCache_Throughput measures overall MemCache throughput
func BenchmarkMemCache_Throughput(b *testing.B) {
	tmpDir := b.TempDir()

	diskCache, err := NewDiskCache(tmpDir, ByteSliceMarshaler{})
	if err != nil {
		b.Fatalf("Failed to create disk cache: %v", err)
	}
	defer diskCache.Close()

	memCache, err := NewMemCache(diskCache, MemCacheConfig{
		MaxMemoryBytes: 500 * 1024 * 1024, // 500MB
		EvictionPolicy: EvictionLRU,
		ShardCount:     128,
	})
	if err != nil {
		b.Fatalf("Failed to create mem cache: %v", err)
	}
	defer memCache.Close()

	value := make([]byte, 1024) // 1KB values
	for i := range value {
		value[i] = byte(i % 256)
	}

	b.SetBytes(int64(len(value)))
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		key := int64(i)
		_ = memCache.Set(key, value)
	}
}

// =============================================================================
// Compaction Benchmarks
// =============================================================================

// BenchmarkDiskCache_Compact measures compaction performance
func BenchmarkDiskCache_Compact(b *testing.B) {
	tmpDir := b.TempDir()

	cache, err := NewDiskCache(tmpDir, ByteSliceMarshaler{})
	if err != nil {
		b.Fatalf("Failed to create cache: %v", err)
	}
	defer cache.Close()

	// Pre-populate with data
	for i := 0; i < 10000; i++ {
		key := int64(i)
		value := []byte(fmt.Sprintf("value_%d", i))
		cache.Set(key, value)
	}

	b.ResetTimer()

	// Compact is O(1) with Pebble's DeleteRange
	for i := 0; i < b.N; i++ {
		_ = cache.Compact(100)
	}
}

// =============================================================================
// Large Scale Benchmarks
// =============================================================================

// BenchmarkDiskCache_LargeScale_Writes tests write performance with many keys
func BenchmarkDiskCache_LargeScale_Writes(b *testing.B) {
	tmpDir := b.TempDir()

	cache, err := NewDiskCache(tmpDir, ByteSliceMarshaler{})
	if err != nil {
		b.Fatalf("Failed to create cache: %v", err)
	}
	defer cache.Close()

	value := []byte("value_data_for_large_scale_test")

	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		key := int64(i)
		_ = cache.Set(key, value)
	}
}

// BenchmarkDiskCache_LargeScale_MixedWorkload simulates realistic workload
func BenchmarkDiskCache_LargeScale_MixedWorkload(b *testing.B) {
	tmpDir := b.TempDir()

	cache, err := NewDiskCache(tmpDir, ByteSliceMarshaler{})
	if err != nil {
		b.Fatalf("Failed to create cache: %v", err)
	}
	defer cache.Close()

	// Pre-populate with some data
	numKeys := 10000
	for i := 0; i < numKeys; i++ {
		key := int64(i)
		value := []byte(fmt.Sprintf("value_%06d", i))
		if err := cache.Set(key, value); err != nil {
			b.Fatalf("Failed to set key: %v", err)
		}
	}

	b.ResetTimer()

	// Mix of reads (80%) and writes (20%)
	for i := 0; i < b.N; i++ {
		if i%5 == 0 {
			// Write
			key := int64(numKeys + i)
			value := []byte(fmt.Sprintf("new_value_%06d", i))
			_ = cache.Set(key, value)
		} else {
			// Read
			key := int64(i % numKeys)
			_, _ = cache.Get(key)
		}
	}
}

// =============================================================================
// Memory Pressure Benchmarks
// =============================================================================

// BenchmarkMemCache_UnderPressure tests MemCache under memory pressure
func BenchmarkMemCache_UnderPressure(b *testing.B) {
	tmpDir := b.TempDir()

	diskCache, err := NewDiskCache(tmpDir, ByteSliceMarshaler{})
	if err != nil {
		b.Fatalf("Failed to create disk cache: %v", err)
	}
	defer diskCache.Close()

	// Small memory limit to trigger evictions
	memCache, err := NewMemCache(diskCache, MemCacheConfig{
		MaxMemoryBytes: 10 * 1024 * 1024, // 10MB
		EvictionPolicy: EvictionLRU,
		ShardCount:     16,
	})
	if err != nil {
		b.Fatalf("Failed to create mem cache: %v", err)
	}
	defer memCache.Close()

	value := make([]byte, 10*1024) // 10KB values to fill memory quickly

	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		key := int64(i)
		_ = memCache.Set(key, value)
	}
}

// =============================================================================
// BatchSet Benchmarks
// =============================================================================

// BenchmarkDiskCache_BatchSet_Sizes compares different batch sizes
func BenchmarkDiskCache_BatchSet_Sizes(b *testing.B) {
	sizes := []int{10, 50, 100, 500, 1000}

	for _, size := range sizes {
		b.Run(fmt.Sprintf("Size_%d", size), func(b *testing.B) {
			tmpDir := b.TempDir()

			cache, err := NewDiskCache(tmpDir, ByteSliceMarshaler{})
			if err != nil {
				b.Fatalf("Failed to create cache: %v", err)
			}
			defer cache.Close()

			entries := make([]struct {
				Key   int64
				Value []byte
			}, size)

			b.ResetTimer()

			for i := 0; i < b.N; i++ {
				for j := 0; j < size; j++ {
					entries[j].Key = int64(i*size + j)
					entries[j].Value = []byte(fmt.Sprintf("value_%08d", i*size+j))
				}
				_ = cache.BatchSet(entries)
			}
		})
	}
}

// =============================================================================
// Concurrent Batch Benchmarks
// =============================================================================

// BenchmarkDiskCache_ConcurrentBatchSet measures concurrent BatchSet performance
func BenchmarkDiskCache_ConcurrentBatchSet(b *testing.B) {
	tmpDir := b.TempDir()

	cache, err := NewDiskCache(tmpDir, ByteSliceMarshaler{})
	if err != nil {
		b.Fatalf("Failed to create cache: %v", err)
	}
	defer cache.Close()

	batchSize := 100

	b.ResetTimer()

	var mu sync.Mutex
	counter := 0

	b.RunParallel(func(pb *testing.PB) {
		entries := make([]struct {
			Key   int64
			Value []byte
		}, batchSize)

		for pb.Next() {
			mu.Lock()
			batchID := counter
			counter++
			mu.Unlock()

			for j := 0; j < batchSize; j++ {
				entries[j].Key = int64(batchID*batchSize + j)
				entries[j].Value = []byte(fmt.Sprintf("value_%08d_%03d", batchID, j))
			}
			_ = cache.BatchSet(entries)
		}
	})
}
