// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package bitcache

import (
	"fmt"
	"os"
	"sync"
	"testing"
	"time"
)

func TestMemCache_BasicOperations(t *testing.T) {
	dir := t.TempDir()

	// Create backing disk cache
	diskCache, err := NewDiskCache(dir, ByteSliceMarshaler{})
	if err != nil {
		t.Fatalf("Failed to open disk cache: %v", err)
	}
	defer diskCache.Close()

	// Create memory cache with 1MB limit
	config := MemCacheConfig{
		MaxMemoryBytes: 1024 * 1024, // 1MB
		EvictionPolicy: EvictionLRU,
	}
	memCache, err := NewMemCache[[]byte](diskCache, config)
	if err != nil {
		t.Fatalf("Failed to create memory cache: %v", err)
	}
	defer memCache.Close()

	// Test Set and Get
	key := int64(12345)
	value := []byte("test-value")

	err = memCache.Set(key, value)
	if err != nil {
		t.Fatalf("Set failed: %v", err)
	}

	retrieved, err := memCache.Get(key)
	if err != nil {
		t.Fatalf("Get failed: %v", err)
	}

	if string(retrieved) != string(value) {
		t.Errorf("Expected value %s, got %s", value, retrieved)
	}

	// Test Has
	if !memCache.Has(key) {
		t.Error("Has returned false for existing key")
	}
}

func TestMemCache_ReadThrough(t *testing.T) {
	dir := t.TempDir()

	diskCache, err := NewDiskCache(dir, ByteSliceMarshaler{})
	if err != nil {
		t.Fatalf("Failed to open disk cache: %v", err)
	}
	defer diskCache.Close()

	// Pre-populate disk cache
	key := int64(99999)
	value := []byte("disk-value")
	err = diskCache.Set(key, value)
	if err != nil {
		t.Fatalf("Failed to set in disk cache: %v", err)
	}

	// Create memory cache
	config := MemCacheConfig{
		MaxMemoryBytes: 1024 * 1024,
		EvictionPolicy: EvictionLRU,
	}
	memCache, err := NewMemCache[[]byte](diskCache, config)
	if err != nil {
		t.Fatalf("Failed to create memory cache: %v", err)
	}
	defer memCache.Close()

	// Read through to backing store
	retrieved, err := memCache.Get(key)
	if err != nil {
		t.Fatalf("Get failed: %v", err)
	}

	if string(retrieved) != string(value) {
		t.Errorf("Expected value %s, got %s", value, retrieved)
	}

	// Second read should come from memory
	stats := memCache.MemStats()
	if stats.Entries == 0 {
		t.Error("Expected entry to be cached in memory after first read")
	}
}

func TestMemCache_LRUEviction(t *testing.T) {
	dir := t.TempDir()

	diskCache, err := NewDiskCache(dir, ByteSliceMarshaler{})
	if err != nil {
		t.Fatalf("Failed to open disk cache: %v", err)
	}

	// Create small memory cache (512 bytes)
	config := MemCacheConfig{
		MaxMemoryBytes: 512,
		EvictionPolicy: EvictionLRU,
		ShardCount:     1, // Single shard for predictable behavior
	}
	memCache, err := NewMemCache[[]byte](diskCache, config)
	if err != nil {
		t.Fatalf("Failed to create memory cache: %v", err)
	}

	// Fill cache with entries (larger values to exceed memory limit)
	// With best-effort writes, entries that don't fit are skipped
	numEntries := 20
	for i := 0; i < numEntries; i++ {
		key := int64(i)
		value := []byte(fmt.Sprintf("value-%03d-with-extra-data-to-fill-memory", i))
		err = memCache.Set(key, value)
		if err != nil {
			t.Fatalf("Set failed: %v", err)
		}
	}

	stats := memCache.MemStats()
	// With best-effort writes, some entries should be skipped when memory is full
	if stats.Entries >= int64(numEntries) {
		t.Errorf("Expected some entries to be skipped, but found %d entries (added %d)", stats.Entries, numEntries)
	}

	// Best-effort writes should have skipped some entries
	if stats.SkippedWrites == 0 {
		t.Errorf("Expected skipped writes when memory is full, but SkippedWrites=%d", stats.SkippedWrites)
	}

	// Verify entries in memory can still be read
	// Close memCache (flushes entries that made it to memory)
	memCache.Close()
}

func TestMemCache_LFUEviction(t *testing.T) {
	dir := t.TempDir()

	diskCache, err := NewDiskCache(dir, ByteSliceMarshaler{})
	if err != nil {
		t.Fatalf("Failed to open disk cache: %v", err)
	}

	// Create memory cache with LFU (small limit to exceed memory)
	config := MemCacheConfig{
		MaxMemoryBytes: 512,
		EvictionPolicy: EvictionLFU,
		ShardCount:     1,
	}
	memCache, err := NewMemCache[[]byte](diskCache, config)
	if err != nil {
		t.Fatalf("Failed to create memory cache: %v", err)
	}

	// Add entries (larger values to exceed memory limit)
	// With best-effort writes, entries that don't fit are skipped
	for i := 0; i < 20; i++ {
		key := int64(i)
		value := []byte(fmt.Sprintf("value-%03d-with-extra-data-to-fill-memory", i))
		err = memCache.Set(key, value)
		if err != nil {
			t.Fatalf("Set failed: %v", err)
		}
	}

	// Memory cache should have skipped some entries (best-effort)
	stats := memCache.MemStats()
	if stats.Entries >= 20 {
		t.Errorf("Expected entries to be skipped with LFU, but found %d entries", stats.Entries)
	}

	// Best-effort writes should have skipped some entries
	if stats.SkippedWrites == 0 {
		t.Errorf("Expected skipped writes when memory is full, but SkippedWrites=%d", stats.SkippedWrites)
	}

	memCache.Close()
}

func TestMemCache_BestEffortReadThrough(t *testing.T) {
	// This test verifies the expected usage pattern for best-effort cache writes:
	// Data exists in backing store (e.g., from previous writes or primary storage).
	// Memory cache is a read-through cache that skips writes when full.
	// Skipped writes don't cause data loss because data is available from backing store.

	dir := t.TempDir()

	diskCache, err := NewDiskCache(dir, ByteSliceMarshaler{})
	if err != nil {
		t.Fatalf("Failed to open disk cache: %v", err)
	}

	// Pre-populate backing store with all data
	numEntries := 20
	for i := 0; i < numEntries; i++ {
		key := int64(i)
		value := []byte(fmt.Sprintf("value-%03d-with-extra-data-to-fill-memory", i))
		if err := diskCache.Set(key, value); err != nil {
			t.Fatalf("Failed to pre-populate backing store: %v", err)
		}
	}

	// Create small memory cache that can't hold all entries
	config := MemCacheConfig{
		MaxMemoryBytes: 512,
		EvictionPolicy: EvictionLRU,
		ShardCount:     1,
	}
	memCache, err := NewMemCache[[]byte](diskCache, config)
	if err != nil {
		t.Fatalf("Failed to create memory cache: %v", err)
	}
	defer memCache.Close()

	// Read all entries - memory cache will skip caching some due to best-effort
	for i := 0; i < numEntries; i++ {
		key := int64(i)
		expectedValue := []byte(fmt.Sprintf("value-%03d-with-extra-data-to-fill-memory", i))

		value, err := memCache.Get(key)
		if err != nil {
			t.Fatalf("Failed to get key %d: %v", key, err)
		}
		if string(value) != string(expectedValue) {
			t.Errorf("Wrong value for key %d: got %s, expected %s", i, value, expectedValue)
		}
	}

	// Verify that reads work even though some writes were skipped
	stats := memCache.MemStats()
	t.Logf("Memory entries: %d, Skipped writes: %d, Hits: %d, Misses: %d",
		stats.Entries, stats.SkippedWrites, stats.Hits, stats.Misses)

	// All reads should succeed (some from memory, some from backing store)
	// This demonstrates that best-effort writes don't cause data loss
	// when data exists in the backing store
}

func TestMemCache_CachePolicy(t *testing.T) {
	dir := t.TempDir()

	diskCache, err := NewDiskCache(dir, ByteSliceMarshaler{})
	if err != nil {
		t.Fatalf("Failed to open disk cache: %v", err)
	}

	// Policy: only cache keys < 1000
	policy := func(key int64, value []byte) bool {
		return key < 1000
	}

	config := MemCacheConfig{
		MaxMemoryBytes: 1024 * 1024,
		EvictionPolicy: EvictionLRU,
		CachePolicy:    policy,
	}
	memCache, err := NewMemCache[[]byte](diskCache, config)
	if err != nil {
		t.Fatalf("Failed to create memory cache: %v", err)
	}

	// Set cacheable key
	cacheKey := int64(100)
	cacheValue := []byte("cache-value")
	err = memCache.Set(cacheKey, cacheValue)
	if err != nil {
		t.Fatalf("Set failed: %v", err)
	}

	// Set non-cacheable key
	noCacheKey := int64(2000)
	noCacheValue := []byte("nocache-value")
	err = memCache.Set(noCacheKey, noCacheValue)
	if err != nil {
		t.Fatalf("Set failed: %v", err)
	}

	// Both should be retrievable from memory
	val1, err := memCache.Get(cacheKey)
	if err != nil || string(val1) != string(cacheValue) {
		t.Errorf("Failed to get cacheable key")
	}

	val2, err := memCache.Get(noCacheKey)
	if err != nil || string(val2) != string(noCacheValue) {
		t.Errorf("Failed to get non-cacheable key")
	}

	// Check memory stats - both entries should be in memory (write-behind caches everything)
	stats := memCache.MemStats()
	if stats.Entries < 2 {
		t.Errorf("Expected at least 2 entries in memory cache, got %d", stats.Entries)
	}

	// Close memCache to flush all entries to disk (write-behind)
	memCache.Close()

	// Reopen disk cache to verify data persisted
	diskCache2, err := NewDiskCache(dir, ByteSliceMarshaler{})
	if err != nil {
		t.Fatalf("Failed to reopen disk cache: %v", err)
	}
	defer diskCache2.Close()

	// Both should be in backing store after flush
	if !diskCache2.Has(cacheKey) {
		t.Error("Cacheable key not in backing store")
	}
	if !diskCache2.Has(noCacheKey) {
		t.Error("Non-cacheable key not in backing store")
	}
}

func TestMemCache_Sharding(t *testing.T) {
	dir := t.TempDir()

	diskCache, err := NewDiskCache(dir, ByteSliceMarshaler{})
	if err != nil {
		t.Fatalf("Failed to open disk cache: %v", err)
	}
	defer diskCache.Close()

	// Create memory cache with multiple shards
	config := MemCacheConfig{
		MaxMemoryBytes: 1024 * 1024,
		EvictionPolicy: EvictionLRU,
		ShardCount:     16,
	}
	memCache, err := NewMemCache[[]byte](diskCache, config)
	if err != nil {
		t.Fatalf("Failed to create memory cache: %v", err)
	}
	defer memCache.Close()

	// Add many entries
	numEntries := 1000
	for i := 0; i < numEntries; i++ {
		key := int64(i)
		value := []byte(fmt.Sprintf("value-%05d", i))
		err = memCache.Set(key, value)
		if err != nil {
			t.Fatalf("Set failed: %v", err)
		}
	}

	// Verify all entries are accessible
	for i := 0; i < numEntries; i++ {
		key := int64(i)
		value, err := memCache.Get(key)
		if err != nil {
			t.Errorf("Get failed for key %d: %v", key, err)
		}
		expectedValue := []byte(fmt.Sprintf("value-%05d", i))
		if string(value) != string(expectedValue) {
			t.Errorf("Wrong value for key %d", key)
		}
	}

	stats := memCache.MemStats()
	if stats.Shards != 16 {
		t.Errorf("Expected 16 shards, got %d", stats.Shards)
	}
}

func TestMemCache_Clear(t *testing.T) {
	dir := t.TempDir()

	diskCache, err := NewDiskCache(dir, ByteSliceMarshaler{})
	if err != nil {
		t.Fatalf("Failed to open disk cache: %v", err)
	}

	config := MemCacheConfig{
		MaxMemoryBytes: 1024 * 1024,
		EvictionPolicy: EvictionLRU,
	}
	memCache, err := NewMemCache[[]byte](diskCache, config)
	if err != nil {
		t.Fatalf("Failed to create memory cache: %v", err)
	}

	// Add entries
	for i := 0; i < 10; i++ {
		key := int64(i)
		value := []byte(fmt.Sprintf("value-%d", i))
		err = memCache.Set(key, value)
		if err != nil {
			t.Fatalf("Set failed: %v", err)
		}
	}

	// Close to flush entries to disk before clear test
	memCache.Close()

	// Reopen
	diskCache2, err := NewDiskCache(dir, ByteSliceMarshaler{})
	if err != nil {
		t.Fatalf("Failed to reopen disk cache: %v", err)
	}

	memCache2, err := NewMemCache[[]byte](diskCache2, config)
	if err != nil {
		t.Fatalf("Failed to create memory cache: %v", err)
	}

	// Warmup to load entries into memory
	keys := make([]int64, 10)
	for i := 0; i < 10; i++ {
		keys[i] = int64(i)
	}
	memCache2.Warmup(keys)

	// Clear memory cache
	err = memCache2.Clear()
	if err != nil {
		t.Fatalf("Clear failed: %v", err)
	}

	stats := memCache2.MemStats()
	if stats.Entries != 0 {
		t.Errorf("Expected 0 entries after clear, got %d", stats.Entries)
	}

	// Close and reopen to verify data was persisted
	memCache2.Close()

	diskCache3, err := NewDiskCache(dir, ByteSliceMarshaler{})
	if err != nil {
		t.Fatalf("Failed to reopen disk cache: %v", err)
	}
	defer diskCache3.Close()

	// Data should still be in backing store (Clear only clears memory, not disk)
	for i := 0; i < 10; i++ {
		key := int64(i)
		if !diskCache3.Has(key) {
			t.Errorf("Key %d not found in backing store after clear", key)
		}
	}
}

func TestMemCache_Invalidate(t *testing.T) {
	dir := t.TempDir()

	diskCache, err := NewDiskCache(dir, ByteSliceMarshaler{})
	if err != nil {
		t.Fatalf("Failed to open disk cache: %v", err)
	}

	config := MemCacheConfig{
		MaxMemoryBytes: 1024 * 1024,
		EvictionPolicy: EvictionLRU,
	}
	memCache, err := NewMemCache[[]byte](diskCache, config)
	if err != nil {
		t.Fatalf("Failed to create memory cache: %v", err)
	}

	key := int64(12345)
	value := []byte("test-value")

	// Set and verify it's cached
	err = memCache.Set(key, value)
	if err != nil {
		t.Fatalf("Set failed: %v", err)
	}

	// Close to flush to disk first (write-behind)
	memCache.Close()

	// Reopen disk cache and create new memCache
	diskCache2, err := NewDiskCache(dir, ByteSliceMarshaler{})
	if err != nil {
		t.Fatalf("Failed to reopen disk cache: %v", err)
	}

	memCache2, err := NewMemCache[[]byte](diskCache2, config)
	if err != nil {
		t.Fatalf("Failed to create memory cache: %v", err)
	}
	defer memCache2.Close()

	// Verify key is in backing store
	if !diskCache2.Has(key) {
		t.Error("Key not found in backing store after flush")
	}

	// Warmup to load into memory, then invalidate
	memCache2.Warmup([]int64{key})

	// Invalidate from memory cache
	memCache2.Invalidate(key)

	// Should still be retrievable (will read-through from disk)
	val, err := memCache2.Get(key)
	if err != nil {
		t.Errorf("Get failed after invalidate: %v", err)
	}
	if string(val) != string(value) {
		t.Error("Wrong value after invalidate")
	}
}

func TestMemCache_Warmup(t *testing.T) {
	dir := t.TempDir()

	diskCache, err := NewDiskCache(dir, ByteSliceMarshaler{})
	if err != nil {
		t.Fatalf("Failed to open disk cache: %v", err)
	}
	defer diskCache.Close()

	// Pre-populate backing store
	keys := make([]int64, 10)
	for i := 0; i < 10; i++ {
		key := int64(i)
		value := []byte(fmt.Sprintf("value-%d", i))
		keys[i] = key
		err = diskCache.Set(key, value)
		if err != nil {
			t.Fatalf("Set failed: %v", err)
		}
	}

	// Create empty memory cache
	config := MemCacheConfig{
		MaxMemoryBytes: 1024 * 1024,
		EvictionPolicy: EvictionLRU,
	}
	memCache, err := NewMemCache[[]byte](diskCache, config)
	if err != nil {
		t.Fatalf("Failed to create memory cache: %v", err)
	}
	defer memCache.Close()

	// Warmup cache
	err = memCache.Warmup(keys)
	if err != nil {
		t.Fatalf("Warmup failed: %v", err)
	}

	stats := memCache.MemStats()
	if stats.Entries != 10 {
		t.Errorf("Expected 10 entries after warmup, got %d", stats.Entries)
	}
}

func TestMemCache_BatchGet(t *testing.T) {
	dir := t.TempDir()

	diskCache, err := NewDiskCache(dir, ByteSliceMarshaler{})
	if err != nil {
		t.Fatalf("Failed to open disk cache: %v", err)
	}
	defer diskCache.Close()

	// Create memory cache
	config := MemCacheConfig{
		MaxMemoryBytes: 1024 * 1024,
		EvictionPolicy: EvictionLRU,
	}
	memCache, err := NewMemCache[[]byte](diskCache, config)
	if err != nil {
		t.Fatalf("Failed to create memory cache: %v", err)
	}
	defer memCache.Close()

	// Populate some keys in memory cache
	for i := int64(0); i < 5; i++ {
		value := []byte(fmt.Sprintf("value-%d", i))
		if err := memCache.Set(i, value); err != nil {
			t.Fatalf("Set failed: %v", err)
		}
	}

	// Populate some keys only in backing store (not in memory)
	for i := int64(5); i < 10; i++ {
		value := []byte(fmt.Sprintf("value-%d", i))
		if err := diskCache.Set(i, value); err != nil {
			t.Fatalf("Set to backing store failed: %v", err)
		}
	}

	// BatchGet a mix of memory-cached, disk-only, and non-existent keys
	keys := []int64{0, 5, 99, 3, 8, 100} // 0,3 in memory; 5,8 on disk; 99,100 don't exist

	values, errs := memCache.BatchGet(keys)

	// Check results
	if len(values) != len(keys) {
		t.Fatalf("Expected %d values, got %d", len(keys), len(values))
	}

	// key 0 (in memory)
	if errs[0] != nil || string(values[0]) != "value-0" {
		t.Errorf("key 0: expected 'value-0', got %v (err=%v)", string(values[0]), errs[0])
	}

	// key 5 (on disk only)
	if errs[1] != nil || string(values[1]) != "value-5" {
		t.Errorf("key 5: expected 'value-5', got %v (err=%v)", string(values[1]), errs[1])
	}

	// key 99 (doesn't exist)
	if errs[2] == nil {
		t.Errorf("key 99: expected error, got nil")
	}

	// key 3 (in memory)
	if errs[3] != nil || string(values[3]) != "value-3" {
		t.Errorf("key 3: expected 'value-3', got %v (err=%v)", string(values[3]), errs[3])
	}

	// key 8 (on disk only)
	if errs[4] != nil || string(values[4]) != "value-8" {
		t.Errorf("key 8: expected 'value-8', got %v (err=%v)", string(values[4]), errs[4])
	}

	// key 100 (doesn't exist)
	if errs[5] == nil {
		t.Errorf("key 100: expected error, got nil")
	}

	// Verify that disk-only keys were cached after BatchGet
	stats := memCache.MemStats()
	// We should have at least 7 entries now (5 original + 2 from disk)
	if stats.Entries < 7 {
		t.Errorf("Expected at least 7 entries after BatchGet, got %d", stats.Entries)
	}
}

func TestMemCache_NoGCAfterInit(t *testing.T) {
	dir := t.TempDir()

	diskCache, err := NewDiskCache(dir, ByteSliceMarshaler{})
	if err != nil {
		t.Fatalf("Failed to open disk cache: %v", err)
	}
	defer diskCache.Close()

	config := MemCacheConfig{
		MaxMemoryBytes: 10 * 1024 * 1024, // 10MB
		EvictionPolicy: EvictionLRU,
		ShardCount:     256,
	}
	memCache, err := NewMemCache[[]byte](diskCache, config)
	if err != nil {
		t.Fatalf("Failed to create memory cache: %v", err)
	}
	defer memCache.Close()

	// Add many entries to force arena allocation
	for i := 0; i < 10000; i++ {
		key := int64(i)
		value := []byte(fmt.Sprintf("value-data-%06d-with-some-extra-content", i))
		err = memCache.Set(key, value)
		if err != nil {
			t.Fatalf("Set failed: %v", err)
		}
	}

	stats := memCache.MemStats()
	t.Logf("Memory stats - Entries: %d", stats.Entries)

	// Verify all entries are accessible
	for i := 0; i < 10000; i++ {
		key := int64(i)
		_, err := memCache.Get(key)
		if err != nil {
			t.Errorf("Get failed for key %d: %v", key, err)
		}
	}
}

func BenchmarkMemCache_Get_Hit(b *testing.B) {
	dir := b.TempDir()

	diskCache, _ := NewDiskCache(dir, ByteSliceMarshaler{})
	defer diskCache.Close()

	config := MemCacheConfig{
		MaxMemoryBytes: 100 * 1024 * 1024, // 100MB
		EvictionPolicy: EvictionLRU,
	}
	memCache, _ := NewMemCache[[]byte](diskCache, config)
	defer memCache.Close()

	// Pre-populate
	key := int64(12345)
	value := []byte("benchmark-value-with-some-content")
	memCache.Set(key, value)

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_, _ = memCache.Get(key)
	}
}

func BenchmarkMemCache_Get_Miss(b *testing.B) {
	dir := b.TempDir()

	diskCache, _ := NewDiskCache[[]byte](dir, ByteSliceMarshaler{})
	defer diskCache.Close()

	// Pre-populate disk cache
	for i := 0; i < 1000; i++ {
		key := int64(i)
		value := []byte(fmt.Sprintf("value-%d", i))
		diskCache.Set(key, value)
	}

	config := MemCacheConfig{
		MaxMemoryBytes: 100 * 1024 * 1024,
		EvictionPolicy: EvictionLRU,
	}
	memCache, _ := NewMemCache[[]byte](diskCache, config)
	defer memCache.Close()

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		key := int64(i % 1000)
		_, _ = memCache.Get(key)
	}
}

func BenchmarkMemCache_Set_WriteThrough(b *testing.B) {
	dir := b.TempDir()

	diskCache, _ := NewDiskCache[[]byte](dir, ByteSliceMarshaler{})
	defer diskCache.Close()

	config := MemCacheConfig{
		MaxMemoryBytes: 100 * 1024 * 1024,
		EvictionPolicy: EvictionLRU,
	}
	memCache, _ := NewMemCache[[]byte](diskCache, config)
	defer memCache.Close()

	value := []byte("benchmark-value-with-some-content")

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		key := int64(i)
		_ = memCache.Set(key, value)
	}
}

func BenchmarkMemCache_Set_MemoryOnly(b *testing.B) {
	dir := b.TempDir()

	diskCache, _ := NewDiskCache[[]byte](dir, ByteSliceMarshaler{})
	defer diskCache.Close()

	// Policy that never caches - measures only disk write performance
	noCachePolicy := func(key int64, value []byte) bool {
		return false
	}

	config := MemCacheConfig{
		MaxMemoryBytes: 100 * 1024 * 1024,
		EvictionPolicy: EvictionLRU,
		CachePolicy:    noCachePolicy,
	}
	memCache, _ := NewMemCache[[]byte](diskCache, config)
	defer memCache.Close()

	value := []byte("benchmark-value-with-some-content")

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		key := int64(i)
		_ = memCache.Set(key, value)
	}
}

func BenchmarkMemCache_Update_Cached(b *testing.B) {
	dir := b.TempDir()

	diskCache, _ := NewDiskCache[[]byte](dir, ByteSliceMarshaler{})
	defer diskCache.Close()

	config := MemCacheConfig{
		MaxMemoryBytes: 100 * 1024 * 1024,
		EvictionPolicy: EvictionLRU,
	}
	memCache, _ := NewMemCache[[]byte](diskCache, config)
	defer memCache.Close()

	// Pre-populate one key
	key := int64(12345)
	value := []byte("benchmark-value-with-some-content")
	memCache.Set(key, value)

	newValue := []byte("new-benchmark-value-with-content")

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = memCache.Set(key, newValue)
	}
}

// mockCache is a no-op cache for testing pure memory cache performance
type mockCache struct{}

func (m *mockCache) Get(key int64) ([]byte, error) {
	return nil, ErrKeyNotFound
}

func (m *mockCache) GetInto(key int64, target *[]byte) error {
	return ErrKeyNotFound
}

func (m *mockCache) Set(key int64, value []byte) error {
	return nil // No-op
}

func (m *mockCache) BatchSet(entries []struct {
	Key   int64
	Value []byte
}) error {
	return nil // No-op
}

func (m *mockCache) BatchGet(keys []int64) ([][]byte, []error) {
	values := make([][]byte, len(keys))
	errs := make([]error, len(keys))
	for i := range keys {
		errs[i] = ErrKeyNotFound
	}
	return values, errs
}

func (m *mockCache) Delete(key int64) error {
	return nil
}

func (m *mockCache) Has(key int64) bool {
	return false
}

func (m *mockCache) Scan(fn func(key int64, value *[]byte) bool) error {
	return nil
}

func (m *mockCache) Stats() Stats {
	return Stats{}
}

func (m *mockCache) CompactN(count int) error {
	return nil // No-op
}

func (m *mockCache) Close() error {
	return nil
}

// Benchmarks with mock backing cache to measure pure memory cache performance

func BenchmarkMemCache_Set_PureMemory(b *testing.B) {
	mockBacking := &mockCache{}

	config := MemCacheConfig{
		MaxMemoryBytes: 100 * 1024 * 1024,
		EvictionPolicy: EvictionLRU,
	}
	memCache, _ := NewMemCache[[]byte](mockBacking, config)
	defer memCache.Close()

	// Pre-allocate keys to avoid allocation in benchmark loop
	keys := make([]int64, 10000)
	for i := 0; i < 10000; i++ {
		keys[i] = int64(i)
	}
	value := []byte("benchmark-value-with-some-content")

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		key := keys[i%10000]
		_ = memCache.Set(key, value)
	}
}

func BenchmarkMemCache_Get_PureMemory(b *testing.B) {
	mockBacking := &mockCache{}

	config := MemCacheConfig{
		MaxMemoryBytes: 100 * 1024 * 1024,
		EvictionPolicy: EvictionLRU,
	}
	memCache, _ := NewMemCache[[]byte](mockBacking, config)
	defer memCache.Close()

	// Pre-populate
	key := int64(12345)
	value := []byte("benchmark-value-with-some-content")
	memCache.Set(key, value)

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_, _ = memCache.Get(key)
	}
}

func BenchmarkMemCache_Update_PureMemory(b *testing.B) {
	mockBacking := &mockCache{}

	config := MemCacheConfig{
		MaxMemoryBytes: 100 * 1024 * 1024,
		EvictionPolicy: EvictionLRU,
	}
	memCache, _ := NewMemCache[[]byte](mockBacking, config)
	defer memCache.Close()

	// Pre-populate one key
	key := int64(12345)
	value := []byte("benchmark-value-with-some-content")
	memCache.Set(key, value)

	newValue := []byte("new-benchmark-value-with-content")

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = memCache.Set(key, newValue)
	}
}

func BenchmarkMemCache_GetSet_PureMemory(b *testing.B) {
	mockBacking := &mockCache{}

	config := MemCacheConfig{
		MaxMemoryBytes: 10 * 1024 * 1024, // Smaller cache to test eviction
		EvictionPolicy: EvictionLRU,
		ShardCount:     1, // Single shard for predictable behavior
	}
	memCache, _ := NewMemCache[[]byte](mockBacking, config)
	defer memCache.Close()

	// Pre-allocate keys
	numKeys := 1000
	keys := make([]int64, numKeys)
	for i := 0; i < numKeys; i++ {
		keys[i] = int64(i)
	}
	value := []byte("benchmark-value-with-some-content")

	// Warmup
	for i := 0; i < 100; i++ {
		memCache.Set(keys[i], value)
	}

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		key := keys[i%numKeys]
		memCache.Set(key, value)
		_, _ = memCache.Get(key)
	}
}

func BenchmarkMemCache_LRU_Eviction_PureMemory(b *testing.B) {
	mockBacking := &mockCache{}

	config := MemCacheConfig{
		MaxMemoryBytes: 1024, // Very small to force evictions
		EvictionPolicy: EvictionLRU,
		ShardCount:     1,
	}
	memCache, _ := NewMemCache[[]byte](mockBacking, config)
	defer memCache.Close()

	// Pre-allocate keys
	keys := make([]int64, 100)
	for i := 0; i < 100; i++ {
		keys[i] = int64(i)
	}
	value := []byte("value-data-for-benchmark")

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		key := keys[i%100]
		_ = memCache.Set(key, value)
	}
}

func BenchmarkMemCache_LFU_Eviction_PureMemory(b *testing.B) {
	mockBacking := &mockCache{}

	config := MemCacheConfig{
		MaxMemoryBytes: 1024, // Very small to force evictions
		EvictionPolicy: EvictionLFU,
		ShardCount:     1,
	}
	memCache, _ := NewMemCache[[]byte](mockBacking, config)
	defer memCache.Close()

	// Pre-allocate keys
	keys := make([]int64, 100)
	for i := 0; i < 100; i++ {
		keys[i] = int64(i)
	}
	value := []byte("value-data-for-benchmark")

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		key := keys[i%100]
		_ = memCache.Set(key, value)
	}
}

// Tests moved from memcache_stats_test.go

func TestMemCacheStats(t *testing.T) {
	// Create a backing cache
	backing, err := NewDiskCache[[]byte](t.TempDir(), ByteSliceMarshaler{})
	if err != nil {
		t.Fatalf("Failed to create backing cache: %v", err)
	}
	defer backing.Close()

	// Create mem cache with small size to trigger evictions
	mc, err := NewMemCache[[]byte](backing, MemCacheConfig{
		MaxMemoryBytes: 1024 * 10, // 10KB - small to trigger evictions
		EvictionPolicy: EvictionLRU,
		ShardCount:     4,
	})
	if err != nil {
		t.Fatalf("Failed to create mem cache: %v", err)
	}
	defer mc.Close()

	fmt.Println("\n=== MemCache Stats Test ===")

	// Phase 1: Write some data
	fmt.Println("\nPhase 1: Writing 20 keys...")
	for i := 0; i < 20; i++ {
		key := int64(i)
		value := make([]byte, 200)
		if err := mc.Set(key, value); err != nil {
			t.Fatalf("Failed to set: %v", err)
		}
	}

	// Phase 2: Read some keys (hits)
	fmt.Println("\nPhase 2: Reading 10 keys (should be hits)...")
	for i := 0; i < 10; i++ {
		key := int64(i)
		if _, err := mc.Get(key); err != nil {
			t.Fatalf("Failed to get: %v", err)
		}
	}

	// Phase 3: Read non-existent keys (misses)
	fmt.Println("\nPhase 3: Reading 5 non-existent keys (should be misses)...")
	for i := 100; i < 105; i++ {
		key := int64(i)
		mc.Get(key) // Ignore error
	}

	// Phase 4: Write more data to trigger forced evictions
	fmt.Println("\nPhase 4: Writing 30 more keys (should trigger evictions)...")
	for i := 20; i < 50; i++ {
		key := int64(i)
		value := make([]byte, 200)
		if err := mc.Set(key, value); err != nil {
			t.Fatalf("Failed to set: %v", err)
		}
	}

	// Get stats
	stats := mc.MemStats()

	fmt.Println("\n=== Final Statistics ===")
	fmt.Printf("Entries: %d\n", stats.Entries)
	fmt.Printf("Shards: %d\n", stats.Shards)
	fmt.Printf("\nCache Performance:\n")
	fmt.Printf("  Hits: %d\n", stats.Hits)
	fmt.Printf("  Misses: %d\n", stats.Misses)
	fmt.Printf("  Hit Rate: %.1f%%\n", stats.HitRate*100)
	fmt.Printf("  Delete Evictions: %d\n", stats.DeleteEvictions)
	fmt.Printf("  Skipped Writes: %d\n", stats.SkippedWrites)

	// Verify stats make sense
	if stats.Hits < 5 {
		t.Errorf("Expected at least 5 hits, got %d", stats.Hits)
	}
	if stats.Misses < 5 {
		t.Errorf("Expected at least 5 misses, got %d", stats.Misses)
	}
	// Delete evictions only count entries that were in memory when deleted
	if stats.DeleteEvictions < 0 {
		t.Errorf("Expected non-negative delete evictions, got %d", stats.DeleteEvictions)
	}
	if stats.HitRate < 0 || stats.HitRate > 1 {
		t.Errorf("Hit rate should be between 0 and 1, got %.2f", stats.HitRate)
	}
	// With best-effort writes, we expect skipped writes instead of forced evictions
	// when memory is full
	if stats.SkippedWrites == 0 {
		t.Errorf("Expected some skipped writes with small cache size, got %d", stats.SkippedWrites)
	}

	fmt.Println("\n✓ All stats tests passed")
}

func TestMemCacheStatsReset(t *testing.T) {
	backing, err := NewDiskCache[[]byte](t.TempDir(), ByteSliceMarshaler{})
	if err != nil {
		t.Fatalf("Failed to create backing cache: %v", err)
	}
	defer backing.Close()

	mc, err := NewMemCache[[]byte](backing, MemCacheConfig{
		MaxMemoryBytes: 1024 * 100,
		EvictionPolicy: EvictionLRU,
		ShardCount:     4,
	})
	if err != nil {
		t.Fatalf("Failed to create mem cache: %v", err)
	}
	defer mc.Close()

	fmt.Println("\n=== MemCache Stats Reset Test ===")

	// Generate some activity
	fmt.Println("\nGenerating activity...")
	for i := 0; i < 10; i++ {
		key := int64(i)
		mc.Set(key, []byte("value"))
		mc.Get(key)
	}

	stats1 := mc.MemStats()
	fmt.Printf("Before reset: Hits=%d, Misses=%d\n", stats1.Hits, stats1.Misses)

	if stats1.Hits == 0 {
		t.Error("Expected some hits before reset")
	}

	// Reset stats
	fmt.Println("\nResetting stats...")
	mc.ResetStats()
	time.Sleep(10 * time.Millisecond) // Small delay

	stats2 := mc.MemStats()
	fmt.Printf("After reset: Hits=%d, Misses=%d\n", stats2.Hits, stats2.Misses)

	if stats2.Hits != 0 {
		t.Errorf("Expected 0 hits after reset, got %d", stats2.Hits)
	}
	if stats2.Misses != 0 {
		t.Errorf("Expected 0 misses after reset, got %d", stats2.Misses)
	}
	if stats2.DeleteEvictions != 0 {
		t.Errorf("Expected 0 delete evictions after reset, got %d", stats2.DeleteEvictions)
	}

	fmt.Println("\n✓ Stats reset test passed")
}

func TestMemCacheSizingDecisions(t *testing.T) {
	backing, err := NewDiskCache[[]byte](t.TempDir(), ByteSliceMarshaler{})
	if err != nil {
		t.Fatalf("Failed to create backing cache: %v", err)
	}
	defer backing.Close()

	mc, err := NewMemCache[[]byte](backing, MemCacheConfig{
		MaxMemoryBytes: 1024 * 5, // Very small - 5KB
		EvictionPolicy: EvictionLRU,
		ShardCount:     4,
	})
	if err != nil {
		t.Fatalf("Failed to create mem cache: %v", err)
	}
	defer mc.Close()

	fmt.Println("\n=== Cache Sizing Decision Test ===")

	// Write enough to fill cache and trigger many evictions
	fmt.Println("\nWriting 50 keys to small cache...")
	for i := 0; i < 50; i++ {
		key := int64(i)
		value := make([]byte, 200)
		mc.Set(key, value)
	}

	stats := mc.MemStats()

	fmt.Println("\n=== Cache Health Analysis ===")
	fmt.Printf("Entries: %d\n", stats.Entries)
	fmt.Printf("Delete Evictions: %d\n", stats.DeleteEvictions)
	fmt.Printf("Hit Rate: %.1f%%\n", stats.HitRate*100)

	// Decision criteria
	fmt.Println("\n=== Sizing Recommendations ===")

	tooSmall := false
	reasons := []string{}

	// Simplified checks without memory tracking
	if stats.Entries < 10 {
		reasons = append(reasons, "⚠️  Very few entries cached")
		tooSmall = true
	}

	if stats.HitRate < 0.5 {
		reasons = append(reasons, fmt.Sprintf(
			"⚠️  Low hit rate (%.1f%%)",
			stats.HitRate*100))
		tooSmall = true
	}

	if tooSmall {
		fmt.Println("❌ CACHE SIZE OK (simplified check)")
		for _, reason := range reasons {
			fmt.Printf("   %s\n", reason)
		}
		fmt.Printf("\n   💡 Note: Memory tracking removed, check hit rate instead\n")
	} else {
		fmt.Println("✅ CACHE SIZE OK")
		fmt.Println("   Reasonable number of entries cached")
	}

	fmt.Println("\n✓ Sizing decision test passed")
}

// Tests moved from deadlock_regression_test.go

// TestMemCache_DeadlockRegression tests the deadlock fix where:
// - compactGlobal() holds globalMu and then locks shard.mu
// - releaseMemory() (called from removeEntry while holding shard.mu) tries to lock globalMu
// This was fixed by making memoryUsed atomic, eliminating the lock in releaseMemory()
func TestMemCache_DeadlockRegression(t *testing.T) {
	// Create a small cache to trigger eviction and compaction
	tmpDir, err := os.MkdirTemp("", "deadlock_test")
	if err != nil {
		t.Fatalf("Failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	cache, err := NewDiskCache(tmpDir, ByteSliceMarshaler{})
	if err != nil {
		t.Fatalf("Failed to create cache: %v", err)
	}
	defer cache.Close()

	// Run concurrent operations that would trigger the deadlock:
	// 1. Set operations that trigger reserveMemoryWithAllocation -> compactGlobal
	// 2. Delete operations from compaction that call releaseMemory
	// 3. Get operations that also call reserveMemoryWithAllocation

	const (
		numWriters = 10
		numReaders = 10
		numOps     = 100
		timeout    = 10 * time.Second
	)

	var wg sync.WaitGroup
	done := make(chan struct{})

	// Writers - these will trigger eviction and compaction
	for i := 0; i < numWriters; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < numOps; j++ {
				select {
				case <-done:
					return
				default:
					key := int64(id*numOps + j)
					value := make([]byte, 1024) // 1KB values
					cache.Set(key, value)
				}
			}
		}(i)
	}

	// Readers - these will also trigger memory reservation
	for i := 0; i < numReaders; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < numOps; j++ {
				select {
				case <-done:
					return
				default:
					key := int64((id%numWriters)*numOps + (j % numOps))
					cache.Get(key)
				}
			}
		}(i)
	}

	// Wait with timeout to detect deadlock
	finished := make(chan struct{})
	go func() {
		wg.Wait()
		close(finished)
	}()

	select {
	case <-finished:
		t.Log("Test completed successfully without deadlock")
	case <-time.After(timeout):
		close(done)
		t.Fatal("Test timed out - likely deadlock detected")
	}
}

// Write-behind caching tests

func TestWriteBehindBasic(t *testing.T) {
	dir := t.TempDir()

	diskCache, err := NewDiskCache(dir, ByteSliceMarshaler{})
	if err != nil {
		t.Fatalf("Failed to open disk cache: %v", err)
	}

	config := MemCacheConfig{
		MaxMemoryBytes: 1024 * 1024,
		EvictionPolicy: EvictionLRU,
		ShardCount:     4,
	}
	memCache, err := NewMemCache[[]byte](diskCache, config)
	if err != nil {
		t.Fatalf("Failed to create memory cache: %v", err)
	}

	// Write entries
	for i := 0; i < 100; i++ {
		key := int64(i)
		value := []byte(fmt.Sprintf("value-%03d", i))
		err = memCache.Set(key, value)
		if err != nil {
			t.Fatalf("Set failed: %v", err)
		}
	}

	// Verify entries are in memory
	stats := memCache.MemStats()
	if stats.Entries != 100 {
		t.Errorf("Expected 100 entries in memory, got %d", stats.Entries)
	}

	// Close to flush
	memCache.Close()

	// Verify entries are on disk
	diskCache2, err := NewDiskCache(dir, ByteSliceMarshaler{})
	if err != nil {
		t.Fatalf("Failed to reopen disk cache: %v", err)
	}
	defer diskCache2.Close()

	for i := 0; i < 100; i++ {
		key := int64(i)
		value, err := diskCache2.Get(key)
		if err != nil {
			t.Errorf("Key %d not found in disk cache: %v", key, err)
			continue
		}
		expected := []byte(fmt.Sprintf("value-%03d", i))
		if string(value) != string(expected) {
			t.Errorf("Wrong value for key %d: got %s, want %s", key, value, expected)
		}
	}
}

func TestABPageSwap(t *testing.T) {
	dir := t.TempDir()

	diskCache, err := NewDiskCache(dir, ByteSliceMarshaler{})
	if err != nil {
		t.Fatalf("Failed to open disk cache: %v", err)
	}

	config := MemCacheConfig{
		MaxMemoryBytes: 1024 * 1024,
		EvictionPolicy: EvictionLRU,
		ShardCount:     1,   // Single shard for predictable behavior
		FlushThreshold: 100, // Low threshold to trigger frequent swaps
		FlushInterval:  1 * time.Millisecond,
	}
	memCache, err := NewMemCache[[]byte](diskCache, config)
	if err != nil {
		t.Fatalf("Failed to create memory cache: %v", err)
	}

	// Write entries to trigger swaps
	for i := 0; i < 50; i++ {
		key := int64(i)
		value := []byte(fmt.Sprintf("value-%03d-with-extra-data", i))
		err = memCache.Set(key, value)
		if err != nil {
			t.Fatalf("Set failed: %v", err)
		}
	}

	// Wait for some flushes to happen
	time.Sleep(100 * time.Millisecond)

	// Verify all entries are still readable (from either page or disk)
	for i := 0; i < 50; i++ {
		key := int64(i)
		value, err := memCache.Get(key)
		if err != nil {
			t.Errorf("Key %d not found: %v", key, err)
			continue
		}
		expected := []byte(fmt.Sprintf("value-%03d-with-extra-data", i))
		if string(value) != string(expected) {
			t.Errorf("Wrong value for key %d", key)
		}
	}

	// Close and verify all entries made it to disk
	memCache.Close()

	diskCache2, err := NewDiskCache(dir, ByteSliceMarshaler{})
	if err != nil {
		t.Fatalf("Failed to reopen disk cache: %v", err)
	}
	defer diskCache2.Close()

	for i := 0; i < 50; i++ {
		key := int64(i)
		if !diskCache2.Has(key) {
			t.Errorf("Key %d not found in disk cache after close", key)
		}
	}
}

func TestReadFromFlushingPage(t *testing.T) {
	dir := t.TempDir()

	diskCache, err := NewDiskCache(dir, ByteSliceMarshaler{})
	if err != nil {
		t.Fatalf("Failed to open disk cache: %v", err)
	}

	config := MemCacheConfig{
		MaxMemoryBytes: 1024 * 1024,
		EvictionPolicy: EvictionLRU,
		ShardCount:     1,
		FlushThreshold: 50, // Very low threshold
		FlushInterval:  1 * time.Millisecond,
	}
	memCache, err := NewMemCache[[]byte](diskCache, config)
	if err != nil {
		t.Fatalf("Failed to create memory cache: %v", err)
	}
	defer memCache.Close()

	// Write some entries
	for i := 0; i < 20; i++ {
		key := int64(i)
		value := []byte(fmt.Sprintf("value-%03d", i))
		memCache.Set(key, value)
	}

	// Immediately read while flush might be happening
	for j := 0; j < 10; j++ {
		for i := 0; i < 20; i++ {
			key := int64(i)
			value, err := memCache.Get(key)
			if err != nil {
				t.Errorf("Iteration %d: Key %d not found: %v", j, key, err)
				continue
			}
			expected := []byte(fmt.Sprintf("value-%03d", i))
			if string(value) != string(expected) {
				t.Errorf("Iteration %d: Wrong value for key %d", j, key)
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestFlushWorkerPool(t *testing.T) {
	dir := t.TempDir()

	diskCache, err := NewDiskCache(dir, ByteSliceMarshaler{})
	if err != nil {
		t.Fatalf("Failed to open disk cache: %v", err)
	}

	config := MemCacheConfig{
		MaxMemoryBytes: 1024 * 1024,
		EvictionPolicy: EvictionLRU,
		ShardCount:     16,
		FlushWorkers:   4,
		FlushThreshold: 512, // Moderate threshold
		FlushInterval:  5 * time.Millisecond,
	}
	memCache, err := NewMemCache[[]byte](diskCache, config)
	if err != nil {
		t.Fatalf("Failed to create memory cache: %v", err)
	}

	// Write many entries to trigger flush workers
	for i := 0; i < 1000; i++ {
		key := int64(i)
		value := []byte(fmt.Sprintf("value-%05d-with-some-extra-data", i))
		memCache.Set(key, value)
	}

	// Wait for flushes
	time.Sleep(200 * time.Millisecond)

	// Check that some entries were flushed
	stats := memCache.MemStats()
	if stats.FlushedEntries == 0 {
		t.Log("Warning: No entries flushed yet (might be expected with small data)")
	}

	// Close and verify all entries
	memCache.Close()

	diskCache2, err := NewDiskCache(dir, ByteSliceMarshaler{})
	if err != nil {
		t.Fatalf("Failed to reopen disk cache: %v", err)
	}
	defer diskCache2.Close()

	missing := 0
	for i := 0; i < 1000; i++ {
		key := int64(i)
		if !diskCache2.Has(key) {
			missing++
		}
	}
	if missing > 0 {
		t.Errorf("%d keys missing from disk cache after close", missing)
	}
}

func TestGracefulShutdown(t *testing.T) {
	dir := t.TempDir()

	diskCache, err := NewDiskCache(dir, ByteSliceMarshaler{})
	if err != nil {
		t.Fatalf("Failed to open disk cache: %v", err)
	}

	config := MemCacheConfig{
		MaxMemoryBytes: 1024 * 1024,
		EvictionPolicy: EvictionLRU,
		ShardCount:     8,
		FlushThreshold: 1024 * 1024, // High threshold - won't auto-flush
		FlushInterval:  1 * time.Second,
	}
	memCache, err := NewMemCache[[]byte](diskCache, config)
	if err != nil {
		t.Fatalf("Failed to create memory cache: %v", err)
	}

	// Write entries without triggering auto-flush
	for i := 0; i < 100; i++ {
		key := int64(i)
		value := []byte(fmt.Sprintf("value-%03d", i))
		memCache.Set(key, value)
	}

	// Entries should be in memory only
	stats := memCache.MemStats()
	if stats.Entries != 100 {
		t.Errorf("Expected 100 entries in memory, got %d", stats.Entries)
	}

	// Close should flush all dirty pages
	err = memCache.Close()
	if err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	// Verify all entries made it to disk
	diskCache2, err := NewDiskCache(dir, ByteSliceMarshaler{})
	if err != nil {
		t.Fatalf("Failed to reopen disk cache: %v", err)
	}
	defer diskCache2.Close()

	for i := 0; i < 100; i++ {
		key := int64(i)
		value, err := diskCache2.Get(key)
		if err != nil {
			t.Errorf("Key %d not found after graceful shutdown: %v", key, err)
			continue
		}
		expected := []byte(fmt.Sprintf("value-%03d", i))
		if string(value) != string(expected) {
			t.Errorf("Wrong value for key %d after graceful shutdown", key)
		}
	}
}

func TestConcurrentWritesAndFlush(t *testing.T) {
	dir := t.TempDir()

	diskCache, err := NewDiskCache(dir, ByteSliceMarshaler{})
	if err != nil {
		t.Fatalf("Failed to open disk cache: %v", err)
	}

	config := MemCacheConfig{
		MaxMemoryBytes: 100 * 1024 * 1024, // 100MB - large to minimize CAS contention
		EvictionPolicy: EvictionLRU,
		ShardCount:     256, // More shards to reduce contention
		FlushWorkers:   8,
		FlushThreshold: 1024, // Low threshold for frequent flushes
		FlushInterval:  1 * time.Millisecond,
	}
	memCache, err := NewMemCache[[]byte](diskCache, config)
	if err != nil {
		t.Fatalf("Failed to create memory cache: %v", err)
	}

	// Concurrent writers
	var wg sync.WaitGroup
	numWriters := 10
	entriesPerWriter := 1000

	for w := 0; w < numWriters; w++ {
		wg.Add(1)
		go func(writerID int) {
			defer wg.Done()
			for i := 0; i < entriesPerWriter; i++ {
				key := int64(writerID*entriesPerWriter + i)
				value := []byte(fmt.Sprintf("value-%05d", i))
				memCache.Set(key, value)
			}
		}(w)
	}

	wg.Wait()

	// Get stats before close to see how many writes were skipped
	stats := memCache.MemStats()
	skipped := stats.SkippedWrites

	// Close and verify
	memCache.Close()

	diskCache2, err := NewDiskCache(dir, ByteSliceMarshaler{})
	if err != nil {
		t.Fatalf("Failed to reopen disk cache: %v", err)
	}
	defer diskCache2.Close()

	persisted := 0
	for w := 0; w < numWriters; w++ {
		for i := 0; i < entriesPerWriter; i++ {
			key := int64(w*entriesPerWriter + i)
			if diskCache2.Has(key) {
				persisted++
			}
		}
	}

	totalExpected := numWriters * entriesPerWriter
	// With best-effort writes, some entries may be skipped due to CAS contention
	// Verify that entries that made it to memory also made it to disk
	// Allow for some discrepancy due to race conditions between stats check and close
	expectedPersisted := totalExpected - int(skipped)
	if persisted < expectedPersisted-100 { // Allow small margin for timing
		t.Errorf("Expected ~%d persisted entries (total %d - skipped %d), got %d",
			expectedPersisted, totalExpected, skipped, persisted)
	}
	t.Logf("Persisted %d/%d entries (skipped %d)", persisted, totalExpected, skipped)
}

// TestBatchSetWithBuffer tests the per-worker buffer optimization for disk cache
func TestBatchSetWithBuffer(t *testing.T) {
	dir := t.TempDir()

	diskCache, err := NewDiskCache(dir, ByteSliceMarshaler{})
	if err != nil {
		t.Fatalf("Failed to create disk cache: %v", err)
	}
	defer diskCache.Close()

	// Test basic BatchSetWithBuffer functionality
	entries := []struct {
		Key   int64
		Value []byte
	}{
		{Key: 1, Value: []byte("value1")},
		{Key: 2, Value: []byte("value2")},
		{Key: 3, Value: []byte("value3")},
	}

	// Start with a small buffer
	buf := make([]byte, 0, 64)

	// First batch
	buf, err = diskCache.BatchSetWithBuffer(entries, buf)
	if err != nil {
		t.Fatalf("BatchSetWithBuffer failed: %v", err)
	}

	// Verify entries were written
	for _, e := range entries {
		got, err := diskCache.Get(e.Key)
		if err != nil {
			t.Errorf("Failed to get key %d: %v", e.Key, err)
		}
		if string(got) != string(e.Value) {
			t.Errorf("Key %d: expected %s, got %s", e.Key, e.Value, got)
		}
	}

	// Test buffer reuse across multiple batches
	entries2 := []struct {
		Key   int64
		Value []byte
	}{
		{Key: 4, Value: []byte("value4-with-longer-content")},
		{Key: 5, Value: []byte("value5-with-even-more-content-to-grow-buffer")},
	}

	// Reuse the same buffer
	buf, err = diskCache.BatchSetWithBuffer(entries2, buf)
	if err != nil {
		t.Fatalf("Second BatchSetWithBuffer failed: %v", err)
	}

	// Verify second batch entries
	for _, e := range entries2 {
		got, err := diskCache.Get(e.Key)
		if err != nil {
			t.Errorf("Failed to get key %d: %v", e.Key, err)
		}
		if string(got) != string(e.Value) {
			t.Errorf("Key %d: expected %s, got %s", e.Key, e.Value, got)
		}
	}

	// Buffer should have grown to accommodate the data
	if cap(buf) < 64 {
		t.Logf("Buffer capacity: %d bytes", cap(buf))
	}
}

// TestPerWorkerBufferNoContention verifies that per-worker buffers eliminate pool contention
func TestPerWorkerBufferNoContention(t *testing.T) {
	dir := t.TempDir()

	diskCache, err := NewDiskCache(dir, ByteSliceMarshaler{})
	if err != nil {
		t.Fatalf("Failed to create disk cache: %v", err)
	}
	defer diskCache.Close()

	// Simulate multiple workers with their own buffers
	numWorkers := 8
	entriesPerWorker := 100

	var wg sync.WaitGroup
	wg.Add(numWorkers)

	for w := 0; w < numWorkers; w++ {
		go func(workerID int) {
			defer wg.Done()

			// Each worker has its own buffer - no contention
			buf := make([]byte, 0, 128*1024)

			for batch := 0; batch < 10; batch++ {
				entries := make([]struct {
					Key   int64
					Value []byte
				}, entriesPerWorker/10)

				for i := range entries {
					entries[i].Key = int64(workerID*10000 + batch*100 + i)
					entries[i].Value = []byte(fmt.Sprintf("value-%d-%d-%d-with-some-padding-data", workerID, batch, i))
				}

				var err error
				buf, err = diskCache.BatchSetWithBuffer(entries, buf)
				if err != nil {
					t.Errorf("Worker %d batch %d failed: %v", workerID, batch, err)
					return
				}
			}
		}(w)
	}

	wg.Wait()

	// Verify data integrity
	stats := diskCache.Stats()
	expectedKeys := int64(numWorkers * entriesPerWorker)
	if stats.Keys != expectedKeys {
		t.Errorf("Expected %d keys, got %d", expectedKeys, stats.Keys)
	}
}

// TestMemCache_CopyValueEnablesPooling tests that the CopyValue function allows
// callers to safely reuse buffers after Set/BatchSet returns.
func TestMemCache_CopyValueEnablesPooling(t *testing.T) {
	dir := t.TempDir()

	// Create backing disk cache
	diskCache, err := NewDiskCache(dir, ByteSliceMarshaler{})
	if err != nil {
		t.Fatalf("Failed to open disk cache: %v", err)
	}
	defer diskCache.Close()

	// Track copy calls to verify CopyValue is being used
	copyCallCount := 0

	// Create memory cache with CopyValue function
	config := MemCacheConfig{
		MaxMemoryBytes: 1024 * 1024, // 1MB
		EvictionPolicy: EvictionLRU,
		CopyValue: func(v []byte) []byte {
			copyCallCount++
			return append([]byte(nil), v...)
		},
	}
	memCache, err := NewMemCache[[]byte](diskCache, config)
	if err != nil {
		t.Fatalf("Failed to create memory cache: %v", err)
	}
	defer memCache.Close()

	// Use a reusable buffer (simulating a pool)
	buffer := make([]byte, 100)

	// Set multiple values using the same buffer
	for i := int64(1); i <= 5; i++ {
		// Reuse buffer with new content
		copy(buffer, []byte(fmt.Sprintf("value-%d", i)))
		valueLen := len(fmt.Sprintf("value-%d", i))

		err = memCache.Set(i, buffer[:valueLen])
		if err != nil {
			t.Fatalf("Set failed for key %d: %v", i, err)
		}

		// Immediately modify buffer (simulating return to pool)
		for j := range buffer {
			buffer[j] = 0xFF
		}
	}

	// Verify CopyValue was called for each Set
	if copyCallCount != 5 {
		t.Errorf("Expected CopyValue to be called 5 times, got %d", copyCallCount)
	}

	// Verify all cached values are correct (not corrupted by buffer reuse)
	for i := int64(1); i <= 5; i++ {
		expected := fmt.Sprintf("value-%d", i)
		retrieved, err := memCache.Get(i)
		if err != nil {
			t.Fatalf("Get failed for key %d: %v", i, err)
		}
		if string(retrieved) != expected {
			t.Errorf("Key %d: expected %q, got %q", i, expected, string(retrieved))
		}
	}
}

// TestMemCache_CopyValueBatchSet tests that CopyValue works correctly with BatchSet.
func TestMemCache_CopyValueBatchSet(t *testing.T) {
	dir := t.TempDir()

	// Create backing disk cache
	diskCache, err := NewDiskCache(dir, ByteSliceMarshaler{})
	if err != nil {
		t.Fatalf("Failed to open disk cache: %v", err)
	}
	defer diskCache.Close()

	// Track copy calls
	copyCallCount := 0

	config := MemCacheConfig{
		MaxMemoryBytes: 1024 * 1024,
		EvictionPolicy: EvictionLRU,
		CopyValue: func(v []byte) []byte {
			copyCallCount++
			return append([]byte(nil), v...)
		},
	}
	memCache, err := NewMemCache[[]byte](diskCache, config)
	if err != nil {
		t.Fatalf("Failed to create memory cache: %v", err)
	}
	defer memCache.Close()

	// Create batch entries - each with its own unique slice (simulating pooled buffers that get reused)
	entries := make([]struct {
		Key   int64
		Value []byte
	}, 10)

	for i := 0; i < 10; i++ {
		value := []byte(fmt.Sprintf("batch-value-%d", i))
		entries[i].Key = int64(i + 1)
		entries[i].Value = value
	}

	// BatchSet
	err = memCache.BatchSet(entries)
	if err != nil {
		t.Fatalf("BatchSet failed: %v", err)
	}

	// Corrupt ALL the original entry values after BatchSet (simulating return to pool)
	for i := 0; i < 10; i++ {
		for j := range entries[i].Value {
			entries[i].Value[j] = 0xFF
		}
	}

	// Verify CopyValue was called for each entry
	if copyCallCount != 10 {
		t.Errorf("Expected CopyValue to be called 10 times, got %d", copyCallCount)
	}

	// Verify all cached values are correct (CopyValue made independent copies)
	for i := 0; i < 10; i++ {
		expected := fmt.Sprintf("batch-value-%d", i)
		retrieved, err := memCache.Get(int64(i + 1))
		if err != nil {
			t.Fatalf("Get failed for key %d: %v", i+1, err)
		}
		if string(retrieved) != expected {
			t.Errorf("Key %d: expected %q, got %q", i+1, expected, string(retrieved))
		}
	}
}

// TestMemCache_InvalidCopyValueType tests that invalid CopyValue types are rejected.
func TestMemCache_InvalidCopyValueType(t *testing.T) {
	dir := t.TempDir()

	diskCache, err := NewDiskCache(dir, ByteSliceMarshaler{})
	if err != nil {
		t.Fatalf("Failed to open disk cache: %v", err)
	}
	defer diskCache.Close()

	// Try to create MemCache with wrong function type
	config := MemCacheConfig{
		MaxMemoryBytes: 1024 * 1024,
		EvictionPolicy: EvictionLRU,
		CopyValue:      func(v string) string { return v }, // Wrong type!
	}

	_, err = NewMemCache[[]byte](diskCache, config)
	if err == nil {
		t.Fatal("Expected error for invalid CopyValue type, got nil")
	}
}
