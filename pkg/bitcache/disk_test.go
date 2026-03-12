package bitcache

import (
	"bytes"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
)

func TestDiskCache_BasicOperations(t *testing.T) {
	// Create temporary directory for test
	tmpDir, err := os.MkdirTemp("", "pebble_test")
	if err != nil {
		t.Fatalf("Failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	// Create cache
	cache, err := NewDiskCache(tmpDir, ByteSliceMarshaler{})
	if err != nil {
		t.Fatalf("Failed to create cache: %v", err)
	}
	defer cache.Close()

	// Test Set and Get with int64 keys
	key := int64(12345)
	value := []byte("test_value")

	err = cache.Set(key, value)
	if err != nil {
		t.Fatalf("Failed to set key: %v", err)
	}

	retrievedValue, err := cache.Get(key)
	if err != nil {
		t.Fatalf("Failed to get key: %v", err)
	}

	if !bytes.Equal(value, retrievedValue) {
		t.Fatalf("Expected %s, got %s", value, retrievedValue)
	}

	// Test Has
	if !cache.Has(key) {
		t.Fatal("Key should exist")
	}

	// Test non-existent key
	_, err = cache.Get(int64(99999))
	if err != ErrKeyNotFound {
		t.Fatalf("Expected ErrKeyNotFound, got %v", err)
	}

	if cache.Has(int64(99999)) {
		t.Fatal("Non-existent key should not exist")
	}
}

func TestDiskCache_Persistence(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "pebble_test")
	if err != nil {
		t.Fatalf("Failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	// Create first cache instance and add data
	cache1, err := NewDiskCache(tmpDir, ByteSliceMarshaler{})
	if err != nil {
		t.Fatalf("Failed to create first cache: %v", err)
	}

	testData := map[int64]string{
		1: "value1",
		2: "value2",
		3: "value3",
	}

	for k, v := range testData {
		err = cache1.Set(k, []byte(v))
		if err != nil {
			t.Fatalf("Failed to set key %d: %v", k, err)
		}
	}

	// Close first cache
	err = cache1.Close()
	if err != nil {
		t.Fatalf("Failed to close first cache: %v", err)
	}

	// Create second cache instance (should load existing data)
	cache2, err := NewDiskCache(tmpDir, ByteSliceMarshaler{})
	if err != nil {
		t.Fatalf("Failed to create second cache: %v", err)
	}
	defer cache2.Close()

	// Verify all data is still there
	for k, v := range testData {
		retrievedValue, err := cache2.Get(k)
		if err != nil {
			t.Fatalf("Failed to get key %d from reloaded cache: %v", k, err)
		}

		if !bytes.Equal([]byte(v), retrievedValue) {
			t.Fatalf("Expected %s, got %s for key %d", v, retrievedValue, k)
		}
	}
}

func TestDiskCache_Stats(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "pebble_test")
	if err != nil {
		t.Fatalf("Failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	cache, err := NewDiskCache(tmpDir, ByteSliceMarshaler{})
	if err != nil {
		t.Fatalf("Failed to create cache: %v", err)
	}
	defer cache.Close()

	// Initial stats should be zero
	stats := cache.Stats()
	if stats.Keys != 0 || stats.Reads != 0 || stats.Writes != 0 || stats.Deletes != 0 {
		t.Fatalf("Initial stats should be zero: %+v", stats)
	}

	// Add some data
	for i := int64(0); i < 5; i++ {
		value := []byte(fmt.Sprintf("value%d", i))
		err = cache.Set(i, value)
		if err != nil {
			t.Fatalf("Failed to set key: %v", err)
		}
	}

	// Check stats after writes
	stats = cache.Stats()
	if stats.Keys != 5 || stats.Writes != 5 {
		t.Fatalf("Expected 5 keys and 5 writes, got: %+v", stats)
	}

	// Perform some reads
	for i := int64(0); i < 3; i++ {
		_, err = cache.Get(i)
		if err != nil {
			t.Fatalf("Failed to get key: %v", err)
		}
	}

	// Check stats after reads
	stats = cache.Stats()
	if stats.Reads != 3 {
		t.Fatalf("Expected 3 reads, got: %+v", stats)
	}
}

func TestDiskCache_LargeValues(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "pebble_test")
	if err != nil {
		t.Fatalf("Failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	cache, err := NewDiskCache(tmpDir, ByteSliceMarshaler{})
	if err != nil {
		t.Fatalf("Failed to create cache: %v", err)
	}
	defer cache.Close()

	// Test with large value (1MB)
	key := int64(999)
	largeValue := make([]byte, 1024*1024)
	for i := range largeValue {
		largeValue[i] = byte(i % 256)
	}

	err = cache.Set(key, largeValue)
	if err != nil {
		t.Fatalf("Failed to set large value: %v", err)
	}

	retrievedValue, err := cache.Get(key)
	if err != nil {
		t.Fatalf("Failed to get large value: %v", err)
	}

	if !bytes.Equal(largeValue, retrievedValue) {
		t.Fatal("Large value mismatch")
	}
}

func TestDiskCache_Concurrent(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "pebble_test")
	if err != nil {
		t.Fatalf("Failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	cache, err := NewDiskCache(tmpDir, ByteSliceMarshaler{})
	if err != nil {
		t.Fatalf("Failed to create cache: %v", err)
	}
	defer cache.Close()

	// Run concurrent operations
	done := make(chan bool, 10)

	// Writers
	for i := 0; i < 5; i++ {
		go func(id int) {
			for j := 0; j < 100; j++ {
				key := int64(id*1000 + j)
				value := []byte(fmt.Sprintf("value_%d_%d", id, j))
				cache.Set(key, value)
			}
			done <- true
		}(i)
	}

	// Readers
	for i := 0; i < 5; i++ {
		go func(id int) {
			for j := 0; j < 100; j++ {
				key := int64(id*1000 + j)
				cache.Get(key) // Ignore errors as key might not exist yet
			}
			done <- true
		}(i)
	}

	// Wait for all goroutines to complete
	for i := 0; i < 10; i++ {
		<-done
	}
}

func TestDiskCache_Sync(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "pebble_test")
	if err != nil {
		t.Fatalf("Failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	cache, err := NewDiskCache(tmpDir, ByteSliceMarshaler{})
	if err != nil {
		t.Fatalf("Failed to create cache: %v", err)
	}
	defer cache.Close()

	// Set some data
	err = cache.Set(int64(100), []byte("sync_value"))
	if err != nil {
		t.Fatalf("Failed to set key: %v", err)
	}

	// Test sync
	err = cache.Sync()
	if err != nil {
		t.Fatalf("Failed to sync: %v", err)
	}

	// Verify data is still accessible
	value, err := cache.Get(int64(100))
	if err != nil {
		t.Fatalf("Failed to get key after sync: %v", err)
	}

	if !bytes.Equal([]byte("sync_value"), value) {
		t.Fatal("Value mismatch after sync")
	}
}

func TestDiskCache_ClosedOperations(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "pebble_test")
	if err != nil {
		t.Fatalf("Failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	cache, err := NewDiskCache(tmpDir, ByteSliceMarshaler{})
	if err != nil {
		t.Fatalf("Failed to create cache: %v", err)
	}

	// Close the cache
	err = cache.Close()
	if err != nil {
		t.Fatalf("Failed to close cache: %v", err)
	}

	// Test operations on closed cache
	err = cache.Set(int64(1), []byte("value"))
	if err != ErrCacheClosed {
		t.Fatalf("Expected ErrCacheClosed for Set on closed cache, got %v", err)
	}

	_, err = cache.Get(int64(1))
	if err != ErrCacheClosed {
		t.Fatalf("Expected ErrCacheClosed for Get on closed cache, got %v", err)
	}

	err = cache.Sync()
	if err != ErrCacheClosed {
		t.Fatalf("Expected ErrCacheClosed for Sync on closed cache, got %v", err)
	}

	if cache.Has(int64(1)) {
		t.Fatal("Has should return false for closed cache")
	}
}

func TestDiskCache_Compaction(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "pebble_compaction_test")
	if err != nil {
		t.Fatalf("Failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	cache, err := NewDiskCache(tmpDir, ByteSliceMarshaler{})
	if err != nil {
		t.Fatalf("Failed to create cache: %v", err)
	}
	defer cache.Close()

	// Add initial data with sequential keys
	for i := int64(0); i < 100; i++ {
		value := []byte(fmt.Sprintf("value_%d", i))
		err = cache.Set(i, value)
		if err != nil {
			t.Fatalf("Failed to set key %d: %v", i, err)
		}
	}

	// Get stats before compaction
	statsBefore := cache.Stats()
	t.Logf("Stats before compaction: %+v", statsBefore)

	// Compact keys 0-49 (revision-based compaction)
	err = cache.Compact(50)
	if err != nil {
		t.Fatalf("Failed to compact: %v", err)
	}

	// Verify keys 0-49 are removed
	for i := int64(0); i < 50; i++ {
		_, err := cache.Get(i)
		if err != ErrKeyNotFound {
			t.Errorf("Key %d should have been compacted, got error: %v", i, err)
		}
	}

	// Verify keys 50-99 still exist
	for i := int64(50); i < 100; i++ {
		value, err := cache.Get(i)
		if err != nil {
			t.Errorf("Key %d should still exist: %v", i, err)
		}
		expected := fmt.Sprintf("value_%d", i)
		if !bytes.Equal(value, []byte(expected)) {
			t.Errorf("Incorrect value for key %d: got %s, expected %s", i, value, expected)
		}
	}

	t.Logf("Stats after compaction: %+v", cache.Stats())
}

func TestDiskCache_BatchSet(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "pebble_batchset_test")
	if err != nil {
		t.Fatalf("Failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	cache, err := NewDiskCache(tmpDir, ByteSliceMarshaler{})
	if err != nil {
		t.Fatalf("Failed to create cache: %v", err)
	}
	defer cache.Close()

	// Create batch entries
	entries := make([]struct {
		Key   int64
		Value []byte
	}, 100)
	for i := range entries {
		entries[i].Key = int64(i)
		entries[i].Value = []byte(fmt.Sprintf("batch_value_%d", i))
	}

	// Perform batch set
	err = cache.BatchSet(entries)
	if err != nil {
		t.Fatalf("BatchSet failed: %v", err)
	}

	// Verify all entries were set
	for _, entry := range entries {
		value, err := cache.Get(entry.Key)
		if err != nil {
			t.Fatalf("Failed to get key %d: %v", entry.Key, err)
		}
		if !bytes.Equal(value, entry.Value) {
			t.Fatalf("Value mismatch for key %d: got %s, expected %s", entry.Key, value, entry.Value)
		}
	}

	// Check stats
	stats := cache.Stats()
	if stats.Keys != 100 {
		t.Fatalf("Expected 100 keys, got %d", stats.Keys)
	}
}

func TestDiskCache_BatchGet(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "pebble_batchget_test")
	if err != nil {
		t.Fatalf("Failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	cache, err := NewDiskCache(tmpDir, ByteSliceMarshaler{})
	if err != nil {
		t.Fatalf("Failed to create cache: %v", err)
	}
	defer cache.Close()

	// Set some keys
	for i := int64(0); i < 50; i++ {
		err = cache.Set(i, []byte(fmt.Sprintf("value_%d", i)))
		if err != nil {
			t.Fatalf("Failed to set key %d: %v", i, err)
		}
	}

	// BatchGet with mix of existing and non-existing keys
	keys := []int64{0, 10, 20, 100, 200} // 0, 10, 20 exist; 100, 200 don't
	values, errs := cache.BatchGet(keys)

	// Check results
	for i, key := range keys {
		if key < 50 {
			// Should exist
			if errs[i] != nil {
				t.Errorf("Key %d should exist, got error: %v", key, errs[i])
			}
			expected := []byte(fmt.Sprintf("value_%d", key))
			if !bytes.Equal(values[i], expected) {
				t.Errorf("Key %d has wrong value: got %s, expected %s", key, values[i], expected)
			}
		} else {
			// Should not exist
			if errs[i] != ErrKeyNotFound {
				t.Errorf("Key %d should not exist, got: %v", key, errs[i])
			}
		}
	}
}

func TestDiskCache_GetInto(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "pebble_getinto_test")
	if err != nil {
		t.Fatalf("Failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	cache, err := NewDiskCache(tmpDir, ByteSliceMarshaler{})
	if err != nil {
		t.Fatalf("Failed to create cache: %v", err)
	}
	defer cache.Close()

	// Set a value
	key := int64(42)
	expectedValue := []byte("test_value_for_getinto")
	err = cache.Set(key, expectedValue)
	if err != nil {
		t.Fatalf("Failed to set key: %v", err)
	}

	// Use GetInto to retrieve value
	var target []byte
	err = cache.GetInto(key, &target)
	if err != nil {
		t.Fatalf("GetInto failed: %v", err)
	}

	if !bytes.Equal(target, expectedValue) {
		t.Fatalf("GetInto returned wrong value: got %s, expected %s", target, expectedValue)
	}

	// Test non-existent key
	var target2 []byte
	err = cache.GetInto(int64(99999), &target2)
	if err != ErrKeyNotFound {
		t.Fatalf("Expected ErrKeyNotFound, got %v", err)
	}
}

// TestDiskCache_BatchGet_NoIteratorAliasing verifies that values returned by
// BatchGet are independent copies, not aliases of Pebble's internal iterator
// buffer. Before the ByteSliceMarshaler copy fix, iter.Value() was aliased
// directly, so each SeekGE call overwrote all previously returned values,
// causing all entries except the last to contain the last entry's data.
func TestDiskCache_BatchGet_NoIteratorAliasing(t *testing.T) {
	t.Parallel()

	tmpDir, err := os.MkdirTemp("", "pebble_batchget_aliasing_test")
	if err != nil {
		t.Fatalf("Failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	cache, err := NewDiskCache(tmpDir, ByteSliceMarshaler{})
	if err != nil {
		t.Fatalf("Failed to create cache: %v", err)
	}
	defer cache.Close()

	// Write distinct values for each key, mimicking different event payloads
	// (e.g., /registry/roles/... vs /registry/leases/...)
	keys := []int64{100, 200, 300, 400, 500}
	expected := map[int64]string{
		100: "event-100-registry-roles-reader",
		200: "event-200-registry-configmaps-kube-root-ca",
		300: "event-300-registry-secrets-default-token",
		400: "event-400-registry-serviceaccounts-default",
		500: "event-500-registry-leases-kube-scheduler",
	}

	for _, k := range keys {
		err := cache.Set(k, []byte(expected[k]))
		if err != nil {
			t.Fatalf("Failed to set key %d: %v", k, err)
		}
	}

	// BatchGet all keys — the iterator visits them in sorted order
	values, errs := cache.BatchGet(keys)

	// Every value must match its own key's data, not the last key's data
	for i, k := range keys {
		if errs[i] != nil {
			t.Fatalf("BatchGet key %d: unexpected error: %v", k, errs[i])
		}
		if string(values[i]) != expected[k] {
			t.Errorf("BatchGet key %d: got %q, want %q (possible iterator aliasing)",
				k, values[i], expected[k])
		}
	}

	// Verify values are independent: mutating one must not affect others
	for i := range values {
		// Overwrite the returned slice contents
		for j := range values[i] {
			values[i][j] = 'X'
		}
	}
	// Re-read and verify originals are intact
	values2, errs2 := cache.BatchGet(keys)
	for i, k := range keys {
		if errs2[i] != nil {
			t.Fatalf("Second BatchGet key %d: unexpected error: %v", k, errs2[i])
		}
		if string(values2[i]) != expected[k] {
			t.Errorf("Second BatchGet key %d: got %q, want %q", k, values2[i], expected[k])
		}
	}
}

// TestDiskCache_Get_ValueIndependentOfCloser verifies that the value returned
// by Get survives after the function returns (i.e., it is not aliased to Pebble's
// internal block cache memory that gets invalidated by closer.Close()). Before
// the ByteSliceMarshaler copy fix, the returned []byte pointed into Pebble's
// block cache and was a use-after-free once the closer ran.
func TestDiskCache_Get_ValueIndependentOfCloser(t *testing.T) {
	t.Parallel()

	tmpDir, err := os.MkdirTemp("", "pebble_get_closer_test")
	if err != nil {
		t.Fatalf("Failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	cache, err := NewDiskCache(tmpDir, ByteSliceMarshaler{})
	if err != nil {
		t.Fatalf("Failed to create cache: %v", err)
	}
	defer cache.Close()

	key := int64(42)
	original := []byte("important-event-data-that-must-survive-closer")

	err = cache.Set(key, original)
	if err != nil {
		t.Fatalf("Failed to set key: %v", err)
	}

	// Get returns a value; internally, closer.Close() runs via defer.
	// With the copy fix, the returned value must be independent.
	value, err := cache.Get(key)
	if err != nil {
		t.Fatalf("Get failed: %v", err)
	}

	if !bytes.Equal(value, original) {
		t.Fatalf("Get returned wrong value: got %q, want %q", value, original)
	}

	// Force heavy Pebble activity to increase the chance that block cache
	// memory is reused (writes + reads of other keys).
	for i := int64(1000); i < 1100; i++ {
		cache.Set(i, []byte(fmt.Sprintf("churn-value-%d-padding-to-fill-blocks", i)))
	}
	for i := int64(1000); i < 1100; i++ {
		cache.Get(i)
	}

	// The original value must still be intact
	if !bytes.Equal(value, original) {
		t.Errorf("Value corrupted after Pebble churn: got %q, want %q", value, original)
	}

	// Also verify via GetInto
	var target []byte
	err = cache.GetInto(key, &target)
	if err != nil {
		t.Fatalf("GetInto failed: %v", err)
	}
	if !bytes.Equal(target, original) {
		t.Fatalf("GetInto returned wrong value: got %q, want %q", target, original)
	}

	// Mutate target — must not affect a fresh read
	for i := range target {
		target[i] = 'Z'
	}
	value2, err := cache.Get(key)
	if err != nil {
		t.Fatalf("Second Get failed: %v", err)
	}
	if !bytes.Equal(value2, original) {
		t.Errorf("Second Get corrupted after target mutation: got %q, want %q", value2, original)
	}
}

func TestDiskCache_ConcurrentBatchSet(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "pebble_concurrent_batch_test")
	if err != nil {
		t.Fatalf("Failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	cache, err := NewDiskCache(tmpDir, ByteSliceMarshaler{})
	if err != nil {
		t.Fatalf("Failed to create cache: %v", err)
	}
	defer cache.Close()

	var wg sync.WaitGroup
	numWorkers := 10
	entriesPerWorker := 100
	var totalWritten int64

	for w := 0; w < numWorkers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			entries := make([]struct {
				Key   int64
				Value []byte
			}, entriesPerWorker)
			for i := range entries {
				entries[i].Key = int64(workerID*entriesPerWorker + i)
				entries[i].Value = []byte(fmt.Sprintf("worker_%d_value_%d", workerID, i))
			}
			err := cache.BatchSet(entries)
			if err != nil {
				t.Errorf("BatchSet failed for worker %d: %v", workerID, err)
				return
			}
			atomic.AddInt64(&totalWritten, int64(len(entries)))
		}(w)
	}

	wg.Wait()

	// Verify total count
	stats := cache.Stats()
	expectedKeys := int64(numWorkers * entriesPerWorker)
	if stats.Keys != expectedKeys {
		t.Fatalf("Expected %d keys, got %d", expectedKeys, stats.Keys)
	}

	// Verify all entries can be read
	for w := 0; w < numWorkers; w++ {
		for i := 0; i < entriesPerWorker; i++ {
			key := int64(w*entriesPerWorker + i)
			_, err := cache.Get(key)
			if err != nil {
				t.Fatalf("Failed to get key %d: %v", key, err)
			}
		}
	}
}

// Benchmark tests
func BenchmarkDiskKV_Set(b *testing.B) {
	tmpDir, err := os.MkdirTemp("", "pebble_bench")
	if err != nil {
		b.Fatalf("Failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	cache, err := NewDiskCache(tmpDir, ByteSliceMarshaler{})
	if err != nil {
		b.Fatalf("Failed to create cache: %v", err)
	}
	defer cache.Close()

	value := []byte("benchmark_value_with_some_content_to_make_it_realistic")

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		cache.Set(int64(i), value)
	}
}

func BenchmarkDiskKV_Get(b *testing.B) {
	tmpDir, err := os.MkdirTemp("", "pebble_bench")
	if err != nil {
		b.Fatalf("Failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	cache, err := NewDiskCache(tmpDir, ByteSliceMarshaler{})
	if err != nil {
		b.Fatalf("Failed to create cache: %v", err)
	}
	defer cache.Close()

	// Pre-populate
	numKeys := 10000
	for i := 0; i < numKeys; i++ {
		key := int64(i)
		value := []byte(fmt.Sprintf("benchmark_value_%d", i))
		cache.Set(key, value)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		key := int64(i % numKeys)
		cache.Get(key)
	}
}

func BenchmarkDiskKV_Writes(b *testing.B) {
	tmpDir, err := os.MkdirTemp("", "pebble_bench")
	if err != nil {
		b.Fatalf("Failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	cache, err := NewDiskCache(tmpDir, ByteSliceMarshaler{})
	if err != nil {
		b.Fatalf("Failed to create cache: %v", err)
	}
	defer cache.Close()

	value := make([]byte, 1024) // 1KB value
	for i := range value {
		value[i] = byte(i % 256)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		cache.Set(int64(i), value)
	}
}

func BenchmarkDiskKV_CompactionSpeed(b *testing.B) {
	tmpDir, err := os.MkdirTemp("", "pebble_compaction_bench")
	if err != nil {
		b.Fatalf("Failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	cache, err := NewDiskCache(tmpDir, ByteSliceMarshaler{})
	if err != nil {
		b.Fatalf("Failed to create cache: %v", err)
	}
	defer cache.Close()

	// Pre-populate with data
	for i := 0; i < 1000; i++ {
		key := int64(i)
		value := []byte(fmt.Sprintf("bench_value_%d", i))
		cache.Set(key, value)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		// Compact keys 0 to 100 (this is O(1) with Pebble's DeleteRange)
		_ = cache.Compact(100)
	}
}

func BenchmarkDiskCache_BatchSet(b *testing.B) {
	tmpDir, err := os.MkdirTemp("", "pebble_batchset_bench")
	if err != nil {
		b.Fatalf("Failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	cache, err := NewDiskCache(tmpDir, ByteSliceMarshaler{})
	if err != nil {
		b.Fatalf("Failed to create cache: %v", err)
	}
	defer cache.Close()

	// Prepare batch of entries
	entries := make([]struct {
		Key   int64
		Value []byte
	}, 100)
	for i := range entries {
		entries[i].Key = int64(i)
		entries[i].Value = []byte(fmt.Sprintf("batch_value_%d", i))
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		// Update keys for each iteration to avoid write-once rejection
		for j := range entries {
			entries[j].Key = int64(i*100 + j)
		}
		cache.BatchSet(entries)
	}
}

func BenchmarkDiskCache_BatchGet(b *testing.B) {
	tmpDir, err := os.MkdirTemp("", "pebble_batchget_bench")
	if err != nil {
		b.Fatalf("Failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	cache, err := NewDiskCache(tmpDir, ByteSliceMarshaler{})
	if err != nil {
		b.Fatalf("Failed to create cache: %v", err)
	}
	defer cache.Close()

	// Pre-populate
	numKeys := 1000
	for i := 0; i < numKeys; i++ {
		cache.Set(int64(i), []byte(fmt.Sprintf("value_%d", i)))
	}

	// Prepare keys for batch get
	keys := make([]int64, 100)
	for i := range keys {
		keys[i] = int64(i)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		cache.BatchGet(keys)
	}
}
