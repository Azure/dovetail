// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package bitcache

import (
	"os"
	"testing"
)

// TestDiskCache_CompactRevision verifies revision-based compaction
func TestDiskCache_CompactRevision(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "bitcache_compact_test")
	if err != nil {
		t.Fatalf("Failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	cache, err := NewDiskCache(tmpDir, ByteSliceMarshaler{})
	if err != nil {
		t.Fatalf("Failed to create cache: %v", err)
	}
	defer cache.Close()

	// Write keys 0-99
	for i := int64(0); i < 100; i++ {
		value := []byte{byte(i)}
		if err := cache.Set(i, value); err != nil {
			t.Fatalf("Failed to set key %d: %v", i, err)
		}
	}

	// Check initial stats
	stats := cache.Stats()
	initialKeys := stats.Keys
	t.Logf("Initial keys: %d", initialKeys)

	// Compact keys 0-49 (revision-based)
	err = cache.Compact(50)
	if err != nil {
		t.Fatalf("Failed to compact: %v", err)
	}

	// Verify keys 0-49 are gone
	for i := int64(0); i < 50; i++ {
		_, err := cache.Get(i)
		if err != ErrKeyNotFound {
			t.Errorf("Key %d should have been compacted, got: %v", i, err)
		}
	}

	// Verify keys 50-99 are still accessible
	for i := int64(50); i < 100; i++ {
		value, err := cache.Get(i)
		if err != nil {
			t.Errorf("Key %d should still exist: %v", i, err)
		} else {
			expected := byte(i)
			if value[0] != expected {
				t.Errorf("Key %d has wrong value: expected %d, got %d", i, expected, value[0])
			}
		}
	}

	t.Log("Revision-based compaction verified")
}
