// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNewCacheManager(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		cacheDir    string
		memorySize  int64
		segmentSize int64
	}{
		{
			name:        "with cache dir",
			cacheDir:    "/tmp/test-cache",
			memorySize:  1024 * 1024,
			segmentSize: 64 * 1024,
		},
		{
			name:        "empty cache dir (disabled)",
			cacheDir:    "",
			memorySize:  0,
			segmentSize: 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			cm := NewCacheManager(tt.cacheDir, tt.memorySize, tt.segmentSize, 0, 0)
			require.NotNil(t, cm, "NewCacheManager returned nil")
			if cm.cacheDir != tt.cacheDir {
				t.Errorf("cacheDir = %q, want %q", cm.cacheDir, tt.cacheDir)
			}
			if cm.memorySize != tt.memorySize {
				t.Errorf("memorySize = %d, want %d", cm.memorySize, tt.memorySize)
			}
			if cm.segmentSize != tt.segmentSize {
				t.Errorf("segmentSize = %d, want %d", cm.segmentSize, tt.segmentSize)
			}
		})
	}
}

func TestCacheManager_OpenClose_Disabled(t *testing.T) {
	t.Parallel()

	cm := NewCacheManager("", 0, 0, 0, 0)
	ctx := context.Background()

	// Open should succeed when disabled
	if err := cm.Open(ctx); err != nil {
		t.Fatalf("Open() error = %v", err)
	}

	if cm.IsOpen() {
		t.Error("IsOpen() = true, want false when cache is disabled")
	}

	// Close should succeed
	if err := cm.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
}

func TestCacheManager_OpenClose_Enabled(t *testing.T) {
	t.Parallel()

	cacheDir := filepath.Join(t.TempDir(), "cache")
	cm := NewCacheManager(cacheDir, 1024*1024, 64*1024, 0, 0)
	ctx := context.Background()

	if err := cm.Open(ctx); err != nil {
		t.Fatalf("Open() error = %v", err)
	}

	if !cm.IsOpen() {
		t.Error("IsOpen() = false, want true after Open")
	}

	// Verify directory was created
	if _, err := os.Stat(cacheDir); os.IsNotExist(err) {
		t.Error("cache directory was not created")
	}

	if err := cm.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}

	if cm.IsOpen() {
		t.Error("IsOpen() = true, want false after Close")
	}
}

func TestCacheManager_IsEnabled(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		cacheDir string
		want     bool
	}{
		{
			name:     "enabled with dir",
			cacheDir: "/tmp/cache",
			want:     true,
		},
		{
			name:     "disabled empty dir",
			cacheDir: "",
			want:     false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			cm := NewCacheManager(tt.cacheDir, 0, 0, 0, 0)
			if got := cm.IsEnabled(); got != tt.want {
				t.Errorf("IsEnabled() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestCacheManager_GetSet_Disabled(t *testing.T) {
	t.Parallel()

	cm := NewCacheManager("", 0, 0, 0, 0)

	// Get should return false when disabled
	val, found := cm.Get(123)
	if found {
		t.Error("Get() found = true, want false when cache is disabled")
	}
	if val != nil {
		t.Errorf("Get() value = %v, want nil", val)
	}

	// Set should succeed (no-op) when disabled
	if err := cm.Set(123, []byte("value")); err != nil {
		t.Errorf("Set() error = %v, want nil", err)
	}
}

func TestCacheManager_GetSet_Enabled(t *testing.T) {
	t.Parallel()

	cacheDir := filepath.Join(t.TempDir(), "cache")
	cm := NewCacheManager(cacheDir, 1024*1024, 64*1024, 0, 0)
	ctx := context.Background()

	if err := cm.Open(ctx); err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer cm.Close()

	// Get non-existent key
	_, found := cm.Get(123)
	if found {
		t.Error("Get() found = true for non-existent key")
	}

	// Set a value
	testValue := []byte("test-value")
	if err := cm.Set(123, testValue); err != nil {
		t.Fatalf("Set() error = %v", err)
	}

	// Get the value back
	val, found := cm.Get(123)
	if !found {
		t.Error("Get() found = false, want true after Set")
	}
	if string(val) != string(testValue) {
		t.Errorf("Get() value = %q, want %q", val, testValue)
	}
}

func TestCacheManager_BatchGetSet_Disabled(t *testing.T) {
	t.Parallel()

	cm := NewCacheManager("", 0, 0, 0, 0)

	// BatchGet should return empty results when disabled
	ids := []int64{1, 2, 3}
	values, found := cm.BatchGet(ids)

	if len(values) != len(ids) {
		t.Errorf("BatchGet() values length = %d, want %d", len(values), len(ids))
	}
	if len(found) != len(ids) {
		t.Errorf("BatchGet() found length = %d, want %d", len(found), len(ids))
	}
	for i, f := range found {
		if f {
			t.Errorf("BatchGet() found[%d] = true, want false when cache is disabled", i)
		}
	}

	// BatchSet should succeed (no-op) when disabled
	entries := []struct {
		Key   int64
		Value []byte
	}{
		{Key: 1, Value: []byte("value1")},
	}
	if err := cm.BatchSet(entries); err != nil {
		t.Errorf("BatchSet() error = %v, want nil", err)
	}
}

func TestCacheManager_BatchGetSet_Enabled(t *testing.T) {
	t.Parallel()

	cacheDir := filepath.Join(t.TempDir(), "cache")
	cm := NewCacheManager(cacheDir, 1024*1024, 64*1024, 0, 0)
	ctx := context.Background()

	if err := cm.Open(ctx); err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer cm.Close()

	// Batch set some values
	entries := []struct {
		Key   int64
		Value []byte
	}{
		{Key: 1, Value: []byte("value1")},
		{Key: 2, Value: []byte("value2")},
		{Key: 3, Value: []byte("value3")},
	}

	if err := cm.BatchSet(entries); err != nil {
		t.Fatalf("BatchSet() error = %v", err)
	}

	// Batch get them back (plus one non-existent)
	ids := []int64{1, 2, 3, 999}
	values, found := cm.BatchGet(ids)

	if len(values) != len(ids) {
		t.Fatalf("BatchGet() values length = %d, want %d", len(values), len(ids))
	}

	// First 3 should be found
	for i := 0; i < 3; i++ {
		if !found[i] {
			t.Errorf("BatchGet() found[%d] = false, want true", i)
		}
		expectedValue := entries[i].Value
		if string(values[i]) != string(expectedValue) {
			t.Errorf("BatchGet() values[%d] = %q, want %q", i, values[i], expectedValue)
		}
	}

	// Last one should not be found
	if found[3] {
		t.Error("BatchGet() found[3] = true, want false for non-existent key")
	}
}

func TestCacheManager_Stats_Disabled(t *testing.T) {
	t.Parallel()

	cm := NewCacheManager("", 0, 0, 0, 0)

	stats := cm.Stats()
	// Should return empty stats when disabled
	if stats.Keys != 0 || stats.Reads != 0 || stats.Writes != 0 {
		t.Errorf("Stats() = %+v, want empty stats when disabled", stats)
	}
}

func TestCacheManager_Stats_Enabled(t *testing.T) {
	t.Parallel()

	cacheDir := filepath.Join(t.TempDir(), "cache")
	cm := NewCacheManager(cacheDir, 1024*1024, 64*1024, 0, 0)
	ctx := context.Background()

	if err := cm.Open(ctx); err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer cm.Close()

	// Set a value
	cm.Set(1, []byte("value"))

	// Get it
	cm.Get(1)

	// Get non-existent
	cm.Get(999)

	// Stats() should not panic and should return valid stats
	stats := cm.Stats()
	_ = stats // Stats is available but specific counters depend on implementation
}

func TestCacheManager_CloseNil(t *testing.T) {
	t.Parallel()

	cm := NewCacheManager("", 0, 0, 0, 0)

	// Close on nil cache should not error
	if err := cm.Close(); err != nil {
		t.Errorf("Close() error = %v, want nil", err)
	}

	// Double close should be safe
	if err := cm.Close(); err != nil {
		t.Errorf("Double Close() error = %v, want nil", err)
	}
}
