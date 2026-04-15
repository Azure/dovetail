// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestWatchRegistryExact(t *testing.T) {
	registry := NewWatchRegistry(nil, nil, "test-instance", "default")
	namespace := "default"
	key := []byte("/foo/bar")

	// Register exact watch
	registry.RegisterExact(key)

	// Verify it matches
	if !registry.HasMatches(key) {
		t.Error("Expected key to match after registration")
	}

	matches := registry.Match(namespace, key)
	if len(matches) != 1 {
		t.Errorf("Expected 1 match, got %d", len(matches))
	}

	// Different key should not match exact
	otherKey := []byte("/foo/baz")
	matches = registry.Match(namespace, otherKey)
	if len(matches) != 0 {
		t.Error("Expected no match for different key")
	}

	// Unregister
	registry.UnregisterExact(key)
	matches = registry.Match(namespace, key)
	if len(matches) != 0 {
		t.Error("Expected no match after unregistration")
	}
}

func TestWatchRegistryPrefix(t *testing.T) {
	registry := NewWatchRegistry(nil, nil, "test-instance", "default")
	namespace := "default"

	prefix := []byte("/foo/")

	// Register prefix watch
	registry.RegisterPrefix(prefix)

	// Keys with prefix should match
	testCases := []struct {
		key         []byte
		shouldMatch bool
	}{
		{[]byte("/foo/bar"), true},
		{[]byte("/foo/baz"), true},
		{[]byte("/foo/bar/qux"), true},
		{[]byte("/bar/foo"), false},
		{[]byte("/fo"), false},
		{[]byte("/foo"), false}, // Exact match, not prefix
	}

	for _, tc := range testCases {
		matches := registry.Match(namespace, tc.key)
		hasPrefix := len(matches) > 0

		if hasPrefix != tc.shouldMatch {
			t.Errorf("Key %s: expected match=%v, got match=%v", tc.key, tc.shouldMatch, hasPrefix)
		}
	}

	// Unregister
	registry.UnregisterPrefix(prefix)
	matches := registry.Match(namespace, []byte("/foo/bar"))
	if len(matches) > 0 {
		t.Error("Expected no match after unregistration")
	}
}

func TestWatchRegistryRange(t *testing.T) {
	registry := NewWatchRegistry(nil, nil, "test-instance", "default")
	namespace := "default"

	start := []byte("/foo/")
	end := []byte("/foo0")

	// Register range watch
	registry.RegisterRange(start, end)

	// Test keys in and out of range
	testCases := []struct {
		key         []byte
		shouldMatch bool
	}{
		{[]byte("/foo/"), true},    // start (inclusive)
		{[]byte("/foo/bar"), true}, // in range
		{[]byte("/foo/zzz"), true}, // in range
		{[]byte("/foo0"), false},   // end (exclusive)
		{[]byte("/foo1"), false},   // after range
		{[]byte("/fo"), false},     // before range
		{[]byte("/bar"), false},    // before range
		{[]byte("/goo"), false},    // after range
	}

	for _, tc := range testCases {
		matches := registry.Match(namespace, tc.key)
		hasRange := len(matches) > 0

		if hasRange != tc.shouldMatch {
			t.Errorf("Key %s: expected match=%v, got match=%v", tc.key, tc.shouldMatch, hasRange)
		}
	}

	// Unregister
	registry.UnregisterRange(start, end)
	matches := registry.Match(namespace, []byte("/foo/bar"))
	if len(matches) > 0 {
		t.Error("Expected no match after unregistration")
	}
}

func TestWatchRegistryMultipleMatches(t *testing.T) {
	registry := NewWatchRegistry(nil, nil, "test-instance", "default")
	namespace := "default"
	key := []byte("/foo/bar")

	// Register multiple patterns that all match the same key
	registry.RegisterExact(key)
	registry.RegisterPrefix([]byte("/foo/"))
	registry.RegisterPrefix([]byte("/foo/b"))
	registry.RegisterRange([]byte("/foo/"), []byte("/foo0"))

	matches := registry.Match(namespace, key)

	// Should match: 1 exact + 2 prefixes + 1 range = 4 total
	if len(matches) != 4 {
		t.Errorf("Expected 4 matches, got %d", len(matches))
	}
}

func TestWatchRegistryStats(t *testing.T) {
	registry := NewWatchRegistry(nil, nil, "test-instance", "default")

	// Register various watches
	registry.RegisterExact([]byte("/foo"))
	registry.RegisterExact([]byte("/bar"))
	registry.RegisterPrefix([]byte("/foo/"))
	registry.RegisterPrefix([]byte("/bar/"))
	registry.RegisterPrefix([]byte("/baz/"))
	registry.RegisterRange([]byte("/a"), []byte("/b"))

	stats := registry.Stats()

	if stats.ExactWatches != 2 {
		t.Errorf("Expected 2 exact watches, got %d", stats.ExactWatches)
	}
	if stats.PrefixWatches != 3 {
		t.Errorf("Expected 3 prefix watches, got %d", stats.PrefixWatches)
	}
	if stats.RangeWatches != 1 {
		t.Errorf("Expected 1 range watch, got %d", stats.RangeWatches)
	}
	if stats.TotalWatches != 6 {
		t.Errorf("Expected 6 total watches, got %d", stats.TotalWatches)
	}
}

func TestWatchRegistryDuplicateRegistration(t *testing.T) {
	registry := NewWatchRegistry(nil, nil, "test-instance", "default")

	key := []byte("/foo")
	prefix := []byte("/foo/")
	start := []byte("/a")
	end := []byte("/b")

	// Register multiple times
	registry.RegisterExact(key)
	registry.RegisterExact(key)
	registry.RegisterPrefix(prefix)
	registry.RegisterPrefix(prefix)
	registry.RegisterRange(start, end)
	registry.RegisterRange(start, end)

	stats := registry.Stats()

	// Should only have one of each
	if stats.ExactWatches != 1 {
		t.Errorf("Expected 1 exact watch, got %d", stats.ExactWatches)
	}
	if stats.PrefixWatches != 1 {
		t.Errorf("Expected 1 prefix watch, got %d", stats.PrefixWatches)
	}
	if stats.RangeWatches != 1 {
		t.Errorf("Expected 1 range watch, got %d", stats.RangeWatches)
	}
}

func TestWatchRegistryMatch(t *testing.T) {
	registry := NewWatchRegistry(nil, nil, "test-instance", "default")
	namespace := "default"
	key := []byte("/foo/bar")

	// Register multiple patterns
	registry.RegisterExact(key)
	registry.RegisterPrefix([]byte("/foo/"))
	registry.RegisterRange([]byte("/foo/"), []byte("/foo0"))

	// Get matching watch index keys
	matches := registry.Match(namespace, key)

	// Verify correct number of matches: 1 exact + 1 prefix + 1 range = 3
	if len(matches) != 3 {
		t.Errorf("Expected 3 matches, got %d", len(matches))
	}

	// Verify each match has a sequence key
	for i, match := range matches {
		if len(match.SeqKey) == 0 {
			t.Errorf("Match %d has empty sequence key", i)
		}
	}
}

func TestWatchRegistryMatchNoMatches(t *testing.T) {
	registry := NewWatchRegistry(nil, nil, "test-instance", "default")
	namespace := "default"
	key := []byte("/unmatched/key")

	// Don't register any watches

	// Get matching watch index keys
	matches := registry.Match(namespace, key)

	// Should have no matches since no watches registered
	if len(matches) != 0 {
		t.Errorf("Expected 0 matches, got %d", len(matches))
	}
}

func TestWatchRegistryConcurrency(t *testing.T) {
	registry := NewWatchRegistry(nil, nil, "test-instance", "default")
	namespace := "default"

	// Test concurrent registration and matching
	done := make(chan bool)

	// Writer goroutine
	go func() {
		for i := 0; i < 100; i++ {
			registry.RegisterPrefix([]byte("/foo/"))
			registry.RegisterExact([]byte("/bar"))
			registry.UnregisterPrefix([]byte("/foo/"))
			registry.UnregisterExact([]byte("/bar"))
		}
		done <- true
	}()

	// Reader goroutine
	go func() {
		for i := 0; i < 100; i++ {
			registry.Match(namespace, []byte("/foo/bar"))
			registry.HasMatches([]byte("/bar"))
			registry.Stats()
		}
		done <- true
	}()

	// Wait for both to complete
	<-done
	<-done
}

// TestWatchRegistryVersionIncrement verifies that RegisterExact/Prefix/Range
// return 0 for refcount increments (same pattern registered again) and that
// the in-memory pattern count remains 1 for duplicate registrations.
// With store=nil (unit test mode), new-pattern registrations also return 0
// because registerPatternInBackend is a no-op — the version increment is
// verified in integration tests (Step 14).
func TestWatchRegistryVersionIncrement(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		register func(wr *WatchRegistry) int64
		reRegFn  func(wr *WatchRegistry) int64
	}{
		{
			name: "exact watch refcount increment returns 0",
			register: func(wr *WatchRegistry) int64 {
				return wr.RegisterExact([]byte("/foo"))
			},
			reRegFn: func(wr *WatchRegistry) int64 {
				return wr.RegisterExact([]byte("/foo"))
			},
		},
		{
			name: "prefix watch refcount increment returns 0",
			register: func(wr *WatchRegistry) int64 {
				return wr.RegisterPrefix([]byte("/foo/"))
			},
			reRegFn: func(wr *WatchRegistry) int64 {
				return wr.RegisterPrefix([]byte("/foo/"))
			},
		},
		{
			name: "range watch refcount increment returns 0",
			register: func(wr *WatchRegistry) int64 {
				return wr.RegisterRange([]byte("/a"), []byte("/b"))
			},
			reRegFn: func(wr *WatchRegistry) int64 {
				return wr.RegisterRange([]byte("/a"), []byte("/b"))
			},
		},
	}

	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			wr := NewWatchRegistry(nil, nil, "test-instance", "default")

			// First registration (new pattern) — returns 0 with nil store
			v1 := tc.register(wr)
			assert.Equal(t, int64(0), v1, "new pattern with nil store should return 0")

			// Second registration (refcount increment) — must return 0
			v2 := tc.reRegFn(wr)
			assert.Equal(t, int64(0), v2, "refcount increment should return 0")

			// Verify only one pattern exists
			stats := wr.Stats()
			assert.Equal(t, 1, stats.TotalWatches, "should have exactly 1 watch pattern")
		})
	}
}

// TestWaitForPeerAck_NoVersion verifies that WaitForPeerAck returns immediately
// when version is 0 (refcount increment — peers already know the pattern).
func TestWaitForPeerAck_NoVersion(t *testing.T) {
	t.Parallel()

	wr := NewWatchRegistry(nil, nil, "test-instance", "default")
	ctx := context.Background()

	start := time.Now()
	err := wr.WaitForPeerAck(ctx, 0, 5*time.Second)
	elapsed := time.Since(start)

	require.NoError(t, err)
	assert.Less(t, elapsed, 100*time.Millisecond,
		"version=0 should return immediately without waiting")
}

// TestWaitForPeerAck_NilStore verifies that WaitForPeerAck returns immediately
// when the registry has no store (test/standalone mode).
func TestWaitForPeerAck_NilStore(t *testing.T) {
	t.Parallel()

	wr := NewWatchRegistry(nil, nil, "test-instance", "default")
	ctx := context.Background()

	start := time.Now()
	err := wr.WaitForPeerAck(ctx, 42, 5*time.Second)
	elapsed := time.Since(start)

	require.NoError(t, err)
	assert.Less(t, elapsed, 100*time.Millisecond,
		"store=nil should return immediately without waiting")
}

// TestWaitForPeerAck_CancelledContext verifies that WaitForPeerAck returns
// without error when the parent context is already cancelled.
func TestWaitForPeerAck_CancelledContext(t *testing.T) {
	t.Parallel()

	wr := NewWatchRegistry(nil, nil, "test-instance", "default")
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // Cancel immediately

	// With nil store, it should return immediately regardless of context.
	err := wr.WaitForPeerAck(ctx, 42, 5*time.Second)
	require.NoError(t, err)
}

// TestWatchRegistryStartupEpoch verifies that NewWatchRegistry generates a
// unique startup epoch (non-zero) and that separate instances get different epochs.
func TestWatchRegistryStartupEpoch(t *testing.T) {
	t.Parallel()

	wr1 := NewWatchRegistry(nil, nil, "instance-1", "default")
	assert.Greater(t, wr1.startupEpoch, int64(0),
		"startup epoch should be positive (UnixNano)")

	// Small sleep to ensure a different timestamp
	time.Sleep(time.Millisecond)

	wr2 := NewWatchRegistry(nil, nil, "instance-2", "default")
	assert.Greater(t, wr2.startupEpoch, int64(0))
	assert.NotEqual(t, wr1.startupEpoch, wr2.startupEpoch,
		"different registries should have different startup epochs")
}

// TestWatchRegistryAckNotifyChannel verifies the ackNotifyCh is created as
// a buffered channel (size 1) and that non-blocking sends work correctly.
func TestWatchRegistryAckNotifyChannel(t *testing.T) {
	t.Parallel()

	wr := NewWatchRegistry(nil, nil, "test-instance", "default")

	// Channel should be non-nil and buffered with capacity 1
	require.NotNil(t, wr.ackNotifyCh)
	assert.Equal(t, 1, cap(wr.ackNotifyCh))

	// Non-blocking send should succeed (buffer empty)
	select {
	case wr.ackNotifyCh <- struct{}{}:
		// ok
	default:
		t.Fatal("should be able to send to empty buffered channel")
	}

	// Second non-blocking send should NOT block (buffer full, signal dropped)
	select {
	case wr.ackNotifyCh <- struct{}{}:
		// This means the buffer was consumed — shouldn't happen since nobody read
		t.Fatal("expected channel buffer to be full")
	default:
		// ok — channel is full, non-blocking send correctly skipped
	}

	// Drain and verify we can read one signal
	select {
	case <-wr.ackNotifyCh:
		// ok
	default:
		t.Fatal("should be able to read from buffered channel with one signal")
	}
}
