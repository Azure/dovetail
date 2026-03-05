package server

import (
	"testing"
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
