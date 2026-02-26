package server

import (
	"context"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.etcd.io/etcd/api/v3/mvccpb"
)

// TestBroadcasterCancelUnregisterRace tests for a race condition between
// Cancel() and Unregister() on the broadcaster.
//
// Cancel() iterates the watchers map with RLock while Unregister() deletes
// from the map with Lock. Go maps are not safe for concurrent iteration +
// modification, even with RLock/Lock separation.
//
// This test spawns goroutines that continuously call Cancel() while other
// goroutines call Unregister(). With the race detector enabled (-race),
// this should detect the data race.
func TestBroadcasterCancelUnregisterRace(t *testing.T) {
	b := &DefaultBroadcaster{
		watchers: make(map[int64]*WatcherInfo),
	}

	ctx, cancel := context.WithCancel(context.Background())
	b.ctx = ctx
	b.cancelFn = cancel
	defer cancel()

	const numWatchers = 100
	const numIterations = 1000

	// Pre-register watchers
	for i := int64(0); i < numWatchers; i++ {
		w := NewWatcherInfo(i, 1, []byte("/test"), nil, false, false, nil)
		b.mu.Lock()
		b.watchers[i] = w
		b.mu.Unlock()
	}

	var wg sync.WaitGroup

	// Goroutines calling Cancel() - iterates map with RLock
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < numIterations; j++ {
				b.Cancel(int64(j))
			}
		}()
	}

	// Goroutines calling Unregister() - modifies map with Lock
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < numIterations; j++ {
				// Cycle through watcher IDs
				watcherID := int64((id*numIterations + j) % numWatchers)

				// Re-register if unregistered
				b.mu.Lock()
				if _, ok := b.watchers[watcherID]; !ok {
					w := NewWatcherInfo(watcherID, 1, []byte("/test"), nil, false, false, nil)
					b.watchers[watcherID] = w
				}
				b.mu.Unlock()

				// Then unregister
				b.Unregister(watcherID)
			}
		}(i)
	}

	wg.Wait()
}

// TestSetLastDeliveredRevisionCASContention tests the unbounded CAS loop
// in SetLastDeliveredRevision under high contention.
//
// The current implementation uses an infinite loop with CAS which could
// theoretically spin forever under extreme contention. This test creates
// high contention to verify the CAS loop terminates in reasonable time.
func TestSetLastDeliveredRevisionCASContention(t *testing.T) {
	w := NewWatcherInfo(1, 1, []byte("/test"), nil, false, false, nil)

	const numGoroutines = 100
	const numUpdates = 10000

	var wg sync.WaitGroup
	var completed atomic.Int64

	start := time.Now()
	timeout := 5 * time.Second

	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func(goroutineID int) {
			defer wg.Done()
			for j := 0; j < numUpdates; j++ {
				// All goroutines try to set increasing revisions
				rev := int64(goroutineID*numUpdates + j)
				w.SetLastDeliveredRevision(rev)
				completed.Add(1)

				// Check for timeout to detect potential livelock
				if time.Since(start) > timeout {
					t.Errorf("CAS loop appears to be livelocking after %v", time.Since(start))
					return
				}
			}
		}(i)
	}

	wg.Wait()

	totalOps := int64(numGoroutines * numUpdates)
	if completed.Load() != totalOps {
		t.Errorf("Expected %d completions, got %d", totalOps, completed.Load())
	}

	t.Logf("Completed %d CAS operations in %v", totalOps, time.Since(start))
}

// TestSetMaxCommittedRevisionCASContention tests the unbounded CAS loop
// in Store.SetMaxCommittedRevision under high contention.
func TestSetMaxCommittedRevisionCASContention(t *testing.T) {
	s := &Store{}

	const numGoroutines = 100
	const numUpdates = 10000

	var wg sync.WaitGroup
	var completed atomic.Int64

	start := time.Now()
	timeout := 5 * time.Second

	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func(goroutineID int) {
			defer wg.Done()
			for j := 0; j < numUpdates; j++ {
				rev := int64(goroutineID*numUpdates + j)
				s.SetMaxCommittedRevision(rev)
				completed.Add(1)

				if time.Since(start) > timeout {
					t.Errorf("CAS loop appears to be livelocking after %v", time.Since(start))
					return
				}
			}
		}(i)
	}

	wg.Wait()

	totalOps := int64(numGoroutines * numUpdates)
	if completed.Load() != totalOps {
		t.Errorf("Expected %d completions, got %d", totalOps, completed.Load())
	}

	t.Logf("Completed %d CAS operations in %v", totalOps, time.Since(start))
}

// TestWatchRegistryCallbacksCompleteBeforeStop tests that fire-and-forget
// callbacks complete before Stop() returns.
//
// The current implementation spawns callbacks with `go wr.onPatternAdded(pattern)`
// without tracking them in a WaitGroup. This means Stop() can return while
// callbacks are still running.
func TestWatchRegistryCallbacksCompleteBeforeStop(t *testing.T) {
	registry := NewWatchRegistry(nil, "test-instance", "default")

	const numPatterns = 100
	var callbacksStarted atomic.Int64
	var callbacksCompleted atomic.Int64

	// Set up callback that takes some time to complete
	registry.SetCallbacks(
		func(pattern *WatchPattern) {
			callbacksStarted.Add(1)
			time.Sleep(10 * time.Millisecond) // Simulate work
			callbacksCompleted.Add(1)
		},
		func(pattern *WatchPattern) {
			callbacksStarted.Add(1)
			time.Sleep(10 * time.Millisecond)
			callbacksCompleted.Add(1)
		},
	)

	// Start the registry
	ctx, cancel := context.WithCancel(context.Background())
	registry.ctx = ctx
	registry.cancelFn = cancel

	// Register many patterns quickly to spawn many callbacks
	for i := 0; i < numPatterns; i++ {
		key := []byte{byte(i), byte(i >> 8)}
		registry.RegisterExact(key)
	}

	// Give callbacks a chance to start
	time.Sleep(5 * time.Millisecond)

	// Stop should wait for callbacks to complete
	// Current implementation does NOT wait, so this test will fail
	registry.Stop()

	// Check if all callbacks completed
	started := callbacksStarted.Load()
	completed := callbacksCompleted.Load()

	if completed < started {
		t.Errorf("Stop() returned before callbacks completed: started=%d, completed=%d",
			started, completed)
	}

	t.Logf("Callbacks: started=%d, completed=%d", started, completed)
}

// TestWatchRegistryPatternLockMemoryLeak tests that pattern locks are
// cleaned up when patterns are unregistered.
//
// The current implementation creates mutex entries in patternLocks map
// on-demand but never removes them, causing a memory leak.
func TestWatchRegistryPatternLockMemoryLeak(t *testing.T) {
	registry := NewWatchRegistry(nil, "test-instance", "default")

	const numPatterns = 1000

	// Register patterns and acquire locks
	for i := 0; i < numPatterns; i++ {
		key := []byte{byte(i), byte(i >> 8)}
		registry.RegisterExact(key)
		// Access the pattern lock to ensure it's created
		registry.getPatternLock(string(key))
	}

	// Check initial lock count
	registry.patternLocksMu.Lock()
	initialLockCount := len(registry.patternLocks)
	registry.patternLocksMu.Unlock()

	if initialLockCount != numPatterns {
		t.Errorf("Expected %d pattern locks, got %d", numPatterns, initialLockCount)
	}

	// Unregister all patterns
	for i := 0; i < numPatterns; i++ {
		key := []byte{byte(i), byte(i >> 8)}
		registry.UnregisterExact(key)
	}

	// Give background goroutines time to complete
	time.Sleep(100 * time.Millisecond)

	// Check final lock count - should be 0 after cleanup
	registry.patternLocksMu.Lock()
	finalLockCount := len(registry.patternLocks)
	registry.patternLocksMu.Unlock()

	// Current implementation does NOT clean up locks, so this will fail
	if finalLockCount > 0 {
		t.Errorf("Pattern locks not cleaned up: expected 0, got %d (memory leak)", finalLockCount)
	}
}

// TestBroadcasterRegisterUnregisterRace tests for race conditions when
// registering and unregistering watchers concurrently.
func TestBroadcasterRegisterUnregisterRace(t *testing.T) {
	b := &DefaultBroadcaster{
		watchers: make(map[int64]*WatcherInfo),
	}

	ctx, cancel := context.WithCancel(context.Background())
	b.ctx = ctx
	b.cancelFn = cancel
	defer cancel()

	const numGoroutines = 10
	const numOperations = 1000

	var wg sync.WaitGroup
	var nextID atomic.Int64

	// Goroutines registering watchers
	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < numOperations; j++ {
				id := nextID.Add(1)
				b.mu.Lock()
				b.watchID = id
				w := NewWatcherInfo(id, 1, []byte("/test"), nil, false, false, nil)
				b.watchers[id] = w
				b.mu.Unlock()
			}
		}()
	}

	// Goroutines unregistering watchers
	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < numOperations; j++ {
				// Try to unregister a random ID
				id := int64(j % 100)
				b.Unregister(id)
			}
		}()
	}

	// Goroutines iterating watchers (like in event delivery)
	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < numOperations; j++ {
				b.mu.RLock()
				for _, w := range b.watchers {
					_ = w.WatchID() // Access watcher
				}
				b.mu.RUnlock()
			}
		}()
	}

	wg.Wait()
}

// TestWatchRegistryConcurrentRegisterUnregister tests for race conditions
// when registering and unregistering patterns concurrently.
func TestWatchRegistryConcurrentRegisterUnregister(t *testing.T) {
	registry := NewWatchRegistry(nil, "test-instance", "default")

	const numGoroutines = 10
	const numOperations = 500

	var wg sync.WaitGroup

	// Goroutines registering exact patterns
	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < numOperations; j++ {
				key := []byte{byte(j % 256)}
				registry.RegisterExact(key)
			}
		}(i)
	}

	// Goroutines unregistering exact patterns
	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < numOperations; j++ {
				key := []byte{byte(j % 256)}
				registry.UnregisterExact(key)
			}
		}(i)
	}

	// Goroutines checking matches
	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < numOperations; j++ {
				key := []byte{byte(j % 256)}
				registry.HasMatches(key)
				registry.Match("default", key)
			}
		}()
	}

	wg.Wait()
}

// TestGoroutineLeakOnShutdown tests that no goroutines are leaked during shutdown.
// This is a general test that can help detect issues like untracked goroutines.
func TestGoroutineLeakOnShutdown(t *testing.T) {
	// Get initial goroutine count (with some buffer for test infrastructure)
	initialCount := runtime.NumGoroutine()

	// Run multiple iterations to amplify any leaks
	for iter := 0; iter < 5; iter++ {
		b := &DefaultBroadcaster{
			watchers: make(map[int64]*WatcherInfo),
		}

		ctx, cancel := context.WithCancel(context.Background())
		b.ctx = ctx
		b.cancelFn = cancel

		// Register some watchers
		for i := int64(0); i < 10; i++ {
			w := NewWatcherInfo(i, 1, []byte("/test"), nil, false, false, nil)
			b.mu.Lock()
			b.watchers[i] = w
			b.mu.Unlock()
		}

		// Simulate some activity
		for i := 0; i < 10; i++ {
			b.Cancel(int64(i))
		}

		// Close
		cancel()
		b.Close()

		// Small delay to allow goroutines to exit
		time.Sleep(50 * time.Millisecond)
	}

	// Force GC to clean up
	runtime.GC()
	time.Sleep(100 * time.Millisecond)

	finalCount := runtime.NumGoroutine()

	// Allow for some variance in goroutine count
	leakThreshold := 5
	if finalCount > initialCount+leakThreshold {
		t.Errorf("Potential goroutine leak: initial=%d, final=%d (leaked %d)",
			initialCount, finalCount, finalCount-initialCount)
	}
}

// TestWatcherInfoEventFiltering tests that event filters work correctly
// under concurrent access.
func TestWatcherInfoConcurrentAccess(t *testing.T) {
	w := NewWatcherInfo(1, 1, []byte("/test"), nil, false, false, []mvccpb.Event_EventType{mvccpb.PUT})

	const numGoroutines = 10
	const numOperations = 10000

	var wg sync.WaitGroup

	// Goroutines reading LastDeliveredRevision
	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < numOperations; j++ {
				_ = w.LastDeliveredRevision()
			}
		}()
	}

	// Goroutines writing LastDeliveredRevision
	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < numOperations; j++ {
				w.SetLastDeliveredRevision(int64(id*numOperations + j))
			}
		}(i)
	}

	// Goroutines reading other fields (should be safe, but verify)
	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < numOperations; j++ {
				_ = w.Key()
				_ = w.RangeEnd()
				_ = w.Filters()
				_ = w.PrevKv()
				_ = w.ProgressNotify()
				_ = w.StartRevision()
				_ = w.WatchID()
			}
		}()
	}

	wg.Wait()
}
