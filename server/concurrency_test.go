// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Azure/dovetail/proto/etcd/mvccpb"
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
	b := &DefaultBroadcaster{}
	b.tailer = newWatchTailer(b)

	ctx, cancel := context.WithCancel(context.Background())
	b.ctx = ctx
	b.cancelFn = cancel
	defer cancel()

	const numWatchers = 100
	const numIterations = 1000

	// Pre-register watchers
	for i := range int64(numWatchers) {
		w := NewWatcherInfo(i, 1, []byte("/test"), nil, false, false, nil)
		b.watchers.Store(i, w)
	}

	var wg sync.WaitGroup

	// Goroutines calling Cancel() - iterates map with RLock
	for range 4 {
		wg.Go(func() {
			for j := range numIterations {
				b.Cancel(int64(j))
			}
		})
	}

	// Goroutines calling Unregister() - modifies map with Lock
	for i := range 4 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := range numIterations {
				// Cycle through watcher IDs
				watcherID := int64((id*numIterations + j) % numWatchers)

				// Re-register if unregistered
				if _, ok := b.watchers.Load(watcherID); !ok {
					w := NewWatcherInfo(watcherID, 1, []byte("/test"), nil, false, false, nil)
					b.watchers.Store(watcherID, w)
				}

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

	for i := range numGoroutines {
		wg.Add(1)
		go func(goroutineID int) {
			defer wg.Done()
			for j := range numUpdates {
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

	for i := range numGoroutines {
		wg.Add(1)
		go func(goroutineID int) {
			defer wg.Done()
			for j := range numUpdates {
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

// TestBroadcasterRegisterUnregisterRace tests for race conditions when
// registering and unregistering watchers concurrently.
func TestBroadcasterRegisterUnregisterRace(t *testing.T) {
	b := &DefaultBroadcaster{}
	b.tailer = newWatchTailer(b)

	ctx, cancel := context.WithCancel(context.Background())
	b.ctx = ctx
	b.cancelFn = cancel
	defer cancel()

	const numGoroutines = 10
	const numOperations = 1000

	var wg sync.WaitGroup
	var nextID atomic.Int64

	// Goroutines registering watchers
	for range numGoroutines {
		wg.Go(func() {
			for range numOperations {
				id := nextID.Add(1)
				b.watchID.Store(id)
				w := NewWatcherInfo(id, 1, []byte("/test"), nil, false, false, nil)
				b.watchers.Store(id, w)
			}
		})
	}

	// Goroutines unregistering watchers
	for range numGoroutines {
		wg.Go(func() {
			for j := range numOperations {
				// Try to unregister a random ID
				id := int64(j % 100)
				b.Unregister(id)
			}
		})
	}

	// Goroutines iterating watchers (like in event delivery)
	for range numGoroutines {
		wg.Go(func() {
			for range numOperations {
				b.watchers.Range(func(_, v any) bool {
					_ = v.(*WatcherInfo).WatchID() // Access watcher
					return true
				})
			}
		})
	}

	wg.Wait()
}

// TestGoroutineLeakOnShutdown tests that no goroutines are leaked during shutdown.
// This is a general test that can help detect issues like untracked goroutines.
func TestGoroutineLeakOnShutdown(t *testing.T) {
	// Get initial goroutine count (with some buffer for test infrastructure)
	initialCount := runtime.NumGoroutine()

	// Run multiple iterations to amplify any leaks
	for range 5 {
		b := &DefaultBroadcaster{}
		b.tailer = newWatchTailer(b)

		ctx, cancel := context.WithCancel(context.Background())
		b.ctx = ctx
		b.cancelFn = cancel

		// Register some watchers
		for i := range int64(10) {
			w := NewWatcherInfo(i, 1, []byte("/test"), nil, false, false, nil)
			b.watchers.Store(i, w)
		}

		// Simulate some activity
		for i := range 10 {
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
	for range numGoroutines {
		wg.Go(func() {
			for range numOperations {
				_ = w.LastDeliveredRevision()
			}
		})
	}

	// Goroutines writing LastDeliveredRevision
	for i := range numGoroutines {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := range numOperations {
				w.SetLastDeliveredRevision(int64(id*numOperations + j))
			}
		}(i)
	}

	// Goroutines reading other fields (should be safe, but verify)
	for range numGoroutines {
		wg.Go(func() {
			for range numOperations {
				_ = w.Key()
				_ = w.RangeEnd()
				_ = w.Filters()
				_ = w.PrevKv()
				_ = w.ProgressNotify()
				_ = w.StartRevision()
				_ = w.WatchID()
			}
		})
	}

	wg.Wait()
}
