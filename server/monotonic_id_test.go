// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"sync"
	"testing"
	"time"
)

func TestMonotonicID_NextID_Unique(t *testing.T) {
	t.Parallel()

	m := newMonotonicID()
	defer m.Stop()

	seen := make(map[uint64]bool, 1000)
	for i := 0; i < 1000; i++ {
		id := m.NextID()
		if seen[id] {
			t.Errorf("NextID() returned duplicate ID: %d", id)
		}
		seen[id] = true
	}
}

func TestMonotonicID_NextID_Monotonic(t *testing.T) {
	t.Parallel()

	m := newMonotonicID()
	defer m.Stop()

	var prev uint64
	for i := 0; i < 1000; i++ {
		id := m.NextID()
		if id <= prev {
			t.Errorf("NextID() not monotonic: got %d, previous was %d (iteration %d)", id, prev, i)
		}
		prev = id
	}
}

func TestMonotonicID_NextID_Concurrent(t *testing.T) {
	t.Parallel()

	m := newMonotonicID()
	defer m.Stop()

	const numGoroutines = 20
	const numIterations = 500

	results := make(chan uint64, numGoroutines*numIterations)

	var wg sync.WaitGroup
	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < numIterations; j++ {
				results <- m.NextID()
			}
		}()
	}

	wg.Wait()
	close(results)

	seen := make(map[uint64]bool, numGoroutines*numIterations)
	for id := range results {
		if seen[id] {
			t.Errorf("Concurrent NextID() returned duplicate ID: %d", id)
		}
		seen[id] = true
	}

	if len(seen) != numGoroutines*numIterations {
		t.Errorf("expected %d unique IDs, got %d", numGoroutines*numIterations, len(seen))
	}
}

func TestMonotonicID_Stop_Idempotent(t *testing.T) {
	t.Parallel()

	m := newMonotonicID()

	// Stop should be safe to call multiple times.
	m.Stop()
	m.Stop()
	m.Stop()
}

func TestMonotonicID_NextID_AfterStop(t *testing.T) {
	t.Parallel()

	m := newMonotonicID()
	m.Stop()

	// NextID() must still work after Stop(): IDs are unique and monotone
	// even with a frozen timestamp (counter keeps incrementing).
	seen := make(map[uint64]bool, 100)
	var prev uint64
	for i := 0; i < 100; i++ {
		id := m.NextID()
		if seen[id] {
			t.Errorf("NextID() after Stop() returned duplicate ID: %d", id)
		}
		seen[id] = true
		if id <= prev {
			t.Errorf("NextID() after Stop() not monotonic: got %d, previous was %d", id, prev)
		}
		prev = id
	}
}

func TestMonotonicID_TimestampComponent(t *testing.T) {
	t.Parallel()

	m := newMonotonicID()
	defer m.Stop()

	// Allow the ticker to fire at least once.
	time.Sleep(5 * time.Millisecond)

	id := m.NextID()
	// The high 44 bits should be a Unix millisecond timestamp near now.
	ms := int64(id >> 20)
	now := time.Now().UnixMilli()

	// Allow 500 ms of slack for slow test environments.
	if ms < now-500 || ms > now+500 {
		t.Errorf("ID timestamp component %d ms is not near now (%d ms), delta=%d ms", ms, now, now-ms)
	}
}
