// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNewSequenceManager(t *testing.T) {
	t.Parallel()

	sm, err := NewSequenceManager(nil, 0)
	if err != nil {
		t.Fatalf("NewSequenceManager() error = %v", err)
	}
	require.NotNil(t, sm, "NewSequenceManager() returned nil")

	// Verify internal state is initialized
	if sm.patternSequencers == nil {
		t.Error("patternSequencers is nil")
	}
	if sm.idGen == nil {
		t.Error("idGen is nil")
	}
}

func TestSequenceManager_NextSequence(t *testing.T) {
	t.Parallel()

	sm, err := NewSequenceManager(nil, 0)
	if err != nil {
		t.Fatalf("NewSequenceManager() error = %v", err)
	}

	// Get multiple sequence numbers and verify they're unique
	seen := make(map[uint64]bool)
	for i := 0; i < 100; i++ {
		seq, err := sm.NextSequence([]byte("test-pattern"))
		if err != nil {
			t.Fatalf("NextSequence() error = %v", err)
		}
		if seen[seq] {
			t.Errorf("NextSequence() returned duplicate sequence: %d", seq)
		}
		seen[seq] = true
	}
}

func TestSequenceManager_NextSequence_Monotonic(t *testing.T) {
	t.Parallel()

	sm, err := NewSequenceManager(nil, 0)
	if err != nil {
		t.Fatalf("NewSequenceManager() error = %v", err)
	}

	// Verify sequences are monotonically increasing
	var prev uint64
	for i := 0; i < 100; i++ {
		seq, err := sm.NextSequence([]byte("test-pattern"))
		if err != nil {
			t.Fatalf("NextSequence() error = %v", err)
		}
		if seq <= prev {
			t.Errorf("NextSequence() not monotonic: got %d, previous was %d", seq, prev)
		}
		prev = seq
	}
}

func TestSequenceManager_NextSequence_Concurrent(t *testing.T) {
	t.Parallel()

	sm, err := NewSequenceManager(nil, 0)
	if err != nil {
		t.Fatalf("NewSequenceManager() error = %v", err)
	}

	const numGoroutines = 10
	const numIterations = 100

	var wg sync.WaitGroup
	results := make(chan uint64, numGoroutines*numIterations)

	// Spawn goroutines to call NextSequence concurrently
	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < numIterations; j++ {
				seq, err := sm.NextSequence([]byte("concurrent-pattern"))
				if err != nil {
					t.Errorf("NextSequence() error = %v", err)
					return
				}
				results <- seq
			}
		}()
	}

	wg.Wait()
	close(results)

	// Verify all sequences are unique
	seen := make(map[uint64]bool)
	for seq := range results {
		if seen[seq] {
			t.Errorf("Concurrent NextSequence() returned duplicate sequence: %d", seq)
		}
		seen[seq] = true
	}

	if len(seen) != numGoroutines*numIterations {
		t.Errorf("Expected %d unique sequences, got %d", numGoroutines*numIterations, len(seen))
	}
}

func TestSequenceManager_Close(t *testing.T) {
	t.Parallel()

	sm, err := NewSequenceManager(nil, 0)
	if err != nil {
		t.Fatalf("NewSequenceManager() error = %v", err)
	}

	// Close should succeed even with no sequencers
	if err := sm.Close(); err != nil {
		t.Errorf("Close() error = %v", err)
	}

	// Verify map was cleared
	sm.patternSequencersMu.RLock()
	if len(sm.patternSequencers) != 0 {
		t.Error("Close() did not clear patternSequencers map")
	}
	sm.patternSequencersMu.RUnlock()
}

func TestSequenceManager_GetCurrentSequence_NilBackend(t *testing.T) {
	t.Parallel()

	sm, err := NewSequenceManager(nil, 0)
	if err != nil {
		t.Fatalf("NewSequenceManager() error = %v", err)
	}

	// GetCurrentSequence with nil backend should return 0
	seq := sm.GetCurrentSequence([]byte("test-pattern"))
	if seq != 0 {
		t.Errorf("GetCurrentSequence() = %d, want 0 for nil backend", seq)
	}
}
