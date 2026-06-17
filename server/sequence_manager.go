// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"errors"
	"fmt"
	"sync"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/backend/postgres"
	"github.com/Azure/dovetail/pkg/logger"
)

// SequenceManager consolidates sequence allocation fields and methods for the Store.
// It manages pattern sequencers and provides globally unique IDs via a cached-timestamp
// monotonic counter (see monotonicID).
type SequenceManager struct {
	backend backend.Backend

	// idGen is a lock-free monotonic uint64 ID generator used for globally
	// unique, monotonically increasing watch-event sequence numbers.
	idGen *monotonicID

	// Configurable sequencer batch size (0 = use backend default)
	sequencerBatchSize uint64

	// Pattern sequencers for assigning watch event sequence numbers using the backend sequences
	// These are shared across transactions for efficiency
	patternSequencers   map[string]backend.Sequencer
	patternSequencersMu sync.RWMutex
}

// NewSequenceManager creates a new SequenceManager.
func NewSequenceManager(be backend.Backend, sequencerBatchSize uint64) (*SequenceManager, error) {
	return &SequenceManager{
		backend:            be,
		patternSequencers:  make(map[string]backend.Sequencer),
		idGen:              newMonotonicID(),
		sequencerBatchSize: sequencerBatchSize,
	}, nil
}

// Close closes all sequencers to unblock any pending Next() calls,
// and stops the background ID generator goroutine.
func (sm *SequenceManager) Close() error {
	// Stop the background ticker goroutine and wait for it to exit.
	sm.idGen.Stop()

	sm.patternSequencersMu.Lock()
	defer sm.patternSequencersMu.Unlock()

	for _, seq := range sm.patternSequencers {
		if err := seq.Close(); err != nil {
			logger.Error("Failed to close sequencer", "error", err)
		}
	}
	sm.patternSequencers = make(map[string]backend.Sequencer) // Clear the map
	return nil
}

// Reset clears all cached pattern sequencers so they are reloaded from the database.
// Used during snapshot restore when DB sequences have been reset.
func (sm *SequenceManager) Reset() {
	sm.patternSequencersMu.Lock()
	defer sm.patternSequencersMu.Unlock()

	for _, seq := range sm.patternSequencers {
		if err := seq.Close(); err != nil {
			logger.Error("Failed to close sequencer during reset", "error", err)
		}
	}
	sm.patternSequencers = make(map[string]backend.Sequencer)
}

// NextSequence allocates and returns the next sequence number for a pattern.
// Uses a cached-timestamp monotonic counter for globally unique, monotonically
// increasing IDs with no external dependencies and no DNS resolution.
// This method is thread-safe.
func (sm *SequenceManager) NextSequence(seqKey []byte) (uint64, error) {
	return sm.idGen.NextID(), nil
}

// GetCurrentSequence returns the current sequence number for a pattern.
// Creates a sequencer if one doesn't exist yet, which will load the current value from the backend.
func (sm *SequenceManager) GetCurrentSequence(seqKey []byte) uint64 {
	seq, err := sm.getOrCreateSequencer(seqKey)
	if err != nil {
		// If we can't create a sequencer, return 0
		return 0
	}
	return seq.Current()
}

// getOrCreateSequencer returns an existing sequencer or creates a new one.
// This method is thread-safe and uses double-checked locking for efficiency.
// Uses seqKey directly as the cache key since it already contains all pattern information.
func (sm *SequenceManager) getOrCreateSequencer(seqKey []byte) (backend.Sequencer, error) {
	seqKeyStr := string(seqKey)

	// Fast path: check if sequencer already exists
	sm.patternSequencersMu.RLock()
	if seq, ok := sm.patternSequencers[seqKeyStr]; ok {
		sm.patternSequencersMu.RUnlock()
		return seq, nil
	}
	sm.patternSequencersMu.RUnlock()

	// Slow path: create new sequencer
	sm.patternSequencersMu.Lock()
	defer sm.patternSequencersMu.Unlock()

	// Double-check after acquiring write lock
	if seq, ok := sm.patternSequencers[seqKeyStr]; ok {
		return seq, nil
	}

	var seq backend.Sequencer
	var err error

	// Try to create a native sequencer based on backend type
	switch be := sm.backend.(type) {
	case *postgres.Backend:
		// PostgreSQL backend - use batching sequencer for reduced connection pressure
		// The batching sequencer pre-allocates ranges of sequence values,
		// reducing DB calls from 1-per-revision to 1-per-batch (default 1000)
		cfg := postgres.DefaultBatchingSequencerConfig()
		if sm.sequencerBatchSize > 0 {
			cfg.BatchSize = sm.sequencerBatchSize
		}
		seq, err = postgres.NewBatchingSequencer(be.GetPool(), seqKey, cfg)
		if err != nil {
			return nil, fmt.Errorf("failed to create postgres batching sequencer: %w", err)
		}

	default:
		// Fallback: try CAS-based sequencer for backends that support it
		return nil, errors.New("backend does not support sequencer creation")
	}

	// Cache the sequencer
	sm.patternSequencers[seqKeyStr] = seq

	return seq, nil
}
