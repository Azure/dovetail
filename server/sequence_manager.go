package server

import (
	"fmt"
	"sync"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/backend/postgres"
	"github.com/Azure/dovetail/pkg/logger"

	goflake "github.com/davidnarayan/go-flake"
)

// SequenceManager consolidates sequence allocation fields and methods for the Store.
// It manages pattern sequencers and provides globally unique IDs via Snowflake.
type SequenceManager struct {
	backend backend.Backend

	// Snowflake-style ID generator for globally unique, monotonically increasing IDs
	flake *goflake.Flake

	// Configurable sequencer batch size (0 = use backend default)
	sequencerBatchSize uint64

	// Pattern sequencers for assigning watch event sequence numbers using the backend sequences
	// These are shared across transactions for efficiency
	patternSequencers   map[string]backend.Sequencer
	patternSequencersMu sync.RWMutex
}

// NewSequenceManager creates a new SequenceManager.
// Returns an error if the flake generator cannot be created.
func NewSequenceManager(be backend.Backend, sequencerBatchSize uint64) (*SequenceManager, error) {
	flake, err := goflake.New()
	if err != nil {
		return nil, fmt.Errorf("failed to create flake generator: %w", err)
	}

	return &SequenceManager{
		backend:            be,
		patternSequencers:  make(map[string]backend.Sequencer),
		flake:              flake,
		sequencerBatchSize: sequencerBatchSize,
	}, nil
}

// Close closes all sequencers to unblock any pending Next() calls.
func (sm *SequenceManager) Close() error {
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

// NextSequence allocates and returns the next sequence number for a pattern.
// Uses a Snowflake-style ID generator for globally unique, monotonically increasing IDs.
// This method is thread-safe.
func (sm *SequenceManager) NextSequence(seqKey []byte) (uint64, error) {
	return uint64(sm.flake.NextId()), nil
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
		return nil, fmt.Errorf("backend does not support sequencer creation")
	}

	// Cache the sequencer
	sm.patternSequencers[seqKeyStr] = seq

	return seq, nil
}
