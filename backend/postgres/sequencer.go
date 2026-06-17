// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sync/atomic"

	"github.com/Azure/dovetail/pkg/logger"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Sequencer implements the backend.Sequencer interface using PostgreSQL native sequences.
//
// PostgreSQL sequences are highly optimized for concurrent access and provide
// much better performance than CAS-based approaches. Using CACHE on the sequence
// allows multiple values to be allocated with minimal overhead.
//
// This implementation:
// 1. Creates a unique PostgreSQL sequence for each key
// 2. Uses nextval() for allocation (single SQL call, no CAS loop)
// 3. Tracks the current value in memory for fast reads
type Sequencer struct {
	pool    *pgxpool.Pool
	seqName string        // Sanitized PostgreSQL sequence name
	current atomic.Uint64 // Last known/allocated sequence number
}

// NewSequencer creates a new PostgreSQL-native sequencer for the given key.
//
// The key is hashed to create a valid PostgreSQL sequence identifier.
// The sequence is created if it doesn't exist, with caching for better performance.
func NewSequencer(pool *pgxpool.Pool, key []byte) (*Sequencer, error) {
	// Generate a safe sequence name from the key hash
	// PostgreSQL identifiers max 63 chars, sequence names need to be unique
	hash := sha256.Sum256(key)
	seqName := "dovetail_seq_" + hex.EncodeToString(hash[:8])

	ctx := context.Background()

	// Create the sequence if it doesn't exist
	// CACHE 1 ensures strict ordering across all connections in a connection pool.
	// With CACHE > 1, each connection pre-allocates its own block of sequence values,
	// causing out-of-order revisions (e.g., 1, 101, 2, 102...).
	_, err := pool.Exec(ctx, fmt.Sprintf(`
		CREATE SEQUENCE IF NOT EXISTS %s
		START 1
		INCREMENT 1
		MINVALUE 1
		NO MAXVALUE
		CACHE 1
	`, seqName))
	if err != nil {
		return nil, fmt.Errorf("failed to create sequence %s: %w", seqName, err)
	}

	// Load the current value
	var currentVal int64
	err = pool.QueryRow(ctx, fmt.Sprintf("SELECT last_value FROM %s", seqName)).Scan(&currentVal) //nolint:perfsprint
	if err != nil {
		// If sequence was just created and never used, last_value might not be set correctly
		// This is fine, we'll just start from 0
		currentVal = 0
	}

	s := &Sequencer{
		pool:    pool,
		seqName: seqName,
	}
	s.current.Store(uint64(currentVal))

	return s, nil
}

// Next allocates and returns the next sequence number.
//
// This uses PostgreSQL's native nextval() function which is highly optimized
// for concurrent access. With CACHE enabled, multiple values can be allocated
// per session with minimal overhead.
func (s *Sequencer) Next(ctx context.Context) (uint64, error) {
	var next int64
	err := s.pool.QueryRow(ctx, fmt.Sprintf("SELECT nextval('%s')", s.seqName)).Scan(&next)
	if err != nil {
		return 0, fmt.Errorf("failed to allocate sequence: %w", err)
	}

	// Update current if this is higher than what we've seen
	nextUint := uint64(next)
	for {
		cur := s.current.Load()
		if nextUint <= cur {
			break
		}
		if s.current.CompareAndSwap(cur, nextUint) {
			break
		}
	}

	return nextUint, nil
}

// Current returns the last allocated sequence number without allocating a new one.
//
// This returns the highest sequence number observed by this instance. In a
// distributed environment, other connections may have allocated higher values.
func (s *Sequencer) Current() uint64 {
	return s.current.Load()
}

// SetCurrent updates the sequencer's current observed highest revision.
//
// Use this when a process observes a revision allocated by another host which
// is higher than any locally allocated or previously observed revision.
//
// For PostgreSQL sequences, this also advances the sequence value in the
// database to ensure future allocations start after the observed value.
func (s *Sequencer) SetCurrent(observedRevision uint64) {
	// Update in-memory value
	for {
		cur := s.current.Load()
		if observedRevision <= cur {
			return
		}
		if s.current.CompareAndSwap(cur, observedRevision) {
			break
		}
	}

	// Advance the PostgreSQL sequence to avoid gaps
	// setval(regclass, bigint, is_called) - with is_called=true, next nextval() returns this+1
	ctx := context.Background()
	_, err := s.pool.Exec(ctx, fmt.Sprintf("SELECT setval('%s', $1, true)", s.seqName), int64(observedRevision))
	if err != nil {
		// Log error but don't fail - the in-memory value is still updated
		// and this will eventually be corrected on the next allocation
		logger.Warn("Failed to advance PostgreSQL sequence",
			"sequence", s.seqName,
			"observedRevision", observedRevision,
			"error", err)
	}
}

// Close releases resources associated with the sequencer.
// For PostgreSQL sequences, this is a no-op as the sequence persists in the database.
func (s *Sequencer) Close() error {
	return nil
}
