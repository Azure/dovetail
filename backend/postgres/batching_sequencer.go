// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Azure/dovetail/pkg/logger"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Batching sequencer configuration constants.
const (
	// defaultSequencerBatchSize is the number of sequence IDs allocated per
	// batch from PostgreSQL. Larger batches reduce round-trips but increase
	// wasted IDs on restart.
	defaultSequencerBatchSize = 10000

	// defaultRefillThreshold is the fraction of remaining IDs (0.0-1.0) at
	// which a background refill is triggered. At 0.2 (20%), refill starts
	// when 8000 of 10000 IDs have been consumed.
	defaultRefillThreshold = 0.2

	// backgroundRefillTimeout is the maximum time allowed for a background
	// batch refill from PostgreSQL. Prevents indefinite blocking if the
	// database is slow.
	backgroundRefillTimeout = 5 * time.Second
)

// BatchingSequencer implements backend.Sequencer with lock-free range-based pre-allocation.
//
// Instead of making a database call for every sequence number, this sequencer
// pre-allocates ranges of sequence numbers and hands them out from memory using
// atomic operations (no locks in the fast path).
//
// Key features:
//   - Lock-free allocation using atomic CAS in the fast path
//   - Background refill when range is ~80% depleted
//   - Falls back to synchronous allocation only if background refill hasn't completed
//
// For example, with a batch size of 1000:
//   - First Next() call allocates range [1, 1000] with one DB call
//   - Next 999 calls return values from memory with zero DB calls and zero locks
//   - At ~800 allocations, background refill starts pre-fetching next range
//   - 1001st call instantly swaps to pre-fetched range (no DB call)
type BatchingSequencer struct {
	pool      *pgxpool.Pool
	seqName   string
	batchSize uint64

	// Lock-free allocation using atomics
	current atomic.Uint64 // Next value to hand out (atomic)
	end     atomic.Uint64 // End of current range (exclusive, atomic)

	// Background refill coordination
	refillMu       sync.Mutex    // Only for refill operations
	refillInFlight atomic.Bool   // Is a background refill running?
	nextStart      atomic.Uint64 // Pre-fetched next range start
	nextEnd        atomic.Uint64 // Pre-fetched next range end

	// Threshold: trigger refill when remaining < batchSize * refillThreshold
	refillThreshold float64 // e.g., 0.2 means refill when 20% remaining

	// Highest observed value (for Current() method)
	observed atomic.Uint64

	closed atomic.Bool
}

// BatchingSequencerConfig holds configuration for the batching sequencer
type BatchingSequencerConfig struct {
	// BatchSize is the number of sequence values to pre-allocate at once.
	// Higher values reduce DB calls but may create larger gaps on restart.
	// Default: 1000
	BatchSize uint64
}

// DefaultBatchingSequencerConfig returns sensible defaults
func DefaultBatchingSequencerConfig() BatchingSequencerConfig {
	return BatchingSequencerConfig{
		BatchSize: defaultSequencerBatchSize,
	}
}

// NewBatchingSequencer creates a new batching sequencer for the given key.
//
// The underlying PostgreSQL sequence is created if it doesn't exist.
// The batch size determines how many sequence values are pre-allocated
// with each database call.
func NewBatchingSequencer(pool *pgxpool.Pool, key []byte, config BatchingSequencerConfig) (*BatchingSequencer, error) {
	if config.BatchSize == 0 {
		config.BatchSize = defaultSequencerBatchSize
	}

	// Create the underlying sequence using the same naming convention
	seq, err := NewSequencer(pool, key)
	if err != nil {
		return nil, err
	}

	bs := &BatchingSequencer{
		pool:            pool,
		seqName:         seq.seqName,
		batchSize:       config.BatchSize,
		refillThreshold: defaultRefillThreshold, // Trigger refill at 20% remaining
	}

	// Initialize observed with current sequence value
	bs.observed.Store(seq.current.Load())

	return bs, nil
}

// Next allocates and returns the next sequence number.
//
// This method is thread-safe. Under high concurrency, most calls will
// return immediately from the pre-allocated range using lock-free atomic CAS.
func (s *BatchingSequencer) Next(ctx context.Context) (uint64, error) {
	if s.closed.Load() {
		return 0, errors.New("sequencer is closed")
	}

	for {
		current := s.current.Load()
		end := s.end.Load()

		if current < end {
			// Fast path: CAS to claim the next value
			if s.current.CompareAndSwap(current, current+1) {
				s.updateObserved(current)
				s.maybeStartBackgroundRefill(current+1, end)
				return current, nil
			}
			// CAS failed, another goroutine got it - retry
			continue
		}

		// Range exhausted - try to swap in pre-fetched range
		if s.trySwapToNextRange() {
			continue // Retry with new range
		}

		// No pre-fetched range ready - fall back to synchronous allocation
		if err := s.allocateRangeSync(ctx); err != nil {
			return 0, err
		}
		// Retry with newly allocated range
	}
}

// NextN allocates and returns n consecutive sequence numbers.
//
// This method is thread-safe. For efficiency with lock-free atomics,
// it calls Next() n times. Under typical load with pre-fetched ranges,
// this is very fast as each call is just an atomic CAS.
func (s *BatchingSequencer) NextN(ctx context.Context, n int) ([]uint64, error) {
	if s.closed.Load() {
		return nil, errors.New("sequencer is closed")
	}

	if n <= 0 {
		return nil, nil
	}

	revisions := make([]uint64, n)
	for i := 0; i < n; i++ {
		rev, err := s.Next(ctx)
		if err != nil {
			return nil, err
		}
		revisions[i] = rev
	}
	return revisions, nil
}

// maybeStartBackgroundRefill checks if we should start a background refill.
func (s *BatchingSequencer) maybeStartBackgroundRefill(current, end uint64) {
	remaining := end - current
	threshold := uint64(float64(s.batchSize) * s.refillThreshold)

	// Check if we should start a background refill
	if remaining > threshold {
		return // Still have plenty
	}

	// Check if a pre-fetched range is already ready
	if s.nextEnd.Load() > 0 {
		return // Already have next range ready
	}

	// Try to start background refill (only one at a time)
	if !s.refillInFlight.CompareAndSwap(false, true) {
		return // Another refill already in progress
	}

	// Start background refill
	go s.backgroundRefill()
}

// backgroundRefill fetches a new range from the database in the background.
func (s *BatchingSequencer) backgroundRefill() {
	defer s.refillInFlight.Store(false)

	ctx, cancel := context.WithTimeout(context.Background(), backgroundRefillTimeout)
	defer cancel()

	// Must hold refillMu to prevent racing with allocateRangeSync
	s.refillMu.Lock()
	defer s.refillMu.Unlock()

	// Double-check: another goroutine may have already allocated a range
	if s.nextEnd.Load() > 0 {
		return // Already have a pre-fetched range
	}

	start, end, err := s.fetchRangeFromDB(ctx)
	if err != nil {
		return // Failed, will retry on next check
	}

	// Store pre-fetched range
	s.nextStart.Store(start)
	s.nextEnd.Store(end)
}

// trySwapToNextRange attempts to swap in the pre-fetched range.
func (s *BatchingSequencer) trySwapToNextRange() bool {
	nextEnd := s.nextEnd.Load()

	if nextEnd == 0 {
		return false // No pre-fetched range ready
	}

	// Try to swap in the new range
	s.refillMu.Lock()
	defer s.refillMu.Unlock()

	// Double-check after acquiring lock
	if s.current.Load() < s.end.Load() {
		return true // Another goroutine already swapped in a range
	}

	// Re-check nextEnd after acquiring lock (it might have been consumed)
	nextStart := s.nextStart.Load()
	nextEnd = s.nextEnd.Load()
	if nextEnd == 0 {
		return false
	}

	// Swap in the pre-fetched range
	s.current.Store(nextStart)
	s.end.Store(nextEnd)
	s.nextStart.Store(0)
	s.nextEnd.Store(0)

	return true
}

// allocateRangeSync performs synchronous range allocation when no pre-fetched range is available.
func (s *BatchingSequencer) allocateRangeSync(ctx context.Context) error {
	s.refillMu.Lock()
	defer s.refillMu.Unlock()

	// Double-check: maybe another goroutine already allocated
	if s.current.Load() < s.end.Load() {
		return nil
	}

	// Check if pre-fetched range became available
	if s.nextEnd.Load() > 0 {
		s.current.Store(s.nextStart.Load())
		s.end.Store(s.nextEnd.Load())
		s.nextStart.Store(0)
		s.nextEnd.Store(0)
		return nil
	}

	// Synchronous fetch
	start, end, err := s.fetchRangeFromDB(ctx)
	if err != nil {
		return err
	}

	s.current.Store(start)
	s.end.Store(end)
	return nil
}

// fetchRangeFromDB fetches a new range of sequence values from the database.
func (s *BatchingSequencer) fetchRangeFromDB(ctx context.Context) (uint64, uint64, error) {
	// Use setval to advance the sequence by batchSize and get the new end value.
	// We use nextval first to get the current position, then setval to reserve a range.
	//
	// The sequence:
	// 1. Get current value with nextval (this also advances by 1)
	// 2. Use setval to advance to current + batchSize - 1
	// 3. Our range is [nextval_result, nextval_result + batchSize)

	var startVal int64
	err := s.pool.QueryRow(ctx, fmt.Sprintf("SELECT nextval('%s')", s.seqName)).Scan(&startVal)
	if err != nil {
		return 0, 0, fmt.Errorf("failed to get sequence start: %w", err)
	}

	// Reserve the rest of the batch by advancing the sequence
	// setval(seq, value, is_called=true) means next nextval() returns value+1
	endVal := startVal + int64(s.batchSize) - 1
	_, err = s.pool.Exec(ctx, fmt.Sprintf("SELECT setval('%s', $1, true)", s.seqName), endVal)
	if err != nil {
		return 0, 0, fmt.Errorf("failed to reserve sequence range: %w", err)
	}

	return uint64(startVal), uint64(endVal) + 1, nil
}

// updateObserved updates the observed maximum if the new value is higher.
func (s *BatchingSequencer) updateObserved(val uint64) {
	for {
		cur := s.observed.Load()
		if val <= cur {
			return
		}
		if s.observed.CompareAndSwap(cur, val) {
			return
		}
	}
}

// Current returns the last allocated sequence number without allocating a new one.
//
// This returns the highest sequence number that has been successfully
// allocated by this sequencer instance.
func (s *BatchingSequencer) Current() uint64 {
	return s.observed.Load()
}

// SetCurrent updates the sequencer's current observed highest revision.
//
// Use this when a process observes a revision allocated by another host which
// is higher than any locally allocated or previously observed revision.
//
// This also advances the PostgreSQL sequence to ensure future allocations
// start after the observed value.
func (s *BatchingSequencer) SetCurrent(observedRevision uint64) {
	// Update in-memory observed value
	s.updateObserved(observedRevision)

	// We need to potentially invalidate our current range and advance the sequence
	s.refillMu.Lock()
	defer s.refillMu.Unlock()

	// If the observed revision is within or beyond our current range,
	// we need to invalidate the range so the next allocation starts fresh
	if observedRevision >= s.current.Load() {
		// Invalidate current range - next Next() will allocate a new range
		s.current.Store(0)
		s.end.Store(0)

		// Also invalidate any pre-fetched range
		s.nextStart.Store(0)
		s.nextEnd.Store(0)

		// Advance the PostgreSQL sequence to avoid conflicts
		ctx := context.Background()
		_, err := s.pool.Exec(ctx, fmt.Sprintf("SELECT setval('%s', $1, true)", s.seqName), int64(observedRevision))
		if err != nil {
			// Log error but don't fail - the next allocation will handle it
			logger.Warn("Failed to advance PostgreSQL sequence",
				"sequence", s.seqName,
				"observedRevision", observedRevision,
				"error", err)
		}
	}
}

// Close releases resources associated with the sequencer.
func (s *BatchingSequencer) Close() error {
	s.closed.Store(true)
	return nil
}
