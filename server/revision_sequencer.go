package server

import (
	"container/heap"
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Azure/dovetail/pkg/logger"

	"github.com/jackc/pgx/v5/pgxpool"
)

// int64Heap implements heap.Interface for int64 values (min-heap).
// This allows O(log n) insertion and O(1) peek at minimum.
type int64Heap []int64

func (h int64Heap) Len() int           { return len(h) }
func (h int64Heap) Less(i, j int) bool { return h[i] < h[j] }
func (h int64Heap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }

func (h *int64Heap) Push(x any) {
	*h = append(*h, x.(int64))
}

func (h *int64Heap) Pop() any {
	old := *h
	n := len(old)
	x := old[n-1]
	*h = old[:n-1]
	return x
}

const (
	// DefaultBumpSize is how much to increment the sequence when bumping
	DefaultBumpSize = 100000

	// DefaultBumpThreshold is how close to upperBound before triggering a bump
	DefaultBumpThreshold = 50000

	// WatermarkSyncInterval is how often the in-memory watermark is synced to the database
	WatermarkSyncInterval = 100 * time.Millisecond

	// StuckWatermarkThreshold is the pending heap size above which we check for stuck watermark
	StuckWatermarkThreshold = 10000

	// StuckWatermarkTimeout is how long the watermark must be stuck before recovery
	StuckWatermarkTimeout = 30 * time.Second
)

// RevisionSequencer manages revision allocation and visibility watermark using in-memory tracking.
//
// Allocation uses a simple atomic counter with a PostgreSQL sequence as the durable upper bound.
// The fast path is a single atomic Add. A background goroutine bumps the sequence when the
// counter approaches the upper bound.
//
// Watermark advancement uses a per-revision min-heap. When a revision is committed
// or abandoned, it's added to the heap. The watermark advances while heap.min == watermark+1.
// Stuck watermark detection and recovery handles cases where revisions are never completed.
type RevisionSequencer struct {
	pool       *pgxpool.Pool
	instanceID string

	// Atomic allocation with sequence upper bound
	nextRevision  atomic.Int64 // Current allocation counter
	upperBound    atomic.Int64 // Max allowed revision (from DB sequence)
	bumpThreshold int64        // Trigger bump when this close to bound
	bumpSize      int64        // How much to increment sequence

	// Signaling for background bumper
	bumpCh chan struct{}

	// Simplified watermark tracking using per-revision min-heap.
	// When a revision is committed or abandoned, add it to pendingHeap.
	// Advance watermark while heap.min == visibleRevision + 1.
	mu          sync.Mutex
	pendingHeap int64Heap // Min-heap of committed/abandoned revisions > visibleRevision

	// Watermark - highest revision where all prior revisions are committed/abandoned
	visibleRevision atomic.Int64

	// Stuck watermark detection
	lastVisibleRevision int64
	lastAdvanceTime     time.Time

	// Channel-based subscribers for watermark notifications.
	// Each subscriber gets a buffered channel; non-blocking sends ensure no goroutine explosion.
	// Pattern workers use select with timeout for reliable delivery without dropped notifications.
	subscribers   []chan int64
	subscribersMu sync.RWMutex

	// Background goroutine control
	ctx      context.Context
	cancelFn context.CancelFunc
	wg       sync.WaitGroup
}

// NewRevisionSequencer creates a new RevisionSequencer
func NewRevisionSequencer(pool *pgxpool.Pool, instanceID string) *RevisionSequencer {
	s := &RevisionSequencer{
		pool:          pool,
		instanceID:    instanceID,
		bumpThreshold: DefaultBumpThreshold,
		bumpSize:      DefaultBumpSize,
		bumpCh:        make(chan struct{}, 1),
		pendingHeap:   make(int64Heap, 0),
		subscribers:   make([]chan int64, 0),
	}
	return s
}

// Initialize sets up the RevisionSequencer by loading the current max revision from kv_events
// and ensuring the revision counter is synced past that point.
func (s *RevisionSequencer) Initialize(ctx context.Context) error {
	// Query max revision from events table - this is the highest committed revision
	var maxRevision int64
	err := s.pool.QueryRow(ctx, `
		SELECT COALESCE(MAX(revision), 0) FROM kv_events
	`).Scan(&maxRevision)
	if err != nil {
		return fmt.Errorf("failed to query max revision: %w", err)
	}

	// Ensure revision is at least 1 (etcd convention)
	if maxRevision == 0 {
		maxRevision = 1
	}

	// Set watermark and allocation counter
	s.visibleRevision.Store(maxRevision)
	s.nextRevision.Store(maxRevision)
	s.lastVisibleRevision = maxRevision
	s.lastAdvanceTime = time.Now()

	// Ensure sequence is at least maxRevision, then get initial upper bound.
	// On restart, setting to maxRevision is safe because any uncommitted transactions
	// from before the crash were rolled back by PostgreSQL, so re-allocating those
	// revision numbers is safe (no transaction will ever commit them).
	_, err = s.pool.Exec(ctx, `SELECT setval('revision_seq', $1)`, maxRevision)
	if err != nil {
		return fmt.Errorf("failed to sync revision sequence: %w", err)
	}

	// Get initial upper bound from sequence by advancing it once
	var upperBound int64
	err = s.pool.QueryRow(ctx, `SELECT nextval('revision_seq')`).Scan(&upperBound)
	if err != nil {
		return fmt.Errorf("failed to get initial upper bound: %w", err)
	}
	s.upperBound.Store(upperBound)

	// Sync the watermark table for readers
	_, err = s.pool.Exec(ctx, `
		UPDATE revision_watermark
		SET visible_revision = GREATEST(visible_revision, $1), updated_at = now()
		WHERE id = true
	`, maxRevision)
	if err != nil {
		return fmt.Errorf("failed to sync revision watermark: %w", err)
	}

	logger.Info("RevisionSequencer initialized",
		"instanceID", s.instanceID,
		"maxRevision", maxRevision,
		"upperBound", upperBound)

	return nil
}

// Start begins background workers for watermark sync
func (s *RevisionSequencer) Start(ctx context.Context) error {
	s.ctx, s.cancelFn = context.WithCancel(ctx)

	// Start background bumper
	s.wg.Add(1)
	go s.backgroundBumper()

	// Start watermark sync worker (syncs to DB)
	s.wg.Add(1)
	go s.watermarkSyncWorker()

	logger.Info("RevisionSequencer started",
		"instanceID", s.instanceID,
		"upperBound", s.upperBound.Load())

	return nil
}

// Stop gracefully shuts down the RevisionSequencer
func (s *RevisionSequencer) Stop() error {
	s.cancelFn()
	s.wg.Wait()

	// Final watermark sync before shutdown
	s.syncWatermark()

	logger.Info("RevisionSequencer stopped", "instanceID", s.instanceID)
	return nil
}

// AllocateRevisions allocates n consecutive revisions using a simple atomic add.
// Returns the starting revision, count, and the ending revision for tracking.
// Callers compute individual revisions as: start, start+1, start+2, ..., start+count-1
func (s *RevisionSequencer) AllocateRevisions(ctx context.Context, n int) (start int64, count int, endRevision int64, err error) {
	if n <= 0 {
		return 0, 0, 0, nil
	}

	// Fast path: single atomic add
	end := s.nextRevision.Add(int64(n))
	start = end - int64(n) + 1

	// Signal bump if approaching upper bound
	upperBound := s.upperBound.Load()
	if end >= upperBound-s.bumpThreshold {
		s.signalBump()
	}

	// Wait if exceeded upper bound (rare - only happens if bump is slow)
	if end > upperBound {
		if err := s.waitForBump(ctx); err != nil {
			return 0, 0, 0, err
		}
	}

	if logger.IsDebug() {
		logger.Debug("Allocated revisions",
			"instanceID", s.instanceID,
			"start", start,
			"end", end,
			"count", n)
	}

	return start, n, end, nil
}

// signalBump sends a non-blocking signal to the background bumper.
func (s *RevisionSequencer) signalBump() {
	select {
	case s.bumpCh <- struct{}{}:
	default: // Already signaled
	}
}

// waitForBump waits until the upper bound is bumped past our allocation.
func (s *RevisionSequencer) waitForBump(ctx context.Context) error {
	for s.nextRevision.Load() > s.upperBound.Load() {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
			time.Sleep(time.Millisecond)
		}
	}
	return nil
}

// backgroundBumper bumps the sequence when signaled.
// Runs as a background goroutine, proactively maintaining headroom.
func (s *RevisionSequencer) backgroundBumper() {
	defer s.wg.Done()
	for {
		select {
		case <-s.ctx.Done():
			return
		case <-s.bumpCh:
			// Check if bump is actually needed
			if s.nextRevision.Load() < s.upperBound.Load()-s.bumpThreshold {
				continue // False alarm, already bumped
			}

			ctx, cancel := context.WithTimeout(s.ctx, 5*time.Second)
			var newUpperBound int64
			err := s.pool.QueryRow(ctx, `SELECT nextval('revision_seq')`).Scan(&newUpperBound)
			cancel()

			if err != nil {
				// Check if context was cancelled (shutdown)
				if s.ctx.Err() != nil {
					return
				}
				logger.Warn("Failed to bump revision sequence", "error", err)
				// Retry after brief delay
				time.Sleep(100 * time.Millisecond)
				s.signalBump()
				continue
			}

			s.upperBound.Store(newUpperBound)
			logger.Debug("Bumped revision upper bound",
				"newUpperBound", newUpperBound,
				"nextRevision", s.nextRevision.Load())
		}
	}
}

// NextRevision returns the next single revision (convenience method)
func (s *RevisionSequencer) NextRevision(ctx context.Context) (int64, int64, error) {
	start, _, end, err := s.AllocateRevisions(ctx, 1)
	return start, end, err
}

// MarkComplete marks a single revision as complete.
// This advances the watermark so events become visible to watchers.
// Called from defer to ensure all allocated revisions are always completed.
// Both committed and abandoned revisions use this - the watermark only cares
// that a revision slot is "done", not whether data was written.
func (s *RevisionSequencer) MarkComplete(rev int64) {
	if rev <= 0 {
		return
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	// Skip if revision is already at or below the watermark
	if rev <= s.visibleRevision.Load() {
		return
	}

	// Add to pending heap for later advancement
	heap.Push(&s.pendingHeap, rev)
	s.advanceWatermarkLocked()
}

// advanceWatermarkLocked advances the watermark while heap minimum is the next expected revision.
// Caller must hold s.mu.
func (s *RevisionSequencer) advanceWatermarkLocked() {
	currentVisible := s.visibleRevision.Load()

	// Advance while heap minimum is the next expected revision
	for len(s.pendingHeap) > 0 && s.pendingHeap[0] == currentVisible+1 {
		heap.Pop(&s.pendingHeap)
		currentVisible++
		s.visibleRevision.Store(currentVisible)
	}
}

// notifySubscribersLocked sends the new watermark to all subscribers.
// Uses non-blocking sends so slow subscribers don't block advancement.
// Caller must NOT hold subscribersMu (this method acquires it).
func (s *RevisionSequencer) notifySubscribersLocked(newVisible int64) {
	s.subscribersMu.RLock()
	defer s.subscribersMu.RUnlock()
	for _, ch := range s.subscribers {
		select {
		case ch <- newVisible:
		default:
			// Channel full, subscriber will get next notification
		}
	}
}

// GetVisibleRevision returns the current visible revision watermark.
// Events at or below this revision are safe to deliver.
func (s *RevisionSequencer) GetVisibleRevision() int64 {
	return s.visibleRevision.Load()
}

// SafeRevision returns the current safe revision (alias for GetVisibleRevision).
func (s *RevisionSequencer) SafeRevision() int64 {
	return s.GetVisibleRevision()
}

// Subscribe creates a new channel that receives watermark updates.
// The returned channel is buffered (size 1) for non-blocking sends.
// Callers must call Unsubscribe when done to prevent leaks.
func (s *RevisionSequencer) Subscribe() chan int64 {
	ch := make(chan int64, 1)
	s.subscribersMu.Lock()
	s.subscribers = append(s.subscribers, ch)
	s.subscribersMu.Unlock()
	return ch
}

// Unsubscribe removes a subscriber channel and closes it.
// Safe to call multiple times or with a channel that was never subscribed.
func (s *RevisionSequencer) Unsubscribe(ch chan int64) {
	s.subscribersMu.Lock()
	defer s.subscribersMu.Unlock()
	for i, sub := range s.subscribers {
		if sub == ch {
			// Remove from slice by replacing with last element and truncating
			s.subscribers[i] = s.subscribers[len(s.subscribers)-1]
			s.subscribers = s.subscribers[:len(s.subscribers)-1]
			close(ch)
			return
		}
	}
}

// notifySubscribers sends the new watermark to all subscribers.
// Uses non-blocking sends so slow subscribers don't block advancement.
// Subscribers that miss a notification will get the next one.
func (s *RevisionSequencer) notifySubscribers(newVisible int64) {
	s.subscribersMu.RLock()
	defer s.subscribersMu.RUnlock()
	for _, ch := range s.subscribers {
		select {
		case ch <- newVisible:
		default:
			// Channel full, subscriber will get next notification
		}
	}
}

// watermarkSyncWorker periodically syncs the in-memory watermark to the database.
func (s *RevisionSequencer) watermarkSyncWorker() {
	defer s.wg.Done()

	ticker := time.NewTicker(WatermarkSyncInterval)
	defer ticker.Stop()

	for {
		select {
		case <-s.ctx.Done():
			// Final sync before shutdown
			s.syncWatermark()
			return
		case <-ticker.C:
			s.syncWatermark()
			s.detectAndRecoverStuckWatermark()
		}
	}
}

// detectAndRecoverStuckWatermark checks for and recovers from stuck watermark conditions.
// A watermark is considered stuck when:
// - pendingHeap size exceeds StuckWatermarkThreshold
// - visibleRevision hasn't advanced for StuckWatermarkTimeout
// - There's a gap between visibleRevision+1 and the heap minimum
func (s *RevisionSequencer) detectAndRecoverStuckWatermark() {
	s.mu.Lock()
	defer s.mu.Unlock()

	currentVisible := s.visibleRevision.Load()
	heapSize := len(s.pendingHeap)

	// Update tracking if watermark has advanced
	if currentVisible != s.lastVisibleRevision {
		s.lastVisibleRevision = currentVisible
		s.lastAdvanceTime = time.Now()
		return
	}

	// Check if stuck: large heap, no progress for timeout period, and gap exists
	if heapSize < StuckWatermarkThreshold {
		return
	}
	if time.Since(s.lastAdvanceTime) < StuckWatermarkTimeout {
		return
	}
	if len(s.pendingHeap) == 0 {
		return
	}

	heapMin := s.pendingHeap[0]
	gapSize := heapMin - currentVisible - 1
	if gapSize <= 0 {
		return
	}

	logger.Warn("Stuck watermark detected, forcing recovery",
		"visibleRevision", currentVisible,
		"heapMin", heapMin,
		"gapSize", gapSize,
		"pendingHeapSize", heapSize)

	// Force-complete the missing revisions
	for rev := currentVisible + 1; rev < heapMin; rev++ {
		heap.Push(&s.pendingHeap, rev)
	}
	s.advanceWatermarkLocked()

	// Reset tracking after recovery
	s.lastVisibleRevision = s.visibleRevision.Load()
	s.lastAdvanceTime = time.Now()

	logger.Info("Watermark recovery complete",
		"newVisibleRevision", s.visibleRevision.Load())
}

// syncWatermark updates the database watermark table with the in-memory value.
func (s *RevisionSequencer) syncWatermark() {
	visible := s.visibleRevision.Load()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, err := s.pool.Exec(ctx, `
		UPDATE revision_watermark
		SET visible_revision = GREATEST(visible_revision, $1), updated_at = now()
		WHERE id = true
	`, visible)

	if err != nil {
		logger.Warn("Failed to sync watermark", "error", err, "visible", visible)
	}
}

// Stats returns statistics about the RevisionSequencer state.
func (s *RevisionSequencer) Stats() RevisionSequencerStats {
	s.mu.Lock()
	pendingCount := len(s.pendingHeap)
	var heapMin int64
	if pendingCount > 0 {
		heapMin = s.pendingHeap[0]
	}
	s.mu.Unlock()

	visible := s.visibleRevision.Load()
	var gap int64
	if heapMin > 0 && heapMin > visible+1 {
		gap = heapMin - visible - 1
	}

	return RevisionSequencerStats{
		VisibleRevision: visible,
		NextRevision:    s.nextRevision.Load(),
		UpperBound:      s.upperBound.Load(),
		InstanceID:      s.instanceID,
		PendingHeapSize: pendingCount,
		WatermarkGap:    gap,
	}
}

// RevisionSequencerStats contains statistics about the RevisionSequencer.
type RevisionSequencerStats struct {
	VisibleRevision int64
	NextRevision    int64
	UpperBound      int64
	InstanceID      string
	PendingHeapSize int
	WatermarkGap    int64
}
