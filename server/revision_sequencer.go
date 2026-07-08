// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"container/heap"
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/puddle/v2"

	"github.com/Azure/dovetail/pkg/logger"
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
	StuckWatermarkThreshold = int64(100)

	// StuckWatermarkTimeout is how long the watermark must be stuck before recovery
	StuckWatermarkTimeout = 5 * time.Second

	// broadcastChannelBufferSize is the capacity of the broadcastCh channel
	// used by the watermark broadcaster. Buffered to avoid blocking writers.
	broadcastChannelBufferSize = 1000

	// sequencerRetryDelay is the delay before retrying a failed sequence bump
	// or reconnecting the follower watermark listener.
	sequencerRetryDelay = 100 * time.Millisecond

	// broadcastTickerInterval is how often the watermark broadcaster checks
	// for pending updates and sends them via pg_notify.
	broadcastTickerInterval = 10 * time.Millisecond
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
//
// Multi-instance support:
// - Leader mode: Manages watermark locally and broadcasts via pg_notify('watermark_advance', ...)
// - Follower mode: Listens for watermark updates via LISTEN watermark_advance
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
	lastVisibleRevision     int64
	lastAdvanceTime         time.Time
	watermarkSyncInterval   time.Duration // How often the watermark is synced to the database
	stuckWatermarkThreshold int64         // Pending heap size above which we check for stuck watermark
	stuckWatermarkTimeout   time.Duration // How long the watermark must be stuck before recovery

	// Channel-based subscribers for watermark notifications.
	// Each subscriber gets a buffered channel; non-blocking sends ensure no goroutine explosion.
	// Pattern workers use select with timeout for reliable delivery without dropped notifications.
	subscribers   []chan int64
	subscribersMu sync.RWMutex

	// Wake channel for high-frequency WaitForRevision callers.
	// Closed and replaced on every watermark advance so waiters can select on ctx.Done().
	// Stored as an atomic pointer so the hot read path (revisionWaitChannel, hit by
	// every WaitForRevision loop under high write concurrency) is lock-free; the
	// notifier swaps in a fresh channel and closes the old one atomically.
	watermarkWake atomic.Pointer[chan struct{}]

	// Multi-instance mode: leader broadcasts watermark via pg_notify, follower listens
	isLeader atomic.Bool

	// Watermark broadcast coalescing - single goroutine broadcasts at most every 10ms
	// to prevent overwhelming connection pool with pg_notify calls under high write load
	broadcastCh chan int64

	// Background goroutine control
	ctx      context.Context
	cancelFn context.CancelFunc
	wg       sync.WaitGroup

	// Leader-only goroutine control (backgroundBumper, watermarkSyncWorker, watermarkBroadcaster)
	// These use a separate context/WaitGroup so they can be started/stopped independently
	// on leadership transitions without stopping the entire sequencer.
	leaderCtx    context.Context
	leaderCancel context.CancelFunc
	leaderWg     sync.WaitGroup

	// skipDBSync disables database watermark syncing (used in tests without schema)
	skipDBSync bool

	// notifier abstracts cross-instance wake-up. Defaults to a pgNotifier
	// built from pool lazily on first use; callers may inject an
	// alternative via SetNotifier before StartFollowerListener or
	// StartLeaderWorkers.
	notifier Notifier
}

// SetNotifier installs the Notifier used for watermark advance broadcasts and
// follower wake-ups. Must be called before StartFollowerListener /
// StartLeaderWorkers.
func (s *RevisionSequencer) SetNotifier(n Notifier) { s.notifier = n }

// ensureNotifier lazily initialises s.notifier with a pgNotifier built from
// the pool when no notifier has been injected.
func (s *RevisionSequencer) ensureNotifier() {
	if s.notifier == nil && s.pool != nil {
		s.notifier = NewPGNotifier(s.pool)
	}
}

// NewRevisionSequencer creates a new RevisionSequencer
func NewRevisionSequencer(pool *pgxpool.Pool, instanceID string) *RevisionSequencer {
	s := &RevisionSequencer{
		pool:                    pool,
		instanceID:              instanceID,
		bumpThreshold:           DefaultBumpThreshold,
		bumpSize:                DefaultBumpSize,
		bumpCh:                  make(chan struct{}, 1),
		pendingHeap:             make(int64Heap, 0),
		subscribers:             make([]chan int64, 0),
		broadcastCh:             make(chan int64, broadcastChannelBufferSize), // Buffered to avoid blocking writers
		watermarkSyncInterval:   WatermarkSyncInterval,
		stuckWatermarkThreshold: StuckWatermarkThreshold,
		stuckWatermarkTimeout:   StuckWatermarkTimeout,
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
	// Uses GREATEST to avoid resetting the sequence backwards when multiple instances
	// call Initialize() concurrently on the same shared PostgreSQL sequence.
	// On restart, setting to maxRevision is safe because any uncommitted transactions
	// from before the crash were rolled back by PostgreSQL, so re-allocating those
	// revision numbers is safe (no transaction will ever commit them).
	_, err = s.pool.Exec(ctx, `SELECT setval('revision_seq', GREATEST($1::bigint, (SELECT last_value FROM revision_seq)))`, maxRevision)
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

// Start initializes the sequencer context for background operations.
// Does NOT start leader-only workers (backgroundBumper, watermarkSyncWorker, watermarkBroadcaster).
// Call StartLeaderWorkers() when this instance becomes the leader, or when running
// in single-instance mode without leader election.
func (s *RevisionSequencer) Start(ctx context.Context) error {
	s.ctx, s.cancelFn = context.WithCancel(ctx)

	// Default to follower mode. Leader election callbacks will call
	// StartLeaderWorkers() if this instance wins the election.
	s.isLeader.Store(false)

	logger.Info("RevisionSequencer started",
		"instanceID", s.instanceID,
		"isLeader", s.isLeader.Load(),
		"upperBound", s.upperBound.Load())

	return nil
}

// Stop gracefully shuts down the RevisionSequencer
func (s *RevisionSequencer) Stop() error {
	// Stop leader workers first (if running) — cancels leaderCtx which is a child of s.ctx
	s.StopLeaderWorkers()

	// Cancel sequencer context (stops follower listener and any other sequencer-level goroutines)
	s.cancelFn()
	s.wg.Wait()

	// Final watermark sync before shutdown (only meaningful if was leader)
	if s.isLeader.Load() {
		s.syncWatermark()
	}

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
			// Mark leaked revisions complete to prevent watermark gaps.
			// Without this, the reserved-but-unused revisions create permanent
			// holes in the watermark min-heap, causing SafeRevision() to stall.
			for rev := start; rev <= end; rev++ {
				s.MarkComplete(rev)
			}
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
// Runs as a leader-only background goroutine, proactively maintaining headroom.
func (s *RevisionSequencer) backgroundBumper() {
	defer s.leaderWg.Done()
	for {
		select {
		case <-s.leaderCtx.Done():
			return
		case <-s.bumpCh:
			// Check if bump is actually needed
			if s.nextRevision.Load() < s.upperBound.Load()-s.bumpThreshold {
				continue // False alarm, already bumped
			}

			ctx, cancel := context.WithTimeout(s.leaderCtx, 5*time.Second)
			var newUpperBound int64
			err := s.pool.QueryRow(ctx, `SELECT nextval('revision_seq')`).Scan(&newUpperBound)
			cancel()

			if err != nil {
				// Check if context was cancelled (shutdown)
				if s.leaderCtx.Err() != nil {
					return
				}
				logger.Warn("Failed to bump revision sequence", "error", err)
				// Retry after brief delay
				time.Sleep(sequencerRetryDelay)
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

// MarkCompleteBatch marks multiple revisions as complete while holding the
// watermark mutex once. This keeps batch commits from taking the hot sequencer
// lock and notifying waiters once per revision.
func (s *RevisionSequencer) MarkCompleteBatch(revisions []int64) {
	if len(revisions) == 0 {
		return
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	visible := s.visibleRevision.Load()
	appended := 0

	// Push each revision individually (O(log n)) rather than appending all and
	// calling heap.Init (O(n)). pendingHeap is always a valid heap between calls,
	// so incremental pushes preserve the invariant. Under heavy write concurrency
	// the pending heap holds one entry per in-flight-but-not-yet-visible revision
	// (hundreds), so a full re-heapify on every commit dominated the time spent
	// holding s.mu and serialized all executors.
	for _, rev := range revisions {
		if rev <= 0 || rev <= visible {
			continue
		}
		heap.Push(&s.pendingHeap, rev)
		appended++
	}

	if appended == 0 {
		return
	}

	s.advanceWatermarkLocked()
}

// advanceWatermarkLocked advances the watermark while heap minimum is the next expected revision.
// Caller must hold s.mu.
// After advancing, notifies local subscribers and broadcasts to followers via pg_notify if leader.
func (s *RevisionSequencer) advanceWatermarkLocked() {
	startVisible := s.visibleRevision.Load()
	currentVisible := startVisible

	// Advance while heap minimum is the next expected revision. Stale entries can
	// happen when a revision is marked complete more than once before it becomes
	// visible; discard them so duplicates cannot wedge the watermark.
	for len(s.pendingHeap) > 0 {
		minRevision := s.pendingHeap[0]
		if minRevision <= currentVisible {
			heap.Pop(&s.pendingHeap)
			continue
		}
		if minRevision != currentVisible+1 {
			break
		}

		heap.Pop(&s.pendingHeap)
		currentVisible++
		s.visibleRevision.Store(currentVisible)
	}

	// If watermark advanced, notify local subscribers and broadcast to followers.
	// Local subscribers must always be notified here because MarkComplete can arrive
	// via gRPC from followers, not just from local batch commits.
	if currentVisible > startVisible {
		// Wake high-frequency WaitForRevision callers without adding them to
		// the subscriber slice. The wake channel is closed exactly once here,
		// while s.mu serializes all watermark advancement.
		s.notifyRevisionWaiters()

		// Notify local subscribers (pattern workers, watchers)
		s.notifySubscribers(currentVisible)

		// If leader, queue watermark for broadcast via dedicated broadcaster goroutine
		// Non-blocking send ensures writes never block waiting for broadcast
		if s.isLeader.Load() && s.broadcastCh != nil {
			select {
			case s.broadcastCh <- currentVisible:
			default:
				// Channel full, latest value will be broadcast by coalescing
			}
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

// WaitForRevision blocks until the visible revision (watermark) reaches at
// least the given revision or the context is cancelled. It first checks the
// fast path (already visible), then waits on the watermark wake channel.
// This is used to guarantee read-after-write consistency: a batch that
// committed revision N must not return to the client until SafeRevision >= N.
func (s *RevisionSequencer) WaitForRevision(ctx context.Context, rev int64) error {
	for {
		if s.visibleRevision.Load() >= rev {
			return nil
		}

		ch := s.revisionWaitChannel()

		// Re-check after loading the wake channel to avoid sleeping when the
		// watermark advanced just before we observed the current generation.
		if s.visibleRevision.Load() >= rev {
			return nil
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ch:
			// Watermark advanced. Loop and re-check the atomic watermark because
			// this generation may wake waiters for revisions beyond the new value.
		}
	}
}

// revisionWaitChannel returns the current wake channel for WaitForRevision.
// The channel is closed and replaced on every watermark advance. Lock-free:
// readers atomically load the current generation; the channel is lazily created
// on first use via CompareAndSwap.
func (s *RevisionSequencer) revisionWaitChannel() <-chan struct{} {
	if p := s.watermarkWake.Load(); p != nil {
		return *p
	}
	ch := make(chan struct{})
	if s.watermarkWake.CompareAndSwap(nil, &ch) {
		return ch
	}
	// Lost the race; another goroutine installed the channel.
	return *s.watermarkWake.Load()
}

// notifyRevisionWaiters wakes high-frequency WaitForRevision callers by
// closing the current generation channel and replacing it with a fresh one.
func (s *RevisionSequencer) notifyRevisionWaiters() {
	newCh := make(chan struct{})
	old := s.watermarkWake.Swap(&newCh)
	if old != nil {
		close(*old)
	}
}

// SequencerSnapshot holds a point-in-time view of the sequencer's key counters.
type SequencerSnapshot struct {
	VisibleRevision    int64 // Watermark: all revisions at or below this are committed
	NextRevision       int64 // Next revision that will be allocated
	UpperBound         int64 // Current PostgreSQL sequence upper bound
	AllocationHeadroom int64 // upperBound - nextRevision (available before next bump)
	InFlightEstimate   int64 // Number of allocated-but-not-yet-committed revisions (len of pending heap)
	WatermarkGap       int64 // nextRevision - visibleRevision (total outstanding gap)
}

// Snapshot returns a consistent point-in-time view of the sequencer state.
// All fields are read atomically; the pendingHeap size is read under the heap lock.
func (s *RevisionSequencer) Snapshot() SequencerSnapshot {
	next := s.nextRevision.Load()
	upper := s.upperBound.Load()
	visible := s.visibleRevision.Load()

	s.mu.Lock()
	inFlight := int64(len(s.pendingHeap))
	s.mu.Unlock()

	headroom := upper - next
	if headroom < 0 {
		headroom = 0
	}
	gap := next - visible
	if gap < 0 {
		gap = 0
	}

	return SequencerSnapshot{
		VisibleRevision:    visible,
		NextRevision:       next,
		UpperBound:         upper,
		AllocationHeadroom: headroom,
		InFlightEstimate:   inFlight,
		WatermarkGap:       gap,
	}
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

// broadcastWatermark sends a pg_notify to inform followers of the new watermark.
// Called from watermarkBroadcaster goroutine, not directly from advanceWatermarkLocked.
func (s *RevisionSequencer) broadcastWatermark(newVisible int64) {
	if s.notifier == nil {
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	// Use fmt.Sprintf to convert int64 to string since pg_notify requires text payload
	payload := strconv.FormatInt(newVisible, 10)
	if err := s.notifier.Broadcast(ctx, "watermark_advance", payload); err != nil {
		logger.Warn("Failed to broadcast watermark", "watermark", newVisible, "error", err)
	}
}

// watermarkBroadcaster coalesces watermark updates and broadcasts at most every 10ms.
// This prevents overwhelming the connection pool with pg_notify calls under high write load.
// Instead of spawning a goroutine per watermark advance, this single goroutine:
// - Receives watermark updates via broadcastCh (non-blocking from writers)
// - Coalesces multiple updates, keeping only the latest
// - Broadcasts at most every 10ms via pg_notify
func (s *RevisionSequencer) watermarkBroadcaster() {
	defer s.leaderWg.Done()

	ticker := time.NewTicker(broadcastTickerInterval)
	defer ticker.Stop()

	var pending int64 = -1

	for {
		select {
		case <-s.leaderCtx.Done():
			// Final broadcast before shutdown
			if pending >= 0 && s.pool != nil {
				s.broadcastWatermark(pending)
			}
			return
		case wm := <-s.broadcastCh:
			// Coalesce: only keep latest watermark value
			if wm > pending {
				pending = wm
			}
		case <-ticker.C:
			// Broadcast if we have a pending watermark and we're still the leader
			if pending >= 0 && s.isLeader.Load() && s.pool != nil {
				s.broadcastWatermark(pending)
				pending = -1
			}
		}
	}
}

// StartLeaderWorkers starts the leader-only background goroutines:
// backgroundBumper (allocates sequence blocks from DB), watermarkSyncWorker (syncs to DB),
// and watermarkBroadcaster (pg_notify to followers).
// Called when this instance becomes the leader. Safe to call multiple times — subsequent
// calls are no-ops if workers are already running.
func (s *RevisionSequencer) StartLeaderWorkers() {
	if s.isLeader.Load() {
		return // Already running
	}

	s.ensureNotifier()

	s.leaderCtx, s.leaderCancel = context.WithCancel(s.ctx)
	s.isLeader.Store(true)

	s.leaderWg.Add(3)
	go s.backgroundBumper()
	go s.watermarkSyncWorker()
	go s.watermarkBroadcaster()

	logger.Info("Leader workers started", "instanceID", s.instanceID)
}

// StopLeaderWorkers stops the leader-only background goroutines.
// Called when this instance loses leadership. Safe to call multiple times or when
// workers are not running — subsequent calls are no-ops.
func (s *RevisionSequencer) StopLeaderWorkers() {
	if !s.isLeader.Load() {
		return // Not running
	}

	s.isLeader.Store(false)
	if s.leaderCancel != nil {
		s.leaderCancel()
		s.leaderWg.Wait()
		s.leaderCancel = nil
	}

	logger.Info("Leader workers stopped", "instanceID", s.instanceID)
}

// ReInitialize resets the sequencer state for a new leader.
// Called from startCompactionWorker when this instance becomes the leader.
//
// A new leader cannot trust the previous leader's allocated revision range because:
// - The old leader may have allocated revisions that were never committed
// - The old leader's pending heap contains stale entries
// - The DB sequence may be ahead of the actual max committed revision
//
// This method:
// 1. Drains the pendingHeap (stale entries from old allocation range)
// 2. Resets stuck detection state
// 3. Queries MAX(revision) FROM kv_events to find actual max committed revision
// 4. Resets the DB sequence to that value and gets a fresh allocation block
// 5. Updates all in-memory state (nextRevision, upperBound, visibleRevision)
func (s *RevisionSequencer) ReInitialize(ctx context.Context) error {
	s.mu.Lock()

	// 1. Drain the pending heap — all entries are stale from old allocation
	s.pendingHeap = s.pendingHeap[:0]

	// 2. Reset stuck detection state
	s.lastVisibleRevision = s.visibleRevision.Load()
	s.lastAdvanceTime = time.Now()

	s.mu.Unlock()

	// 3. Query max committed revision from events table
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

	// 4. Reset DB sequence to max committed revision and get a fresh block
	_, err = s.pool.Exec(ctx, `SELECT setval('revision_seq', $1)`, maxRevision)
	if err != nil {
		return fmt.Errorf("failed to reset revision sequence: %w", err)
	}

	var upperBound int64
	err = s.pool.QueryRow(ctx, `SELECT nextval('revision_seq')`).Scan(&upperBound)
	if err != nil {
		return fmt.Errorf("failed to get new upper bound: %w", err)
	}

	// 5. Update in-memory state
	s.nextRevision.Store(maxRevision)
	s.upperBound.Store(upperBound)
	s.visibleRevision.Store(maxRevision)

	// 6. Sync watermark to DB
	_, err = s.pool.Exec(ctx, `
		UPDATE revision_watermark
		SET visible_revision = GREATEST(visible_revision, $1), updated_at = now()
		WHERE id = true
	`, maxRevision)
	if err != nil {
		return fmt.Errorf("failed to sync watermark after reinitialize: %w", err)
	}

	logger.Info("RevisionSequencer reinitialized (new leader)",
		"instanceID", s.instanceID,
		"maxRevision", maxRevision,
		"upperBound", upperBound)

	return nil
}

// IsLeader returns whether this sequencer is in leader mode.
func (s *RevisionSequencer) IsLeader() bool {
	return s.isLeader.Load()
}

// StartFollowerListener starts the watermark listener for follower mode.
// This listens for pg_notify('watermark_advance', ...) and updates local watermark.
// Should be called when this instance becomes a follower.
func (s *RevisionSequencer) StartFollowerListener(ctx context.Context) error {
	if s.pool == nil {
		return errors.New("pool is nil")
	}

	s.ensureNotifier()

	s.wg.Add(1)
	go s.listenForWatermarkUpdates(ctx)
	return nil
}

// listenForWatermarkUpdates listens for watermark broadcasts from the leader.
// Updates local visibleRevision and notifies subscribers when watermark advances.
func (s *RevisionSequencer) listenForWatermarkUpdates(ctx context.Context) {
	defer s.wg.Done()

	if s.notifier == nil {
		return
	}

	onWake := func(payload string) {
		var newWatermark int64
		if payload == "" {
			// Poll-mode wake-up: payload-free signal from a pollNotifier.
			// Read the durable watermark directly so we still advance even
			// when LISTEN/NOTIFY is unavailable.
			if s.pool == nil {
				return
			}
			readCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			err := s.pool.QueryRow(readCtx, `SELECT visible_revision FROM revision_watermark WHERE id = true`).Scan(&newWatermark)
			cancel()
			if err != nil {
				if ctx.Err() == nil {
					logger.Warn("Failed to read watermark in poll mode", "error", err)
				}
				return
			}
		} else if _, err := fmt.Sscanf(payload, "%d", &newWatermark); err != nil {
			logger.Warn("Invalid watermark payload", "payload", payload, "error", err)
			return
		}

		// Update local watermark if it advanced
		currentVisible := s.visibleRevision.Load()
		if newWatermark > currentVisible {
			s.visibleRevision.Store(newWatermark)
			s.notifyRevisionWaiters()
			s.notifySubscribers(newWatermark)

			if logger.IsDebug() {
				logger.Debug("Watermark updated from leader",
					"oldWatermark", currentVisible,
					"newWatermark", newWatermark,
					"instanceID", s.instanceID)
			}
		}
	}

	logger.Info("Watermark listener started", "instanceID", s.instanceID)
	if err := s.notifier.Listen(ctx, "watermark_advance", onWake); err != nil {
		logger.Warn("Watermark listener exited", "error", err)
	}
}

// watermarkSyncWorker periodically syncs the in-memory watermark to the database.
func (s *RevisionSequencer) watermarkSyncWorker() {
	defer s.leaderWg.Done()

	ticker := time.NewTicker(s.watermarkSyncInterval)
	defer ticker.Stop()

	for {
		select {
		case <-s.leaderCtx.Done():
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
// - visibleRevision hasn't advanced for StuckWatermarkTimeout
// - There's a gap between visibleRevision+1 and the heap minimum
func (s *RevisionSequencer) detectAndRecoverStuckWatermark() {
	s.mu.Lock()
	defer s.mu.Unlock()

	currentVisible := s.visibleRevision.Load()

	// Update tracking if watermark has advanced
	if currentVisible != s.lastVisibleRevision {
		s.lastVisibleRevision = currentVisible
		s.lastAdvanceTime = time.Now()
		return
	}

	// Check if stuck: no progress for timeout period and gap exists
	if time.Since(s.lastAdvanceTime) < s.stuckWatermarkTimeout {
		return
	}
	if len(s.pendingHeap) == 0 {
		return
	}

	// Don't trigger recovery for small heaps — only when enough revisions
	// have accumulated to indicate a real stuck watermark vs. normal gaps
	if int64(len(s.pendingHeap)) < s.stuckWatermarkThreshold {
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
		"pendingHeapSize", len(s.pendingHeap))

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
	if s.skipDBSync {
		return
	}

	visible := s.visibleRevision.Load()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, err := s.pool.Exec(ctx, `
		UPDATE revision_watermark
		SET visible_revision = GREATEST(visible_revision, $1), updated_at = now()
		WHERE id = true
	`, visible)

	if err != nil && !errors.Is(err, puddle.ErrClosedPool) {
		logger.Warn("Failed to sync watermark", "error", err, "visible", visible)
	}
}

// Stats returns statistics about the RevisionSequencer state.
// NewRevisionSequencerForTest creates a RevisionSequencer for testing purposes.
// It does not require database initialization but accepts a pool for pg_notify testing.
func NewRevisionSequencerForTest(pool *pgxpool.Pool, instanceID string) *RevisionSequencer {
	s := &RevisionSequencer{
		pool:                    pool,
		instanceID:              instanceID,
		bumpThreshold:           DefaultBumpThreshold,
		bumpSize:                DefaultBumpSize,
		bumpCh:                  make(chan struct{}, 1),
		pendingHeap:             make(int64Heap, 0),
		subscribers:             make([]chan int64, 0),
		broadcastCh:             make(chan int64, 1000),
		watermarkSyncInterval:   WatermarkSyncInterval,
		stuckWatermarkThreshold: StuckWatermarkThreshold,
		stuckWatermarkTimeout:   StuckWatermarkTimeout,
		skipDBSync:              true,
	}
	// Initialize context for background workers
	s.ctx, s.cancelFn = context.WithCancel(context.Background())

	// Start leader workers for testing (tests run as leader by default)
	s.StartLeaderWorkers()

	return s
}

// SetInitialState sets the initial state for testing.
func (s *RevisionSequencer) SetInitialState(nextRevision, upperBound int64) {
	s.nextRevision.Store(nextRevision)
	s.upperBound.Store(upperBound)
	s.visibleRevision.Store(nextRevision)
}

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
