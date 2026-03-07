package server

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/pkg/logger"

	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
)

const (
	// watcherEventChannelBufferSize is the capacity of each watcher's event channel.
	// 10 KiB entries allows absorbing bursts without blocking the broadcaster loop.
	watcherEventChannelBufferSize = 10 * 1024

	// watcherPollInterval is how often a watcher's poll loop checks for new events
	// when no notification has been received.
	watcherPollInterval = 100 * time.Millisecond

	// historicalEventsTimeout is the context timeout when acquiring a snapshot
	// to stream historical events to a newly registered watcher.
	historicalEventsTimeout = 5 * time.Second

	// historicalEventsWatermarkTimeout is how long sendHistoricalEvents will wait
	// for the watermark (SafeRevision) to catch up to the watcher's startRev.
	// On follower instances, the watermark is updated asynchronously via pg_notify,
	// so it may lag behind. This timeout ensures we don't wait forever if the
	// watermark never advances (e.g., leader failure).
	historicalEventsWatermarkTimeout = 30 * time.Second

	// pollEventsSnapshotTimeout is the context timeout when acquiring a snapshot
	// during the watcher's periodic poll for new events.
	pollEventsSnapshotTimeout = 1 * time.Second

	// progressNotificationInterval is the default interval between progress
	// notification heartbeats sent to watchers with progressNotify enabled.
	// Overridable via --progress-interval flag / DOVETAIL_PROGRESS_INTERVAL env var.
	progressNotificationInterval = 5 * time.Second
)

func init() {
	NewBroadcasterFn = NewBroadcaster
}

// Broadcaster manages event distribution to watch clients.
//
// A Broadcaster monitors a store for new events and distributes them to
// registered watchers based on their key filters. It supports both live event
// streaming and historical event replay from a specific revision.
//
// Implementors must ensure:
//   - Thread-safe registration and unregistration of watchers
//   - Proper ordering of events (by revision, then by key)
//   - Clean shutdown without leaking goroutines
//   - Proper handling of slow or disconnected watchers
type Broadcaster interface {
	// Open initializes the broadcaster and starts monitoring for events.
	//
	// This method starts background goroutines that poll the store for new events
	// and distribute them to registered watchers. The broadcaster continues running
	// until Close is called or the context is cancelled.
	//
	// Implementors must:
	//   - Open event monitoring goroutines
	//   - Initialize internal state from the store
	//   - Return immediately after starting background work
	//   - Respect context cancellation
	//
	// The context is used for the lifetime of the broadcaster. When cancelled,
	// all background goroutines should exit cleanly.
	//
	// Returns an error if initialization fails (e.g., cannot access the store).
	Open(ctx context.Context) error

	// Close stops the broadcaster and releases all resources.
	//
	// This method cancels all active watchers, stops background goroutines, and
	// waits for them to exit cleanly. After Close returns, the broadcaster cannot
	// be reused - a new instance must be created.
	//
	// Implementors must:
	//   - Signal cancellation to all watchers
	//   - Stop all background goroutines
	//   - Wait for goroutines to exit (using sync.WaitGroup or similar)
	//   - Clean up all internal state
	//
	// Close is safe to call multiple times and should be idempotent.
	Close()

	// RegisterWithFilter creates a new watcher with the specified parameters.
	//
	// The watcher receives events matching the key filter and event type filters.
	// If startRev is greater than 0 and less than or equal to the current applied
	// revision, historical events from that revision onwards are sent first before
	// live events begin streaming.
	//
	// Parameters:
	//   - startRev: The revision to start watching from. Use 0 to start from the
	//     current revision (live events only). Use a specific revision to receive
	//     historical events from that point forward.
	//   - key: The key to watch. Empty matches all keys.
	//   - rangeEnd: If non-empty, defines a range watch [key, rangeEnd). If empty,
	//     only the exact key is watched.
	//   - prevKv: If true, include the previous key-value pair in DELETE events.
	//   - progressNotify: If true, send periodic progress notifications when the
	//     watcher is caught up with the latest revision and no events are available.
	//   - filters: If non-empty, only events matching these types are sent. Empty
	//     means all event types (PUT and DELETE).
	//
	// Implementors must:
	//   - Generate a unique watch ID for tracking
	//   - Create internal state for the watcher
	//   - Open historical replay if startRev > 0
	//   - Ensure thread-safe access to watcher state
	//
	// Returns a unique watch ID that can be used with Get() or Unregister().
	RegisterWithFilter(startRev int64, key []byte, rangeEnd []byte, prevKv bool, progressNotify bool, filters []mvccpb.Event_EventType) int64

	// Unregister removes a watcher and stops sending events to it.
	//
	// After this call, the watcher's event channel will be closed and no more
	// events will be sent. This is safe to call even if the watcher has already
	// been removed or never existed.
	//
	// Implementors must:
	//   - Remove the watcher from internal tracking
	//   - Cancel the watcher's context
	//   - Ensure thread-safe removal
	//   - Handle non-existent watch IDs gracefully
	//
	// Parameters:
	//   - id: The watch ID returned by RegisterWithFilter
	Unregister(id int64)

	// Get retrieves information about a registered watcher.
	//
	// This method allows inspection of watcher state, including its configuration
	// and current progress. Useful for debugging and monitoring.
	//
	// Implementors must:
	//   - Return a pointer to the watcher state
	//   - Ensure thread-safe access
	//   - Return nil for non-existent watch IDs
	//
	// Parameters:
	//   - watchID: The watch ID returned by RegisterWithFilter
	//
	// Returns the WatcherInfo if the watcher exists, or nil if it doesn't exist
	// or has been unregistered.
	Get(watchID int64) *WatcherInfo
}

// WatcherInfo contains the state and configuration of an active watcher.
//
// WatcherInfo is created by the broadcaster when a watch is registered and
// tracks the watcher's key filter, event channel, and progress state.
//
// Thread Safety: WatcherInfo fields that track progress use atomic operations
// and must be accessed through their respective methods. Other fields are
// immutable after creation.
type WatcherInfo struct {
	// ctx is the context for this watcher. Cancelled when the watcher is unregistered.
	ctx context.Context

	// ch is the buffered channel where events are sent to the watcher.
	// The broadcaster writes to this channel; the watch consumer reads from it.
	ch chan mvccpb.Event

	// cancelCh is used to signal cancellation errors to the watcher.
	// Used when the broadcaster needs to cancel watches due to compaction.
	cancelCh chan error

	// startRev is the revision where this watcher began. Used for historical replay
	// and to determine if compaction has invalidated the watch.
	startRev int64

	// key is the key or key prefix being watched. Empty means watch all keys.
	// Immutable after creation.
	key []byte

	// rangeEnd defines the exclusive end of the key range for range watches.
	// If empty, this is a single-key watch. Immutable after creation.
	rangeEnd []byte

	// prevKv indicates whether to include the previous key-value in DELETE events.
	prevKv bool

	// progressNotify indicates whether to send periodic progress notifications
	// when the watcher is caught up and no new events are available.
	progressNotify bool

	// filters contains event types to include. Empty means all events.
	// Only events matching these types are sent to the watcher.
	filters []mvccpb.Event_EventType

	// lastDeliveredRevision tracks the highest revision delivered to this watcher.
	// Must be accessed atomically using atomic.LoadInt64/StoreInt64.
	lastDeliveredRevision int64

	// cancelFn is called to cancel this watcher's context.
	cancelFn context.CancelFunc

	// watchID is the unique identifier for this watcher.
	watchID int64

	// notifyCh is used to signal watermark advances to the watcher goroutine.
	// Buffered channel of size 1 for non-blocking sends.
	notifyCh chan struct{}
}

// NewWatcherInfo creates a new watcher with the specified configuration.
//
// This function is typically called internally by the broadcaster when a watch is
// registered. The returned WatcherInfo has a buffered event channel and an
// independent context that can be cancelled.
//
// The key and rangeEnd parameters are copied to prevent external mutation.
//
// Parameters:
//   - watchID: Unique identifier for this watcher
//   - startRev: The revision to start watching from
//   - key: The key or key prefix to watch (will be copied)
//   - rangeEnd: If non-empty, defines the exclusive end of the key range (will be copied)
//   - prevKv: Whether to include previous key-value in delete events
//   - progressNotify: Whether to send periodic progress notifications
//   - filters: Event type filters (nil means all events)
//
// Returns a configured WatcherInfo ready to receive events.
func NewWatcherInfo(watchID, startRev int64, key []byte, rangeEnd []byte, prevKv bool, progressNotify bool, filters []mvccpb.Event_EventType) *WatcherInfo {
	ctx, cancel := context.WithCancel(context.Background())
	return &WatcherInfo{
		ctx:                   ctx,
		watchID:               watchID,
		cancelCh:              make(chan error),
		cancelFn:              cancel,
		ch:                    make(chan mvccpb.Event, watcherEventChannelBufferSize), // Buffered channel to handle bursts
		startRev:              startRev,
		key:                   append([]byte(nil), key...),
		rangeEnd:              append([]byte(nil), rangeEnd...),
		prevKv:                prevKv,
		progressNotify:        progressNotify,
		filters:               filters,
		lastDeliveredRevision: startRev - 1, // Initialize to startRev-1 so events at startRev are delivered
		notifyCh:              make(chan struct{}, 1),
	}
}

// LastDeliveredRevision returns the highest revision delivered to this watcher.
// Thread-safe using atomic operations.
func (w *WatcherInfo) LastDeliveredRevision() int64 {
	return atomic.LoadInt64(&w.lastDeliveredRevision)
}

// SetLastDeliveredRevision updates the highest revision delivered to this watcher.
// Uses compare-and-swap to ensure we only advance, never go backwards.
// Thread-safe using atomic operations.
// Bounded retry with sleep to prevent potential livelock under extreme contention.
func (w *WatcherInfo) SetLastDeliveredRevision(rev int64) {
	for i := 0; i < maxCASRetries; i++ {
		current := atomic.LoadInt64(&w.lastDeliveredRevision)
		if rev <= current {
			return // Don't go backwards
		}
		if atomic.CompareAndSwapInt64(&w.lastDeliveredRevision, current, rev) {
			return
		}
		// Brief sleep to reduce contention
		if i > casContentionSleepThreshold {
			time.Sleep(time.Microsecond * time.Duration(i-casContentionSleepThreshold))
		}
	}
	// Log warning but don't fail - the value will be set eventually by another goroutine
	logger.Warn("SetLastDeliveredRevision: CAS loop exceeded max retries",
		"watchID", w.watchID, "targetRev", rev, "currentRev", atomic.LoadInt64(&w.lastDeliveredRevision))
}

// StartRevision returns the revision where this watcher began.
func (w *WatcherInfo) StartRevision() int64 {
	return w.startRev
}

// CancelCh returns the channel used to signal cancellation errors to the watcher.
func (w *WatcherInfo) CancelCh() chan error {
	return w.cancelCh
}

// EventCh returns the channel where events are delivered to this watcher.
func (w *WatcherInfo) EventCh() chan mvccpb.Event {
	return w.ch
}

// Cancel cancels this watcher's context, stopping event delivery.
func (w *WatcherInfo) Cancel() {
	w.cancelFn()
}

// Key returns the key or key prefix being watched.
func (w *WatcherInfo) Key() []byte {
	return w.key
}

// RangeEnd returns the exclusive end of the key range for range watches.
// Empty means this is a single-key watch.
func (w *WatcherInfo) RangeEnd() []byte {
	return w.rangeEnd
}

// Filters returns the event type filters for this watcher.
// Empty means all event types are included.
func (w *WatcherInfo) Filters() []mvccpb.Event_EventType {
	return w.filters
}

// PrevKv returns whether to include previous key-value in DELETE events.
func (w *WatcherInfo) PrevKv() bool {
	return w.prevKv
}

// ProgressNotify returns whether to send periodic progress notifications.
func (w *WatcherInfo) ProgressNotify() bool {
	return w.progressNotify
}

// Context returns this watcher's context. Cancelled when unregistered.
func (w *WatcherInfo) Context() context.Context {
	return w.ctx
}

// WatchID returns the unique identifier for this watcher.
func (w *WatcherInfo) WatchID() int64 {
	return w.watchID
}

// DefaultBroadcaster is the default implementation of the Broadcaster interface.
//
// It monitors a Storer for new events and distributes them to registered watchers
// based on their key filters. Each watcher has its own goroutine that polls the
// watch index from its lastDeliveredRevision to SafeRevision().
//
// Event Ordering: Events are delivered in deterministic order - first by revision,
// then by sequence within each revision. This matches etcd's ordering guarantees.
//
// Historical Events: When a watcher registers with a startRev > 0, the watcher
// goroutine starts polling from that revision, naturally replaying historical
// events before catching up to live events.
//
// Slow Watchers: Watchers with full event channels are automatically unregistered
// to prevent blocking other watchers.
//
// Progress Notifications: Watchers can opt-in to receive periodic progress
// notifications when caught up and no new events are available.
//
// Thread Safety: All public methods are thread-safe. Internal state is protected
// by mu. Event delivery uses dedicated goroutines per watcher.
type DefaultBroadcaster struct {
	// mu protects watchers, watchID, and messages maps.
	mu sync.RWMutex

	// watchID is the counter for generating unique watch IDs.
	// Incremented atomically under mu lock.
	watchID int64

	// watchers maps watch IDs to their WatcherInfo.
	// Protected by mu.
	watchers map[int64]*WatcherInfo

	// store is the underlying storage backend being monitored for events.
	store Storer

	// lastRev tracks the last revision processed by the watch loop.
	// Used to resume from the correct position after each poll.
	lastRev int64

	// wg tracks background goroutines (watcher loops, progress sender).
	// Used during shutdown to wait for clean exit.
	wg sync.WaitGroup

	// progressInterval is the interval between periodic progress notifications.
	// Defaults to progressNotificationInterval (5s).
	progressInterval time.Duration

	// watcherEventBufSize is the capacity of each watcher's event channel.
	// Defaults to watcherEventChannelBufferSize (10240).
	watcherEventBufSize int

	// watcherPollDuration is how often a watcher's poll loop checks for new events.
	// Defaults to watcherPollInterval (100ms).
	watcherPollDuration time.Duration

	// historicalEventsTimeoutDuration is the context timeout for historical event snapshot acquisition.
	// Defaults to historicalEventsTimeout (5s).
	historicalEventsTimeoutDuration time.Duration

	// ctx is the broadcaster's main context
	ctx context.Context

	// cancelFn cancels the broadcaster's context, stopping all goroutines.
	cancelFn context.CancelFunc
}

// NewBroadcaster creates a new DefaultBroadcaster instance for the given store.
//
// The broadcaster is created in an uninitialized state. Call Open to start
// monitoring for events.
//
// Parameters:
//   - store: The storage backend to monitor for events
//
// Returns a Broadcaster interface that can be used to register watchers.
func NewBroadcaster(store Storer) Broadcaster {
	b := &DefaultBroadcaster{
		store:                           store,
		watchers:                        make(map[int64]*WatcherInfo),
		progressInterval:                progressNotificationInterval,
		watcherEventBufSize:             watcherEventChannelBufferSize,
		watcherPollDuration:             watcherPollInterval,
		historicalEventsTimeoutDuration: historicalEventsTimeout,
	}
	return b
}

func (b *DefaultBroadcaster) Open(ctx context.Context) error {
	ctx, b.cancelFn = context.WithCancel(ctx)
	b.ctx = ctx
	if err := b.load(); err != nil {
		return err
	}

	// Start watermark subscriber using the WatermarkSubscriber interface.
	// This goroutine receives watermark updates and notifies all watchers.
	if ws, ok := b.store.(WatermarkSubscriber); ok {
		if ch := ws.SubscribeWatermark(); ch != nil {
			b.wg.Add(1)
			go b.watermarkSubscriber(ctx, ws, ch)
		}
	}

	// Start periodic progress notification sender
	b.wg.Add(1)
	go b.sendPeriodicProgress(ctx)

	return nil
}

func (b *DefaultBroadcaster) RegisterWithFilter(startRev int64, key []byte, rangeEnd []byte, prevKv bool, progressNotify bool, filters []mvccpb.Event_EventType) int64 {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.watchID++
	watcherInfo := NewWatcherInfo(b.watchID, startRev, key, rangeEnd, prevKv, progressNotify, filters)

	// Override the default channel buffer size with the broadcaster's configured value
	if b.watcherEventBufSize > 0 && b.watcherEventBufSize != watcherEventChannelBufferSize {
		watcherInfo.ch = make(chan mvccpb.Event, b.watcherEventBufSize)
	}

	b.watchers[b.watchID] = watcherInfo

	// Start the watcher's polling goroutine
	b.wg.Add(1)
	go b.watcherLoop(b.ctx, watcherInfo)

	return b.watchID
}

func (b *DefaultBroadcaster) Get(watchID int64) *WatcherInfo {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.watchers[watchID]
}

// Cancel sends cancellation errors to all watchers with start revision <= rev.
//
// This is typically called during compaction to notify watchers that their
// historical data has been compacted and they need to re-establish their watch.
//
// Watchers receive an ErrGRPCWatchCanceled error on their cancel channel.
// Non-blocking: if a watcher's cancel channel is full, the signal is skipped.
//
// Parameters:
//   - rev: All watchers with startRev <= rev will receive cancellation
func (b *DefaultBroadcaster) Cancel(rev int64) {
	// Use full Lock instead of RLock to prevent race with Unregister().
	// Go maps are NOT safe for concurrent iteration + modification,
	// even with RLock/Lock separation. Cancel is rare (only during compaction),
	// so the stricter locking is acceptable.
	b.mu.Lock()
	defer b.mu.Unlock()
	for id, watcher := range b.watchers {
		if logger.IsDebug() {
			logger.Debug("DefaultBroadcaster canceling watcher", "watchID", id, "startRev", watcher.StartRevision(), "cancelRev", rev)
		}
		if watcher.StartRevision() <= rev {
			select {
			case watcher.CancelCh() <- rpctypes.ErrGRPCWatchCanceled:
			default:
			}
		}
	}
}

func (b *DefaultBroadcaster) Unregister(id int64) {
	// Use anonymous function with defer to ensure lock is released even on panic.
	// The lock is released before calling wi.Cancel() to avoid holding it
	// during potentially blocking operations.
	var wi *WatcherInfo
	var ok bool
	func() {
		b.mu.Lock()
		defer b.mu.Unlock()
		wi, ok = b.watchers[id]
		if ok {
			delete(b.watchers, id)
		}
	}()

	if ok {
		wi.Cancel()
	}
}

// watcherLoop is the main polling loop for a watcher.
// It first sends historical events from kv_events if startRev > 0, then
// polls kv_watch_index from lastDeliveredRevision to SafeRevision() for live events.
func (b *DefaultBroadcaster) watcherLoop(ctx context.Context, w *WatcherInfo) {
	defer b.wg.Done()

	// If startRev > 0, first send historical events from kv_events table
	// These events were written before the watch pattern was registered
	if w.startRev > 0 {
		if err := b.sendHistoricalEvents(ctx, w); err != nil {
			if ctx.Err() != nil || w.ctx.Err() != nil {
				return
			}
			logger.Warn("Failed to send historical events",
				"watchID", w.WatchID(),
				"error", err)
		}
	}

	ticker := time.NewTicker(b.watcherPollDuration)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-w.ctx.Done():
			return
		case <-w.notifyCh:
			// Drain any additional notifications to avoid unnecessary polls
			draining := true
			for draining {
				select {
				case <-w.notifyCh:
				default:
					draining = false
				}
			}
		case <-ticker.C:
			// Fallback poll to ensure eventual delivery
		}

		// Poll for new events
		_, err := b.pollEvents(ctx, w)
		if err != nil {
			if ctx.Err() != nil || w.ctx.Err() != nil {
				return
			}
			// Log error but continue polling
			logger.Warn("Watcher poll error",
				"watchID", w.WatchID(),
				"error", err)
			continue
		}

		// Progress notifications are sent by sendPeriodicProgress goroutine
	}
}

// waitForSafeRevision blocks until SafeRevision() >= targetRev or a timeout/cancellation occurs.
// On a follower instance the watermark (SafeRevision) is propagated asynchronously from the leader
// via pg_notify. Subscribes to watermark updates via the WatermarkSubscriber interface for
// prompt notification.
// Returns the safe revision once it is >= targetRev, or an error on timeout/cancellation.
func (b *DefaultBroadcaster) waitForSafeRevision(ctx context.Context, targetRev int64) (int64, error) {
	waitCtx, cancel := context.WithTimeout(ctx, historicalEventsWatermarkTimeout)
	defer cancel()

	// Subscribe to watermark updates for efficient notification.
	var subCh chan int64
	if ws, ok := b.store.(WatermarkSubscriber); ok {
		subCh = ws.SubscribeWatermark()
		if subCh != nil {
			defer ws.UnsubscribeWatermark(subCh)
		}
	}

	// Wait for safe revision using subscription notifications.
	for {
		if rev := b.store.SafeRevision(); rev >= targetRev {
			return rev, nil
		}
		select {
		case <-waitCtx.Done():
			return 0, fmt.Errorf("timed out waiting for safe revision to reach %d (current: %d): %w",
				targetRev, b.store.SafeRevision(), waitCtx.Err())
		case <-subCh:
			// Watermark advanced — re-check.
		}
	}
}

// sendHistoricalEvents sends events from kv_events table for watchers with startRev > 0.
// This handles the case where events were written before the watch pattern was registered.
// Events are scanned from startRev to SafeRevision() and delivered to the watcher.
//
// On follower instances, SafeRevision (the watermark) is updated asynchronously via pg_notify
// and may lag behind the actual committed revisions. This method waits for the watermark to
// reach startRev before scanning, so that the full historical range is available.
func (b *DefaultBroadcaster) sendHistoricalEvents(ctx context.Context, w *WatcherInfo) error {
	// Fast path: if startRev is beyond the highest committed revision, there are
	// no historical events to deliver. This handles clients reconnecting with
	// stale cached revisions after a database reset (e.g., docker-compose down -v).
	// Without this check, waitForSafeRevision blocks for 30s then times out,
	// leaving the watcher with lastDeliveredRevision = startRev-1 which makes it
	// deaf to all live events until the database revision catches up.
	if w.startRev > b.store.Revision() {
		// Use atomic store directly instead of SetLastDeliveredRevision because
		// the CAS-based setter only advances and never goes backwards. Here we
		// need to reset from startRev-1 (the initial value) down to SafeRevision
		// so the live polling loop starts from the right position.
		atomic.StoreInt64(&w.lastDeliveredRevision, b.store.SafeRevision())
		return nil
	}

	// Wait for SafeRevision to reach startRev before scanning.
	// On the leader this is typically already satisfied; on followers the watermark
	// propagates asynchronously via pg_notify so we may need to wait.
	safeRev := b.store.SafeRevision()
	if safeRev < w.startRev {
		var err error
		safeRev, err = b.waitForSafeRevision(ctx, w.startRev)
		if err != nil {
			return err
		}
	}

	// Subscribe to watermark updates so we can wait efficiently for advances.
	var subCh chan int64
	if ws, ok := b.store.(WatermarkSubscriber); ok {
		subCh = ws.SubscribeWatermark()
		if subCh != nil {
			defer ws.UnsubscribeWatermark(subCh)
		}
	}

	// Scan kv_events iteratively until SafeRevision stabilises.
	//
	// On follower instances, the watermark (SafeRevision) advances asynchronously
	// via pg_notify. A single scan from [startRev, safeRev] may not cover all
	// pre-existing events because the watermark may still be catching up. Events
	// in the gap between the end of the historical scan and the actual latest
	// committed revision exist in kv_events but NOT in kv_watch_index (the watch
	// pattern was registered after those events were committed), so pollEvents
	// cannot pick them up.
	//
	// To bridge this gap we re-read SafeRevision after each scan pass. If it has
	// advanced we take a new snapshot and scan the newly visible range. After each
	// pass, we briefly wait for the next watermark notification (or a short timeout)
	// before deciding whether to stop. This converges quickly: on the leader it is
	// a single pass; on followers it typically takes 1-3 passes as pg_notify
	// updates arrive.
	scanFrom := w.startRev
	const settleWait = 200 * time.Millisecond

	for {
		// Re-read SafeRevision to pick up any advances since the last check.
		if latest := b.store.SafeRevision(); latest > safeRev {
			safeRev = latest
		}

		if scanFrom > safeRev {
			break // nothing new to scan
		}

		// Get a snapshot with timeout
		snapCtx, cancel := context.WithTimeout(ctx, b.historicalEventsTimeoutDuration)
		snap, err := b.store.Snapshot(snapCtx)
		cancel()
		if err != nil {
			return err
		}

		// Collect events from the revision range
		type eventInfo struct {
			revision int64
			eventID  int64
			event    mvccpb.Event
		}
		var passEvents []eventInfo

		snap.Revisions(ctx, scanFrom, safeRev, func(key []byte, entry PackedRevisionEntry) (bool, error) {
			var currentValue []byte
			if entry.EventType() == mvccpb.DELETE {
				currentValue = nil
			} else {
				currentValue = entry.Value()
			}

			event := &mvccpb.Event{
				Type: entry.EventType(),
				Kv: &mvccpb.KeyValue{
					Key:            append([]byte(nil), entry.Key()...),
					Value:          append([]byte(nil), currentValue...),
					CreateRevision: entry.CreateRevision(),
					ModRevision:    entry.ModRevision(),
					Version:        entry.Version(),
					Lease:          entry.Lease(),
				},
			}

			if w.PrevKv() {
				if entry.HasPrevKv() {
					event.PrevKv = &mvccpb.KeyValue{
						Key:            append([]byte(nil), entry.Key()...),
						Value:          append([]byte(nil), entry.PrevKvValue()...),
						CreateRevision: entry.PrevKvCreateRevision(),
						ModRevision:    entry.PrevKvModRevision(),
						Version:        entry.PrevKvVersion(),
						Lease:          entry.PrevKvLease(),
					}
				}

				if entry.EventType() == mvccpb.DELETE && event.PrevKv == nil && len(entry.Value()) > 0 {
					event.PrevKv = &mvccpb.KeyValue{
						Key:            append([]byte(nil), entry.Key()...),
						Value:          append([]byte(nil), entry.Value()...),
						CreateRevision: entry.CreateRevision(),
						ModRevision:    entry.CreateRevision(),
						Version:        entry.Version(),
						Lease:          entry.Lease(),
					}
				}
			}

			if event.Kv == nil {
				return true, nil
			}

			if b.eventMatchesWatcher(event, w) {
				if !w.PrevKv() {
					event.PrevKv = nil
				}
				passEvents = append(passEvents, eventInfo{
					revision: event.Kv.ModRevision,
					eventID:  entry.EventID(),
					event:    *event,
				})
			}
			return true, nil
		})
		snap.Close()

		// Sort events by revision, then by eventID for deterministic ordering
		sort.Slice(passEvents, func(i, j int) bool {
			if passEvents[i].revision != passEvents[j].revision {
				return passEvents[i].revision < passEvents[j].revision
			}
			return passEvents[i].eventID < passEvents[j].eventID
		})

		// Deliver events to the watcher
		for _, info := range passEvents {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-w.ctx.Done():
				return w.ctx.Err()
			case w.ch <- info.event:
				w.SetLastDeliveredRevision(info.revision)
			default:
				logger.Warn("Watcher channel full during historical replay, unregistering",
					"watchID", w.WatchID())
				b.Unregister(w.WatchID())
				return nil
			}
		}

		// Advance scanFrom past what we just scanned
		scanFrom = safeRev + 1

		// Wait briefly for the watermark to advance further before deciding
		// we are done. On followers the watermark arrives asynchronously via
		// pg_notify so we need to give it a chance to catch up.
		advanced := false
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-w.ctx.Done():
			return w.ctx.Err()
		case <-subCh:
			// Drain additional notifications.
			for {
				select {
				case <-subCh:
				default:
					goto drained
				}
			}
		drained:
			if newSafe := b.store.SafeRevision(); newSafe > safeRev {
				safeRev = newSafe
				advanced = true
			}
		case <-time.After(settleWait):
			// No advance within settle window.
		}

		if !advanced {
			break
		}
	}

	// Update lastDeliveredRevision to safeRev so we transition smoothly to watch index.
	// Only do this if no events were delivered (otherwise it was already set per-event).
	if w.LastDeliveredRevision() < safeRev {
		w.SetLastDeliveredRevision(safeRev)
	}

	return nil
}

// pollEvents polls kv_watch_index for new events and delivers them to the watcher.
// Returns true if any events were delivered.
func (b *DefaultBroadcaster) pollEvents(ctx context.Context, w *WatcherInfo) (bool, error) {
	safeRev := b.store.SafeRevision()
	lastRev := w.LastDeliveredRevision()

	if safeRev <= lastRev {
		return false, nil // Nothing new
	}

	// Get a snapshot with timeout to avoid blocking
	snapCtx, cancel := context.WithTimeout(ctx, pollEventsSnapshotTimeout)
	snap, err := b.store.Snapshot(snapCtx)
	cancel()
	if err != nil {
		return false, err
	}
	defer snap.Close()

	// Determine pattern type and key for the watch index query
	backendPatternType, patternKey := b.getWatchPatternInfo(w)

	// Query watch index for events in [lastRev+1, safeRev]
	iter, err := snap.snapshot.ScanWatchIndex(ctx, backendPatternType, patternKey, lastRev+1, safeRev)
	if err != nil {
		return false, err
	}

	// Collect entries first (to close iterator before building events)
	type entryInfo struct {
		entry *backend.WatchIndexEntry
	}
	var entries []entryInfo

	for {
		if err := iter.Next(); err != nil {
			iter.Close()
			return false, err
		}
		if !iter.Valid() {
			break
		}

		entry := iter.Entry()

		// Copy the entry since iterator data may be reused
		entryCopy := &backend.WatchIndexEntry{
			PatternType:    entry.PatternType,
			PatternKey:     append([]byte{}, entry.PatternKey...),
			Revision:       entry.Revision,
			Sequence:       entry.Sequence,
			EventKey:       append([]byte{}, entry.EventKey...),
			EventType:      entry.EventType,
			EventValue:     append([]byte{}, entry.EventValue...),
			CreateRevision: entry.CreateRevision,
			ModRevision:    entry.ModRevision,
			Version:        entry.Version,
			LeaseID:        entry.LeaseID,
			EventID:        entry.EventID,
			PrevEventID:    entry.PrevEventID,
		}
		entries = append(entries, entryInfo{entry: entryCopy})
	}
	iter.Close()

	if len(entries) == 0 {
		// No events found, but we should still advance lastDeliveredRevision
		// to safeRev so we don't re-scan the same empty range
		w.SetLastDeliveredRevision(safeRev)
		return false, nil
	}

	// Build and deliver events
	var highestDelivered = lastRev
	deliveredAny := false

	for _, info := range entries {
		entry := info.entry

		// Build event from watch index entry
		event := b.buildEventFromWatchIndexEntry(ctx, snap, entry)
		if event == nil {
			continue
		}

		// Check if event matches watcher's filters
		if !b.eventMatchesWatcher(event, w) {
			continue
		}

		// Skip if already delivered
		if event.Kv.ModRevision <= w.LastDeliveredRevision() {
			continue
		}

		// Prepare event for delivery
		eventToSend := *event
		if !w.prevKv {
			eventToSend.PrevKv = nil
		}

		// Deliver with timeout to handle slow watchers
		select {
		case <-ctx.Done():
			return deliveredAny, ctx.Err()
		case <-w.ctx.Done():
			return deliveredAny, w.ctx.Err()
		case w.ch <- eventToSend:
			w.SetLastDeliveredRevision(eventToSend.Kv.ModRevision)
			if eventToSend.Kv.ModRevision > highestDelivered {
				highestDelivered = eventToSend.Kv.ModRevision
			}
			deliveredAny = true
		default:
			// Channel full - unregister slow watcher
			logger.Warn("Watcher channel full, unregistering",
				"watchID", w.WatchID())
			b.Unregister(w.WatchID())
			return deliveredAny, nil
		}
	}

	return deliveredAny, nil
}

// getWatchPatternInfo returns the backend pattern type and key for a watcher's index query.
func (b *DefaultBroadcaster) getWatchPatternInfo(w *WatcherInfo) (backend.WatchPatternType, []byte) {
	if len(w.rangeEnd) == 0 {
		// Exact key watch
		return backend.WatchPatternExact, w.key
	}

	// Check if this is a prefix watch (rangeEnd = key + 1 in last byte)
	isPrefix := len(w.key) > 0 &&
		len(w.rangeEnd) == len(w.key) &&
		bytes.Equal(w.rangeEnd[:len(w.rangeEnd)-1], w.key[:len(w.key)-1]) &&
		w.rangeEnd[len(w.rangeEnd)-1] == w.key[len(w.key)-1]+1

	if isPrefix {
		return backend.WatchPatternPrefix, w.key
	}

	// Range watch
	return backend.WatchPatternRange, encodeRangePattern(w.key, w.rangeEnd)
}

// buildEventFromWatchIndexEntry builds an event from a WatchIndexEntry
func (b *DefaultBroadcaster) buildEventFromWatchIndexEntry(ctx context.Context, snap *Snapshot, entry *backend.WatchIndexEntry) *mvccpb.Event {
	// Determine event type
	var eventType mvccpb.Event_EventType
	if entry.EventType == backend.EventTypeDelete {
		eventType = mvccpb.DELETE
	} else {
		eventType = mvccpb.PUT
	}

	// Build the event
	var currentValue []byte
	if eventType == mvccpb.DELETE {
		currentValue = nil
	} else {
		currentValue = entry.EventValue
	}

	event := &mvccpb.Event{
		Type: eventType,
		Kv: &mvccpb.KeyValue{
			Key:            entry.EventKey,
			Value:          currentValue,
			CreateRevision: entry.CreateRevision,
			ModRevision:    entry.ModRevision,
			Version:        entry.Version,
			Lease:          entry.LeaseID,
		},
	}

	// Try to populate PrevKv if PrevEventID is available
	if entry.PrevEventID > 0 {
		// Lookup previous event by event_id
		prevEvent, err := snap.GetEventByID(ctx, entry.PrevEventID)
		if err == nil && prevEvent != nil {
			event.PrevKv = &mvccpb.KeyValue{
				Key:            prevEvent.Key,
				Value:          prevEvent.Value,
				CreateRevision: prevEvent.CreateRevision,
				ModRevision:    prevEvent.ModRevision,
				Version:        prevEvent.Version,
				Lease:          prevEvent.LeaseID,
			}
		}
	}

	// For DELETE events where PrevEventID lookup failed, use stored value
	if eventType == mvccpb.DELETE && event.PrevKv == nil && len(entry.EventValue) > 0 {
		event.PrevKv = &mvccpb.KeyValue{
			Key:            entry.EventKey,
			Value:          entry.EventValue,
			CreateRevision: entry.CreateRevision,
			ModRevision:    entry.CreateRevision,
			Version:        entry.Version,
			Lease:          entry.LeaseID,
		}
	}

	return event
}

// load initializes the broadcaster's state from the store.
//
// Sets lastRev to the current applied revision so the watch loop knows where
// to start polling for new events. Individual watchers handle their own
// historical replay based on their startRev.
func (b *DefaultBroadcaster) load() error {
	b.lastRev = b.store.Revision()
	return nil
}

func (b *DefaultBroadcaster) Close() {
	// Send watch cancellation to all watchers
	b.Cancel(math.MaxInt64)

	b.mu.Lock()
	for k := range b.watchers {
		delete(b.watchers, k)
	}
	b.mu.Unlock()

	// Cancel broadcaster context (will stop all watcher goroutines)
	b.cancelFn()

	// Wait for all goroutines to exit
	b.wg.Wait()
}

// watermarkSubscriber subscribes to watermark updates and notifies all watchers.
// This ensures watch events are delivered promptly when the watermark advances,
// rather than waiting for the 100ms watcher ticker.
func (b *DefaultBroadcaster) watermarkSubscriber(ctx context.Context, ws WatermarkSubscriber, ch chan int64) {
	defer b.wg.Done()
	defer ws.UnsubscribeWatermark(ch)

	for {
		select {
		case <-ctx.Done():
			return
		case <-ch:
			b.Notify()
		}
	}
}

// Notify triggers all watchers to immediately check for new events.
// This is called after the watermark advances to ensure changes are
// visible promptly.
func (b *DefaultBroadcaster) Notify() {
	b.mu.RLock()
	defer b.mu.RUnlock()

	for _, watcher := range b.watchers {
		select {
		case watcher.notifyCh <- struct{}{}:
		default:
			// Already has a pending notification
		}
	}
}

// eventMatchesWatcher determines if an event should be sent to a watcher.
//
// An event matches if:
//  1. The event's key matches the watcher's key filter (exact or range)
//  2. The event's type matches the watcher's event type filters (if any)
//
// Key matching:
//   - If watcher.key is empty: matches all keys
//   - If watcher.rangeEnd is empty: exact key match
//   - If watcher.rangeEnd is non-empty: range match [key, rangeEnd)
//
// Type matching:
//   - If watcher.filters is empty: matches all types
//   - If watcher.filters is non-empty: event type must be in the list
func (b *DefaultBroadcaster) eventMatchesWatcher(evt *mvccpb.Event, watcher *WatcherInfo) bool {
	// Check key matching
	if len(watcher.Key()) > 0 {
		if len(watcher.RangeEnd()) == 0 {
			// Single key watch
			if !bytes.Equal(watcher.Key(), evt.Kv.Key) {
				return false
			}
		} else {
			// Range watch: [key, rangeEnd)
			// Key must be >= watcher.key AND < watcher.rangeEnd
			if bytes.Compare(evt.Kv.Key, watcher.Key()) < 0 {
				return false
			}
			if bytes.Compare(evt.Kv.Key, watcher.RangeEnd()) >= 0 {
				return false
			}
		}
	}

	// Check event type filters
	if len(watcher.Filters()) > 0 {
		matched := false
		for _, filter := range watcher.Filters() {
			if evt.Type == filter {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}

	return true
}

// sendPeriodicProgress sends periodic progress notifications to eligible watchers.
//
// This method runs in a background goroutine and sends progress notifications
// every 5 seconds (configurable via DOVETAIL_PROGRESS_INTERVAL env var) to
// watchers that:
//  1. Have progressNotify enabled
//  2. Are caught up (lastDeliveredRev >= currentRevision)
//
// Progress notifications are sent as events with Type=PUT and Kv=nil.
// This matches etcd's progress notification format.
//
// Watchers with full channels skip progress notifications (non-blocking).
//
// Exits when ctx is cancelled during shutdown.
func (b *DefaultBroadcaster) sendPeriodicProgress(ctx context.Context) {
	defer b.wg.Done()

	// Use the configured interval (set from Options.ProgressInterval or default 5s)
	interval := b.progressInterval
	if interval <= 0 {
		interval = progressNotificationInterval
	}

	t := time.NewTicker(interval)
	defer t.Stop()

	for {
		select {
		case <-t.C:
		case <-ctx.Done():
			return
		}

		// Make a copy of watchers to iterate over to prevent deadlock
		// when sending to channels while holding the lock
		b.mu.RLock()
		watchersCopy := make(map[int64]*WatcherInfo, len(b.watchers))
		for id, watcher := range b.watchers {
			watchersCopy[id] = watcher
		}
		b.mu.RUnlock()

		currentRevision := b.store.Revision()
		for watchID, watcherInfo := range watchersCopy {
			// Only notify watchers that have progressNotify enabled
			if !watcherInfo.ProgressNotify() {
				continue
			}

			// Send progress notification to this watcher
			select {
			case <-ctx.Done():
				return
			case watcherInfo.EventCh() <- mvccpb.Event{
				Type: mvccpb.PUT, // Use PUT type but with nil Kv to indicate progress
				Kv:   nil,        // Nil Kv indicates this is a progress notification
			}:
				if logger.IsDebug() {
					logger.DebugContext(ctx, "Sent progress notification",
						"watchID", watchID,
						"currentRevision", currentRevision)
				}
			default:
				// Channel is full, skip this notification
				logger.WarnContext(ctx, "Watcher channel full, skipping progress notification",
					"watchID", watchID)
			}
		}
	}
}

// Note: encodeRangePattern is defined in watch_registry.go

// incrementLastByte increments the last byte of a byte slice
// Used to convert prefix to range_end for watch patterns
func incrementLastByte(byt []byte) []byte {
	if len(byt) == 0 {
		return byt
	}
	result := make([]byte, len(byt))
	copy(result, byt)
	result[len(result)-1]++
	return result
}
