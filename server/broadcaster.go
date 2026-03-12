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

	// watcherPollInterval is how often the broadcaster's poll loop checks for new events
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

	// replayDeliveryTimeout is the maximum time to wait for a single event
	// to be delivered to a watcher's channel during historical replay.
	// If the consumer (gRPC stream) cannot drain the channel within this
	// duration, the watcher is unregistered as a safety measure.
	// During replay the replay goroutine is the sole producer, so blocking
	// is safe and preferred over the non-blocking send used by the live
	// broadcaster loop.
	replayDeliveryTimeout = 30 * time.Second

	// defaultMaxReplayConcurrency limits how many replay goroutines may
	// concurrently hold a read-pool connection for historical event scanning.
	// During a reconnection storm, hundreds of watchers may request replay
	// simultaneously; without a bound they saturate the read pool (default 50
	// connections) and starve the live broadcaster loop and API reads.
	defaultMaxReplayConcurrency = 10

	// pollEventsSnapshotTimeout is the context timeout when acquiring a snapshot
	// during the broadcaster's periodic poll for new events.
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

	// replaying is set to true while the watcher is receiving historical events.
	// Watchers in replay are excluded from the live broadcaster poll loop.
	// Must be accessed atomically.
	replaying int32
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

// isReplaying returns true if the watcher is currently replaying historical events.
func (w *WatcherInfo) isReplaying() bool {
	return atomic.LoadInt32(&w.replaying) != 0
}

// setReplaying sets or clears the replaying flag.
func (w *WatcherInfo) setReplaying(replaying bool) {
	if replaying {
		atomic.StoreInt32(&w.replaying, 1)
	} else {
		atomic.StoreInt32(&w.replaying, 0)
	}
}

// patternKey is a map key for grouping watchers by their watch pattern.
type patternKey struct {
	patternType backend.WatchPatternType
	patternKey  string // string(patternKeyBytes) for map key usage
}

// patternGroup groups watchers that share the same (patternType, patternKey).
// This enables efficient fan-out during both live polling and historical replay.
type patternGroup struct {
	patternType backend.WatchPatternType
	patternKey  []byte
	watchers    map[int64]*WatcherInfo // watchID -> watcher
}

// DefaultBroadcaster is the default implementation of the Broadcaster interface.
//
// It monitors a Storer for new events and distributes them to registered watchers.
// A single broadcaster goroutine polls kv_watch_index using ScanWatchIndexAll,
// acquiring ONE snapshot per poll cycle and fanning results out to all matching
// watchers. This keeps DB connection usage at O(1) regardless of watcher count.
//
// Event Ordering: Events are delivered in deterministic order - first by revision,
// then by sequence within each revision. This matches etcd's ordering guarantees.
//
// Historical Events: When a watcher registers with a startRev > 0, a dedicated
// replay goroutine scans kv_events for historical events. Watchers being replayed
// are excluded from the live poll loop until replay completes.
//
// Slow Watchers: Watchers with full event channels are automatically unregistered
// to prevent blocking other watchers.
//
// Progress Notifications: Watchers can opt-in to receive periodic progress
// notifications when caught up and no new events are available.
//
// Thread Safety: All public methods are thread-safe. Internal state is protected
// by mu. Event delivery uses the single broadcaster goroutine.
type DefaultBroadcaster struct {
	// mu protects watchers, watchID, and patternGroups.
	mu sync.RWMutex

	// watchID is the counter for generating unique watch IDs.
	// Incremented under mu lock.
	watchID int64

	// watchers maps watch IDs to their WatcherInfo.
	// Protected by mu.
	watchers map[int64]*WatcherInfo

	// patternGroups groups watchers by (patternType, patternKey) for efficient fan-out.
	// Protected by mu.
	patternGroups map[patternKey]*patternGroup

	// store is the underlying storage backend being monitored for events.
	store Storer

	// lastRev tracks the last revision processed by the watch loop.
	// Used to resume from the correct position after each poll.
	lastRev int64

	// wg tracks background goroutines (broadcaster loop, progress sender, replay goroutines).
	// Used during shutdown to wait for clean exit.
	wg sync.WaitGroup

	// notifyCh is used to signal the single broadcaster loop when the watermark advances.
	// Buffered channel of size 1 for non-blocking sends.
	notifyCh chan struct{}

	// progressInterval is the interval between periodic progress notifications.
	// Defaults to progressNotificationInterval (5s).
	progressInterval time.Duration

	// watcherEventBufSize is the capacity of each watcher's event channel.
	// Defaults to watcherEventChannelBufferSize (10240).
	watcherEventBufSize int

	// watcherPollDuration is how often the broadcaster loop checks for new events.
	// Defaults to watcherPollInterval (100ms).
	watcherPollDuration time.Duration

	// historicalEventsTimeoutDuration is the context timeout for historical event snapshot acquisition.
	// Defaults to historicalEventsTimeout (5s).
	historicalEventsTimeoutDuration time.Duration

	// replayDeliveryTimeoutDuration is the maximum time to wait for a single event
	// to be accepted by a watcher's channel during historical replay.
	// Defaults to replayDeliveryTimeout (30s).
	replayDeliveryTimeoutDuration time.Duration

	// replaySem limits the number of concurrent replay goroutines that may
	// hold a read-pool connection for historical event scanning. This prevents
	// reconnection storms from saturating the read pool.
	// Capacity defaults to defaultMaxReplayConcurrency (10).
	replaySem chan struct{}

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
		patternGroups:                   make(map[patternKey]*patternGroup),
		notifyCh:                        make(chan struct{}, 1),
		progressInterval:                progressNotificationInterval,
		watcherEventBufSize:             watcherEventChannelBufferSize,
		watcherPollDuration:             watcherPollInterval,
		historicalEventsTimeoutDuration: historicalEventsTimeout,
		replayDeliveryTimeoutDuration:   replayDeliveryTimeout,
		replaySem:                       make(chan struct{}, defaultMaxReplayConcurrency),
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
	// This goroutine receives watermark updates and pokes the broadcaster loop.
	if ws, ok := b.store.(WatermarkSubscriber); ok {
		if ch := ws.SubscribeWatermark(); ch != nil {
			b.wg.Add(1)
			go b.watermarkSubscriber(ctx, ws, ch)
		}
	}

	// Start the single broadcaster poll loop
	b.wg.Add(1)
	go b.broadcasterLoop(ctx)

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

	// Add watcher to its pattern group
	backendPatternType, patternKeyBytes := b.getWatchPatternInfo(watcherInfo)
	pk := patternKey{
		patternType: backendPatternType,
		patternKey:  string(patternKeyBytes),
	}
	pg, exists := b.patternGroups[pk]
	if !exists {
		pg = &patternGroup{
			patternType: backendPatternType,
			patternKey:  patternKeyBytes,
			watchers:    make(map[int64]*WatcherInfo),
		}
		b.patternGroups[pk] = pg
	}
	pg.watchers[b.watchID] = watcherInfo

	// If startRev > 0, start a replay goroutine for historical events.
	// The watcher is marked as replaying and excluded from the live poll loop
	// until replay completes.
	if startRev > 0 {
		watcherInfo.setReplaying(true)
		b.wg.Add(1)
		go b.replayHistoricalEvents(b.ctx, watcherInfo)
	}

	// Poke the broadcaster loop to pick up the new watcher immediately
	select {
	case b.notifyCh <- struct{}{}:
	default:
	}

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

			// Remove from pattern group
			backendPatternType, patternKeyBytes := b.getWatchPatternInfo(wi)
			pk := patternKey{
				patternType: backendPatternType,
				patternKey:  string(patternKeyBytes),
			}
			if pg, exists := b.patternGroups[pk]; exists {
				delete(pg.watchers, id)
				if len(pg.watchers) == 0 {
					delete(b.patternGroups, pk)
				}
			}
		}
	}()

	if ok {
		wi.Cancel()
	}
}

// broadcasterLoop is the single poll loop that reads events from kv_watch_index
// using a single ScanWatchIndexAll query per cycle and fans results out to all
// matching watchers. This replaces per-watcher watcherLoop goroutines.
func (b *DefaultBroadcaster) broadcasterLoop(ctx context.Context) {
	defer b.wg.Done()

	ticker := time.NewTicker(b.watcherPollDuration)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-b.notifyCh:
			// Drain any additional notifications to avoid unnecessary polls
			draining := true
			for draining {
				select {
				case <-b.notifyCh:
				default:
					draining = false
				}
			}
		case <-ticker.C:
			// Fallback poll to ensure eventual delivery
		}

		// Poll for new events across all patterns
		if err := b.pollAllEvents(ctx); err != nil {
			if ctx.Err() != nil {
				return
			}
			logger.Warn("Broadcaster poll error", "error", err)
		}
	}
}

// pollAllEvents polls kv_watch_index for new events across ALL patterns
// using a single ScanWatchIndexAll query and fans results out to matching watchers.
func (b *DefaultBroadcaster) pollAllEvents(ctx context.Context) error {
	safeRev := b.store.SafeRevision()

	// Compute global min revision across all live (non-replaying) watchers
	minRev := b.computeGlobalMinRevision()
	if minRev == 0 || safeRev < minRev {
		// No live watchers or nothing new — advance all caught-up watchers
		b.advanceCaughtUpWatchers(safeRev)
		return nil
	}

	// Get a snapshot with timeout to avoid blocking
	snapCtx, cancel := context.WithTimeout(ctx, pollEventsSnapshotTimeout)
	snap, err := b.store.Snapshot(snapCtx)
	cancel()
	if err != nil {
		return err
	}
	defer snap.Close()

	// Query watch index for ALL events in [minRev, safeRev]
	iter, err := snap.snapshot.ScanWatchIndexAll(ctx, minRev, safeRev)
	if err != nil {
		return fmt.Errorf("failed to scan watch index all: %w", err)
	}

	// Collect all entries grouped by (patternType, patternKey)
	type entryGroup struct {
		patternType backend.WatchPatternType
		patternKey  string // use string for map key
		entries     []*backend.WatchIndexEntry
	}
	groups := make(map[patternKey]*entryGroup)

	for {
		if err := iter.Next(); err != nil {
			iter.Close()
			return fmt.Errorf("failed to iterate watch index: %w", err)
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

		pk := patternKey{
			patternType: entryCopy.PatternType,
			patternKey:  string(entryCopy.PatternKey),
		}
		eg, exists := groups[pk]
		if !exists {
			eg = &entryGroup{
				patternType: entryCopy.PatternType,
				patternKey:  string(entryCopy.PatternKey),
			}
			groups[pk] = eg
		}
		eg.entries = append(eg.entries, entryCopy)
	}
	iter.Close()

	// Fan out entries to watchers in each pattern group
	b.mu.RLock()
	// Collect slow watchers to unregister after releasing the lock
	var slowWatchers []int64

	for pk, eg := range groups {
		pg, exists := b.patternGroups[pk]
		if !exists {
			continue
		}

		for _, w := range pg.watchers {
			// Skip watchers that are still replaying historical events
			if w.isReplaying() {
				continue
			}

			// Skip if watcher context is done
			if w.ctx.Err() != nil {
				continue
			}

			lastRev := w.LastDeliveredRevision()
			for _, entry := range eg.entries {
				// Skip entries already delivered to this watcher
				if entry.Revision <= lastRev {
					continue
				}

				// Build event from watch index entry
				event := b.buildEventFromWatchIndexEntry(ctx, snap, entry)
				if event == nil {
					continue
				}

				// Check if event matches watcher's filters
				if !b.eventMatchesWatcher(event, w) {
					continue
				}

				// Prepare event for delivery
				eventToSend := *event
				if !w.prevKv {
					eventToSend.PrevKv = nil
				}

				// Deliver with non-blocking send to handle slow watchers
				select {
				case w.ch <- eventToSend:
					w.SetLastDeliveredRevision(eventToSend.Kv.ModRevision)
				default:
					// Channel full - collect for unregistration
					logger.Warn("Watcher channel full, unregistering",
						"watchID", w.WatchID())
					slowWatchers = append(slowWatchers, w.WatchID())
					goto nextWatcher
				}
			}
		nextWatcher:
		}
	}
	b.mu.RUnlock()

	// Unregister slow watchers outside the read lock
	for _, id := range slowWatchers {
		b.Unregister(id)
	}

	// Advance lastDeliveredRevision for watchers that had no matching entries
	// but are within the scanned range, so they don't re-scan the same empty range
	b.advanceCaughtUpWatchers(safeRev)

	return nil
}

// computeGlobalMinRevision returns the minimum (lastDeliveredRevision + 1) across
// all live (non-replaying) watchers. This determines the lower bound for the
// bulk ScanWatchIndexAll query. Returns 0 if there are no live watchers.
func (b *DefaultBroadcaster) computeGlobalMinRevision() int64 {
	b.mu.RLock()
	defer b.mu.RUnlock()

	var minRev int64
	for _, w := range b.watchers {
		if w.isReplaying() || w.ctx.Err() != nil {
			continue
		}
		wRev := w.LastDeliveredRevision() + 1
		if minRev == 0 || wRev < minRev {
			minRev = wRev
		}
	}
	return minRev
}

// advanceCaughtUpWatchers advances lastDeliveredRevision for live watchers
// whose lastDeliveredRevision < safeRev, even if no entries matched.
// This prevents re-scanning empty revision ranges.
func (b *DefaultBroadcaster) advanceCaughtUpWatchers(safeRev int64) {
	b.mu.RLock()
	defer b.mu.RUnlock()

	for _, w := range b.watchers {
		if w.isReplaying() || w.ctx.Err() != nil {
			continue
		}
		if w.LastDeliveredRevision() < safeRev {
			w.SetLastDeliveredRevision(safeRev)
		}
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

// replayHistoricalEvents sends events from kv_events table for a watcher with startRev > 0.
// This handles the case where events were written before the watch pattern was registered.
// Events are scanned from startRev to SafeRevision() and delivered to the watcher.
// The watcher is marked as replaying and excluded from the live poll loop until done.
//
// On follower instances, SafeRevision (the watermark) is updated asynchronously via pg_notify
// and may lag behind the actual committed revisions. This method waits for the watermark to
// reach startRev before scanning, so that the full historical range is available.
func (b *DefaultBroadcaster) replayHistoricalEvents(ctx context.Context, w *WatcherInfo) {
	defer b.wg.Done()
	defer func() {
		w.setReplaying(false)
		// Poke broadcaster loop so it picks up this watcher for live polling
		select {
		case b.notifyCh <- struct{}{}:
		default:
		}
	}()

	// Acquire replay semaphore to limit concurrent read-pool usage.
	// During a reconnection storm, hundreds of watchers may request replay
	// simultaneously; without a bound they saturate the read pool and starve
	// the live broadcaster loop and API reads.
	select {
	case b.replaySem <- struct{}{}:
		defer func() { <-b.replaySem }()
	case <-ctx.Done():
		return
	case <-w.ctx.Done():
		return
	}

	if err := b.sendHistoricalEvents(ctx, w); err != nil {
		if ctx.Err() != nil || w.ctx.Err() != nil {
			return
		}
		logger.Warn("Failed to send historical events",
			"watchID", w.WatchID(),
			"error", err)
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

		// Deliver events to the watcher.
		// Use a blocking send with a per-event delivery timeout. During replay
		// the replay goroutine is the sole producer writing to w.ch, so blocking
		// is safe and avoids killing watchers whose gRPC streams are temporarily
		// slow (e.g., HTTP/2 flow control backpressure at scale).
		deliveryTimer := time.NewTimer(b.replayDeliveryTimeoutDuration)
		for _, info := range passEvents {
			if !deliveryTimer.Stop() {
				select {
				case <-deliveryTimer.C:
				default:
				}
			}
			deliveryTimer.Reset(b.replayDeliveryTimeoutDuration)

			select {
			case <-ctx.Done():
				deliveryTimer.Stop()
				return ctx.Err()
			case <-w.ctx.Done():
				deliveryTimer.Stop()
				return w.ctx.Err()
			case w.ch <- info.event:
				w.SetLastDeliveredRevision(info.revision)
			case <-deliveryTimer.C:
				logger.Warn("Watcher replay delivery timeout, unregistering",
					"watchID", w.WatchID(),
					"timeout", b.replayDeliveryTimeoutDuration,
					"revision", info.revision)
				b.Unregister(w.WatchID())
				return nil
			}
		}
		deliveryTimer.Stop()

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
					goto historicalDrained
				}
			}
		historicalDrained:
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
	for k := range b.patternGroups {
		delete(b.patternGroups, k)
	}
	b.mu.Unlock()

	// Cancel broadcaster context (will stop all goroutines)
	b.cancelFn()

	// Wait for all goroutines to exit
	b.wg.Wait()
}

// watermarkSubscriber subscribes to watermark updates and pokes the broadcaster loop.
// This ensures watch events are delivered promptly when the watermark advances,
// rather than waiting for the 100ms broadcaster ticker.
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

// Notify triggers the broadcaster loop to immediately check for new events.
// This is called after the watermark advances to ensure changes are
// visible promptly.
func (b *DefaultBroadcaster) Notify() {
	select {
	case b.notifyCh <- struct{}{}:
	default:
		// Already has a pending notification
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
//  2. Are not replaying historical events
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

			// Skip watchers that are replaying historical events.
			// During replay, the replay goroutine is the sole producer
			// writing to w.ch. Sending progress notifications into the
			// same channel wastes buffer space and can cause the replay
			// delivery to time out under backpressure.
			if watcherInfo.isReplaying() {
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
