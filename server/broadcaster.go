// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/pkg/etcderrors"
	"github.com/Azure/dovetail/pkg/logger"
	"github.com/Azure/dovetail/pkg/partmap"
	"github.com/Azure/dovetail/proto/etcd/mvccpb"
)

// patternPollerPartitions is the shard count for the broadcaster's
// patternPollers map. Fixed and generous; the win is decoupling registration
// from the write-path NotifyKeys, not per-key spread.
const patternPollerPartitions = 32

const (
	// watcherEventChannelBufferSize is the in-code fallback capacity of each
	// watcher's event channel. The channel element type is watchEvent (an
	// mvccpb.Event value plus a []byte slice header), ~80 B per slot, so this
	// 2048-slot fallback costs ~160 KB per watcher (~1.56 GB at 10k watchers).
	//
	// This constant is the fallback default AND the override sentinel: the
	// per-watcher channel is sized from this value unless Options.WatcherEventBufferSize
	// (flag --watcher-event-buffer-size) is set to a different positive value
	// (see RegisterWithFilter). The shipped binary sets that flag's default lower
	// (512, ~40 KB per watcher, ~0.39 GB at 10k) in cmd/dovetail/main.go; raise it
	// for deployments with very bursty hot prefixes (e.g. /registry/leases/).
	//
	// A smaller buffer is safe: the live fan-out send is non-blocking and does
	// not advance the watcher's cursor when the channel is full, so overflow
	// events are re-fetched on the next poll (cursor-ordered) rather than lost.
	watcherEventChannelBufferSize = 2048

	// watcherPollInterval is how often the broadcaster's poll loop checks for new events
	// when no notification has been received.
	watcherPollInterval = 100 * time.Millisecond

	// historicalEventsTimeout is the context timeout when acquiring a snapshot
	// to stream historical events to a newly registered watcher.
	historicalEventsTimeout = 5 * time.Second

	// replayDeliveryTimeout bounds a channel-capacity wait before replay page
	// admission or publication of the final progress marker.
	// If the consumer (gRPC stream) cannot drain the channel within this
	// duration, the watcher is unregistered as a safety measure.
	// These waits hold no page admission lease or selected event page.
	replayDeliveryTimeout = 30 * time.Second

	// defaultMaxReplayConcurrency limits admitted historical replay pages,
	// including snapshot close and publication of the page's selected events.
	// During a reconnection storm, hundreds of watchers may request replay
	// simultaneously; without a bound they saturate the read pool (default 50
	// connections) and starve the live broadcaster loop and API reads.
	// Kept low (4) to reduce CPU contention with the write path — each replay
	// goroutine does heavy I/O (full kv_events scan with LEFT JOIN) and
	// allocation-intensive deserialization that competes with CommandQueue
	// executors for CPU time.
	defaultMaxReplayConcurrency = 4

	// defaultMaxPollConcurrency limits how many live-poll goroutines may
	// concurrently run pollEvents. Even with targeted notifications, a burst
	// of writes to a heavily-watched prefix (e.g., /registry/pods/) can wake
	// many watchers simultaneously. This semaphore prevents them from
	// stampeding the watch connection pool.
	defaultMaxPollConcurrency = 16

	// historicalEventsPageTimeout is the per-page context timeout for the SQL query
	// during historical event replay. This is a defense-in-depth safety net: if
	// the database is slow (lock contention, network partition), the goroutine
	// will unblock within this duration rather than waiting indefinitely. If
	// triggered, pgx will destroy the connection (acceptable for an exceptional path).
	historicalEventsPageTimeout = 30 * time.Second

	// pollEventsSnapshotTimeout is the context timeout when acquiring a snapshot
	// during the broadcaster's periodic poll for new events.
	pollEventsSnapshotTimeout = 1 * time.Second

	// progressNotificationInterval is the default interval between progress
	// notification heartbeats sent to watchers with progressNotify enabled.
	// Overridable via --progress-interval flag / DOVETAIL_PROGRESS_INTERVAL env var.
	progressNotificationInterval = 5 * time.Second

	// stuckWatcherThreshold is the continuous channel-full duration after which
	// the owning stream is failed. A watcher whose channel has been full and unread
	// for longer than this is almost certainly blocked on a slow or unresponsive
	// gRPC client rather than merely experiencing a burst.
	stuckWatcherThreshold = 1 * time.Minute
)

var errReplayDeliveryTimeout = errors.New("replay delivery timeout")

// ErrWatchDeliveryStalled is an internal cancellation reason, not a watch-local
// cancel response. The owning Watch RPC translates it to Unavailable.
var ErrWatchDeliveryStalled = watchDeliveryStalledError{}

type watchDeliveryStalledError struct{}

func (watchDeliveryStalledError) Error() string { return "watch delivery stalled" }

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

	// WatcherHealthStats returns a point-in-time snapshot of health metrics for
	// every currently registered watcher. Callers may use this to distinguish
	// slow-but-progressing watchers (eventsDelivered advancing, lastSendDuration
	// large) from truly stuck ones (channelFullFor growing, eventsDelivered static).
	//
	// The slice is freshly allocated on each call and is safe to retain.
	// Implementors must be thread-safe.
	WatcherHealthStats() []WatcherHealthSnap

	// NotifyKeys wakes only the watchers whose key patterns match at least one
	// of the given pattern keys. matchedPatternKeys uses the same format as
	// WatchRegistry.Match() PatternKey values (exact key string,
	// "prefix:<prefix>", or "range:<encoded>"). If matchedPatternKeys is nil
	// or empty, no watchers are woken.
	//
	// This is the targeted counterpart to Notify(), which wakes all watchers
	// unconditionally. Use NotifyKeys on the local write path where the
	// written keys are known; use Notify() for remote watermark advances
	// where key information is unavailable.
	NotifyKeys(matchedPatternKeys map[string]struct{})
}

// ReplayStats is a broadcaster-lifetime snapshot of historical replay failures.
type ReplayStats struct {
	ReplayErrors           int64
	ReplayDeliveryTimeouts int64
}

// ReplayStatsProvider is implemented by broadcasters that expose replay metrics.
// It remains separate from Broadcaster so alternate implementations are not
// required to provide these optional diagnostics.
type ReplayStatsProvider interface {
	ReplayStats() ReplayStats
}

// WatchDeliveryStats contains broadcaster-lifetime live delivery counters and a
// current blocked-watch gauge. Fields are independently sampled atomics.
type WatchDeliveryStats struct {
	ChannelFullEpisodes int64 // Transitions into a blocked episode.
	ChannelRecovered    int64 // Episodes ended by a drain before terminal cancellation.
	CurrentBlocked      int64 // Episodes not yet cleared by a drain or cancellation.
	DeliveryStalls      int64 // Watches whose terminal stall claim won, not failed RPCs.
}

// WatchDeliveryStatsProvider exposes optional live watch delivery diagnostics.
type WatchDeliveryStatsProvider interface {
	WatchDeliveryStats() WatchDeliveryStats
}

// WatcherHealthSnap is a point-in-time health snapshot for a single watcher.
// All durations are computed relative to the time WatcherHealthStats() was called.
type WatcherHealthSnap struct {
	// WatchID is the unique identifier for this watcher.
	WatchID int64 `json:"watch_id"`

	// Key is the key or key-prefix being watched, formatted as a string.
	Key string `json:"key"`

	// RangeEnd is the exclusive end of the key range for range watches.
	// Empty for single-key or prefix watches.
	RangeEnd string `json:"range_end,omitempty"`

	// StartRevision is the revision where this watcher began.
	StartRevision int64 `json:"start_revision"`

	// ChannelLen is the number of events currently buffered in the watcher's channel.
	ChannelLen int `json:"channel_len"`

	// ChannelCap is the total capacity of the watcher's event channel.
	ChannelCap int `json:"channel_cap"`

	// ChannelUtilization is the channel fill percentage (0–100).
	ChannelUtilization float64 `json:"channel_utilization"`

	// EventsDelivered is the total number of events sent to the gRPC client
	// since the watcher was registered.
	EventsDelivered int64 `json:"events_delivered"`

	// DeliveryErrors is the count of w.Send() failures since the watcher was registered.
	DeliveryErrors int64 `json:"delivery_errors"`

	// EventsDropped is the count of events filtered by eventMatchesWatcher in stream().
	EventsDropped int64 `json:"events_dropped"`

	// BatchesSent is the number of WatchResponse batches sent to the gRPC client.
	BatchesSent int64 `json:"batches_sent"`

	// AvgBatchSize is the average number of events per sent batch.
	// Zero if no batches have been sent yet.
	AvgBatchSize float64 `json:"avg_batch_size"`

	// ClientAddr is the remote address of the gRPC client.
	// Populated from the gRPC peer info when the watcher is registered.
	ClientAddr string `json:"client_addr,omitempty"`

	// CreatedAt is the RFC3339 timestamp when this watcher was registered.
	CreatedAt string `json:"created_at,omitempty"`

	// Lag is the number of revisions this watcher is behind the current safe revision.
	Lag int64 `json:"lag"`

	// LastDrainAgo is how long ago the stream() goroutine last read an event
	// from the watcher's channel. Zero if no event has been drained yet.
	LastDrainAgo time.Duration `json:"last_drain_ago"`

	// LastSendDuration is the wall-clock time taken by the most recent w.Send()
	// call. A persistently large value indicates HTTP/2 flow-control backpressure
	// from a slow gRPC client.
	LastSendDuration time.Duration `json:"last_send_duration"`

	// LastDeliveredRevision is the highest event revision the watcher has
	// successfully queued for delivery.
	LastDeliveredRevision int64 `json:"last_delivered_revision"`

	// Replaying is true while the watcher is receiving historical events.
	Replaying bool `json:"replaying"`

	// ChannelFullFor is how long the watcher's channel has been continuously
	// full as observed by sendPeriodicProgress(). Zero means the channel is not
	// currently stuck.
	ChannelFullFor time.Duration `json:"channel_full_for"`
}

// watchEvent is the unit delivered on a watcher's event channel. It carries the
// per-watcher event value (used for filtering, batching, and the fallback
// marshal path) together with optional pre-marshalled wire bytes.
//
// framed, when non-nil, holds the single fully-framed repeated-Events entry
// (proto field 11: tag 0x5a + length + Event payload) for this event in this
// watcher's exact shape (PrevKv resolved, DELETE-zeroed). It is built once per
// poll cycle in pollEventsForPattern and shared, read-only, across every
// watcher observing the same shape, letting the send path concatenate frames
// into a WatchResponse without a per-watcher proto marshal. When framed is nil
// (replay, progress notifications, or any path that did not pre-marshal), the
// send path falls back to marshalling event the usual way — identical to the
// pre-optimization behavior.
type watchEvent struct {
	event            *mvccpb.Event
	framed           []byte
	storageRevision  int64
	progressComplete int64
}

// WatcherInfo contains the state and configuration of an active watcher.
//
// WatcherInfo is created by the broadcaster when a watch is registered and
// tracks the watcher's key filter, event channel, and progress state.
//
// Thread Safety: mutable progress and delivery state must be accessed through
// its methods, using atomics or deliveryMu as documented on each field.
type WatcherInfo struct {
	// ctx is the context for this watcher. Cancelled when the watcher is unregistered.
	ctx context.Context

	// ch is the buffered channel where events are sent to the watcher.
	// The broadcaster writes to this channel; the watch consumer reads from it.
	ch chan watchEvent
	// eventReadyCh wakes consumers without dequeuing outside deliveryMu.
	// Producers signal after enqueue; notifications coalesce, never block.
	eventReadyCh chan struct{}

	// cancelCh is used to signal cancellation errors to the watcher.
	// Used for watch-local cancellation and stream-fatal delivery stalls.
	cancelCh chan error

	// deliveryMu serializes publication, certificates, completion, drains, and
	// terminal claims. producerComplete is source proof, not an enqueue cursor.
	// cancelSignaled persists after cancelCh is consumed: first reason wins.
	deliveryMu       sync.Mutex
	cancelSignaled   bool
	producerComplete int64

	// replayThrough is the revision through which replay must read history
	// before the watcher polls the watch index; zero when the pattern needs
	// no fence. Set before the watcher is published, then read-only.
	replayThrough int64
	// Last successfully enqueued storage revision. A later ordered revision
	// proves all earlier events have been published, even mid replay/poll page.
	lastPublishedStorageRevision int64
	outstanding                  map[int64]*outstandingRevision
	outstandingHeap              revisionHeap
	capacityReadyCh              chan struct{}
	createdRevision              int64 // Captured once before registration publishes the watch.
	// owner is assigned before registration publishes this watcher. Nil for
	// standalone watchers; metrics never depend on process-global state.
	owner *DefaultBroadcaster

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
	// fragment permits etcd-style byte-sized response fragmentation. Set by
	// watch creation before delivery is enabled; immutable afterward.
	fragment bool

	// progressNotify indicates whether to send periodic progress notifications
	// when the watcher is caught up and no new events are available.
	progressNotify bool

	// filters contains event types to include. Empty means all events.
	// Only events matching these types are sent to the watcher.
	filters []mvccpb.Event_EventType

	// lastDeliveredRevision tracks the highest revision delivered to this watcher.
	// Initialized to startRev-1 before the watcher is published.
	lastDeliveredRevision atomic.Int64

	// lastDeliveredSequence tracks the highest sequence delivered to this watcher
	// within the lastDeliveredRevision. This is needed because multiple events
	// can share the same revision (e.g., a Txn modifying 5 keys), so tracking
	// only revision would skip undelivered events at a split revision boundary.
	// Protected by seqMu since both revision and sequence must be updated atomically.
	lastDeliveredSequence int64

	// seqMu protects coordinated updates to lastDeliveredRevision and
	// lastDeliveredSequence. Only the poll goroutine for a given watcher writes
	// these fields, but seqMu ensures the pair is updated atomically.
	seqMu sync.Mutex

	// cancelFn is called to cancel this watcher's context.
	cancelFn context.CancelFunc

	// watchID is the unique identifier for this watcher.
	// Assigned once (atomic) in RegisterWithFilter before the struct
	// becomes visible to other goroutines; immutable after that.
	watchID int64

	// notifyCh is used to signal watermark advances to the watcher goroutine.
	// Buffered channel of size 1 for non-blocking sends.
	notifyCh chan struct{}

	// replaying is set to true while the watcher is receiving historical events.
	// Watchers in replay are excluded from the live broadcaster poll loop.
	// Must be accessed atomically.
	replaying atomic.Bool

	// Health tracking fields — all accessed atomically by stream() and sendPeriodicProgress().

	// lastDrainNano is the UnixNano timestamp of the most recent successful read
	// from ch by the stream() goroutine. Zero until the first event is drained.
	lastDrainNano atomic.Int64

	// eventsDelivered is the running count of events successfully sent via
	// gRPC Send() by the stream() goroutine. Monotonically increasing.
	eventsDelivered atomic.Int64

	// lastSendNanos is the wall-clock duration (nanoseconds) of the most recent
	// w.Send() call in stream(). A large value indicates HTTP/2 flow-control
	// backpressure from a slow client.
	lastSendNanos atomic.Int64

	// channelFullSince is the UnixNano timestamp when the watcher's event
	// channel was first observed full. Reset by RecordDrain or Cancel. Writes hold
	// deliveryMu and use atomics for lock-free health snapshots.
	channelFullSince atomic.Int64

	// deliveryErrors is the count of w.Send() failures observed by stream().
	// Incremented atomically when gRPC Send returns a non-nil error.
	deliveryErrors atomic.Int64

	// eventsDropped is the count of events filtered out by eventMatchesWatcher
	// inside stream() before they reached the gRPC client.
	// Incremented atomically.
	eventsDropped atomic.Int64

	// batchesSent is the count of WatchResponse batches sent via w.Send().
	// Incremented atomically by RecordSend.
	batchesSent atomic.Int64

	// createdAtNano is the UnixNano timestamp when this WatcherInfo was created.
	// Set once in NewWatcherInfo; immutable after that.
	createdAtNano int64

	// clientAddr is the remote address of the gRPC client that registered this
	// watcher (e.g. "192.0.2.1:54321"). Set once by the gRPC layer immediately
	// after RegisterWithFilter returns; immutable after that.
	clientAddr string

	// patternKey is the WatchRegistry-compatible pattern key string for this watcher.
	// Used by NotifyKeys to match against patterns returned by WatchRegistry.Match().
	// Computed once at creation from key/rangeEnd; immutable after that.
	// Format: exact key string, "prefix:<prefix>", or "range:<encoded>".
	patternKey string

	// --- Send-worker-pool fields (only used when the pool is enabled, i.e.
	// WatchSendWorkers > 0). In the legacy path a per-watch stream() goroutine
	// owns event delivery and these are unused. ---

	// sendQueued dedups shard-queue enqueues: the fan-out sets it (CAS false->true)
	// and pushes the watcher; the worker clears it before draining. A watcher is
	// in its shard queue at most once at a time.
	sendQueued atomic.Bool

	// spilled is true while this watcher is being served by a dedicated spillover
	// goroutine instead of its shared shard worker. A watcher is spilled when a
	// send to it is slow (gRPC flow-control backpressure from a slow client) so
	// it cannot stall its shard-mates; it returns to the shared pool once it
	// catches up. While spilled, the shard worker and enqueue path skip it and
	// the dedicated goroutine drains its channel directly.
	spilled atomic.Bool

	// pendingProgress retains a dequeued marker behind an event batch. Only the
	// delivery owner (shard worker or spill goroutine) may access it. Spillover
	// finishes all owner-state access before publishing spilled=false.
	pendingProgress *watchEvent
	// pending events, wire frames and storage revisions are aligned and owned by
	// the delivery worker (or the legacy stream). They can span several bounded
	// turns while the producer finishes a revision.
	pendingEvents      []*mvccpb.Event
	pendingFrames      [][]byte
	pendingStorage     []int64
	pendingBytes       int64
	fragmentSentEvents int
	fragmentParked     atomic.Bool
	// Set before testing producer completion, so a proof published concurrently
	// with parking cannot be lost. The producer only reads this atomic flag.
	hasPendingRevision atomic.Bool

	// snd is the stream sender the pool worker uses to deliver this watcher's
	// events. Stored atomically because RegisterWithFilter publishes the watcher
	// to its pattern poller (which may fan out and read snd via the send hook)
	// before the gRPC layer sets snd. Nil until set; the send hook skips a
	// watcher whose snd is not yet set, and registration re-enqueues once set.
	snd atomic.Pointer[streamSender]

	// maxDeliveredModRev is the highest ModRevision delivered, used for
	// out-of-order detection across pool pump passes. This is the per-watch send
	// state that lives on the stream() stack in the legacy path.
	maxDeliveredModRev atomic.Int64

	// patternPoller points to the live poller currently serving this watcher.
	// RecordDrain uses it to wake a poller paused by delivery backpressure.
	patternPoller   atomic.Pointer[patternPoller]
	drainGeneration atomic.Uint64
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
	watcher := &WatcherInfo{
		ctx:                   ctx,
		watchID:               watchID,
		cancelCh:              make(chan error, 1),
		cancelFn:              cancel,
		ch:                    make(chan watchEvent, watcherEventChannelBufferSize), // Buffered channel to handle bursts
		eventReadyCh:          make(chan struct{}, 1),
		capacityReadyCh:       make(chan struct{}, 1),
		startRev:              startRev,
		key:                   bytes.Clone(key),
		rangeEnd:              bytes.Clone(rangeEnd),
		prevKv:                prevKv,
		progressNotify:        progressNotify,
		filters:               filters,
		lastDeliveredSequence: 0, // Zero means the revision is complete.
		notifyCh:              make(chan struct{}, 1),
		createdAtNano:         time.Now().UnixNano(),
		patternKey:            computePatternKey(key, rangeEnd),
	}
	watcher.lastDeliveredRevision.Store(startRev - 1)
	return watcher
}

// computePatternKey produces the WatchRegistry-compatible pattern key string
// for a given watcher key/rangeEnd pair. The returned string matches the
// PatternKey values returned by WatchRegistry.Match(), enabling O(1) set
// membership checks in NotifyKeys.
//
// Format:
//   - Exact watch (rangeEnd empty): string(key)
//   - Prefix watch (rangeEnd = key with last byte + 1): "prefix:" + string(key)
//   - Range watch (all other rangeEnd values): "range:" + string(encodeRangePattern(key, rangeEnd))
func computePatternKey(key, rangeEnd []byte) string {
	if len(rangeEnd) == 0 {
		return string(key)
	}

	// Check if this is a prefix watch (rangeEnd = key + 1 in last byte)
	isPrefix := len(key) > 0 &&
		len(rangeEnd) == len(key) &&
		bytes.Equal(rangeEnd[:len(rangeEnd)-1], key[:len(key)-1]) &&
		rangeEnd[len(rangeEnd)-1] == key[len(key)-1]+1

	if isPrefix {
		return "prefix:" + string(key)
	}

	// Range watch
	return "range:" + string(encodeRangePattern(key, rangeEnd))
}

// LastDeliveredRevision returns the highest revision delivered to this watcher.
// Thread-safe using atomic operations.
func (w *WatcherInfo) LastDeliveredRevision() int64 {
	return w.lastDeliveredRevision.Load()
}

// LastDeliveredCursor returns the highest (revision, sequence) pair delivered to
// this watcher. Both values are returned under the same lock to ensure consistency.
func (w *WatcherInfo) LastDeliveredCursor() (int64, int64) {
	w.seqMu.Lock()
	rev := w.lastDeliveredRevision.Load()
	seq := w.lastDeliveredSequence
	w.seqMu.Unlock()
	return rev, seq
}

// SetLastDeliveredRevision advances the complete enqueue cursor, not the
// producer-complete frontier or delivery certificate.
func (w *WatcherInfo) SetLastDeliveredRevision(rev int64) {
	w.SetLastDeliveredCursor(rev, 0)
}

// SetClientAddr records the remote address of the gRPC client that owns this
// watcher. It is called once by the gRPC layer immediately after
// RegisterWithFilter returns, before any concurrent reader can observe the
// watcher, so no synchronisation is required.
func (w *WatcherInfo) SetClientAddr(addr string) {
	w.clientAddr = addr
}

// SetLastDeliveredCursor updates both the revision and sequence cursor.
// The cursor only advances: if the new (rev, seq) pair is not strictly greater
// than the current pair, the call is a no-op.
//
// Atomics synchronize lastDeliveredRevision with lock-free readers.
// The seqMu protects the (revision, sequence) pair for LastDeliveredCursor().
func (w *WatcherInfo) SetLastDeliveredCursor(rev, seq int64) {
	w.seqMu.Lock()
	defer w.seqMu.Unlock()
	curRev := w.lastDeliveredRevision.Load()
	if cursorBefore(curRev, w.lastDeliveredSequence, rev, seq) {
		w.lastDeliveredRevision.Store(rev)
		w.lastDeliveredSequence = seq
	}
}

// StartRevision returns the revision where this watcher began.
func (w *WatcherInfo) StartRevision() int64 {
	return w.startRev
}

// CancelCh returns the channel used to signal cancellation errors to the watcher.
func (w *WatcherInfo) CancelCh() chan error {
	return w.cancelCh
}

// signalCancel queues the first cancellation reason without blocking. Its claim
// persists after consumption. The buffered channel also covers pre-creation replay.
func (w *WatcherInfo) signalCancel(err error) bool {
	w.deliveryMu.Lock()
	defer w.deliveryMu.Unlock()
	return w.signalCancelLocked(err)
}

func (w *WatcherInfo) signalCancelLocked(err error) bool {
	if w.cancelSignaled {
		return false
	}
	w.cancelSignaled = true
	select {
	case w.cancelCh <- err:
	default:
	}
	return true
}

// EventCh returns the channel where events are delivered to this watcher.
func (w *WatcherInfo) EventCh() chan watchEvent {
	return w.ch
}

// Cancel cancels this watcher's context, stopping event delivery.
func (w *WatcherInfo) Cancel() {
	w.deliveryMu.Lock()
	w.cancelFn()
	if w.channelFullSince.Swap(0) != 0 && w.owner != nil {
		w.owner.currentBlocked.Add(-1)
	}
	w.deliveryMu.Unlock()
	if poller := w.patternPoller.Load(); poller != nil {
		poller.signalResume()
	}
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
	return w.replaying.Load()
}

// setReplaying sets or clears the replaying flag.
func (w *WatcherInfo) setReplaying(replaying bool) {
	w.deliveryMu.Lock()
	defer w.deliveryMu.Unlock()
	w.replaying.Store(replaying)
}

// RecordDrain records an external consumer's drain. Production delivery must use
// tryReceive so dequeue and drain publication are atomic with terminal claims.
func (w *WatcherInfo) RecordDrain() {
	w.deliveryMu.Lock()
	w.recordDrainLocked()
	w.deliveryMu.Unlock()
	if poller := w.patternPoller.Load(); poller != nil {
		poller.signalResume()
	}
}

func (w *WatcherInfo) recordDrainLocked() {
	select {
	case w.capacityReadyCh <- struct{}{}:
	default:
	}
	w.lastDrainNano.Store(time.Now().UnixNano())
	w.drainGeneration.Add(1)
	if since := w.channelFullSince.Swap(0); since != 0 {
		if w.owner != nil {
			w.owner.currentBlocked.Add(-1)
		}
		if !w.cancelSignaled && w.ctx.Err() == nil {
			if w.owner != nil {
				w.owner.channelRecovered.Add(1)
			}
			logger.Debug("Watch delivery recovered", "reason", "channel_drained",
				"watchID", w.watchID, "blockedFor", time.Since(time.Unix(0, since)))
		}
	}
}

// tryReceive never waits for an event while holding deliveryMu. A producer may
// refill immediately after the receive, but a stall claim cannot observe that
// refill until the drain's generation and episode reset have been published.
func (w *WatcherInfo) tryReceive() (watchEvent, bool) {
	w.deliveryMu.Lock()
	select {
	case msg, ok := <-w.ch:
		if ok {
			w.recordDrainLocked()
		}
		w.deliveryMu.Unlock()
		if ok {
			if poller := w.patternPoller.Load(); poller != nil {
				poller.signalResume()
			}
		}
		return msg, ok
	default:
		w.deliveryMu.Unlock()
		return watchEvent{}, false
	}
}

func (w *WatcherInfo) signalEventReady() {
	select {
	case w.eventReadyCh <- struct{}{}:
	default:
	}
}

// eventReady rechecks buffered work before sleeping, including the transition
// from pool to spillover. Enqueues racing this check signal eventReadyCh after
// sending, so a consumer cannot sleep with unannounced work in the channel.
func (w *WatcherInfo) eventReady() <-chan struct{} {
	if len(w.ch) > 0 {
		w.signalEventReady()
	}
	return w.eventReadyCh
}

// RecordSend records the wall-clock duration of a single w.Send() call and
// increments the delivered-events counter by n and the batches-sent counter by 1.
// Thread-safe; may be called from any goroutine.
func (w *WatcherInfo) RecordSend(d time.Duration, n int64) {
	w.lastSendNanos.Store(int64(d))
	w.eventsDelivered.Add(n)
	w.batchesSent.Add(1)
}

// IncrDeliveryErrors increments the delivery error counter by 1.
// Thread-safe; called by stream() when w.Send() returns a non-nil error.
func (w *WatcherInfo) IncrDeliveryErrors() {
	w.deliveryErrors.Add(1)
}

// IncrEventsDropped increments the dropped-events counter by 1.
// Thread-safe; called by stream() when eventMatchesWatcher returns false.
func (w *WatcherInfo) IncrEventsDropped() {
	w.eventsDropped.Add(1)
}

// markChannelFull revalidates a full-channel observation against concurrent drains.
func (w *WatcherInfo) markChannelFull(generation uint64) int64 {
	w.deliveryMu.Lock()
	defer w.deliveryMu.Unlock()
	if w.cancelSignaled || w.ctx.Err() != nil || w.isReplaying() ||
		w.drainGeneration.Load() != generation || len(w.ch) < cap(w.ch) {
		return 0
	}
	since := w.channelFullSince.Load()
	if since == 0 {
		since = time.Now().UnixNano()
		w.channelFullSince.Store(since)
		if w.owner != nil {
			w.owner.channelFullEpisodes.Add(1)
			w.owner.currentBlocked.Add(1)
		}
		logger.Debug("Watch delivery blocked", "reason", "channel_full",
			"watchID", w.watchID, "channelLen", len(w.ch), "channelCap", cap(w.ch))
	}
	return since
}

// claimDeliveryStall must not use a timestamp from a recovered/refilled episode.
func (w *WatcherInfo) claimDeliveryStall(since int64, generation uint64) bool {
	w.deliveryMu.Lock()
	defer w.deliveryMu.Unlock()
	if since == 0 || w.channelFullSince.Load() != since ||
		w.drainGeneration.Load() != generation || len(w.ch) < cap(w.ch) ||
		w.ctx.Err() != nil || w.isReplaying() || time.Since(time.Unix(0, since)) < stuckWatcherThreshold {
		return false
	}
	return w.signalCancelLocked(ErrWatchDeliveryStalled)
}

// patternPoller consolidates polling for all watchers on the same pattern key.
// Instead of each watcher independently querying kv_watch_index, a single poller
// goroutine issues one ScanWatchIndex query and fans out the results in-memory
// to all watchers on the pattern. This reduces DB round-trips from N to 1 per
// pattern per poll cycle.
//
// Lifecycle: created when the first watcher registers on a pattern key, destroyed
// when the last watcher on that pattern is unregistered. The pollLoop goroutine
// exits when ctx is cancelled (broadcaster shutdown) or when the poller is empty
// and stopped.
//
// Thread Safety: mu protects the watchers slice. The broadcaster's mu must NOT
// be held when calling methods on patternPoller to avoid lock ordering issues.
type patternPoller struct {
	// patternKey is the WatchRegistry-compatible pattern key string shared by
	// all watchers in this poller (e.g., "prefix:/registry/pods/").
	patternKey string

	// backendPatternType is the backend pattern type (exact, prefix, range).
	backendPatternType backend.WatchPatternType

	// backendPatternKey is the raw byte key used for ScanWatchIndex queries.
	backendPatternKey []byte

	// notifyCh receives coalesced wake signals when a write matches this pattern.
	// Non-blocking sends ensure writers never block.
	notifyCh chan struct{}

	// resumeCh receives coalesced signals when watcher delivery capacity or
	// membership changes.
	resumeCh chan struct{}

	// mu protects watchers, prevKvCount, and closed.
	mu sync.RWMutex

	// watchers is the set of registered watchers on this pattern, keyed by
	// pointer for O(1) add/remove (removal is hot under watch-stream churn, e.g.
	// reconnect storms, when a single pattern may hold thousands of watchers).
	watchers map[*WatcherInfo]struct{}

	// prevKvCount is the number of watchers in this poller with PrevKv enabled.
	// Maintained incrementally so add/remove stay O(1) (no rescan).
	prevKvCount int

	// closed is set true once the poller becomes empty (its pollLoop then exits).
	// A closed poller is never reused; the next registration for the pattern
	// creates a fresh poller in its place. Guarded by mu.
	closed bool
}

// addWatcherIfOpen adds a watcher to this poller unless it has been closed
// (emptied). Returns false if the poller was closed, in which case the caller
// must obtain/create a fresh poller for the pattern. Thread-safe. O(1).
func (p *patternPoller) addWatcherIfOpen(w *WatcherInfo) bool {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return false
	}
	if _, exists := p.watchers[w]; !exists {
		p.watchers[w] = struct{}{}
		w.patternPoller.Store(p)
		if w.prevKv {
			p.prevKvCount++
		}
	}
	p.mu.Unlock()
	p.signalResume()
	return true
}

// isClosed reports whether the poller has been emptied/closed. Thread-safe.
func (p *patternPoller) isClosed() bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.closed
}

// removeWatcher removes a watcher from this poller. Returns true if the poller
// is now empty and should be shut down. Thread-safe.
func (p *patternPoller) removeWatcher(w *WatcherInfo) bool {
	p.mu.Lock()
	if _, exists := p.watchers[w]; exists {
		delete(p.watchers, w)
		w.patternPoller.CompareAndSwap(p, nil)
		if w.prevKv && p.prevKvCount > 0 {
			p.prevKvCount--
		}
	}
	if len(p.watchers) == 0 {
		// Mark closed so a concurrent addWatcherIfOpen fails and the caller
		// creates a fresh poller instead of adding to this one (whose pollLoop
		// is about to exit).
		p.closed = true
		p.mu.Unlock()
		p.signalResume()
		return true
	}
	p.mu.Unlock()
	p.signalResume()
	return false
}

// signalResume wakes a blocked poller without blocking a watch consumer or
// unregister path. The poller recomputes membership and cursors after waking.
func (p *patternPoller) signalResume() {
	if p.resumeCh == nil {
		return
	}
	select {
	case p.resumeCh <- struct{}{}:
	default:
	}
}

func (p *patternPoller) hasWatcher(w *WatcherInfo) bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	_, ok := p.watchers[w]
	return ok
}

// snapshotWatchers returns a snapshot of the current watchers and whether any
// need PrevKv. The caller must not hold p.mu.
func (p *patternPoller) snapshotWatchers() ([]*WatcherInfo, bool) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	snapshot := make([]*WatcherInfo, 0, len(p.watchers))
	for w := range p.watchers {
		snapshot = append(snapshot, w)
	}
	return snapshot, p.prevKvCount > 0
}

// DefaultBroadcaster is the default implementation of the Broadcaster interface.
//
// It monitors a Storer for new events and distributes them to registered watchers.
// Watchers on the same pattern share a single patternPoller goroutine that polls
// kv_watch_index once and fans out results in-memory. This ensures O(1) DB queries
// per unique pattern regardless of watcher count.
//
// Event Ordering: Events are delivered in deterministic order - first by revision,
// then by sequence within each revision. This matches etcd's ordering guarantees.
//
// Historical Events: When a watcher registers with a startRev > 0, a dedicated
// replay goroutine scans kv_events for historical events. After replay completes,
// the watcher joins the live patternPoller for its pattern.
//
// Slow Watchers: During fan-out, a watcher whose channel is full is skipped
// without blocking other watchers on the same pattern. Its cursor is not advanced,
// so the next poll cycle re-fetches from its position.
//
// Progress Notifications: Watchers can opt-in to receive periodic progress
// notifications when caught up and no new events are available.
//
// Thread Safety: All public methods are thread-safe. Internal state is protected
// by mu.
type DefaultBroadcaster struct {
	// watchID is the monotonic counter for generating unique watch IDs.
	// Assigned via atomic increment (no lock) in RegisterWithFilter.
	watchID atomic.Int64

	// watchers maps watch IDs (int64) to their *WatcherInfo. Concurrent,
	// lock-free for the register/lookup hot paths.
	watchers sync.Map

	// patternPollers maps pattern keys to their shared poller. Each poller
	// runs a single goroutine that polls kv_watch_index and fans out results
	// to all watchers on that pattern. Partitioned (sharded) map so registration
	// and the write-path NotifyKeys never serialize on a single global lock.
	// Empty pollers are marked closed (their pollLoop exits) and lazily replaced
	// on the next registration for that pattern; entries are not eagerly deleted.
	patternPollers *partmap.Map[*patternPoller]

	// tailer delivers live events from kv_events; nil means each pattern
	// polls the watch index instead. Set before Open.
	tailer *watchTailer

	// store is the underlying storage backend being monitored for events.
	store Storer

	// wg tracks background goroutines (watcher loops, progress sender, replay goroutines).
	// Used during shutdown to wait for clean exit.
	wg sync.WaitGroup

	// progressInterval is the interval between periodic progress notifications.
	// Defaults to progressNotificationInterval (5s).
	progressInterval time.Duration

	// watcherEventBufSize is the capacity of each watcher's event channel.
	// Defaults to watcherEventChannelBufferSize (2048).
	watcherEventBufSize int

	// watcherPollDuration is how often each watcher's poll loop checks for new events.
	// Defaults to watcherPollInterval (100ms).
	watcherPollDuration time.Duration

	// historicalEventsTimeoutDuration is the context timeout for historical event snapshot acquisition.
	// Defaults to historicalEventsTimeout (5s).
	historicalEventsTimeoutDuration time.Duration

	// replayDeliveryTimeoutDuration bounds replay capacity and final marker waits.
	// Defaults to replayDeliveryTimeout (30s).
	replayDeliveryTimeoutDuration time.Duration

	// replayAdmission fairly bounds concurrent replay pages, including their
	// retained events during publication. Defaults to 4; settle, finalization,
	// and channel-capacity waits hold no slot.
	replayAdmission *replayAdmission

	// pollSem limits the number of concurrent pollEvents goroutines that may
	// acquire a live-poll connection. This is a belt-and-suspenders measure:
	// targeted NotifyKeys reduces the number of woken watchers, and pollSem
	// caps the concurrency of those that do wake up.
	// Capacity defaults to defaultMaxPollConcurrency (16).
	pollSem chan struct{}

	// lastNotifiedRev is the SafeRevision at the time of the most recent
	// NotifyKeys call. watermarkSubscriber checks this to skip redundant
	// broadcast Notify() calls for local writes that were already handled
	// by targeted notification. Accessed atomically.
	lastNotifiedRev atomic.Int64

	// watchIndexScanLimit is the maximum number of entries returned per
	// ScanWatchIndex call during live polling, and the maximum number of
	// events scanned per page during historical replay. This limits memory
	// usage by paginating large result sets across multiple poll/replay cycles.
	// Defaults to backend.DefaultWatchIndexScanLimit (5000).
	watchIndexScanLimit int

	// blockedPollRecoveryDuration bounds how long a backpressured pattern waits
	// without a channel-drain or membership signal before probing again.
	blockedPollRecoveryDuration time.Duration

	// ctx is the broadcaster's main context
	ctx context.Context

	// cancelFn cancels the broadcaster's context, stopping all goroutines.
	cancelFn context.CancelFunc

	// sendReadyHook, when non-nil, is invoked during fan-out after events are
	// queued onto a watcher's channel, signalling that the watcher has pending
	// events to deliver. It is wired by the Server to its shared send-worker
	// pool (bounding delivery wakeups to the worker count instead of the watcher
	// count). Nil (default) keeps the legacy per-watch stream() delivery path,
	// where each watcher's own goroutine drains its channel.
	sendReadyHook func(*WatcherInfo)

	// replayErrors and replayDeliveryTimeouts are disjoint broadcaster-lifetime
	// counters. Context cancellation and shutdown do not increment either.
	replayErrors           atomic.Int64
	replayDeliveryTimeouts atomic.Int64
	// deliveryStalls counts winning live-stall claims, once per watch.
	deliveryStalls      atomic.Int64
	channelFullEpisodes atomic.Int64
	channelRecovered    atomic.Int64
	currentBlocked      atomic.Int64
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
		patternPollers:                  partmap.NewMap[*patternPoller](patternPollerPartitions),
		progressInterval:                progressNotificationInterval,
		watcherEventBufSize:             watcherEventChannelBufferSize,
		watcherPollDuration:             watcherPollInterval,
		historicalEventsTimeoutDuration: historicalEventsTimeout,
		replayDeliveryTimeoutDuration:   replayDeliveryTimeout,
		replayAdmission:                 newReplayAdmission(defaultMaxReplayConcurrency),
		pollSem:                         make(chan struct{}, defaultMaxPollConcurrency),
		watchIndexScanLimit:             backend.DefaultWatchIndexScanLimit,
		blockedPollRecoveryDuration:     5 * time.Second,
	}
	return b
}

func (b *DefaultBroadcaster) Open(ctx context.Context) error {
	ctx, b.cancelFn = context.WithCancel(ctx)
	b.ctx = ctx

	// Start watermark subscriber using the WatermarkSubscriber interface.
	// This goroutine receives watermark updates and notifies per-watcher loops.
	if ws, ok := b.store.(WatermarkSubscriber); ok {
		if ch := ws.SubscribeWatermark(); ch != nil {
			b.wg.Go(func() {
				b.watermarkSubscriber(ctx, ws, ch)
			})
		}
	}

	// Start periodic progress notification sender
	b.wg.Go(func() {
		b.sendPeriodicProgress(ctx)
	})

	if b.tailer != nil {
		b.wg.Go(func() {
			b.tailer.run(ctx)
		})
	}

	return nil
}

// useWatchTailer makes live delivery read kv_events through one tailer
// instead of polling the watch index per pattern. It must be called before
// Open.
func (b *DefaultBroadcaster) useWatchTailer() {
	b.tailer = newWatchTailer(b)
}

// goLive hands a watcher that is caught up to its cursor to live delivery.
func (b *DefaultBroadcaster) goLive(w *WatcherInfo) {
	if b.tailer != nil {
		b.tailer.join(w)
		return
	}
	w.setReplaying(false)
	b.addToPatternPoller(w)
}

func (b *DefaultBroadcaster) RegisterWithFilter(startRev int64, key []byte, rangeEnd []byte, prevKv bool, progressNotify bool, filters []mvccpb.Event_EventType) int64 {
	return b.RegisterWithFilterFenced(startRev, 0, key, rangeEnd, prevKv, progressNotify, filters)
}

// fencedWatchRegistrar is implemented by broadcasters that can deliver a new
// pattern's pre-registration writes from history.
type fencedWatchRegistrar interface {
	RegisterWithFilterFenced(startRev, fence int64, key []byte, rangeEnd []byte, prevKv bool, progressNotify bool, filters []mvccpb.Event_EventType) int64
}

var _ fencedWatchRegistrar = (*DefaultBroadcaster)(nil)

// RegisterWithFilterFenced registers a watcher whose pattern was just
// registered. A write that matched patterns before every instance installed
// this one has no watch index row for it, and may become visible at any
// revision through fence (allocated after every instance acknowledged the
// pattern). The watcher therefore reads history through at least fence
// before polling the index, even when it starts at the current revision.
//
// The tailer has no index to fill, so there fence means the current revision
// instead: a watch starting at the current revision starts after the fence,
// and nothing at or below it is owed.
func (b *DefaultBroadcaster) RegisterWithFilterFenced(startRev, fence int64, key []byte, rangeEnd []byte, prevKv bool, progressNotify bool, filters []mvccpb.Event_EventType) int64 {
	r0 := b.store.SafeRevision()
	if b.tailer != nil {
		if startRev == 0 {
			r0 = max(r0, fence)
		}
		fence = 0
	}
	needsReplay := startRev > 0
	if startRev == 0 {
		startRev = r0 + 1
	}
	needsReplay = needsReplay || fence >= startRev
	// Pre-allocate watcher outside the lock — pure constructor, no shared state.
	// watchID is assigned below under the lock before the struct becomes visible.
	watcherInfo := NewWatcherInfo(0, startRev, key, rangeEnd, prevKv, progressNotify, filters)
	watcherInfo.owner = b
	watcherInfo.createdRevision = r0
	watcherInfo.producerComplete = max(0, min(r0, startRev-1))
	watcherInfo.replayThrough = fence

	// Override the default channel buffer size with the broadcaster's configured value.
	// watcherEventBufSize is immutable after construction, safe to read without lock.
	if b.watcherEventBufSize > 0 && b.watcherEventBufSize != watcherEventChannelBufferSize {
		watcherInfo.ch = make(chan watchEvent, b.watcherEventBufSize)
	}

	// Mark replaying before inserting into the map so concurrent readers
	// (e.g., pollLoop) never observe the watcher in a live state prematurely.
	// A tailer joiner stays replaying until it is a member, so no progress
	// notification takes channel capacity its gap read was sized for.
	if needsReplay || b.tailer != nil {
		watcherInfo.setReplaying(true)
	}

	// Assign ID (atomic) and wire up the watcher — no global lock.
	id := b.watchID.Add(1)
	watcherInfo.watchID = id

	if needsReplay {
		b.wg.Add(1)
	} else {
		// No historical replay needed — go live from the current revision.
		b.goLive(watcherInfo)
	}
	// Publish the watcher last, after it is fully wired, so lookups never see a
	// half-constructed watcher.
	b.watchers.Store(id, watcherInfo)

	// Spawn replay goroutine outside the lock — wg.Add(1) already done.
	if needsReplay {
		go b.replayHistoricalEvents(b.ctx, watcherInfo)
	}

	// Logging and store reads are lock-free (atomic reads).
	logger.Info("Watcher registered",
		"watchID", id,
		"startRev", startRev,
		"key", string(key),
		"rangeEnd", string(rangeEnd),
		"prevKv", prevKv,
		"progressNotify", progressNotify,
		"filters", len(filters),
		"safeRevision", b.store.SafeRevision(),
		"maxCommittedRevision", b.store.Revision(),
		"needsReplay", needsReplay,
	)

	return id
}

func (b *DefaultBroadcaster) Get(watchID int64) *WatcherInfo {
	v, ok := b.watchers.Load(watchID)
	if !ok {
		return nil
	}
	return v.(*WatcherInfo)
}

// watcherCount returns the number of registered watchers. O(n); for tests and
// diagnostics, not the hot path.
func (b *DefaultBroadcaster) watcherCount() int {
	n := 0
	b.watchers.Range(func(_, _ any) bool {
		n++
		return true
	})
	return n
}

// ReplayStats returns a point-in-time snapshot of broadcaster-lifetime replay metrics.
func (b *DefaultBroadcaster) ReplayStats() ReplayStats {
	return ReplayStats{
		ReplayErrors:           b.replayErrors.Load(),
		ReplayDeliveryTimeouts: b.replayDeliveryTimeouts.Load(),
	}
}

// WatchDeliveryStats returns lifetime counters and the current blocked gauge.
func (b *DefaultBroadcaster) WatchDeliveryStats() WatchDeliveryStats {
	return WatchDeliveryStats{
		ChannelFullEpisodes: b.channelFullEpisodes.Load(),
		ChannelRecovered:    b.channelRecovered.Load(),
		CurrentBlocked:      b.currentBlocked.Load(),
		DeliveryStalls:      b.deliveryStalls.Load(),
	}
}

// WatcherHealthStats returns a point-in-time health snapshot for all registered watchers.
// Reads only atomic fields and len(ch) — no locks beyond the existing RLock for map iteration.
func (b *DefaultBroadcaster) WatcherHealthStats() []WatcherHealthSnap {
	now := time.Now()
	nowNano := now.UnixNano()
	safeRev := b.store.SafeRevision()

	var snaps []WatcherHealthSnap
	b.watchers.Range(func(_, v any) bool {
		w := v.(*WatcherInfo)
		lastDrain := w.lastDrainNano.Load()
		var lastDrainAgo time.Duration
		if lastDrain > 0 {
			lastDrainAgo = time.Duration(nowNano - lastDrain)
		}

		channelFullSince := w.channelFullSince.Load()
		var channelFullFor time.Duration
		if channelFullSince > 0 {
			channelFullFor = time.Duration(nowNano - channelFullSince)
		}

		chLen := len(w.ch)
		chCap := cap(w.ch)
		var chUtil float64
		if chCap > 0 {
			chUtil = float64(chLen) / float64(chCap) * 100
		}

		lastDelivered := w.LastDeliveredRevision()
		lag := max(safeRev-lastDelivered, 0)

		batchesSent := w.batchesSent.Load()
		eventsDelivered := w.eventsDelivered.Load()
		var avgBatchSize float64
		if batchesSent > 0 {
			avgBatchSize = float64(eventsDelivered) / float64(batchesSent)
		}

		var createdAt string
		if w.createdAtNano > 0 {
			createdAt = time.Unix(0, w.createdAtNano).UTC().Format(time.RFC3339)
		}

		snaps = append(snaps, WatcherHealthSnap{
			WatchID:               w.watchID,
			Key:                   string(w.key),
			RangeEnd:              string(w.rangeEnd),
			StartRevision:         w.startRev,
			ChannelLen:            chLen,
			ChannelCap:            chCap,
			ChannelUtilization:    chUtil,
			EventsDelivered:       eventsDelivered,
			DeliveryErrors:        w.deliveryErrors.Load(),
			EventsDropped:         w.eventsDropped.Load(),
			BatchesSent:           batchesSent,
			AvgBatchSize:          avgBatchSize,
			ClientAddr:            w.clientAddr,
			CreatedAt:             createdAt,
			Lag:                   lag,
			LastDrainAgo:          lastDrainAgo,
			LastSendDuration:      time.Duration(w.lastSendNanos.Load()),
			LastDeliveredRevision: lastDelivered,
			Replaying:             w.isReplaying(),
			ChannelFullFor:        channelFullFor,
		})
		return true
	})

	return snaps
}

// MinActiveRevision retains the legacy enqueue-cursor API. It is not a delivery
// certificate. Compaction integrations should use MinActiveCompactionBound,
// whose presence result distinguishes an active zero bound from absence.
func (b *DefaultBroadcaster) MinActiveRevision() int64 {
	var minRev int64
	first := true
	b.watchers.Range(func(_, v any) bool {
		rev := v.(*WatcherInfo).LastDeliveredRevision()
		if first || rev < minRev {
			minRev = rev
			first = false
		}
		return true
	})
	if first {
		return 0 // no watchers
	}
	return minRev
}

// Cancel sends cancellation errors to all watchers with start revision <= rev.
//
// This is typically called during compaction to notify watchers that their
// historical data has been compacted and they need to re-establish their watch.
//
// Watchers receive an ErrGRPCWatchCanceled error on their cancel channel.
// Non-blocking: a previously signaled terminal reason is never replaced.
//
// Parameters:
//   - rev: All watchers with startRev <= rev will receive cancellation
func (b *DefaultBroadcaster) Cancel(rev int64) {
	// sync.Map.Range is safe for concurrent iteration + modification, so no lock
	// is needed (previously a full Lock guarded map iteration vs Unregister).
	b.watchers.Range(func(key, v any) bool {
		id := key.(int64)
		watcher := v.(*WatcherInfo)
		if logger.IsDebug() {
			logger.Debug("DefaultBroadcaster canceling watcher", "watchID", id, "startRev", watcher.StartRevision(), "cancelRev", rev)
		}
		if watcher.StartRevision() <= rev {
			watcher.signalCancel(etcderrors.ErrGRPCWatchCanceled)
		}
		return true
	})
}

func (b *DefaultBroadcaster) Unregister(id int64) {
	// LoadAndDelete atomically removes the watcher; removeFromPatternPoller uses
	// the poller's own lock. wi.Cancel() is called outside to avoid holding any
	// lock during a potentially blocking operation.
	v, ok := b.watchers.LoadAndDelete(id)
	if ok {
		wi := v.(*WatcherInfo)
		if b.tailer != nil {
			b.tailer.remove(wi)
		} else {
			b.removeFromPatternPoller(wi)
		}
		wi.Cancel()
	}
}

// addToPatternPoller adds a watcher to the poller for its pattern, creating (or
// replacing a closed) poller as needed. Lock-free on the common path: an
// existing open poller is fetched with a shard RLock; only creation/replacement
// takes a shard write lock. No global lock is held, so the write-path
// NotifyKeys never serializes behind registration.
func (b *DefaultBroadcaster) addToPatternPoller(w *WatcherInfo) {
	for {
		poller := b.getOrCreatePoller(w)
		if poller.addWatcherIfOpen(w) {
			return
		}
		// The poller was closed (emptied) between fetch and add; loop to create
		// a fresh one. getOrCreatePoller replaces closed pollers.
	}
}

// getOrCreatePoller returns an open poller for the watcher's pattern, creating
// one (or replacing a closed one) if necessary.
func (b *DefaultBroadcaster) getOrCreatePoller(w *WatcherInfo) *patternPoller {
	key := w.patternKey
	if poller, ok := b.patternPollers.Get(key); ok && poller != nil && !poller.isClosed() {
		return poller
	}
	// Create or replace under the shard write lock (rare: once per pattern).
	_ = b.patternPollers.Mutate(key, func(cur *patternPoller) (*patternPoller, error) {
		if cur != nil && !cur.isClosed() {
			return cur, nil // another goroutine created it first
		}
		backendPatternType, backendPatternKey := b.getWatchPatternInfo(w)
		np := &patternPoller{
			patternKey:         key,
			backendPatternType: backendPatternType,
			backendPatternKey:  backendPatternKey,
			notifyCh:           make(chan struct{}, 1),
			resumeCh:           make(chan struct{}, 1),
			watchers:           make(map[*WatcherInfo]struct{}),
		}
		pollCtx := b.ctx
		b.wg.Go(func() {
			b.pollLoop(pollCtx, np)
		})
		return np, nil
	})
	poller, _ := b.patternPollers.Get(key)
	return poller
}

// removeFromPatternPoller removes a watcher from its patternPoller. If the poller
// becomes empty it is marked closed (its pollLoop exits on the next iteration);
// the map entry is left in place and lazily replaced on the next registration
// for the same pattern (patterns are bounded, so lingering closed entries are
// negligible). No global lock.
func (b *DefaultBroadcaster) removeFromPatternPoller(w *WatcherInfo) {
	if poller, ok := b.patternPollers.Get(w.patternKey); ok && poller != nil {
		poller.removeWatcher(w)
	}
}

// pollLoop is the per-pattern live polling loop. It runs as a single goroutine
// per unique pattern key and polls kv_watch_index for new events via
// ScanWatchIndex, then fans out results to all watchers on the pattern.
//
// Multiple watchers on the same pattern share one DB query per poll cycle.
// Each watcher maintains its own cursor and channel; a slow watcher is skipped
// during fan-out without blocking others.
//
// Shutdown paths:
//   - ctx.Done(): broadcaster is shutting down
//   - poller has no watchers: exits after current poll cycle
func (b *DefaultBroadcaster) pollLoop(ctx context.Context, p *patternPoller) {
	ticker := time.NewTicker(b.watcherPollDuration)
	defer ticker.Stop()

	var blocked []blockedWatcher
	for {
		// Check if poller is empty (all watchers removed).
		watchers, _ := p.snapshotWatchers()
		if len(watchers) == 0 {
			if p.isClosed() {
				return
			}
			select {
			case <-ctx.Done():
				return
			case <-p.resumeCh:
				continue
			}
		}

		if len(blocked) > 0 {
			if !b.waitForBlockedPoller(ctx, p, blocked) {
				return
			}
			blocked = nil
		} else {
			select {
			case <-ctx.Done():
				return
			case <-p.notifyCh:
				// Notification-driven wake: a write matched this pattern.
			case <-ticker.C:
				// Timer-driven fallback.
			}
		}

		// Drain coalesced write notifications before polling. Notifications stay
		// queued while blocked and therefore cannot trigger duplicate scans.
		for {
			select {
			case <-p.notifyCh:
			default:
				goto poll
			}
		}

	poll:
		// Poll repeatedly while the watch index has more entries.
		for {
			select {
			case b.pollSem <- struct{}{}:
			case <-ctx.Done():
				return
			}

			result, err := b.pollEventsForPattern(ctx, p)
			<-b.pollSem

			if err != nil {
				if ctx.Err() != nil {
					return
				}
				logger.Warn("Pattern poller poll error",
					"patternKey", p.patternKey,
					"error", err)
				break
			}
			if len(result.blocked) > 0 {
				blocked = result.blocked
				break
			}
			if !result.hasMore || !result.minCursorAdvanced {
				break
			}
			// Check for cancellation between re-polls.
			select {
			case <-ctx.Done():
				return
			default:
			}
		}
	}
}

// pollEventsForPattern polls kv_watch_index for a pattern and fans out results
// to all watchers on the pattern. Uses the minimum cursor across all watchers
// as the scan start point. Each watcher's cursor is advanced independently
// based on what it consumes.
type patternPollResult struct {
	hasMore           bool
	minCursorAdvanced bool
	blocked           []blockedWatcher
}

type blockedWatcher struct {
	watcher         *WatcherInfo
	drainGeneration uint64
}

func (b *DefaultBroadcaster) waitForBlockedPoller(ctx context.Context, p *patternPoller, blocked []blockedWatcher) bool {
	recovery := time.NewTimer(b.blockedPollRecoveryDuration)
	defer recovery.Stop()

	for {
		for _, state := range blocked {
			if !p.hasWatcher(state.watcher) || state.watcher.ctx.Err() != nil ||
				state.watcher.drainGeneration.Load() != state.drainGeneration {
				return true
			}
		}

		select {
		case <-ctx.Done():
			return false
		case <-p.resumeCh:
			// Recheck the blocked watchers. Signals from unrelated watchers are
			// ignored without allowing another identical database scan.
		case <-recovery.C:
			return true
		}
	}
}

func (b *DefaultBroadcaster) pollEventsForPattern(ctx context.Context, p *patternPoller) (patternPollResult, error) {
	safeRev := b.store.SafeRevision()

	// Snapshot current watchers and prevKv need.
	watchers, anyNeedsPrevKv := p.snapshotWatchers()
	if len(watchers) == 0 {
		return patternPollResult{}, nil
	}

	// Compute minimum cursor across all live watchers.
	minRev, minSeq := minWatcherCursor(watchers)
	if minRev == math.MaxInt64 {
		return patternPollResult{}, nil // all watchers cancelled
	}

	// The marker is inclusive: cancel only if the next needed revision is below
	// it, not when a complete cursor is immediately before the retained boundary.
	compactedRev := b.store.CompactedRevision()
	if compactedRev > 0 && minRev < compactedRev {
		// Cancel affected watchers
		for _, w := range watchers {
			lastRev, lastSeq := w.LastDeliveredCursor()
			if lastRev < w.startRev-1 {
				lastRev = w.startRev - 1
				lastSeq = 0
			}
			if cursorBefore(lastRev, lastSeq, compactedRev-1, 0) {
				logger.WarnContext(ctx, "Watcher cursor behind compacted revision, cancelling",
					"watchID", w.WatchID(), "lastDeliveredRevision", lastRev,
					"compactedRevision", compactedRev)
				w.signalCancel(etcderrors.ErrGRPCCompacted)
			}
		}
		// Recompute minRev from remaining watchers
		minRev, minSeq = minWatcherCursor(watchers)
		if minRev == math.MaxInt64 {
			return patternPollResult{}, nil
		}
	}

	for _, w := range watchers {
		// The prefix below a future start is excluded by the watch contract.
		w.advanceProducerComplete(min(safeRev, w.startRev-1))
	}
	if safeRev < minRev || (safeRev == minRev && minSeq == 0) {
		return patternPollResult{}, nil // nothing new
	}

	// Acquire snapshot from watch pool.
	snapCtx, cancel := context.WithTimeout(ctx, pollEventsSnapshotTimeout)
	snap, err := b.store.WatchSnapshot(snapCtx)
	cancel()
	if err != nil {
		return patternPollResult{}, err
	}

	// Compute the cursor for ScanWatchIndex.
	var minRevision, minSequence int64
	if minSeq > 0 {
		minRevision = minRev
		minSequence = minSeq
	} else {
		minRevision = minRev + 1
		minSequence = 0
	}

	// Query watch index with LIMIT.
	backendSnap := snap.snapshot
	if backendSnap == nil {
		snap.Close()
		return patternPollResult{}, errors.New("watch snapshot backend is nil")
	}
	iter, err := backendSnap.ScanWatchIndex(ctx, p.backendPatternType, p.backendPatternKey,
		minRevision, safeRev, minSequence, b.watchIndexScanLimit)
	if err != nil {
		snap.Close()
		return patternPollResult{}, fmt.Errorf("failed to scan watch index: %w", err)
	}

	// Phase 1: Collect entries from iterator.
	var entries []*backend.WatchIndexEntry
	var lastEntryRev, lastEntrySeq int64
	entriesScanned := 0
	for {
		if err := iter.Next(); err != nil {
			iter.Close()
			snap.Close()
			return patternPollResult{}, fmt.Errorf("failed to iterate watch index: %w", err)
		}
		if !iter.Valid() {
			break
		}
		entry := iter.Entry()
		entriesScanned++
		lastEntryRev = entry.Revision
		lastEntrySeq = entry.Sequence
		entries = append(entries, entry)
	}
	iter.Close()

	// Phase 2: Batch-fetch PrevKv if any watcher needs it.
	var prevKvMap map[int64]*backend.Event
	if anyNeedsPrevKv && len(entries) > 0 {
		prevKvMap = b.batchFetchPrevKvEvents(ctx, snap, entries)
	}
	defer func() {
		seen := make(map[*backend.Event]struct{}, len(prevKvMap))
		for _, event := range prevKvMap {
			if event == nil {
				continue
			}
			if _, returned := seen[event]; returned {
				continue
			}
			seen[event] = struct{}{}
			returnBackendEvent(event)
		}
	}()

	// Build events paired with their watch-index cursor coordinates.
	//
	// framedNoPrev / framedPrev memoize the fully-framed wire bytes (one
	// repeated-Events entry, tag 0x5a) for the two possible per-watcher shapes
	// of this event: PrevKv excluded vs included. Both shapes are DELETE-zeroed
	// when applicable. They are built lazily during fan-out (only the variants
	// actually needed by some watcher are produced) and shared read-only across
	// every watcher with the matching shape. A nil entry means "not built yet".
	type indexedEvent struct {
		event        *mvccpb.Event
		revision     int64 // from WatchIndexEntry.Revision
		sequence     int64 // from WatchIndexEntry.Sequence
		framedNoPrev []byte
		framedPrev   []byte
	}
	events := make([]indexedEvent, 0, len(entries))
	for _, entry := range entries {
		event := b.buildEventFromWatchIndexEntry(ctx, snap, entry, prevKvMap)
		if event != nil {
			events = append(events, indexedEvent{
				event:    event,
				revision: entry.Revision,
				sequence: entry.Sequence,
			})
		}
	}

	// Release snapshot before fan-out delivery.
	snap.Close()

	hitLimit := entriesScanned >= b.watchIndexScanLimit

	if logger.IsDebug() {
		logger.DebugContext(ctx, "pollEventsForPattern scan complete",
			"patternKey", p.patternKey,
			"safeRev", safeRev,
			"minRev", minRev,
			"minSeq", minSeq,
			"entriesScanned", entriesScanned,
			"eventsBuilt", len(events),
			"watcherCount", len(watchers),
		)
	}

	// Fan out events to each watcher independently.
	var fullWatchers []blockedWatcher
	for _, w := range watchers {
		if w.ctx.Err() != nil {
			continue
		}

		wLastRev, wLastSeq := w.LastDeliveredCursor()
		if wLastRev < w.startRev-1 {
			wLastRev = w.startRev - 1
			wLastSeq = 0
		}

		delivered := 0
		channelFull := false
		for i := range events {
			ie := &events[i]

			// Skip events below this watcher's cursor.
			if ie.revision < wLastRev || (ie.revision == wLastRev && (wLastSeq == 0 || ie.sequence <= wLastSeq)) {
				continue
			}

			// Apply per-watcher filters.
			if !b.eventMatchesWatcher(ie.event, w) {
				continue
			}

			eventToSend := ie.event
			if !w.prevKv && ie.event.PrevKv != nil {
				// Construct a new Event without PrevKv to avoid mutating the shared event.
				eventToSend = &mvccpb.Event{
					Type: ie.event.Type,
					Kv:   ie.event.Kv,
				}
			}

			// Resolve the shared, pre-marshalled wire bytes for this event in
			// this watcher's shape, building the variant on first use. Sharing
			// these frames across watchers is what removes the per-watcher proto
			// marshal from the hot path. A build error leaves framed nil, which
			// makes the send path fall back to per-watcher marshalling.
			var framed []byte
			if w.prevKv {
				if ie.framedPrev == nil {
					ie.framedPrev = buildFramedEventVariant(ie.event, true)
				}
				framed = ie.framedPrev
			} else {
				if ie.framedNoPrev == nil {
					ie.framedNoPrev = buildFramedEventVariant(ie.event, false)
				}
				framed = ie.framedNoPrev
			}

			drainGeneration := w.drainGeneration.Load()
			if w.tryPublish(watchEvent{event: eventToSend, framed: framed, storageRevision: ie.revision}) {
				// Advance cursor per-event so partial delivery is resumable.
				w.SetLastDeliveredCursor(ie.revision, ie.sequence)
				delivered++
			} else {
				// Channel full — stop delivering to this watcher.
				// Cursor already reflects the last successfully delivered event,
				// so the next poll re-fetches from the correct position.
				w.markChannelFull(drainGeneration)
				channelFull = true
				fullWatchers = append(fullWatchers, blockedWatcher{
					watcher:         w,
					drainGeneration: drainGeneration,
				})
			}
			if channelFull {
				break
			}
		}

		// Advance cursor past the scanned range when all events were delivered.
		if !channelFull {
			if !hitLimit {
				w.SetLastDeliveredCursor(safeRev, 0)
				w.advanceProducerComplete(safeRev)
			} else {
				w.SetLastDeliveredCursor(lastEntryRev, lastEntrySeq)
				w.advanceProducerComplete(lastEntryRev - 1)
			}
		}

		// Signal the shared send-worker pool (if enabled) that this watcher has
		// pending events. In the legacy path sendReadyHook is nil and the
		// watcher's own stream() goroutine drains its channel instead.
		if delivered > 0 {
			w.signalEventReady()
			if b.sendReadyHook != nil {
				b.sendReadyHook(w)
			}
		}
	}

	afterRev, afterSeq := minimumWatcherCursor(p.snapshotWatchers())
	advanced := cursorBefore(minRev, minSeq, afterRev, afterSeq)
	blockedMinimum := fullWatchers[:0]
	for _, state := range fullWatchers {
		rev, seq := state.watcher.LastDeliveredCursor()
		if rev == afterRev && seq == afterSeq {
			blockedMinimum = append(blockedMinimum, state)
		}
	}
	return patternPollResult{
		hasMore:           hitLimit,
		minCursorAdvanced: advanced,
		blocked:           blockedMinimum,
	}, nil
}

func minimumWatcherCursor(watchers []*WatcherInfo, _ bool) (int64, int64) {
	minRev := int64(math.MaxInt64)
	var minSeq int64
	for _, w := range watchers {
		if w.ctx.Err() != nil {
			continue
		}
		rev, seq := w.LastDeliveredCursor()
		if rev < w.startRev-1 {
			rev = w.startRev - 1
			seq = 0
		}
		if cursorBefore(rev, seq, minRev, minSeq) {
			minRev, minSeq = rev, seq
		}
	}
	return minRev, minSeq
}

// buildFramedEventVariant marshals a single event into one fully-framed
// repeated-Events entry (proto field 11: tag 0x5a + length + Event payload) in
// the exact shape a watcher would deliver it: PrevKv included only when
// includePrevKv is true, and DELETE events zeroed (Value/CreateRevision/Version
// cleared) to match processWatchEvent. The returned bytes are byte-identical to
// the Events section that etcdserverpb.(*WatchResponse).Marshal would produce
// for this event, so they can be shared, read-only, across every watcher with
// the same shape.
//
// The source event and its Kv are never mutated: a value copy of the event is
// taken, and the Kv is shallow-copied before any zeroing so the shared
// KeyValue backing src is left intact for other watchers and the fallback path.
// On marshal error it returns nil, which signals the send path to fall back to
// per-watcher marshalling.
func buildFramedEventVariant(src *mvccpb.Event, includePrevKv bool) []byte {
	ev := &mvccpb.Event{
		Type: src.Type,
		Kv:   src.Kv,
	}
	if includePrevKv {
		ev.PrevKv = src.PrevKv
	}
	if ev.Type == mvccpb.DELETE && ev.Kv != nil {
		ev.Kv = &mvccpb.KeyValue{
			Key:         ev.Kv.Key,
			Lease:       ev.Kv.Lease,
			ModRevision: ev.Kv.ModRevision,
		}
	}
	framed, err := appendEventFrame(nil, ev)
	if err != nil {
		return nil
	}
	return framed
}

// waitForSafeRevision retains no replay admission resources and waits for a fixed
// committed target. Either owner cancels the wait; watermark lag has no deadline.
func (b *DefaultBroadcaster) waitForSafeRevision(ctx context.Context, w *WatcherInfo, targetRev int64) error {
	if err := replayContextError(ctx, w.ctx); err != nil {
		return err
	}
	if b.store.SafeRevision() >= targetRev {
		return replayContextError(ctx, w.ctx)
	}

	// Subscribe to watermark updates for efficient notification.
	var subCh chan int64
	if ws, ok := b.store.(WatermarkSubscriber); ok {
		subCh = ws.SubscribeWatermark()
		if subCh != nil {
			defer ws.UnsubscribeWatermark(subCh)
		}
	}

	// Always poll: the safe revision can advance silently, even on stores with
	// WaitForRevision. Notifications are only a prompt to recheck authoritative state.
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		if err := replayContextError(ctx, w.ctx); err != nil {
			return err
		}
		if b.store.SafeRevision() >= targetRev {
			return replayContextError(ctx, w.ctx)
		}
		select {
		case <-ctx.Done():
			return replayContextError(ctx, w.ctx)
		case <-w.ctx.Done():
			return replayContextError(ctx, w.ctx)
		case _, open := <-subCh:
			if !open {
				subCh = nil // Keep the original handle in the deferred unsubscribe.
			}
		case <-ticker.C:
		}
	}
}

// replayHistoricalEvents sends events from kv_events table for a watcher with startRev > 0.
// This handles the case where events were written before the watch pattern was registered.
// Events are scanned from startRev to SafeRevision() and delivered to the watcher.
// The watcher is marked as replaying and excluded from the live poll loop until done.
//
// On follower instances, SafeRevision (the watermark) is updated asynchronously via pg_notify
// and may lag behind the actual committed revisions. Replay scans fixed-watermark
// passes and briefly settles between passes; future-only watches go live directly.
func (b *DefaultBroadcaster) replayHistoricalEvents(ctx context.Context, w *WatcherInfo) {
	defer b.wg.Done()
	replaySucceeded := false
	defer func() {
		live := false
		defer func() {
			if !live {
				w.setReplaying(false)
			}
		}()
		// Spawn a live watcherLoop for this watcher now that replay is complete,
		// but only if neither the broadcaster nor the watcher has been cancelled.
		if replaySucceeded && w.ctx.Err() == nil && ctx.Err() == nil {
			// Inject a progress notification immediately after replay completes.
			// kube-apiserver (v1.33+) requires a bookmark event to mark the end
			// of the initial events stream. Without this, the cacher logs
			// "event bookmark expired" errors on high-churn prefixes like /leases.
			// The event is queued behind any buffered replay events, ensuring
			// in-order delivery when stream() drains the channel.
			if w.ProgressNotify() {
				if err := b.publishReplay(ctx, w, progressEvent()); err != nil {
					if ctx.Err() == nil && w.ctx.Err() == nil {
						b.replayDeliveryTimeouts.Add(1)
						w.signalCancel(etcderrors.ErrGRPCWatchCanceled)
					}
					return
				}
			}

			// Go live now that replay is done.
			live = true
			b.goLive(w)
		}
	}()

	if err := b.sendHistoricalEvents(ctx, w); err != nil {
		// Only suppress shutdown caused by an owning context. Snapshot/page/scan
		// APIs may return standalone context errors while both contexts are live;
		// those are real replay failures and must cancel the watcher.
		if ctx.Err() != nil || w.ctx.Err() != nil {
			return
		}
		if errors.Is(err, errReplayDeliveryTimeout) {
			b.replayDeliveryTimeouts.Add(1)
		} else {
			b.replayErrors.Add(1)
		}
		logger.Warn("Failed to send historical events",
			"watchID", w.WatchID(),
			"error", err)
		w.signalCancel(etcderrors.ErrGRPCWatchCanceled)
		return
	}
	replaySucceeded = true
}

// sendHistoricalEvents sends events from kv_events table for watchers with startRev > 0.
// This handles the case where events were written before the watch pattern was registered.
// Events are scanned from startRev to SafeRevision() and delivered to the watcher.
//
// On follower instances, SafeRevision (the watermark) is updated asynchronously via pg_notify
// and may lag behind the actual committed revisions. Each pass retains its captured
// upper bound; admission of every page samples the watermark after subscribing.
func (b *DefaultBroadcaster) sendHistoricalEvents(ctx context.Context, w *WatcherInfo) error {
	pageFrom := w.startRev
	var safeRev, cursorEventID int64
	newPass, newerObserved := true, false
	const settleWait = 200 * time.Millisecond
	for {
		page, subCh, err := b.admitReplayPage(ctx, w, pageFrom, safeRev, cursorEventID, newPass)
		if err != nil {
			return err
		}
		if page.pendingTarget > 0 {
			if err := b.waitForSafeRevision(ctx, w, page.pendingTarget); err != nil {
				return fmt.Errorf("failed to wait for historical revision %d: %w", page.pendingTarget, err)
			}
			continue
		}
		safeRev = page.high
		if page.future {
			return nil
		}
		// An advance while queued has no notification on the next subscription.
		// Remember it through the fixed-H pass: pre-registration events in that
		// gap may exist only in kv_events, not in the live watch index.
		newerObserved = newerObserved || page.newer
		if page.full {
			pageFrom, cursorEventID = page.lastRevision, page.lastEventID
			newPass = false
			continue
		}

		// Only the exhaustion subscription survives admission. Settling retains
		// no page memory or slot; consequently subscriber count can exceed K.
		// A pass that ended below the fence is never final.
		advanced := newerObserved || safeRev < w.replayThrough
		if !advanced && b.tailer != nil {
			// The tailer reads the rest from kv_events when the watcher
			// joins, so nothing can be missed past this pass.
			if subCh != nil {
				b.store.(WatermarkSubscriber).UnsubscribeWatermark(subCh)
			}
			return nil
		}
		if !advanced {
			timer := time.NewTimer(settleWait)
			select {
			case <-ctx.Done():
				err = ctx.Err()
			case <-w.ctx.Done():
				err = w.ctx.Err()
			case _, open := <-subCh:
				// Coalesce at most one extra notification, never spin on a closed
				// or continuously replenished channel. Payloads are not authority.
				if open {
					select {
					case <-subCh:
					default:
					}
				}
				advanced = b.store.SafeRevision() > safeRev
			case <-timer.C:
				// Preserve timeout semantics: an unnotified advance is not sampled.
			}
			timer.Stop()
		}
		if subCh != nil {
			b.store.(WatermarkSubscriber).UnsubscribeWatermark(subCh)
		}
		if err != nil {
			return err
		}
		if !advanced {
			return replayContextError(ctx, w.ctx)
		}
		pageFrom, cursorEventID = safeRev+1, 0
		newPass, newerObserved = true, false
	}
}

// replayPageResult carries only scalar scan proof across the admission boundary.
type replayPageResult struct {
	high, lastRevision, lastEventID int64
	pendingTarget                   int64
	full, newer, future             bool
}

func (b *DefaultBroadcaster) admitReplayPage(ctx context.Context, w *WatcherInfo, pageFrom, high, after int64, newPass bool) (page replayPageResult, subCh chan int64, err error) {
	var lease *replayLease
	var pageLimit int
	for {
		if err = b.waitReplayCapacity(ctx, w); err != nil {
			return page, nil, fmt.Errorf("failed to wait for historical page capacity at revision %d within %s: %w", pageFrom, b.replayDeliveryTimeoutDuration, err)
		}
		lease, err = b.replayAdmission.acquire(ctx, w.ctx)
		if err != nil {
			return page, nil, err
		}
		pageLimit = min(b.watchIndexScanLimit, cap(w.ch)-len(w.ch))
		if pageLimit > 0 {
			break
		}
		lease.release()
	}
	defer lease.release()
	ws, subscribes := b.store.(WatermarkSubscriber)
	if subscribes {
		subCh = ws.SubscribeWatermark()
	}
	defer func() {
		if subCh != nil && (err != nil || page.full || page.future || page.pendingTarget > 0) {
			ws.UnsubscribeWatermark(subCh)
			subCh = nil
		}
	}()
	latest := b.store.SafeRevision()
	if newPass && latest < w.replayThrough {
		// Every write that may lack an index row for this pattern is at or
		// below the fence: wait until it is visible, then read history through it.
		page.pendingTarget = w.replayThrough
		return
	}
	if newPass {
		high = latest
	}
	page.high, page.newer = high, latest > high
	if err = replayContextError(ctx, w.ctx); err != nil {
		return
	}
	if newPass && pageFrom == w.startRev {
		w.advanceProducerComplete(min(high, w.startRev-1))
		if high < w.startRev {
			// Revision is a local committed counter, not cluster-wide proof. Only
			// starts known committed here wait; genuinely future starts stay live.
			if committed := b.store.Revision(); w.startRev <= committed {
				page.pendingTarget = committed
				return
			}
			page.future = true
			return
		}
	}
	// The inner scope drops all page references before the outer lease releases.
	page.lastRevision, page.lastEventID, page.full, err = b.scanPublishReplayPage(ctx, w, pageFrom, high, after, pageLimit)
	return
}

func (b *DefaultBroadcaster) scanPublishReplayPage(ctx context.Context, w *WatcherInfo, pageFrom, safeRev, cursorEventID int64, pageLimit int) (lastScannedRev, lastScannedEID int64, full bool, err error) {
	snapCtx, cancel := context.WithTimeout(ctx, b.historicalEventsTimeoutDuration)
	snap, err := b.store.Snapshot(snapCtx)
	cancel()
	if err != nil {
		return 0, 0, false, err
	}
	if err := replayContextError(ctx, w.ctx); err != nil {
		snap.Close()
		return 0, 0, false, err
	}

	// Scan one page of events.
	// Arena pools byte copies for this page, reducing per-event heap
	// allocations to a handful of 64 KiB blocks. The arena becomes
	// unreachable (and GC-eligible) when pageEvents is delivered.
	arena := newByteArena(65536) // 64 KiB
	type eventInfo struct {
		revision int64
		eventID  int64
		event    *mvccpb.Event
	}
	var pageEvents []eventInfo
	defer func() {
		clear(pageEvents)
		pageEvents = nil
		// Published byte slices belong to the consumer; never recycle them.
		arena = nil
	}()
	var scannedCount int

	// Per-page context timeout as defense-in-depth: ensures the goroutine
	// unblocks even under pathological database conditions (lock contention,
	// network partition). If triggered, pgx will destroy the connection
	// (acceptable — this is an exceptional path).
	pageCtx, pageCancel := context.WithTimeout(ctx, historicalEventsPageTimeout)
	scanErr := snap.RevisionsFilteredAfter(pageCtx, pageFrom, safeRev, cursorEventID, pageLimit, w.Key(), w.RangeEnd(), func(key []byte, entry PackedRevisionEntry) (bool, error) {
		scannedCount++
		lastScannedRev = entry.Revision()
		lastScannedEID = entry.EventID()

		var currentValue []byte
		if entry.EventType() == mvccpb.DELETE {
			currentValue = nil
		} else {
			currentValue = entry.Value()
		}

		event := &mvccpb.Event{
			Type: entry.EventType(),
			Kv: &mvccpb.KeyValue{
				Key:            arena.Copy(entry.Key()),
				Value:          arena.Copy(currentValue),
				CreateRevision: entry.CreateRevision(),
				ModRevision:    entry.ModRevision(),
				Version:        entry.Version(),
				Lease:          entry.Lease(),
			},
		}

		if w.PrevKv() {
			if entry.HasPrevKv() {
				event.PrevKv = &mvccpb.KeyValue{
					Key:            arena.Copy(entry.Key()),
					Value:          arena.Copy(entry.PrevKvValue()),
					CreateRevision: entry.PrevKvCreateRevision(),
					ModRevision:    entry.PrevKvModRevision(),
					Version:        entry.PrevKvVersion(),
					Lease:          entry.PrevKvLease(),
				}
			}

			if entry.EventType() == mvccpb.DELETE && event.PrevKv == nil && len(entry.Value()) > 0 {
				event.PrevKv = &mvccpb.KeyValue{
					Key:            arena.Copy(entry.Key()),
					Value:          arena.Copy(entry.Value()),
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
			pageEvents = append(pageEvents, eventInfo{
				revision: entry.Revision(),
				eventID:  entry.EventID(),
				event:    event,
			})
		}

		// Stop after scanning the page limit.
		if scannedCount >= pageLimit {
			return false, nil
		}
		return true, nil
	})
	pageCancel()
	snap.Close()
	snap = nil
	if scanErr != nil {
		return 0, 0, false, fmt.Errorf("failed to scan historical events from revision %d through %d: %w", pageFrom, safeRev, scanErr)
	}
	if err := replayContextError(ctx, w.ctx); err != nil {
		return 0, 0, false, err
	}

	// Sort page events by revision, then by eventID for deterministic ordering.
	slices.SortFunc(pageEvents, func(left, right eventInfo) int {
		return cmp.Or(cmp.Compare(left.revision, right.revision), cmp.Compare(left.eventID, right.eventID))
	})

	// Replay is the sole producer: every selected row fits the capacity captured
	// at admission. Never wait on delivery while retaining a page lease.
	for i, info := range pageEvents {
		if err := replayContextError(ctx, w.ctx); err != nil {
			return 0, 0, false, err
		}
		if !w.tryPublish(watchEvent{event: info.event, storageRevision: info.revision}) {
			if err := replayContextError(ctx, w.ctx); err != nil {
				return 0, 0, false, err
			}
			return 0, 0, false, fmt.Errorf("historical page publication rejected at revision %d despite admitted capacity", info.revision)
		}
		w.signalEventReady()
		if b.sendReadyHook != nil {
			b.sendReadyHook(w)
		}
		pageEvents[i] = eventInfo{}
	}
	if err := replayContextError(ctx, w.ctx); err != nil {
		return 0, 0, false, err
	}

	// If we scanned fewer events than the limit, this pass is complete.
	if scannedCount < pageLimit {
		w.advanceProducerComplete(safeRev)
		// Only proven exhaustion may become a complete live cursor. SQL
		// event IDs must never be interpreted as watch-index sequences.
		w.SetLastDeliveredCursor(safeRev, 0)
		return lastScannedRev, lastScannedEID, false, nil
	}
	w.advanceProducerComplete(lastScannedRev - 1)
	return lastScannedRev, lastScannedEID, true, nil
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

// buildEventFromWatchIndexEntry builds an event from a WatchIndexEntry.
// prevKvMap is an optional pre-fetched map of event_id -> *backend.Event for PrevKv lookups.
// When prevKvMap is nil, PrevKv is looked up individually (legacy path).
func (b *DefaultBroadcaster) buildEventFromWatchIndexEntry(ctx context.Context, snap *Snapshot, entry *backend.WatchIndexEntry, prevKvMap map[int64]*backend.Event) *mvccpb.Event {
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

	// Try to populate PrevKv if PrevEventID is available.
	// When prevKvMap is provided, use the pre-fetched batch result (avoids N+1 queries).
	// Otherwise fall back to an individual lookup from kv_events.
	if entry.PrevEventID > 0 {
		var prevEvent *backend.Event
		if prevKvMap != nil {
			prevEvent = prevKvMap[entry.PrevEventID]
		} else {
			var err error
			prevEvent, err = snap.GetEventByID(ctx, entry.PrevEventID)
			if err != nil {
				prevEvent = nil
			}
		}
		if prevEvent != nil {
			event.PrevKv = &mvccpb.KeyValue{
				Key:            bytes.Clone(prevEvent.Key),
				Value:          bytes.Clone(prevEvent.Value),
				CreateRevision: prevEvent.CreateRevision,
				ModRevision:    prevEvent.ModRevision,
				Version:        prevEvent.Version,
				Lease:          prevEvent.LeaseID,
			}
			if prevKvMap == nil {
				returnBackendEvent(prevEvent)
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

// batchFetchPrevKvEvents collects all PrevEventIDs from the given entries and
// fetches them in a single batch query against kv_events. Returns a map of
// event_id -> *backend.Event. This converts O(N) individual DB round-trips
// into a single batch query, eliminating the N+1 problem for PrevKv lookups.
func (b *DefaultBroadcaster) batchFetchPrevKvEvents(ctx context.Context, snap *Snapshot, entries []*backend.WatchIndexEntry) map[int64]*backend.Event {
	// Collect unique PrevEventIDs that need fetching.
	seen := make(map[int64]struct{}, len(entries))
	prevIDs := make([]int64, 0, len(entries))
	for _, entry := range entries {
		if entry.PrevEventID > 0 {
			if _, ok := seen[entry.PrevEventID]; !ok {
				seen[entry.PrevEventID] = struct{}{}
				prevIDs = append(prevIDs, entry.PrevEventID)
			}
		}
	}

	if len(prevIDs) == 0 {
		return nil
	}

	// Batch fetch prev-version events directly from kv_events in one query.
	prevKvMap, err := snap.snapshot.BatchGetEventsByIDs(ctx, prevIDs)
	if err != nil {
		logger.WarnContext(ctx, "batch PrevKv fetch failed, events will have nil PrevKv",
			"error", err,
			"prevIDCount", len(prevIDs),
		)
		return nil
	}

	return prevKvMap
}

func (b *DefaultBroadcaster) Close() {
	// Send watch cancellation to all watchers
	b.Cancel(math.MaxInt64)

	// Drop watcher references for GC. patternPollers is not cleared here: its
	// pollLoop goroutines exit on ctx cancellation below, and the map is
	// released with the broadcaster (reassigning it would race with concurrent
	// readers such as NotifyKeys).
	b.watchers.Range(func(k, v any) bool {
		// Shutdown ends blocked episodes without counting them as recovered.
		v.(*WatcherInfo).Cancel()
		b.watchers.Delete(k)
		return true
	})

	// Cancel broadcaster context (will stop all goroutines)
	b.cancelFn()

	// Wait for all goroutines to exit
	b.wg.Wait()
}

// watermarkSubscriber subscribes to watermark updates and pokes the broadcaster loop.
// This ensures watch events are delivered promptly when the watermark advances,
// rather than waiting for the 100ms broadcaster ticker.
//
// For local writes, executeBatchGroup calls NotifyKeys (targeted notification)
// and stores the safe revision in lastNotifiedRev. When the watermark subscriber
// receives the same revision, it skips the broadcast Notify() to avoid redundant
// wake-ups. Remote watermark advances (from pg_notify) will have a higher
// revision than lastNotifiedRev, so they still trigger a broadcast Notify().
func (b *DefaultBroadcaster) watermarkSubscriber(ctx context.Context, ws WatermarkSubscriber, ch chan int64) {
	defer ws.UnsubscribeWatermark(ch)

	for {
		select {
		case <-ctx.Done():
			return
		case rev := <-ch:
			// Skip broadcast if targeted NotifyKeys already handled this
			// watermark advance. This prevents the thundering herd for
			// local writes while preserving broadcast for remote advances.
			if rev <= b.lastNotifiedRev.Load() {
				continue
			}
			b.Notify()
		}
	}
}

// Notify fans out a notification to all pattern pollers so they poll
// immediately without waiting for the next ticker tick.
func (b *DefaultBroadcaster) Notify() {
	if b.tailer != nil {
		b.tailer.wake()
		return
	}
	_ = b.patternPollers.Each(func(_ string, p *patternPoller) error {
		if p != nil {
			select {
			case p.notifyCh <- struct{}{}:
			default:
			}
		}
		return nil
	})
}

// NotifyKeys wakes only the pattern pollers whose patternKey is present in the
// matchedPatternKeys set. This avoids the thundering-herd problem where
// every write wakes every poller: only pollers interested in the written
// keys are poked, dramatically reducing wasted poll calls.
//
// After notifying, it stores the current SafeRevision in lastNotifiedRev
// so that the watermarkSubscriber can skip the redundant broadcast Notify()
// for the same watermark advance.
func (b *DefaultBroadcaster) NotifyKeys(matchedPatternKeys map[string]struct{}) {
	if b.tailer != nil {
		b.tailer.wake()
		return
	}
	if len(matchedPatternKeys) == 0 {
		return
	}

	// Record the safe revision before notifying so watermarkSubscriber
	// can detect that this advance was already handled by targeted notification.
	b.lastNotifiedRev.Store(b.store.SafeRevision())

	for key := range matchedPatternKeys {
		if p, ok := b.patternPollers.Get(key); ok && p != nil {
			select {
			case p.notifyCh <- struct{}{}:
			default:
			}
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
	return eventMatchesKeyAndFilters(evt, watcher.Key(), watcher.RangeEnd(), watcher.Filters())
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
		watchersCopy := make(map[int64]*WatcherInfo)
		b.watchers.Range(func(key, v any) bool {
			watchersCopy[key.(int64)] = v.(*WatcherInfo)
			return true
		})

		currentRevision := b.store.Revision()
		for watchID, watcherInfo := range watchersCopy {
			// Health checks apply even when the client opted out of progress.
			b.handleWatcherChannelFull(ctx, watchID, watcherInfo, currentRevision)
			if watcherInfo.ctx.Err() != nil {
				continue
			}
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
			if ctx.Err() != nil {
				return
			}
			if watcherInfo.tryPublish(progressEvent()) {
				watcherInfo.signalEventReady()
				if b.sendReadyHook != nil {
					b.sendReadyHook(watcherInfo)
				}
				if logger.IsDebug() {
					lastDelRev, lastDelSeq := watcherInfo.LastDeliveredCursor()
					safeRev := b.store.SafeRevision()
					logger.DebugContext(ctx, "Sent progress notification",
						"watchID", watchID,
						"currentRevision", currentRevision,
						"safeRevision", safeRev,
						"lastDeliveredRev", lastDelRev,
						"lastDeliveredSeq", lastDelSeq,
						"revisionGap", safeRev-lastDelRev,
					)
				}
			} else {
				b.handleWatcherChannelFull(ctx, watchID, watcherInfo, currentRevision)
			}
		}
	}
}

// minWatcherCursor computes the minimum (revision, sequence) cursor across all
// live (non-cancelled) watchers. If no live watchers remain, it returns
// (math.MaxInt64, 0). Each watcher's cursor is clamped to startRev-1 as a
// defense-in-depth measure.
func minWatcherCursor(watchers []*WatcherInfo) (minRev, minSeq int64) {
	minRev = math.MaxInt64
	for _, w := range watchers {
		if w.ctx.Err() != nil {
			continue
		}
		lastRev, lastSeq := w.LastDeliveredCursor()

		// Defense-in-depth: clamp to startRev
		if lastRev < w.startRev-1 {
			lastRev = w.startRev - 1
			lastSeq = 0
		}

		if cursorBefore(lastRev, lastSeq, minRev, minSeq) {
			minRev = lastRev
			minSeq = lastSeq
		}
	}
	return minRev, minSeq
}

// handleWatcherChannelFull records how long a watcher's event channel has been
// full and signals the owning session if delivery is stalled. Never unregister
// here: only the session can fail the RPC and clean up all multiplexed watches.
func (b *DefaultBroadcaster) handleWatcherChannelFull(ctx context.Context, watchID int64, watcherInfo *WatcherInfo, currentRevision int64) {
	if ctx.Err() != nil {
		return
	}
	generation := watcherInfo.drainGeneration.Load()
	since := watcherInfo.markChannelFull(generation)
	if !watcherInfo.claimDeliveryStall(since, generation) {
		return
	}
	b.deliveryStalls.Add(1)
	logger.WarnContext(ctx, "Watch delivery stalled", "reason", "channel_stalled",
		"watchID", watchID, "stuckFor", time.Since(time.Unix(0, since)),
		"channelLen", len(watcherInfo.ch), "channelCap", cap(watcherInfo.ch),
		"eventsDelivered", watcherInfo.eventsDelivered.Load(),
		"lastDeliveredRevision", watcherInfo.LastDeliveredRevision(),
		"maxCommittedRevision", currentRevision)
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
