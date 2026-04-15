// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/backend/postgres"
	"github.com/Azure/dovetail/pkg/bitcache"
	"github.com/Azure/dovetail/pkg/logger"

	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	// watchIndexChannelBufferSize is the capacity of the async watch index write channel.
	// Large buffer decouples commit-path latency from watch index persistence.
	watchIndexChannelBufferSize = 10000

	// nextRevisionTimeout is the context timeout when allocating the next revision
	// from the RevisionSequencer during Store.NextRevision.
	nextRevisionTimeout = 30 * time.Second

	// maxCASRetries is the maximum number of compare-and-swap loop iterations
	// for updating atomic counters (e.g., maxCommittedRevision, watcher addedCount).
	// Bounded to prevent livelock under extreme contention.
	maxCASRetries = 100

	// casContentionSleepThreshold is the iteration count after which a CAS loop
	// begins sleeping between retries to reduce contention. Sleep duration grows
	// linearly as (i - threshold) microseconds.
	casContentionSleepThreshold = 10

	// pendingLatestMapPreSize is the initial capacity hint for the pendingLatest map
	// in a Transaction. Sized for typical batch key counts to reduce rehashing.
	pendingLatestMapPreSize = 16

	// queuedEntriesPreAllocCapacity is the initial slice capacity for queuedEntries
	// in a Transaction. Pre-allocated for a typical batch size.
	queuedEntriesPreAllocCapacity = 64

	// watchIndexBatchBufferCapacity is the initial capacity and flush threshold
	// for the watch index background worker's write batch.
	watchIndexBatchBufferCapacity = 1000

	// watchIndexFlushTickerInterval is how often the watch index worker flushes
	// accumulated entries, even if the batch hasn't reached capacity.
	watchIndexFlushTickerInterval = 5 * time.Millisecond

	// watchIndexFallbackTimeout is the context timeout when writing watch index
	// entries synchronously because the async channel is full.
	watchIndexFallbackTimeout = 5 * time.Second
)

// Storer defines the contract for store implementations
type Storer interface {
	// Lifecycle methods
	Open(ctx context.Context) error
	Close() error

	// Revision management
	Revision() int64
	CompactedRevision() int64
	MaxCommittedRevision() int64
	SafeRevision() int64

	// Transaction management
	Begin(ctx context.Context) (*Transaction, error)
	BeginLease(ctx context.Context) (*Transaction, error)
	Snapshot(ctx context.Context) (*Snapshot, error)
	LivePollSnapshot(ctx context.Context) (*Snapshot, error)
	GetBackendSnapshot(ctx context.Context) (backend.Snapshot, error)

	// Compaction
	CompactEvents(ctx context.Context, compactedRevision int64) error

	// Database info
	DatabaseSize(ctx context.Context) (int64, error)

	// Watch registry methods
	RegisterExactWatch(key []byte) int64
	RegisterPrefixWatch(prefix []byte) int64
	RegisterRangeWatch(start, end []byte) int64
	UnregisterExactWatch(key []byte)
	UnregisterPrefixWatch(prefix []byte)
	UnregisterRangeWatch(start, end []byte)
	WatchRegistryStats() WatchStats
	WatchRegistryPatternStats() []WatchPatternInfo

	// MatchWatchPatternKeys returns the set of watch pattern key strings that
	// match one or more of the given keys. The returned set uses the same
	// PatternKey format as WatchRegistry.Match() (exact key string,
	// "prefix:<prefix>", or "range:<encoded>"), enabling O(1) comparison
	// against WatcherInfo.patternKey in the broadcaster's NotifyKeys method.
	MatchWatchPatternKeys(keys []string) map[string]struct{}
}

// WatermarkSubscriber provides a channel-based subscription for watermark updates.
// Implementations return a buffered channel that receives notifications when the
// safe revision (watermark) advances. Used by the broadcaster to efficiently wait
// for revisions to become visible instead of polling.
type WatermarkSubscriber interface {
	SubscribeWatermark() chan int64
	UnsubscribeWatermark(ch chan int64)
}

type Store struct {
	backend    backend.Backend
	namespace  string
	instanceID string // Unique identifier for this instance in the cluster

	cancelFn context.CancelFunc

	// closed indicates the store is shutting down. Set at start of Close()
	// to prevent races with goroutines that may be accessing store resources.
	closed atomic.Bool

	mu sync.RWMutex
	wg sync.WaitGroup

	// Watch registry for managing watch patterns and writing watch indexes
	watchRegistry *WatchRegistry

	// SequenceManager for pattern sequencers and Snowflake ID generation
	sequenceManager *SequenceManager

	// Maximum revision that has been committed to the backend for this instance
	// This is used by EnsureReadConsistency to wait only for revisions that have
	// actually been committed, avoiding waiting for uncommitted future revisions
	maxCommittedRevision int64

	// Compacted revision cached in memory for fast access
	compactedRevision int64

	// test hook: if non-nil, used to persist compacted revision instead of real txn logic
	setCompactedRevisionFn func(ctx context.Context, revision int64) error

	// CacheManager for disk-backed caching with in-memory layer
	cacheManager *CacheManager

	// Async watch index write channel
	// Watch index writes are queued here and processed by a background worker
	// to remove write latency from the commit critical path
	watchIndexCh chan []WatchIndexWrite

	// ReadBatcher for batching range queries
	readBatcher *ReadBatcher

	// RevisionSequencer for in-memory revision allocation and watermark tracking.
	// Replaces WatermarkManager with in-memory block allocation and range tracking.
	// Only allocates blocks from DB, all range state is tracked in memory.
	revisionSequencer *RevisionSequencer

	// RevisionClient abstracts revision allocation for multi-instance support.
	// Leader instances use LocalRevisionClient (direct sequencer access).
	// Follower instances use RemoteRevisionClient (gRPC to leader).
	// Protected by revisionClientMu for safe swapping during leadership transitions.
	revisionClient   RevisionClient
	revisionClientMu sync.RWMutex

	// LeaderElection for multi-instance coordination.
	// When set, certain background workers (compaction) only run on the leader.
	leaderElection *LeaderElection

	// Compaction worker control - allows stopping compaction when losing leadership
	compactionCtx    context.Context
	compactionCancel context.CancelFunc

	// pool holds the PostgreSQL connection pool for pg_notify operations.
	// nil for non-postgres backends.
	pool *pgxpool.Pool

	// Configurable compaction parameters (set from Server.opts before Open)
	compactionInterval  time.Duration // How often background compaction runs (0 = use package default)
	compactionGap       int64         // Revisions behind current for auto-compaction (0 = use package default)
	compactionBatchSize int           // Rows deleted per batch during background compaction (0 = use package default)

	// minActiveRevisionFn returns the minimum LastDeliveredRevision across all
	// active watchers. Used by background compaction to avoid advancing past
	// watcher cursors. Nil means no constraint (compaction proceeds as today).
	// Set via SetMinActiveRevisionFn after broadcaster is created.
	minActiveRevisionFn func() int64

	// lastCleanedRevision tracks the highest compacted revision that has been
	// fully cleaned up by compactEventRows. Memory-only; re-scans from zero on restart.
	lastCleanedRevision int64

	// Configurable revision sequencer parameters (set from Server.opts before Open)
	sequenceBumpSize        int64         // Sequence bump increment (0 = use package default)
	sequenceBumpThreshold   int64         // How close to upperBound before bumping (0 = use package default)
	watermarkSyncInterval   time.Duration // Watermark sync interval (0 = use package default)
	stuckWatermarkThreshold int64         // Stuck watermark pending heap threshold (0 = use package default)
	stuckWatermarkTimeout   time.Duration // Stuck watermark timeout (0 = use package default)

	// Configurable cache parameters (set from Server.opts before Open, threaded to CacheManager)
	cacheMaxDiskUsage int64 // Maximum disk space for the on-disk cache (0 = use package default)
	cacheShardCount   int   // Number of shards in the in-memory cache (0 = use package default)

	// Configurable sequencer parameters (set from Server.opts before Open, threaded to SequenceManager)
	sequencerBatchSize uint64 // Sequence IDs allocated per batch from PostgreSQL (0 = use package default)
}

// WatchIndexWrite represents a watch index entry to be written asynchronously.
// This uses the typed backend.WatchIndexEntry struct for the new relational table.
type WatchIndexWrite struct {
	Entry *backend.WatchIndexEntry
}

// NewStore creates a new Store with a provided index implementation.
// This allows using either MemoryIndex or DiskIndex based on configuration.
func NewStore(be backend.Backend, namespace string, cacheDir string, cacheMemorySize, cacheSegmentSize int64) Storer {
	// Generate unique instance ID (hostname + process ID + timestamp)
	hostname, _ := os.Hostname()
	instanceID := fmt.Sprintf("%s-%d-%d", hostname, os.Getpid(), time.Now().UnixNano())

	sequenceManager, err := NewSequenceManager(be, 0) // sequencerBatchSize set later via Store config
	if err != nil {
		panic(fmt.Sprintf("failed to create sequence manager: %v", err))
	}

	store := &Store{
		backend:         be,
		namespace:       namespace,
		instanceID:      instanceID,
		sequenceManager: sequenceManager,
		cacheManager:    NewCacheManager(cacheDir, cacheMemorySize, cacheSegmentSize, 0, 0), // cache params set later via Store config
		watchIndexCh:    make(chan []WatchIndexWrite, watchIndexChannelBufferSize),          // Large buffer for async watch writes
	}

	// Create watch registry with cluster coordination
	// Pass pool for reactive pattern discovery via pg_notify when using postgres
	var pool *pgxpool.Pool
	if pgBackend, ok := be.(*postgres.Backend); ok {
		pool = pgBackend.GetPool()
	}
	store.pool = pool
	store.watchRegistry = NewWatchRegistry(store, pool, instanceID, namespace)

	return store
}

func (s *Store) Revision() int64 {
	// Return the maximum committed revision - this is the highest revision
	// that has been successfully committed to the backend
	return s.MaxCommittedRevision()
}

func (s *Store) NextRevision() (int64, int64, error) {
	// Use RevisionSequencer for revision allocation if available
	ctx, cancel := context.WithTimeout(context.Background(), nextRevisionTimeout)
	defer cancel()
	return s.revisionSequencer.NextRevision(ctx)
}

func (s *Store) MaxCommittedRevision() int64 {
	return atomic.LoadInt64(&s.maxCommittedRevision)
}

// SafeRevision returns the highest revision where all revisions <= it have completed.
// Events at or below this revision are guaranteed to have all lower revisions committed.
// This is used by the broadcaster to determine which events are safe to deliver.
func (s *Store) SafeRevision() int64 {
	return s.revisionSequencer.SafeRevision()
}

// WaitForRevision blocks until SafeRevision >= rev or ctx is cancelled.
// Used by the command queue to guarantee read-after-write consistency.
func (s *Store) WaitForRevision(ctx context.Context, rev int64) error {
	return s.revisionSequencer.WaitForRevision(ctx, rev)
}

// DatabaseSize returns the total size of the database in bytes.
func (s *Store) DatabaseSize(ctx context.Context) (int64, error) {
	return s.backend.DatabaseSize(ctx)
}

func (s *Store) SetMaxCommittedRevision(revision int64) {
	// Update maxCommittedRevision after successful commit
	// Bounded retry with sleep to prevent potential livelock under extreme contention
	for i := 0; i < maxCASRetries; i++ {
		current := atomic.LoadInt64(&s.maxCommittedRevision)
		if revision <= current || atomic.CompareAndSwapInt64(&s.maxCommittedRevision, current, revision) {
			return
		}
		// Brief sleep to reduce contention
		if i > casContentionSleepThreshold {
			time.Sleep(time.Microsecond * time.Duration(i-casContentionSleepThreshold))
		}
	}
	// Log warning but don't fail - the value will be set eventually by another goroutine
	logger.Warn("SetMaxCommittedRevision: CAS loop exceeded max retries",
		"targetRev", revision, "currentRev", atomic.LoadInt64(&s.maxCommittedRevision))
}

func (s *Store) Open(ctx context.Context) error {
	// Initialize revision from backend by finding the latest event key
	// Event keys are formatted as /evt/<revision:8><count:4><sequence:4>
	// We scan backwards from max revision to find the highest revision in use
	snapshotStart := time.Now()
	snapshot, err := s.backend.GetSnapshot(ctx)
	if err != nil {
		return fmt.Errorf("failed to get snapshot for initialization: %w", err)
	}
	defer snapshot.Close()
	logger.InfoContext(ctx, "Store opened", "section", "snapshot", "duration", time.Since(snapshotStart))

	initRevisionStart := time.Now()
	// For postgres backends, use efficient direct queries on kv_events table
	// This avoids full table scans by using MAX/MIN aggregate queries (O(log n) with B-tree index)
	if pgSnapshot, ok := snapshot.(*postgres.Snapshot); ok {
		// Get max revision using efficient aggregate query
		if maxRev, err := pgSnapshot.GetMaxRevision(ctx); err == nil && maxRev > 0 {
			s.SetMaxCommittedRevision(maxRev)
			logger.InfoContext(ctx, "Initialized revision from backend (postgres)",
				"revision", maxRev)
		}
	}

	// Ensure revision is at least 1 - etcd never returns revision 0
	// Revision 0 is reserved for "unspecified" semantics in Kubernetes
	if s.MaxCommittedRevision() == 0 {
		s.SetMaxCommittedRevision(1)
		logger.InfoContext(ctx, "Initialized revision to 1 (empty database)")
		// Note: RevisionSequencer.Initialize() handles syncing the counter and watermark
		// based on max(revision) from kv_events, so no manual sequencer advancement needed.
	}

	// Load compacted revision from backend
	compactedRev := s.loadCompactedRevision(ctx)
	logger.InfoContext(ctx, "Store opened", "section", "init_revision", "duration", time.Since(initRevisionStart))

	logger.InfoContext(ctx, "Store opened", "namespace", s.namespace,
		"revision", s.Revision(),
		"compactedRevision", compactedRev)

	// Close snapshot early to release its REPEATABLE READ transaction and
	// the ACCESS SHARE locks it holds on kv_events. Close() is idempotent,
	// so the deferred close above is safe as a fallback.
	snapshot.Close()

	ctx, cancelFn := context.WithCancel(ctx)
	s.cancelFn = cancelFn

	// Propagate configurable parameters to sub-components before they are used.
	// These values are set on the Store struct from Server.opts in NewServer()
	// after NewStore() returns, so we push them here in Open() before first use.
	if s.cacheMaxDiskUsage > 0 {
		s.cacheManager.maxDiskUsage = s.cacheMaxDiskUsage
	}
	if s.cacheShardCount > 0 {
		s.cacheManager.shardCount = s.cacheShardCount
	}
	if s.sequencerBatchSize > 0 {
		s.sequenceManager.sequencerBatchSize = s.sequencerBatchSize
	}

	// Initialize RevisionSequencer for postgres backends
	// Uses in-memory block allocation and range tracking for high performance.
	// Only allocates blocks from DB, all range state is tracked in memory.
	if pgBackend, ok := s.backend.(*postgres.Backend); ok {
		revisionSequencerStart := time.Now()
		s.revisionSequencer = NewRevisionSequencer(pgBackend.GetPool(), s.instanceID)

		// Override sequencer defaults from Store config fields (set from Server.opts)
		if s.sequenceBumpSize > 0 {
			s.revisionSequencer.bumpSize = s.sequenceBumpSize
		}
		if s.sequenceBumpThreshold > 0 {
			s.revisionSequencer.bumpThreshold = s.sequenceBumpThreshold
		}
		if s.watermarkSyncInterval > 0 {
			s.revisionSequencer.watermarkSyncInterval = s.watermarkSyncInterval
		}
		if s.stuckWatermarkThreshold > 0 {
			s.revisionSequencer.stuckWatermarkThreshold = s.stuckWatermarkThreshold
		}
		if s.stuckWatermarkTimeout > 0 {
			s.revisionSequencer.stuckWatermarkTimeout = s.stuckWatermarkTimeout
		}

		if err := s.revisionSequencer.Initialize(ctx); err != nil {
			return fmt.Errorf("failed to initialize revision sequencer: %w", err)
		}
		if err := s.revisionSequencer.Start(ctx); err != nil {
			return fmt.Errorf("failed to start revision sequencer: %w", err)
		}

		// Initialize RevisionClient using local sequencer.
		// For multi-instance deployments, the follower will switch to RemoteRevisionClient
		// after leader election in server.go. The leader keeps LocalRevisionClient.
		s.revisionClient = NewLocalRevisionClient(s.revisionSequencer)

		// Leader workers (watermark broadcasting, sequence bumping, etc.) are started
		// by the OnBecomeLeader callback in startCompactionWorker.

		logger.InfoContext(ctx, "Store opened", "section", "revision_sequencer", "duration", time.Since(revisionSequencerStart))
	}

	// Initialize cache manager if cache directory is configured
	if s.cacheManager.IsEnabled() {
		cacheStart := time.Now()
		if err := s.cacheManager.Open(ctx); err != nil {
			return fmt.Errorf("failed to open cache manager: %w", err)
		}
		logger.InfoContext(ctx, "Store opened", "section", "cache_manager", "duration", time.Since(cacheStart))
	}

	// Note: WatchRegistry.Start() is called later in server.go after callbacks are set

	// Start background compaction worker, gated on leadership.
	// Register callbacks for leadership changes so compaction only runs on the leader.
	if s.leaderElection != nil {
		s.leaderElection.OnBecomeLeader(s.startCompactionWorker)
		s.leaderElection.OnLoseLeadership(s.stopCompactionWorker)

		// If we're already the leader (e.g., single instance or won election), start compaction
		if s.leaderElection.IsLeader() {
			s.startCompactionWorker()
		}
	}

	// Start async watch index worker
	s.wg.Add(1)
	go s.watchIndexWorker(ctx)

	// Start watermark→maxCommittedRevision sync worker for multi-instance support.
	// On followers, maxCommittedRevision only updates from local transaction commits,
	// but the watermark (visibleRevision) advances via pg_notify from the leader.
	// This goroutine bridges the gap: it subscribes to watermark updates and advances
	// maxCommittedRevision so that Range/Put/Watch response headers reflect the true
	// cluster-wide committed state.
	s.startWatermarkRevisionSyncer(ctx)

	// Start compaction listener for cross-instance compaction propagation.
	// All instances (leader and followers) listen for compaction_advance notifications
	// so their in-memory compactedRevision stays in sync with the leader.
	s.startCompactionListener(ctx)

	return nil
}

func (s *Store) Close() error {
	// Mark store as closed first to prevent races with goroutines
	// that may be accessing store resources during shutdown
	s.closed.Store(true)

	// Stop compaction worker if running
	s.stopCompactionWorker()

	// Stop watch registry first
	if err := s.watchRegistry.Stop(); err != nil {
		logger.Error("Failed to stop watch registry", "error", err)
	}

	// Close revision client (for remote clients, closes gRPC connection)
	s.revisionClientMu.RLock()
	rc := s.revisionClient
	s.revisionClientMu.RUnlock()
	if rc != nil {
		if err := rc.Close(); err != nil {
			logger.Error("Failed to close revision client", "error", err)
		}
	}

	// Stop revision sequencer (syncs watermark to DB)
	if s.revisionSequencer != nil {
		if err := s.revisionSequencer.Stop(); err != nil {
			logger.Error("Failed to stop revision sequencer", "error", err)
		}
	}

	// Cancel context to signal all workers to shutdown
	s.cancelFn()

	// Close the watch index channel to signal the watch index worker to finish
	close(s.watchIndexCh)

	// Close the read batcher if initialized
	if s.readBatcher != nil {
		s.readBatcher.Close()
	}

	// Close sequence manager (closes all pattern sequencers)
	if err := s.sequenceManager.Close(); err != nil {
		logger.Error("Failed to close sequence manager", "error", err)
	}

	// Close the backend BEFORE waiting for goroutines to allow pending
	// queries to be cancelled. This is critical for backends like PostgreSQL
	// where queries use the backend's context for cancellation.
	if err := s.backend.Close(); err != nil {
		logger.Error("Failed to close backend", "error", err)
	}

	// Wait for background workers to finish
	s.wg.Wait()

	// Close cache manager
	if err := s.cacheManager.Close(); err != nil {
		logger.Error("Failed to close cache manager", "error", err)
	}

	return nil
}

// Begin creates a transaction with a backend transaction.
// Note: Revision allocation is now handled by the caller (executeBatchGroup),
// which allocates revisions per-command and tracks them for commit/abandon.
func (s *Store) Begin(ctx context.Context) (*Transaction, error) {
	return s.BeginWithRevision(ctx, 0) // revision 0 = placeholder, will be set per-command
}

// BeginLease creates a pipelined transaction on the dedicated lease pool.
// If the backend supports LeasePoolBackend, it uses the lease pool to avoid
// contending with the shared write pool. Otherwise, it falls back to Begin().
func (s *Store) BeginLease(ctx context.Context) (*Transaction, error) {
	if s.closed.Load() {
		return nil, fmt.Errorf("store is closed")
	}

	var backendTxn backend.Txn
	var err error

	if leaseBackend, ok := s.backend.(backend.LeasePoolBackend); ok {
		backendTxn, err = leaseBackend.BeginLease(ctx)
	} else if pipelinedBackend, ok := s.backend.(backend.PipelinedBackend); ok {
		backendTxn, err = pipelinedBackend.BeginPipelined(ctx)
	} else {
		backendTxn, err = s.backend.Begin(ctx)
	}
	if err != nil {
		return nil, err
	}

	t := &Transaction{
		backendTxn:         backendTxn,
		namespace:          s.namespace,
		watchRegistry:      s.watchRegistry,
		committed:          make(chan struct{}),
		transactionManager: s,
		store:              s,
		pendingLatest:      make(map[string]*pendingEntry, pendingLatestMapPreSize),
		queuedEntries:      make([]queuedEntry, 0, queuedEntriesPreAllocCapacity),
	}

	return t, nil
}

// BeginWithRevision creates a transaction with a pre-allocated revision.
// This is used when revisions are allocated in batch for better performance.
//
// With the WatermarkManager, revisions are allocated from ranges and the watermark
// advances when ranges are committed. Individual revision tracking is not needed.
func (s *Store) BeginWithRevision(ctx context.Context, revision int64) (*Transaction, error) {
	if s.closed.Load() {
		return nil, fmt.Errorf("store is closed")
	}

	// Create backend transaction - this will be shared by all commands in a batch
	// The transaction provides REPEATABLE READ isolation for both reads and writes,
	// eliminating the need for a separate snapshot connection.
	var backendTxn backend.Txn
	var err error

	// For backends that support pipelining, use pipelined transaction (BEGIN/COMMIT in batch)
	// This reduces round-trips from 3 to 1 per batch
	if pipelinedBackend, ok := s.backend.(backend.PipelinedBackend); ok {
		backendTxn, err = pipelinedBackend.BeginPipelined(ctx)
	} else {
		backendTxn, err = s.backend.Begin(ctx)
	}
	if err != nil {
		return nil, err
	}

	t := &Transaction{
		backendTxn:         backendTxn,
		revision:           revision,
		namespace:          s.namespace,
		watchRegistry:      s.watchRegistry,
		committed:          make(chan struct{}),
		transactionManager: s,
		store:              s,
		pendingLatest:      make(map[string]*pendingEntry, pendingLatestMapPreSize), // Pre-size to reduce rehashing
		queuedEntries:      make([]queuedEntry, 0, queuedEntriesPreAllocCapacity),   // Pre-allocate for typical batch size
	}

	return t, nil
}

// NextSequence allocates and returns the next sequence number for a pattern.
// Uses a Snowflake-style ID generator for globally unique, monotonically increasing IDs.
// This method is thread-safe.
func (s *Store) NextSequence(seqKey []byte) (uint64, error) {
	if s.closed.Load() {
		return 0, fmt.Errorf("store is closed")
	}
	return s.sequenceManager.NextSequence(seqKey)
}

// GetCurrentSequence returns the current sequence number for a pattern.
// Creates a sequencer if one doesn't exist yet, which will load the current value from the backend.
func (s *Store) GetCurrentSequence(seqKey []byte) uint64 {
	return s.sequenceManager.GetCurrentSequence(seqKey)
}

func (s *Store) Snapshot(ctx context.Context) (*Snapshot, error) {
	snapshot, err := s.backend.GetSnapshot(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get snapshot: %w", err)
	}
	return NewSnapshot(s.namespace, snapshot, s), nil
}

// GetBackendSnapshot returns a raw backend snapshot for direct database access.
// This is used by the Maintenance.Snapshot RPC to stream data efficiently.
// Callers MUST call Close() on the returned snapshot when done.
func (s *Store) GetBackendSnapshot(ctx context.Context) (backend.Snapshot, error) {
	return s.backend.GetSnapshot(ctx)
}

// StatelessSnapshot returns a stateless snapshot for transaction-free reads.
// This is faster than Snapshot() as it doesn't start a transaction (no BEGIN/COMMIT overhead).
// Use for simple Range queries that don't need multi-statement consistency.
//
// Returns nil, nil if the backend doesn't support stateless snapshots.
// Callers MUST call Close() on the returned snapshot when done.
func (s *Store) StatelessSnapshot(ctx context.Context) (backend.StatelessSnapshot, error) {
	statelessBackend, ok := s.backend.(backend.StatelessSnapshotBackend)
	if !ok {
		// Backend doesn't support stateless snapshots
		return nil, nil
	}
	return statelessBackend.GetStatelessSnapshot(ctx)
}

// LivePollSnapshot returns a snapshot from the dedicated live-poll pool.
// This eliminates contention between live-poll consumers and other read operations.
// Falls back to a regular snapshot if the backend doesn't support live-poll pools.
func (s *Store) LivePollSnapshot(ctx context.Context) (*Snapshot, error) {
	if lpBackend, ok := s.backend.(backend.LivePollSnapshotBackend); ok {
		snapshot, err := lpBackend.GetLivePollSnapshot(ctx)
		if err != nil {
			return nil, fmt.Errorf("failed to get live-poll snapshot: %w", err)
		}
		return NewSnapshot(s.namespace, snapshot, s), nil
	}
	return s.Snapshot(ctx)
}

func (s *Store) CompactedRevision() int64 {
	return atomic.LoadInt64(&s.compactedRevision)
}

// SetMinActiveRevisionFn sets a callback that returns the minimum
// LastDeliveredRevision across all active watchers. The compaction worker
// uses this to avoid advancing the compacted revision past watcher cursors.
func (s *Store) SetMinActiveRevisionFn(fn func() int64) {
	s.minActiveRevisionFn = fn
}

// loadCompactedRevision loads the compacted revision from the backend
// This should be called during Store.Open() to initialize the cached value
func (s *Store) loadCompactedRevision(ctx context.Context) int64 {
	// Get a snapshot to read from backend
	snap, err := s.backend.GetSnapshot(ctx)
	if err != nil {
		// Error getting snapshot, return 0
		return 0
	}
	defer snap.Close()

	// Read the compacted revision from the dedicated backend method
	revision, err := snap.GetCompactedRevision(ctx)
	if err != nil {
		// Error reading, return 0
		return 0
	}

	// Store in atomic variable for fast access
	atomic.StoreInt64(&s.compactedRevision, revision)

	return revision
}

func (s *Store) SetCompactedRevision(ctx context.Context, revision int64) error {
	if revision < s.CompactedRevision() {
		return nil
	}

	// Allow tests to override persistence layer
	if s.setCompactedRevisionFn != nil {
		if err := s.setCompactedRevisionFn(ctx, revision); err != nil {
			return err
		}
		// Update cached value
		atomic.StoreInt64(&s.compactedRevision, revision)
		return nil
	}

	// Begin a backend transaction
	txn, err := s.backend.Begin(ctx)
	if err != nil {
		return err
	}
	defer txn.Rollback()

	// Read the current compacted revision from backend
	currentRevision, err := txn.GetCompactedRevision(ctx)
	if err != nil {
		return fmt.Errorf("failed to read compacted revision: %w", err)
	}

	// Only update if the new revision is greater
	if revision <= currentRevision {
		return nil
	}

	// Set the new compacted revision using the dedicated backend method
	if err := txn.SetCompactedRevision(ctx, revision); err != nil {
		return fmt.Errorf("failed to set compacted revision: %w", err)
	}

	// Commit the transaction
	if err := txn.Commit(ctx); err != nil {
		return fmt.Errorf("failed to commit compacted revision: %w", err)
	}

	// Update cached value after successful commit
	atomic.StoreInt64(&s.compactedRevision, revision)

	// Broadcast compaction advance to other instances via pg_notify
	s.broadcastCompaction(revision)

	return nil
}

// Watch Registry Methods
// These methods expose the watch registry for managing watch patterns

// RegisterExactWatch registers an exact key watch pattern.
// Returns the new watch registry version (> 0) for new patterns, 0 for refcount increments.
func (s *Store) RegisterExactWatch(key []byte) int64 {
	return s.watchRegistry.RegisterExact(key)
}

// RegisterPrefixWatch registers a prefix watch pattern.
// Returns the new watch registry version (> 0) for new patterns, 0 for refcount increments.
func (s *Store) RegisterPrefixWatch(prefix []byte) int64 {
	return s.watchRegistry.RegisterPrefix(prefix)
}

// RegisterRangeWatch registers a range watch pattern.
// Returns the new watch registry version (> 0) for new patterns, 0 for refcount increments.
func (s *Store) RegisterRangeWatch(start, end []byte) int64 {
	return s.watchRegistry.RegisterRange(start, end)
}

// UnregisterExactWatch removes an exact key watch pattern
func (s *Store) UnregisterExactWatch(key []byte) {
	s.watchRegistry.UnregisterExact(key)
}

// UnregisterPrefixWatch removes a prefix watch pattern
func (s *Store) UnregisterPrefixWatch(prefix []byte) {
	s.watchRegistry.UnregisterPrefix(prefix)
}

// UnregisterRangeWatch removes a range watch pattern
func (s *Store) UnregisterRangeWatch(start, end []byte) {
	s.watchRegistry.UnregisterRange(start, end)
}

// WatchRegistryStats returns statistics about registered watches
func (s *Store) WatchRegistryStats() WatchStats {
	return s.watchRegistry.Stats()
}

// WatchRegistryPatternStats returns per-pattern detail for every registered watch.
func (s *Store) WatchRegistryPatternStats() []WatchPatternInfo {
	return s.watchRegistry.PatternStats()
}

// MatchWatchPatternKeys returns the deduplicated set of watch pattern key strings
// that match one or more of the given keys. Each key is checked against exact,
// prefix, and range patterns in the WatchRegistry. The returned set uses the same
// PatternKey format as WatchRegistry.Match(), enabling targeted watcher notification.
func (s *Store) MatchWatchPatternKeys(keys []string) map[string]struct{} {
	if s.watchRegistry == nil || len(keys) == 0 {
		return nil
	}
	matched := make(map[string]struct{})
	for _, k := range keys {
		for _, wik := range s.watchRegistry.Match(s.namespace, []byte(k)) {
			matched[wik.PatternKey] = struct{}{}
		}
	}
	if len(matched) == 0 {
		return nil
	}
	return matched
}

// Cache helper methods

// GetFromCache attempts to retrieve a value from the cache using int64 event ID as key
// Returns the value and a boolean indicating if it was found
func (s *Store) GetFromCache(eventID int64) ([]byte, bool) {
	return s.cacheManager.Get(eventID)
}

// SetInCache stores a value in the cache using int64 event ID as key
func (s *Store) SetInCache(eventID int64, value []byte) error {
	return s.cacheManager.Set(eventID, value)
}

// BatchGetFromCache retrieves multiple values from the cache in a single batch operation
// Returns values and found flags for each event ID
func (s *Store) BatchGetFromCache(eventIDs []int64) ([][]byte, []bool) {
	return s.cacheManager.BatchGet(eventIDs)
}

// CacheStats returns statistics about the cache
func (s *Store) CacheStats() bitcache.Stats {
	return s.cacheManager.Stats()
}

// IsCacheOpen returns true if the cache is open and ready for use.
func (s *Store) IsCacheOpen() bool {
	return s.cacheManager.IsOpen()
}

// BatchSetInCache stores multiple values in the cache in a single batch operation.
func (s *Store) BatchSetInCache(entries []struct {
	Key   int64
	Value []byte
}) error {
	return s.cacheManager.BatchSet(entries)
}

// StatelessEventFetcher wraps a backend.StatelessSnapshot to implement EventFetcher.
// This allows using stateless snapshots for event cache lookups.
type StatelessEventFetcher struct {
	snap backend.StatelessSnapshot
}

// BatchGetEventsByIDs implements EventFetcher.
func (f *StatelessEventFetcher) BatchGetEventsByIDs(ctx context.Context, eventIDs []int64) (map[int64]*backend.Event, error) {
	return f.snap.BatchGetEventsByIDs(ctx, eventIDs)
}

// GetLatestEventID returns the event_id for a key from the latest table.
func (f *StatelessEventFetcher) GetLatestEventID(ctx context.Context, key []byte) (int64, bool, error) {
	return f.snap.GetLatestEventID(ctx, key)
}

// Close releases the underlying snapshot connection.
func (f *StatelessEventFetcher) Close() error {
	return f.snap.Close()
}

// BatcherEventFetcher wraps a backend.EventBatchBackend to implement EventFetcher.
// Unlike StatelessEventFetcher, this does NOT hold a dedicated connection —
// it submits requests to the EventFetchBatcher which batches them across
// dedicated worker connections.
type BatcherEventFetcher struct {
	batchBackend backend.EventBatchBackend
}

// BatchGetEventsByIDs implements EventFetcher via the batched path.
func (f *BatcherEventFetcher) BatchGetEventsByIDs(ctx context.Context, eventIDs []int64) (map[int64]*backend.Event, error) {
	return f.batchBackend.BatchGetEventsByIDsDirect(ctx, eventIDs)
}

// Close is a no-op — the BatcherEventFetcher holds no connection.
func (f *BatcherEventFetcher) Close() error {
	return nil
}

// GetStatelessEventFetcher returns a stateless event fetcher for non-transactional reads.
// Returns nil if the backend doesn't support stateless snapshots. The caller MUST call Close() when done.
func (s *Store) GetStatelessEventFetcher(ctx context.Context) (*StatelessEventFetcher, error) {
	statelessBackend, ok := s.backend.(backend.StatelessSnapshotBackend)
	if !ok {
		return nil, nil
	}
	snap, err := statelessBackend.GetStatelessSnapshot(ctx)
	if err != nil {
		return nil, err
	}
	return &StatelessEventFetcher{snap: snap}, nil
}

// GetLatestStateless fetches the latest value for a key using direct pool queries.
// This avoids connection pool contention by using pool.QueryRow() directly instead
// of acquiring a dedicated connection. The pool manages connection lifecycle internally.
// Returns (event, found, error). Returns (nil, false, nil) if direct queries not supported.
func (s *Store) GetLatestStateless(ctx context.Context, key []byte) (*backend.Event, bool, error) {
	// Try direct query path first - avoids connection acquisition overhead
	directBackend, ok := s.backend.(backend.DirectQueryBackend)
	if !ok {
		// Direct queries not supported, caller should use snapshot path
		return nil, false, nil
	}

	// Single direct query that joins kv_latest with kv_events
	// No connection acquisition - pool manages it internally
	return directBackend.GetLatestEventDirect(ctx, key)
}

// GetEventAtRevisionStateless fetches the most recent event for a key at or before
// the given revision, using a direct pool query against kv_events. This is the
// fallback when kv_latest has been updated beyond the requested revision.
// Returns (event, error). Returns (nil, nil) if no event found.
func (s *Store) GetEventAtRevisionStateless(ctx context.Context, key []byte, revision int64) (*backend.Event, error) {
	directBackend, ok := s.backend.(backend.DirectQueryBackend)
	if !ok {
		return nil, nil
	}
	return directBackend.GetEventAtRevisionDirect(ctx, key, revision)
}

// watchIndexWorker processes watch index writes in the background.
// This removes watch index write latency from the commit critical path.
func (s *Store) watchIndexWorker(ctx context.Context) {
	defer s.wg.Done()

	// Batch buffer for accumulating writes
	batch := make([]WatchIndexWrite, 0, watchIndexBatchBufferCapacity)
	ticker := time.NewTicker(watchIndexFlushTickerInterval)
	defer ticker.Stop()

	flushBatch := func() {
		if len(batch) == 0 {
			return
		}

		// Create a transaction and write all watch index entries
		txn, err := s.backend.Begin(ctx)
		if err != nil {
			logger.Warn("Failed to begin transaction for watch index batch",
				"error", err, "count", len(batch))
			batch = batch[:0]
			return
		}

		for _, entry := range batch {
			if err := txn.InsertWatchIndex(ctx, entry.Entry); err != nil {
				logger.Warn("Failed to insert watch index entry",
					"error", err)
			}
		}

		if err := txn.Commit(ctx); err != nil {
			logger.Warn("Failed to commit watch index batch",
				"error", err, "count", len(batch))
		}

		batch = batch[:0]
	}

	for {
		select {
		case entries, ok := <-s.watchIndexCh:
			if !ok {
				// Channel closed, flush remaining and exit
				flushBatch()
				return
			}
			batch = append(batch, entries...)
			// Flush if batch is large enough
			if len(batch) >= watchIndexBatchBufferCapacity {
				flushBatch()
			}
		case <-ticker.C:
			// Periodic flush to avoid unbounded latency
			flushBatch()
		case <-ctx.Done():
			// Context cancelled, flush and exit
			flushBatch()
			return
		}
	}
}

// QueueWatchIndexWrites queues watch index writes to be processed asynchronously
func (s *Store) QueueWatchIndexWrites(writes []WatchIndexWrite) {
	if len(writes) == 0 {
		return
	}

	select {
	case s.watchIndexCh <- writes:
		// Successfully queued
	default:
		// Channel full, write synchronously as fallback
		logger.Warn("Watch index channel full, writing synchronously",
			"count", len(writes))
		ctx, cancel := context.WithTimeout(context.Background(), watchIndexFallbackTimeout)
		defer cancel()
		txn, err := s.backend.Begin(ctx)
		if err != nil {
			logger.Warn("Failed to begin fallback transaction for watch indexes",
				"error", err)
			return
		}
		for _, entry := range writes {
			if err := txn.InsertWatchIndex(ctx, entry.Entry); err != nil {
				logger.Warn("Failed to insert watch index entry in fallback",
					"error", err)
			}
		}
		if err := txn.Commit(ctx); err != nil {
			logger.Warn("Failed to commit fallback watch index batch",
				"error", err)
		}
	}
}

// SubscribeWatermark creates a channel that receives watermark (safe revision) updates.
// Callers must call UnsubscribeWatermark when done to prevent leaks.
// Returns nil if RevisionSequencer is not available.
func (s *Store) SubscribeWatermark() chan int64 {
	if s.revisionSequencer == nil {
		return nil
	}
	return s.revisionSequencer.Subscribe()
}

// UnsubscribeWatermark removes a watermark subscriber channel.
// Safe to call with nil or already-unsubscribed channels.
func (s *Store) UnsubscribeWatermark(ch chan int64) {
	if s.revisionSequencer == nil || ch == nil {
		return
	}
	s.revisionSequencer.Unsubscribe(ch)
}

// GetRevisionClient returns the store's RevisionClient for revision allocation.
// This abstracts local vs. remote revision operations for multi-instance support.
// Returns nil if RevisionClient is not available (non-postgres backends).
// Thread-safe: uses RLock to allow concurrent reads during leadership transitions.
func (s *Store) GetRevisionClient() RevisionClient {
	s.revisionClientMu.RLock()
	defer s.revisionClientMu.RUnlock()
	return s.revisionClient
}

// SetRevisionClient atomically swaps the revision client.
// Called during leadership transitions to switch between local and remote clients.
// The old client is NOT closed here — the caller is responsible for closing it.
func (s *Store) SetRevisionClient(client RevisionClient) {
	s.revisionClientMu.Lock()
	defer s.revisionClientMu.Unlock()
	s.revisionClient = client
}

// SetLeaderElection sets the leader election instance for multi-instance coordination.
// Must be called before Open() if leader election is to be used.
// When set, compaction only runs on the leader instance.
func (s *Store) SetLeaderElection(le *LeaderElection) {
	s.leaderElection = le
}

// startCompactionWorker starts the background compaction worker.
// Called via OnBecomeLeader callback when this instance wins leadership.
func (s *Store) startCompactionWorker() {
	s.mu.Lock()
	defer s.mu.Unlock()

	// Already running?
	if s.compactionCancel != nil {
		return
	}

	// Start RevisionSequencer leader workers for watermark broadcasting, sequence bumping, etc.
	if s.revisionSequencer != nil {
		// ReInitialize the sequencer to reset the pending heap, query the actual
		// max committed revision, and get a fresh allocation block from the DB sequence.
		// On first startup this is redundant with Initialize() but harmless (idempotent).
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		if err := s.revisionSequencer.ReInitialize(ctx); err != nil {
			logger.Error("Failed to reinitialize revision sequencer on leadership gain", "error", err)
		}
		cancel()

		s.revisionSequencer.StartLeaderWorkers()
	}

	// Create a cancellable context for the compaction worker
	s.compactionCtx, s.compactionCancel = context.WithCancel(context.Background())

	s.wg.Add(1)
	go s.backgroundCompactionWorker(s.compactionCtx)

	logger.Info("Compaction worker started (leader)")
}

// stopCompactionWorker stops the background compaction worker.
// Called when this instance loses leadership or during shutdown.
func (s *Store) stopCompactionWorker() {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.compactionCancel != nil {
		s.compactionCancel()
		s.compactionCancel = nil
		s.compactionCtx = nil
		logger.Info("Compaction worker stopped (lost leadership)")
	}

	// Only switch to follower mode if not shutting down
	// During shutdown, we don't want to start new listeners
	if !s.closed.Load() && s.revisionSequencer != nil {
		s.revisionSequencer.StopLeaderWorkers()
		// StartFollowerListener is non-blocking (starts its own tracked goroutine internally)
		ctx := context.Background()
		if err := s.revisionSequencer.StartFollowerListener(ctx); err != nil {
			logger.Warn("Failed to start follower watermark listener", "error", err)
		}
	}
}

// startWatermarkRevisionSyncer starts a background goroutine that subscribes
// to watermark (visibleRevision) updates and advances maxCommittedRevision.
// This is essential for multi-instance support: on a follower, transactions are
// committed by the leader, so the follower's maxCommittedRevision never advances
// from local commits. The watermark is propagated via pg_notify, and this goroutine
// ensures maxCommittedRevision stays in sync so that Range/Put/Watch response
// headers report the correct cluster-wide committed revision.
func (s *Store) startWatermarkRevisionSyncer(ctx context.Context) {
	if s.revisionSequencer == nil {
		return
	}

	s.wg.Add(1)
	go s.watermarkRevisionSyncer(ctx)
}

// watermarkRevisionSyncer subscribes to watermark updates from the RevisionSequencer
// and advances maxCommittedRevision accordingly. Runs until the context is cancelled.
func (s *Store) watermarkRevisionSyncer(ctx context.Context) {
	defer s.wg.Done()

	ch := s.revisionSequencer.Subscribe()
	defer s.revisionSequencer.Unsubscribe(ch)

	for {
		select {
		case <-ctx.Done():
			return
		case watermark, ok := <-ch:
			if !ok {
				return // Channel closed
			}
			s.SetMaxCommittedRevision(watermark)
		}
	}
}

// broadcastCompaction sends a pg_notify to inform other instances of a compaction advance.
// Called after SetCompactedRevision() successfully commits the new value.
func (s *Store) broadcastCompaction(revision int64) {
	if s.pool == nil {
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	payload := fmt.Sprintf("%d", revision)
	_, err := s.pool.Exec(ctx, `SELECT pg_notify('compaction_advance', $1)`, payload)
	if err != nil {
		logger.Warn("Failed to broadcast compaction advance", "revision", revision, "error", err)
	}
}

// startCompactionListener starts a background goroutine that listens for
// compaction_advance pg_notify messages and updates the in-memory compactedRevision.
// This ensures all instances (leader and followers) stay in sync with compaction state.
// Should be called once during Open() for postgres backends.
func (s *Store) startCompactionListener(ctx context.Context) {
	if s.pool == nil {
		return
	}

	s.wg.Add(1)
	go s.listenForCompactionUpdates(ctx)
}

// listenForCompactionUpdates listens for compaction_advance notifications from PostgreSQL.
// Updates the in-memory compactedRevision when another instance advances compaction.
// Auto-reconnects on connection failures.
func (s *Store) listenForCompactionUpdates(ctx context.Context) {
	defer s.wg.Done()

	for {
		// Acquire a dedicated connection for LISTEN
		conn, err := s.pool.Acquire(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return // Context cancelled, shutting down
			}
			logger.Warn("Failed to acquire connection for compaction listener", "error", err)
			time.Sleep(time.Second)
			continue
		}

		// Clear any existing LISTEN subscriptions on this connection (defensive cleanup)
		_, _ = conn.Exec(ctx, "UNLISTEN *")

		// Subscribe to compaction notifications
		_, err = conn.Exec(ctx, "LISTEN compaction_advance")
		if err != nil {
			conn.Release()
			if ctx.Err() != nil {
				return
			}
			logger.Warn("Failed to LISTEN for compaction updates", "error", err)
			time.Sleep(time.Second)
			continue
		}

		logger.Info("Compaction listener started", "instanceID", s.instanceID)

		// Listen for notifications
		for {
			notification, err := conn.Conn().WaitForNotification(ctx)
			if err != nil {
				conn.Release()
				if ctx.Err() != nil {
					return // Context cancelled, shutting down
				}
				logger.Warn("Compaction listener error, reconnecting", "error", err)
				time.Sleep(100 * time.Millisecond)
				break // Reconnect
			}

			// Verify this is a compaction notification (defensive check)
			if notification.Channel != "compaction_advance" {
				continue
			}

			// Parse revision from payload
			var newCompactedRevision int64
			if _, err := fmt.Sscanf(notification.Payload, "%d", &newCompactedRevision); err != nil {
				logger.Warn("Invalid compaction payload", "payload", notification.Payload, "error", err)
				continue
			}

			// Update local compacted revision if it advanced
			currentCompacted := atomic.LoadInt64(&s.compactedRevision)
			if newCompactedRevision > currentCompacted {
				atomic.StoreInt64(&s.compactedRevision, newCompactedRevision)

				if logger.IsDebug() {
					logger.Debug("Compacted revision updated from notification",
						"oldCompactedRevision", currentCompacted,
						"newCompactedRevision", newCompactedRevision,
						"instanceID", s.instanceID)
				}
			}
		}
	}
}

// RangeLatestMultiplexed performs a range query using the ReadBatcher for reduced connection overhead.
// If the ReadBatcher is not available, falls back to the snapshot path.
// Returns (entries, count, hasMore, error).
func (s *Store) RangeLatestMultiplexed(ctx context.Context, opts *backend.RangeQueryOptions) ([]backend.LatestEntry, int64, bool, error) {
	if s.readBatcher == nil {
		// Fallback to snapshot path
		return s.rangeLatestViaSnapshot(ctx, opts)
	}

	query := RangeQuery{
		StartKey:          opts.StartKey,
		EndKey:            opts.EndKey,
		Limit:             opts.Limit,
		MinModRevision:    opts.MinModRevision,
		MaxModRevision:    opts.MaxModRevision,
		MinCreateRevision: opts.MinCreateRevision,
		MaxCreateRevision: opts.MaxCreateRevision,
		SortTarget:        opts.SortTarget,
		SortOrder:         opts.SortOrder,
		CountOnly:         opts.CountOnly,
	}

	return s.readBatcher.Submit(ctx, query)
}

// rangeLatestViaSnapshot performs a range query using a snapshot (fallback path).
func (s *Store) rangeLatestViaSnapshot(ctx context.Context, opts *backend.RangeQueryOptions) ([]backend.LatestEntry, int64, bool, error) {
	snapshot, err := s.backend.GetSnapshot(ctx)
	if err != nil {
		return nil, 0, false, err
	}
	defer snapshot.Close()

	return snapshot.RangeLatestWithOptions(ctx, opts)
}

// GetEventsOrderedStateless fetches events by their IDs using the event fetch batcher or
// a stateless snapshot, with the event cache layer.
// This is used for the multiplexed range query path where we don't have a transaction snapshot.
// Returns events in the same order as the input entries (filtered for tombstones).
func (s *Store) GetEventsOrderedStateless(ctx context.Context, entries []backend.LatestEntry) ([]*backend.Event, error) {
	// Prefer the batched path — submits to EventFetchBatcher, no connection acquired per call.
	if batchBackend, ok := s.backend.(backend.EventBatchBackend); ok {
		fetcher := &BatcherEventFetcher{batchBackend: batchBackend}
		cache := NewEventCache(s)
		return cache.GetEventsOrdered(ctx, fetcher, entries)
	}

	// Fallback to stateless snapshot path (acquires a connection per call).
	fetcher, err := s.GetStatelessEventFetcher(ctx)
	if err != nil {
		return nil, err
	}
	if fetcher == nil {
		// Stateless snapshots not supported - fallback to regular snapshot
		snapshot, err := s.backend.GetSnapshot(ctx)
		if err != nil {
			return nil, err
		}
		defer snapshot.Close()

		serverSnapshot := NewSnapshot(s.namespace, snapshot, s)
		return serverSnapshot.GetEventsOrdered(ctx, entries)
	}
	defer fetcher.Close()

	// Use the EventCache with the stateless fetcher
	cache := NewEventCache(s)
	return cache.GetEventsOrdered(ctx, fetcher, entries)
}
