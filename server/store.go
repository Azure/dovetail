package server

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/backend/postgres"
	"github.com/Azure/dovetail/pkg/bitcache"
	"github.com/Azure/dovetail/pkg/logger"
	"github.com/Azure/dovetail/pkg/partmap"

	goflake "github.com/davidnarayan/go-flake"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/smallnest/queue"

	"go.etcd.io/etcd/api/v3/mvccpb"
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
	Snapshot(ctx context.Context) (*Snapshot, error)

	// Compaction
	CompactEvents(ctx context.Context, compactedRevision int64) error

	// Watch registry methods
	RegisterExactWatch(key []byte)
	RegisterPrefixWatch(prefix []byte)
	RegisterRangeWatch(start, end []byte)
	UnregisterExactWatch(key []byte)
	UnregisterPrefixWatch(prefix []byte)
	UnregisterRangeWatch(start, end []byte)
	WatchRegistryStats() WatchStats
}

type KeyGetter interface {
	AppliedRevision() int64
	Get(ctx context.Context, key []byte) ([]byte, error)
	GetLease(ctx context.Context, id int64) (int64, int64, error)
	GetAtRevision(ctx context.Context, key []byte, revision int64) (*mvccpb.Event, error)
	RangeAtRevision(ctx context.Context, key []byte, end []byte, revision int64, f func(key []byte, event *mvccpb.Event) (bool, error)) error
	GetLatest(ctx context.Context, key []byte) (*mvccpb.Event, error)
	RangePrefix(ctx context.Context, key []byte, fn func(key []byte, packed PackedRevisionEntry) (bool, error)) error
	Range(ctx context.Context, minKey, maxKey []byte, fn func(key []byte, event *mvccpb.Event) (bool, error)) error
}

type Revisioner interface {
	Revision() int64
	CompactedRevision() int64
	AppliedRevision() int64
}

type Snapshotter interface {
	Snapshot(ctx context.Context) (*Snapshot, error)
}

type Store struct {
	backend    backend.Backend
	namespace  string
	instanceID string // Unique identifier for this instance in the cluster

	cancelFn context.CancelFunc

	mu sync.RWMutex
	wg sync.WaitGroup

	// Watch registry for managing watch patterns and writing watch indexes
	watchRegistry *WatchRegistry

	// Per-pattern locks for serializing sequence allocation to reduce CAS contention
	seqLocks   map[string]*sync.Mutex
	seqLocksMu sync.Mutex

	flake *goflake.Flake
	// Pattern sequencers for assigning watch event sequence numbers using the backend sequences
	// These are shared across transactions for efficiency
	patternSequencers   map[string]backend.Sequencer
	patternSequencersMu sync.RWMutex

	// Sharded priority queue for transaction ordering by revision
	// txns *pq.ShardedPriorityQueue
	txns *queue.LKQueue[*Transaction]

	cache *partmap.Map[[]byte]

	// Maximum revision that has been committed to the backend for this instance
	// This is used by EnsureReadConsistency to wait only for revisions that have
	// actually been committed, avoiding waiting for uncommitted future revisions
	maxCommittedRevision int64

	// Minimum revision currently stored in the index (populated at startup from DiskIndex)
	// This is used during compaction to avoid scanning below this revision
	minRevision int64

	// Compacted revision cached in memory for fast access
	compactedRevision int64

	// Callback to notify when a backend transaction is committed
	// This is used to trigger the broadcaster to immediately process new events
	notifyCommitFn func()

	// test hook: if non-nil, used to persist compacted revision instead of real txn logic
	setCompactedRevisionFn func(ctx context.Context, revision int64) error

	// Bitcache for disk-backed caching
	bitcache bitcache.Cache[[]byte]
	// Cache configuration
	cacheDir         string
	cacheMemorySize  int64
	cacheSegmentSize int64

	// Async watch index write channel
	// Watch index writes are queued here and processed by a background worker
	// to remove write latency from the commit critical path
	watchIndexCh chan []WatchIndexWrite

	// ReadBatcher for batching range queries
	readBatcher *ReadBatcher

	// RevisionSequencer for in-memory revision allocation and watermark tracking.
	// Replaced the WatermarkManager with in-memory block allocation and range tracking.
	// Only allocates blocks from DB, all range state is tracked in memory.
	revisionSequencer *RevisionSequencer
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

	flake, err := goflake.New()
	if err != nil {
		panic(fmt.Sprintf("failed to create flake generator: %v", err))
	}

	store := &Store{
		backend:           be,
		namespace:         namespace,
		instanceID:        instanceID,
		txns:              queue.NewLKQueue[*Transaction](),
		seqLocks:          make(map[string]*sync.Mutex),
		patternSequencers: make(map[string]backend.Sequencer),
		flake:             flake,
		cache:             partmap.NewMap[[]byte](1024),
		cacheDir:          cacheDir,
		cacheMemorySize:   cacheMemorySize,
		cacheSegmentSize:  cacheSegmentSize,
		watchIndexCh:      make(chan []WatchIndexWrite, 10000), // Large buffer for async watch writes
	}

	// Create watch registry with cluster coordination
	store.watchRegistry = NewWatchRegistry(store, instanceID, namespace)

	return store
}

func (s *Store) Revision() int64 {
	// Return the maximum committed revision - this is the highest revision
	// that has been successfully committed to the backend
	return s.MaxCommittedRevision()
}

func (s *Store) NextRevision() (int64, int64, error) {
	// Use RevisionSequencer for revision allocation if available
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return s.revisionSequencer.NextRevision(ctx)
}

func (s *Store) MaxCommittedRevision() int64 {
	return atomic.LoadInt64(&s.maxCommittedRevision)
}

func (s *Store) MinRevision() int64 {
	return atomic.LoadInt64(&s.minRevision)
}

// SafeRevision returns the highest revision where all revisions <= it have completed.
// Events at or below this revision are guaranteed to have all lower revisions committed.
// This is used by the broadcaster to determine which events are safe to deliver.
func (s *Store) SafeRevision() int64 {
	return s.revisionSequencer.SafeRevision()
}

// RevisionSequencer returns the store's revision sequencer.
// Used for testing and diagnostics.
func (s *Store) RevisionSequencer() *RevisionSequencer {
	return s.revisionSequencer
}

func (s *Store) SetMaxCommittedRevision(revision int64) {
	// Update maxCommittedRevision after successful commit
	for {
		current := atomic.LoadInt64(&s.maxCommittedRevision)
		if revision <= current || atomic.CompareAndSwapInt64(&s.maxCommittedRevision, current, revision) {
			break
		}
	}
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

	var minRevision int64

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

		// Get min revision using efficient aggregate query
		if minRev, err := pgSnapshot.GetMinRevision(ctx); err == nil && minRev > 0 {
			minRevision = minRev
			atomic.StoreInt64(&s.minRevision, minRevision)
			logger.InfoContext(ctx, "Initialized minRevision from backend (postgres)",
				"minRevision", minRevision)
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
		"minRevision", minRevision,
		"revision", s.Revision(),
		"compactedRevision", compactedRev)

	// Close snapshot before partition maintenance to release ACCESS SHARE locks on kv_events.
	// CREATE TABLE ... PARTITION OF requires ACCESS EXCLUSIVE lock, which would deadlock
	// if the snapshot's REPEATABLE READ transaction still holds ACCESS SHARE locks.
	// Close() is idempotent, so the deferred close is safe as a fallback.
	snapshot.Close()

	ctx, cancelFn := context.WithCancel(ctx)
	s.cancelFn = cancelFn

	// Initialize RevisionSequencer for postgres backends
	// Uses in-memory block allocation and range tracking for high performance.
	// Only allocates blocks from DB, all range state is tracked in memory.
	if pgBackend, ok := s.backend.(*postgres.Backend); ok {
		// Sync event_id sequence to match actual data before any writes.
		// This handles cases where the sequence state doesn't match the data
		// (e.g., after compaction, restore, or crash recovery).
		syncSequenceStart := time.Now()
		if err := pgBackend.SyncEventIDSequence(ctx); err != nil {
			return fmt.Errorf("failed to sync event_id sequence: %w", err)
		}
		logger.InfoContext(ctx, "Store opened", "section", "sync_sequence", "duration", time.Since(syncSequenceStart))

		// Sync partition metadata with actual postgres partitions.
		// This handles cases where kv_partitions metadata got out of sync with actual
		// partitions (e.g., from partial failures in CreatePartition or DropPartition).
		syncPartitionsStart := time.Now()
		if err := pgBackend.SyncPartitionMetadata(ctx); err != nil {
			return fmt.Errorf("failed to sync partition metadata: %w", err)
		}
		logger.InfoContext(ctx, "Store opened", "section", "sync_partition_metadata", "duration", time.Since(syncPartitionsStart))

		revisionSequencerStart := time.Now()
		s.revisionSequencer = NewRevisionSequencer(pgBackend.GetPool(), s.instanceID)
		if err := s.revisionSequencer.Initialize(ctx); err != nil {
			return fmt.Errorf("failed to initialize revision sequencer: %w", err)
		}
		if err := s.revisionSequencer.Start(ctx); err != nil {
			return fmt.Errorf("failed to start revision sequencer: %w", err)
		}
		logger.InfoContext(ctx, "Store opened", "section", "revision_sequencer", "duration", time.Since(revisionSequencerStart))

		// Ensure partitions are adequate before accepting writes
		maintainPartitionsStart := time.Now()
		s.maintainPartitions(ctx)
		logger.InfoContext(ctx, "Store opened", "section", "maintain_partitions", "duration", time.Since(maintainPartitionsStart))
	}

	// Initialize bitcache if cache directory is configured
	if s.cacheDir != "" {
		bitcacheStart := time.Now()
		// Create cache directory if it doesn't exist
		if err := os.MkdirAll(s.cacheDir, 0755); err != nil {
			return fmt.Errorf("failed to create cache directory: %w", err)
		}

		// Configure bitcache (Pebble-based)
		cacheConfig := bitcache.DiskCacheConfig{
			MaxDiskUsage: 10 * 1024 * 1024 * 1024, // 10GB max disk usage
		}

		// Create bitcache with ByteSliceMarshaler for []byte values
		cache, err := bitcache.NewDiskCacheWithConfig(s.cacheDir, cacheConfig, bitcache.ByteSliceMarshaler{})
		if err != nil {
			return fmt.Errorf("failed to create bitcache: %w", err)
		}
		s.bitcache = cache

		memCache, err := bitcache.NewMemCache[[]byte](cache, bitcache.MemCacheConfig{
			MaxMemoryBytes: s.cacheMemorySize,
			EvictionPolicy: bitcache.EvictionLFU,
			ShardCount:     128,
			// CopyValue copies byte slices before storing, allowing callers to
			// return serialization buffers to the pool after Set/BatchSet returns.
			CopyValue: func(v []byte) []byte {
				return append([]byte(nil), v...)
			},
		})
		if err != nil {
			return fmt.Errorf("failed to create bitcache: %w", err)
		}
		s.bitcache = memCache
		logger.InfoContext(ctx, "Store opened", "section", "bitcache", "duration", time.Since(bitcacheStart))
	}

	// Note: WatchRegistry.Start() is called later in server.go after callbacks are set

	// Start background compaction worker
	s.wg.Add(1)
	go s.backgroundCompactionWorker(ctx)

	// Start async watch index worker
	s.wg.Add(1)
	go s.watchIndexWorker(ctx)

	return nil
}

func (s *Store) Close() error {
	// Stop watch registry first
	if err := s.watchRegistry.Stop(); err != nil {
		logger.Error("Failed to stop watch registry", "error", err)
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

	// Close all sequencers to unblock any pending Next() calls
	s.patternSequencersMu.Lock()
	for _, seq := range s.patternSequencers {
		if err := seq.Close(); err != nil {
			logger.Error("Failed to close sequencer", "error", err)
		}
	}
	s.patternSequencers = make(map[string]backend.Sequencer) // Clear the map
	s.patternSequencersMu.Unlock()

	// Close the backend BEFORE waiting for goroutines to allow pending
	// queries to be cancelled. This is critical for backends like PostgreSQL
	// where queries use the backend's context for cancellation.
	if err := s.backend.Close(); err != nil {
		logger.Error("Failed to close backend", "error", err)
	}

	// Wait for background workers to finish
	s.wg.Wait()

	// Close bitcache if initialized
	if s.bitcache != nil {
		if err := s.bitcache.Close(); err != nil {
			logger.Error("Failed to close bitcache", "error", err)
		}
	}

	return nil
}

// Begin creates a transaction with a backend transaction.
// Note: Revision allocation is now handled by the caller (executeBatchGroup),
// which allocates revisions per-command and tracks them for commit/abandon.
func (s *Store) Begin(ctx context.Context) (*Transaction, error) {
	return s.BeginWithRevision(ctx, 0) // revision 0 = placeholder, will be set per-command
}

// BeginWithRevision creates a transaction with a pre-allocated revision.
// This is used when revisions are allocated in batch for better performance.
//
// With the RevisionSequencer, revisions are allocated from ranges and the watermark
// advances when ranges are committed. Individual revision tracking is not needed.
func (s *Store) BeginWithRevision(ctx context.Context, revision int64) (*Transaction, error) {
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
		txnCache:           partmap.NewMap[[]byte](1),
		store:              s,
		pendingLatest:      make(map[string]*pendingEntry, 16), // Pre-size to reduce rehashing
		queuedEntries:      make([]queuedEntry, 0, 64),         // Pre-allocate for typical batch size
	}

	return t, nil
}

// getSnapshot returns a read-only snapshot for reading data without seeing uncommitted writes.
// Snapshots provide proper read isolation and don't interfere with the write transaction pool.
// Callers MUST call Close() on the returned snapshot when done.
func (s *Store) getSnapshot(ctx context.Context) (backend.Snapshot, error) {
	return s.backend.GetSnapshot(ctx)
}

// SequencerFactory is an interface for backends that can create native sequencers
type SequencerFactory interface {
	// GetPool returns the connection pool for creating native sequencers
	GetPool() *pgxpool.Pool
}

// getOrCreateSequencer returns an existing sequencer or creates a new one.
// This method is thread-safe and uses double-checked locking for efficiency.
// Uses seqKey directly as the cache key since it already contains all pattern information.
func (s *Store) getOrCreateSequencer(seqKey []byte) (backend.Sequencer, error) {
	seqKeyStr := string(seqKey)

	// Fast path: check if sequencer already exists
	s.patternSequencersMu.RLock()
	if seq, ok := s.patternSequencers[seqKeyStr]; ok {
		s.patternSequencersMu.RUnlock()
		return seq, nil
	}
	s.patternSequencersMu.RUnlock()

	// Slow path: create new sequencer
	s.patternSequencersMu.Lock()
	defer s.patternSequencersMu.Unlock()

	// Double-check after acquiring write lock
	if seq, ok := s.patternSequencers[seqKeyStr]; ok {
		return seq, nil
	}

	var seq backend.Sequencer
	var err error

	// Try to create a native sequencer based on backend type
	switch be := s.backend.(type) {
	case *postgres.Backend:
		// PostgreSQL backend - use batching sequencer for reduced connection pressure
		// The batching sequencer pre-allocates ranges of sequence values,
		// reducing DB calls from 1-per-revision to 1-per-batch (default 1000)
		seq, err = postgres.NewBatchingSequencer(be.GetPool(), seqKey, postgres.DefaultBatchingSequencerConfig())
		if err != nil {
			return nil, fmt.Errorf("failed to create postgres batching sequencer: %w", err)
		}

	default:
		// Fallback: try CAS-based sequencer for backends that support it
		return nil, fmt.Errorf("backend does not support sequencer creation")
	}

	// Cache the sequencer
	s.patternSequencers[seqKeyStr] = seq

	return seq, nil
}

// NextSequence allocates and returns the next sequence number for a pattern.
// This method is thread-safe and reuses sequencers across transactions for efficiency.
func (s *Store) NextSequence(seqKey []byte) (uint64, error) {
	return uint64(s.flake.NextId()), nil
	// seq, err := s.getOrCreateSequencer(seqKey)
	// if err != nil {
	// 	return 0, err
	// }
	// return seq.Next(context.Background())
}

// GetCurrentSequence returns the current sequence number for a pattern.
// Creates a sequencer if one doesn't exist yet, which will load the current value from the backend.
func (s *Store) GetCurrentSequence(seqKey []byte) uint64 {
	seq, err := s.getOrCreateSequencer(seqKey)
	if err != nil {
		// If we can't create a sequencer, return 0
		return 0
	}
	return seq.Current()
}

func (s *Store) Snapshot(ctx context.Context) (*Snapshot, error) {
	snapshot, err := s.backend.GetSnapshot(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get snapshot: %w", err)
	}
	return NewSnapshot(s.namespace, snapshot, s), nil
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

func (s *Store) CompactedRevision() int64 {
	return atomic.LoadInt64(&s.compactedRevision)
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

	// Clean up old watch index entries using a separate write transaction.
	// This is non-fatal - we log warnings but don't fail the compaction.
	watchIndexCtx, watchIndexCancel := context.WithTimeout(ctx, 500*time.Millisecond)
	watchIndexTxn, err := s.backend.Begin(watchIndexCtx)
	watchIndexCancel()
	if err == nil {
		_, err := watchIndexTxn.DeleteWatchIndexByRevision(ctx, revision)
		if err != nil {
			watchIndexTxn.Rollback()
			logger.WarnContext(ctx, "Failed to cleanup watch index entries",
				"compactRevision", revision,
				"error", err)
		} else {
			if commitErr := watchIndexTxn.Commit(ctx); commitErr != nil {
				logger.WarnContext(ctx, "Failed to commit watch index cleanup",
					"compactRevision", revision,
					"error", commitErr)
			}
		}
	}

	return nil
}

// Watch Registry Methods
// These methods expose the watch registry for managing watch patterns

// RegisterExactWatch registers an exact key watch pattern
func (s *Store) RegisterExactWatch(key []byte) {
	s.watchRegistry.RegisterExact(key)
}

// RegisterPrefixWatch registers a prefix watch pattern
func (s *Store) RegisterPrefixWatch(prefix []byte) {
	s.watchRegistry.RegisterPrefix(prefix)
}

// RegisterRangeWatch registers a range watch pattern
func (s *Store) RegisterRangeWatch(start, end []byte) {
	s.watchRegistry.RegisterRange(start, end)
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

// Cache helper methods

// GetFromCache attempts to retrieve a value from the cache using int64 event ID as key
// Returns the value and a boolean indicating if it was found
func (s *Store) GetFromCache(eventID int64) ([]byte, bool) {
	if s.bitcache == nil {
		return nil, false
	}

	value, err := s.bitcache.Get(eventID)
	if errors.Is(err, bitcache.ErrKeyNotFound) {
		return nil, false
	} else if err != nil {
		// Key not found or cache error
		return nil, false
	}

	return value, true
}

// SetInCache stores a value in the cache using int64 event ID as key
func (s *Store) SetInCache(eventID int64, value []byte) error {
	if s.bitcache == nil {
		return nil
	}

	return s.bitcache.Set(eventID, value)
}

// BatchGetFromCache retrieves multiple values from the cache in a single batch operation
// Returns values and found flags for each event ID
func (s *Store) BatchGetFromCache(eventIDs []int64) ([][]byte, []bool) {
	if s.bitcache == nil {
		found := make([]bool, len(eventIDs))
		return make([][]byte, len(eventIDs)), found
	}

	values, errs := s.bitcache.BatchGet(eventIDs)
	found := make([]bool, len(eventIDs))
	for i, err := range errs {
		found[i] = err == nil
	}
	return values, found
}

// CacheStats returns statistics about the cache
func (s *Store) CacheStats() bitcache.Stats {
	if s.bitcache == nil {
		return bitcache.Stats{}
	}

	return s.bitcache.Stats()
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

// Close releases the underlying snapshot connection.
func (f *StatelessEventFetcher) Close() error {
	return f.snap.Close()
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

// watchIndexWorker processes watch index writes in the background.
// This removes watch index write latency from the commit critical path.
func (s *Store) watchIndexWorker(ctx context.Context) {
	defer s.wg.Done()

	// Batch buffer for accumulating writes
	batch := make([]WatchIndexWrite, 0, 1000)
	ticker := time.NewTicker(5 * time.Millisecond)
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
			if len(batch) >= 1000 {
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
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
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

// GetRevisionSequencer returns the store's RevisionSequencer for direct access.
// This is used by the broadcaster for watermark notifications.
// Returns nil if RevisionSequencer is not available (non-postgres backends).
func (s *Store) GetRevisionSequencer() *RevisionSequencer {
	return s.revisionSequencer
}

// SubscribeToWatermark creates a new channel that receives watermark updates.
// Returns nil if RevisionSequencer is not available (non-postgres backends).
// Callers must call UnsubscribeFromWatermark when done to prevent leaks.
func (s *Store) SubscribeToWatermark() chan int64 {
	if s.revisionSequencer == nil {
		return nil
	}
	return s.revisionSequencer.Subscribe()
}

// UnsubscribeFromWatermark removes a subscriber channel and closes it.
// Safe to call with nil or if RevisionSequencer is not available.
func (s *Store) UnsubscribeFromWatermark(ch chan int64) {
	if s.revisionSequencer == nil || ch == nil {
		return
	}
	s.revisionSequencer.Unsubscribe(ch)
}
