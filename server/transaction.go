package server

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/backend/postgres"
	"github.com/Azure/dovetail/pkg/logger"
	"github.com/Azure/dovetail/pkg/partmap"

	"github.com/oklog/ulid/v2"
	"go.etcd.io/etcd/api/v3/mvccpb"
)

// Pools for reducing allocations during transaction commit.
// These pools hold slices that are allocated on every commit and can be reused.
var (
	// eventDataPool holds []*backend.Event slices for collecting event data
	eventDataPool = sync.Pool{
		New: func() interface{} {
			s := make([]*backend.Event, 0, 64)
			return &s
		},
	}

	// watchIndexWritesPool holds []WatchIndexWrite slices for watch index operations
	watchIndexWritesPool = sync.Pool{
		New: func() interface{} {
			s := make([]WatchIndexWrite, 0, 192) // 64 * 3 typical multiplier
			return &s
		},
	}
)

// KVTxn defines the subset of backend transaction methods used by Transaction.
// Using an interface here allows tests to provide fake implementations.
type KVTxn interface {
	Set(key, value []byte) error
	Get(ctx context.Context, key []byte) ([]byte, error)
	Delete(key []byte) error
	Commit(ctx context.Context) error
	Rollback() error
	Iter(start, end []byte) (backend.Iterator, error)
}

// IndexTxn defines the subset of index transaction methods used by Transaction.
// This allows tests to provide fake index transactions.
type IndexTxn interface {
	Set(key []byte, revision, createRevision, modRevision, version, lease int64, eventKey []byte, eventType mvccpb.Event_EventType, value []byte)
	Commit(ctx context.Context) error
	Rollback(ctx context.Context) error
}

// queuedEntry represents an entry that will be converted to operations during commit
type queuedEntry struct {
	key    []byte         // The key this entry belongs to
	keyStr string         // Pre-converted string representation to avoid repeated allocations
	entry  *RevisionEntry // The revision entry (unpacked)
}

// pendingEntry represents a pending write for same-key tracking within a batch
type pendingEntry struct {
	key     []byte
	entry   *RevisionEntry // The revision entry (unpacked)
	version int64
}

// watchMatch represents a deferred watch index operation
type watchMatch struct {
	key     []byte
	entry   RevisionEntry
	matches []WatchIndexKey
}

// pendingLeaseGrant represents a lease grant queued for commit
type pendingLeaseGrant struct {
	leaseID    int64
	ttlSeconds int32
}

type Transaction struct {
	namespace string

	mu sync.RWMutex

	// Revision is the revision number assigned to this transaction
	revision int64

	// Buffer of index entries for write coalescing
	entries []RevisionEntry

	// Queued entries to process at commit time (before generating operations)
	queuedEntries []queuedEntry

	// Watch registry for matching watch patterns and writing watch indexes
	watchRegistry *WatchRegistry

	// Pre-allocated watch sequences (allocated before backend txn to ensure revision/sequence ordering)
	allocatedSequences map[string]uint64 // Maps pattern key to its final (highest) sequence
	patternSeqKeys     map[string][]byte // Maps pattern key to its sequence key

	// Watch matches deferred until commit
	watchMatches []watchMatch

	committed chan struct{}

	// finalized indicates commit or rollback has been called
	finalized int64

	transactionManager interface {
		NextSequence(seqKey []byte) (uint64, error)
		SetMaxCommittedRevision(revision int64)
	}

	// Backend transaction - created when Transaction is created
	// All commands in a batch share the same Transaction and thus the same backend transaction
	backendTxn backend.Txn

	// Store reference for accessing cache
	store *Store

	txnCache *partmap.Map[[]byte]

	// pendingLatest tracks the most recent pending write for each key within a batch.
	// This allows same-key writes to see each other's updates for version/PrevKv calculation.
	pendingLatest map[string]*pendingEntry

	// prefetchedData holds pre-computed version data for each key to avoid GetLatest() calls
	prefetchedData map[string]*PrefetchedData

	// pendingCacheWrites holds event cache entries to be written async after commit.
	// This removes synchronous cache writes from the commit critical path.
	// Key is the int64 event ID, Value is the serialized event data.
	pendingCacheWrites []struct {
		Key   int64
		Value []byte
	}

	// pendingLeaseGrants holds lease grants queued for commit.
	pendingLeaseGrants []pendingLeaseGrant

	// pendingLeaseKeepalives holds lease keepalives queued for commit.
	pendingLeaseKeepalives []int64

	// pendingLeaseDeletes holds lease deletes queued for commit.
	pendingLeaseDeletes []int64
}

// GetWatchRegistry returns the watch registry
func (t *Transaction) GetWatchRegistry() *WatchRegistry {
	return t.watchRegistry
}

// GetNamespace returns the namespace
func (t *Transaction) GetNamespace() string {
	return t.namespace
}

// GetRevision returns the revision number assigned to this transaction
func (t *Transaction) GetRevision() int64 {
	return t.revision
}

func (t *Transaction) RangePrefix(ctx context.Context, key []byte, fn func(key []byte, packed PackedRevisionEntry) (bool, error)) error {
	snapshot := NewSnapshot(t.namespace, NewTxnSnapshotAdapter(t.backendTxn), t.store)
	return snapshot.RangePrefix(ctx, key, fn)
}

func (t *Transaction) Range(ctx context.Context, minKey, maxKey []byte, fn func(key []byte, entry PackedRevisionEntry) (bool, error)) error {
	snapshot := NewSnapshot(t.namespace, NewTxnSnapshotAdapter(t.backendTxn), t.store)
	return snapshot.Range(ctx, minKey, maxKey, fn)
}

func (t *Transaction) GetAtRevision(ctx context.Context, key []byte, revision int64) (*mvccpb.Event, error) {
	snapshot := NewSnapshot(t.namespace, NewTxnSnapshotAdapter(t.backendTxn), t.store)
	return snapshot.GetAtRevision(ctx, key, revision)
}

// QueryDeleteCandidates returns metadata for keys in a range that can be deleted.
// This uses SQL pushdown to efficiently query only the metadata needed for deletes.
func (t *Transaction) QueryDeleteCandidates(ctx context.Context, startKey, endKey []byte, needPrevKv bool, limit int64) ([]backend.DeleteCandidate, bool, error) {
	return t.backendTxn.QueryDeleteCandidates(ctx, startKey, endKey, needPrevKv, limit)
}

// ForEachDeleteCandidate streams delete candidates via callback to avoid loading all into memory.
func (t *Transaction) ForEachDeleteCandidate(ctx context.Context, startKey, endKey []byte, needPrevKv bool, fn func(c *backend.DeleteCandidate) bool) (int64, error) {
	return t.backendTxn.ForEachDeleteCandidate(ctx, startKey, endKey, needPrevKv, fn)
}

func (t *Transaction) SetEvent(key []byte, packed PackedRevisionEntry, revision int64) error {
	re, err := packed.Unpack()
	if err != nil {
		return err
	}
	return t.SetEventDirect(key, re, revision)
}

// SetEventDirect queues a RevisionEntry directly without pack/unpack overhead.
// This is more efficient when you already have a RevisionEntry and don't need
// to serialize it first (e.g., during DeleteRange operations).
func (t *Transaction) SetEventDirect(key []byte, re *RevisionEntry, revision int64) error {
	// Queue the entry for processing during commit
	// We copy the key to ensure it's not mutated by the caller
	keyCopy := append([]byte{}, key...)
	// Convert to string once and reuse to avoid repeated allocations
	keyStr := string(keyCopy)
	t.queuedEntries = append(t.queuedEntries, queuedEntry{
		key:    keyCopy,
		keyStr: keyStr,
		entry:  re,
	})

	// Track this write in pendingLatest so subsequent same-key writes in this batch
	// can see the updated version and compute correct PrevKv
	t.pendingLatest[keyStr] = &pendingEntry{
		key:     keyCopy,
		entry:   re,
		version: re.Version,
	}

	return nil
}

// parseWatchPattern extracts pattern type and data from a sequence key.
// SeqKey format: /watch/seq/<pattern_type:1><pattern_data>
// Namespace is handled by keyspaces, not included in keys.
func (t *Transaction) parseWatchPattern(seqKey []byte) (WatchPatternType, []byte, error) {
	// Expected prefix: "/watch/seq/" (11 bytes)
	const seqPrefix = "/watch/seq/"
	const prefixLen = 11

	if len(seqKey) < prefixLen+1 {
		return 0, nil, errors.New("invalid sequence key: too short")
	}

	// Verify the prefix
	if string(seqKey[:prefixLen]) != seqPrefix {
		return 0, nil, errors.New("invalid sequence key: wrong prefix")
	}

	patternType := WatchPatternType(seqKey[prefixLen])
	patternData := seqKey[prefixLen+1:]

	return patternType, patternData, nil
}

// parseRangePattern decodes length-prefixed range pattern into start and end keys.
// Format: <start_len:2><start><end_len:2><end>
// This avoids issues when keys contain "/" or other special characters.
func parseRangePattern(patternData []byte) ([]byte, []byte, error) {
	return decodeRangePattern(patternData)
}

// collectWatchIndexWrites generates watch index writes for the kv_watch_index table.
// This returns WatchIndexEntry structs that will be written to the relational table.
func (t *Transaction) collectWatchIndexWrites(key []byte, entry *RevisionEntry) []WatchIndexWrite {
	// Match watch patterns for this key
	matches := t.watchRegistry.Match(t.namespace, key)
	if len(matches) == 0 {
		return nil
	}

	writes := make([]WatchIndexWrite, 0, len(matches))

	// Generate watch index entries for each matching pattern
	for _, match := range matches {
		// Get the next sequence for this pattern
		sequence, err := t.transactionManager.NextSequence(match.SeqKey)
		if err != nil {
			logger.Warn("Failed to get next sequence, skipping watch index",
				"pattern", match.PatternKey,
				"error", err)
			continue
		}

		// Parse pattern type and data from the sequence key
		patternType, patternData, err := t.parseWatchPattern(match.SeqKey)
		if err != nil {
			logger.Warn("Invalid pattern key, skipping watch index",
				"pattern", match.PatternKey,
				"error", err)
			continue
		}

		// Convert internal pattern type to backend pattern type
		var backendPatternType backend.WatchPatternType
		switch patternType {
		case WatchPatternExact:
			backendPatternType = backend.WatchPatternExact
		case WatchPatternPrefix:
			backendPatternType = backend.WatchPatternPrefix
		case WatchPatternRange:
			backendPatternType = backend.WatchPatternRange
		default:
			logger.Warn("Unknown pattern type, skipping watch index",
				"patternType", patternType,
				"pattern", match.PatternKey)
			continue
		}

		// Convert event type
		var eventType backend.EventType
		if entry.Type == mvccpb.DELETE {
			eventType = backend.EventTypeDelete
		} else {
			eventType = backend.EventTypePut
		}

		// Build the watch index entry with typed fields
		indexEntry := &backend.WatchIndexEntry{
			PatternType:    backendPatternType,
			PatternKey:     append([]byte{}, patternData...),
			Revision:       entry.Revision,
			Sequence:       int64(sequence),
			EventKey:       append([]byte{}, key...),
			EventType:      eventType,
			EventValue:     entry.Value, // For DELETE events, contains the previous value for PrevKv fallback
			CreateRevision: entry.CreateRevision,
			ModRevision:    entry.ModRevision,
			Version:        entry.Version,
			LeaseID:        entry.Lease,
			EventID:        entry.EventID,
			PrevEventID:    entry.PrevEventID,
		}

		// Collect watch index write
		writes = append(writes, WatchIndexWrite{
			Entry: indexEntry,
		})

		if logger.IsDebug() {
			logger.Debug("Queueing watch index write",
				"key", string(entry.Key),
				"revision", entry.Revision,
				"eventType", entry.Type,
				"patternKey", match.PatternKey,
				"sequence", sequence)
		}
	}

	return writes
}

func (t *Transaction) Commit(ctx context.Context) error {
	if !atomic.CompareAndSwapInt64(&t.finalized, 0, 1) {
		return nil
	}

	// Check if using pipelined transaction (BEGIN/COMMIT in batch)
	pipelinedTxn, isPipelined := t.backendTxn.(backend.PipelinedTxn)

	// Build the commit request
	req, eventData := t.buildCommitRequest()

	// Nothing to commit?
	if req.IsEmpty() {
		t.releaseConnection(isPipelined, pipelinedTxn)
		return t.postCommit(nil, eventData)
	}

	// Execute the batch commit through the backend
	result, err := t.backendTxn.CommitBatch(ctx, req)
	if err != nil {
		// Check for partition exhaustion error and attempt recovery
		if backend.IsPartitionError(err) {
			t.handlePartitionError(ctx, err, req)
		}

		t.releaseConnection(isPipelined, pipelinedTxn)
		return err
	}

	// Update event IDs in eventData for cache writes
	for i, eventID := range result.EventIDs {
		if i < len(eventData) && eventData[i] != nil {
			eventData[i].EventID = eventID
		}
	}

	t.releaseConnection(isPipelined, pipelinedTxn)
	return t.postCommit(result, eventData)
}

// buildCommitRequest converts queued entries into a CommitBatchRequest.
// Returns the request and a slice of event data for cache writes.
func (t *Transaction) buildCommitRequest() (*backend.CommitBatchRequest, []*backend.Event) {
	// Get watch index writes from pool
	watchIndexWritesPtr := watchIndexWritesPool.Get().(*[]WatchIndexWrite)
	watchIndexWrites := (*watchIndexWritesPtr)[:0]
	defer func() {
		for i := range watchIndexWrites {
			watchIndexWrites[i] = WatchIndexWrite{}
		}
		*watchIndexWritesPtr = watchIndexWrites[:0]
		watchIndexWritesPool.Put(watchIndexWritesPtr)
	}()

	// Get event data from pool
	eventDataPtr := eventDataPool.Get().(*[]*backend.Event)
	eventData := (*eventDataPtr)[:0]
	// Note: eventData ownership transfers to caller, so we don't defer put it back

	// Build events
	events := make([]backend.EventWrite, 0, len(t.queuedEntries))
	for _, qe := range t.queuedEntries {
		ev := backend.EventWrite{
			Key:            qe.key,
			Value:          qe.entry.Value,
			Revision:       qe.entry.Revision,
			CreateRevision: qe.entry.CreateRevision,
			ModRevision:    qe.entry.ModRevision,
			Version:        qe.entry.Version,
			LeaseID:        qe.entry.Lease,
			PrevEventID:    qe.entry.PrevEventID,
			IsDelete:       qe.entry.Type == mvccpb.DELETE,
		}
		events = append(events, ev)

		// Build event data for cache writes
		// We use references (not copies) since:
		// - queuedEntry owns the data until transaction completes
		// - CommitBatch processes synchronously and doesn't retain references
		// - eventData is used for cache writes which serialize immediately
		var eventType backend.EventType
		if qe.entry.Type == mvccpb.DELETE {
			eventType = backend.EventTypeDelete
		} else {
			eventType = backend.EventTypePut
		}
		eventData = append(eventData, &backend.Event{
			Revision:       qe.entry.Revision,
			PrevEventID:    qe.entry.PrevEventID,
			Key:            qe.key,         // Reference, not copy (owned by queuedEntry)
			Value:          qe.entry.Value, // Reference, not copy
			EventType:      eventType,
			LeaseID:        qe.entry.Lease,
			CreateRevision: qe.entry.CreateRevision,
			ModRevision:    qe.entry.ModRevision,
			Version:        qe.entry.Version,
		})

		// Collect watch index writes
		if t.watchRegistry != nil {
			writes := t.collectWatchIndexWrites(qe.key, qe.entry)
			watchIndexWrites = append(watchIndexWrites, writes...)
		}
	}

	// Convert watch index writes to backend format
	watchIndexes := make([]*backend.WatchIndexEntry, 0, len(watchIndexWrites))
	for _, w := range watchIndexWrites {
		watchIndexes = append(watchIndexes, w.Entry)
	}

	// Convert lease grants
	leaseGrants := make([]backend.LeaseGrant, 0, len(t.pendingLeaseGrants))
	for _, g := range t.pendingLeaseGrants {
		leaseGrants = append(leaseGrants, backend.LeaseGrant{
			LeaseID:    g.leaseID,
			TTLSeconds: g.ttlSeconds,
		})
	}

	return &backend.CommitBatchRequest{
		Events:          events,
		WatchIndexes:    watchIndexes,
		LeaseGrants:     leaseGrants,
		LeaseKeepalives: t.pendingLeaseKeepalives,
		LeaseDeletes:    t.pendingLeaseDeletes,
	}, eventData
}

// releaseConnection releases the backend connection if needed.
func (t *Transaction) releaseConnection(isPipelined bool, pipelinedTxn backend.PipelinedTxn) {
	if isPipelined {
		pipelinedTxn.Release()
	}
}

// handlePartitionError attempts to recover from partition exhaustion errors.
// With revision-based partitioning, partitions are keyed by revision (not event_id).
func (t *Transaction) handlePartitionError(ctx context.Context, err error, req *backend.CommitBatchRequest) {
	pgBackend, ok := t.store.backend.(*postgres.Backend)
	if !ok {
		return
	}

	// Extract PostgreSQL error details for additional context
	pgErrDetails := backend.ExtractPartitionErrorDetails(err)

	// Parse the failing revision from pg_detail if available
	// Format: "Partition key of the failing row contains (revision) = (12345)."
	var failingRevision int64
	var failingPartNum int
	if pgErrDetails != nil && pgErrDetails.Detail != "" {
		if _, scanErr := fmt.Sscanf(pgErrDetails.Detail,
			"Partition key of the failing row contains (revision) = (%d)",
			&failingRevision); scanErr == nil && failingRevision > 0 {
			failingPartNum = int((failingRevision - 1) / postgres.PartitionSize)
		}
	}

	// Get current max revision from events table
	maxRevision, maxRevErr := pgBackend.GetMaxRevision(ctx)

	// Calculate revision range from the batch request
	var batchMinRevision, batchMaxRevision int64
	for _, ev := range req.Events {
		if batchMinRevision == 0 || ev.Revision < batchMinRevision {
			batchMinRevision = ev.Revision
		}
		if ev.Revision > batchMaxRevision {
			batchMaxRevision = ev.Revision
		}
	}

	// Which partitions does the batch span?
	batchStartPart := int((batchMinRevision - 1) / postgres.PartitionSize)
	batchEndPart := int((batchMaxRevision - 1) / postgres.PartitionSize)

	// Get ALL actual partitions from PostgreSQL
	partitions, partErr := pgBackend.GetActualPartitionBoundaries(ctx)

	// Build partition set for quick lookup
	partitionSet := make(map[int]bool)
	var partitionList []string
	var maxPartNum int
	for _, p := range partitions {
		partNum := int((p.MaxRevision - 1) / postgres.PartitionSize)
		partitionSet[partNum] = true
		partitionList = append(partitionList,
			fmt.Sprintf("%s[%d-%d]", p.Name, p.MinRevision, p.MaxRevision))
		if partNum > maxPartNum {
			maxPartNum = partNum
		}
	}

	// Find missing partitions in batch range
	var missingPartitions []int
	for pn := batchStartPart; pn <= batchEndPart; pn++ {
		if !partitionSet[pn] {
			missingPartitions = append(missingPartitions, pn)
		}
	}

	// Check partition status for the target partition (highest partition in batch range)
	targetPartNum := batchEndPart
	targetPartName := fmt.Sprintf("kv_events_r%04d", targetPartNum)
	partExists, partAttached, statusErr := pgBackend.GetPartitionStatus(ctx, targetPartName)

	// Build log fields - put the most important diagnostic info first
	logFields := []any{
		"original_error", err,
		// THE KEY DIAGNOSTIC: failing revision from pg_detail
		"failing_revision", failingRevision,
		"failing_partition", failingPartNum,
		"failing_partition_exists", partitionSet[failingPartNum],
		// PostgreSQL error details
		"pg_detail", "",
		"pg_hint", "",
		// Batch revision range
		"batch_size", len(req.Events),
		"batch_min_revision", batchMinRevision,
		"batch_max_revision", batchMaxRevision,
		"batch_partition_range", fmt.Sprintf("%d-%d", batchStartPart, batchEndPart),
		"missing_in_batch_range", missingPartitions,
		// Target partition status
		"target_partition", targetPartName,
		"target_exists", partExists,
		"target_attached", partAttached,
		"status_check_error", statusErr,
		// Revision state
		"max_revision", maxRevision,
		"max_revision_error", maxRevErr,
		// Partition state
		"max_partition_num", maxPartNum,
		"partition_count", len(partitions),
		"partition_fetch_error", partErr,
		"all_partitions", partitionList,
	}

	// Add pgErr details if available
	if pgErrDetails != nil {
		logFields[9] = pgErrDetails.Detail // pg_detail
		logFields[11] = pgErrDetails.Hint  // pg_hint
	}

	// Log comprehensive diagnostics
	logger.ErrorContext(ctx, "PARTITION EXHAUSTION DIAGNOSTICS", logFields...)

	// Recovery: First, create partition for the ACTUAL failing revision (most critical)
	if failingRevision > 0 && !partitionSet[failingPartNum] {
		name := fmt.Sprintf("kv_events_r%04d", failingPartNum)
		minNeeded := int64(failingPartNum)*postgres.PartitionSize + 1
		maxNeeded := int64(failingPartNum+1) * postgres.PartitionSize
		if createErr := pgBackend.CreatePartition(ctx, name, minNeeded, maxNeeded); createErr == nil {
			logger.WarnContext(ctx, "Created partition for failing revision recovery",
				"partition", name,
				"failing_revision", failingRevision,
				"min_revision", minNeeded,
				"max_revision", maxNeeded)
		} else {
			logger.ErrorContext(ctx, "Failed to create partition for failing revision",
				"partition", name,
				"failing_revision", failingRevision,
				"error", createErr)
		}
	}

	// Recovery: Create missing partitions for the batch range
	for _, partNum := range missingPartitions {
		name := fmt.Sprintf("kv_events_r%04d", partNum)
		minNeeded := int64(partNum)*postgres.PartitionSize + 1
		maxNeeded := int64(partNum+1) * postgres.PartitionSize
		if createErr := pgBackend.CreatePartition(ctx, name, minNeeded, maxNeeded); createErr == nil {
			logger.WarnContext(ctx, "Created missing partition for batch recovery",
				"partition", name,
				"min_revision", minNeeded,
				"max_revision", maxNeeded)
		} else {
			logger.ErrorContext(ctx, "Failed to create missing partition",
				"partition", name,
				"error", createErr)
		}
	}

	// Also create headroom partitions based on batch max revision
	targetRevision := batchMaxRevision + postgres.PartitionHeadroom*2
	if _, createErr := pgBackend.EnsurePartitionCoverage(ctx, targetRevision); createErr == nil {
		logger.WarnContext(ctx, "Created partition headroom after exhaustion error",
			"target_revision", targetRevision)
	}
}

// postCommit performs post-commit operations: update maxCommittedRevision, queue cache writes, etc.
func (t *Transaction) postCommit(result *backend.CommitBatchResult, eventData []*backend.Event) error {
	// Determine max revision
	var maxRevision int64
	if result != nil {
		maxRevision = result.MaxRevision
	}

	// Update maxCommittedRevision after successful commit
	if maxRevision > 0 {
		if logger.IsDebug() {
			logger.Debug("SetMaxCommittedRevision",
				"maxRevision", maxRevision,
				"txnRevision", t.revision,
				"eventCount", len(eventData))
		}
		t.transactionManager.SetMaxCommittedRevision(maxRevision)
	} else {
		if logger.IsDebug() {
			logger.Debug("SetMaxCommittedRevision (fallback)",
				"revision", t.revision)
		}
		t.transactionManager.SetMaxCommittedRevision(t.revision)
	}

	// Queue events for async caching after commit
	if len(eventData) > 0 && t.store != nil && t.store.IsCacheOpen() {
		t.pendingCacheWrites = make([]struct {
			Key   int64
			Value []byte
		}, 0, len(eventData))
		for i := range eventData {
			if eventData[i] != nil && eventData[i].EventID > 0 {
				t.pendingCacheWrites = append(t.pendingCacheWrites, struct {
					Key   int64
					Value []byte
				}{
					Key:   eventData[i].EventID,
					Value: serializeEvent(eventData[i]),
				})
			}
		}
	}

	// Return eventData to pool
	if eventData != nil {
		for i := range eventData {
			eventData[i] = nil
		}
		eventDataSlice := eventData[:0]
		eventDataPool.Put(&eventDataSlice)
	}

	// Return RevisionEntry structs to pool after commit
	for _, qe := range t.queuedEntries {
		ReleaseRevisionEntry(qe.entry)
	}
	t.queuedEntries = nil

	// Note: Revision commit/abandon is now handled by the caller (executeBatchGroup)
	// which tracks allocated revisions and commits them only after successful backend commit.

	return nil
}

func (t *Transaction) Rollback(ctx context.Context) error {
	if !atomic.CompareAndSwapInt64(&t.finalized, 0, 1) {
		return nil
	}

	// Return RevisionEntry structs to pool before clearing
	for _, qe := range t.queuedEntries {
		ReleaseRevisionEntry(qe.entry)
	}

	// Clear queued entries
	t.queuedEntries = nil
	t.entries = nil

	// Note: Revision abandonment is now handled by the caller (executeBatchGroup)
	// which tracks allocated revisions and abandons them via defer on any failure.

	// Rollback the backend transaction
	return t.backendTxn.Rollback()
}

func (t *Transaction) SetLease(id int64, expires, ttl int64) error {
	// Delegate to GrantLease - SetLease is now only used for new leases
	return t.GrantLease(id, int32(ttl))
}

// GrantLease creates a new lease in the database.
func (t *Transaction) GrantLease(id int64, ttlSeconds int32) error {
	// Store in pending leases for commit-time execution
	t.pendingLeaseGrants = append(t.pendingLeaseGrants, pendingLeaseGrant{
		leaseID:    id,
		ttlSeconds: ttlSeconds,
	})
	return nil
}

// KeepaliveLeaseNew extends a lease expiry.
func (t *Transaction) KeepaliveLeaseNew(id int64) error {
	t.pendingLeaseKeepalives = append(t.pendingLeaseKeepalives, id)
	return nil
}

func (t *Transaction) GetLease(ctx context.Context, id int64) (int64, int64, error) {
	lease, err := t.backendTxn.GetLeaseNew(ctx, id)
	if err != nil {
		return 0, 0, err
	}
	if lease == nil {
		return 0, 0, nil // Lease not found
	}
	return lease.ExpiresAt.Unix(), int64(lease.TTLSeconds), nil
}

func (t *Transaction) DeleteLease(id int64) error {
	// Queue the lease delete for commit-time execution
	t.pendingLeaseDeletes = append(t.pendingLeaseDeletes, id)
	return nil
}

// GetKeysForLease returns all keys attached to a lease from kv_key_leases.
func (t *Transaction) GetKeysForLease(ctx context.Context, leaseID int64) ([][]byte, error) {
	return t.backendTxn.GetKeysForLease(ctx, leaseID)
}

// NOTE: SetLeaseKeyMapping, DeleteLeaseKeyMapping, and LeaseKeyMappingIterator
// have been removed. Lease-key mappings are now stored directly in the
// kv_key_leases table during Transaction.Commit() batch execution.

// NOTE: Transaction.SetCompactedRevision has been removed. Compacted revision is now
// stored using the dedicated kv_compaction table via backend.Txn.SetCompactedRevision().

func (t *Transaction) GetLatest(ctx context.Context, key []byte) (PackedRevisionEntry, error) {
	// Check pendingLatest first - this allows same-key writes in a batch to see each other
	if pending, ok := t.pendingLatest[string(key)]; ok {
		// Pack the entry for the return interface - this is on the read path
		// which is not the hot path being optimized (writes are the bottleneck)
		return PackRevisionEntry(pending.entry), nil
	}

	// Query kv_events/kv_latest tables
	event, err := t.backendTxn.GetLatestEvent(ctx, key)
	if err != nil {
		return nil, err
	}
	if event == nil {
		return nil, nil
	}

	// Convert backend.Event to PackedRevisionEntry
	return eventToPackedEntry(event), nil
}

// eventToPackedEntry converts a backend.Event to a PackedRevisionEntry.
// This is used when reading from the postgres-native kv_events/kv_latest tables.
func eventToPackedEntry(event *backend.Event) PackedRevisionEntry {
	re := &RevisionEntry{
		Key:            event.Key,
		EventID:        event.EventID,
		Revision:       event.Revision,
		CreateRevision: event.CreateRevision,
		ModRevision:    event.ModRevision,
		Version:        event.Version,
		Lease:          event.LeaseID,
		Value:          event.Value,
	}
	if event.EventType == backend.EventTypeDelete {
		re.Type = mvccpb.DELETE
	} else {
		re.Type = mvccpb.PUT
	}
	return PackRevisionEntry(re)
}

func (t *Transaction) Revision() int64 {
	return t.revision
}

// SetRevision updates the transaction's revision for multi-command batches.
// Each command in a batch gets its own revision, and this method is used
// to update the transaction's current revision before executing each command.
func (t *Transaction) SetRevision(revision int64) {
	t.revision = revision
}

// Generate a new ULID
func newULID() (string, error) {
	// Create a new entropy source
	entropy := ulid.Monotonic(rand.Reader, 0)

	// Generate a new ULID
	id, err := ulid.New(ulid.Timestamp(time.Now()), entropy)
	if err != nil {
		return "", err
	}

	return id.String(), nil
}
