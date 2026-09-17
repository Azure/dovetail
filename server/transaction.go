// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/pkg/logger"

	"github.com/Azure/dovetail/proto/etcd/mvccpb"
)

// Pools for reducing allocations during transaction commit.
// These pools hold slices that are allocated on every commit and can be reused.
var (
	// watchIndexWritesPool holds []*backend.WatchIndexEntry slices for watch index operations
	watchIndexWritesPool = sync.Pool{
		New: func() any {
			return new(make([]*backend.WatchIndexEntry, 0, 192)) // 64 * 3 typical multiplier
		},
	}
)

// queuedEntry represents an entry that will be converted to operations during commit
type queuedEntry struct {
	key   []byte         // The key this entry belongs to
	entry *RevisionEntry // The revision entry (unpacked)
}

// pendingEntry represents a pending write for same-key tracking within a batch
type pendingEntry struct {
	key     []byte
	entry   *RevisionEntry // The revision entry (unpacked)
	version int64
}

// pendingLeaseGrant represents a lease grant queued for commit
type pendingLeaseGrant struct {
	leaseID    int64
	ttlSeconds int32
}

type Transaction struct {
	// Revision is the revision number assigned to this transaction
	revision int64

	// Queued entries to process at commit time (before generating operations)
	queuedEntries []queuedEntry

	// Watch registry for matching watch patterns and writing watch indexes
	watchRegistry *WatchRegistry

	// finalized indicates commit or rollback has been called
	finalized atomic.Int64

	transactionManager interface {
		NextSequence(seqKey []byte) (uint64, error)
		SetMaxCommittedRevision(revision int64)
	}

	// Backend transaction - created when Transaction is created
	// All commands in a batch share the same Transaction and thus the same backend transaction
	backendTxn     backend.Txn
	prepared       backend.PreparedRevisionTxn
	revisionHandle RevisionRuntimeHandle

	// Store reference for accessing cache
	store                  *Store
	shadowGeneration       uint64
	trackShadowTransitions bool

	// pendingLatest tracks the most recent pending write for each key within a batch.
	// This allows same-key writes to see each other's updates for version/PrevKv calculation.
	pendingLatest map[string]*pendingEntry

	// prefetchedData holds pre-computed version data for each key to avoid GetLatest() calls
	prefetchedData map[string]*PrefetchedData

	// pendingLeaseGrants holds lease grants queued for commit.
	pendingLeaseGrants []pendingLeaseGrant

	// pendingLeaseKeepalives holds lease keepalives queued for commit.
	pendingLeaseKeepalives []int64

	// pendingLeaseDeletes holds lease deletes queued for commit.
	pendingLeaseDeletes []int64

	// pendingLeaseExpiryDeletes holds lease IDs the expiry reaper wants to
	// delete. They are committed conditionally (only if still past TTL), unlike
	// pendingLeaseDeletes which are unconditional (e.g. explicit revoke).
	pendingLeaseExpiryDeletes []int64
}

// GetWatchRegistry returns the watch registry
func (t *Transaction) GetWatchRegistry() *WatchRegistry {
	return t.watchRegistry
}

// GetRevision returns the revision number assigned to this transaction
func (t *Transaction) GetRevision() int64 {
	return t.revision
}

// ForEachDeleteCandidate streams delete candidates via callback to avoid loading all into memory.
func (t *Transaction) ForEachDeleteCandidate(ctx context.Context, startKey, endKey []byte, needPrevKv bool, limit int64, fn func(c *backend.DeleteCandidate) bool) (int64, error) {
	if t.prepared != nil {
		return t.prepared.ForEachDeleteCandidate(ctx, startKey, endKey, needPrevKv, limit, fn)
	}
	return t.backendTxn.ForEachDeleteCandidate(ctx, startKey, endKey, needPrevKv, limit, fn)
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
		key:   keyCopy,
		entry: re,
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

// collectWatchIndexWrites generates watch index entries for the kv_watch_index table.
// This returns WatchIndexEntry structs that will be written to the relational table.
func (t *Transaction) collectWatchIndexWrites(key []byte, entry *RevisionEntry) []*backend.WatchIndexEntry {
	// Match watch patterns for this key
	matches := t.watchRegistry.Match(key)
	if len(matches) == 0 {
		return nil
	}

	writes := make([]*backend.WatchIndexEntry, 0, len(matches))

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

		writes = append(writes, indexEntry)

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
	if !t.finalized.CompareAndSwap(0, 1) {
		return nil
	}
	defer func() {
		for i := range t.queuedEntries {
			ReleaseRevisionEntry(t.queuedEntries[i].entry)
			t.queuedEntries[i] = queuedEntry{}
		}
		t.queuedEntries = t.queuedEntries[:0]
	}()
	if t.trackShadowTransitions {
		defer t.store.canonicalPrefixShadow.finishMutation()
	}

	// Check if using pipelined transaction (BEGIN/COMMIT in batch)
	pipelinedTxn, isPipelined := t.backendTxn.(backend.PipelinedTxn)

	// Build the commit request
	req := t.buildCommitRequest()
	req.RevisionToken = t.revisionHandle.Token
	if t.prepared != nil {
		result, err := t.prepared.CommitBatch(ctx, req)
		if err != nil {
			if t.trackShadowTransitions {
				t.store.canonicalPrefixShadow.CommitFailed()
			}
			return err
		}
		if t.trackShadowTransitions {
			t.store.canonicalPrefixShadow.RecordCommitted(t.shadowGeneration, result.LiveTransitions)
		}
		return t.postCommit(result)
	}

	// Nothing to commit?
	if req.IsEmpty() && !t.revisionHandle.Token.Valid() {
		t.releaseConnection(isPipelined, pipelinedTxn)
		return t.postCommit(nil)
	}

	// Execute the batch commit through the backend
	result, err := t.backendTxn.CommitBatch(ctx, req)
	if err != nil {
		if t.trackShadowTransitions {
			t.store.canonicalPrefixShadow.CommitFailed()
		}
		t.releaseConnection(isPipelined, pipelinedTxn)
		return err
	}
	if t.trackShadowTransitions {
		t.store.canonicalPrefixShadow.RecordCommitted(t.shadowGeneration, result.LiveTransitions)
	}

	t.releaseConnection(isPipelined, pipelinedTxn)
	return t.postCommit(result)
}

// buildCommitRequest converts queued entries into a CommitBatchRequest.
func (t *Transaction) buildCommitRequest() *backend.CommitBatchRequest {
	// Get watch index writes from pool
	watchIndexWritesPtr := watchIndexWritesPool.Get().(*[]*backend.WatchIndexEntry)
	watchIndexWrites := (*watchIndexWritesPtr)[:0]
	defer func() {
		clear(watchIndexWrites)
		*watchIndexWritesPtr = watchIndexWrites[:0]
		watchIndexWritesPool.Put(watchIndexWritesPtr)
	}()

	// Build events
	events := make([]backend.EventWrite, 0, len(t.queuedEntries))
	// Compute watch presence once: when there are no watchers, skip the per-entry
	// trie Match + allocation entirely (the common case for write-heavy loads).
	collectWatchIndex := t.watchRegistry != nil && t.watchRegistry.HasWatchers()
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

		// Collect watch index writes (only when watchers exist)
		if collectWatchIndex {
			writes := t.collectWatchIndexWrites(qe.key, qe.entry)
			watchIndexWrites = append(watchIndexWrites, writes...)
		}
	}

	// Convert lease grants
	leaseGrants := make([]backend.LeaseGrant, 0, len(t.pendingLeaseGrants))
	for _, g := range t.pendingLeaseGrants {
		leaseGrants = append(leaseGrants, backend.LeaseGrant{
			LeaseID:    g.leaseID,
			TTLSeconds: g.ttlSeconds,
		})
	}

	request := &backend.CommitBatchRequest{
		Events:               events,
		LeaseGrants:          leaseGrants,
		LeaseKeepalives:      t.pendingLeaseKeepalives,
		LeaseDeletes:         t.pendingLeaseDeletes,
		LeaseExpiryDeletes:   t.pendingLeaseExpiryDeletes,
		TrackLiveTransitions: t.trackShadowTransitions,
	}
	if len(watchIndexWrites) > 0 {
		request.WatchIndexes = slices.Clone(watchIndexWrites)
	}
	return request
}

// releaseConnection releases the backend connection if needed.
func (t *Transaction) releaseConnection(isPipelined bool, pipelinedTxn backend.PipelinedTxn) {
	if isPipelined {
		pipelinedTxn.Release()
	}
}

// postCommit performs post-commit operations: update maxCommittedRevision, release pooled entries, etc.
func (t *Transaction) postCommit(result *backend.CommitBatchResult) error {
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
				"eventCount", len(t.queuedEntries))
		}
		t.transactionManager.SetMaxCommittedRevision(maxRevision)
	} else {
		if logger.IsDebug() {
			logger.Debug("SetMaxCommittedRevision (fallback)",
				"revision", t.revision)
		}
		t.transactionManager.SetMaxCommittedRevision(t.revision)
	}

	// Return RevisionEntry structs to pool after commit, clearing references
	// while keeping the backing array so a pooled Transaction can reuse it.
	for i := range t.queuedEntries {
		ReleaseRevisionEntry(t.queuedEntries[i].entry)
		t.queuedEntries[i] = queuedEntry{}
	}
	t.queuedEntries = t.queuedEntries[:0]

	// Note: Revision commit/abandon is now handled by the caller (executeBatchGroup)
	// which tracks allocated revisions and commits them only after successful backend commit.

	return nil
}

func (t *Transaction) Rollback(ctx context.Context) error {
	if !t.finalized.CompareAndSwap(0, 1) {
		return nil
	}
	if t.trackShadowTransitions {
		defer t.store.canonicalPrefixShadow.finishMutation()
	}

	// Return RevisionEntry structs to pool, clearing references but keeping the
	// backing array so a pooled Transaction can reuse it.
	for i := range t.queuedEntries {
		ReleaseRevisionEntry(t.queuedEntries[i].entry)
		t.queuedEntries[i] = queuedEntry{}
	}
	t.queuedEntries = t.queuedEntries[:0]

	// Note: Revision abandonment is now handled by the caller (executeBatchGroup)
	// which tracks allocated revisions and abandons them via defer on any failure.

	// Rollback the backend transaction
	if t.prepared != nil {
		return t.prepared.Rollback()
	}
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

// KeepaliveLeasesBatch renews all of the given leases with a single statement,
// returning the ttl (seconds) of each lease that existed, keyed by lease ID.
// Lease IDs absent from the map did not exist (NotFound). This avoids a
// per-lease GetLease SELECT round-trip on the hot keepalive path.
func (t *Transaction) KeepaliveLeasesBatch(ctx context.Context, ids []int64) (map[int64]int32, error) {
	return t.backendTxn.KeepaliveLeasesBatch(ctx, ids)
}

func (t *Transaction) GetLease(ctx context.Context, id int64) (int64, int64, error) {
	lease, err := t.reader().GetLeaseNew(ctx, id)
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

// DeleteLeaseIfExpired queues a lease delete that the backend applies only if
// the lease is still past its TTL at commit time (compare-and-delete). This is
// used by the expiry reaper so a lease renewed by a concurrent keepalive
// between selection and deletion is not wrongly removed. A delete affecting 0
// rows (lease renewed) is a successful no-op, not an error.
func (t *Transaction) DeleteLeaseIfExpired(id int64) error {
	t.pendingLeaseExpiryDeletes = append(t.pendingLeaseExpiryDeletes, id)
	return nil
}

// GetKeysForLease returns all keys attached to a lease from kv_key_leases.
func (t *Transaction) GetKeysForLease(ctx context.Context, leaseID int64) ([][]byte, error) {
	return t.reader().GetKeysForLease(ctx, leaseID)
}

// GetKeysForLeases returns all keys attached to multiple leases in a single query.
// Returns a map of lease_id to the list of keys attached to that lease.
func (t *Transaction) GetKeysForLeases(ctx context.Context, leaseIDs []int64) (map[int64][][]byte, error) {
	return t.reader().GetKeysForLeases(ctx, leaseIDs)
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

	// Check prefetchedData - eliminates redundant DB queries for keys already
	// fetched during the batch prefetch phase (e.g., Txn compare keys).
	if t.prefetchedData != nil {
		if pd, ok := t.prefetchedData[string(key)]; ok {
			if pd.CreateRevision == 0 {
				return nil, nil // Key not found or deleted
			}
			return prefetchedDataToPackedEntry(key, pd), nil
		}
	}

	// Query kv_events/kv_latest tables
	event, err := t.reader().GetLatestEvent(ctx, key)
	if err != nil {
		return nil, err
	}
	if event == nil {
		return nil, nil
	}

	// Convert backend.Event to PackedRevisionEntry
	return eventToPackedEntry(event), nil
}

// prefetchedDataToPackedEntry converts PrefetchedData to a PackedRevisionEntry.
// This eliminates redundant DB queries by using data already fetched during the
// batch prefetch phase. Deleted keys are excluded from prefetchedData (they have
// CreateRevision == 0), so all entries here are guaranteed to be PUT type.
func prefetchedDataToPackedEntry(key []byte, pd *PrefetchedData) PackedRevisionEntry {
	entry := AcquireRevisionEntry()
	defer ReleaseRevisionEntry(entry)

	entry.Key = key
	entry.Revision = pd.ModRevision // revision == mod_revision always
	entry.CreateRevision = pd.CreateRevision
	entry.ModRevision = pd.ModRevision
	entry.Version = pd.Version
	entry.Lease = pd.Lease
	entry.EventID = pd.EventID
	entry.Type = mvccpb.PUT // Deleted keys excluded from prefetchedData
	entry.Value = pd.Value  // May be nil on metadata-only prefetch path

	return PackRevisionEntry(entry)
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
