// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/Azure/dovetail/backend"

	"go.etcd.io/etcd/api/v3/mvccpb"
)

// TxnSnapshotAdapter wraps a backend.Txn to implement the backend.Snapshot interface.
// This allows reusing the Snapshot wrapper for transaction-based reads, eliminating
// the need for a separate snapshot connection. The write transaction already provides
// REPEATABLE READ isolation for reads within the transaction.
type TxnSnapshotAdapter struct {
	txn backend.Txn
}

// NewTxnSnapshotAdapter creates a new adapter that wraps a backend transaction.
func NewTxnSnapshotAdapter(txn backend.Txn) *TxnSnapshotAdapter {
	return &TxnSnapshotAdapter{txn: txn}
}

// Close is a no-op for transaction-based snapshots.
// The transaction owns the connection and will be closed by Commit/Rollback.
func (a *TxnSnapshotAdapter) Close() error {
	return nil
}

// GetLatestEvent delegates to the underlying transaction.
func (a *TxnSnapshotAdapter) GetLatestEvent(ctx context.Context, key []byte) (*backend.Event, error) {
	return a.txn.GetLatestEvent(ctx, key)
}

// BatchGetLatestEvents delegates to the underlying transaction.
func (a *TxnSnapshotAdapter) BatchGetLatestEvents(ctx context.Context, keys [][]byte) (map[string]*backend.Event, error) {
	return a.txn.BatchGetLatestEvents(ctx, keys)
}

// GetEventAtRevision is not supported for transaction-based snapshots.
// This method requires snapshot-level access and is not available through transactions.
func (a *TxnSnapshotAdapter) GetEventAtRevision(ctx context.Context, key []byte, revision int64) (*backend.Event, error) {
	return nil, nil
}

// GetEventsByRevisionRange is not supported for transaction-based snapshots.
// This method requires snapshot-level access and is not available through transactions.
func (a *TxnSnapshotAdapter) GetEventsByRevisionRange(ctx context.Context, minRevision, maxRevision int64) ([]*backend.Event, error) {
	return nil, nil
}

// ForEachEventInRevisionRange is not supported for transaction-based snapshots.
// This method requires snapshot-level access and is not available through transactions.
func (a *TxnSnapshotAdapter) ForEachEventInRevisionRange(ctx context.Context, minRevision, maxRevision int64, limit int, fn func(*backend.Event) bool) error {
	return nil
}

// ForEachEventInRevisionRangeFiltered is not supported for transaction-based snapshots.
// This method requires snapshot-level access and is not available through transactions.
func (a *TxnSnapshotAdapter) ForEachEventInRevisionRangeFiltered(ctx context.Context, minRevision, maxRevision int64, limit int, key, rangeEnd []byte, fn func(*backend.Event) bool) error {
	return nil
}

// GetLatestEventID delegates to the underlying transaction.
func (a *TxnSnapshotAdapter) GetLatestEventID(ctx context.Context, key []byte) (int64, bool, error) {
	return a.txn.GetLatestEventID(ctx, key)
}

// RangeLatestEventIDs delegates to the underlying transaction.
func (a *TxnSnapshotAdapter) RangeLatestEventIDs(ctx context.Context, startKey, endKey []byte, limit int) ([]backend.LatestEntry, error) {
	return a.txn.RangeLatestEventIDs(ctx, startKey, endKey, limit)
}

// RangeLatestEventIDsIter is not supported for transaction-based snapshots.
// Transactions don't support streaming iterators - use RangeLatestEventIDs instead.
func (a *TxnSnapshotAdapter) RangeLatestEventIDsIter(ctx context.Context, startKey, endKey []byte) (backend.LatestEntryIterator, error) {
	return nil, nil
}

// BatchGetLatestEventIDs delegates to the underlying transaction.
func (a *TxnSnapshotAdapter) BatchGetLatestEventIDs(ctx context.Context, keys [][]byte) (map[string]int64, error) {
	return a.txn.BatchGetLatestEventIDs(ctx, keys)
}

// BatchGetEventsByIDs delegates to the underlying transaction.
func (a *TxnSnapshotAdapter) BatchGetEventsByIDs(ctx context.Context, eventIDs []int64) (map[int64]*backend.Event, error) {
	return a.txn.BatchGetEventsByIDs(ctx, eventIDs)
}

// BatchGetLatestMetadata delegates to the underlying transaction.
func (a *TxnSnapshotAdapter) BatchGetLatestMetadata(ctx context.Context, keys [][]byte) (map[string]*backend.EventMetadata, error) {
	return a.txn.BatchGetLatestMetadata(ctx, keys)
}

// GetEventByID fetches a single event by its event_id using batch lookup.
func (a *TxnSnapshotAdapter) GetEventByID(ctx context.Context, eventID int64) (*backend.Event, error) {
	if eventID == 0 {
		return nil, nil
	}
	events, err := a.txn.BatchGetEventsByIDs(ctx, []int64{eventID})
	if err != nil {
		return nil, err
	}
	return events[eventID], nil
}

// ListAllLeases is not supported for transaction-based snapshots.
// Lease listing requires snapshot-level access and is not available through transactions.
func (a *TxnSnapshotAdapter) ListAllLeases(ctx context.Context) ([]*backend.LeaseEntry, error) {
	return nil, errors.New("ListAllLeases not supported on TxnSnapshotAdapter")
}

// GetExpiredLeases is not supported for transaction-based snapshots.
// Expired lease queries require snapshot-level access and are not available through transactions.
func (a *TxnSnapshotAdapter) GetExpiredLeases(ctx context.Context, limit int) ([]*backend.LeaseEntry, error) {
	return nil, errors.New("GetExpiredLeases not supported on TxnSnapshotAdapter")
}

// GetLeaseNew retrieves lease information. Delegates to the underlying transaction.
func (a *TxnSnapshotAdapter) GetLeaseNew(ctx context.Context, leaseID int64) (*backend.LeaseEntry, error) {
	return a.txn.GetLeaseNew(ctx, leaseID)
}

// GetKeysForLease returns all keys attached to a lease. Delegates to the underlying transaction.
func (a *TxnSnapshotAdapter) GetKeysForLease(ctx context.Context, leaseID int64) ([][]byte, error) {
	return a.txn.GetKeysForLease(ctx, leaseID)
}

// GetKeysForLeases delegates to the underlying transaction.
func (a *TxnSnapshotAdapter) GetKeysForLeases(ctx context.Context, leaseIDs []int64) (map[int64][][]byte, error) {
	return a.txn.GetKeysForLeases(ctx, leaseIDs)
}

// ScanWatchIndex is not supported for transaction-based snapshots.
// Watch index scanning requires snapshot-level access.
func (a *TxnSnapshotAdapter) ScanWatchIndex(ctx context.Context, patternType backend.WatchPatternType, patternKey []byte, minRevision, maxRevision, minSequence int64, limit int) (backend.WatchIndexIterator, error) {
	return nil, errors.New("ScanWatchIndex not supported on TxnSnapshotAdapter")
}

// ScanWatchIndexAll is not supported for transaction-based snapshots.
// Watch index scanning requires snapshot-level access.
func (a *TxnSnapshotAdapter) ScanWatchIndexAll(ctx context.Context, minRevision, maxRevision int64) (backend.WatchIndexIterator, error) {
	return nil, errors.New("ScanWatchIndexAll not supported on TxnSnapshotAdapter")
}

// ListWatchPatterns is not supported for transaction-based snapshots.
func (a *TxnSnapshotAdapter) ListWatchPatterns(ctx context.Context) ([]*backend.WatchPatternRegistration, error) {
	return nil, errors.New("ListWatchPatterns not supported on TxnSnapshotAdapter")
}

// CleanupStaleWatchPatterns is not supported for transaction-based snapshots.
func (a *TxnSnapshotAdapter) CleanupStaleWatchPatterns(ctx context.Context, olderThan time.Time) (int64, error) {
	return 0, errors.New("CleanupStaleWatchPatterns not supported on TxnSnapshotAdapter")
}

// GetWatchRegistryVersion is not supported for transaction-based snapshots.
func (a *TxnSnapshotAdapter) GetWatchRegistryVersion(ctx context.Context) (int64, error) {
	return 0, errors.New("GetWatchRegistryVersion not supported on TxnSnapshotAdapter")
}

// ListWatchRegistryAcks is not supported for transaction-based snapshots.
func (a *TxnSnapshotAdapter) ListWatchRegistryAcks(ctx context.Context) ([]backend.WatchRegistryAck, error) {
	return nil, errors.New("ListWatchRegistryAcks not supported on TxnSnapshotAdapter")
}

// GetCompactedRevision delegates to the underlying transaction.
func (a *TxnSnapshotAdapter) GetCompactedRevision(ctx context.Context) (int64, error) {
	return a.txn.GetCompactedRevision(ctx)
}

// RangeLatestWithOptions is not supported for transaction-based snapshots.
// Use RangeLatestEventIDs instead with manual filtering.
func (a *TxnSnapshotAdapter) RangeLatestWithOptions(ctx context.Context, opts *backend.RangeQueryOptions) ([]backend.LatestEntry, int64, bool, error) {
	return nil, 0, false, errors.New("RangeLatestWithOptions not supported on TxnSnapshotAdapter")
}

// RangeAtRevisionWithOptions is not supported for transaction-based snapshots.
func (a *TxnSnapshotAdapter) RangeAtRevisionWithOptions(ctx context.Context, revision int64, opts *backend.RangeQueryOptions) ([]backend.LatestEntry, int64, bool, error) {
	return nil, 0, false, errors.New("RangeAtRevisionWithOptions not supported on TxnSnapshotAdapter")
}

// QueryDeleteCandidates delegates to the underlying transaction.
func (a *TxnSnapshotAdapter) QueryDeleteCandidates(ctx context.Context, startKey, endKey []byte, needPrevKv bool, limit int64) ([]backend.DeleteCandidate, bool, error) {
	return a.txn.QueryDeleteCandidates(ctx, startKey, endKey, needPrevKv, limit)
}

// ForEachDeleteCandidate delegates to the underlying transaction.
func (a *TxnSnapshotAdapter) ForEachDeleteCandidate(ctx context.Context, startKey, endKey []byte, needPrevKv bool, limit int64, fn func(c *backend.DeleteCandidate) bool) (int64, error) {
	return a.txn.ForEachDeleteCandidate(ctx, startKey, endKey, needPrevKv, limit, fn)
}

// eventPool is a pool of mvccpb.Event objects to reduce allocations
var eventPool = sync.Pool{
	New: func() interface{} {
		return &mvccpb.Event{}
	},
}

// Note: revisionEntryPool is defined in revision_encoding.go alongside RevisionEntry

type Snapshot struct {
	namespace  string
	snapshot   backend.Snapshot
	store      *Store      // Reference to store for cache access
	eventCache *EventCache // Event cache for split-query optimization
}

// NewSnapshot creates a new Snapshot with the given namespace, backend snapshot, and index snapshot.
func NewSnapshot(namespace string, backendSnapshot backend.Snapshot, store *Store) *Snapshot {
	return &Snapshot{
		namespace:  namespace,
		snapshot:   backendSnapshot,
		eventCache: NewEventCache(store),
		store:      store,
	}
}

// Close releases resources held by the snapshot.
// This must be called when the snapshot is no longer needed to avoid resource leaks.
func (s *Snapshot) Close() error {
	return s.snapshot.Close()
}

// Range iterates over keys in the range [minKey, maxKey).
// IMPORTANT: The entry passed to fn is only valid for the duration of the callback.
// If you need to retain the entry after the callback returns, you must make a copy.
func (s *Snapshot) Range(ctx context.Context, minKey, maxKey []byte, fn func(key []byte, entry PackedRevisionEntry) (bool, error)) error {
	// Query kv_events/kv_latest tables
	entries, err := s.snapshot.RangeLatestEventIDs(ctx, minKey, maxKey, 0)
	if err != nil {
		return err
	}
	return s.rangeFromEvents(ctx, minKey, maxKey, entries, fn)
}

// latestEntryBatchSize is the number of entries to process at a time for streaming queries.
// This provides a balance between memory usage (smaller batches) and efficiency (fewer DB round-trips).
const latestEntryBatchSize = 10000

// rangeFromEvents uses split-query + cache for efficient range queries.
// This works with any backend that supports event-based storage (kv_events/kv_latest tables).
// Step 1: Query kv_latest to get event_ids (either pre-fetched or via streaming iterator)
// Step 2: Fetch events from cache with batch fallback to database
func (s *Snapshot) rangeFromEvents(ctx context.Context, minKey, maxKey []byte, entries []backend.LatestEntry, fn func(key []byte, entry PackedRevisionEntry) (bool, error)) error {
	// If entries were pre-fetched, process them directly
	if len(entries) > 0 {
		return s.processEntriesBatch(ctx, entries, fn)
	}

	// Try streaming iterator for memory-efficient processing of large ranges
	iter, err := s.snapshot.RangeLatestEventIDsIter(ctx, minKey, maxKey)
	if err != nil {
		return err
	}

	// If streaming is supported, process in batches
	if iter != nil {
		defer iter.Close()
		return s.processEntriesStreaming(ctx, iter, fn)
	}

	// Fallback: streaming not supported, use buffered query
	entries, err = s.snapshot.RangeLatestEventIDs(ctx, minKey, maxKey, 0)
	if err != nil {
		return err
	}
	if len(entries) == 0 {
		return nil
	}
	return s.processEntriesBatch(ctx, entries, fn)
}

// processEntriesStreaming processes LatestEntry results from a streaming iterator in batches.
// This avoids loading all entries into memory at once.
func (s *Snapshot) processEntriesStreaming(ctx context.Context, iter backend.LatestEntryIterator, fn func(key []byte, entry PackedRevisionEntry) (bool, error)) error {
	batch := make([]backend.LatestEntry, 0, latestEntryBatchSize)

	for iter.Valid() {
		// Collect a batch
		batch = batch[:0] // Reset slice, keep capacity
		for i := 0; i < latestEntryBatchSize && iter.Valid(); i++ {
			entry := iter.Entry()
			// Copy key to avoid pgx buffer reuse issues
			keyCopy := make([]byte, len(entry.Key))
			copy(keyCopy, entry.Key)
			batch = append(batch, backend.LatestEntry{
				Key:     keyCopy,
				EventID: entry.EventID,
			})
			if err := iter.Next(); err != nil {
				return err
			}
		}

		if len(batch) == 0 {
			break
		}

		// Process batch
		shouldContinue, err := s.processEntriesBatchWithContinue(ctx, batch, fn)
		if err != nil {
			return err
		}
		if !shouldContinue {
			return nil
		}
	}

	return nil
}

// processEntriesBatch processes a batch of LatestEntry results.
func (s *Snapshot) processEntriesBatch(ctx context.Context, entries []backend.LatestEntry, fn func(key []byte, entry PackedRevisionEntry) (bool, error)) error {
	_, err := s.processEntriesBatchWithContinue(ctx, entries, fn)
	return err
}

// processEntriesBatchWithContinue processes entries and returns (shouldContinue, error).
func (s *Snapshot) processEntriesBatchWithContinue(ctx context.Context, entries []backend.LatestEntry, fn func(key []byte, entry PackedRevisionEntry) (bool, error)) (bool, error) {
	if len(entries) == 0 {
		return true, nil
	}

	// Fetch events from cache (with batch fallback to database)
	// GetEventsOrdered also filters out tombstones (deletes)
	events, err := s.eventCache.GetEventsOrdered(ctx, s.snapshot, entries)
	if err != nil {
		return false, err
	}

	// Process events and return them to pool when done
	for _, event := range events {
		// Convert backend.Event to PackedRevisionEntry using pooled buffer
		packed, releasePacked := snapshotEventToPackedEntryPooled(event)

		// Use event.Key directly - it's already safe:
		// - Streaming path copies keys in processEntriesStreaming (line 235)
		// - Non-streaming path gets keys from backend which are safe to use
		cont, err := fn(event.Key, packed)

		// Release pooled buffer and return event to pool now that we're done
		releasePacked()
		returnBackendEvent(event)

		if err != nil {
			return false, err
		}
		if !cont {
			return false, nil
		}
	}

	return true, nil
}

// RangePrefix iterates over all keys with the given prefix.
// IMPORTANT: The packed entry passed to fn is only valid for the duration of the callback.
// If you need to retain the entry after the callback returns, you must make a copy.
func (s *Snapshot) RangePrefix(ctx context.Context, key []byte, fn func(key []byte, packed PackedRevisionEntry) (bool, error)) error {
	// Create the end key by incrementing the last byte of the prefix
	endPrefix := make([]byte, len(key))
	copy(endPrefix, key)
	if len(endPrefix) > 0 {
		endPrefix[len(endPrefix)-1]++
	}

	// Query kv_events/kv_latest tables
	entries, err := s.snapshot.RangeLatestEventIDs(ctx, key, endPrefix, 0)
	if err != nil {
		return err
	}
	return s.rangeFromEvents(ctx, key, endPrefix, entries, fn)
}

func (s *Snapshot) GetLatest(ctx context.Context, key []byte) (PackedRevisionEntry, error) {
	// Query kv_latest to get event_id
	eventID, found, err := s.snapshot.GetLatestEventID(ctx, key)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, nil
	}

	// Fetch event from cache (with fallback to database)
	event, err := s.eventCache.GetEventByID(ctx, s.snapshot, eventID)
	if err != nil {
		return nil, err
	}
	if event == nil {
		return nil, nil
	}

	// Convert backend.Event to PackedRevisionEntry
	return snapshotEventToPackedEntry(event), nil
}

// BatchGetLatest fetches the latest PackedRevisionEntry for multiple keys in bulk.
// This uses BatchGetLatestEventIDs (1 query) + EventCache.GetEventsByIDs (cache + 1 query
// for misses) instead of N individual GetLatest calls, reducing SQL round-trips from 2N to 1-2.
func (s *Snapshot) BatchGetLatest(ctx context.Context, keys [][]byte) (map[string]PackedRevisionEntry, error) {
	if len(keys) == 0 {
		return make(map[string]PackedRevisionEntry), nil
	}

	// Step 1: Batch fetch event IDs from kv_latest (1 query)
	eventIDMap, err := s.snapshot.BatchGetLatestEventIDs(ctx, keys)
	if err != nil {
		return nil, err
	}

	if len(eventIDMap) == 0 {
		return make(map[string]PackedRevisionEntry), nil
	}

	// Step 2: Collect unique event IDs
	eventIDs := make([]int64, 0, len(eventIDMap))
	for _, eventID := range eventIDMap {
		eventIDs = append(eventIDs, eventID)
	}

	// Step 3: Batch fetch events from cache + database (cache check + 1 query for misses)
	events, err := s.eventCache.GetEventsByIDs(ctx, s.snapshot, eventIDs)
	if err != nil {
		return nil, err
	}

	// Step 4: Build result map keyed by key string
	result := make(map[string]PackedRevisionEntry, len(eventIDMap))
	for keyStr, eventID := range eventIDMap {
		event, ok := events[eventID]
		if !ok || event == nil {
			continue
		}
		result[keyStr] = snapshotEventToPackedEntry(event)
	}

	return result, nil
}

// snapshotEventToPackedEntry converts a backend.Event to a PackedRevisionEntry.
// This is used when reading from event-based tables (kv_events/kv_latest).
// Uses sync.Pool for the temporary RevisionEntry to reduce GC pressure.
// The returned PackedRevisionEntry owns its backing buffer and is valid indefinitely.
func snapshotEventToPackedEntry(event *backend.Event) PackedRevisionEntry {
	re := revisionEntryPool.Get().(*RevisionEntry)

	re.Revision = event.Revision
	re.CreateRevision = event.CreateRevision
	re.ModRevision = event.ModRevision
	re.Version = event.Version
	re.Lease = event.LeaseID
	re.Value = event.Value
	re.Key = event.Key
	re.EventID = event.EventID         // Set from event
	re.PrevEventID = event.PrevEventID // Set from event

	// Include PrevKv data from streaming query (populated via LEFT JOIN)
	re.PrevKvValue = event.PrevKvValue
	re.PrevKvCreateRevision = event.PrevKvCreateRevision
	re.PrevKvModRevision = event.PrevKvModRevision
	re.PrevKvVersion = event.PrevKvVersion
	re.PrevKvLease = event.PrevKvLease

	if event.EventType == backend.EventTypeDelete {
		re.Type = mvccpb.DELETE
	} else {
		re.Type = mvccpb.PUT
	}

	packed := PackRevisionEntry(re)

	// Clear references and return to pool
	re.Value = nil
	re.Key = nil
	re.PrevKvValue = nil
	revisionEntryPool.Put(re)

	return packed
}

// snapshotEventToPackedEntryPooled converts a backend.Event to a PackedRevisionEntry
// using a pooled buffer. Returns the packed entry and a release function that MUST
// be called when the packed entry is no longer needed. The packed entry (and any
// sub-slices returned by its accessors) is only valid until release() is called.
//
// Use this variant in callback-scoped hot paths where the packed entry is consumed
// within a tight scope (e.g., processEntriesBatchWithContinue, Revisions).
// For callers that need the packed entry to outlive the call (e.g., GetLatest),
// use the non-pooled snapshotEventToPackedEntry instead.
func snapshotEventToPackedEntryPooled(event *backend.Event) (PackedRevisionEntry, func()) {
	re := revisionEntryPool.Get().(*RevisionEntry)

	re.Revision = event.Revision
	re.CreateRevision = event.CreateRevision
	re.ModRevision = event.ModRevision
	re.Version = event.Version
	re.Lease = event.LeaseID
	re.Value = event.Value
	re.Key = event.Key
	re.EventID = event.EventID         // Set from event
	re.PrevEventID = event.PrevEventID // Set from event

	// Include PrevKv data from streaming query (populated via LEFT JOIN)
	re.PrevKvValue = event.PrevKvValue
	re.PrevKvCreateRevision = event.PrevKvCreateRevision
	re.PrevKvModRevision = event.PrevKvModRevision
	re.PrevKvVersion = event.PrevKvVersion
	re.PrevKvLease = event.PrevKvLease

	if event.EventType == backend.EventTypeDelete {
		re.Type = mvccpb.DELETE
	} else {
		re.Type = mvccpb.PUT
	}

	packed, releaseBuf := PackRevisionEntryPooled(re)

	// Clear references and return RevisionEntry to pool
	re.Value = nil
	re.Key = nil
	re.PrevKvValue = nil
	revisionEntryPool.Put(re)

	return packed, releaseBuf
}

func (s *Snapshot) GetAtRevision(ctx context.Context, key []byte, revision int64) (*mvccpb.Event, error) {
	// Query kv_events directly
	backendEvent, err := s.snapshot.GetEventAtRevision(ctx, key, revision)
	if err != nil {
		return nil, err
	}
	if backendEvent == nil {
		return nil, nil
	}

	// Convert backend.Event to mvccpb.Event
	event := eventPool.Get().(*mvccpb.Event)
	event.Reset()
	if backendEvent.EventType == backend.EventTypeDelete {
		event.Type = mvccpb.DELETE
	} else {
		event.Type = mvccpb.PUT
	}
	event.Kv = &mvccpb.KeyValue{
		Key:            backendEvent.Key,
		Value:          backendEvent.Value,
		CreateRevision: backendEvent.CreateRevision,
		ModRevision:    backendEvent.ModRevision,
		Version:        backendEvent.Version,
		Lease:          backendEvent.LeaseID,
	}
	return event, nil
}

// BatchEventIterator returns a batch-based iterator of all events from minRev to maxRev.
//
// This iterator uses BatchGet to fetch events in batches by pre-generating keys based on
func (s *Snapshot) GetLease(ctx context.Context, leaseID int64) (int64, int64, error) {
	lease, err := s.snapshot.GetLeaseNew(ctx, leaseID)
	if err != nil {
		// Lease not found or error - treat as not found
		return -1, -1, nil
	}
	if lease == nil {
		return -1, -1, nil
	}
	return lease.ExpiresAt.Unix(), int64(lease.TTLSeconds), nil
}

// ListAllLeases returns all active leases from the backend.
func (s *Snapshot) ListAllLeases(ctx context.Context) ([]*backend.LeaseEntry, error) {
	return s.snapshot.ListAllLeases(ctx)
}

// GetExpiredLeases returns leases whose expires_at <= now(), limited to at most
// limit results. A limit of 0 returns all.
func (s *Snapshot) GetExpiredLeases(ctx context.Context, limit int) ([]*backend.LeaseEntry, error) {
	return s.snapshot.GetExpiredLeases(ctx, limit)
}

// GetKeysForLease returns all keys attached to a lease from kv_key_leases.
func (s *Snapshot) GetKeysForLease(ctx context.Context, leaseID int64) ([][]byte, error) {
	return s.snapshot.GetKeysForLease(ctx, leaseID)
}

// GetKeysForLeases returns all keys attached to multiple leases in a single query.
// Returns a map of lease_id to the list of keys attached to that lease.
func (s *Snapshot) GetKeysForLeases(ctx context.Context, leaseIDs []int64) (map[int64][][]byte, error) {
	return s.snapshot.GetKeysForLeases(ctx, leaseIDs)
}

// RangeLatestWithOptions performs a range query with SQL-pushed filtering, sorting, and limiting.
// Returns LatestEntry (key, event_id) pairs for cache-based value fetching.
func (s *Snapshot) RangeLatestWithOptions(ctx context.Context, opts *backend.RangeQueryOptions) ([]backend.LatestEntry, int64, bool, error) {
	return s.snapshot.RangeLatestWithOptions(ctx, opts)
}

// RangeAtRevisionWithOptions performs a historical range query with SQL pushdown.
// Returns LatestEntry pairs for cache-based value fetching.
func (s *Snapshot) RangeAtRevisionWithOptions(ctx context.Context, revision int64, opts *backend.RangeQueryOptions) ([]backend.LatestEntry, int64, bool, error) {
	return s.snapshot.RangeAtRevisionWithOptions(ctx, revision, opts)
}

// GetEventsOrdered fetches events by their IDs from the cache, returning them in input order.
func (s *Snapshot) GetEventsOrdered(ctx context.Context, entries []backend.LatestEntry) ([]*backend.Event, error) {
	return s.eventCache.GetEventsOrdered(ctx, s.snapshot, entries)
}

// NOTE: LeaseKeyMappingIterator has been removed. Lease-key mappings are now
// stored directly in the kv_key_leases table and accessed via GetKeysForLease.

// GetEventByID retrieves an event by its event_id from the snapshot.
// Returns nil if the event doesn't exist or events aren't supported.
func (s *Snapshot) GetEventByID(ctx context.Context, eventID int64) (*backend.Event, error) {
	if eventID == 0 {
		return nil, nil
	}
	return s.snapshot.GetEventByID(ctx, eventID)
}

// Revisions iterates over all events in the revision range [minRevision, maxRevision].
// IMPORTANT: The entry passed to fn is only valid for the duration of the callback.
// If you need to retain the entry after the callback returns, you must make a copy.
//
// This uses a streaming 3-stage pipeline to avoid buffering all data in memory:
// Stage 1: Iterator reads event keys and batches them
// Stage 2: Parallel fetchers check cache and BatchGet from backend
// Stage 3: Processor reorders results and invokes callback
func (s *Snapshot) Revisions(ctx context.Context, minRevision, maxRevision int64, limit int, fn func(key []byte, entry PackedRevisionEntry) (bool, error)) error {
	// Use streaming to avoid loading all events into memory at once.
	// This is critical for large revision ranges (e.g., compaction).
	var iterErr error
	err := s.snapshot.ForEachEventInRevisionRange(ctx, minRevision, maxRevision, limit, func(event *backend.Event) bool {
		packed, releasePacked := snapshotEventToPackedEntryPooled(event)
		cont, err := fn(event.Key, packed)
		releasePacked()
		if err != nil {
			iterErr = err
			return false
		}
		return cont
	})
	if err != nil {
		return err
	}
	return iterErr
}

// RevisionsFiltered is like Revisions but applies a key filter at the SQL level for dramatically
// faster historical replay. Instead of fetching all events in a revision range and filtering in
// Go, only events matching the key predicate are returned from the database.
//
// Key filtering semantics:
//   - key == nil: no key filter applied (same as Revisions)
//   - key != nil && rangeEnd == nil: exact key match
//   - key != nil && rangeEnd != nil: range match [key, rangeEnd)
func (s *Snapshot) RevisionsFiltered(ctx context.Context, minRevision, maxRevision int64, limit int, key, rangeEnd []byte, fn func(k []byte, entry PackedRevisionEntry) (bool, error)) error {
	var iterErr error
	err := s.snapshot.ForEachEventInRevisionRangeFiltered(ctx, minRevision, maxRevision, limit, key, rangeEnd, func(event *backend.Event) bool {
		packed, releasePacked := snapshotEventToPackedEntryPooled(event)
		cont, err := fn(event.Key, packed)
		releasePacked()
		if err != nil {
			iterErr = err
			return false
		}
		return cont
	})
	if err != nil {
		return err
	}
	return iterErr
}
