// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"bytes"
	"context"
	"errors"
	"sync"

	"github.com/Azure/dovetail/backend"

	"github.com/Azure/dovetail/proto/etcd/mvccpb"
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
	snapshot backend.Snapshot
	store    *Store // Reference to store (kept for snapshot helpers)
}

// NewSnapshot creates a new Snapshot with the given backend snapshot and store.
func NewSnapshot(backendSnapshot backend.Snapshot, store *Store) *Snapshot {
	return &Snapshot{
		snapshot: backendSnapshot,
		store:    store,
	}
}

// Close releases resources held by the snapshot.
// This must be called when the snapshot is no longer needed to avoid resource leaks.
func (s *Snapshot) Close() error {
	return s.snapshot.Close()
}

func (s *Snapshot) GetLatest(ctx context.Context, key []byte) (PackedRevisionEntry, error) {
	// Single-hop read: kv_latest holds the current value inline (tombstones excluded).
	event, err := s.snapshot.GetLatestEvent(ctx, key)
	if err != nil {
		return nil, err
	}
	if event == nil {
		return nil, nil
	}

	// Convert backend.Event to PackedRevisionEntry
	return snapshotEventToPackedEntry(event), nil
}

// BatchGetLatest fetches the latest PackedRevisionEntry for multiple keys in a
// single-hop bulk query against kv_latest (value inline, tombstones excluded).
func (s *Snapshot) BatchGetLatest(ctx context.Context, keys [][]byte) (map[string]PackedRevisionEntry, error) {
	if len(keys) == 0 {
		return make(map[string]PackedRevisionEntry), nil
	}

	events, err := s.snapshot.BatchGetLatestEvents(ctx, keys)
	if err != nil {
		return nil, err
	}

	result := make(map[string]PackedRevisionEntry, len(events))
	for keyStr, event := range events {
		if event == nil {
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
// Returns LatestEntry (key, event_id) pairs; values are materialized separately by the caller.
func (s *Snapshot) RangeLatestWithOptions(ctx context.Context, opts *backend.RangeQueryOptions) ([]backend.LatestEntry, int64, bool, error) {
	return s.snapshot.RangeLatestWithOptions(ctx, opts)
}

// RangeAtRevisionWithOptions performs a historical range query with SQL pushdown.
// Returns LatestEntry pairs; values are materialized separately by the caller.
func (s *Snapshot) RangeAtRevisionWithOptions(ctx context.Context, revision int64, opts *backend.RangeQueryOptions) ([]backend.LatestEntry, int64, bool, error) {
	return s.snapshot.RangeAtRevisionWithOptions(ctx, revision, opts)
}

// GetEventsOrdered fetches events by their IDs directly from kv_events, returning
// them in input (key) order and filtering out tombstones.
func (s *Snapshot) GetEventsOrdered(ctx context.Context, entries []backend.LatestEntry) ([]*backend.Event, error) {
	if len(entries) == 0 {
		return nil, nil
	}

	eventIDs := make([]int64, len(entries))
	for i, entry := range entries {
		eventIDs[i] = entry.EventID
	}

	eventsMap, err := s.snapshot.BatchGetEventsByIDs(ctx, eventIDs)
	if err != nil {
		return nil, err
	}

	// Build result in original key order, filtering out tombstones.
	result := make([]*backend.Event, 0, len(entries))
	for _, entry := range entries {
		event, ok := eventsMap[entry.EventID]
		if !ok {
			continue // Event not found
		}
		// Defensive: ensure the fetched event matches the expected key.
		if !bytes.Equal(event.Key, entry.Key) {
			continue
		}
		if event.EventType == backend.EventTypeDelete {
			continue
		}
		result = append(result, event)
	}

	return result, nil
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
