// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"bytes"
	"context"
	"errors"
	"math"

	"github.com/Azure/dovetail/backend"

	"github.com/Azure/dovetail/proto/etcd/mvccpb"
)

// Note: revisionEntryPool is defined in revision_encoding.go alongside RevisionEntry

type Snapshot struct {
	snapshot backend.Snapshot
}

// NewSnapshot creates a new Snapshot with the given backend snapshot.
func NewSnapshot(backendSnapshot backend.Snapshot) *Snapshot {
	return &Snapshot{
		snapshot: backendSnapshot,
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
	event := &mvccpb.Event{}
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

// RangeAtRevisionWithOptions performs a historical range query with SQL pushdown.
// Returns LatestEntry pairs; values are materialized separately by the caller.
func (s *Snapshot) RangeAtRevisionWithOptions(ctx context.Context, revision int64, opts *backend.RangeQueryOptions) ([]backend.LatestEntry, int64, bool, error) {
	return s.snapshot.RangeAtRevisionWithOptions(ctx, revision, opts)
}

// GetEventsOrdered fetches events by (revision, event_id) directly from kv_events, returning
// them in input (key) order and filtering out tombstones.
func (s *Snapshot) GetEventsOrdered(ctx context.Context, entries []backend.LatestEntry) ([]*backend.Event, error) {
	if len(entries) == 0 {
		return nil, nil
	}

	refs := make([]backend.EventRef, len(entries))
	for i, entry := range entries {
		refs[i] = backend.EventRef{Revision: entry.Revision, EventID: entry.EventID}
	}

	eventsMap, err := s.snapshot.BatchGetEventsByIDs(ctx, refs)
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

// GetEventByID retrieves the event ref locates from the snapshot.
// Returns nil if the event doesn't exist or events aren't supported.
func (s *Snapshot) GetEventByID(ctx context.Context, ref backend.EventRef) (*backend.Event, error) {
	if ref.EventID == 0 {
		return nil, nil
	}
	return s.snapshot.GetEventByID(ctx, ref)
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

// historyQueryLimit is the limit to pass RevisionsFilteredAfter for a history
// page of page rows, at most scanLimit, whose callback stops after page rows:
// watchQueryLimit for a cursor scan, whose limit is a SQL LIMIT, and page
// itself for the legacy fallback, whose raw limit of twice its limit bounds
// what it may skip and when it can certify exhaustion.
func (s *Snapshot) historyQueryLimit(scanLimit, page int) int {
	if s.cursorScans() {
		return watchQueryLimit(scanLimit, page)
	}
	return page
}

// cursorScans reports whether history scans resume exactly after a cursor
// (backend.EventCursorSnapshot), rather than through the legacy fallback.
func (s *Snapshot) cursorScans() bool {
	_, ok := s.snapshot.(backend.EventCursorSnapshot)
	return ok
}

var errEventCursorUnsupported = errors.New("event cursor replay unsupported: ambiguous exhaustion of bounded legacy scan")

// RevisionsFilteredAfter is like RevisionsFiltered but scans strictly after the
// storage cursor (minRevision, afterEventID). Entries are callback-scoped.
// Without cursor support, a bounded legacy scan must not certify exhaustion
// when its raw limit could hide more eligible events.
func (s *Snapshot) RevisionsFilteredAfter(ctx context.Context, minRevision, maxRevision, afterEventID int64, limit int, key, rangeEnd []byte, fn func(k []byte, entry PackedRevisionEntry) (bool, error)) error {
	var iterErr error
	var callbackStopped bool
	emit := func(event *backend.Event) bool {
		packed, releasePacked := snapshotEventToPackedEntryPooled(event)
		cont, err := fn(event.Key, packed)
		releasePacked()
		if err != nil {
			iterErr = err
			return false
		}
		callbackStopped = !cont
		return cont
	}

	var err error
	var ambiguous bool
	if cursorSnapshot, ok := s.snapshot.(backend.EventCursorSnapshot); ok {
		err = cursorSnapshot.ForEachEventInRevisionRangeFilteredAfter(ctx, minRevision, maxRevision, afterEventID, limit, key, rangeEnd, emit)
	} else {
		if limit <= 0 || limit > math.MaxInt/2 {
			return errEventCursorUnsupported
		}
		var rawCount, eligibleCount int
		err = s.snapshot.ForEachEventInRevisionRangeFiltered(ctx, minRevision, maxRevision, 2*limit, key, rangeEnd, func(event *backend.Event) bool {
			rawCount++
			if event.Revision < minRevision || (event.Revision == minRevision && event.EventID <= afterEventID) {
				return true
			}
			eligibleCount++
			cont := emit(event)
			return cont && eligibleCount < limit
		})
		ambiguous = !callbackStopped && eligibleCount < limit && rawCount >= 2*limit
	}
	if err != nil {
		return err
	}
	if iterErr != nil {
		return iterErr
	}
	if ambiguous {
		return errEventCursorUnsupported
	}
	return nil
}
