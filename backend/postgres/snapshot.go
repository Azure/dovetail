// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/pkg/logger"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

var _ backend.Snapshot = (*Snapshot)(nil)

// Snapshot implements the backend.Snapshot interface with true snapshot isolation.
// It holds a dedicated connection and REPEATABLE READ transaction to ensure
// consistent reads across multiple operations.
type Snapshot struct {
	backend *Backend      // Reference to parent backend for async cleanup
	conn    *pgxpool.Conn // Dedicated connection from the pool
	tx      pgx.Tx        // REPEATABLE READ read-only transaction
	ctx     context.Context
	closed  bool // Tracks whether Close() has been called
}

// Close releases the snapshot's database connection back to the pool.
// This uses async cleanup to avoid blocking the caller on the Rollback() network RTT.
func (s *Snapshot) Close() error {
	if s.closed {
		return nil
	}
	s.closed = true

	// If backend is closed, the cleanup channel is closed - do synchronous cleanup.
	// Check this before trying to send to avoid panic on closed channel.
	if s.backend.closed.Load() {
		rollbackWithTimeout(s.tx)
		s.conn.Release()
		return nil
	}

	// Non-blocking: send to cleanup worker for async rollback and release.
	// This removes the 1-2ms blocking Rollback() call from the critical path.
	select {
	case s.backend.cleanupCh <- &cleanupItem{tx: s.tx, conn: s.conn}:
		// Successfully queued for async cleanup
	default:
		// Channel full - do synchronous cleanup as fallback
		s.backend.cleanupFallbacks.Add(1)
		if s.backend.cleanupFallbacks.Load()%1000 == 1 {
			logger.Warn("Cleanup channel full, using synchronous fallback",
				"total_fallbacks", s.backend.cleanupFallbacks.Load())
		}
		rollbackWithTimeout(s.tx)
		s.conn.Release()
	}
	return nil
}

// GetMaxRevision retrieves the maximum revision from kv_events using an efficient aggregate query.
// This is O(log n) with the B-tree index, avoiding a full table scan.
// Returns 0 if the table is empty.
func (s *Snapshot) GetMaxRevision(ctx context.Context) (int64, error) {
	if s.closed {
		return 0, fmt.Errorf("snapshot is closed")
	}

	var maxRev *int64
	err := s.tx.QueryRow(ctx, "SELECT MAX(revision) FROM kv_events").Scan(&maxRev)
	if err != nil {
		return 0, fmt.Errorf("failed to get max revision: %w", err)
	}
	if maxRev == nil {
		return 0, nil // Empty database
	}
	return *maxRev, nil
}

// GetMinRevision retrieves the minimum revision from kv_events using an efficient aggregate query.
// This is O(log n) with the B-tree index, avoiding a full table scan.
// Returns 0 if the table is empty.
func (s *Snapshot) GetMinRevision(ctx context.Context) (int64, error) {
	if s.closed {
		return 0, fmt.Errorf("snapshot is closed")
	}

	var minRev *int64
	err := s.tx.QueryRow(ctx, "SELECT MIN(revision) FROM kv_events").Scan(&minRev)
	if err != nil {
		return 0, fmt.Errorf("failed to get min revision: %w", err)
	}
	if minRev == nil {
		return 0, nil // Empty database
	}
	return *minRev, nil
}

// GetLatestEvent retrieves the latest event for a key by joining kv_latest with kv_events.
// Returns nil if the key doesn't exist or is a tombstone (deleted).
// This is a postgres-native operation that bypasses the legacy kv table.
func (s *Snapshot) GetLatestEvent(ctx context.Context, key []byte) (*Event, error) {
	if s.closed {
		return nil, fmt.Errorf("snapshot is closed")
	}

	var event Event
	err := s.tx.QueryRow(ctx, `
		SELECT e.event_id, e.revision, e.key, e.value, e.event_type,
		       COALESCE(e.lease_id, 0), e.create_revision, e.mod_revision, e.version, COALESCE(e.prev_event_id, 0)
		FROM kv_latest l
		JOIN kv_events e ON l.event_id = e.event_id
		WHERE l.key = $1
	`, key).Scan(&event.EventID, &event.Revision, &event.Key, &event.Value,
		&event.EventType, &event.LeaseID, &event.CreateRevision, &event.ModRevision, &event.Version, &event.PrevEventID)

	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil // Key doesn't exist
	}
	if err != nil {
		return nil, fmt.Errorf("failed to get latest event: %w", err)
	}

	// Return nil if it's a tombstone (delete event)
	if event.EventType == EventTypeDelete {
		return nil, nil
	}

	return &event, nil
}

// BatchGetLatestEvents retrieves the latest events for multiple keys in a single query.
// Returns a map of key strings to events. Keys that don't exist or are tombstones
// are not included in the result map.
// This is a postgres-native operation that bypasses the legacy kv table.
func (s *Snapshot) BatchGetLatestEvents(ctx context.Context, keys [][]byte) (map[string]*Event, error) {
	if s.closed {
		return nil, fmt.Errorf("snapshot is closed")
	}

	if len(keys) == 0 {
		return make(map[string]*Event), nil
	}

	rows, err := s.tx.Query(ctx, `
		SELECT e.event_id, e.revision, e.key, e.value, e.event_type,
		       COALESCE(e.lease_id, 0), e.create_revision, e.mod_revision, e.version, COALESCE(e.prev_event_id, 0)
		FROM kv_latest l
		JOIN kv_events e ON l.event_id = e.event_id
		WHERE l.key = ANY($1::bytea[])
	`, byteaArray(keys))
	if err != nil {
		return nil, fmt.Errorf("failed to batch get latest events: %w", err)
	}
	defer rows.Close()

	result := make(map[string]*Event, len(keys))
	for rows.Next() {
		event := &Event{}
		err := rows.Scan(&event.EventID, &event.Revision, &event.Key, &event.Value,
			&event.EventType, &event.LeaseID, &event.CreateRevision, &event.ModRevision, &event.Version, &event.PrevEventID)
		if err != nil {
			return nil, fmt.Errorf("failed to scan event row: %w", err)
		}
		// Skip tombstones (deleted keys)
		if event.EventType != EventTypeDelete {
			result[string(event.Key)] = event
		}
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("batch get latest events row iteration error: %w", err)
	}

	return result, nil
}

// BatchGetLatestEventIDs returns event_ids for keys from kv_latest only (no JOIN).
// This is used for the split query approach where events can be cached by event_id.
func (s *Snapshot) BatchGetLatestEventIDs(ctx context.Context, keys [][]byte) (map[string]int64, error) {
	if s.closed {
		return nil, fmt.Errorf("snapshot is closed")
	}

	if len(keys) == 0 {
		return make(map[string]int64), nil
	}

	rows, err := s.tx.Query(ctx, `
		SELECT key, event_id FROM kv_latest WHERE key = ANY($1::bytea[])
	`, byteaArray(keys))
	if err != nil {
		return nil, fmt.Errorf("failed to batch get latest event IDs: %w", err)
	}
	defer rows.Close()

	result := make(map[string]int64, len(keys))
	for rows.Next() {
		var key []byte
		var eventID int64
		if err := rows.Scan(&key, &eventID); err != nil {
			return nil, fmt.Errorf("failed to scan latest event ID row: %w", err)
		}
		result[string(key)] = eventID
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("batch get latest event IDs row iteration error: %w", err)
	}

	return result, nil
}

// BatchGetEventsByIDs fetches events by their event_ids from kv_events.
// This is used for the split query approach where events can be cached by event_id.
func (s *Snapshot) BatchGetEventsByIDs(ctx context.Context, eventIDs []int64) (map[int64]*Event, error) {
	if s.closed {
		return nil, fmt.Errorf("snapshot is closed")
	}

	if len(eventIDs) == 0 {
		return make(map[int64]*Event), nil
	}

	rows, err := s.tx.Query(ctx, `
		SELECT event_id, revision, key, value, event_type,
		       COALESCE(lease_id, 0), create_revision, mod_revision, version, COALESCE(prev_event_id, 0)
		FROM kv_events WHERE event_id = ANY($1::bigint[])
	`, eventIDs)
	if err != nil {
		return nil, fmt.Errorf("failed to batch get events by IDs: %w", err)
	}
	defer rows.Close()

	result := make(map[int64]*Event, len(eventIDs))
	for rows.Next() {
		event := &Event{}
		err := rows.Scan(&event.EventID, &event.Revision, &event.Key, &event.Value,
			&event.EventType, &event.LeaseID, &event.CreateRevision, &event.ModRevision, &event.Version, &event.PrevEventID)
		if err != nil {
			return nil, fmt.Errorf("failed to scan event row: %w", err)
		}
		result[event.EventID] = event
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("batch get events by IDs row iteration error: %w", err)
	}

	return result, nil
}

// BatchGetLatestMetadata retrieves metadata (without values) for multiple keys
// using a single join query. This is the fast path for prefetch when PrevKv is
// not needed, avoiding the overhead of transferring large values.
func (s *Snapshot) BatchGetLatestMetadata(ctx context.Context, keys [][]byte) (map[string]*backend.EventMetadata, error) {
	if s.closed {
		return nil, fmt.Errorf("snapshot is closed")
	}

	if len(keys) == 0 {
		return make(map[string]*backend.EventMetadata), nil
	}

	rows, err := s.tx.Query(ctx, `
		SELECT l.key, e.event_id, e.create_revision, e.mod_revision, e.version,
		       COALESCE(e.lease_id, 0), e.event_type
		FROM kv_latest l
		JOIN kv_events e ON l.event_id = e.event_id
		WHERE l.key = ANY($1::bytea[])
	`, byteaArray(keys))
	if err != nil {
		return nil, fmt.Errorf("failed to batch get latest metadata: %w", err)
	}
	defer rows.Close()

	result := make(map[string]*backend.EventMetadata, len(keys))
	for rows.Next() {
		var key []byte
		meta := &backend.EventMetadata{}
		if err := rows.Scan(&key, &meta.EventID, &meta.CreateRevision, &meta.ModRevision,
			&meta.Version, &meta.LeaseID, &meta.EventType); err != nil {
			return nil, fmt.Errorf("failed to scan latest metadata row: %w", err)
		}
		result[string(key)] = meta
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("batch get latest metadata row iteration error: %w", err)
	}

	return result, nil
}

// GetLatestEventID returns the event_id for a key from kv_latest only (no JOIN).
// Returns event_id, found, error.
func (s *Snapshot) GetLatestEventID(ctx context.Context, key []byte) (int64, bool, error) {
	if s.closed {
		return 0, false, fmt.Errorf("snapshot is closed")
	}

	var eventID int64
	err := s.tx.QueryRow(ctx, `
		SELECT event_id FROM kv_latest WHERE key = $1
	`, key).Scan(&eventID)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf("failed to get latest event ID: %w", err)
	}
	return eventID, true, nil
}

// RangeLatestEventIDs returns key/event_id pairs from kv_latest for the given range (no JOIN).
// Returns entries in key order.
func (s *Snapshot) RangeLatestEventIDs(ctx context.Context, startKey, endKey []byte, limit int) ([]LatestEntry, error) {
	if s.closed {
		return nil, fmt.Errorf("snapshot is closed")
	}

	var rows pgx.Rows
	var err error

	if len(endKey) == 0 {
		if limit > 0 {
			rows, err = s.tx.Query(ctx, `
				SELECT key, event_id FROM kv_latest
				WHERE key >= $1
				ORDER BY key
				LIMIT $2
			`, startKey, limit)
		} else {
			rows, err = s.tx.Query(ctx, `
				SELECT key, event_id FROM kv_latest
				WHERE key >= $1
				ORDER BY key
			`, startKey)
		}
	} else {
		if limit > 0 {
			rows, err = s.tx.Query(ctx, `
				SELECT key, event_id FROM kv_latest
				WHERE key >= $1 AND key < $2
				ORDER BY key
				LIMIT $3
			`, startKey, endKey, limit)
		} else {
			rows, err = s.tx.Query(ctx, `
				SELECT key, event_id FROM kv_latest
				WHERE key >= $1 AND key < $2
				ORDER BY key
			`, startKey, endKey)
		}
	}

	if err != nil {
		return nil, fmt.Errorf("failed to range latest event IDs: %w", err)
	}
	defer rows.Close()

	var entries []LatestEntry
	for rows.Next() {
		var entry LatestEntry
		if err := rows.Scan(&entry.Key, &entry.EventID); err != nil {
			return nil, fmt.Errorf("failed to scan latest entry: %w", err)
		}
		entries = append(entries, entry)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("range latest event IDs row iteration error: %w", err)
	}

	return entries, nil
}

// RangeLatestEventIDsIter returns a streaming iterator over LatestEntry results.
// This is more memory-efficient than RangeLatestEventIDs for large result sets.
// Caller must call Close() when done.
func (s *Snapshot) RangeLatestEventIDsIter(ctx context.Context, startKey, endKey []byte) (backend.LatestEntryIterator, error) {
	if s.closed {
		return nil, fmt.Errorf("snapshot is closed")
	}

	var rows pgx.Rows
	var err error

	if len(endKey) == 0 {
		rows, err = s.tx.Query(ctx, `
			SELECT key, event_id FROM kv_latest
			WHERE key >= $1
			ORDER BY key
		`, startKey)
	} else {
		rows, err = s.tx.Query(ctx, `
			SELECT key, event_id FROM kv_latest
			WHERE key >= $1 AND key < $2
			ORDER BY key
		`, startKey, endKey)
	}

	if err != nil {
		return nil, fmt.Errorf("failed to create latest entry iterator: %w", err)
	}

	iter := &StreamingLatestEntryIterator{
		rows: rows,
		ctx:  ctx,
	}
	iter.advance() // Prime first entry

	return iter, nil
}

// GetEventAtRevision retrieves the event for a key at a specific revision.
// Queries kv_events directly for revision <= requested.
func (s *Snapshot) GetEventAtRevision(ctx context.Context, key []byte, revision int64) (*Event, error) {
	if s.closed {
		return nil, fmt.Errorf("snapshot is closed")
	}

	var event Event
	err := s.tx.QueryRow(ctx, `
		SELECT event_id, revision, key, value, event_type,
		       COALESCE(lease_id, 0), create_revision, mod_revision, version, COALESCE(prev_event_id, 0)
		FROM kv_events
		WHERE key = $1 AND revision <= $2
		ORDER BY revision DESC, event_id DESC
		LIMIT 1
	`, key, revision).Scan(&event.EventID, &event.Revision, &event.Key, &event.Value,
		&event.EventType, &event.LeaseID, &event.CreateRevision, &event.ModRevision, &event.Version, &event.PrevEventID)

	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil // No event at or before this revision
	}
	if err != nil {
		return nil, fmt.Errorf("failed to get event at revision: %w", err)
	}

	return &event, nil
}

// GetEventsByRevisionRange retrieves all events in a revision range.
// Used for watch streaming and compaction.
// NOTE: This method loads all events into memory. For large ranges, prefer ForEachEventInRevisionRange.
func (s *Snapshot) GetEventsByRevisionRange(ctx context.Context, startRevision, endRevision int64) ([]*Event, error) {
	if s.closed {
		return nil, fmt.Errorf("snapshot is closed")
	}

	rows, err := s.tx.Query(ctx, `
		SELECT event_id, revision, key, value, event_type,
		       COALESCE(lease_id, 0), create_revision, mod_revision, version, COALESCE(prev_event_id, 0)
		FROM kv_events
		WHERE revision >= $1 AND revision <= $2
		ORDER BY revision, event_id
	`, startRevision, endRevision)
	if err != nil {
		return nil, fmt.Errorf("failed to query events by revision range: %w", err)
	}
	defer rows.Close()

	var events []*Event
	for rows.Next() {
		event := &Event{}
		err := rows.Scan(&event.EventID, &event.Revision, &event.Key, &event.Value,
			&event.EventType, &event.LeaseID, &event.CreateRevision, &event.ModRevision, &event.Version, &event.PrevEventID)
		if err != nil {
			return nil, fmt.Errorf("failed to scan event row: %w", err)
		}
		events = append(events, event)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("events by revision range row iteration error: %w", err)
	}

	return events, nil
}

// ForEachEventInRevisionRange iterates over events in a revision range without buffering in memory.
// The callback receives each event one at a time. Return false from the callback to stop iteration.
// This is more memory-efficient than GetEventsByRevisionRange for large ranges.
// The query includes a LEFT JOIN to include previous event data for PrevKv support.
// If limit > 0, the SQL query includes a LIMIT clause to bound the result set,
// preventing pgx from having to drain unconsumed rows on early exit.
func (s *Snapshot) ForEachEventInRevisionRange(ctx context.Context, minRevision, maxRevision int64, limit int, fn func(*Event) bool) error {
	if s.closed {
		return fmt.Errorf("snapshot is closed")
	}

	// Use a LEFT JOIN to include previous event data, avoiding the need for
	// separate GetEventByID calls which would fail with "conn busy" during streaming.
	query := `
		SELECT e.event_id, e.revision, e.key, e.value, e.event_type,
		       COALESCE(e.lease_id, 0), e.create_revision, e.mod_revision, e.version, COALESCE(e.prev_event_id, 0),
		       p.value, COALESCE(p.create_revision, 0), COALESCE(p.mod_revision, 0), COALESCE(p.version, 0), COALESCE(p.lease_id, 0)
		FROM kv_events e
		LEFT JOIN kv_events p ON e.prev_event_id = p.event_id
		WHERE e.revision >= $1 AND e.revision <= $2
		ORDER BY e.revision, e.event_id
	`
	if limit > 0 {
		query += fmt.Sprintf(" LIMIT %d", limit)
	}

	rows, err := s.tx.Query(ctx, query, minRevision, maxRevision)
	if err != nil {
		return fmt.Errorf("failed to query events: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		event := getPooledEvent()
		if err := rows.Scan(&event.EventID, &event.Revision, &event.Key, &event.Value,
			&event.EventType, &event.LeaseID, &event.CreateRevision, &event.ModRevision, &event.Version, &event.PrevEventID,
			&event.PrevKvValue, &event.PrevKvCreateRevision, &event.PrevKvModRevision, &event.PrevKvVersion, &event.PrevKvLease); err != nil {
			returnPooledEvent(event)
			return fmt.Errorf("failed to scan event: %w", err)
		}
		if !fn(event) {
			returnPooledEvent(event)
			break // Stop iteration — fall through to rows.Err() check
		}
		returnPooledEvent(event)
	}

	return rows.Err()
}

// ForEachEventInRevisionRangeFiltered iterates over events in a revision range with an optional
// key filter pushed down to SQL. This avoids fetching all events in a revision range and
// filtering in Go, dramatically speeding up historical replay for narrow key patterns.
//
// Key filtering semantics:
//   - key == nil: no key filter (same as ForEachEventInRevisionRange)
//   - key != nil && rangeEnd == nil: exact key match (WHERE e.key = $3)
//   - key != nil && rangeEnd != nil: range match (WHERE e.key >= $3 AND e.key < $4)
func (s *Snapshot) ForEachEventInRevisionRangeFiltered(ctx context.Context, minRevision, maxRevision int64, limit int, key, rangeEnd []byte, fn func(*Event) bool) error {
	if s.closed {
		return fmt.Errorf("snapshot is closed")
	}

	// Fast path: no key filter — delegate to the existing unfiltered method.
	if key == nil {
		return s.ForEachEventInRevisionRange(ctx, minRevision, maxRevision, limit, fn)
	}

	// Build query with key filter pushed into the WHERE clause so PostgreSQL can
	// use the kv_events_key_revision_idx composite index instead of scanning the
	// entire revision range.
	var query string
	var args []any
	if rangeEnd == nil {
		// Exact key match.
		query = `
			SELECT e.event_id, e.revision, e.key, e.value, e.event_type,
			       COALESCE(e.lease_id, 0), e.create_revision, e.mod_revision, e.version, COALESCE(e.prev_event_id, 0),
			       p.value, COALESCE(p.create_revision, 0), COALESCE(p.mod_revision, 0), COALESCE(p.version, 0), COALESCE(p.lease_id, 0)
			FROM kv_events e
			LEFT JOIN kv_events p ON e.prev_event_id = p.event_id
			WHERE e.revision >= $1 AND e.revision <= $2 AND e.key = $3
			ORDER BY e.revision, e.event_id
		`
		args = []any{minRevision, maxRevision, key}
	} else {
		// Range/prefix match: [key, rangeEnd).
		query = `
			SELECT e.event_id, e.revision, e.key, e.value, e.event_type,
			       COALESCE(e.lease_id, 0), e.create_revision, e.mod_revision, e.version, COALESCE(e.prev_event_id, 0),
			       p.value, COALESCE(p.create_revision, 0), COALESCE(p.mod_revision, 0), COALESCE(p.version, 0), COALESCE(p.lease_id, 0)
			FROM kv_events e
			LEFT JOIN kv_events p ON e.prev_event_id = p.event_id
			WHERE e.revision >= $1 AND e.revision <= $2 AND e.key >= $3 AND e.key < $4
			ORDER BY e.revision, e.event_id
		`
		args = []any{minRevision, maxRevision, key, rangeEnd}
	}
	if limit > 0 {
		query += fmt.Sprintf(" LIMIT %d", limit)
	}

	rows, err := s.tx.Query(ctx, query, args...)
	if err != nil {
		return fmt.Errorf("failed to query filtered events: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		event := getPooledEvent()
		if err := rows.Scan(&event.EventID, &event.Revision, &event.Key, &event.Value,
			&event.EventType, &event.LeaseID, &event.CreateRevision, &event.ModRevision, &event.Version, &event.PrevEventID,
			&event.PrevKvValue, &event.PrevKvCreateRevision, &event.PrevKvModRevision, &event.PrevKvVersion, &event.PrevKvLease); err != nil {
			returnPooledEvent(event)
			return fmt.Errorf("failed to scan filtered event: %w", err)
		}
		if !fn(event) {
			returnPooledEvent(event)
			break // Stop iteration — fall through to rows.Err() check
		}
		returnPooledEvent(event)
	}

	return rows.Err()
}

// GetLeaseNew retrieves lease information.
func (s *Snapshot) GetLeaseNew(ctx context.Context, leaseID int64) (*LeaseEntry, error) {
	if s.closed {
		return nil, fmt.Errorf("snapshot is closed")
	}

	var lease LeaseEntry
	err := s.tx.QueryRow(ctx, `
		SELECT lease_id, ttl_seconds, expires_at
		FROM kv_leases
		WHERE lease_id = $1
	`, leaseID).Scan(&lease.LeaseID, &lease.TTLSeconds, &lease.ExpiresAt)

	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("failed to get lease: %w", err)
	}

	return &lease, nil
}

// GetExpiredLeases returns all leases that have expired, limited to at most
// limit results (ordered by lease_id). A limit of 0 returns all.
func (s *Snapshot) GetExpiredLeases(ctx context.Context, limit int) ([]*LeaseEntry, error) {
	if s.closed {
		return nil, fmt.Errorf("snapshot is closed")
	}

	query := `
		SELECT lease_id, ttl_seconds, expires_at
		FROM kv_leases
		WHERE expires_at <= now()
	`
	var args []any
	if limit > 0 {
		query += ` LIMIT $1`
		args = append(args, limit)
	}

	rows, err := s.tx.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("failed to query expired leases: %w", err)
	}
	defer rows.Close()

	var leases []*LeaseEntry
	for rows.Next() {
		lease := &LeaseEntry{}
		if err := rows.Scan(&lease.LeaseID, &lease.TTLSeconds, &lease.ExpiresAt); err != nil {
			return nil, fmt.Errorf("failed to scan lease: %w", err)
		}
		leases = append(leases, lease)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("expired leases iteration error: %w", err)
	}

	return leases, nil
}

// GetKeysForLease returns all keys attached to a lease.
func (s *Snapshot) GetKeysForLease(ctx context.Context, leaseID int64) ([][]byte, error) {
	if s.closed {
		return nil, fmt.Errorf("snapshot is closed")
	}

	rows, err := s.tx.Query(ctx, `SELECT key FROM kv_key_leases WHERE lease_id = $1`, leaseID)
	if err != nil {
		return nil, fmt.Errorf("failed to query keys for lease: %w", err)
	}
	defer rows.Close()

	var keys [][]byte
	for rows.Next() {
		var key []byte
		if err := rows.Scan(&key); err != nil {
			return nil, fmt.Errorf("failed to scan key: %w", err)
		}
		keys = append(keys, key)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("keys for lease iteration error: %w", err)
	}

	return keys, nil
}

// GetKeysForLeases returns all keys attached to multiple leases in a single query.
// Returns a map of lease_id to the list of keys attached to that lease.
func (s *Snapshot) GetKeysForLeases(ctx context.Context, leaseIDs []int64) (map[int64][][]byte, error) {
	if s.closed {
		return nil, fmt.Errorf("snapshot is closed")
	}

	if len(leaseIDs) == 0 {
		return make(map[int64][][]byte), nil
	}

	rows, err := s.tx.Query(ctx, `SELECT lease_id, key FROM kv_key_leases WHERE lease_id = ANY($1::bigint[])`, leaseIDs)
	if err != nil {
		return nil, fmt.Errorf("failed to query keys for leases: %w", err)
	}
	defer rows.Close()

	result := make(map[int64][][]byte, len(leaseIDs))
	for rows.Next() {
		var leaseID int64
		var key []byte
		if err := rows.Scan(&leaseID, &key); err != nil {
			return nil, fmt.Errorf("failed to scan key for lease: %w", err)
		}
		result[leaseID] = append(result[leaseID], key)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("keys for leases iteration error: %w", err)
	}

	return result, nil
}

// ListAllLeases returns all active leases.
func (s *Snapshot) ListAllLeases(ctx context.Context) ([]*LeaseEntry, error) {
	if s.closed {
		return nil, fmt.Errorf("snapshot is closed")
	}

	rows, err := s.tx.Query(ctx, `
		SELECT lease_id, ttl_seconds, expires_at
		FROM kv_leases
		ORDER BY lease_id
	`)
	if err != nil {
		return nil, fmt.Errorf("failed to query all leases: %w", err)
	}
	defer rows.Close()

	var leases []*LeaseEntry
	for rows.Next() {
		lease := &LeaseEntry{}
		if err := rows.Scan(&lease.LeaseID, &lease.TTLSeconds, &lease.ExpiresAt); err != nil {
			return nil, fmt.Errorf("failed to scan lease: %w", err)
		}
		leases = append(leases, lease)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("all leases iteration error: %w", err)
	}

	return leases, nil
}

// GetEventByID retrieves a single event by its event_id.
func (s *Snapshot) GetEventByID(ctx context.Context, eventID int64) (*Event, error) {
	if s.closed {
		return nil, fmt.Errorf("snapshot is closed")
	}

	var event Event
	err := s.tx.QueryRow(ctx, `
		SELECT event_id, revision, key, value, event_type,
		       COALESCE(lease_id, 0), create_revision, mod_revision, version, COALESCE(prev_event_id, 0)
		FROM kv_events
		WHERE event_id = $1
	`, eventID).Scan(&event.EventID, &event.Revision, &event.Key, &event.Value,
		&event.EventType, &event.LeaseID, &event.CreateRevision, &event.ModRevision, &event.Version, &event.PrevEventID)

	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("failed to get event by ID: %w", err)
	}

	return &event, nil
}

// ScanWatchIndex returns an iterator over watch index entries for a pattern.
// Entries are ordered by (revision, sequence) and filtered to the given revision range.
// The compound cursor (minRevision, minSequence) skips entries at or before that point.
// If limit > 0, at most limit entries are returned. Pass 0 for unlimited.
func (s *Snapshot) ScanWatchIndex(ctx context.Context, patternType backend.WatchPatternType, patternKey []byte, minRevision, maxRevision, minSequence int64, limit int) (backend.WatchIndexIterator, error) {
	if s.closed {
		return nil, fmt.Errorf("snapshot is closed")
	}

	var query string
	var args []interface{}

	if minSequence > 0 {
		// Compound cursor: skip entries at or before (minRevision, minSequence).
		// This handles the case where a previous poll delivered some but not all
		// events at minRevision.
		query = `
		SELECT pattern_type, pattern_key, revision, sequence, event_key, event_type,
		       event_value, create_revision, mod_revision, version, COALESCE(lease_id, 0), event_id, COALESCE(prev_event_id, 0)
		FROM kv_watch_index
		WHERE pattern_type = $1
		  AND pattern_key = $2
		  AND ((revision = $3 AND sequence > $4) OR revision > $3)
		  AND revision <= $5
		ORDER BY revision, sequence`
		args = []interface{}{patternType, patternKey, minRevision, minSequence, maxRevision}
	} else {
		// Simple revision range (no sequence cursor).
		query = `
		SELECT pattern_type, pattern_key, revision, sequence, event_key, event_type,
		       event_value, create_revision, mod_revision, version, COALESCE(lease_id, 0), event_id, COALESCE(prev_event_id, 0)
		FROM kv_watch_index
		WHERE pattern_type = $1
		  AND pattern_key = $2
		  AND revision >= $3
		  AND revision <= $4
		ORDER BY revision, sequence`
		args = []interface{}{patternType, patternKey, minRevision, maxRevision}
	}

	if limit > 0 {
		query += fmt.Sprintf(" LIMIT %d", limit)
	}

	rows, err := s.tx.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("failed to scan watch index: %w", err)
	}

	return &WatchIndexIteratorImpl{
		rows:  rows,
		valid: false,
	}, nil
}

// ScanWatchIndexAll returns an iterator over watch index entries across ALL patterns
// within the given revision range. Entries are ordered by (pattern_type, pattern_key,
// revision, sequence) for efficient fan-out to watchers grouped by pattern.
// Uses the existing kv_watch_index_revision_idx on (revision) for the range filter.
func (s *Snapshot) ScanWatchIndexAll(ctx context.Context, minRevision, maxRevision int64) (backend.WatchIndexIterator, error) {
	if s.closed {
		return nil, fmt.Errorf("snapshot is closed")
	}

	rows, err := s.tx.Query(ctx, `
		SELECT pattern_type, pattern_key, revision, sequence, event_key, event_type,
		       event_value, create_revision, mod_revision, version, COALESCE(lease_id, 0), event_id, COALESCE(prev_event_id, 0)
		FROM kv_watch_index
		WHERE revision >= $1
		  AND revision <= $2
		ORDER BY pattern_type, pattern_key, revision, sequence
	`, minRevision, maxRevision)
	if err != nil {
		return nil, fmt.Errorf("failed to scan watch index all: %w", err)
	}

	return &WatchIndexIteratorImpl{
		rows:  rows,
		valid: false,
	}, nil
}

// ListWatchPatterns returns all registered watch patterns in the cluster.
func (s *Snapshot) ListWatchPatterns(ctx context.Context) ([]*backend.WatchPatternRegistration, error) {
	if s.closed {
		return nil, fmt.Errorf("snapshot is closed")
	}

	rows, err := s.tx.Query(ctx, `
		SELECT pattern_type, pattern_key, instance_id, EXTRACT(EPOCH FROM heartbeat_at) * 1000000000
		FROM kv_watch_registry
	`)
	if err != nil {
		return nil, fmt.Errorf("failed to list watch patterns: %w", err)
	}
	defer rows.Close()

	var patterns []*backend.WatchPatternRegistration
	for rows.Next() {
		pattern := &backend.WatchPatternRegistration{}
		var heartbeatNanos float64
		if err := rows.Scan(&pattern.PatternType, &pattern.PatternKey, &pattern.InstanceID, &heartbeatNanos); err != nil {
			return nil, fmt.Errorf("failed to scan watch pattern: %w", err)
		}
		pattern.HeartbeatAt = int64(heartbeatNanos)
		patterns = append(patterns, pattern)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("watch patterns iteration error: %w", err)
	}

	return patterns, nil
}

// CleanupStaleWatchPatterns removes patterns with heartbeat older than the given time.
// Returns the number of patterns removed.
func (s *Snapshot) CleanupStaleWatchPatterns(ctx context.Context, olderThan time.Time) (int64, error) {
	if s.closed {
		return 0, fmt.Errorf("snapshot is closed")
	}

	result, err := s.tx.Exec(ctx, `
		DELETE FROM kv_watch_registry WHERE heartbeat_at < $1
	`, olderThan)
	if err != nil {
		return 0, fmt.Errorf("failed to cleanup stale watch patterns: %w", err)
	}

	return result.RowsAffected(), nil
}

// GetWatchRegistryVersion returns the current watch registry version.
func (s *Snapshot) GetWatchRegistryVersion(ctx context.Context) (int64, error) {
	if s.closed {
		return 0, fmt.Errorf("snapshot is closed")
	}

	var version int64
	err := s.tx.QueryRow(ctx, `
		SELECT version FROM watch_registry_version WHERE id = true
	`).Scan(&version)
	if err != nil {
		return 0, fmt.Errorf("failed to get watch registry version: %w", err)
	}
	return version, nil
}

// ListWatchRegistryAcks returns all watch registry acknowledgments.
func (s *Snapshot) ListWatchRegistryAcks(ctx context.Context) ([]backend.WatchRegistryAck, error) {
	if s.closed {
		return nil, fmt.Errorf("snapshot is closed")
	}

	rows, err := s.tx.Query(ctx, `
		SELECT instance_id, acked_version, startup_epoch,
		       EXTRACT(EPOCH FROM heartbeat_at) * 1000000000
		FROM watch_registry_ack
	`)
	if err != nil {
		return nil, fmt.Errorf("failed to list watch registry acks: %w", err)
	}
	defer rows.Close()

	var acks []backend.WatchRegistryAck
	for rows.Next() {
		var ack backend.WatchRegistryAck
		var heartbeatNanos float64
		if err := rows.Scan(&ack.InstanceID, &ack.AckedVersion, &ack.StartupEpoch, &heartbeatNanos); err != nil {
			return nil, fmt.Errorf("failed to scan watch registry ack: %w", err)
		}
		ack.HeartbeatAt = int64(heartbeatNanos)
		acks = append(acks, ack)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("watch registry acks iteration error: %w", err)
	}

	return acks, nil
}

// GetCompactedRevision retrieves the compacted revision from storage.
func (s *Snapshot) GetCompactedRevision(ctx context.Context) (int64, error) {
	if s.closed {
		return 0, fmt.Errorf("snapshot is closed")
	}

	var revision int64
	err := s.tx.QueryRow(ctx, `
		SELECT compacted_revision FROM kv_compaction WHERE id = 1
	`).Scan(&revision)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("failed to get compacted revision: %w", err)
	}
	return revision, nil
}

// RangeLatestWithOptions performs a range query with SQL-pushed filtering, sorting, and limiting.
// Returns LatestEntry (key, event_id) pairs - NOT full events with values.
// The caller uses EventCache to fetch actual values by event_id, preserving the cache optimization.
// Returns (entries, totalCount, hasMore, error).
func (s *Snapshot) RangeLatestWithOptions(ctx context.Context, opts *backend.RangeQueryOptions) ([]backend.LatestEntry, int64, bool, error) {
	if s.closed {
		return nil, 0, false, fmt.Errorf("snapshot is closed")
	}

	// Handle CountOnly mode
	if opts.CountOnly {
		count, err := s.countLatestWithOptions(ctx, opts)
		return nil, count, false, err
	}

	// Build the query with all SQL pushdown features
	query, args := s.buildLatestWithOptionsQuery(opts)

	rows, err := s.tx.Query(ctx, query, args...)
	if err != nil {
		return nil, 0, false, fmt.Errorf("failed to range latest with options: %w", err)
	}
	defer rows.Close()

	// Determine fetch limit: request limit + 1 to detect hasMore
	fetchLimit := int(opts.Limit)
	if opts.Limit > 0 {
		fetchLimit = int(opts.Limit) + 1
	}

	entries := make([]backend.LatestEntry, 0, min(fetchLimit, 1000))
	for rows.Next() {
		var entry backend.LatestEntry
		if err := rows.Scan(&entry.Key, &entry.EventID); err != nil {
			return nil, 0, false, fmt.Errorf("failed to scan latest entry: %w", err)
		}
		entries = append(entries, entry)
	}

	if err := rows.Err(); err != nil {
		return nil, 0, false, fmt.Errorf("range latest with options row iteration error: %w", err)
	}

	// Determine hasMore and trim results
	hasMore := false
	if opts.Limit > 0 && int64(len(entries)) > opts.Limit {
		hasMore = true
		entries = entries[:opts.Limit]
	}

	// When paginating, we need the total count of matching keys (not just the page size).
	// The etcd API contract requires RangeResponse.Count to be the total number of keys
	// matching the range, which kube-apiserver uses to drive pagination:
	//   hasMore = int64(len(getResp.Kvs)) < getResp.Count
	// If Count == len(Kvs), pagination stops after the first page.
	totalCount := int64(len(entries))
	if hasMore {
		count, err := s.countLatestWithOptions(ctx, opts)
		if err != nil {
			return nil, 0, false, fmt.Errorf("failed to get total count for pagination: %w", err)
		}
		totalCount = count
	}

	return entries, totalCount, hasMore, nil
}

// countLatestWithOptions returns the count of matching entries without fetching them.
func (s *Snapshot) countLatestWithOptions(ctx context.Context, opts *backend.RangeQueryOptions) (int64, error) {
	query, args := s.buildLatestCountQuery(opts)

	var count int64
	err := s.tx.QueryRow(ctx, query, args...).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("failed to count latest with options: %w", err)
	}
	return count, nil
}

// buildLatestWithOptionsQuery builds the SQL query for RangeLatestWithOptions.
// The query reads from kv_latest directly (denormalized columns).
// Lease expiration is NOT filtered here — expired-lease keys remain visible
// until the background expiration worker generates a DELETE event, matching
// etcd's lease visibility semantics.
func (s *Snapshot) buildLatestWithOptionsQuery(opts *backend.RangeQueryOptions) (string, []interface{}) {
	// Build dynamic ORDER BY clause
	orderBy := s.buildOrderByClause(opts.SortTarget, opts.SortOrder)

	// Build WHERE clause conditions - use denormalized columns from kv_latest
	whereClause := "l.key >= $1 AND l.event_type = 0"
	args := []interface{}{opts.StartKey}
	argNum := 2

	if len(opts.EndKey) > 0 {
		whereClause += fmt.Sprintf(" AND l.key < $%d", argNum)
		args = append(args, opts.EndKey)
		argNum++
	}

	// Lease expiration is NOT filtered here — expired-lease keys remain visible
	// until the background expiration worker generates a DELETE event, matching
	// etcd's lease visibility semantics.

	// Revision filters - use denormalized columns from kv_latest
	if opts.MinModRevision > 0 {
		whereClause += fmt.Sprintf(" AND l.mod_revision >= $%d", argNum)
		args = append(args, opts.MinModRevision)
		argNum++
	}
	if opts.MaxModRevision > 0 {
		whereClause += fmt.Sprintf(" AND l.mod_revision <= $%d", argNum)
		args = append(args, opts.MaxModRevision)
		argNum++
	}
	if opts.MinCreateRevision > 0 {
		whereClause += fmt.Sprintf(" AND l.create_revision >= $%d", argNum)
		args = append(args, opts.MinCreateRevision)
		argNum++
	}
	if opts.MaxCreateRevision > 0 {
		whereClause += fmt.Sprintf(" AND l.create_revision <= $%d", argNum)
		args = append(args, opts.MaxCreateRevision)
		argNum++
	}

	// Build LIMIT clause
	limitClause := ""
	if opts.Limit > 0 {
		// Fetch limit + 1 to detect hasMore
		limitClause = fmt.Sprintf(" LIMIT $%d", argNum)
		args = append(args, opts.Limit+1)
	}

	query := fmt.Sprintf(`
		SELECT l.key, l.event_id
		FROM kv_latest l
		WHERE %s
		ORDER BY %s%s
	`, whereClause, orderBy, limitClause)

	return query, args
}

// buildLatestCountQuery builds the SQL count query for CountOnly mode.
// Uses denormalized columns from kv_latest to avoid JOIN with kv_events.
func (s *Snapshot) buildLatestCountQuery(opts *backend.RangeQueryOptions) (string, []interface{}) {
	whereClause := "l.key >= $1 AND l.event_type = 0"
	args := []interface{}{opts.StartKey}
	argNum := 2

	if len(opts.EndKey) > 0 {
		whereClause += fmt.Sprintf(" AND l.key < $%d", argNum)
		args = append(args, opts.EndKey)
		argNum++
	}

	// Lease expiration is NOT filtered here — expired-lease keys remain visible
	// until the background expiration worker generates a DELETE event, matching
	// etcd's lease visibility semantics.

	// Revision filters - use denormalized columns from kv_latest
	if opts.MinModRevision > 0 {
		whereClause += fmt.Sprintf(" AND l.mod_revision >= $%d", argNum)
		args = append(args, opts.MinModRevision)
		argNum++
	}
	if opts.MaxModRevision > 0 {
		whereClause += fmt.Sprintf(" AND l.mod_revision <= $%d", argNum)
		args = append(args, opts.MaxModRevision)
		argNum++
	}
	if opts.MinCreateRevision > 0 {
		whereClause += fmt.Sprintf(" AND l.create_revision >= $%d", argNum)
		args = append(args, opts.MinCreateRevision)
		argNum++
	}
	if opts.MaxCreateRevision > 0 {
		whereClause += fmt.Sprintf(" AND l.create_revision <= $%d", argNum)
		args = append(args, opts.MaxCreateRevision)
	}

	query := fmt.Sprintf(`
		SELECT COUNT(*)
		FROM kv_latest l
		WHERE %s
	`, whereClause)

	return query, args
}

// buildOrderByClause builds the ORDER BY clause based on SortTarget and SortOrder.
// Uses denormalized columns from kv_latest (l. prefix).
func (s *Snapshot) buildOrderByClause(target backend.SortTarget, order backend.SortOrder) string {
	var primaryCol string
	switch target {
	case backend.SortByKey:
		primaryCol = "l.key"
	case backend.SortByCreate:
		primaryCol = "l.create_revision"
	case backend.SortByMod:
		primaryCol = "l.mod_revision"
	case backend.SortByVersion:
		primaryCol = "l.version"
	case backend.SortByValue:
		// Value is still in kv_events - this case requires JOIN
		// For now, keep using key as fallback since value sort is rare
		primaryCol = "l.key"
	default:
		primaryCol = "l.key"
	}

	direction := "ASC"
	if order == backend.SortDescend {
		direction = "DESC"
	}

	// Add secondary sort by key for deterministic ordering when primary values are equal
	if target == backend.SortByKey {
		return fmt.Sprintf("%s %s", primaryCol, direction)
	}
	return fmt.Sprintf("%s %s, l.key %s", primaryCol, direction, direction)
}

// RangeAtRevisionWithOptions performs a historical range query with SQL pushdown.
// Returns LatestEntry pairs for cache-based value fetching.
func (s *Snapshot) RangeAtRevisionWithOptions(ctx context.Context, revision int64, opts *backend.RangeQueryOptions) ([]backend.LatestEntry, int64, bool, error) {
	if s.closed {
		return nil, 0, false, fmt.Errorf("snapshot is closed")
	}

	// Handle CountOnly mode
	if opts.CountOnly {
		count, err := s.countAtRevisionWithOptions(ctx, revision, opts)
		return nil, count, false, err
	}

	// Build the query with DISTINCT ON for historical queries
	query, args := s.buildAtRevisionWithOptionsQuery(revision, opts)

	rows, err := s.tx.Query(ctx, query, args...)
	if err != nil {
		return nil, 0, false, fmt.Errorf("failed to range at revision with options: %w", err)
	}
	defer rows.Close()

	// Determine fetch limit
	fetchLimit := int(opts.Limit)
	if opts.Limit > 0 {
		fetchLimit = int(opts.Limit) + 1
	}

	entries := make([]backend.LatestEntry, 0, min(fetchLimit, 1000))
	for rows.Next() {
		var entry backend.LatestEntry
		if err := rows.Scan(&entry.Key, &entry.EventID); err != nil {
			return nil, 0, false, fmt.Errorf("failed to scan entry at revision: %w", err)
		}
		entries = append(entries, entry)
	}

	if err := rows.Err(); err != nil {
		return nil, 0, false, fmt.Errorf("range at revision with options row iteration error: %w", err)
	}

	// Determine hasMore and trim results
	hasMore := false
	if opts.Limit > 0 && int64(len(entries)) > opts.Limit {
		hasMore = true
		entries = entries[:opts.Limit]
	}

	// When paginating, we need the total count of matching keys (not just the page size).
	// The etcd API contract requires RangeResponse.Count to be the total number of keys
	// matching the range, which kube-apiserver uses to drive pagination:
	//   hasMore = int64(len(getResp.Kvs)) < getResp.Count
	// If Count == len(Kvs), pagination stops after the first page.
	totalCount := int64(len(entries))
	if hasMore {
		count, err := s.countAtRevisionWithOptions(ctx, revision, opts)
		if err != nil {
			return nil, 0, false, fmt.Errorf("failed to get total count for pagination: %w", err)
		}
		totalCount = count
	}

	return entries, totalCount, hasMore, nil
}

// countAtRevisionWithOptions returns the count for historical queries.
func (s *Snapshot) countAtRevisionWithOptions(ctx context.Context, revision int64, opts *backend.RangeQueryOptions) (int64, error) {
	query, args := s.buildAtRevisionCountQuery(revision, opts)

	var count int64
	err := s.tx.QueryRow(ctx, query, args...).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("failed to count at revision with options: %w", err)
	}
	return count, nil
}

// buildAtRevisionWithOptionsQuery builds the SQL query for historical range queries.
// Uses DISTINCT ON to get the latest event per key at or before the revision, then
// filters to PUT-only events in the outer query so that deleted keys are correctly excluded.
//
// The event_type = 0 (PUT) filter MUST be in the outer WHERE, not the inner WHERE.
// If it were in the inner WHERE, DISTINCT ON would skip any DELETE event and fall back to
// a prior PUT — making a deleted key appear to still exist at that revision.
func (s *Snapshot) buildAtRevisionWithOptionsQuery(revision int64, opts *backend.RangeQueryOptions) (string, []interface{}) {
	// Build WHERE clause for the inner DISTINCT ON query.
	// event_type is intentionally NOT filtered here; we need to see DELETEs so that
	// DISTINCT ON picks the true latest event per key.
	innerWhere := "e.key >= $1 AND e.revision <= $2"
	args := []interface{}{opts.StartKey, revision}
	argNum := 3

	if len(opts.EndKey) > 0 {
		innerWhere += fmt.Sprintf(" AND e.key < $%d", argNum)
		args = append(args, opts.EndKey)
		argNum++
	}

	// NOTE: No lease expiration filter here. Historical queries must return keys as they
	// existed at the requested revision. Lease expiration generates DELETE events which are
	// correctly handled by the outer event_type = 0 filter. Filtering by real-time lease
	// expiry (le.expires_at > NOW()) would incorrectly exclude keys that were alive at the
	// historical revision but whose leases have since expired.

	// Revision filters
	if opts.MinModRevision > 0 {
		innerWhere += fmt.Sprintf(" AND e.mod_revision >= $%d", argNum)
		args = append(args, opts.MinModRevision)
		argNum++
	}
	if opts.MaxModRevision > 0 {
		innerWhere += fmt.Sprintf(" AND e.mod_revision <= $%d", argNum)
		args = append(args, opts.MaxModRevision)
		argNum++
	}
	if opts.MinCreateRevision > 0 {
		innerWhere += fmt.Sprintf(" AND e.create_revision >= $%d", argNum)
		args = append(args, opts.MinCreateRevision)
		argNum++
	}
	if opts.MaxCreateRevision > 0 {
		innerWhere += fmt.Sprintf(" AND e.create_revision <= $%d", argNum)
		args = append(args, opts.MaxCreateRevision)
		argNum++
	}

	// Build outer ORDER BY clause
	outerOrderBy := s.buildHistoricalOrderByClause(opts.SortTarget, opts.SortOrder)

	// Build LIMIT clause
	limitClause := ""
	if opts.Limit > 0 {
		limitClause = fmt.Sprintf(" LIMIT $%d", argNum)
		args = append(args, opts.Limit+1)
	}

	// Inner query: DISTINCT ON picks the latest event (any type) per key at or before revision.
	// Outer query: WHERE event_type = 0 keeps only keys whose latest event is a PUT (i.e. the key exists).
	// Keys whose latest event is a DELETE are correctly excluded.
	// No LEFT JOIN kv_leases — lease expiry is handled via DELETE events, not real-time clock checks.
	query := fmt.Sprintf(`
		SELECT key, event_id FROM (
			SELECT DISTINCT ON (e.key) e.key, e.event_id, e.event_type, e.create_revision, e.mod_revision, e.version, e.value
			FROM kv_events e
			WHERE %s
			ORDER BY e.key, e.revision DESC, e.event_id DESC
		) subq
		WHERE event_type = 0
		ORDER BY %s%s
	`, innerWhere, outerOrderBy, limitClause)

	return query, args
}

// buildAtRevisionCountQuery builds the count query for historical queries.
// Like buildAtRevisionWithOptionsQuery, the event_type = 0 (PUT) filter MUST be in the
// outer WHERE, not the inner WHERE. Placing it inside would cause DISTINCT ON to skip
// DELETE events and fall back to a prior stale PUT, overcounting keys that have been deleted.
func (s *Snapshot) buildAtRevisionCountQuery(revision int64, opts *backend.RangeQueryOptions) (string, []interface{}) {
	// event_type is intentionally NOT filtered here; we need to see DELETEs so that
	// DISTINCT ON picks the true latest event per key.
	innerWhere := "e.key >= $1 AND e.revision <= $2"
	args := []interface{}{opts.StartKey, revision}
	argNum := 3

	if len(opts.EndKey) > 0 {
		innerWhere += fmt.Sprintf(" AND e.key < $%d", argNum)
		args = append(args, opts.EndKey)
		argNum++
	}

	// NOTE: No lease expiration filter here. Historical count queries must count keys as they
	// existed at the requested revision. Lease expiration generates DELETE events which are
	// correctly handled by the outer event_type = 0 filter.

	// Revision filters
	if opts.MinModRevision > 0 {
		innerWhere += fmt.Sprintf(" AND e.mod_revision >= $%d", argNum)
		args = append(args, opts.MinModRevision)
		argNum++
	}
	if opts.MaxModRevision > 0 {
		innerWhere += fmt.Sprintf(" AND e.mod_revision <= $%d", argNum)
		args = append(args, opts.MaxModRevision)
		argNum++
	}
	if opts.MinCreateRevision > 0 {
		innerWhere += fmt.Sprintf(" AND e.create_revision >= $%d", argNum)
		args = append(args, opts.MinCreateRevision)
		argNum++
	}
	if opts.MaxCreateRevision > 0 {
		innerWhere += fmt.Sprintf(" AND e.create_revision <= $%d", argNum)
		args = append(args, opts.MaxCreateRevision)
	}

	// Inner query: DISTINCT ON picks the latest event (any type) per key at or before revision.
	// Outer query: WHERE event_type = 0 counts only keys whose latest event is a PUT (i.e. the key exists).
	// Keys whose latest event is a DELETE are correctly excluded from the count.
	// No LEFT JOIN kv_leases — lease expiry is handled via DELETE events, not real-time clock checks.
	query := fmt.Sprintf(`
		SELECT COUNT(*) FROM (
			SELECT DISTINCT ON (e.key) e.key, e.event_type
			FROM kv_events e
			WHERE %s
			ORDER BY e.key, e.revision DESC, e.event_id DESC
		) subq
		WHERE event_type = 0
	`, innerWhere)

	return query, args
}

// buildHistoricalOrderByClause builds the ORDER BY for historical queries (uses subq columns).
func (s *Snapshot) buildHistoricalOrderByClause(target backend.SortTarget, order backend.SortOrder) string {
	var primaryCol string
	switch target {
	case backend.SortByKey:
		primaryCol = "key"
	case backend.SortByCreate:
		primaryCol = "create_revision"
	case backend.SortByMod:
		primaryCol = "mod_revision"
	case backend.SortByVersion:
		primaryCol = "version"
	case backend.SortByValue:
		primaryCol = "value"
	default:
		primaryCol = "key"
	}

	direction := "ASC"
	if order == backend.SortDescend {
		direction = "DESC"
	}

	// Add secondary sort by key for deterministic ordering
	if target == backend.SortByKey {
		return fmt.Sprintf("%s %s", primaryCol, direction)
	}
	return fmt.Sprintf("%s %s, key %s", primaryCol, direction, direction)
}

// QueryDeleteCandidates returns metadata for keys in a range that can be deleted.
// This uses SQL pushdown to efficiently query only the metadata needed for deletes,
// avoiding loading all values into memory unless PrevKv is needed.
func (s *Snapshot) QueryDeleteCandidates(ctx context.Context, startKey, endKey []byte, needPrevKv bool, limit int64) ([]backend.DeleteCandidate, bool, error) {
	if s.closed {
		return nil, false, fmt.Errorf("snapshot is closed")
	}

	var query string
	var args []interface{}

	// Determine fetch limit (limit + 1 to detect hasMore)
	fetchLimit := limit
	if limit > 0 {
		fetchLimit = limit + 1
	}

	if needPrevKv {
		// With PrevKv: join kv_events to get value
		query = `
			SELECT l.key, l.event_id, l.create_revision, l.mod_revision, l.version, l.lease_id, e.value
			FROM kv_latest l
			JOIN kv_events e ON l.event_id = e.event_id
			LEFT JOIN kv_leases le ON l.lease_id = le.lease_id AND l.lease_id != 0
			WHERE l.key >= $1 AND l.key < $2
			  AND l.event_type = 0
			  AND (l.lease_id = 0 OR le.expires_at > NOW())
			ORDER BY l.key
		`
		if fetchLimit > 0 {
			query += fmt.Sprintf(" LIMIT %d", fetchLimit)
		}
		args = []interface{}{startKey, endKey}
	} else {
		// Without PrevKv: metadata only from kv_latest (no value needed)
		query = `
			SELECT l.key, l.event_id, l.create_revision, l.mod_revision, l.version, l.lease_id
			FROM kv_latest l
			LEFT JOIN kv_leases le ON l.lease_id = le.lease_id AND l.lease_id != 0
			WHERE l.key >= $1 AND l.key < $2
			  AND l.event_type = 0
			  AND (l.lease_id = 0 OR le.expires_at > NOW())
			ORDER BY l.key
		`
		if fetchLimit > 0 {
			query += fmt.Sprintf(" LIMIT %d", fetchLimit)
		}
		args = []interface{}{startKey, endKey}
	}

	rows, err := s.tx.Query(ctx, query, args...)
	if err != nil {
		return nil, false, fmt.Errorf("failed to query delete candidates: %w", err)
	}
	defer rows.Close()

	var candidates []backend.DeleteCandidate
	for rows.Next() {
		var c backend.DeleteCandidate
		if needPrevKv {
			if err := rows.Scan(&c.Key, &c.EventID, &c.CreateRevision, &c.ModRevision, &c.Version, &c.LeaseID, &c.Value); err != nil {
				return nil, false, fmt.Errorf("failed to scan delete candidate: %w", err)
			}
		} else {
			if err := rows.Scan(&c.Key, &c.EventID, &c.CreateRevision, &c.ModRevision, &c.Version, &c.LeaseID); err != nil {
				return nil, false, fmt.Errorf("failed to scan delete candidate: %w", err)
			}
		}
		candidates = append(candidates, c)
	}

	if err := rows.Err(); err != nil {
		return nil, false, fmt.Errorf("query delete candidates row iteration error: %w", err)
	}

	// Determine hasMore and trim results
	hasMore := false
	if limit > 0 && int64(len(candidates)) > limit {
		hasMore = true
		candidates = candidates[:limit]
	}

	return candidates, hasMore, nil
}

// ForEachDeleteCandidate streams delete candidates via callback to avoid loading all into memory.
// This is more memory-efficient than QueryDeleteCandidates for large result sets.
// The callback returns false to stop iteration early.
// If limit > 0, the SQL query includes a LIMIT clause to bound the result set.
// Returns count of candidates processed.
func (s *Snapshot) ForEachDeleteCandidate(ctx context.Context, startKey, endKey []byte, needPrevKv bool, limit int64, fn func(c *backend.DeleteCandidate) bool) (int64, error) {
	if s.closed {
		return 0, fmt.Errorf("snapshot is closed")
	}

	var query string
	var args []interface{}

	if needPrevKv {
		// With PrevKv: join kv_events to get value
		query = `
			SELECT l.key, l.event_id, l.create_revision, l.mod_revision, l.version, l.lease_id, e.value
			FROM kv_latest l
			JOIN kv_events e ON l.event_id = e.event_id
			LEFT JOIN kv_leases le ON l.lease_id = le.lease_id AND l.lease_id != 0
			WHERE l.key >= $1 AND l.key < $2
			  AND l.event_type = 0
			  AND (l.lease_id = 0 OR le.expires_at > NOW())
			ORDER BY l.key
		`
		args = []interface{}{startKey, endKey}
	} else {
		// Without PrevKv: metadata only from kv_latest (no value needed)
		query = `
			SELECT l.key, l.event_id, l.create_revision, l.mod_revision, l.version, l.lease_id
			FROM kv_latest l
			LEFT JOIN kv_leases le ON l.lease_id = le.lease_id AND l.lease_id != 0
			WHERE l.key >= $1 AND l.key < $2
			  AND l.event_type = 0
			  AND (l.lease_id = 0 OR le.expires_at > NOW())
			ORDER BY l.key
		`
		args = []interface{}{startKey, endKey}
	}

	if limit > 0 {
		query += fmt.Sprintf(" LIMIT %d", limit)
	}

	rows, err := s.tx.Query(ctx, query, args...)
	if err != nil {
		return 0, fmt.Errorf("failed to query delete candidates: %w", err)
	}
	defer rows.Close()

	var count int64
	for rows.Next() {
		var c backend.DeleteCandidate
		if needPrevKv {
			if err := rows.Scan(&c.Key, &c.EventID, &c.CreateRevision, &c.ModRevision, &c.Version, &c.LeaseID, &c.Value); err != nil {
				return count, fmt.Errorf("failed to scan delete candidate: %w", err)
			}
		} else {
			if err := rows.Scan(&c.Key, &c.EventID, &c.CreateRevision, &c.ModRevision, &c.Version, &c.LeaseID); err != nil {
				return count, fmt.Errorf("failed to scan delete candidate: %w", err)
			}
		}
		if !fn(&c) {
			break // Callback requested stop
		}
		count++
		// c goes out of scope, eligible for GC
	}

	if err := rows.Err(); err != nil {
		return count, fmt.Errorf("for each delete candidate row iteration error: %w", err)
	}

	return count, nil
}
