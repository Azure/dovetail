// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/pkg/logger"
)

var _ backend.Snapshot = (*Snapshot)(nil)
var _ backend.EventCursorSnapshot = (*Snapshot)(nil)

// Snapshot implements the backend.Snapshot interface with true snapshot isolation.
// It holds a dedicated connection and REPEATABLE READ transaction to ensure
// consistent reads across multiple operations.
type Snapshot struct {
	syncCleanup bool          // Marked Range calls release synchronously, including cancellation.
	backend     *Backend      // Reference to parent backend for async cleanup
	conn        *pgxpool.Conn // Dedicated connection from the pool
	tx          pgx.Tx        // REPEATABLE READ read-only transaction
	ctx         context.Context
	closed      bool // Tracks whether Close() has been called
}

// Close releases the snapshot's database connection back to the pool.
// Non-Range snapshots use async cleanup to avoid the Rollback() network RTT.
func (s *Snapshot) Close() error {
	if s.closed {
		return nil
	}
	s.closed = true

	// If backend is closed, the cleanup channel is closed - do synchronous cleanup.
	// Check this before trying to send to avoid panic on closed channel.
	if s.syncCleanup || s.backend.closed.Load() {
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
		return 0, errors.New("snapshot is closed")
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
		return 0, errors.New("snapshot is closed")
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
		return nil, errors.New("snapshot is closed")
	}

	var event Event
	err := s.tx.QueryRow(ctx, `
		SELECT l.event_id, l.revision, l.key, e.value, l.event_type,
		       COALESCE(l.lease_id, 0), l.create_revision, l.mod_revision, l.version, COALESCE(l.prev_event_id, 0)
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
// are not included in the result map. Metadata is served from kv_latest, joined
// to kv_events on event_id for the value (the source of truth).
func (s *Snapshot) BatchGetLatestEvents(ctx context.Context, keys [][]byte) (map[string]*Event, error) {
	if s.closed {
		return nil, errors.New("snapshot is closed")
	}

	if len(keys) == 0 {
		return make(map[string]*Event), nil
	}

	rows, err := s.tx.Query(ctx, `
		SELECT l.event_id, l.revision, l.key, e.value, l.event_type,
		       COALESCE(l.lease_id, 0), l.create_revision, l.mod_revision, l.version, COALESCE(l.prev_event_id, 0)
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

// BatchGetEventsByIDs fetches events by their event_ids from kv_events.
// This is used for the split query approach where events can be cached by event_id.
func (s *Snapshot) BatchGetEventsByIDs(ctx context.Context, eventIDs []int64) (map[int64]*Event, error) {
	if s.closed {
		return nil, errors.New("snapshot is closed")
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

// GetEventAtRevision retrieves the event for a key at a specific revision.
// Queries kv_events directly for revision <= requested.
func (s *Snapshot) GetEventAtRevision(ctx context.Context, key []byte, revision int64) (*Event, error) {
	if s.closed {
		return nil, errors.New("snapshot is closed")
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

// ForEachEventInRevisionRange iterates over events in a revision range without buffering in memory.
// The callback receives each event one at a time. Return false from the callback to stop iteration.
// This is more memory-efficient than GetEventsByRevisionRange for large ranges.
// The query includes a LEFT JOIN to include previous event data for PrevKv support.
// If limit > 0, the SQL query includes a LIMIT clause to bound the result set,
// preventing pgx from having to drain unconsumed rows on early exit.
func (s *Snapshot) ForEachEventInRevisionRange(ctx context.Context, minRevision, maxRevision int64, limit int, fn func(*Event) bool) error {
	if s.closed {
		return errors.New("snapshot is closed")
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
		return errors.New("snapshot is closed")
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

// ForEachEventInRevisionRangeFilteredAfter streams matching events strictly after
// (minRevision, afterEventID), through maxRevision inclusive, with PrevKv data.
func (s *Snapshot) ForEachEventInRevisionRangeFilteredAfter(ctx context.Context, minRevision, maxRevision, afterEventID int64, limit int, key, rangeEnd []byte, fn func(*Event) bool) error {
	if s.closed {
		return errors.New("snapshot is closed")
	}

	query := `
		SELECT e.event_id, e.revision, e.key, e.value, e.event_type,
		       COALESCE(e.lease_id, 0), e.create_revision, e.mod_revision, e.version, COALESCE(e.prev_event_id, 0),
		       p.value, COALESCE(p.create_revision, 0), COALESCE(p.mod_revision, 0), COALESCE(p.version, 0), COALESCE(p.lease_id, 0)
		FROM kv_events e
		LEFT JOIN kv_events p ON e.prev_event_id = p.event_id
		WHERE (e.revision, e.event_id) > ($1, $3) AND e.revision <= $2`
	args := []any{minRevision, maxRevision, afterEventID}
	if key != nil {
		args = append(args, key)
		if rangeEnd == nil {
			query += " AND e.key = $4"
		} else {
			query += " AND e.key >= $4 AND e.key < $5"
			args = append(args, rangeEnd)
		}
	}
	query += " ORDER BY e.revision, e.event_id"
	if limit > 0 {
		query += fmt.Sprintf(" LIMIT %d", limit)
	}

	rows, err := s.tx.Query(ctx, query, args...)
	if err != nil {
		return fmt.Errorf("failed to query filtered events after cursor: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		event := getPooledEvent()
		if err := rows.Scan(&event.EventID, &event.Revision, &event.Key, &event.Value,
			&event.EventType, &event.LeaseID, &event.CreateRevision, &event.ModRevision, &event.Version, &event.PrevEventID,
			&event.PrevKvValue, &event.PrevKvCreateRevision, &event.PrevKvModRevision, &event.PrevKvVersion, &event.PrevKvLease); err != nil {
			returnPooledEvent(event)
			return fmt.Errorf("failed to scan filtered event after cursor: %w", err)
		}
		if !fn(event) {
			returnPooledEvent(event)
			break
		}
		returnPooledEvent(event)
	}

	// Early callback stops can surface terminal errors only while closing rows.
	rows.Close()
	return rows.Err()
}

// GetLeaseNew retrieves lease information.
func (s *Snapshot) GetLeaseNew(ctx context.Context, leaseID int64) (*LeaseEntry, error) {
	if s.closed {
		return nil, errors.New("snapshot is closed")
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

// GetExpiredLeases returns all leases that have expired, earliest expiry
// first as etcd revokes them, limited to at most limit results. A limit of 0
// returns all.
func (s *Snapshot) GetExpiredLeases(ctx context.Context, limit int) ([]*LeaseEntry, error) {
	if s.closed {
		return nil, errors.New("snapshot is closed")
	}

	query := `
		SELECT lease_id, ttl_seconds, expires_at
		FROM kv_leases
		WHERE expires_at <= now()
		ORDER BY expires_at, lease_id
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
		return nil, errors.New("snapshot is closed")
	}

	rows, err := s.tx.Query(ctx, `SELECT key FROM kv_key_leases WHERE lease_id = $1 ORDER BY key`, leaseID)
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
		return nil, errors.New("snapshot is closed")
	}

	if len(leaseIDs) == 0 {
		return make(map[int64][][]byte), nil
	}

	rows, err := s.tx.Query(ctx, `SELECT lease_id, key FROM kv_key_leases WHERE lease_id = ANY($1::bigint[]) ORDER BY lease_id, key`, leaseIDs)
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
		return nil, errors.New("snapshot is closed")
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
		return nil, errors.New("snapshot is closed")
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
		return nil, errors.New("snapshot is closed")
	}

	query, args := buildScanWatchIndexQuery(patternType, patternKey, minRevision, maxRevision, minSequence, limit)

	rows, err := s.tx.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("failed to scan watch index: %w", err)
	}

	return &WatchIndexIteratorImpl{
		rows:  rows,
		valid: false,
	}, nil
}

func buildScanWatchIndexQuery(patternType backend.WatchPatternType, patternKey []byte, minRevision, maxRevision, minSequence int64, limit int) (string, []any) {
	var query string
	var args []any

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
		  AND (revision, sequence) > ($3, $4)
		  AND revision <= $5
		ORDER BY revision, sequence`
		args = []any{patternType, patternKey, minRevision, minSequence, maxRevision}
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
		args = []any{patternType, patternKey, minRevision, maxRevision}
	}

	if limit > 0 {
		query += fmt.Sprintf(" LIMIT %d", limit)
	}

	return query, args
}

// GetCompactedRevision retrieves the compacted revision from storage.
func (s *Snapshot) GetCompactedRevision(ctx context.Context) (int64, error) {
	if s.closed {
		return 0, errors.New("snapshot is closed")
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

// RangeAtRevisionWithOptions performs a historical range query with SQL pushdown.
// Returns LatestEntry pairs; values are materialized separately by the caller.
func (s *Snapshot) RangeAtRevisionWithOptions(ctx context.Context, revision int64, opts *backend.RangeQueryOptions) ([]backend.LatestEntry, int64, bool, error) {
	if s.closed {
		return nil, 0, false, errors.New("snapshot is closed")
	}

	// Handle CountOnly mode
	if opts.CountOnly {
		count, err := s.countAtRevisionWithOptions(ctx, revision, opts)
		return nil, count, false, err
	}

	// Build the query with DISTINCT ON for historical queries, or reconstruct
	// from kv_latest when the request allows it.
	query, args := s.buildAtRevisionWithOptionsQuery(revision, opts)
	if latestReconstructable(opts) {
		query, args = buildAtRevisionFromLatestQuery(revision, opts)
	}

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
	if hasMore || opts.HasRevisionFilters() {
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
	if latestReconstructable(opts) {
		query, args = buildAtRevisionFromLatestCountQuery(revision, opts)
	}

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
func (s *Snapshot) buildAtRevisionWithOptionsQuery(revision int64, opts *backend.RangeQueryOptions) (string, []any) {
	// Build WHERE clause for the inner DISTINCT ON query.
	// event_type is intentionally NOT filtered here; we need to see DELETEs so that
	// DISTINCT ON picks the true latest event per key.
	innerWhere := "e.key >= $1 AND e.revision <= $2"
	args := []any{opts.StartKey, revision}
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

	outerWhere := "event_type = 0"

	// Revision filters apply to the reconstructed state, not the event history.
	// Applying them inside DISTINCT ON can expose an older version when the
	// current version does not satisfy the filter.
	if opts.MinModRevision != 0 {
		outerWhere += fmt.Sprintf(" AND mod_revision >= $%d", argNum)
		args = append(args, opts.MinModRevision)
		argNum++
	}
	if opts.MaxModRevision != 0 {
		outerWhere += fmt.Sprintf(" AND mod_revision <= $%d", argNum)
		args = append(args, opts.MaxModRevision)
		argNum++
	}
	if opts.MinCreateRevision != 0 {
		outerWhere += fmt.Sprintf(" AND create_revision >= $%d", argNum)
		args = append(args, opts.MinCreateRevision)
		argNum++
	}
	if opts.MaxCreateRevision != 0 {
		outerWhere += fmt.Sprintf(" AND create_revision <= $%d", argNum)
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
		WHERE %s
		ORDER BY %s%s
	`, innerWhere, outerWhere, outerOrderBy, limitClause)

	return query, args
}

// buildAtRevisionCountQuery builds the count query for historical queries.
// Like buildAtRevisionWithOptionsQuery, the event_type = 0 (PUT) filter MUST be in the
// outer WHERE, not the inner WHERE. Placing it inside would cause DISTINCT ON to skip
// DELETE events and fall back to a prior stale PUT, overcounting keys that have been deleted.
func (s *Snapshot) buildAtRevisionCountQuery(revision int64, opts *backend.RangeQueryOptions) (string, []any) {
	// event_type is intentionally NOT filtered here; we need to see DELETEs so that
	// DISTINCT ON picks the true latest event per key.
	innerWhere := "e.key >= $1 AND e.revision <= $2"
	args := []any{opts.StartKey, revision}
	argNum := 3

	if len(opts.EndKey) > 0 {
		innerWhere += fmt.Sprintf(" AND e.key < $%d", argNum)
		args = append(args, opts.EndKey)
	}

	// NOTE: No lease expiration filter here. Historical count queries must count keys as they
	// existed at the requested revision. Lease expiration generates DELETE events which are
	// correctly handled by the outer event_type = 0 filter.

	outerWhere := "event_type = 0"

	// Inner query: DISTINCT ON picks the latest event (any type) per key at or before revision.
	// Outer query: WHERE event_type = 0 counts only keys whose latest event is a PUT (i.e. the key exists).
	// Keys whose latest event is a DELETE are correctly excluded from the count.
	// No LEFT JOIN kv_leases — lease expiry is handled via DELETE events, not real-time clock checks.
	query := fmt.Sprintf(`
		SELECT COUNT(*) FROM (
			SELECT DISTINCT ON (e.key) e.key, e.event_type, e.create_revision, e.mod_revision
			FROM kv_events e
			WHERE %s
			ORDER BY e.key, e.revision DESC, e.event_id DESC
		) subq
		WHERE %s
	`, innerWhere, outerWhere)

	return query, args
}

// latestReconstructable reports whether a historical range can be served by
// reconstructing state at the revision from kv_latest: key order, ascending,
// and no revision filters (those apply to reconstructed metadata the
// reconstruction does not carry).
func latestReconstructable(opts *backend.RangeQueryOptions) bool {
	return opts.SortTarget == backend.SortByKey && opts.SortOrder == backend.SortAscend && !opts.HasRevisionFilters()
}

// latestAsOfEventID is the event ID live for l.key at revision $2, or NULL
// when the key does not exist there. kv_latest holds every key's latest event
// (deletes included) until compaction removes tombstones below the compacted
// revision, so:
//   - l.revision <= $2: the latest event is the state at $2;
//   - l.revision > $2: the state at $2 is the key's last event at or before
//     $2 in kv_events, found by key, which only keys changed since $2 need;
//   - keys absent from kv_latest were deleted below the compacted revision,
//     which a read at $2 never precedes, so they are absent at $2.
//
// This matches the DISTINCT ON reconstruction over kv_events while reading
// each unchanged key once instead of every one of its versions.
const latestAsOfEventID = `CASE WHEN l.revision <= $2 THEN CASE WHEN l.event_type = 0 THEN l.event_id END
		ELSE (SELECT CASE WHEN e.event_type = 0 THEN e.event_id END FROM kv_events e
			WHERE e.key = l.key AND e.revision <= $2
			ORDER BY e.revision DESC, e.event_id DESC LIMIT 1) END`

// buildAtRevisionFromLatestQuery is buildAtRevisionWithOptionsQuery for
// latestReconstructable requests.
func buildAtRevisionFromLatestQuery(revision int64, opts *backend.RangeQueryOptions) (string, []any) {
	where := "l.key >= $1"
	args := []any{opts.StartKey, revision}
	if len(opts.EndKey) > 0 {
		where += " AND l.key < $3"
		args = append(args, opts.EndKey)
	}
	limitClause := ""
	if opts.Limit > 0 {
		limitClause = fmt.Sprintf(" LIMIT $%d", len(args)+1)
		args = append(args, opts.Limit+1)
	}
	query := fmt.Sprintf(`
		SELECT key, event_id FROM (
			SELECT l.key, %s AS event_id
			FROM kv_latest l
			WHERE %s
		) subq
		WHERE event_id IS NOT NULL
		ORDER BY key%s
	`, latestAsOfEventID, where, limitClause)
	return query, args
}

// buildAtRevisionFromLatestCountQuery is buildAtRevisionCountQuery for
// latestReconstructable requests.
func buildAtRevisionFromLatestCountQuery(revision int64, opts *backend.RangeQueryOptions) (string, []any) {
	where := "l.key >= $1"
	args := []any{opts.StartKey, revision}
	if len(opts.EndKey) > 0 {
		where += " AND l.key < $3"
		args = append(args, opts.EndKey)
	}
	query := fmt.Sprintf(`
		SELECT COUNT(*) FROM kv_latest l
		WHERE %s AND (%s) IS NOT NULL
	`, where, latestAsOfEventID)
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

// ForEachDeleteCandidate streams delete candidates via callback to avoid loading all into memory.
// It streams results to avoid loading all candidates into memory.
// The callback returns false to stop iteration early.
// If limit > 0, the SQL query includes a LIMIT clause to bound the result set.
// Returns count of candidates processed.
func (s *Snapshot) ForEachDeleteCandidate(ctx context.Context, startKey, endKey []byte, needPrevKv bool, limit int64, fn func(c *backend.DeleteCandidate) bool) (int64, error) {
	if s.closed {
		return 0, errors.New("snapshot is closed")
	}

	var query string
	var args []any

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
		args = []any{startKey, endKey}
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
		args = []any{startKey, endKey}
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
