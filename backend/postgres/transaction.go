// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/Azure/dovetail/backend"

	"github.com/jackc/pgx/v5"
)

// PostgresTxn extends backend.Txn with postgres-specific optimizations for the
// kv_events/kv_latest tables. Server layer can type-assert to this interface
// to use postgres-native operations that bypass the legacy kv table.
type PostgresTxn interface {
	backend.Txn

	// Write path - inserts into kv_events and updates kv_latest
	PutEvent(ctx context.Context, revision int64, key, value []byte,
		leaseID int64, createRev, modRev, version int64) (int64, error)
	DeleteEvent(ctx context.Context, revision int64, key []byte,
		createRev, modRev, version int64, leaseID int64) (int64, error)

	// Read path - joins kv_latest with kv_events
	GetLatestEvent(ctx context.Context, key []byte) (*Event, error)
	BatchGetLatestEvents(ctx context.Context, keys [][]byte) (map[string]*Event, error)

	// Split read path for caching - separate queries on kv_latest and kv_events
	GetLatestEventID(ctx context.Context, key []byte) (int64, bool, error)
	RangeLatestEventIDs(ctx context.Context, startKey, endKey []byte, limit int) ([]LatestEntry, error)
	BatchGetLatestEventIDs(ctx context.Context, keys [][]byte) (map[string]int64, error)
	BatchGetEventsByIDs(ctx context.Context, eventIDs []int64) (map[int64]*Event, error)

	// Batch operations - sends multiple queries in a single round-trip
	SendBatch(ctx context.Context, batch *pgx.Batch) pgx.BatchResults
}

// Ensure Transaction implements PostgresTxn
var _ PostgresTxn = (*Transaction)(nil)
var _ backend.Txn = (*Transaction)(nil)

// Transaction implements the backend.Txn interface
type Transaction struct {
	tx        pgx.Tx
	ctx       context.Context // Context for cancellation
	mu        sync.RWMutex
	committed bool
}

// Commit commits the transaction.
func (t *Transaction) Commit(ctx context.Context) error {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.committed {
		return fmt.Errorf("transaction already committed")
	}

	if err := t.tx.Commit(ctx); err != nil {
		return fmt.Errorf("failed to commit transaction: %w", err)
	}

	t.committed = true
	return nil
}

// Rollback discards all buffered writes
func (t *Transaction) Rollback() error {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.committed {
		return nil // Already committed, nothing to rollback
	}

	return t.tx.Rollback(t.ctx)
}

// SendBatch sends a batch of queries to the database in a single round-trip.
// This is used for high-throughput scenarios where many events need to be written.
func (t *Transaction) SendBatch(ctx context.Context, batch *pgx.Batch) pgx.BatchResults {
	return t.tx.SendBatch(ctx, batch)
}

// GetLatestEvent retrieves the latest event for a key by joining kv_latest with kv_events.
// Returns nil if the key doesn't exist or is a tombstone (deleted).
// This is a postgres-native operation that bypasses the legacy kv table.
func (t *Transaction) GetLatestEvent(ctx context.Context, key []byte) (*Event, error) {
	var event Event
	err := t.tx.QueryRow(ctx, `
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
func (t *Transaction) BatchGetLatestEvents(ctx context.Context, keys [][]byte) (map[string]*Event, error) {
	if len(keys) == 0 {
		return make(map[string]*Event), nil
	}

	rows, err := t.tx.Query(ctx, `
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
func (t *Transaction) BatchGetLatestEventIDs(ctx context.Context, keys [][]byte) (map[string]int64, error) {
	if len(keys) == 0 {
		return make(map[string]int64), nil
	}

	rows, err := t.tx.Query(ctx, `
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
func (t *Transaction) BatchGetEventsByIDs(ctx context.Context, eventIDs []int64) (map[int64]*Event, error) {
	if len(eventIDs) == 0 {
		return make(map[int64]*Event), nil
	}

	rows, err := t.tx.Query(ctx, `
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
func (t *Transaction) BatchGetLatestMetadata(ctx context.Context, keys [][]byte) (map[string]*backend.EventMetadata, error) {
	if len(keys) == 0 {
		return make(map[string]*backend.EventMetadata), nil
	}

	rows, err := t.tx.Query(ctx, `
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
func (t *Transaction) GetLatestEventID(ctx context.Context, key []byte) (int64, bool, error) {
	var eventID int64
	err := t.tx.QueryRow(ctx, `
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
func (t *Transaction) RangeLatestEventIDs(ctx context.Context, startKey, endKey []byte, limit int) ([]LatestEntry, error) {
	var rows pgx.Rows
	var err error

	if len(endKey) == 0 {
		if limit > 0 {
			rows, err = t.tx.Query(ctx, `
				SELECT key, event_id FROM kv_latest
				WHERE key >= $1
				ORDER BY key
				LIMIT $2
			`, startKey, limit)
		} else {
			rows, err = t.tx.Query(ctx, `
				SELECT key, event_id FROM kv_latest
				WHERE key >= $1
				ORDER BY key
			`, startKey)
		}
	} else {
		if limit > 0 {
			rows, err = t.tx.Query(ctx, `
				SELECT key, event_id FROM kv_latest
				WHERE key >= $1 AND key < $2
				ORDER BY key
				LIMIT $3
			`, startKey, endKey, limit)
		} else {
			rows, err = t.tx.Query(ctx, `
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

// QueryDeleteCandidates returns metadata for keys in a range that can be deleted.
// This uses SQL pushdown to efficiently query only the metadata needed for deletes.
func (t *Transaction) QueryDeleteCandidates(ctx context.Context, startKey, endKey []byte, needPrevKv bool, limit int64) ([]backend.DeleteCandidate, bool, error) {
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

	rows, err := t.tx.Query(ctx, query, args...)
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
func (t *Transaction) ForEachDeleteCandidate(ctx context.Context, startKey, endKey []byte, needPrevKv bool, limit int64, fn func(c *backend.DeleteCandidate) bool) (int64, error) {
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

	rows, err := t.tx.Query(ctx, query, args...)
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
	}

	if err := rows.Err(); err != nil {
		return count, fmt.Errorf("for each delete candidate row iteration error: %w", err)
	}

	return count, nil
}

// InsertWatchIndex inserts a watch index entry for event delivery.
func (t *Transaction) InsertWatchIndex(ctx context.Context, entry *backend.WatchIndexEntry) error {
	_, err := t.tx.Exec(ctx, `
		INSERT INTO kv_watch_index
			(pattern_type, pattern_key, revision, sequence, event_key, event_type,
			 event_value, create_revision, mod_revision, version, lease_id, event_id, prev_event_id)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
	`, entry.PatternType, entry.PatternKey, entry.Revision, entry.Sequence,
		entry.EventKey, entry.EventType, entry.EventValue, entry.CreateRevision,
		entry.ModRevision, entry.Version, entry.LeaseID, entry.EventID, entry.PrevEventID)
	if err != nil {
		return fmt.Errorf("failed to insert watch index entry: %w", err)
	}
	return nil
}

// GetNextWatchSequence returns the next sequence number for a pattern and atomically increments it.
func (t *Transaction) GetNextWatchSequence(ctx context.Context, patternType backend.WatchPatternType, patternKey []byte) (int64, error) {
	var seq int64
	err := t.tx.QueryRow(ctx, `
		INSERT INTO kv_watch_sequences (pattern_type, pattern_key, next_sequence)
		VALUES ($1, $2, 1)
		ON CONFLICT (pattern_type, pattern_key)
		DO UPDATE SET next_sequence = kv_watch_sequences.next_sequence + 1
		RETURNING next_sequence
	`, patternType, patternKey).Scan(&seq)
	if err != nil {
		return 0, fmt.Errorf("failed to get next watch sequence: %w", err)
	}
	return seq, nil
}

// RegisterWatchPattern registers a watch pattern for cluster visibility.
func (t *Transaction) RegisterWatchPattern(ctx context.Context, patternType backend.WatchPatternType, patternKey []byte, instanceID string) error {
	_, err := t.tx.Exec(ctx, `
		INSERT INTO kv_watch_registry (pattern_type, pattern_key, instance_id, heartbeat_at)
		VALUES ($1, $2, $3, now())
		ON CONFLICT (pattern_type, pattern_key, instance_id)
		DO UPDATE SET heartbeat_at = now()
	`, patternType, patternKey, instanceID)
	if err != nil {
		return fmt.Errorf("failed to register watch pattern: %w", err)
	}
	return nil
}

// UnregisterWatchPattern removes a watch pattern registration.
func (t *Transaction) UnregisterWatchPattern(ctx context.Context, patternType backend.WatchPatternType, patternKey []byte, instanceID string) error {
	_, err := t.tx.Exec(ctx, `
		DELETE FROM kv_watch_registry
		WHERE pattern_type = $1 AND pattern_key = $2 AND instance_id = $3
	`, patternType, patternKey, instanceID)
	if err != nil {
		return fmt.Errorf("failed to unregister watch pattern: %w", err)
	}
	return nil
}

// CleanupStaleWatchPatterns removes patterns with heartbeat older than the given time.
// Returns the number of patterns removed.
func (t *Transaction) CleanupStaleWatchPatterns(ctx context.Context, olderThan time.Time) (int64, error) {
	result, err := t.tx.Exec(ctx, `
		DELETE FROM kv_watch_registry WHERE heartbeat_at < $1
	`, olderThan)
	if err != nil {
		return 0, fmt.Errorf("failed to cleanup stale watch patterns: %w", err)
	}
	return result.RowsAffected(), nil
}

// GetCompactedRevision retrieves the compacted revision from storage.
func (t *Transaction) GetCompactedRevision(ctx context.Context) (int64, error) {
	var revision int64
	err := t.tx.QueryRow(ctx, `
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

// SetCompactedRevision updates the compacted revision in storage.
func (t *Transaction) SetCompactedRevision(ctx context.Context, revision int64) error {
	_, err := t.tx.Exec(ctx, `
		INSERT INTO kv_compaction (id, compacted_revision, updated_at)
		VALUES (1, $1, now())
		ON CONFLICT (id) DO UPDATE SET compacted_revision = $1, updated_at = now()
	`, revision)
	if err != nil {
		return fmt.Errorf("failed to set compacted revision: %w", err)
	}
	return nil
}

// PutEvent inserts a new put event into kv_events and updates kv_latest.
// Returns the event_id of the inserted event.
func (t *Transaction) PutEvent(ctx context.Context, revision int64, key, value []byte, leaseID int64,
	createRevision, modRevision, version int64) (int64, error) {
	// Insert event into kv_events
	var eventID int64
	err := t.tx.QueryRow(ctx, `
		INSERT INTO kv_events (revision, key, value, event_type, lease_id, create_revision, mod_revision, version, prev_event_id)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 0)
		RETURNING event_id
	`, revision, key, value, EventTypePut, leaseID, createRevision, modRevision, version).Scan(&eventID)
	if err != nil {
		return 0, fmt.Errorf("failed to insert put event: %w", err)
	}

	// Upsert into kv_latest with denormalized columns.
	// On INSERT (new key): prev_event_id = 0 (no predecessor).
	// On UPDATE (existing key): prev_event_id = the event_id that was current before
	// this write, so the compaction query can preserve it for PrevKv lookups.
	_, err = t.tx.Exec(ctx, `
		INSERT INTO kv_latest (key, event_id, revision, mod_revision, create_revision, lease_id, version, event_type, prev_event_id)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 0)
		ON CONFLICT (key)
		DO UPDATE SET event_id = EXCLUDED.event_id, revision = EXCLUDED.revision,
		              mod_revision = EXCLUDED.mod_revision, create_revision = EXCLUDED.create_revision,
		              lease_id = EXCLUDED.lease_id, version = EXCLUDED.version, event_type = EXCLUDED.event_type,
		              prev_event_id = kv_latest.event_id
	`, key, eventID, revision, modRevision, createRevision, leaseID, version, EventTypePut)
	if err != nil {
		return 0, fmt.Errorf("failed to upsert kv_latest: %w", err)
	}

	// If lease attached, insert into kv_key_leases
	if leaseID != 0 {
		_, err = t.tx.Exec(ctx, `
			INSERT INTO kv_key_leases (lease_id, key)
			VALUES ($1, $2)
			ON CONFLICT DO NOTHING
		`, leaseID, key)
		if err != nil {
			return 0, fmt.Errorf("failed to insert kv_key_leases: %w", err)
		}
	}

	return eventID, nil
}

// DeleteEvent inserts a delete tombstone event into kv_events and updates kv_latest.
// Returns the event_id of the inserted event.
func (t *Transaction) DeleteEvent(ctx context.Context, revision int64, key []byte,
	createRevision, modRevision, version int64, leaseID int64) (int64, error) {
	// Insert delete event into kv_events (tombstone)
	var eventID int64
	err := t.tx.QueryRow(ctx, `
		INSERT INTO kv_events (revision, key, value, event_type, lease_id, create_revision, mod_revision, version, prev_event_id)
		VALUES ($1, $2, NULL, $3, $4, $5, $6, $7, 0)
		RETURNING event_id
	`, revision, key, EventTypeDelete, leaseID, createRevision, modRevision, version).Scan(&eventID)
	if err != nil {
		return 0, fmt.Errorf("failed to insert delete event: %w", err)
	}

	// Update kv_latest to point at delete event with denormalized columns.
	// On UPDATE (key exists, normal delete): prev_event_id = the event_id that was
	// current before this delete, preserving it for PrevKv lookups during compaction.
	// On INSERT (key never existed, defensive): prev_event_id = 0.
	_, err = t.tx.Exec(ctx, `
		INSERT INTO kv_latest (key, event_id, revision, mod_revision, create_revision, lease_id, version, event_type, prev_event_id)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 0)
		ON CONFLICT (key)
		DO UPDATE SET event_id = EXCLUDED.event_id, revision = EXCLUDED.revision,
		              mod_revision = EXCLUDED.mod_revision, create_revision = EXCLUDED.create_revision,
		              lease_id = EXCLUDED.lease_id, version = EXCLUDED.version, event_type = EXCLUDED.event_type,
		              prev_event_id = kv_latest.event_id
	`, key, eventID, revision, modRevision, createRevision, leaseID, version, EventTypeDelete)
	if err != nil {
		return 0, fmt.Errorf("failed to update kv_latest for delete: %w", err)
	}

	// Remove from kv_key_leases if lease was attached
	if leaseID != 0 {
		_, err = t.tx.Exec(ctx, `
			DELETE FROM kv_key_leases WHERE lease_id = $1 AND key = $2
		`, leaseID, key)
		if err != nil {
			return 0, fmt.Errorf("failed to delete from kv_key_leases: %w", err)
		}
	}

	return eventID, nil
}

// CommitBatch atomically commits a batch of events, watch indexes, and lease operations.
// For regular Transaction (already in a transaction), this sends a batch and commits.
func (t *Transaction) CommitBatch(ctx context.Context, req *backend.CommitBatchRequest) (*backend.CommitBatchResult, error) {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.committed {
		return nil, fmt.Errorf("transaction already committed")
	}

	if req == nil || req.IsEmpty() {
		// Nothing to do, just commit the empty transaction
		if err := t.tx.Commit(ctx); err != nil {
			return nil, fmt.Errorf("failed to commit transaction: %w", err)
		}
		t.committed = true
		return &backend.CommitBatchResult{}, nil
	}

	batch := &pgx.Batch{}
	var maxRevision int64

	// Add event inserts (puts and deletes)
	for _, ev := range req.Events {
		if ev.Revision > maxRevision {
			maxRevision = ev.Revision
		}

		var eventType backend.EventType
		if ev.IsDelete {
			eventType = backend.EventTypeDelete
		} else {
			eventType = backend.EventTypePut
		}

		// CTE to insert into kv_events and update kv_latest atomically with denormalized columns
		batch.Queue(`
			WITH inserted AS (
				INSERT INTO kv_events (revision, key, value, event_type, lease_id, create_revision, mod_revision, version, prev_event_id)
				VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
				RETURNING event_id
			)
			INSERT INTO kv_latest (key, event_id, revision, mod_revision, create_revision, lease_id, version, event_type, prev_event_id)
			SELECT $2, event_id, $1, $7, $6, $5, $8, $4, $9 FROM inserted
			ON CONFLICT (key) DO UPDATE SET event_id = EXCLUDED.event_id, revision = EXCLUDED.revision,
			                                mod_revision = EXCLUDED.mod_revision, create_revision = EXCLUDED.create_revision,
			                                lease_id = EXCLUDED.lease_id, version = EXCLUDED.version, event_type = EXCLUDED.event_type,
			                                prev_event_id = EXCLUDED.prev_event_id
			RETURNING event_id
		`, ev.Revision, ev.Key, ev.Value, eventType,
			ev.LeaseID, ev.CreateRevision, ev.ModRevision, ev.Version, ev.PrevEventID)

		// If lease attached, insert into kv_key_leases
		if ev.LeaseID != 0 {
			batch.Queue(`INSERT INTO kv_key_leases (lease_id, key) VALUES ($1, $2) ON CONFLICT DO NOTHING`,
				ev.LeaseID, ev.Key)
		}
	}

	// Add watch index writes
	for _, w := range req.WatchIndexes {
		batch.Queue(`
			INSERT INTO kv_watch_index
				(pattern_type, pattern_key, revision, sequence, event_key, event_type,
				 event_value, create_revision, mod_revision, version, lease_id, event_id, prev_event_id)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
		`, w.PatternType, w.PatternKey, w.Revision, w.Sequence, w.EventKey, w.EventType,
			w.EventValue, w.CreateRevision, w.ModRevision, w.Version, w.LeaseID, w.EventID, w.PrevEventID)
	}

	// Add lease grants — use PostgreSQL now() for clock consistency with
	// keepalive (also uses now()) and expiry detection (expires_at <= now()).
	for _, grant := range req.LeaseGrants {
		batch.Queue(`INSERT INTO kv_leases (lease_id, ttl_seconds, expires_at) VALUES ($1, $2, now() + interval '1 second' * $3)`,
			grant.LeaseID, grant.TTLSeconds, grant.TTLSeconds)
	}

	// Add lease keepalives
	for _, leaseID := range req.LeaseKeepalives {
		batch.Queue(`UPDATE kv_leases SET expires_at = now() + interval '1 second' * ttl_seconds WHERE lease_id = $1`, leaseID)
	}

	// Add lease deletes
	for _, leaseID := range req.LeaseDeletes {
		batch.Queue(`DELETE FROM kv_leases WHERE lease_id = $1`, leaseID)
	}

	// Bulk cleanup kv_key_leases for deleted leases.
	// When a lease is deleted, its key-lease mappings in kv_key_leases become orphaned.
	// Clean them up in a single bulk DELETE instead of per-key cleanup.
	hasLeaseKeyCleanup := len(req.LeaseDeletes) > 0
	if hasLeaseKeyCleanup {
		batch.Queue(`DELETE FROM kv_key_leases WHERE lease_id = ANY($1::bigint[])`, req.LeaseDeletes)
	}

	// Send the batch
	results := t.tx.SendBatch(ctx, batch)

	// Process results and collect event IDs
	eventIDs := make([]int64, 0, len(req.Events))

	for _, ev := range req.Events {
		rows, err := results.Query()
		if err != nil {
			results.Close()
			return nil, fmt.Errorf("failed to execute batched event: %w", err)
		}
		if rows.Next() {
			var eventID int64
			if err := rows.Scan(&eventID); err != nil {
				rows.Close()
				results.Close()
				return nil, fmt.Errorf("failed to scan event_id: %w", err)
			}
			eventIDs = append(eventIDs, eventID)
		}
		rows.Close()

		// Process lease mapping insert result if lease was attached
		if ev.LeaseID != 0 {
			if _, err := results.Exec(); err != nil {
				results.Close()
				return nil, fmt.Errorf("failed to insert lease mapping: %w", err)
			}
		}
	}

	// Process watch index write results
	for range req.WatchIndexes {
		if _, err := results.Exec(); err != nil {
			results.Close()
			return nil, fmt.Errorf("watch index write failed: %w", err)
		}
	}

	// Process lease operation results
	for range req.LeaseGrants {
		if _, err := results.Exec(); err != nil {
			results.Close()
			return nil, fmt.Errorf("lease grant failed: %w", err)
		}
	}
	for range req.LeaseKeepalives {
		if _, err := results.Exec(); err != nil {
			results.Close()
			return nil, fmt.Errorf("lease keepalive failed: %w", err)
		}
	}
	for range req.LeaseDeletes {
		if _, err := results.Exec(); err != nil {
			results.Close()
			return nil, fmt.Errorf("lease delete failed: %w", err)
		}
	}
	if hasLeaseKeyCleanup {
		if _, err := results.Exec(); err != nil {
			results.Close()
			return nil, fmt.Errorf("lease key cleanup failed: %w", err)
		}
	}

	results.Close()

	// Commit the transaction
	if err := t.tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("failed to commit transaction: %w", err)
	}

	t.committed = true

	return &backend.CommitBatchResult{
		EventIDs:    eventIDs,
		MaxRevision: maxRevision,
	}, nil
}

// GrantLease creates a new lease in kv_leases.
// Uses PostgreSQL now() for clock consistency with keepalive and expiry detection.
func (t *Transaction) GrantLease(ctx context.Context, leaseID int64, ttlSeconds int32) error {
	_, err := t.tx.Exec(ctx, `
		INSERT INTO kv_leases (lease_id, ttl_seconds, expires_at)
		VALUES ($1, $2, now() + interval '1 second' * $3)
	`, leaseID, ttlSeconds, ttlSeconds)
	if err != nil {
		return fmt.Errorf("failed to grant lease: %w", err)
	}

	return nil
}

// GetKeysForLease returns all keys attached to a lease.
func (t *Transaction) GetKeysForLease(ctx context.Context, leaseID int64) ([][]byte, error) {
	rows, err := t.tx.Query(ctx, `SELECT key FROM kv_key_leases WHERE lease_id = $1`, leaseID)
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
func (t *Transaction) GetKeysForLeases(ctx context.Context, leaseIDs []int64) (map[int64][][]byte, error) {
	if len(leaseIDs) == 0 {
		return make(map[int64][][]byte), nil
	}

	rows, err := t.tx.Query(ctx, `SELECT lease_id, key FROM kv_key_leases WHERE lease_id = ANY($1::bigint[])`, leaseIDs)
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

// GetLeaseNew retrieves lease information from kv_leases table.
func (t *Transaction) GetLeaseNew(ctx context.Context, leaseID int64) (*LeaseEntry, error) {
	var lease LeaseEntry
	err := t.tx.QueryRow(ctx, `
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

// KeepaliveLeaseNew extends a lease by updating its expires_at.
func (t *Transaction) KeepaliveLeaseNew(ctx context.Context, leaseID int64) error {
	result, err := t.tx.Exec(ctx, `
		UPDATE kv_leases
		SET expires_at = now() + interval '1 second' * ttl_seconds
		WHERE lease_id = $1
	`, leaseID)
	if err != nil {
		return fmt.Errorf("failed to keepalive lease: %w", err)
	}

	if result.RowsAffected() == 0 {
		return fmt.Errorf("lease not found: %d", leaseID)
	}

	return nil
}

// DeleteLease deletes a lease from kv_leases.
func (t *Transaction) DeleteLease(ctx context.Context, leaseID int64) error {
	_, err := t.tx.Exec(ctx, `DELETE FROM kv_leases WHERE lease_id = $1`, leaseID)
	if err != nil {
		return fmt.Errorf("failed to delete lease: %w", err)
	}
	return nil
}

// IncrementWatchRegistryVersion atomically increments the watch registry version
// and returns the new version.
func (t *Transaction) IncrementWatchRegistryVersion(ctx context.Context) (int64, error) {
	var version int64
	err := t.tx.QueryRow(ctx, `
		UPDATE watch_registry_version SET version = version + 1 WHERE id = true RETURNING version
	`).Scan(&version)
	if err != nil {
		return 0, fmt.Errorf("failed to increment watch registry version: %w", err)
	}
	return version, nil
}

// UpdateWatchRegistryAck records that an instance has acknowledged a watch registry version.
func (t *Transaction) UpdateWatchRegistryAck(ctx context.Context, instanceID string, version int64, startupEpoch int64) error {
	_, err := t.tx.Exec(ctx, `
		INSERT INTO watch_registry_ack (instance_id, acked_version, startup_epoch, heartbeat_at)
		VALUES ($1, $2, $3, now())
		ON CONFLICT (instance_id)
		DO UPDATE SET acked_version = GREATEST(watch_registry_ack.acked_version, $2), startup_epoch = $3, heartbeat_at = now()
	`, instanceID, version, startupEpoch)
	if err != nil {
		return fmt.Errorf("failed to update watch registry ack: %w", err)
	}
	return nil
}

// CleanupStaleWatchRegistryAcks removes ack entries with heartbeat older than the given time.
// Returns the number of entries removed.
func (t *Transaction) CleanupStaleWatchRegistryAcks(ctx context.Context, olderThan time.Time) (int64, error) {
	result, err := t.tx.Exec(ctx, `
		DELETE FROM watch_registry_ack WHERE heartbeat_at < $1
	`, olderThan)
	if err != nil {
		return 0, fmt.Errorf("failed to cleanup stale watch registry acks: %w", err)
	}
	return result.RowsAffected(), nil
}
