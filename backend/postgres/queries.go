package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/Azure/dovetail/backend"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// querier abstracts the common pgx query executor shared by
// *pgxpool.Conn and pgx.Tx.
type querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

// getLatestEvent retrieves the latest non-deleted event for a key by joining
// kv_latest with kv_events.
func getLatestEvent(ctx context.Context, q querier, key []byte) (*Event, error) {
	var event Event
	err := q.QueryRow(ctx, `
		SELECT e.event_id, e.revision, e.key, e.value, e.event_type,
		       COALESCE(e.lease_id, 0), e.create_revision, e.mod_revision, e.version, COALESCE(e.prev_event_id, 0)
		FROM kv_latest l
		JOIN kv_events e ON l.event_id = e.event_id
		WHERE l.key = $1
	`, key).Scan(&event.EventID, &event.Revision, &event.Key, &event.Value,
		&event.EventType, &event.LeaseID, &event.CreateRevision, &event.ModRevision, &event.Version, &event.PrevEventID)

	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("failed to get latest event: %w", err)
	}

	if event.EventType == EventTypeDelete {
		return nil, nil
	}

	return &event, nil
}

// batchGetLatestEvents retrieves the latest non-deleted events for multiple keys.
func batchGetLatestEvents(ctx context.Context, q querier, keys [][]byte) (map[string]*Event, error) {
	if len(keys) == 0 {
		return make(map[string]*Event), nil
	}

	rows, err := q.Query(ctx, `
		SELECT e.event_id, e.revision, e.key, e.value, e.event_type,
		       COALESCE(e.lease_id, 0), e.create_revision, e.mod_revision, e.version, COALESCE(e.prev_event_id, 0)
		FROM kv_latest l
		JOIN kv_events e ON l.event_id = e.event_id
		WHERE l.key = ANY($1::bytea[])
	`, ByteaArray(keys))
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
		if event.EventType != EventTypeDelete {
			result[string(event.Key)] = event
		}
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("batch get latest events row iteration error: %w", err)
	}

	return result, nil
}

// batchGetLatestEventIDs returns event_ids for keys from kv_latest only.
func batchGetLatestEventIDs(ctx context.Context, q querier, keys [][]byte) (map[string]int64, error) {
	if len(keys) == 0 {
		return make(map[string]int64), nil
	}

	rows, err := q.Query(ctx, `
		SELECT key, event_id FROM kv_latest WHERE key = ANY($1::bytea[])
	`, ByteaArray(keys))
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

// batchGetEventsByIDs fetches events by their event_ids from kv_events.
func batchGetEventsByIDs(ctx context.Context, q querier, eventIDs []int64) (map[int64]*Event, error) {
	if len(eventIDs) == 0 {
		return make(map[int64]*Event), nil
	}

	rows, err := q.Query(ctx, `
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

// batchGetLatestMetadata retrieves metadata (without values) for multiple keys
// using a single join query.
func batchGetLatestMetadata(ctx context.Context, q querier, keys [][]byte) (map[string]*backend.EventMetadata, error) {
	if len(keys) == 0 {
		return make(map[string]*backend.EventMetadata), nil
	}

	rows, err := q.Query(ctx, `
		SELECT l.key, e.event_id, e.create_revision, e.mod_revision, e.version,
		       COALESCE(e.lease_id, 0), e.event_type
		FROM kv_latest l
		JOIN kv_events e ON l.event_id = e.event_id
		WHERE l.key = ANY($1::bytea[])
	`, ByteaArray(keys))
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

// getLatestEventID returns the event_id for a key from kv_latest only (no JOIN).
func getLatestEventID(ctx context.Context, q querier, key []byte) (int64, bool, error) {
	var eventID int64
	err := q.QueryRow(ctx, `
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

// rangeLatestEventIDs returns key/event_id pairs from kv_latest for the given
// key range and optional limit. Pass prealloc > 0 to pre-allocate the result
// slice (e.g. latestEntriesPreallocSize); pass 0 for a nil-slice default.
func rangeLatestEventIDs(ctx context.Context, q querier, startKey, endKey []byte, limit, prealloc int) ([]LatestEntry, error) {
	var rows pgx.Rows
	var err error

	if len(endKey) == 0 {
		if limit > 0 {
			rows, err = q.Query(ctx, `
				SELECT key, event_id FROM kv_latest
				WHERE key >= $1
				ORDER BY key
				LIMIT $2
			`, startKey, limit)
		} else {
			rows, err = q.Query(ctx, `
				SELECT key, event_id FROM kv_latest
				WHERE key >= $1
				ORDER BY key
			`, startKey)
		}
	} else {
		if limit > 0 {
			rows, err = q.Query(ctx, `
				SELECT key, event_id FROM kv_latest
				WHERE key >= $1 AND key < $2
				ORDER BY key
				LIMIT $3
			`, startKey, endKey, limit)
		} else {
			rows, err = q.Query(ctx, `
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
	if prealloc > 0 {
		entries = make([]LatestEntry, 0, prealloc)
	}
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

// getLeaseNew retrieves lease information from kv_leases by lease ID.
func getLeaseNew(ctx context.Context, q querier, leaseID int64) (*LeaseEntry, error) {
	var lease LeaseEntry
	err := q.QueryRow(ctx, `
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

// getKeysForLease returns all keys attached to a lease from kv_key_leases.
func getKeysForLease(ctx context.Context, q querier, leaseID int64) ([][]byte, error) {
	rows, err := q.Query(ctx, `SELECT key FROM kv_key_leases WHERE lease_id = $1`, leaseID)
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

// getEventByID retrieves a single event by its event_id from kv_events.
func getEventByID(ctx context.Context, q querier, eventID int64) (*Event, error) {
	var event Event
	err := q.QueryRow(ctx, `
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

// putEvent inserts a put event into kv_events, upserts kv_latest, and optionally
// inserts into kv_key_leases if a lease is attached.
func putEvent(ctx context.Context, q querier, revision int64, key, value []byte,
	leaseID int64, createRevision, modRevision, version int64) (int64, error) {
	// Insert event into kv_events
	var eventID int64
	err := q.QueryRow(ctx, `
		INSERT INTO kv_events (event_id, revision, key, value, event_type, lease_id, create_revision, mod_revision, version, prev_event_id)
		VALUES (nextval('kv_events_event_id_seq'), $1, $2, $3, $4, $5, $6, $7, $8, 0)
		RETURNING event_id
	`, revision, key, value, EventTypePut, leaseID, createRevision, modRevision, version).Scan(&eventID)
	if err != nil {
		return 0, fmt.Errorf("failed to insert put event: %w", err)
	}

	// Upsert into kv_latest
	_, err = q.Exec(ctx, `
		INSERT INTO kv_latest (key, event_id, revision)
		VALUES ($1, $2, $3)
		ON CONFLICT (key)
		DO UPDATE SET event_id = EXCLUDED.event_id, revision = EXCLUDED.revision
	`, key, eventID, revision)
	if err != nil {
		return 0, fmt.Errorf("failed to upsert kv_latest: %w", err)
	}

	// If lease attached, insert into kv_key_leases
	if leaseID != 0 {
		_, err = q.Exec(ctx, `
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

// deleteEvent inserts a delete tombstone event into kv_events, updates kv_latest,
// and optionally removes the key-lease association.
func deleteEvent(ctx context.Context, q querier, revision int64, key []byte,
	createRevision, modRevision, version int64, leaseID int64) (int64, error) {
	// Insert delete event into kv_events (tombstone)
	var eventID int64
	err := q.QueryRow(ctx, `
		INSERT INTO kv_events (event_id, revision, key, value, event_type, lease_id, create_revision, mod_revision, version, prev_event_id)
		VALUES (nextval('kv_events_event_id_seq'), $1, $2, NULL, $3, $4, $5, $6, $7, 0)
		RETURNING event_id
	`, revision, key, EventTypeDelete, leaseID, createRevision, modRevision, version).Scan(&eventID)
	if err != nil {
		return 0, fmt.Errorf("failed to insert delete event: %w", err)
	}

	// Update kv_latest to point at delete event
	_, err = q.Exec(ctx, `
		INSERT INTO kv_latest (key, event_id, revision)
		VALUES ($1, $2, $3)
		ON CONFLICT (key)
		DO UPDATE SET event_id = EXCLUDED.event_id, revision = EXCLUDED.revision
	`, key, eventID, revision)
	if err != nil {
		return 0, fmt.Errorf("failed to update kv_latest for delete: %w", err)
	}

	// Remove from kv_key_leases if lease was attached
	if leaseID != 0 {
		_, err = q.Exec(ctx, `
			DELETE FROM kv_key_leases WHERE lease_id = $1 AND key = $2
		`, leaseID, key)
		if err != nil {
			return 0, fmt.Errorf("failed to delete from kv_key_leases: %w", err)
		}
	}

	return eventID, nil
}

// grantLease creates a new lease in kv_leases with the given TTL.
func grantLease(ctx context.Context, q querier, leaseID int64, ttlSeconds int32) error {
	expiresAt := time.Now().Add(time.Duration(ttlSeconds) * time.Second)

	_, err := q.Exec(ctx, `
		INSERT INTO kv_leases (lease_id, ttl_seconds, expires_at)
		VALUES ($1, $2, $3)
	`, leaseID, ttlSeconds, expiresAt)
	if err != nil {
		return fmt.Errorf("failed to grant lease: %w", err)
	}

	return nil
}

// keepaliveLeaseNew extends a lease by updating its expires_at based on its TTL.
func keepaliveLeaseNew(ctx context.Context, q querier, leaseID int64) error {
	result, err := q.Exec(ctx, `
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

// deleteLease deletes a lease from kv_leases.
func deleteLease(ctx context.Context, q querier, leaseID int64) error {
	_, err := q.Exec(ctx, `DELETE FROM kv_leases WHERE lease_id = $1`, leaseID)
	if err != nil {
		return fmt.Errorf("failed to delete lease: %w", err)
	}
	return nil
}

// insertWatchIndex inserts a watch index entry for event delivery.
func insertWatchIndex(ctx context.Context, q querier, entry *backend.WatchIndexEntry) error {
	_, err := q.Exec(ctx, `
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

// getNextWatchSequence returns the next sequence number for a pattern and
// atomically increments it via an upsert on kv_watch_sequences.
func getNextWatchSequence(ctx context.Context, q querier, patternType backend.WatchPatternType, patternKey []byte) (int64, error) {
	var seq int64
	err := q.QueryRow(ctx, `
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

// registerWatchPattern registers a watch pattern for cluster visibility by
// upserting into kv_watch_registry.
func registerWatchPattern(ctx context.Context, q querier, patternType backend.WatchPatternType, patternKey []byte, instanceID string) error {
	_, err := q.Exec(ctx, `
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

// unregisterWatchPattern removes a watch pattern registration from kv_watch_registry.
func unregisterWatchPattern(ctx context.Context, q querier, patternType backend.WatchPatternType, patternKey []byte, instanceID string) error {
	_, err := q.Exec(ctx, `
		DELETE FROM kv_watch_registry
		WHERE pattern_type = $1 AND pattern_key = $2 AND instance_id = $3
	`, patternType, patternKey, instanceID)
	if err != nil {
		return fmt.Errorf("failed to unregister watch pattern: %w", err)
	}
	return nil
}

// cleanupStaleWatchPatterns removes patterns with heartbeat older than the
// given time. Returns the number of patterns removed.
func cleanupStaleWatchPatterns(ctx context.Context, q querier, olderThan time.Time) (int64, error) {
	result, err := q.Exec(ctx, `
		DELETE FROM kv_watch_registry WHERE heartbeat_at < $1
	`, olderThan)
	if err != nil {
		return 0, fmt.Errorf("failed to cleanup stale watch patterns: %w", err)
	}
	return result.RowsAffected(), nil
}

// deleteWatchIndexByRevision deletes all watch index entries with revision < maxRevision.
// Returns the number of entries deleted.
func deleteWatchIndexByRevision(ctx context.Context, q querier, maxRevision int64) (int64, error) {
	result, err := q.Exec(ctx, `
		DELETE FROM kv_watch_index WHERE revision < $1
	`, maxRevision)
	if err != nil {
		return 0, fmt.Errorf("failed to delete watch index entries: %w", err)
	}
	return result.RowsAffected(), nil
}

// getCompactedRevision retrieves the compacted revision from kv_compaction.
// Returns 0 if no row exists.
func getCompactedRevision(ctx context.Context, q querier) (int64, error) {
	var revision int64
	err := q.QueryRow(ctx, `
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

// setCompactedRevision updates the compacted revision in kv_compaction via upsert.
func setCompactedRevision(ctx context.Context, q querier, revision int64) error {
	_, err := q.Exec(ctx, `
		INSERT INTO kv_compaction (id, compacted_revision, updated_at)
		VALUES (1, $1, now())
		ON CONFLICT (id) DO UPDATE SET compacted_revision = $1, updated_at = now()
	`, revision)
	if err != nil {
		return fmt.Errorf("failed to set compacted revision: %w", err)
	}
	return nil
}

// rangeLatestEventIDsIter returns a streaming iterator over LatestEntry results
// for the given key range. More memory-efficient than rangeLatestEventIDs for
// large result sets. Caller must call Close() on the returned iterator.
func rangeLatestEventIDsIter(ctx context.Context, q querier, startKey, endKey []byte) (backend.LatestEntryIterator, error) {
	var rows pgx.Rows
	var err error

	if len(endKey) == 0 {
		rows, err = q.Query(ctx, `
			SELECT key, event_id FROM kv_latest
			WHERE key >= $1
			ORDER BY key
		`, startKey)
	} else {
		rows, err = q.Query(ctx, `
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
