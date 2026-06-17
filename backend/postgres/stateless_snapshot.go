// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/Azure/dovetail/backend"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// StatelessSnapshot provides read access WITHOUT transaction overhead.
// It runs queries directly on a connection without BEGIN/COMMIT.
// Use for simple queries where transaction isolation isn't needed.
type StatelessSnapshot struct {
	backend *Backend
	conn    *pgxpool.Conn
	ctx     context.Context
	closed  bool
}

// Ensure StatelessSnapshot implements backend.StatelessSnapshot
var _ backend.StatelessSnapshot = (*StatelessSnapshot)(nil)

// Close releases the connection back to the pool.
// Unlike Snapshot, there's no transaction to rollback.
func (s *StatelessSnapshot) Close() error {
	if s.closed {
		return nil
	}
	s.closed = true
	s.conn.Release()
	return nil
}

// RangeLatestEventIDs returns key/event_id pairs from kv_latest for the given range.
// This is the core method for Range queries - it doesn't join with kv_events.
func (s *StatelessSnapshot) RangeLatestEventIDs(ctx context.Context, startKey, endKey []byte, limit int) ([]LatestEntry, error) {
	if s.closed {
		return nil, errors.New("snapshot is closed")
	}

	var rows pgx.Rows
	var err error

	// Pre-allocate for typical result size
	entries := make([]LatestEntry, 0, 1000)

	if len(endKey) == 0 {
		if limit > 0 {
			rows, err = s.conn.Query(ctx, `
				SELECT key, event_id FROM kv_latest
				WHERE key >= $1
				ORDER BY key
				LIMIT $2
			`, startKey, limit)
		} else {
			rows, err = s.conn.Query(ctx, `
				SELECT key, event_id FROM kv_latest
				WHERE key >= $1
				ORDER BY key
			`, startKey)
		}
	} else {
		if limit > 0 {
			rows, err = s.conn.Query(ctx, `
				SELECT key, event_id FROM kv_latest
				WHERE key >= $1 AND key < $2
				ORDER BY key
				LIMIT $3
			`, startKey, endKey, limit)
		} else {
			rows, err = s.conn.Query(ctx, `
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
func (s *StatelessSnapshot) RangeLatestEventIDsIter(ctx context.Context, startKey, endKey []byte) (backend.LatestEntryIterator, error) {
	if s.closed {
		return nil, errors.New("snapshot is closed")
	}

	var rows pgx.Rows
	var err error

	if len(endKey) == 0 {
		rows, err = s.conn.Query(ctx, `
			SELECT key, event_id FROM kv_latest
			WHERE key >= $1
			ORDER BY key
		`, startKey)
	} else {
		rows, err = s.conn.Query(ctx, `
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

// BatchGetEventsByIDs fetches events by their event_ids from kv_events.
func (s *StatelessSnapshot) BatchGetEventsByIDs(ctx context.Context, eventIDs []int64) (map[int64]*Event, error) {
	if s.closed {
		return nil, errors.New("snapshot is closed")
	}

	if len(eventIDs) == 0 {
		return make(map[int64]*Event), nil
	}

	rows, err := s.conn.Query(ctx, `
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

// GetLatestEventID returns the event_id for a key from kv_latest only.
func (s *StatelessSnapshot) GetLatestEventID(ctx context.Context, key []byte) (int64, bool, error) {
	if s.closed {
		return 0, false, errors.New("snapshot is closed")
	}

	var eventID int64
	err := s.conn.QueryRow(ctx, `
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

// GetEventByID retrieves a single event by its event_id.
func (s *StatelessSnapshot) GetEventByID(ctx context.Context, eventID int64) (*Event, error) {
	if s.closed {
		return nil, errors.New("snapshot is closed")
	}

	var event Event
	err := s.conn.QueryRow(ctx, `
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

// GetLatestEvent retrieves the latest event for a key (single query with JOIN).
func (s *StatelessSnapshot) GetLatestEvent(ctx context.Context, key []byte) (*Event, error) {
	if s.closed {
		return nil, errors.New("snapshot is closed")
	}

	var event Event
	err := s.conn.QueryRow(ctx, `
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

// RangeLatestWithOptions performs a range query with SQL-pushed filtering, sorting, and limiting.
// Returns LatestEntry (key, event_id) pairs - NOT full events with values.
// Returns (entries, totalCount, hasMore, error).
func (s *StatelessSnapshot) RangeLatestWithOptions(ctx context.Context, opts *backend.RangeQueryOptions) ([]backend.LatestEntry, int64, bool, error) {
	if s.closed {
		return nil, 0, false, errors.New("snapshot is closed")
	}

	// Handle CountOnly mode
	if opts.CountOnly {
		count, err := s.countLatestWithOptions(ctx, opts)
		return nil, count, false, err
	}

	// Build the query with all SQL pushdown features
	query, args := s.buildLatestWithOptionsQuery(opts)

	rows, err := s.conn.Query(ctx, query, args...)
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
func (s *StatelessSnapshot) countLatestWithOptions(ctx context.Context, opts *backend.RangeQueryOptions) (int64, error) {
	query, args := s.buildLatestCountQuery(opts)

	var count int64
	err := s.conn.QueryRow(ctx, query, args...).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("failed to count latest with options: %w", err)
	}
	return count, nil
}

// buildLatestWithOptionsQuery builds the SQL query for RangeLatestWithOptions.
// Uses denormalized columns from kv_latest to avoid JOIN with kv_events.
func (s *StatelessSnapshot) buildLatestWithOptionsQuery(opts *backend.RangeQueryOptions) (string, []interface{}) {
	orderBy := s.buildOrderByClause(opts.SortTarget, opts.SortOrder)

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

	limitClause := ""
	if opts.Limit > 0 {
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
func (s *StatelessSnapshot) buildLatestCountQuery(opts *backend.RangeQueryOptions) (string, []interface{}) {
	whereClause := "l.key >= $1 AND l.event_type = 0"
	args := []interface{}{opts.StartKey}
	argNum := 2

	if len(opts.EndKey) > 0 {
		whereClause += fmt.Sprintf(" AND l.key < $%d", argNum)
		args = append(args, opts.EndKey)
		argNum++
	}

	// Lease expiration is NOT filtered in read queries — expired-lease keys
	// remain visible until the background expiration worker generates a DELETE
	// event, matching etcd's lease visibility semantics.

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
func (s *StatelessSnapshot) buildOrderByClause(target backend.SortTarget, order backend.SortOrder) string {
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

	if target == backend.SortByKey {
		return fmt.Sprintf("%s %s", primaryCol, direction)
	}
	return fmt.Sprintf("%s %s, l.key %s", primaryCol, direction, direction)
}
