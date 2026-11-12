// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/Azure/dovetail/backend"
)

// DirectLatestRow contains all fields needed to serve a latest Range response:
// metadata from kv_latest plus the value fetched by INNER JOIN to kv_events on
// event_id (kv_latest is metadata-only).
type DirectLatestRow struct {
	Key            []byte
	Value          []byte
	EventID        int64
	Revision       int64
	ModRevision    int64
	CreateRevision int64
	LeaseID        int64
	Version        int64
	EventType      int16
}

const (
	// initialLatestEntryCapacity avoids early growth for unlimited ranges without
	// making every small request allocate a large result slice.
	initialLatestEntryCapacity = 100
	maxLatestEntryCapacityHint = 10_000
	maxRangeKeyArenaHint       = 4 << 20
	directLatestRowSlabSize    = 1024
	initialValueChunkSize      = 4 << 10
	maxValueChunkSize          = 1 << 20
)

var emptyDirectValue = []byte{}

const (
	rangeCountOther = iota
	rangeCountCanonicalKubernetesPrefix
)

type rangeCountMetrics struct {
	calls         atomic.Uint64
	failures      atomic.Uint64
	durationNanos atomic.Uint64
	resultTotal   atomic.Uint64
}

// RangeCountMetricsSnapshot is a fixed-cardinality snapshot of exact COUNT(*)
// work. ResultTotal is the sum of successful count values, not SQL result rows.
type RangeCountMetricsSnapshot struct {
	Calls         uint64
	Failures      uint64
	DurationNanos uint64
	ResultTotal   uint64
}

// RangeCountMetrics returns exact-count SQL metrics for canonical Kubernetes
// prefixes and all other request shapes.
func (b *Backend) RangeCountMetrics() (canonical, other RangeCountMetricsSnapshot) {
	return snapshotRangeCountMetrics(&b.rangeCountMetrics[rangeCountCanonicalKubernetesPrefix]),
		snapshotRangeCountMetrics(&b.rangeCountMetrics[rangeCountOther])
}

func snapshotRangeCountMetrics(m *rangeCountMetrics) RangeCountMetricsSnapshot {
	return RangeCountMetricsSnapshot{
		Calls:         m.calls.Load(),
		Failures:      m.failures.Load(),
		DurationNanos: m.durationNanos.Load(),
		ResultTotal:   m.resultTotal.Load(),
	}
}

func (b *Backend) queryRangeCount(ctx context.Context, opts *backend.RangeQueryOptions, safeRevision int64) (int64, error) {
	query, args := buildCountQuery(opts, safeRevision)
	query = rangeLookupSQL(b.KVEventsRangePartitioned(), query)
	bucket := rangeCountOther
	if opts.CanonicalKubernetesPrefix {
		bucket = rangeCountCanonicalKubernetesPrefix
	}
	metrics := &b.rangeCountMetrics[bucket]
	started := time.Now()
	var count int64
	err := b.queryRangeRow(ctx, query, args...).Scan(&count)
	metrics.calls.Add(1)
	metrics.durationNanos.Add(uint64(time.Since(started)))
	if err != nil {
		metrics.failures.Add(1)
		return 0, err
	}
	metrics.resultTotal.Add(uint64(count))
	return count, nil
}

// RangeLatestDirect serves a latest prefix-range (LIST) query directly against the
// read pool — one pooled query per request, no batching. pgxpool acquires (and
// blocks on) a connection per call, so concurrency is bounded by the read pool
// size; excess requests wait for a free connection. This replaces the former
// ReadBatcher/RangeQueryMultiplexer path, which serialized queries onto a small set
// of dedicated connections.
//
// For non-count requests it fetches Limit+1 rows to detect pagination, trims to
// Limit, and (only when there are more pages) issues a COUNT to satisfy the etcd
// RangeResponse.Count contract. Rows are scanned with the arena-consolidating
// scanner to keep GC pressure low on large pages.
func (b *Backend) RangeLatestDirect(ctx context.Context, opts *backend.RangeQueryOptions, safeRevision int64) ([]DirectLatestRow, int64, bool, error) {
	if opts.CountOnly {
		count, err := b.queryRangeCount(ctx, opts, safeRevision)
		if err != nil {
			return nil, 0, false, fmt.Errorf("range count query failed: %w", err)
		}
		return []DirectLatestRow{}, count, false, nil
	}

	query, args := buildDirectLatestQuery(opts, safeRevision)
	query = rangeLookupSQL(b.KVEventsRangePartitioned(), query)

	// Pre-size the scan arenas from a running (approximate, lock-free) estimate of
	// recent page sizes to avoid growth reallocations on large pages.
	keyHint := clampArenaHint(b.rangeKeyArenaHint.Load(), maxRangeKeyArenaHint)
	rowHint := directLatestRowCapacityHint(opts.Limit)

	rows, err := b.queryRange(ctx, query, args...)
	if err != nil {
		return nil, 0, false, fmt.Errorf("range query failed: %w", err)
	}
	directRows, keyLen, _, err := scanDirectLatestRowsHinted(rows, rowHint, keyHint, opts.Limit <= 0)
	rows.Close()
	if err != nil {
		return nil, 0, false, fmt.Errorf("range scan failed: %w", err)
	}
	b.rangeKeyArenaHint.Store(updateArenaHint(keyHint, keyLen, maxRangeKeyArenaHint))

	// Determine hasMore and trim (we fetched Limit+1).
	hasMore := false
	if opts.Limit > 0 && int64(len(directRows)) > opts.Limit {
		hasMore = true
		directRows = directRows[:opts.Limit]
	}

	count := int64(len(directRows))
	if opts.KnownCount != nil {
		// Authoritative pre-filter total from the in-memory shadow, pinned to the
		// same revision as this page. Skips the SQL COUNT(*).
		count = *opts.KnownCount
	} else if hasMore || opts.HasRevisionFilters() {
		var err error
		count, err = b.queryRangeCount(ctx, opts, safeRevision)
		if err != nil {
			return nil, 0, false, fmt.Errorf("range count query failed: %w", err)
		}
	}

	if directRows == nil {
		directRows = []DirectLatestRow{}
	}
	return directRows, count, hasMore, nil
}

// RangeLatestDirectEncoded writes each selected row to dst while pgx's raw
// buffers are valid, avoiding a second in-memory copy of large Range values.
func (b *Backend) RangeLatestDirectEncoded(ctx context.Context, opts *backend.RangeQueryOptions, safeRevision int64, dst backend.DirectRangeEncoder) (int64, bool, error) {
	query, args := buildDirectLatestQuery(opts, safeRevision)
	query = rangeLookupSQL(b.KVEventsRangePartitioned(), query)
	rows, err := b.queryRange(ctx, query, args...)
	if err != nil {
		return 0, false, fmt.Errorf("range query failed: %w", err)
	}
	defer rows.Close()
	if err := validateDirectLatestFields(rows.FieldDescriptions()); err != nil {
		return 0, false, fmt.Errorf("range result schema invalid: %w", err)
	}

	var encoded int64
	hasMore := false
	for rows.Next() {
		if err := ctx.Err(); err != nil {
			return 0, false, err
		}
		if opts.Limit > 0 && encoded == opts.Limit {
			hasMore = true
			// SQL limits the result to Limit+1. Consume protocol completion under
			// the request deadline so Close does not cancel a successful query.
			continue
		}
		raw := rows.RawValues()
		if err := validateDirectLatestRawRow(raw, opts.KeysOnly); err != nil {
			return 0, false, err
		}
		if err := dst.AppendDirectRangeKeyValue(raw[0], raw[1], int64(binary.BigEndian.Uint64(raw[5])), int64(binary.BigEndian.Uint64(raw[4])), int64(binary.BigEndian.Uint64(raw[7])), int64(binary.BigEndian.Uint64(raw[6]))); err != nil {
			return 0, false, err
		}
		encoded++
	}
	if err := rows.Err(); err != nil {
		return 0, false, fmt.Errorf("range scan failed: %w", err)
	}
	rows.Close()

	count := encoded
	if opts.KnownCount != nil {
		count = *opts.KnownCount
	} else if hasMore || opts.HasRevisionFilters() {
		var err error
		count, err = b.queryRangeCount(ctx, opts, safeRevision)
		if err != nil {
			return 0, false, fmt.Errorf("range count query failed: %w", err)
		}
	}
	return count, hasMore, nil
}

func validateDirectLatestFields(fields []pgconn.FieldDescription) error {
	wantOIDs := [...]uint32{pgtype.ByteaOID, pgtype.ByteaOID, pgtype.Int8OID, pgtype.Int8OID, pgtype.Int8OID, pgtype.Int8OID, pgtype.Int8OID, pgtype.Int8OID, pgtype.Int2OID}
	if len(fields) != len(wantOIDs) {
		return fmt.Errorf("got %d columns, want %d", len(fields), len(wantOIDs))
	}
	for i := range fields {
		if fields[i].Format != pgx.BinaryFormatCode {
			return fmt.Errorf("column %d uses format %d, want binary", i, fields[i].Format)
		}
		if fields[i].DataTypeOID != wantOIDs[i] {
			return fmt.Errorf("column %d has OID %d, want %d", i, fields[i].DataTypeOID, wantOIDs[i])
		}
	}
	return nil
}

func validateDirectLatestRawRow(raw [][]byte, keysOnly bool) error {
	if len(raw) != 9 {
		return fmt.Errorf("unexpected column count %d in direct-latest row", len(raw))
	}
	if raw[0] == nil {
		return errors.New("direct-latest key is NULL")
	}
	if raw[1] == nil && !keysOnly {
		return errors.New("direct-latest value is NULL")
	}
	for i := 2; i <= 7; i++ {
		if len(raw[i]) != 8 {
			return fmt.Errorf("direct-latest column %d has width %d, want 8", i, len(raw[i]))
		}
	}
	if len(raw[8]) != 2 {
		return fmt.Errorf("direct-latest column 8 has width %d, want 2", len(raw[8]))
	}
	return nil
}

// buildDirectLatestQuery builds a query that returns full serving data for ANY
// latest (non-count) range request. Metadata (event_id, revision, sort/filter
// columns) is read from kv_latest; the value is fetched by INNER JOIN to
// kv_events on event_id (kv_latest is metadata-only). It supports all sort
// targets and orders, plus mod/create-revision filters, using kv_latest's
// denormalized columns. Only historical (SafeRevision > 0) reads reconstruct
// prior versions from kv_events via the CTE.
func buildDirectLatestQuery(opts *backend.RangeQueryOptions, safeRevision int64) (string, []any) {
	orderedBranches := safeRevision > 0 && opts.SortTarget == backend.SortByKey && opts.SortOrder == backend.SortAscend
	return buildDirectLatestQueryWithBranchOrder(opts, safeRevision, orderedBranches)
}

func buildDirectLatestQueryWithBranchOrder(opts *backend.RangeQueryOptions, safeRevision int64, orderedBranches bool) (string, []any) {
	whereClause, args, argNum := buildWhereClause(opts)

	// Resolve the value source and FROM clause. kv_latest is metadata-only; the
	// value lives in kv_events (source of truth).
	//   - safeRevision > 0: the reconstructed CTE already materializes the value
	//     column (from kv_events), exposed as l.value.
	//   - safeRevision == 0 and value needed: read the value via a correlated
	//     scalar subquery on kv_events.event_id (NOT a top-level JOIN). This forces
	//     a nested loop: kv_latest is scanned/limited by key first, then a
	//     partition-pruned index lookup fetches the value per output row (by
	//     event_id, or on the range layout by (revision, event_id) through the
	//     primary key, see rangeLookupSQL).
	//     A plain JOIN lets the planner hash-join the entire partitioned kv_events,
	//     building a multi-GB hash that spills to temp on large LISTs. The subquery
	//     is also safe (compaction never deletes a kv_events row referenced by a
	//     live kv_latest.event_id, so it always resolves).
	//   - KeysOnly: never read the value; project NULL and skip the lookup so the
	//     (potentially multi-KB) value bytes are never read/serialized. The column
	//     count stays 9 so the scanner layout is unchanged.
	cteClause := ""
	fromClause := "kv_latest l"
	valueCol := "l.value"
	if safeRevision > 0 {
		cteClause = buildSafeLatestCTE(argNum, len(opts.EndKey) > 0, orderedBranches)
		fromClause = "reconstructed l"
		args = append(args, safeRevision)
		argNum++
	} else if !opts.KeysOnly {
		valueCol = "(SELECT e.value FROM kv_events e WHERE e.event_id = l.event_id)"
	}
	if opts.KeysOnly {
		valueCol = "NULL::bytea"
	}

	// Revision filters against kv_latest's denormalized columns.
	if opts.MinModRevision != 0 {
		whereClause += fmt.Sprintf(" AND l.mod_revision >= $%d", argNum)
		args = append(args, opts.MinModRevision)
		argNum++
	}
	if opts.MaxModRevision != 0 {
		whereClause += fmt.Sprintf(" AND l.mod_revision <= $%d", argNum)
		args = append(args, opts.MaxModRevision)
		argNum++
	}
	if opts.MinCreateRevision != 0 {
		whereClause += fmt.Sprintf(" AND l.create_revision >= $%d", argNum)
		args = append(args, opts.MinCreateRevision)
		argNum++
	}
	if opts.MaxCreateRevision != 0 {
		whereClause += fmt.Sprintf(" AND l.create_revision <= $%d", argNum)
		args = append(args, opts.MaxCreateRevision)
		argNum++
	}

	limitClause := ""
	if opts.Limit > 0 {
		limitClause = fmt.Sprintf(" LIMIT $%d", argNum)
		args = append(args, opts.Limit+1)
	}

	orderBy := buildOrderByClause(opts.SortTarget, opts.SortOrder, valueCol)

	query := fmt.Sprintf(`%s
		SELECT l.key, %s, l.event_id, l.revision, l.mod_revision, l.create_revision,
		       COALESCE(l.lease_id, 0), COALESCE(l.version, 1), l.event_type
		FROM %s
		WHERE %s
		ORDER BY %s%s
	`, cteClause, valueCol, fromClause, whereClause, orderBy, limitClause)
	return query, args
}

// buildWhereClause constructs the shared WHERE clause, args, and next arg
// index for range queries. It handles key bounds common to both
// buildDirectLatestQueryWithBranchOrder and buildCountQuery.
//
// Lease expiration is NOT filtered — expired-lease keys remain visible until
// the background expiration worker generates a DELETE event, matching etcd semantics.
func buildWhereClause(opts *backend.RangeQueryOptions) (string, []any, int) {
	whereClause := "l.key >= $1 AND l.event_type = 0"
	args := []any{opts.StartKey}
	argNum := 2

	if len(opts.EndKey) > 0 {
		whereClause += fmt.Sprintf(" AND l.key < $%d", argNum)
		args = append(args, opts.EndKey)
		argNum++
	}

	return whereClause, args, argNum
}

// buildCountQuery builds a COUNT(*) query for CountOnly mode and pagination totals.
func buildCountQuery(opts *backend.RangeQueryOptions, safeRevision int64) (string, []any) {
	whereClause, args, argNum := buildWhereClause(opts)

	cteClause := ""
	fromClause := "kv_latest l"
	if safeRevision > 0 {
		cteClause = buildSafeLatestCTE(argNum, len(opts.EndKey) > 0, false)
		fromClause = "reconstructed l"
		args = append(args, safeRevision)
	}

	query := fmt.Sprintf(`%s
		SELECT COUNT(*)
		FROM %s
		WHERE %s
	`, cteClause, fromClause, whereClause)

	return query, args
}

// buildSafeLatestCTE reconstructs only kv_latest rows that are ahead of the
// captured SafeRevision. Rows at or below the watermark stay on the fast path;
// ahead rows use the latest kv_events version at or before the watermark. The
// caller applies filters, sorting, limit, and count to this reconstructed set.
func buildSafeLatestCTE(safeRevisionArg int, hasEndKey, orderedBranches bool) string {
	keyBounds := "l.key >= $1"
	currentKeyBounds := "current.key >= $1"
	if hasEndKey {
		keyBounds += " AND l.key < $2"
		currentKeyBounds += " AND current.key < $2"
	}

	if orderedBranches {
		// The lateral equality guarantees prior.key == current.key. Expose
		// the outer key's ordering so a limited page can stop reconstruction
		// early instead of sorting every reconstructed historical row first.
		return fmt.Sprintf(`
		WITH reconstructed AS (
			(SELECT l.key,
			        (SELECT e.value FROM kv_events e WHERE e.event_id = l.event_id) AS value,
			        l.event_id, l.revision, l.mod_revision,
			        l.create_revision, l.lease_id, l.version, l.event_type
			 FROM kv_latest l
			 WHERE %[2]s AND l.revision <= $%[1]d
			 ORDER BY l.key ASC)
			UNION ALL
			(SELECT current.key AS key, prior.value, prior.event_id, prior.revision,
			        prior.mod_revision, prior.create_revision, prior.lease_id,
			        prior.version, prior.event_type
			 FROM kv_latest current
			 JOIN LATERAL (
				SELECT e.key, e.value, e.event_id, e.revision, e.mod_revision,
				       e.create_revision, e.lease_id, e.version, e.event_type
				FROM kv_events e
				WHERE e.key = current.key AND e.revision <= $%[1]d
				ORDER BY e.revision DESC, e.event_id DESC
				LIMIT 1
			 ) prior ON true
			 WHERE %[3]s AND current.revision > $%[1]d
			 ORDER BY current.key ASC)
		)`, safeRevisionArg, keyBounds, currentKeyBounds)
	}

	return fmt.Sprintf(`
		WITH reconstructed AS (
			SELECT l.key,
			       (SELECT e.value FROM kv_events e WHERE e.event_id = l.event_id) AS value,
			       l.event_id, l.revision, l.mod_revision,
			       l.create_revision, l.lease_id, l.version, l.event_type
			FROM kv_latest l
			WHERE %[2]s AND l.revision <= $%[1]d
			UNION ALL
			SELECT prior.key, prior.value, prior.event_id, prior.revision,
			       prior.mod_revision, prior.create_revision, prior.lease_id,
			       prior.version, prior.event_type
			FROM kv_latest current
			JOIN LATERAL (
				SELECT e.key, e.value, e.event_id, e.revision, e.mod_revision,
				       e.create_revision, e.lease_id, e.version, e.event_type
				FROM kv_events e
				WHERE e.key = current.key AND e.revision <= $%[1]d
				ORDER BY e.revision DESC, e.event_id DESC
				LIMIT 1
			) prior ON true
			WHERE %[3]s AND current.revision > $%[1]d
		)`, safeRevisionArg, keyBounds, currentKeyBounds)
}

// buildOrderByClause builds the ORDER BY clause based on SortTarget and SortOrder.
// valueCol is the SQL expression that projects the value column for the current
// query shape (e.g. "e.value" when joining kv_events, "l.value" for the
// reconstructed CTE, or "NULL::bytea" for keys-only), used for SortByValue.
func buildOrderByClause(target backend.SortTarget, order backend.SortOrder, valueCol string) string {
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
		// The value lives in kv_events (joined) or the reconstructed CTE; sort on
		// whichever expression projects it. Postgres bytea ordering matches etcd's
		// lexicographic value ordering.
		primaryCol = valueCol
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

// scanDirectLatestRows scans pgx.Rows into a slice of DirectLatestRow.
func scanDirectLatestRows(rows pgx.Rows) ([]DirectLatestRow, error) {
	result, _, _, err := scanDirectLatestRowsHinted(rows, initialLatestEntryCapacity, 0, true)
	return result, err
}

// scanDirectLatestRowsHinted copies keys into a contiguous per-page arena and
// values into immutable chunks, decoding fixed-width scalar columns directly from
// the binary wire via RawValues. Values can be attached to rows immediately because
// chunks never move; keys are resolved as capped slices after scanning. Unlimited
// results use fixed row slabs and one final flattening allocation instead of repeated
// geometric growth. Falls back to the generic allocating scan when the result is not
// in binary wire format.
func scanDirectLatestRowsHinted(rows pgx.Rows, rowHint, keyHint int, unlimited bool) (result []DirectLatestRow, keyLen, valLen int, err error) {
	fds := rows.FieldDescriptions()
	if len(fds) < 9 || !allBinaryFormat(fds) {
		result, err = scanDirectLatestRowsGeneric(rows)
		return result, 0, 0, err
	}

	var rowSlabs [][]directLatestScanRow
	var limitedKeyOffsets []int
	if unlimited {
		rowSlabs = make([][]directLatestScanRow, 0, 1)
	} else {
		result = make([]DirectLatestRow, 0, rowHint)
		limitedKeyOffsets = make([]int, 0, rowHint)
	}
	keyArena := make([]byte, 0, keyHint)
	valArena := newDirectValueArena()
	rowCount := 0

	for rows.Next() {
		// RawValues bytes are only valid until the next Next(); copy immediately.
		raw := rows.RawValues()
		if len(raw) < 9 {
			return nil, 0, 0, fmt.Errorf("unexpected column count %d in direct-latest row", len(raw))
		}

		row := directLatestScanRow{
			EventID:        decBinInt64(raw[2]),
			Revision:       decBinInt64(raw[3]),
			ModRevision:    decBinInt64(raw[4]),
			CreateRevision: decBinInt64(raw[5]),
			LeaseID:        decBinInt64(raw[6]),
			Version:        decBinInt64(raw[7]),
			EventType:      decBinInt16(raw[8]),
			keyOffset:      len(keyArena),
		}
		keyArena = append(keyArena, raw[0]...)
		if raw[1] != nil {
			row.Value = valArena.copyValue(raw[1])
		}
		if unlimited {
			if rowCount%directLatestRowSlabSize == 0 {
				rowSlabs = append(rowSlabs, make([]directLatestScanRow, 0, directLatestRowSlabSize))
			}
			last := len(rowSlabs) - 1
			rowSlabs[last] = append(rowSlabs[last], row)
		} else {
			result = append(result, row.DirectLatestRow)
			limitedKeyOffsets = append(limitedKeyOffsets, row.keyOffset)
		}
		rowCount++
	}
	if err := rows.Err(); err != nil {
		return nil, 0, 0, err
	}

	if unlimited {
		result = make([]DirectLatestRow, rowCount)
		next := 0
		for _, slab := range rowSlabs {
			for i := range slab {
				result[next] = slab[i].DirectLatestRow
				next++
			}
		}
	}
	for i := range result {
		var start int
		if unlimited {
			start = rowSlabs[i/directLatestRowSlabSize][i%directLatestRowSlabSize].keyOffset
		} else {
			start = limitedKeyOffsets[i]
		}
		end := len(keyArena)
		if i+1 < len(result) {
			if unlimited {
				end = rowSlabs[(i+1)/directLatestRowSlabSize][(i+1)%directLatestRowSlabSize].keyOffset
			} else {
				end = limitedKeyOffsets[i+1]
			}
		}
		result[i].Key = keyArena[start:end:end]
	}
	return result, len(keyArena), valArena.used, nil
}

type directLatestScanRow struct {
	DirectLatestRow
	keyOffset int
}

type directValueArena struct {
	current  []byte
	nextSize int
	used     int
}

func newDirectValueArena() directValueArena {
	return directValueArena{nextSize: initialValueChunkSize}
}

func (a *directValueArena) copyValue(value []byte) []byte {
	if len(value) == 0 {
		return emptyDirectValue[:0:0]
	}
	if len(value) > maxValueChunkSize {
		result := make([]byte, len(value))
		copy(result, value)
		a.used += len(value)
		return result[:len(result):len(result)]
	}
	if cap(a.current)-len(a.current) < len(value) {
		size := max(a.nextSize, len(value))
		a.current = make([]byte, 0, size)
		if a.nextSize < maxValueChunkSize {
			a.nextSize *= 2
			if a.nextSize > maxValueChunkSize {
				a.nextSize = maxValueChunkSize
			}
		}
	}
	start := len(a.current)
	a.current = append(a.current, value...)
	end := len(a.current)
	a.used += len(value)
	return a.current[start:end:end]
}

func directLatestRowCapacityHint(limit int64) int {
	if limit <= 0 {
		return initialLatestEntryCapacity
	}
	if limit >= maxLatestEntryCapacityHint {
		return maxLatestEntryCapacityHint
	}
	return int(limit) + 1
}

func clampArenaHint(hint int64, maximum int) int {
	if hint <= 0 {
		return 0
	}
	if hint > int64(maximum) {
		return maximum
	}
	return int(hint)
}

func updateArenaHint(previous, realized, maximum int) int64 {
	next := min((previous*3+realized)/4, maximum)
	return int64(next)
}

// scanDirectLatestRowsGeneric is the allocating fallback used when the result is
// not in binary wire format.
func scanDirectLatestRowsGeneric(rows pgx.Rows) ([]DirectLatestRow, error) {
	result := make([]DirectLatestRow, 0, initialLatestEntryCapacity)
	for rows.Next() {
		var row DirectLatestRow
		if err := rows.Scan(
			&row.Key, &row.Value, &row.EventID, &row.Revision,
			&row.ModRevision, &row.CreateRevision, &row.LeaseID,
			&row.Version, &row.EventType,
		); err != nil {
			return nil, err
		}
		result = append(result, row)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return result, nil
}

// allBinaryFormat reports whether every column is in binary wire format.
func allBinaryFormat(fds []pgconn.FieldDescription) bool {
	for i := range fds {
		if fds[i].Format != pgx.BinaryFormatCode {
			return false
		}
	}
	return true
}

// decBinInt64 decodes a big-endian binary int8 column; 0 for NULL/short input.
func decBinInt64(b []byte) int64 {
	if len(b) < 8 {
		return 0
	}
	return int64(binary.BigEndian.Uint64(b))
}

// decBinInt16 decodes a big-endian binary int2 column; 0 for NULL/short input.
func decBinInt16(b []byte) int16 {
	if len(b) < 2 {
		return 0
	}
	return int16(binary.BigEndian.Uint16(b))
}
