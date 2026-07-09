// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"encoding/binary"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Azure/dovetail/backend"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// RangeMultiplexerConfig configures the RangeQueryMultiplexer.
type RangeMultiplexerConfig struct {
	NumWorkers      int           // Number of dedicated connection workers (default: 4)
	MaxBatchSize    int           // Max queries per batch before flush (default: 500)
	MaxBatchWait    time.Duration // Max time to wait before flush (default: 2ms)
	InputBufferSize int           // Input channel buffer size per worker (default: 1000)
}

// DefaultRangeMultiplexerConfig returns sensible defaults.
func DefaultRangeMultiplexerConfig() RangeMultiplexerConfig {
	return RangeMultiplexerConfig{
		NumWorkers:      4,
		MaxBatchSize:    500,
		MaxBatchWait:    2 * time.Millisecond,
		InputBufferSize: 1000,
	}
}

// RangeRequest represents a single range query request submitted to the multiplexer.
type RangeRequest struct {
	StartKey          []byte
	EndKey            []byte
	Limit             int64
	MinModRevision    int64
	MaxModRevision    int64
	MinCreateRevision int64
	MaxCreateRevision int64
	SortTarget        backend.SortTarget
	SortOrder         backend.SortOrder
	CountOnly         bool
	Ctx               context.Context
	ResultCh          chan RangeResponse
}

// RangeResponse holds the result of a range query.
type RangeResponse struct {
	DirectRows []DirectLatestRow // full serving rows from kv_latest (single hop)
	Count      int64
	HasMore    bool
	Error      error
}

// DirectLatestRow contains all fields needed to serve a latest Range response
// directly from kv_latest without fetching from kv_events.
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

// RangeMultiplexerStats holds performance counters for the RangeQueryMultiplexer.
type RangeMultiplexerStats struct {
	BatchesExecuted  int64 // Total batches executed across all workers
	QueriesProcessed int64 // Total range queries processed
	TotalQueryNs     int64 // Cumulative query execution time in nanoseconds
	Errors           int64 // Query execution errors
	Reconnects       int64 // Worker reconnections after connection loss
}

// RangeQueryMultiplexer multiplexes multiple range queries over a small number of
// dedicated long-lived connections, reducing connection acquisition overhead and
// improving statement cache hit rates.
type RangeQueryMultiplexer struct {
	pool         *pgxpool.Pool
	workers      []*rangeWorker
	nextWorker   uint64
	numWorkers   int
	maxBatchSize int
	maxBatchWait time.Duration

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	// Stats counters — accessed atomically
	batchesExecuted  atomic.Int64
	queriesProcessed atomic.Int64
	totalQueryNs     atomic.Int64
	errors           atomic.Int64
	reconnects       atomic.Int64
}

// rangeWorker is a single worker that owns a dedicated connection and processes
// range queries in batches.
type rangeWorker struct {
	id           int
	multiplexer  *RangeQueryMultiplexer
	inputCh      chan *RangeRequest
	batch        []*RangeRequest
	conn         *pgxpool.Conn
	ctx          context.Context
	maxBatchSize int
	maxBatchWait time.Duration

	// Running estimate of per-page key/value arena sizes, used to pre-size the
	// scan arenas and avoid growth reallocations on large LIST pages.
	keyArenaHint int
	valArenaHint int
}

// NewRangeQueryMultiplexer creates a new multiplexer with the given configuration.
func NewRangeQueryMultiplexer(pool *pgxpool.Pool, config RangeMultiplexerConfig) *RangeQueryMultiplexer {
	defaults := DefaultRangeMultiplexerConfig()
	if config.NumWorkers <= 0 {
		config.NumWorkers = defaults.NumWorkers
	}
	if config.MaxBatchSize <= 0 {
		config.MaxBatchSize = defaults.MaxBatchSize
	}
	if config.MaxBatchWait <= 0 {
		config.MaxBatchWait = defaults.MaxBatchWait
	}
	if config.InputBufferSize <= 0 {
		config.InputBufferSize = defaults.InputBufferSize
	}

	ctx, cancel := context.WithCancel(context.Background())

	m := &RangeQueryMultiplexer{
		pool:         pool,
		numWorkers:   config.NumWorkers,
		maxBatchSize: config.MaxBatchSize,
		maxBatchWait: config.MaxBatchWait,
		ctx:          ctx,
		cancel:       cancel,
	}

	// Create workers
	m.workers = make([]*rangeWorker, config.NumWorkers)
	for i := 0; i < config.NumWorkers; i++ {
		worker := &rangeWorker{
			id:           i,
			multiplexer:  m,
			inputCh:      make(chan *RangeRequest, config.InputBufferSize),
			batch:        make([]*RangeRequest, 0, config.MaxBatchSize),
			ctx:          ctx,
			maxBatchSize: config.MaxBatchSize,
			maxBatchWait: config.MaxBatchWait,
		}
		m.workers[i] = worker
	}

	// Start workers
	for _, worker := range m.workers {
		m.wg.Add(1)
		go worker.run()
	}

	return m
}

// Submit queues a range query request for batched execution.
// The request's ResultCh will receive the response when ready.
func (m *RangeQueryMultiplexer) Submit(req *RangeRequest) {
	// Check for context cancellation before queuing
	select {
	case <-req.Ctx.Done():
		req.ResultCh <- RangeResponse{Error: req.Ctx.Err()}
		return
	case <-m.ctx.Done():
		req.ResultCh <- RangeResponse{Error: m.ctx.Err()}
		return
	default:
	}

	// Round-robin to workers
	workerIdx := atomic.AddUint64(&m.nextWorker, 1) % uint64(m.numWorkers)

	select {
	case m.workers[workerIdx].inputCh <- req:
		// Queued successfully
	case <-req.Ctx.Done():
		req.ResultCh <- RangeResponse{Error: req.Ctx.Err()}
	case <-m.ctx.Done():
		req.ResultCh <- RangeResponse{Error: m.ctx.Err()}
	}
}

// Close shuts down the multiplexer and releases all resources.
func (m *RangeQueryMultiplexer) Close() {
	m.cancel()
	// Close all worker input channels
	for _, worker := range m.workers {
		close(worker.inputCh)
	}
	// Wait for workers to finish
	m.wg.Wait()
}

// Stats returns a snapshot of performance counters for the RangeQueryMultiplexer.
func (m *RangeQueryMultiplexer) Stats() RangeMultiplexerStats {
	return RangeMultiplexerStats{
		BatchesExecuted:  m.batchesExecuted.Load(),
		QueriesProcessed: m.queriesProcessed.Load(),
		TotalQueryNs:     m.totalQueryNs.Load(),
		Errors:           m.errors.Load(),
		Reconnects:       m.reconnects.Load(),
	}
}

// run is the main loop for a rangeWorker.
func (w *rangeWorker) run() {
	defer w.multiplexer.wg.Done()

	// Acquire a dedicated connection for this worker
	conn, err := w.multiplexer.pool.Acquire(w.ctx)
	if err != nil {
		// If we can't acquire a connection, we can't process queries.
		// Drain any incoming requests with errors.
		for req := range w.inputCh {
			req.ResultCh <- RangeResponse{Error: err}
		}
		return
	}
	w.conn = conn
	defer w.conn.Release()

	timer := time.NewTimer(w.maxBatchWait)
	defer timer.Stop()

	for {
		select {
		case <-w.ctx.Done():
			// Context cancelled, execute pending batch and exit
			if len(w.batch) > 0 {
				w.executeBatch()
			}
			return

		case <-timer.C:
			// Timer expired, flush pending batch if any
			if len(w.batch) > 0 {
				w.executeBatch()
			}
			timer.Reset(w.maxBatchWait)

		case req, ok := <-w.inputCh:
			if !ok {
				// Channel closed, execute pending batch and exit
				if len(w.batch) > 0 {
					w.executeBatch()
				}
				return
			}

			// Check if request context is already cancelled
			select {
			case <-req.Ctx.Done():
				req.ResultCh <- RangeResponse{Error: req.Ctx.Err()}
				continue
			default:
			}

			// Add to batch
			w.batch = append(w.batch, req)

			// Flush if batch is full
			if len(w.batch) >= w.maxBatchSize {
				w.executeBatch()
				// Reset timer after executing batch
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
				timer.Reset(w.maxBatchWait)
			}
		}
	}
}

// executeBatch executes all pending queries in the batch using a single pgx.Batch.
func (w *rangeWorker) executeBatch() {
	if len(w.batch) == 0 {
		return
	}

	// Swap out batch for processing
	requests := w.batch
	w.batch = make([]*RangeRequest, 0, w.maxBatchSize)

	// Filter out already-cancelled requests
	activeRequests := make([]*RangeRequest, 0, len(requests))
	for _, req := range requests {
		select {
		case <-req.Ctx.Done():
			req.ResultCh <- RangeResponse{Error: req.Ctx.Err()}
		default:
			activeRequests = append(activeRequests, req)
		}
	}

	if len(activeRequests) == 0 {
		return
	}

	m := w.multiplexer
	m.batchesExecuted.Add(1)
	m.queriesProcessed.Add(int64(len(activeRequests)))
	start := time.Now()

	// Build pgx.Batch with dynamic SQL for each request
	batch := &pgx.Batch{}
	for _, req := range activeRequests {
		if req.CountOnly {
			// Count-only mode: use COUNT(*) query
			query, args := buildCountQuery(req)
			batch.Queue(query, args...)
		} else {
			// Single-hop direct-latest path: full serving data from kv_latest,
			// supporting all sort/filter shapes. No second hop to kv_events.
			query, args := buildDirectLatestQuery(req)
			batch.Queue(query, args...)
		}
	}

	// Execute batch - single round-trip
	results := w.conn.Conn().SendBatch(w.ctx, batch)

	// Track if we need to reconnect after this batch
	var needsReconnect bool

	// Distribute results to callers (results come back in Queue() order)
	for _, req := range activeRequests {
		// Check context before reading results
		select {
		case <-req.Ctx.Done():
			req.ResultCh <- RangeResponse{Error: req.Ctx.Err()}
			// Still need to consume the result to maintain ordering
			rows, _ := results.Query()
			if rows != nil {
				rows.Close()
			}
			continue
		default:
		}

		if req.CountOnly {
			// Count-only mode: scan count
			rows, err := results.Query()
			if err != nil {
				if isConnectionError(err) {
					needsReconnect = true
				}
				m.errors.Add(1)
				req.ResultCh <- RangeResponse{Error: err}
				continue
			}

			var count int64
			if rows.Next() {
				if err := rows.Scan(&count); err != nil {
					rows.Close()
					if isConnectionError(err) {
						needsReconnect = true
					}
					m.errors.Add(1)
					req.ResultCh <- RangeResponse{Error: err}
					continue
				}
			}
			rows.Close()

			req.ResultCh <- RangeResponse{Count: count}
		} else {
			// Direct-latest mode: scan full serving rows from kv_latest.
			rows, err := results.Query()
			if err != nil {
				if isConnectionError(err) {
					needsReconnect = true
				}
				m.errors.Add(1)
				req.ResultCh <- RangeResponse{Error: err}
				continue
			}

			directRows, keyLen, valLen, err := scanDirectLatestRowsHinted(rows, w.keyArenaHint, w.valArenaHint)
			rows.Close()
			// Update the per-worker arena size estimate (decaying toward the last
			// realized size) so the next large page pre-sizes its arenas.
			w.keyArenaHint = (w.keyArenaHint*3 + keyLen) / 4
			w.valArenaHint = (w.valArenaHint*3 + valLen) / 4

			if err != nil && isConnectionError(err) {
				needsReconnect = true
			}
			if err != nil {
				m.errors.Add(1)
			}

			// Determine hasMore and trim results
			hasMore := false
			if req.Limit > 0 && int64(len(directRows)) > req.Limit {
				hasMore = true
				directRows = directRows[:req.Limit]
			}

			// When paginating, get the total count of matching keys to satisfy
			// the etcd RangeResponse.Count contract.
			totalCount := int64(len(directRows))
			if hasMore && err == nil {
				countQuery, countArgs := buildCountQuery(req)
				var count int64
				if countErr := w.conn.Conn().QueryRow(w.ctx, countQuery, countArgs...).Scan(&count); countErr != nil {
					if isConnectionError(countErr) {
						needsReconnect = true
					}
					totalCount = int64(len(directRows))
				} else {
					totalCount = count
				}
			}

			// Ensure DirectRows is non-nil so the caller can distinguish the
			// direct path from an empty legacy result.
			if directRows == nil {
				directRows = []DirectLatestRow{}
			}

			req.ResultCh <- RangeResponse{
				DirectRows: directRows,
				Count:      totalCount,
				HasMore:    hasMore,
				Error:      err,
			}
		}
	}

	// Close the batch results
	if err := results.Close(); err != nil {
		if isConnectionError(err) {
			needsReconnect = true
		}
	}

	m.totalQueryNs.Add(time.Since(start).Nanoseconds())

	// Reconnect if we detected connection errors, so next batch can succeed
	if needsReconnect {
		w.reconnect()
	}
}

// buildDirectLatestQuery builds a query that returns full serving data (including
// the value) directly from kv_latest for ANY latest (non-count) range request,
// eliminating the second hop to kv_events. It supports all sort targets and
// orders, plus mod/create-revision filters, using kv_latest's denormalized
// columns. Only historical (Revision != 0) reads still need kv_events.
func buildDirectLatestQuery(req *RangeRequest) (string, []interface{}) {
	orderBy := buildOrderByClause(req.SortTarget, req.SortOrder)

	whereClause := "l.key >= $1 AND l.event_type = 0"
	args := []interface{}{req.StartKey}
	argNum := 2

	if len(req.EndKey) > 0 {
		whereClause += fmt.Sprintf(" AND l.key < $%d", argNum)
		args = append(args, req.EndKey)
		argNum++
	}

	// Revision filters against kv_latest's denormalized columns.
	if req.MinModRevision > 0 {
		whereClause += fmt.Sprintf(" AND l.mod_revision >= $%d", argNum)
		args = append(args, req.MinModRevision)
		argNum++
	}
	if req.MaxModRevision > 0 {
		whereClause += fmt.Sprintf(" AND l.mod_revision <= $%d", argNum)
		args = append(args, req.MaxModRevision)
		argNum++
	}
	if req.MinCreateRevision > 0 {
		whereClause += fmt.Sprintf(" AND l.create_revision >= $%d", argNum)
		args = append(args, req.MinCreateRevision)
		argNum++
	}
	if req.MaxCreateRevision > 0 {
		whereClause += fmt.Sprintf(" AND l.create_revision <= $%d", argNum)
		args = append(args, req.MaxCreateRevision)
		argNum++
	}

	limitClause := ""
	if req.Limit > 0 {
		limitClause = fmt.Sprintf(" LIMIT $%d", argNum)
		args = append(args, req.Limit+1)
	}

	query := fmt.Sprintf(`
		SELECT l.key, l.value, l.event_id, l.revision, l.mod_revision, l.create_revision,
		       COALESCE(l.lease_id, 0), COALESCE(l.version, 1), l.event_type
		FROM kv_latest l
		WHERE %s
		ORDER BY %s%s
	`, whereClause, orderBy, limitClause)
	return query, args
}

// scanDirectLatestRows scans pgx.Rows into a slice of DirectLatestRow.
//
// The hot LIST path returns thousands of rows per page, each carrying a key and a
// (up to multi-KB) value. Scanning each column with rows.Scan makes pgx allocate a
// fresh []byte per key and per value — ~2 tiny heap objects per row, i.e. thousands
// per page. Under a LIST storm that allocation churn makes the server GC-bound
// (mark/sweep cost scales with object count), starving the range workers.
//
// This fast path instead consolidates every row's key/value bytes into two
// per-page arena buffers (one allocation each, grown by append), decoding the
// fixed-width scalar columns directly from the binary wire bytes via RawValues (no
// allocation). Per-row Key/Value are resolved as sub-slices of the arenas AFTER the
// scan completes, since an append that reallocates an arena would otherwise
// invalidate slices taken mid-scan. Object count drops from ~2N/page to a handful.
//
// It falls back to the generic allocating scan if the result columns are not in
// binary wire format (they always are for the multiplexer's prepared batch, but the
// guard keeps correctness if that ever changes).
func scanDirectLatestRows(rows pgx.Rows) ([]DirectLatestRow, error) {
	result, _, _, err := scanDirectLatestRowsHinted(rows, 0, 0)
	return result, err
}

// scanDirectLatestRowsHinted is the hinted variant used on the hot path. keyHint
// and valHint pre-size the per-page key/value arenas to avoid the ~log2(N)
// reallocations (and their intermediate garbage — roughly a second copy of the
// value bytes) incurred by growing from empty on a multi-MB LIST page. It returns
// the realized arena byte sizes so the caller can maintain a running estimate.
func scanDirectLatestRowsHinted(rows pgx.Rows, keyHint, valHint int) (result []DirectLatestRow, keyLen, valLen int, err error) {
	fds := rows.FieldDescriptions()
	if len(fds) < 9 || !allBinaryFormat(fds) {
		result, err = scanDirectLatestRowsGeneric(rows)
		return result, 0, 0, err
	}

	result = make([]DirectLatestRow, 0, initialLatestEntryCapacity)
	// Per-row offsets into the consolidated arenas, resolved into slices after the
	// arenas are final.
	type span struct {
		kOff, kLen, vOff, vLen int
		vNull                  bool
	}
	spans := make([]span, 0, initialLatestEntryCapacity)
	keyArena := make([]byte, 0, keyHint)
	valArena := make([]byte, 0, valHint)

	for rows.Next() {
		// RawValues bytes are only valid until the next Next(); copy immediately.
		raw := rows.RawValues()
		if len(raw) < 9 {
			return nil, 0, 0, fmt.Errorf("unexpected column count %d in direct-latest row", len(raw))
		}

		sp := span{kOff: len(keyArena), kLen: len(raw[0])}
		keyArena = append(keyArena, raw[0]...)
		if raw[1] == nil {
			sp.vNull = true
		} else {
			sp.vOff = len(valArena)
			sp.vLen = len(raw[1])
			valArena = append(valArena, raw[1]...)
		}
		spans = append(spans, sp)

		result = append(result, DirectLatestRow{
			EventID:        decBinInt64(raw[2]),
			Revision:       decBinInt64(raw[3]),
			ModRevision:    decBinInt64(raw[4]),
			CreateRevision: decBinInt64(raw[5]),
			LeaseID:        decBinInt64(raw[6]),
			Version:        decBinInt64(raw[7]),
			EventType:      decBinInt16(raw[8]),
		})
	}
	if err := rows.Err(); err != nil {
		return nil, 0, 0, err
	}

	// Resolve Key/Value as capped sub-slices of the now-final arenas.
	for i := range result {
		sp := spans[i]
		result[i].Key = keyArena[sp.kOff : sp.kOff+sp.kLen : sp.kOff+sp.kLen]
		if !sp.vNull {
			result[i].Value = valArena[sp.vOff : sp.vOff+sp.vLen : sp.vOff+sp.vLen]
		}
	}
	return result, len(keyArena), len(valArena), nil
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

// buildCountQuery builds a COUNT(*) query for CountOnly mode.
func buildCountQuery(req *RangeRequest) (string, []interface{}) {
	whereClause := "l.key >= $1 AND l.event_type = 0"
	args := []interface{}{req.StartKey}
	argNum := 2

	if len(req.EndKey) > 0 {
		whereClause += fmt.Sprintf(" AND l.key < $%d", argNum)
		args = append(args, req.EndKey)
		argNum++
	}

	// Lease expiration is NOT filtered in read queries — expired-lease keys
	// remain visible until the background expiration worker generates a DELETE
	// event, matching etcd's lease visibility semantics.

	// Revision filters
	if req.MinModRevision > 0 {
		whereClause += fmt.Sprintf(" AND l.mod_revision >= $%d", argNum)
		args = append(args, req.MinModRevision)
		argNum++
	}
	if req.MaxModRevision > 0 {
		whereClause += fmt.Sprintf(" AND l.mod_revision <= $%d", argNum)
		args = append(args, req.MaxModRevision)
		argNum++
	}
	if req.MinCreateRevision > 0 {
		whereClause += fmt.Sprintf(" AND l.create_revision >= $%d", argNum)
		args = append(args, req.MinCreateRevision)
		argNum++
	}
	if req.MaxCreateRevision > 0 {
		whereClause += fmt.Sprintf(" AND l.create_revision <= $%d", argNum)
		args = append(args, req.MaxCreateRevision)
	}

	query := fmt.Sprintf(`
		SELECT COUNT(*)
		FROM kv_latest l
		WHERE %s
	`, whereClause)

	return query, args
}

// buildOrderByClause builds the ORDER BY clause based on SortTarget and SortOrder.
func buildOrderByClause(target backend.SortTarget, order backend.SortOrder) string {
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
		// Value is now stored inline in kv_latest, so sort on it directly.
		// Postgres bytea ordering matches etcd's lexicographic value ordering.
		primaryCol = "l.value"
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

// initialLatestEntryCapacity is the initial slice capacity for collecting
// range query results. Sized to avoid early re-allocations for typical result sets.
const initialLatestEntryCapacity = 100

// isConnectionError checks if an error indicates a dead or broken connection
// that requires reconnection.
func isConnectionError(err error) bool {
	if err == nil {
		return false
	}
	errStr := err.Error()
	return strings.Contains(errStr, "conn closed") ||
		strings.Contains(errStr, "connection reset") ||
		strings.Contains(errStr, "broken pipe") ||
		strings.Contains(errStr, "connection refused") ||
		strings.Contains(errStr, "no connection to the server")
}

// reconnect releases the current connection and acquires a new one from the pool.
// Returns true if reconnection was successful, false otherwise.
func (w *rangeWorker) reconnect() bool {
	if w.conn != nil {
		w.conn.Release()
		w.conn = nil
	}

	conn, err := w.multiplexer.pool.Acquire(w.ctx)
	if err != nil {
		// Failed to reconnect - will try again on next batch
		return false
	}
	w.conn = conn
	w.multiplexer.reconnects.Add(1)
	return true
}
