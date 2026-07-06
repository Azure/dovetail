// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/backend/postgres"
	"github.com/Azure/dovetail/pkg/logger"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Default read batch configuration (used when Options doesn't specify values)
const (
	defaultReadBatchSize   = 500 // Queries per batch (increased for higher throughput)
	defaultReadBatchWaitMs = 5   // Max ms to wait before flush

	// defaultReadWorkers is the number of read batcher workers when DOVETAIL_READ_WORKERS
	// is not set. Set to 1 to serialize reads for debugging.
	defaultReadWorkers = 4

	// scanLatestEntriesInitialCapacity is the initial slice capacity when
	// scanning kv_latest rows in the direct batch execution path.
	scanLatestEntriesInitialCapacity = 100
)

// getReadBatcherNumWorkers returns the number of read batcher workers from the configured value.
// Default is 4. Set to 1 to serialize reads for debugging.
func getReadBatcherNumWorkers(readWorkers int) int {
	if readWorkers >= 1 {
		return readWorkers
	}
	return defaultReadWorkers
}

// RangeQuery represents a range query request with full options for SQL pushdown
type RangeQuery struct {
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
}

// RangeResult holds the result of a range query
type RangeResult struct {
	Entries    []backend.LatestEntry
	DirectRows []postgres.DirectLatestRow // populated when the direct-latest path is used
	Count      int64
	HasMore    bool
	Error      error
}

// QueuedRangeQuery wraps a range query with its context and result channel
type QueuedRangeQuery struct {
	Ctx      context.Context
	Query    RangeQuery
	ResultCh chan RangeResult
}

// ReadBatcherStats holds performance counters for the ReadBatcher.
type ReadBatcherStats struct {
	BatchesExecuted  int64 // Total batches executed across all workers
	QueriesProcessed int64 // Total range queries submitted to batch execution
	TotalQueryNs     int64 // Cumulative query execution time in nanoseconds
	Errors           int64 // Batch execution errors
}

// ReadBatcher batches multiple Range queries together for efficient execution.
// It follows the same pattern as CommandQueue for write batching.
type ReadBatcher struct {
	readPool    *pgxpool.Pool
	multiplexer *postgres.RangeQueryMultiplexer // Optional multiplexer for reduced connection overhead
	workers     []*ReadBatchWorker
	nextWorker  uint64

	maxBatchSize   int
	maxBatchWaitMs int

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	// Stats counters — accessed atomically
	batchesExecuted  atomic.Int64
	queriesProcessed atomic.Int64
	totalQueryNs     atomic.Int64
	errors           atomic.Int64
}

// ReadBatchWorker represents one independent worker with its own batch
type ReadBatchWorker struct {
	id      int
	batcher *ReadBatcher
	inputCh chan *QueuedRangeQuery
	batch   []*QueuedRangeQuery
	batchMu sync.Mutex
	ctx     context.Context
}

// NewReadBatcher creates a new ReadBatcher
func NewReadBatcher(readPool *pgxpool.Pool, maxBatchSize, maxBatchWaitMs, readWorkers int) *ReadBatcher {
	ctx, cancel := context.WithCancel(context.Background())

	// Use defaults if not specified
	if maxBatchSize <= 0 {
		maxBatchSize = defaultReadBatchSize
	}
	if maxBatchWaitMs <= 0 {
		maxBatchWaitMs = defaultReadBatchWaitMs
	}

	rb := &ReadBatcher{
		readPool:       readPool,
		maxBatchSize:   maxBatchSize,
		maxBatchWaitMs: maxBatchWaitMs,
		ctx:            ctx,
		cancel:         cancel,
		nextWorker:     0,
	}

	// Create independent workers
	numWorkers := getReadBatcherNumWorkers(readWorkers)
	rb.workers = make([]*ReadBatchWorker, numWorkers)

	logger.Info("ReadBatcher initialized",
		"workers", numWorkers,
		"maxBatchSize", rb.maxBatchSize,
		"maxBatchWaitMs", rb.maxBatchWaitMs)

	for i := 0; i < numWorkers; i++ {
		worker := &ReadBatchWorker{
			id:      i,
			batcher: rb,
			inputCh: make(chan *QueuedRangeQuery, rb.maxBatchSize),
			ctx:     ctx,
			batch:   make([]*QueuedRangeQuery, 0, rb.maxBatchSize),
		}
		rb.workers[i] = worker
	}

	// Start all workers
	for _, worker := range rb.workers {
		rb.wg.Add(1)
		go worker.run()
	}

	return rb
}

// Close shuts down the ReadBatcher
func (rb *ReadBatcher) Close() {
	rb.cancel()
	// Close all worker input channels
	for _, worker := range rb.workers {
		close(worker.inputCh)
	}
	// Wait for all workers to finish
	rb.wg.Wait()
}

// SetMultiplexer sets the range query multiplexer for reduced connection overhead.
// When set, queries are routed through the multiplexer's dedicated connections
// instead of acquiring connections from the pool for each batch.
func (rb *ReadBatcher) SetMultiplexer(m *postgres.RangeQueryMultiplexer) {
	rb.multiplexer = m
}

// Stats returns a snapshot of performance counters for the ReadBatcher.
func (rb *ReadBatcher) Stats() ReadBatcherStats {
	return ReadBatcherStats{
		BatchesExecuted:  rb.batchesExecuted.Load(),
		QueriesProcessed: rb.queriesProcessed.Load(),
		TotalQueryNs:     rb.totalQueryNs.Load(),
		Errors:           rb.errors.Load(),
	}
}

// Submit queues a Range query for batched execution and waits for the result.
// Returns (entries, count, hasMore, error).
func (rb *ReadBatcher) Submit(ctx context.Context, query RangeQuery) ([]backend.LatestEntry, int64, bool, error) {
	resultCh := make(chan RangeResult, 1)

	queuedQuery := &QueuedRangeQuery{
		Ctx:      ctx,
		Query:    query,
		ResultCh: resultCh,
	}

	// Round-robin to workers
	workerIdx := atomic.AddUint64(&rb.nextWorker, 1) % uint64(len(rb.workers))

	select {
	case rb.workers[workerIdx].inputCh <- queuedQuery:
		// Query queued successfully
	case <-ctx.Done():
		return nil, 0, false, ctx.Err()
	case <-rb.ctx.Done():
		return nil, 0, false, rb.ctx.Err()
	}

	// Wait for result
	select {
	case result := <-resultCh:
		return result.Entries, result.Count, result.HasMore, result.Error
	case <-ctx.Done():
		return nil, 0, false, ctx.Err()
	case <-rb.ctx.Done():
		return nil, 0, false, rb.ctx.Err()
	}
}

// SubmitDirect queues a Range query for batched execution and waits for the
// result, returning direct-latest rows when the multiplexer served the request
// from kv_latest in a single hop. Returns (directRows, entries, count, hasMore, error).
// When directRows is non-nil, the caller can build the response without an
// event-fetch second hop. When directRows is nil, entries carry the legacy
// metadata-only result and the caller must materialize values from kv_events.
func (rb *ReadBatcher) SubmitDirect(ctx context.Context, query RangeQuery) ([]postgres.DirectLatestRow, []backend.LatestEntry, int64, bool, error) {
	resultCh := make(chan RangeResult, 1)

	queuedQuery := &QueuedRangeQuery{
		Ctx:      ctx,
		Query:    query,
		ResultCh: resultCh,
	}

	// Round-robin to workers
	workerIdx := atomic.AddUint64(&rb.nextWorker, 1) % uint64(len(rb.workers))

	select {
	case rb.workers[workerIdx].inputCh <- queuedQuery:
	case <-ctx.Done():
		return nil, nil, 0, false, ctx.Err()
	case <-rb.ctx.Done():
		return nil, nil, 0, false, rb.ctx.Err()
	}

	select {
	case result := <-resultCh:
		return result.DirectRows, result.Entries, result.Count, result.HasMore, result.Error
	case <-ctx.Done():
		return nil, nil, 0, false, ctx.Err()
	case <-rb.ctx.Done():
		return nil, nil, 0, false, rb.ctx.Err()
	}
}

// run is the main loop for a ReadBatchWorker
func (w *ReadBatchWorker) run() {
	defer w.batcher.wg.Done()

	// Create timer for batch flushing
	flushInterval := time.Duration(w.batcher.maxBatchWaitMs) * time.Millisecond
	timer := time.NewTimer(flushInterval)
	defer timer.Stop()

	for {
		select {
		case <-w.ctx.Done():
			// Context cancelled, execute any pending batch
			w.batchMu.Lock()
			hasBatch := len(w.batch) > 0
			w.batchMu.Unlock()
			if hasBatch {
				w.executeBatch()
			}
			return

		case <-timer.C:
			// Timer expired, flush pending batch if any
			w.batchMu.Lock()
			hasBatch := len(w.batch) > 0
			w.batchMu.Unlock()

			if hasBatch {
				w.executeBatch()
			}

			// Reset timer for next batch
			timer.Reset(flushInterval)

		case query, ok := <-w.inputCh:
			if !ok {
				// Channel closed, execute any pending batch and exit
				w.batchMu.Lock()
				hasBatch := len(w.batch) > 0
				w.batchMu.Unlock()
				if hasBatch {
					w.executeBatch()
				}
				return
			}

			// Add to current batch
			w.batchMu.Lock()
			w.batch = append(w.batch, query)
			shouldExecute := len(w.batch) >= w.batcher.maxBatchSize
			w.batchMu.Unlock()

			if shouldExecute {
				w.executeBatch()
				// Reset timer after executing batch
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
				timer.Reset(flushInterval)
			}
		}
	}
}

// executeBatch executes the current batch of queries
func (w *ReadBatchWorker) executeBatch() {
	w.batchMu.Lock()
	batchToExecute := w.batch
	// Create new batch for next queries
	w.batch = make([]*QueuedRangeQuery, 0, w.batcher.maxBatchSize)
	w.batchMu.Unlock()

	if len(batchToExecute) == 0 {
		return
	}

	start := time.Now()
	w.batcher.batchesExecuted.Add(1)
	w.batcher.queriesProcessed.Add(int64(len(batchToExecute)))

	// Use multiplexer if available - routes queries through dedicated connections
	// with better connection pooling and statement cache hit rates
	if w.batcher.multiplexer != nil {
		w.executeBatchViaMultiplexer(batchToExecute)
		w.batcher.totalQueryNs.Add(time.Since(start).Nanoseconds())
		return
	}

	// Fallback: acquire connection from pool for this batch
	w.executeBatchDirect(batchToExecute)
	w.batcher.totalQueryNs.Add(time.Since(start).Nanoseconds())
}

// executeBatchViaMultiplexer routes queries through the multiplexer's dedicated connections.
// This avoids per-batch connection acquisition overhead and improves statement cache hits.
func (w *ReadBatchWorker) executeBatchViaMultiplexer(batchToExecute []*QueuedRangeQuery) {
	// Create result channels for collecting multiplexer responses
	type pendingQuery struct {
		query    *QueuedRangeQuery
		resultCh chan postgres.RangeResponse
	}
	pending := make([]pendingQuery, len(batchToExecute))

	// Submit all queries to the multiplexer
	for i, q := range batchToExecute {
		resultCh := make(chan postgres.RangeResponse, 1)
		pending[i] = pendingQuery{
			query:    q,
			resultCh: resultCh,
		}

		w.batcher.multiplexer.Submit(&postgres.RangeRequest{
			StartKey:          q.Query.StartKey,
			EndKey:            q.Query.EndKey,
			Limit:             q.Query.Limit,
			MinModRevision:    q.Query.MinModRevision,
			MaxModRevision:    q.Query.MaxModRevision,
			MinCreateRevision: q.Query.MinCreateRevision,
			MaxCreateRevision: q.Query.MaxCreateRevision,
			SortTarget:        q.Query.SortTarget,
			SortOrder:         q.Query.SortOrder,
			CountOnly:         q.Query.CountOnly,
			Ctx:               q.Ctx,
			ResultCh:          resultCh,
		})
	}

	// Collect results and forward to original callers
	for _, p := range pending {
		select {
		case resp := <-p.resultCh:
			p.query.ResultCh <- RangeResult{
				Entries:    resp.Entries,
				DirectRows: resp.DirectRows,
				Count:      resp.Count,
				HasMore:    resp.HasMore,
				Error:      resp.Error,
			}
		case <-p.query.Ctx.Done():
			p.query.ResultCh <- RangeResult{Error: p.query.Ctx.Err()}
		case <-w.ctx.Done():
			p.query.ResultCh <- RangeResult{Error: w.ctx.Err()}
		}
	}
}

// executeBatchDirect executes queries by acquiring a connection from the pool.
// This is the fallback path when no multiplexer is configured.
// NOTE: This simplified path only supports basic queries (no revision filters, sorting defaults to key ASC).
// For full options support, use the multiplexer path.
func (w *ReadBatchWorker) executeBatchDirect(batchToExecute []*QueuedRangeQuery) {
	// Check if pool is available (nil pool used in unit tests)
	if w.batcher.readPool == nil {
		for _, q := range batchToExecute {
			q.ResultCh <- RangeResult{Error: context.Canceled}
		}
		return
	}

	// Get ONE connection for the entire batch
	conn, err := w.batcher.readPool.Acquire(w.ctx)
	if err != nil {
		w.batcher.errors.Add(1)
		// Send error to all callers
		for _, q := range batchToExecute {
			q.ResultCh <- RangeResult{Error: err}
		}
		return
	}
	defer conn.Release()

	// Queue all queries into pgx.Batch
	batch := &pgx.Batch{}
	for _, q := range batchToExecute {
		// Determine fetch limit (limit + 1 to detect hasMore)
		fetchLimit := q.Query.Limit
		if q.Query.Limit > 0 {
			fetchLimit = q.Query.Limit + 1
		}

		maxRev := q.Query.MaxModRevision

		if len(q.Query.EndKey) == 0 {
			// Unbounded range (WithFromKey)
			if maxRev > 0 {
				if fetchLimit > 0 {
					batch.Queue(`
						SELECT key, event_id, revision FROM kv_latest
						WHERE key >= $1 AND event_type = 0 AND revision <= $2
						ORDER BY key LIMIT $3
					`, q.Query.StartKey, maxRev, fetchLimit)
				} else {
					batch.Queue(`
						SELECT key, event_id, revision FROM kv_latest
						WHERE key >= $1 AND event_type = 0 AND revision <= $2
						ORDER BY key
					`, q.Query.StartKey, maxRev)
				}
			} else {
				if fetchLimit > 0 {
					batch.Queue(`
						SELECT key, event_id, revision FROM kv_latest
						WHERE key >= $1 AND event_type = 0
						ORDER BY key LIMIT $2
					`, q.Query.StartKey, fetchLimit)
				} else {
					batch.Queue(`
						SELECT key, event_id, revision FROM kv_latest
						WHERE key >= $1 AND event_type = 0
						ORDER BY key
					`, q.Query.StartKey)
				}
			}
		} else if maxRev > 0 {
			if fetchLimit > 0 {
				batch.Queue(`
					SELECT key, event_id, revision FROM kv_latest
					WHERE key >= $1 AND key < $2 AND event_type = 0 AND revision <= $3
					ORDER BY key LIMIT $4
				`, q.Query.StartKey, q.Query.EndKey, maxRev, fetchLimit)
			} else {
				batch.Queue(`
					SELECT key, event_id, revision FROM kv_latest
					WHERE key >= $1 AND key < $2 AND event_type = 0 AND revision <= $3
					ORDER BY key
				`, q.Query.StartKey, q.Query.EndKey, maxRev)
			}
		} else if fetchLimit > 0 {
			batch.Queue(`
				SELECT key, event_id, revision FROM kv_latest
				WHERE key >= $1 AND key < $2 AND event_type = 0
				ORDER BY key LIMIT $3
			`, q.Query.StartKey, q.Query.EndKey, fetchLimit)
		} else {
			batch.Queue(`
				SELECT key, event_id, revision FROM kv_latest
				WHERE key >= $1 AND key < $2 AND event_type = 0
				ORDER BY key
			`, q.Query.StartKey, q.Query.EndKey)
		}
	}

	// Single round-trip to PostgreSQL
	results := conn.Conn().SendBatch(w.ctx, batch)
	defer results.Close()

	// Distribute results to callers
	for _, q := range batchToExecute {
		rows, err := results.Query()
		if err != nil {
			w.batcher.errors.Add(1)
			q.ResultCh <- RangeResult{Error: err}
			continue
		}

		entries, err := scanLatestEntries(rows)
		rows.Close()

		// Determine hasMore and trim results
		hasMore := false
		if q.Query.Limit > 0 && int64(len(entries)) > q.Query.Limit {
			hasMore = true
			entries = entries[:q.Query.Limit]
		}

		// When paginating, get the total count of matching keys.
		// The etcd API contract requires RangeResponse.Count to be the total number
		// of keys matching the range, not just the page size.
		totalCount := int64(len(entries))
		if hasMore && err == nil {
			var count int64
			var countErr error
			maxRev := q.Query.MaxModRevision
			if len(q.Query.EndKey) == 0 {
				if maxRev > 0 {
					countErr = conn.Conn().QueryRow(w.ctx,
						`SELECT COUNT(*) FROM kv_latest WHERE key >= $1 AND event_type = 0 AND revision <= $2`,
						q.Query.StartKey, maxRev).Scan(&count)
				} else {
					countErr = conn.Conn().QueryRow(w.ctx,
						`SELECT COUNT(*) FROM kv_latest WHERE key >= $1 AND event_type = 0`,
						q.Query.StartKey).Scan(&count)
				}
			} else {
				if maxRev > 0 {
					countErr = conn.Conn().QueryRow(w.ctx,
						`SELECT COUNT(*) FROM kv_latest WHERE key >= $1 AND key < $2 AND event_type = 0 AND revision <= $3`,
						q.Query.StartKey, q.Query.EndKey, maxRev).Scan(&count)
				} else {
					countErr = conn.Conn().QueryRow(w.ctx,
						`SELECT COUNT(*) FROM kv_latest WHERE key >= $1 AND key < $2 AND event_type = 0`,
						q.Query.StartKey, q.Query.EndKey).Scan(&count)
				}
			}
			if countErr == nil {
				totalCount = count
			}
			// On count error, fall back to page count — better than failing the request
		}

		q.ResultCh <- RangeResult{
			Entries: entries,
			Count:   totalCount,
			HasMore: hasMore,
			Error:   err,
		}
	}
}

// scanLatestEntries scans rows into a slice of LatestEntry
func scanLatestEntries(rows pgx.Rows) ([]backend.LatestEntry, error) {
	entries := make([]backend.LatestEntry, 0, scanLatestEntriesInitialCapacity)
	for rows.Next() {
		var entry backend.LatestEntry
		if err := rows.Scan(&entry.Key, &entry.EventID, &entry.Revision); err != nil {
			return nil, err
		}
		entries = append(entries, entry)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return entries, nil
}
