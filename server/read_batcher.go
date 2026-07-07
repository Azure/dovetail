// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/backend/postgres"
	"github.com/Azure/dovetail/pkg/logger"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Default read batch configuration (used when Options doesn't specify values)
const (
	defaultReadBatchSize   = 500 // Queries per batch (increased for higher throughput)
	defaultReadBatchWaitMs = 5   // Max ms to wait before flush

	// defaultReadWorkers is the number of read batcher workers when DOVETAIL_READ_WORKERS
	// is not set. Set to 1 to serialize reads for debugging.
	defaultReadWorkers = 4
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
	DirectRows []postgres.DirectLatestRow // full serving rows from kv_latest (single hop)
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

// SubmitDirect queues a Range query for batched execution and waits for the
// result, returning full serving rows directly from kv_latest (single hop, no
// second fetch from kv_events). Returns (directRows, count, hasMore, error).
func (rb *ReadBatcher) SubmitDirect(ctx context.Context, query RangeQuery) ([]postgres.DirectLatestRow, int64, bool, error) {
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
		return nil, 0, false, ctx.Err()
	case <-rb.ctx.Done():
		return nil, 0, false, rb.ctx.Err()
	}

	select {
	case result := <-resultCh:
		return result.DirectRows, result.Count, result.HasMore, result.Error
	case <-ctx.Done():
		return nil, 0, false, ctx.Err()
	case <-rb.ctx.Done():
		return nil, 0, false, rb.ctx.Err()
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

	// Range queries are always served through the multiplexer's dedicated
	// connections. The multiplexer is wired at startup for the postgres backend.
	if w.batcher.multiplexer == nil {
		for _, q := range batchToExecute {
			q.ResultCh <- RangeResult{Error: errors.New("read batcher: range multiplexer not configured")}
		}
		return
	}
	w.executeBatchViaMultiplexer(batchToExecute)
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
