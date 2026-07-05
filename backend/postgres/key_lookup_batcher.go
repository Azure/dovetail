// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Azure/dovetail/backend"
)

// KeyLookupBatcherConfig configures the KeyLookupBatcher.
type KeyLookupBatcherConfig struct {
	NumWorkers      int           // Number of dedicated connection workers (default: 32)
	MaxBatchSize    int           // Max keys per batch before flush (default: 500)
	MaxBatchWait    time.Duration // Max time to wait before flush (default: 2ms)
	InputBufferSize int           // Input channel buffer size per worker (default: 10000)
}

// DefaultKeyLookupBatcherConfig returns sensible defaults.
func DefaultKeyLookupBatcherConfig() KeyLookupBatcherConfig {
	return KeyLookupBatcherConfig{
		NumWorkers:      32,
		MaxBatchSize:    1000,
		MaxBatchWait:    2 * time.Millisecond,
		InputBufferSize: 10000,
	}
}

// KeyLookupBatcherStats holds performance counters for the KeyLookupBatcher.
type KeyLookupBatcherStats struct {
	BatchesExecuted int64 // Total batches executed across all workers
	KeysProcessed   int64 // Total keys submitted to batch queries
	RequestsCulled  int64 // Requests skipped due to cancelled context
	Errors          int64 // Batch query errors (connection or scan failures)
	DrainFlushes    int64 // Flushes triggered by drain completion (channel empty)
	TimerFlushes    int64 // Flushes triggered by safety-net timer
	SizeFlushes     int64 // Flushes triggered by maxBatchSize ceiling
	TotalQueryNs    int64 // Cumulative query execution time in nanoseconds
}

// keyLookupBatcherMetrics tracks performance metrics for the batcher.
// All fields use atomic operations for thread-safe access.
type keyLookupBatcherMetrics struct {
	batchesExecuted atomic.Int64
	keysProcessed   atomic.Int64
	requestsCulled  atomic.Int64
	errors          atomic.Int64
	drainFlushes    atomic.Int64
	timerFlushes    atomic.Int64
	sizeFlushes     atomic.Int64
	totalQueryNs    atomic.Int64
}

// KeyLookupRequest represents a single-key lookup request.
type KeyLookupRequest struct {
	Key      []byte
	Ctx      context.Context
	ResultCh chan KeyLookupResponse
}

// KeyLookupResponse holds the result of a single-key lookup.
type KeyLookupResponse struct {
	Event *backend.Event
	Found bool
	Error error
}

// KeyLookupBatcher batches multiple single-key lookups into efficient bulk queries.
// Instead of one connection per lookup, it batches keys into `WHERE key = ANY($1)` queries.
//
// Uses a "drain-then-flush" (smart batching) pattern inspired by the LMAX Disruptor
// and gRPC-Go's loopyWriter:
//  1. Blocks waiting for the first request (zero CPU when idle)
//  2. Drains all immediately available requests from the channel (non-blocking)
//  3. Flushes the batch immediately when the channel is empty
//
// A safety-net timer ensures batches flush even if requests trickle in at exactly
// the rate that prevents the drain loop from completing.
type KeyLookupBatcher struct {
	pool         *pgxpool.Pool
	workers      []*keyLookupWorker
	nextWorker   uint64
	numWorkers   int
	maxBatchSize int
	maxBatchWait time.Duration
	metrics      keyLookupBatcherMetrics

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// keyLookupGoSchedThreshold is the batch size below which the drain loop yields
// the CPU once via runtime.Gosched() before flushing. This gives in-flight Submit()
// calls a chance to enqueue their requests, improving batch sizes under moderate load.
const keyLookupGoSchedThreshold = 8

// keyLookupWorker processes batched key lookups on a dedicated connection.
// Worker-local slices and maps are allocated once and reused across batches
// to eliminate per-batch GC pressure.
type keyLookupWorker struct {
	id           int
	batcher      *KeyLookupBatcher
	inputCh      chan *KeyLookupRequest
	batch        []*KeyLookupRequest
	conn         *pgxpool.Conn
	ctx          context.Context
	maxBatchSize int
	maxBatchWait time.Duration

	// Reusable scratch space — allocated once per worker, cleared between batches.
	// Safe because each worker is single-threaded.
	activeRequests []*KeyLookupRequest
	keys           [][]byte
	keyToRequests  map[string][]*KeyLookupRequest
	results        map[string]*backend.Event
}

// NewKeyLookupBatcher creates a new batcher with the given configuration.
func NewKeyLookupBatcher(pool *pgxpool.Pool, config KeyLookupBatcherConfig) *KeyLookupBatcher {
	defaults := DefaultKeyLookupBatcherConfig()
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

	b := &KeyLookupBatcher{
		pool:         pool,
		numWorkers:   config.NumWorkers,
		maxBatchSize: config.MaxBatchSize,
		maxBatchWait: config.MaxBatchWait,
		ctx:          ctx,
		cancel:       cancel,
	}

	// Create workers with pre-allocated scratch space
	b.workers = make([]*keyLookupWorker, config.NumWorkers)
	for i := 0; i < config.NumWorkers; i++ {
		worker := &keyLookupWorker{
			id:             i,
			batcher:        b,
			inputCh:        make(chan *KeyLookupRequest, config.InputBufferSize),
			batch:          make([]*KeyLookupRequest, 0, config.MaxBatchSize),
			ctx:            ctx,
			maxBatchSize:   config.MaxBatchSize,
			maxBatchWait:   config.MaxBatchWait,
			activeRequests: make([]*KeyLookupRequest, 0, config.MaxBatchSize),
			keys:           make([][]byte, 0, config.MaxBatchSize),
			keyToRequests:  make(map[string][]*KeyLookupRequest, config.MaxBatchSize),
			results:        make(map[string]*backend.Event, config.MaxBatchSize),
		}
		b.workers[i] = worker
	}

	// Start workers
	for _, worker := range b.workers {
		b.wg.Add(1)
		go worker.run()
	}

	return b
}

// Stats returns a snapshot of performance counters.
func (b *KeyLookupBatcher) Stats() KeyLookupBatcherStats {
	return KeyLookupBatcherStats{
		BatchesExecuted: b.metrics.batchesExecuted.Load(),
		KeysProcessed:   b.metrics.keysProcessed.Load(),
		RequestsCulled:  b.metrics.requestsCulled.Load(),
		Errors:          b.metrics.errors.Load(),
		DrainFlushes:    b.metrics.drainFlushes.Load(),
		TimerFlushes:    b.metrics.timerFlushes.Load(),
		SizeFlushes:     b.metrics.sizeFlushes.Load(),
		TotalQueryNs:    b.metrics.totalQueryNs.Load(),
	}
}

// Submit queues a key lookup request for batched execution.
// Returns immediately; result will be sent to req.ResultCh.
func (b *KeyLookupBatcher) Submit(req *KeyLookupRequest) {
	// Check for context cancellation before queuing
	select {
	case <-req.Ctx.Done():
		req.ResultCh <- KeyLookupResponse{Error: req.Ctx.Err()}
		return
	case <-b.ctx.Done():
		req.ResultCh <- KeyLookupResponse{Error: b.ctx.Err()}
		return
	default:
	}

	// Round-robin to workers
	workerIdx := atomic.AddUint64(&b.nextWorker, 1) % uint64(b.numWorkers)

	select {
	case b.workers[workerIdx].inputCh <- req:
		// Queued successfully
	case <-req.Ctx.Done():
		req.ResultCh <- KeyLookupResponse{Error: req.Ctx.Err()}
	case <-b.ctx.Done():
		req.ResultCh <- KeyLookupResponse{Error: b.ctx.Err()}
	}
}

// Lookup performs a batched single-key lookup and waits for the result.
// This is a convenience method that creates the request and waits for response.
func (b *KeyLookupBatcher) Lookup(ctx context.Context, key []byte) (*backend.Event, bool, error) {
	resultCh := make(chan KeyLookupResponse, 1)
	req := &KeyLookupRequest{
		Key:      key,
		Ctx:      ctx,
		ResultCh: resultCh,
	}

	b.Submit(req)

	select {
	case resp := <-resultCh:
		return resp.Event, resp.Found, resp.Error
	case <-ctx.Done():
		return nil, false, ctx.Err()
	}
}

// Close shuts down the batcher and releases all resources.
func (b *KeyLookupBatcher) Close() {
	b.cancel()
	// Close all worker input channels
	for _, worker := range b.workers {
		close(worker.inputCh)
	}
	// Wait for workers to finish
	b.wg.Wait()
}

// run is the main loop for a keyLookupWorker.
//
// Uses a "drain-then-flush" (smart batching) pattern inspired by the LMAX Disruptor
// and gRPC-Go's loopyWriter, matching the Executor.run() pattern in command.go.
// Instead of accumulating requests on a fixed timer, the worker:
//  1. Blocks waiting for the first request (zero CPU when idle)
//  2. Drains all immediately available requests from the channel (non-blocking)
//  3. Flushes the batch immediately when the channel is empty
//
// This achieves near-zero added latency under low load (single request flushes
// immediately) and automatic large batches under high load (requests accumulate
// in the channel while the previous batch executes).
func (w *keyLookupWorker) run() {
	defer w.batcher.wg.Done()

	// Acquire a dedicated connection for this worker
	conn, err := w.batcher.pool.Acquire(w.ctx)
	if err != nil {
		// Drain any incoming requests with errors
		for req := range w.inputCh {
			req.ResultCh <- KeyLookupResponse{Error: err}
		}
		return
	}
	w.conn = conn
	defer w.conn.Release()

	// Safety-net timer — prevents theoretical infinite accumulation if requests
	// arrive at exactly the rate that the drain loop always finds one more.
	// This is a backstop, not the primary flush mechanism.
	safetyTimer := time.NewTimer(w.maxBatchWait)
	defer safetyTimer.Stop()

	for {
		// Phase 1: Block waiting for the first request (or shutdown/safety timer).
		// When idle, the worker consumes zero CPU here.
		select {
		case <-w.ctx.Done():
			if len(w.batch) > 0 {
				w.executeBatch()
			}
			return

		case <-safetyTimer.C:
			// Safety-net timer fired — flush any accumulated requests.
			if len(w.batch) > 0 {
				w.executeBatch()
				w.batcher.metrics.timerFlushes.Add(1)
			}
			safetyTimer.Reset(w.maxBatchWait)
			continue

		case req, ok := <-w.inputCh:
			if !ok {
				if len(w.batch) > 0 {
					w.executeBatch()
				}
				return
			}

			// Check if request context is already cancelled
			select {
			case <-req.Ctx.Done():
				req.ResultCh <- KeyLookupResponse{Error: req.Ctx.Err()}
				w.batcher.metrics.requestsCulled.Add(1)
				continue
			default:
			}

			// Add the first request to the batch.
			w.batch = append(w.batch, req)

			// Check if batch is already full.
			if len(w.batch) >= w.maxBatchSize {
				w.executeBatch()
				w.batcher.metrics.sizeFlushes.Add(1)
				resetKeyLookupTimer(safetyTimer, w.maxBatchWait)
				continue
			}
		}

		// Phase 2: Non-blocking drain — pull all immediately available requests.
		// When the worker was busy executing the previous batch, requests accumulated
		// in inputCh. Drain them all into the current batch before flushing.
		goSchedDone := false
	draining:
		for {
			// Check batch size ceiling before each drain iteration.
			if len(w.batch) >= w.maxBatchSize {
				w.executeBatch()
				w.batcher.metrics.sizeFlushes.Add(1)
				resetKeyLookupTimer(safetyTimer, w.maxBatchWait)
				break draining
			}

			select {
			case req, ok := <-w.inputCh:
				if !ok {
					// Channel closed mid-drain — flush what we have and shut down.
					if len(w.batch) > 0 {
						w.executeBatch()
					}
					return
				}

				// Check if request context is already cancelled
				select {
				case <-req.Ctx.Done():
					req.ResultCh <- KeyLookupResponse{Error: req.Ctx.Err()}
					w.batcher.metrics.requestsCulled.Add(1)
					continue draining
				default:
				}

				w.batch = append(w.batch, req)

			default:
				// Channel empty — drain complete.
				// Gosched hint (gRPC-Go technique): if the batch is small, yield
				// the CPU once to let in-flight Submit() goroutines complete their
				// channel sends. Re-check the channel after yielding.
				if len(w.batch) < keyLookupGoSchedThreshold && !goSchedDone {
					goSchedDone = true
					runtime.Gosched()
					continue draining
				}
				break draining
			}
		}

		// Flush whatever the drain loop accumulated.
		if len(w.batch) > 0 {
			w.executeBatch()
			w.batcher.metrics.drainFlushes.Add(1)
		}

		// Reset safety timer after each flush cycle.
		resetKeyLookupTimer(safetyTimer, w.maxBatchWait)
	}
}

// resetKeyLookupTimer stops and resets a timer, draining the channel if needed.
func resetKeyLookupTimer(t *time.Timer, d time.Duration) {
	if !t.Stop() {
		select {
		case <-t.C:
		default:
		}
	}
	t.Reset(d)
}

// executeBatch executes all pending key lookups in a single query.
// Reuses worker-local slices and maps to avoid per-batch allocations.
func (w *keyLookupWorker) executeBatch() {
	if len(w.batch) == 0 {
		return
	}

	// Swap out batch for processing, reuse slice
	requests := w.batch
	w.batch = w.batch[len(w.batch):]   // reset to zero-length, keeping underlying array
	if cap(w.batch) < w.maxBatchSize { // safety: grow back if somehow shrunk
		w.batch = make([]*KeyLookupRequest, 0, w.maxBatchSize)
	}

	// Reuse worker-local scratch space
	w.activeRequests = w.activeRequests[:0]
	w.keys = w.keys[:0]
	clear(w.keyToRequests)

	// Filter out already-cancelled requests and build key list
	for _, req := range requests {
		select {
		case <-req.Ctx.Done():
			req.ResultCh <- KeyLookupResponse{Error: req.Ctx.Err()}
			w.batcher.metrics.requestsCulled.Add(1)
		default:
			w.activeRequests = append(w.activeRequests, req)
			keyStr := string(req.Key)
			w.keys = append(w.keys, req.Key)
			w.keyToRequests[keyStr] = append(w.keyToRequests[keyStr], req)
		}
	}

	// Clear request references to allow GC
	for i := range requests {
		requests[i] = nil
	}

	if len(w.activeRequests) == 0 {
		return
	}

	w.batcher.metrics.keysProcessed.Add(int64(len(w.keys)))

	// Execute single batch query by joining kv_latest metadata to kv_events values.
	// kv_latest is metadata-only, so value bytes always come from kv_events.
	queryStart := time.Now()
	rows, err := w.conn.Query(w.ctx, `
		SELECT e.event_id, e.revision, e.key, e.value, e.event_type,
		       COALESCE(e.lease_id, 0), e.create_revision, e.mod_revision, e.version, COALESCE(e.prev_event_id, 0)
		FROM kv_latest l
		JOIN kv_events e ON l.event_id = e.event_id
		WHERE l.key = ANY($1::bytea[])
	`, w.keys)
	w.batcher.metrics.totalQueryNs.Add(time.Since(queryStart).Nanoseconds())

	if err != nil {
		w.batcher.metrics.errors.Add(1)
		// Send error to all active requests
		for _, req := range w.activeRequests {
			req.ResultCh <- KeyLookupResponse{Error: err}
		}
		if isConnectionError(err) {
			w.reconnect()
		}
		w.batcher.metrics.batchesExecuted.Add(1)
		return
	}

	// Build map of results keyed by key string (reuse worker-local map)
	clear(w.results)
	var scanErr error

	for rows.Next() {
		event := &backend.Event{}
		if err := rows.Scan(&event.EventID, &event.Revision, &event.Key, &event.Value,
			&event.EventType, &event.LeaseID, &event.CreateRevision, &event.ModRevision,
			&event.Version, &event.PrevEventID); err != nil {
			scanErr = err
			break
		}
		// Only include non-tombstones
		if event.EventType != EventTypeDelete {
			w.results[string(event.Key)] = event
		}
	}
	rows.Close()

	if scanErr != nil {
		w.batcher.metrics.errors.Add(1)
		// Send error to all active requests
		for _, req := range w.activeRequests {
			req.ResultCh <- KeyLookupResponse{Error: scanErr}
		}
		if isConnectionError(scanErr) {
			w.reconnect()
		}
		w.batcher.metrics.batchesExecuted.Add(1)
		return
	}

	if err := rows.Err(); err != nil {
		w.batcher.metrics.errors.Add(1)
		for _, req := range w.activeRequests {
			req.ResultCh <- KeyLookupResponse{Error: err}
		}
		if isConnectionError(err) {
			w.reconnect()
		}
		w.batcher.metrics.batchesExecuted.Add(1)
		return
	}

	// Distribute results to callers
	for keyStr, reqs := range w.keyToRequests {
		event, found := w.results[keyStr]
		for _, req := range reqs {
			// Check context before sending result
			select {
			case <-req.Ctx.Done():
				req.ResultCh <- KeyLookupResponse{Error: req.Ctx.Err()}
			default:
				req.ResultCh <- KeyLookupResponse{Event: event, Found: found}
			}
		}
	}

	w.batcher.metrics.batchesExecuted.Add(1)

	// Clear map value slices to release request references for GC.
	// We keep the map itself (cleared at the top of next executeBatch),
	// but the slice values holding *KeyLookupRequest pointers must be
	// nilled to avoid pinning completed requests in memory.
	for k := range w.keyToRequests {
		w.keyToRequests[k] = nil
	}
}

// reconnect releases the current connection and acquires a new one.
func (w *keyLookupWorker) reconnect() bool {
	if w.conn != nil {
		w.conn.Release()
		w.conn = nil
	}

	conn, err := w.batcher.pool.Acquire(w.ctx)
	if err != nil {
		return false
	}
	w.conn = conn
	return true
}
