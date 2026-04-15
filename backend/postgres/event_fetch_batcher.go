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

// EventFetchBatcherConfig configures the EventFetchBatcher.
type EventFetchBatcherConfig struct {
	NumWorkers      int           // Number of dedicated connection workers (default: 8)
	MaxBatchSize    int           // Max event IDs per batch before flush (default: 2000)
	MaxBatchWait    time.Duration // Max time to wait before flush (default: 2ms)
	InputBufferSize int           // Input channel buffer size per worker (default: 10000)
}

// DefaultEventFetchBatcherConfig returns sensible defaults.
func DefaultEventFetchBatcherConfig() EventFetchBatcherConfig {
	return EventFetchBatcherConfig{
		NumWorkers:      8,
		MaxBatchSize:    2000,
		MaxBatchWait:    2 * time.Millisecond,
		InputBufferSize: 10000,
	}
}

// EventFetchBatcherStats holds performance counters for the EventFetchBatcher.
type EventFetchBatcherStats struct {
	BatchesExecuted   int64 // Total batches executed across all workers
	EventIDsProcessed int64 // Total event IDs submitted to batch queries
	RequestsCulled    int64 // Requests skipped due to cancelled context
	Errors            int64 // Batch query errors (connection or scan failures)
	DrainFlushes      int64 // Flushes triggered by drain completion (channel empty)
	TimerFlushes      int64 // Flushes triggered by safety-net timer
	SizeFlushes       int64 // Flushes triggered by maxBatchSize ceiling
	TotalQueryNs      int64 // Cumulative query execution time in nanoseconds
}

// eventFetchBatcherMetrics tracks performance metrics for the batcher.
// All fields use atomic operations for thread-safe access.
type eventFetchBatcherMetrics struct {
	batchesExecuted   atomic.Int64
	eventIDsProcessed atomic.Int64
	requestsCulled    atomic.Int64
	errors            atomic.Int64
	drainFlushes      atomic.Int64
	timerFlushes      atomic.Int64
	sizeFlushes       atomic.Int64
	totalQueryNs      atomic.Int64
}

// EventFetchRequest represents a multi-ID event fetch request.
// Each request contains multiple event IDs (from a single Range RPC).
type EventFetchRequest struct {
	EventIDs []int64
	Ctx      context.Context
	ResultCh chan EventFetchResponse
}

// EventFetchResponse holds the result of a multi-ID event fetch.
type EventFetchResponse struct {
	Events map[int64]*backend.Event
	Error  error
}

// EventFetchBatcher batches multiple event-by-ID lookups into efficient bulk queries.
// Instead of one connection per Range RPC, it batches event IDs into
// `WHERE event_id = ANY($1::bigint[])` queries.
//
// Uses a "drain-then-flush" (smart batching) pattern inspired by the LMAX Disruptor
// and gRPC-Go's loopyWriter:
//  1. Blocks waiting for the first request (zero CPU when idle)
//  2. Drains all immediately available requests from the channel (non-blocking)
//  3. Flushes the batch immediately when the channel is empty
//
// A safety-net timer ensures batches flush even if requests trickle in at exactly
// the rate that prevents the drain loop from completing.
type EventFetchBatcher struct {
	pool         *pgxpool.Pool
	workers      []*eventFetchWorker
	nextWorker   uint64
	numWorkers   int
	maxBatchSize int
	maxBatchWait time.Duration
	metrics      eventFetchBatcherMetrics

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// eventFetchGoSchedThreshold is the total event ID count below which the drain
// loop yields the CPU once via runtime.Gosched() before flushing. This gives
// in-flight Submit() calls a chance to enqueue their requests, improving batch
// sizes under moderate load.
const eventFetchGoSchedThreshold = 16

// eventFetchWorker processes batched event fetch requests on a dedicated connection.
// Worker-local slices and maps are allocated once and reused across batches
// to eliminate per-batch GC pressure.
type eventFetchWorker struct {
	id           int
	batcher      *EventFetchBatcher
	inputCh      chan *EventFetchRequest
	batch        []*EventFetchRequest
	conn         *pgxpool.Conn
	ctx          context.Context
	maxBatchSize int
	maxBatchWait time.Duration

	// Reusable scratch space — allocated once per worker, cleared between batches.
	// Safe because each worker is single-threaded.
	activeRequests []*EventFetchRequest
	allEventIDs    []int64
}

// NewEventFetchBatcher creates a new batcher with the given configuration.
func NewEventFetchBatcher(pool *pgxpool.Pool, config EventFetchBatcherConfig) *EventFetchBatcher {
	defaults := DefaultEventFetchBatcherConfig()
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

	b := &EventFetchBatcher{
		pool:         pool,
		numWorkers:   config.NumWorkers,
		maxBatchSize: config.MaxBatchSize,
		maxBatchWait: config.MaxBatchWait,
		ctx:          ctx,
		cancel:       cancel,
	}

	// Create workers with pre-allocated scratch space
	b.workers = make([]*eventFetchWorker, config.NumWorkers)
	for i := 0; i < config.NumWorkers; i++ {
		worker := &eventFetchWorker{
			id:             i,
			batcher:        b,
			inputCh:        make(chan *EventFetchRequest, config.InputBufferSize),
			batch:          make([]*EventFetchRequest, 0, 64),
			ctx:            ctx,
			maxBatchSize:   config.MaxBatchSize,
			maxBatchWait:   config.MaxBatchWait,
			activeRequests: make([]*EventFetchRequest, 0, 64),
			allEventIDs:    make([]int64, 0, config.MaxBatchSize),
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
func (b *EventFetchBatcher) Stats() EventFetchBatcherStats {
	return EventFetchBatcherStats{
		BatchesExecuted:   b.metrics.batchesExecuted.Load(),
		EventIDsProcessed: b.metrics.eventIDsProcessed.Load(),
		RequestsCulled:    b.metrics.requestsCulled.Load(),
		Errors:            b.metrics.errors.Load(),
		DrainFlushes:      b.metrics.drainFlushes.Load(),
		TimerFlushes:      b.metrics.timerFlushes.Load(),
		SizeFlushes:       b.metrics.sizeFlushes.Load(),
		TotalQueryNs:      b.metrics.totalQueryNs.Load(),
	}
}

// Submit queues an event fetch request for batched execution.
// Returns immediately; result will be sent to req.ResultCh.
func (b *EventFetchBatcher) Submit(req *EventFetchRequest) {
	// Check for context cancellation before queuing
	select {
	case <-req.Ctx.Done():
		req.ResultCh <- EventFetchResponse{Error: req.Ctx.Err()}
		return
	case <-b.ctx.Done():
		req.ResultCh <- EventFetchResponse{Error: b.ctx.Err()}
		return
	default:
	}

	// Round-robin to workers
	workerIdx := atomic.AddUint64(&b.nextWorker, 1) % uint64(b.numWorkers)

	select {
	case b.workers[workerIdx].inputCh <- req:
		// Queued successfully
	case <-req.Ctx.Done():
		req.ResultCh <- EventFetchResponse{Error: req.Ctx.Err()}
	case <-b.ctx.Done():
		req.ResultCh <- EventFetchResponse{Error: b.ctx.Err()}
	}
}

// Lookup performs a batched event fetch and waits for the result.
// This is a convenience method that creates the request and waits for response.
func (b *EventFetchBatcher) Lookup(ctx context.Context, eventIDs []int64) (map[int64]*backend.Event, error) {
	resultCh := make(chan EventFetchResponse, 1)
	req := &EventFetchRequest{
		EventIDs: eventIDs,
		Ctx:      ctx,
		ResultCh: resultCh,
	}

	b.Submit(req)

	select {
	case resp := <-resultCh:
		return resp.Events, resp.Error
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// Close shuts down the batcher and releases all resources.
func (b *EventFetchBatcher) Close() {
	b.cancel()
	// Close all worker input channels
	for _, worker := range b.workers {
		close(worker.inputCh)
	}
	// Wait for workers to finish
	b.wg.Wait()
}

// totalEventIDs returns the total number of event IDs across all requests in the batch.
func (w *eventFetchWorker) totalEventIDs() int {
	total := 0
	for _, req := range w.batch {
		total += len(req.EventIDs)
	}
	return total
}

// run is the main loop for an eventFetchWorker.
//
// Uses a "drain-then-flush" (smart batching) pattern inspired by the LMAX Disruptor
// and gRPC-Go's loopyWriter, matching the KeyLookupBatcher.run() pattern.
// Instead of accumulating requests on a fixed timer, the worker:
//  1. Blocks waiting for the first request (zero CPU when idle)
//  2. Drains all immediately available requests from the channel (non-blocking)
//  3. Flushes the batch immediately when the channel is empty
//
// This achieves near-zero added latency under low load (single request flushes
// immediately) and automatic large batches under high load (requests accumulate
// in the channel while the previous batch executes).
func (w *eventFetchWorker) run() {
	defer w.batcher.wg.Done()

	// Acquire a dedicated connection for this worker
	conn, err := w.batcher.pool.Acquire(w.ctx)
	if err != nil {
		// Drain any incoming requests with errors
		for req := range w.inputCh {
			req.ResultCh <- EventFetchResponse{Error: err}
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
				req.ResultCh <- EventFetchResponse{Error: req.Ctx.Err()}
				w.batcher.metrics.requestsCulled.Add(1)
				continue
			default:
			}

			// Add the first request to the batch.
			w.batch = append(w.batch, req)

			// Check if batch is already full (by total event IDs).
			if w.totalEventIDs() >= w.maxBatchSize {
				w.executeBatch()
				w.batcher.metrics.sizeFlushes.Add(1)
				resetEventFetchTimer(safetyTimer, w.maxBatchWait)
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
			if w.totalEventIDs() >= w.maxBatchSize {
				w.executeBatch()
				w.batcher.metrics.sizeFlushes.Add(1)
				resetEventFetchTimer(safetyTimer, w.maxBatchWait)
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
					req.ResultCh <- EventFetchResponse{Error: req.Ctx.Err()}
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
				if w.totalEventIDs() < eventFetchGoSchedThreshold && !goSchedDone {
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
		resetEventFetchTimer(safetyTimer, w.maxBatchWait)
	}
}

// resetEventFetchTimer stops and resets a timer, draining the channel if needed.
func resetEventFetchTimer(t *time.Timer, d time.Duration) {
	if !t.Stop() {
		select {
		case <-t.C:
		default:
		}
	}
	t.Reset(d)
}

// executeBatch executes all pending event fetch requests in a single query.
// Reuses worker-local slices to avoid per-batch allocations.
func (w *eventFetchWorker) executeBatch() {
	if len(w.batch) == 0 {
		return
	}

	// Swap out batch for processing, reuse slice
	requests := w.batch
	w.batch = w.batch[len(w.batch):] // reset to zero-length, keeping underlying array
	if cap(w.batch) < 64 {           // safety: grow back if somehow shrunk
		w.batch = make([]*EventFetchRequest, 0, 64)
	}

	// Reuse worker-local scratch space
	w.activeRequests = w.activeRequests[:0]
	w.allEventIDs = w.allEventIDs[:0]

	// Stage 1: Filter out already-cancelled requests
	for _, req := range requests {
		select {
		case <-req.Ctx.Done():
			req.ResultCh <- EventFetchResponse{Error: req.Ctx.Err()}
			w.batcher.metrics.requestsCulled.Add(1)
		default:
			w.activeRequests = append(w.activeRequests, req)
			w.allEventIDs = append(w.allEventIDs, req.EventIDs...)
		}
	}

	// Clear request references to allow GC
	for i := range requests {
		requests[i] = nil
	}

	if len(w.activeRequests) == 0 {
		return
	}

	w.batcher.metrics.eventIDsProcessed.Add(int64(len(w.allEventIDs)))

	// Execute single batch query: SELECT ... WHERE event_id = ANY($1::bigint[])
	// This fetches all requested events in one round-trip
	queryStart := time.Now()
	rows, err := w.conn.Query(w.ctx, `
		SELECT event_id, revision, key, value, event_type,
		       COALESCE(lease_id, 0), create_revision, mod_revision, version, COALESCE(prev_event_id, 0)
		FROM kv_events WHERE event_id = ANY($1::bigint[])
	`, w.allEventIDs)
	w.batcher.metrics.totalQueryNs.Add(time.Since(queryStart).Nanoseconds())

	if err != nil {
		w.batcher.metrics.errors.Add(1)
		// Send error to all active requests
		for _, req := range w.activeRequests {
			req.ResultCh <- EventFetchResponse{Error: err}
		}
		if isConnectionError(err) {
			w.reconnect()
		}
		w.batcher.metrics.batchesExecuted.Add(1)
		return
	}

	// Build map of all fetched events keyed by event_id
	allEvents := make(map[int64]*backend.Event, len(w.allEventIDs))
	var scanErr error

	for rows.Next() {
		event := &backend.Event{}
		if err := rows.Scan(&event.EventID, &event.Revision, &event.Key, &event.Value,
			&event.EventType, &event.LeaseID, &event.CreateRevision, &event.ModRevision,
			&event.Version, &event.PrevEventID); err != nil {
			scanErr = err
			break
		}
		allEvents[event.EventID] = event
	}
	rows.Close()

	if scanErr != nil {
		w.batcher.metrics.errors.Add(1)
		for _, req := range w.activeRequests {
			req.ResultCh <- EventFetchResponse{Error: scanErr}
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
			req.ResultCh <- EventFetchResponse{Error: err}
		}
		if isConnectionError(err) {
			w.reconnect()
		}
		w.batcher.metrics.batchesExecuted.Add(1)
		return
	}

	// Stage 3: Distribute results to callers.
	// Each caller gets a map containing only the events they requested.
	for _, req := range w.activeRequests {
		// Check context before building result
		select {
		case <-req.Ctx.Done():
			req.ResultCh <- EventFetchResponse{Error: req.Ctx.Err()}
			continue
		default:
		}

		result := make(map[int64]*backend.Event, len(req.EventIDs))
		for _, id := range req.EventIDs {
			if event, ok := allEvents[id]; ok {
				result[id] = event
			}
		}
		req.ResultCh <- EventFetchResponse{Events: result}
	}

	w.batcher.metrics.batchesExecuted.Add(1)
}

// reconnect releases the current connection and acquires a new one.
func (w *eventFetchWorker) reconnect() bool {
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
