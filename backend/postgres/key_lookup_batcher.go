package postgres

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Azure/dovetail/backend"

	"github.com/jackc/pgx/v5/pgxpool"
)

// KeyLookupBatcherConfig configures the KeyLookupBatcher.
type KeyLookupBatcherConfig struct {
	NumWorkers      int           // Number of dedicated connection workers (default: 4)
	MaxBatchSize    int           // Max keys per batch before flush (default: 100)
	MaxBatchWait    time.Duration // Max time to wait before flush (default: 1ms)
	InputBufferSize int           // Input channel buffer size per worker (default: 5000)
}

// DefaultKeyLookupBatcherConfig returns sensible defaults.
func DefaultKeyLookupBatcherConfig() KeyLookupBatcherConfig {
	return KeyLookupBatcherConfig{
		NumWorkers:      4,
		MaxBatchSize:    100,
		MaxBatchWait:    1 * time.Millisecond,
		InputBufferSize: 5000,
	}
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
type KeyLookupBatcher struct {
	pool         *pgxpool.Pool
	workers      []*keyLookupWorker
	nextWorker   uint64
	numWorkers   int
	maxBatchSize int
	maxBatchWait time.Duration

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// keyLookupWorker processes batched key lookups on a dedicated connection.
type keyLookupWorker struct {
	id           int
	batcher      *KeyLookupBatcher
	inputCh      chan *KeyLookupRequest
	batch        []*KeyLookupRequest
	conn         *pgxpool.Conn
	ctx          context.Context
	maxBatchSize int
	maxBatchWait time.Duration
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

	// Create workers
	b.workers = make([]*keyLookupWorker, config.NumWorkers)
	for i := 0; i < config.NumWorkers; i++ {
		worker := &keyLookupWorker{
			id:           i,
			batcher:      b,
			inputCh:      make(chan *KeyLookupRequest, config.InputBufferSize),
			batch:        make([]*KeyLookupRequest, 0, config.MaxBatchSize),
			ctx:          ctx,
			maxBatchSize: config.MaxBatchSize,
			maxBatchWait: config.MaxBatchWait,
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
				req.ResultCh <- KeyLookupResponse{Error: req.Ctx.Err()}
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

// executeBatch executes all pending key lookups in a single query.
func (w *keyLookupWorker) executeBatch() {
	if len(w.batch) == 0 {
		return
	}

	// Swap out batch for processing
	requests := w.batch
	w.batch = make([]*KeyLookupRequest, 0, w.maxBatchSize)

	// Filter out already-cancelled requests and build key list
	activeRequests := make([]*KeyLookupRequest, 0, len(requests))
	keys := make([][]byte, 0, len(requests))
	keyToRequests := make(map[string][]*KeyLookupRequest)

	for _, req := range requests {
		select {
		case <-req.Ctx.Done():
			req.ResultCh <- KeyLookupResponse{Error: req.Ctx.Err()}
		default:
			activeRequests = append(activeRequests, req)
			keyStr := string(req.Key)
			keys = append(keys, req.Key)
			keyToRequests[keyStr] = append(keyToRequests[keyStr], req)
		}
	}

	if len(activeRequests) == 0 {
		return
	}

	// Execute single batch query: SELECT ... WHERE key = ANY($1)
	// This fetches all requested keys in one round-trip
	rows, err := w.conn.Query(w.ctx, `
		SELECT e.event_id, e.revision, e.key, e.value, e.event_type,
		       COALESCE(e.lease_id, 0), e.create_revision, e.mod_revision, e.version, COALESCE(e.prev_event_id, 0)
		FROM kv_latest l
		JOIN kv_events e ON l.event_id = e.event_id
		WHERE l.key = ANY($1::bytea[])
	`, keys)

	if err != nil {
		// Send error to all active requests
		for _, req := range activeRequests {
			req.ResultCh <- KeyLookupResponse{Error: err}
		}
		if isConnectionError(err) {
			w.reconnect()
		}
		return
	}

	// Build map of results keyed by key string
	results := make(map[string]*backend.Event)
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
			results[string(event.Key)] = event
		}
	}
	rows.Close()

	if scanErr != nil {
		// Send error to all active requests
		for _, req := range activeRequests {
			req.ResultCh <- KeyLookupResponse{Error: scanErr}
		}
		if isConnectionError(scanErr) {
			w.reconnect()
		}
		return
	}

	if err := rows.Err(); err != nil {
		for _, req := range activeRequests {
			req.ResultCh <- KeyLookupResponse{Error: err}
		}
		if isConnectionError(err) {
			w.reconnect()
		}
		return
	}

	// Distribute results to callers
	for keyStr, reqs := range keyToRequests {
		event, found := results[keyStr]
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
