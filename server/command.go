// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/backend/postgres"
	"github.com/Azure/dovetail/pkg/logger"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
)

const (
	// Command queue configuration
	commandQueueMaxRetries = 10 // Maximum number of retries for write conflicts

	// Default batch configuration (used when Options doesn't specify values)
	defaultWriteBatchSize   = 1000 // Maximum number of commands per batch (larger = better throughput, amortizes Pebble commit overhead)
	defaultWriteBatchWaitMs = 10   // Maximum milliseconds to wait before flushing a batch

	// Metrics logging interval
	commandQueueMetricsIntervalSec = 10

	// cacheChannelBufferSize is the capacity of the async cache write channel.
	// Large buffer allows high throughput with multiple cache workers.
	cacheChannelBufferSize = 10000

	// maxInFlightBatchesPerExecutor limits concurrent in-flight batches per executor
	// to prevent connection pool exhaustion. With 4 executors and 5 in-flight batches
	// each, max concurrent batches = 20, well within pool limits.
	maxInFlightBatchesPerExecutor = 5

	// goSchedThreshold is the batch size below which the drain loop yields the CPU
	// once via runtime.Gosched() before flushing. This gives in-flight Submit() calls
	// a chance to enqueue their commands, improving batch sizes under moderate load.
	// Inspired by gRPC-Go's loopyWriter pattern. Only one yield per drain cycle.
	goSchedThreshold = 8

	// batchExecutionTimeout is the context timeout for executing a single batch group.
	// Prevents infinite retries under sustained contention.
	batchExecutionTimeout = 30 * time.Second

	// eventSerializeBufferCap is the initial capacity for event serialization buffers
	// in the pool. 1024 bytes covers most events while keeping memory overhead reasonable.
	eventSerializeBufferCap = 1024

	// maxPoolBufferSizeThreshold is the maximum capacity of a serialization buffer
	// that will be returned to the pool. Buffers larger than this are left for GC
	// to avoid holding oversized allocations in the pool.
	maxPoolBufferSizeThreshold = 8192

	// seenMapPreSize is the initial capacity hint for the dependency deduplication map
	// in executeBatch. Sized for the common case of few inter-batch dependencies.
	seenMapPreSize = 4
)

// batchKeysMapPool provides reusable maps for BatchGroup.keys to reduce allocations.
// Maps are cleared before returning to pool.
var batchKeysMapPool = sync.Pool{
	New: func() interface{} {
		return make(map[string]struct{}, defaultWriteBatchSize)
	},
}

// batchCommandsPool provides reusable command slices for BatchGroup.
// Slices are reset to zero length before returning to pool.
var batchCommandsPool = sync.Pool{
	New: func() interface{} {
		s := make([]*QueuedCommand, 0, defaultWriteBatchSize)
		return &s
	},
}

// prefetchedDataPool provides reusable PrefetchedData structs to reduce allocations.
// PrefetchedData is allocated per key in prefetch operations (~0.6M/5s at load).
var prefetchedDataPool = sync.Pool{
	New: func() interface{} {
		return &PrefetchedData{}
	},
}

// returnPrefetchedData returns a PrefetchedData to the pool after clearing references.
func returnPrefetchedData(pd *PrefetchedData) {
	if pd == nil {
		return
	}
	pd.Value = nil // Clear reference for GC
	prefetchedDataPool.Put(pd)
}

// commandResultsPool provides reusable CommandResult slices to reduce allocations.
// CommandResult slices are allocated per batch (~100K/5s at load).
// Uses a wrapper struct to properly track the slice for pooling.
var commandResultsPool = sync.Pool{
	New: func() interface{} {
		return &commandResultsWrapper{
			results: make([]CommandResult, 0, defaultWriteBatchSize),
		}
	},
}

// revisionRangeSlicePool provides reusable int64 slices for contiguous revision ranges.
// Slices are reset to zero length before returning to the pool.
var revisionRangeSlicePool = sync.Pool{
	New: func() interface{} {
		s := make([]int64, 0, defaultWriteBatchSize)
		return &s
	},
}

// commandResultsWrapper wraps a CommandResult slice for proper pooling.
type commandResultsWrapper struct {
	results []CommandResult
}

// acquireCommandResults gets a CommandResult slice from the pool with the given length.
// Returns the wrapper and the usable slice.
func acquireCommandResults(length int) (*commandResultsWrapper, []CommandResult) {
	w := commandResultsPool.Get().(*commandResultsWrapper)
	if cap(w.results) < length {
		// Capacity too small, allocate new slice
		w.results = make([]CommandResult, length)
	} else {
		w.results = w.results[:length]
	}
	// Clear the slice elements to avoid holding references
	for i := range w.results {
		w.results[i] = CommandResult{}
	}
	return w, w.results
}

// releaseCommandResults returns a CommandResult wrapper to the pool.
func releaseCommandResults(w *commandResultsWrapper) {
	if w == nil {
		return
	}
	// Clear references for GC
	for i := range w.results {
		w.results[i].Result = nil
		w.results[i].Error = nil
	}
	w.results = w.results[:0]
	commandResultsPool.Put(w)
}

// userKeysMapPool provides reusable maps for prefetch userKeys to reduce allocations.
// Maps are cleared before returning to pool.
var userKeysMapPool = sync.Pool{
	New: func() interface{} {
		return make(map[string][]byte, defaultWriteBatchSize)
	},
}

// acquireUserKeysMap gets a userKeys map from the pool.
func acquireUserKeysMap() map[string][]byte {
	return userKeysMapPool.Get().(map[string][]byte)
}

// releaseUserKeysMap returns a userKeys map to the pool after clearing it.
func releaseUserKeysMap(m map[string][]byte) {
	if m == nil {
		return
	}
	// Clear the map for reuse
	for k := range m {
		delete(m, k)
	}
	userKeysMapPool.Put(m)
}

// keysListWrapper provides reusable [][]byte slices for prefetch keysList to reduce allocations.
// Using a wrapper struct ensures proper pooling (avoids pointer-to-local-slice issues).
type keysListWrapper struct {
	keys [][]byte
}

// keysListPool provides reusable keysListWrapper structs.
var keysListPool = sync.Pool{
	New: func() interface{} {
		return &keysListWrapper{
			keys: make([][]byte, 0, defaultWriteBatchSize),
		}
	},
}

// acquireKeysList gets a keysList wrapper from the pool.
func acquireKeysList(capacity int) *keysListWrapper {
	w := keysListPool.Get().(*keysListWrapper)
	if cap(w.keys) < capacity {
		w.keys = make([][]byte, 0, capacity)
	} else {
		w.keys = w.keys[:0]
	}
	return w
}

// releaseKeysList returns a keysList wrapper to the pool.
func releaseKeysList(w *keysListWrapper) {
	if w == nil {
		return
	}
	// Clear references for GC
	for i := range w.keys {
		w.keys[i] = nil
	}
	w.keys = w.keys[:0]
	keysListPool.Put(w)
}

// returnPrefetchedDataMap returns all PrefetchedData in a map to the pool.
func returnPrefetchedDataMap(m map[string]*PrefetchedData) {
	for _, pd := range m {
		returnPrefetchedData(pd)
	}
}

// putCommandPool provides reusable PutCommand structs to reduce allocations.
// PutCommand is allocated per Put request (~1.1M/5s at load).
var putCommandPool = sync.Pool{
	New: func() interface{} {
		return &PutCommand{
			keys: make([][]byte, 1), // Pre-allocate for single key
		}
	},
}

// AcquirePutCommand gets a PutCommand from the pool and initializes it.
func AcquirePutCommand(server *Server, request *etcdserverpb.PutRequest) *PutCommand {
	cmd := putCommandPool.Get().(*PutCommand)
	cmd.server = server
	cmd.request = request
	cmd.keys[0] = request.Key
	return cmd
}

// ReleasePutCommand returns a PutCommand to the pool after clearing references.
func ReleasePutCommand(cmd *PutCommand) {
	if cmd == nil {
		return
	}
	cmd.server = nil
	cmd.request = nil
	cmd.keys[0] = nil
	putCommandPool.Put(cmd)
}

// fnv64a computes FNV-1a hash inline to avoid allocating a hasher per request.
// This is used for consistent key-based routing to executors.
func fnv64a(data []byte) uint64 {
	const (
		offset64 = 14695981039346656037 // FNV offset basis
		prime64  = 1099511628211        // FNV prime
	)
	h := uint64(offset64)
	for _, b := range data {
		h ^= uint64(b)
		h *= prime64
	}
	return h
}

// queuedCommandPool provides reusable QueuedCommand structs to reduce allocations.
// The struct is pooled but the ResultCh channel is allocated fresh each time because
// channels used across goroutines escape to heap regardless of pooling.
// This hybrid approach still saves the struct allocation while accepting that
// channel allocation is unavoidable with channel-based signaling.
var queuedCommandPool = sync.Pool{
	New: func() interface{} {
		return &QueuedCommand{
			keyStrings: make([]string, 0, 4), // Most commands have 1-2 keys
		}
	},
}

// returnQueuedCommand returns a QueuedCommand to the pool after clearing references.
// The caller MUST NOT use the command after calling this function.
func returnQueuedCommand(qc *QueuedCommand) {
	if qc == nil {
		return
	}
	// Release the underlying Command if it's a pooled PutCommand.
	// This ensures proper cleanup even when context is cancelled and the caller
	// returns early from Submit() - the executor is the sole owner responsible
	// for releasing the command.
	if pc, ok := qc.Command.(*PutCommand); ok {
		ReleasePutCommand(pc)
	}
	// Clear references to allow GC of the command and context.
	// Note: We intentionally do NOT nil ResultCh here to avoid a race condition where
	// the submitter is still reading from the channel when the executor returns the
	// command to the pool. The channel will be overwritten with a fresh one when the
	// struct is reused, and GC will clean up the old channel at that point.
	qc.Command = nil
	qc.Ctx = nil
	// Reset keyStrings slice (keep capacity)
	qc.keyStrings = qc.keyStrings[:0]
	queuedCommandPool.Put(qc)
}

// CommandQueueMetrics tracks performance metrics for the command queue pipeline.
// All fields use atomic operations for thread-safe access.
type CommandQueueMetrics struct {
	// Counters
	batchesExecuted   atomic.Int64
	commandsProcessed atomic.Int64
	keyOverlapWaits   atomic.Int64
	semaphoreWaits    atomic.Int64

	// Flush trigger counters - track why batches were flushed
	drainFlushes    atomic.Int64 // flush triggered by drain completion (channel empty)
	timerFlushes    atomic.Int64 // flush triggered by safety-net timer
	sizeFlushes     atomic.Int64 // flush triggered by maxBatchSize ceiling
	conflictFlushes atomic.Int64 // flush triggered by key conflict during drain

	// Timing (nanoseconds)
	totalSemWaitNs  atomic.Int64
	totalExecTimeNs atomic.Int64

	// Snapshot values for rate calculation (only accessed by metricsLogger goroutine)
	lastBatches         int64
	lastCommands        int64
	lastSemWaitNs       int64
	lastExecNs          int64
	lastDrainFlushes    int64
	lastTimerFlushes    int64
	lastSizeFlushes     int64
	lastConflictFlushes int64
	lastTime            time.Time
}

// getCommandQueueNumExecutors returns the number of command queue executors from Options.
// Default is 4 for balanced parallelism with connection pool. Set to 1 to serialize writes for debugging.
func getCommandQueueNumExecutors(opts *Options) int {
	if opts != nil && opts.WriteExecutors >= 1 {
		return opts.WriteExecutors
	}
	return 4
}

// Command represents an operation that can be executed within a transaction
type Command interface {
	// Execute runs the command within the given transaction and returns the result
	Execute(ctx context.Context, txn *Transaction, revision int64) (interface{}, error)

	// Keys returns all keys this command might read or write
	Keys() [][]byte

	// Type returns the command type for logging
	Type() string

	// NeedsPrevKv returns true if this command requires the previous key-value data
	// (i.e., the Value field from the previous event). Commands that don't need PrevKv
	// can use a faster metadata-only prefetch path.
	NeedsPrevKv() bool

	// NeedsValue returns true if this command requires the current value data
	// for comparison (e.g., Compare_VALUE in Txn). Commands that need values
	// trigger the full event prefetch path even if no PrevKv is requested.
	NeedsValue() bool
}

// CommandResult holds the result of executing a command
type CommandResult struct {
	Result interface{}
	Error  error
}

// QueuedCommand wraps a command with its context and result channel
type QueuedCommand struct {
	Ctx      context.Context
	Command  Command
	ResultCh chan CommandResult
	// keyStrings caches the string representation of keys to avoid repeated
	// []byte to string conversions in hot paths like batch conflict detection.
	// Populated once at Submit time.
	keyStrings []string
	// submitTime tracks when the command was submitted for latency analysis
	submitTime time.Time
	// returnOnce ensures the command is returned to the pool exactly once.
	// This allows the executor to return the command after sending the result,
	// even if the caller's context was cancelled and they abandoned the wait.
	returnOnce sync.Once
}

// CommandQueue manages batching and executing commands using round-robin distribution
type CommandQueue struct {
	server *Server

	maxRetries int

	// Slice of independent executors
	executors []*Executor

	// Round-robin counter for distribution
	nextExecutor uint64

	// Batch processing configuration
	maxBatchSize    int
	maxBatchWaitMs  int
	timerFlushMode  bool          // If true, use timer-based flushing instead of drain-then-flush
	batchTimeout    time.Duration // Context timeout for executing a single batch group

	// Background cache processing
	cacheCh chan []struct {
		Key   int64
		Value []byte
	}

	// Metrics tracking
	metrics *CommandQueueMetrics

	// Shutdown
	ctx        context.Context
	cancel     context.CancelFunc
	executorWg sync.WaitGroup // WaitGroup for executors only
	cacheWg    sync.WaitGroup // WaitGroup for cache worker only
	metricsWg  sync.WaitGroup // WaitGroup for metrics logger
}

// Executor represents one independent executor with its own batch
type Executor struct {
	id      int
	queue   *CommandQueue
	inputCh chan *QueuedCommand
	batch   *BatchGroup
	batchMu sync.Mutex
	ctx     context.Context

	// Per-key tracking for O(M) overlap detection instead of O(N×M).
	// Maps each active key to the batch currently owning it.
	activeKeysMu sync.Mutex
	activeKeys   map[string]*inFlightBatch

	// Semaphore to limit concurrent in-flight batches per executor.
	// This creates backpressure when the connection pool is exhausted,
	// preventing unbounded goroutine accumulation waiting for connections.
	inFlightSem chan struct{}
}

// inFlightBatch tracks a batch currently being executed
type inFlightBatch struct {
	keys map[string]struct{}
	done chan struct{}
}

// NewCommandQueue creates a new command queue with round-robin distribution
func NewCommandQueue(s *Server, maxBatchSize, maxBatchWaitMs int, timerFlushMode bool) *CommandQueue {
	ctx, cancel := context.WithCancel(context.Background())

	// Use defaults if not specified
	if maxBatchSize <= 0 {
		maxBatchSize = defaultWriteBatchSize
	}
	if maxBatchWaitMs <= 0 {
		maxBatchWaitMs = defaultWriteBatchWaitMs
	}

	// Resolve configurable values from opts, falling back to package-level defaults
	maxRetries := commandQueueMaxRetries
	cacheChBufSize := cacheChannelBufferSize
	maxInflight := maxInFlightBatchesPerExecutor
	batchTimeout := batchExecutionTimeout
	if s.opts != nil {
		if s.opts.WriteMaxRetries > 0 {
			maxRetries = s.opts.WriteMaxRetries
		}
		if s.opts.CacheChannelBufferSize > 0 {
			cacheChBufSize = s.opts.CacheChannelBufferSize
		}
		if s.opts.WriteMaxInflightBatches > 0 {
			maxInflight = s.opts.WriteMaxInflightBatches
		}
		if s.opts.WriteBatchTimeout > 0 {
			batchTimeout = s.opts.WriteBatchTimeout
		}
	}

	cq := &CommandQueue{
		server:         s,
		maxRetries:     maxRetries,
		maxBatchSize:   maxBatchSize,
		maxBatchWaitMs: maxBatchWaitMs,
		timerFlushMode: timerFlushMode,
		ctx:            ctx,
		cancel:         cancel,
		nextExecutor:   0,
		cacheCh: make(chan []struct {
			Key   int64
			Value []byte
		}, cacheChBufSize), // Large buffer for high throughput with multiple cache workers
		metrics: &CommandQueueMetrics{
			lastTime: time.Now(),
		},
		batchTimeout: batchTimeout,
	}

	// With WatermarkManager, transactions commit independently and visibility
	// is controlled by the database-backed watermark. No commit ordering needed.

	// Create independent executors
	// Keep this small to avoid overwhelming the backend and reduce deadlock potential
	numExecutors := getCommandQueueNumExecutors(s.opts)
	cq.executors = make([]*Executor, numExecutors)

	flushMode := "drain-then-flush"
	if cq.timerFlushMode {
		flushMode = "timer"
	}

	logger.Info("CommandQueue initialized",
		"executors", numExecutors,
		"maxBatchSize", cq.maxBatchSize,
		"maxBatchWaitMs", cq.maxBatchWaitMs,
		"flushMode", flushMode)

	// Limit concurrent in-flight batches per executor to prevent connection pool exhaustion.
	// With 4 executors and 5 in-flight batches each, max concurrent batches = 20,
	// which aligns with the write connections in the pool.

	for i := 0; i < numExecutors; i++ {
		cmdSlicePtr := batchCommandsPool.Get().(*[]*QueuedCommand)
		executor := &Executor{
			id:          i,
			queue:       cq,
			inputCh:     make(chan *QueuedCommand, cq.maxBatchSize), // Large buffer to avoid blocking
			ctx:         ctx,
			inFlightSem: make(chan struct{}, maxInflight),
			activeKeys:  make(map[string]*inFlightBatch, cq.maxBatchSize*maxInflight),
			batch: &BatchGroup{
				commands:    (*cmdSlicePtr)[:0], // Reset length, keep capacity
				commandsPtr: cmdSlicePtr,        // Track original pointer for pool return
				keys:        batchKeysMapPool.Get().(map[string]struct{}),
			},
		}

		cq.executors[i] = executor
	}

	// Start all executors
	for _, executor := range cq.executors {
		cq.executorWg.Add(1)
		go executor.run()
	}

	// Note: Cache worker is started separately via StartCacheWorker() after store.Open()
	// to ensure bitcache is initialized

	// Start metrics logger
	cq.metricsWg.Add(1)
	go cq.metricsLogger()

	return cq
}

// StartCacheWorker starts the background cache worker goroutine.
// This must be called after store.Open() to ensure bitcache is initialized.
func (cq *CommandQueue) StartCacheWorker() {
	logger.Info("Starting cache worker")
	cq.cacheWg.Add(1)
	go cq.cacheWorker()
}

// Close shuts down the command queue
func (cq *CommandQueue) Close() {
	cq.cancel()
	// Do NOT close executor.inputCh here. Each executor's run() loop terminates
	// via its own ctx.Done() case (which fires when cq.cancel() is called above).
	// Closing the channel here races with Submit() goroutines that are in a select
	// with the send case — if the scheduler picks the send case after the channel
	// is closed, it panics. Context cancellation is the sole shutdown signal.

	// Wait for all executors to finish first - they may still be sending to cacheCh
	cq.executorWg.Wait()
	// Now safe to close cache channel since no executors are sending to it
	close(cq.cacheCh)
	// Wait for cache worker to finish
	cq.cacheWg.Wait()
	// Wait for metrics logger to finish
	cq.metricsWg.Wait()
}

// Submit queues a command for execution and waits for the result
func (cq *CommandQueue) Submit(ctx context.Context, cmd Command) (interface{}, error) {
	if len(cq.executors) == 0 {
		return nil, errors.New("no executors available")
	}

	// Get pooled QueuedCommand to reduce allocations
	queuedCmd := queuedCommandPool.Get().(*QueuedCommand)
	queuedCmd.ResultCh = make(chan CommandResult, 1) // Fresh channel each time (channels escape to heap anyway)
	queuedCmd.Ctx = ctx
	queuedCmd.Command = cmd
	queuedCmd.submitTime = time.Now()
	queuedCmd.returnOnce = sync.Once{} // Reset for reuse from pool

	// Get keys and pre-convert to strings once to avoid repeated allocations
	// in batch conflict detection (canAddToBatchLocked, addToBatchLocked)
	// Reuse the pre-allocated keyStrings slice from the pool
	cmdKeys := cmd.Keys()
	queuedCmd.keyStrings = queuedCmd.keyStrings[:0] // Reset length, keep capacity
	for _, k := range cmdKeys {
		queuedCmd.keyStrings = append(queuedCmd.keyStrings, string(k))
	}

	// Route writes to executors based on key hash to ensure same-key writes
	// go to the same executor for proper serialization
	var executorIdx uint64
	if len(cmdKeys) > 0 {
		// Use inline FNV-1a hash to avoid allocating a hasher per request
		executorIdx = fnv64a(cmdKeys[0]) % uint64(len(cq.executors))
	} else {
		// Fallback to random for commands without keys
		executorIdx = uint64(rand.Intn(len(cq.executors)))
	}

	// Capture ResultCh before handing queuedCmd to the executor. Once the executor
	// processes the command it returns the struct to the pool, and another goroutine
	// may overwrite the ResultCh field. Reading the field after that point is a data race.
	resultCh := queuedCmd.ResultCh

	// Block until we can queue the command (key-based routing means
	// retrying would just pick the same executor anyway)
	select {
	case cq.executors[executorIdx].inputCh <- queuedCmd:
		// Command queued successfully
	case <-ctx.Done():
		returnQueuedCommand(queuedCmd)
		return nil, ctx.Err()
	case <-cq.ctx.Done():
		returnQueuedCommand(queuedCmd)
		return nil, errors.New("command queue closed")
	}

	// Wait for result
	// Note: The executor always returns commands to the pool after sending the result,
	// using returnOnce to ensure single return even if context is cancelled.
	select {
	case result := <-resultCh:
		// Executor will return to pool (or already has via returnOnce)
		return result.Result, result.Error
	case <-ctx.Done():
		// Context cancelled while waiting - executor will return to pool after processing
		return nil, ctx.Err()
	case <-cq.ctx.Done():
		// Command queue closing - executor will return to pool after processing
		return nil, errors.New("command queue closed")
	}
}

// run is the main loop for an independent executor.
//
// Uses a "drain-then-flush" (smart batching) pattern inspired by the LMAX Disruptor
// and gRPC-Go's loopyWriter. Instead of accumulating commands on a fixed timer,
// the executor:
//  1. Blocks waiting for the first command (zero CPU when idle)
//  2. Drains all immediately available commands from the channel (non-blocking)
//  3. Flushes the batch immediately when the channel is empty
//
// This achieves near-zero added latency under low load (single command flushes
// immediately) and automatic large batches under high load (commands accumulate
// in the channel while the previous batch executes).
//
// A safety-net timer ensures batches flush even if commands trickle in at exactly
// the rate that prevents the drain loop from completing. In practice this timer
// almost never fires — the drain loop handles all normal flushing.
func (e *Executor) run() {
	defer e.queue.executorWg.Done()

	if e.queue.timerFlushMode {
		e.runTimerFlush()
		return
	}

	// Safety-net timer — prevents theoretical infinite accumulation if commands
	// arrive at exactly the rate that the drain loop always finds one more.
	// This is a backstop, not the primary flush mechanism.
	safetyInterval := time.Duration(e.queue.maxBatchWaitMs) * time.Millisecond
	safetyTimer := time.NewTimer(safetyInterval)
	defer safetyTimer.Stop()

	for {
		// Phase 1: Block waiting for the first command (or shutdown/safety timer).
		// When idle, the executor consumes zero CPU here.
		select {
		case <-e.ctx.Done():
			e.flushAndShutdown()
			return

		case <-safetyTimer.C:
			// Safety-net timer fired — flush any accumulated commands.
			e.batchMu.Lock()
			hasBatch := len(e.batch.commands) > 0
			e.batchMu.Unlock()
			if hasBatch {
				e.executeBatch()
				e.queue.metrics.timerFlushes.Add(1)
			}
			safetyTimer.Reset(safetyInterval)
			continue

		case cmd, ok := <-e.inputCh:
			if !ok {
				e.flushAndShutdown()
				return
			}

			// Add the first command to the batch.
			e.batchMu.Lock()
			if e.canAddToBatchLocked(cmd) {
				e.addToBatchLocked(cmd)
			} else {
				// Key conflict with existing batch — flush first, then add.
				e.batchMu.Unlock()
				e.executeBatch()
				e.queue.metrics.conflictFlushes.Add(1)
				e.batchMu.Lock()
				e.addToBatchLocked(cmd)
			}
			batchLen := len(e.batch.commands)
			e.batchMu.Unlock()

			// Check if batch is already full after adding the first command.
			if batchLen >= e.queue.maxBatchSize {
				e.executeBatch()
				e.queue.metrics.sizeFlushes.Add(1)
				resetTimer(safetyTimer, safetyInterval)
				continue
			}
		}

		// Phase 2: Non-blocking drain — pull all immediately available commands.
		// This is the key insight from the LMAX Disruptor: when the executor was
		// busy executing the previous batch, commands accumulated in inputCh.
		// Drain them all into the current batch before flushing.
		goSchedDone := false
	draining:
		for {
			// Check batch size ceiling before each drain iteration.
			e.batchMu.Lock()
			batchLen := len(e.batch.commands)
			e.batchMu.Unlock()
			if batchLen >= e.queue.maxBatchSize {
				e.executeBatch()
				e.queue.metrics.sizeFlushes.Add(1)
				resetTimer(safetyTimer, safetyInterval)
				break draining
			}

			select {
			case cmd, ok := <-e.inputCh:
				if !ok {
					// Channel closed mid-drain — flush what we have and shut down.
					e.flushAndShutdown()
					return
				}

				e.batchMu.Lock()
				if e.canAddToBatchLocked(cmd) {
					e.addToBatchLocked(cmd)
					e.batchMu.Unlock()
				} else {
					// Key conflict — flush current batch, start new one with this command.
					e.batchMu.Unlock()
					e.executeBatch()
					e.queue.metrics.conflictFlushes.Add(1)
					e.batchMu.Lock()
					e.addToBatchLocked(cmd)
					e.batchMu.Unlock()
				}

			default:
				// Channel empty — drain complete.
				// Gosched hint (gRPC-Go technique): if the batch is small, yield
				// the CPU once to let in-flight Submit() goroutines complete their
				// channel sends. Re-check the channel after yielding.
				e.batchMu.Lock()
				batchLen := len(e.batch.commands)
				e.batchMu.Unlock()
				if batchLen < goSchedThreshold && !goSchedDone {
					goSchedDone = true
					runtime.Gosched()
					continue draining
				}
				break draining
			}
		}

		// Flush whatever the drain loop accumulated.
		e.batchMu.Lock()
		hasBatch := len(e.batch.commands) > 0
		e.batchMu.Unlock()
		if hasBatch {
			e.executeBatch()
			e.queue.metrics.drainFlushes.Add(1)
		}

		// Reset safety timer after each flush cycle.
		resetTimer(safetyTimer, safetyInterval)
	}
}

// runTimerFlush implements timer-based batching: collect commands for up to
// maxBatchWaitMs, then flush the entire accumulated batch. This trades latency
// (each command waits up to maxBatchWaitMs) for throughput (larger batches
// amortize PG round-trip and WaitForRevision costs).
func (e *Executor) runTimerFlush() {
	interval := time.Duration(e.queue.maxBatchWaitMs) * time.Millisecond
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-e.ctx.Done():
			e.flushAndShutdown()
			return

		case <-ticker.C:
			// Timer fired — flush whatever has accumulated.
			e.batchMu.Lock()
			hasBatch := len(e.batch.commands) > 0
			e.batchMu.Unlock()
			if hasBatch {
				e.executeBatch()
				e.queue.metrics.timerFlushes.Add(1)
			}

		case cmd, ok := <-e.inputCh:
			if !ok {
				e.flushAndShutdown()
				return
			}

			e.batchMu.Lock()
			if e.canAddToBatchLocked(cmd) {
				e.addToBatchLocked(cmd)
			} else {
				// Key conflict — must flush current batch before adding.
				e.batchMu.Unlock()
				e.executeBatch()
				e.queue.metrics.conflictFlushes.Add(1)
				e.batchMu.Lock()
				e.addToBatchLocked(cmd)
			}
			batchLen := len(e.batch.commands)
			e.batchMu.Unlock()

			// Flush immediately if batch is full (don't wait for timer).
			if batchLen >= e.queue.maxBatchSize {
				e.executeBatch()
				e.queue.metrics.sizeFlushes.Add(1)
				ticker.Reset(interval)
			}
		}
	}
}

// flushAndShutdown executes any pending batch and waits for in-flight batches.
func (e *Executor) flushAndShutdown() {
	e.batchMu.Lock()
	hasBatch := len(e.batch.commands) > 0
	e.batchMu.Unlock()
	if hasBatch {
		e.executeBatch()
	}
	e.waitForInFlight()
}

// resetTimer stops and resets a timer, draining the channel if needed.
func resetTimer(t *time.Timer, d time.Duration) {
	if !t.Stop() {
		select {
		case <-t.C:
		default:
		}
	}
	t.Reset(d)
}

// canAddToBatchLocked checks if a command can be added (must be called with batchMu held)
func (e *Executor) canAddToBatchLocked(cmd *QueuedCommand) bool {
	// Check for key conflicts - same key writes must serialize for proper PrevKv chaining.
	// When the same key is written multiple times, each write needs to see the previous
	// write's committed state to correctly compute Version and PrevEventKey.
	// Use pre-converted keyStrings to avoid allocation per key when available.
	if len(cmd.keyStrings) > 0 {
		for _, keyStr := range cmd.keyStrings {
			if _, exists := e.batch.keys[keyStr]; exists {
				return false
			}
		}
	} else {
		// Fallback for direct test/internal use without keyStrings
		for _, key := range cmd.Command.Keys() {
			if _, exists := e.batch.keys[string(key)]; exists {
				return false
			}
		}
	}
	return true
}

// addToBatchLocked adds a command to the current batch (must be called with batchMu held)
func (e *Executor) addToBatchLocked(cmd *QueuedCommand) {
	e.batch.commands = append(e.batch.commands, cmd)
	// Use pre-converted keyStrings to avoid allocation per key when available
	if len(cmd.keyStrings) > 0 {
		for _, keyStr := range cmd.keyStrings {
			e.batch.keys[keyStr] = struct{}{}
		}
	} else {
		// Fallback for direct test/internal use without keyStrings
		for _, key := range cmd.Command.Keys() {
			e.batch.keys[string(key)] = struct{}{}
		}
	}
}

// executeBatch executes the current batch asynchronously and resets it.
// Returns immediately so the run() loop can continue accumulating new commands.
// Batches with non-overlapping keys execute concurrently; only overlapping keys serialize.
func (e *Executor) executeBatch() {
	e.batchMu.Lock()
	batchToExecute := e.batch
	// Create new batch for next commands - this is immediately available for accumulation
	// Use pooled slice and map to reduce allocations
	cmdSlicePtr := batchCommandsPool.Get().(*[]*QueuedCommand)
	e.batch = &BatchGroup{
		commands:    (*cmdSlicePtr)[:0], // Reset length, keep capacity
		commandsPtr: cmdSlicePtr,        // Track original pointer for pool return
		keys:        batchKeysMapPool.Get().(map[string]struct{}),
	}
	e.batchMu.Unlock()

	if len(batchToExecute.commands) == 0 {
		return
	}

	// Track semaphore wait time for metrics
	semWaitStart := time.Now()
	semWaited := false

	// Acquire semaphore slot BEFORE spawning goroutine.
	// This creates backpressure: if all slots are taken, the run() loop blocks here,
	// which stops pulling from inputCh, which makes Submit() block on channel send.
	// This prevents unbounded goroutine accumulation waiting for DB connections.
	select {
	case e.inFlightSem <- struct{}{}:
		// Acquired slot immediately
	default:
		// Will block - track as a semaphore wait
		semWaited = true
		e.queue.metrics.semaphoreWaits.Add(1)
		select {
		case e.inFlightSem <- struct{}{}:
			// Acquired slot after waiting
		case <-e.ctx.Done():
			// Shutting down - fail all commands in batch and return to pool
			for i, qc := range batchToExecute.commands {
				qc.ResultCh <- CommandResult{Error: errors.New("command queue closed")}
				// Return to pool - must be outside Do callback to avoid mutex corruption
				var shouldReturn bool
				qc.returnOnce.Do(func() {
					shouldReturn = true
				})
				if shouldReturn {
					returnQueuedCommand(qc)
				}
				batchToExecute.commands[i] = nil // Clear for GC
			}
			// Return the keys map and commands slice to pool
			clearStringMap(batchToExecute.keys)
			batchKeysMapPool.Put(batchToExecute.keys)
			*batchToExecute.commandsPtr = (*batchToExecute.commandsPtr)[:0]
			batchCommandsPool.Put(batchToExecute.commandsPtr)
			return
		}
	}

	// Record semaphore wait time
	if semWaited {
		e.queue.metrics.totalSemWaitNs.Add(time.Since(semWaitStart).Nanoseconds())
	}

	// Create in-flight entry for this batch
	thisBatch := &inFlightBatch{
		keys: batchToExecute.keys,
		done: make(chan struct{}),
	}

	// Find batches we need to wait for using per-key tracking (O(M) vs O(N×M))
	// For each key in this batch, check if another batch currently owns it
	// Combined loop builds waitFor directly while tracking seen batches for deduplication
	e.activeKeysMu.Lock()
	seen := make(map[*inFlightBatch]struct{}, seenMapPreSize) // Pre-size for common case: few dependencies
	var waitFor []chan struct{}
	for key := range batchToExecute.keys {
		if owner, exists := e.activeKeys[key]; exists {
			if _, already := seen[owner]; !already {
				seen[owner] = struct{}{}
				waitFor = append(waitFor, owner.done)
			}
		}
		// Register this batch as the new owner of the key
		e.activeKeys[key] = thisBatch
	}
	e.activeKeysMu.Unlock()

	// Track key overlap waits
	if len(waitFor) > 0 {
		e.queue.metrics.keyOverlapWaits.Add(1)
	}

	batchSize := int64(len(batchToExecute.commands))

	// Execute in goroutine - wait only for batches with overlapping keys
	// This allows non-overlapping batches to execute concurrently
	go func() {
		// Wait only for batches with overlapping keys
		for _, done := range waitFor {
			<-done
		}

		execStart := time.Now()
		defer func() {
			execDuration := time.Since(execStart)

			// Track batch execution time and counters
			e.queue.metrics.totalExecTimeNs.Add(execDuration.Nanoseconds())
			e.queue.metrics.batchesExecuted.Add(1)
			e.queue.metrics.commandsProcessed.Add(batchSize)

			// Remove keys owned by this batch from activeKeys and signal completion
			e.activeKeysMu.Lock()
			for key := range thisBatch.keys {
				// Only delete if this batch still owns the key
				// (a newer batch may have already taken ownership)
				if e.activeKeys[key] == thisBatch {
					delete(e.activeKeys, key)
				}
			}
			e.activeKeysMu.Unlock()
			close(thisBatch.done)

			// Return the keys map and commands slice to pool after batch is done
			// Clear the map before returning to avoid memory leaks
			clearStringMap(batchToExecute.keys)
			batchKeysMapPool.Put(batchToExecute.keys)
			// Return commands slice to pool using the ORIGINAL pointer
			// (creating a new slice header and returning &newSlice would corrupt the pool)
			for i := range batchToExecute.commands {
				batchToExecute.commands[i] = nil
			}
			*batchToExecute.commandsPtr = (*batchToExecute.commandsPtr)[:0]
			batchCommandsPool.Put(batchToExecute.commandsPtr)
		}()

		postCommit := e.queue.executeBatchGroup(batchToExecute)

		// Release semaphore BEFORE post-commit work (NotifyKeys, cacheEventEntries).
		// These operations don't need the in-flight slot and would otherwise block
		// new batches from starting (~1.5s for NotifyKeys + 330ms for cache writes).
		<-e.inFlightSem

		// Execute post-commit work outside the semaphore
		if postCommit != nil {
			postCommit()
		}
	}()
}

// clearStringMap clears all entries from a map[string]struct{}
func clearStringMap(m map[string]struct{}) {
	clear(m)
}

// waitForInFlight waits for all in-flight batches to complete
func (e *Executor) waitForInFlight() {
	// Collect unique batches from the activeKeys map
	e.activeKeysMu.Lock()
	batchSet := make(map[*inFlightBatch]struct{}, len(e.activeKeys))
	for _, batch := range e.activeKeys {
		batchSet[batch] = struct{}{}
	}
	e.activeKeysMu.Unlock()

	// Wait for all unique batches to complete
	for batch := range batchSet {
		<-batch.done
	}
}

// BatchGroup represents a group of non-conflicting commands
type BatchGroup struct {
	commands    []*QueuedCommand
	commandsPtr *[]*QueuedCommand // Original pool pointer for proper return
	keys        map[string]struct{}
}

// broadcastError sends the same error to all commands in a batch and returns them to the pool.
func broadcastError(batch *BatchGroup, err error) {
	for _, qc := range batch.commands {
		qc.ResultCh <- CommandResult{Error: err}
		// Return to pool after sending result (uses Once to handle context cancellation races).
		// IMPORTANT: returnQueuedCommand must be called OUTSIDE the Do callback, not inside it.
		// If called inside, the struct goes back to pool while Do's mutex is still held.
		// Another goroutine can get it, reset returnOnce, and corrupt the mutex state.
		var shouldReturn bool
		qc.returnOnce.Do(func() {
			shouldReturn = true
		})
		if shouldReturn {
			returnQueuedCommand(qc)
		}
	}
}

// broadcastResults sends successful results to all commands in a batch and returns them to the pool.
func broadcastResults(batch *BatchGroup, results []CommandResult) {
	for i, qc := range batch.commands {
		qc.ResultCh <- results[i]
		// Return to pool after sending result (uses Once to handle context cancellation races).
		// IMPORTANT: returnQueuedCommand must be called OUTSIDE the Do callback, not inside it.
		// If called inside, the struct goes back to pool while Do's mutex is still held.
		// Another goroutine can get it, reset returnOnce, and corrupt the mutex state.
		var shouldReturn bool
		qc.returnOnce.Do(func() {
			shouldReturn = true
		})
		if shouldReturn {
			returnQueuedCommand(qc)
		}
	}
}

// markRevisionsComplete marks allocated revisions as complete via the RevisionClient.
// Used in defer and retry cleanup to advance the watermark.
// Uses a background context since this may be called in cleanup paths where the
// original context is already cancelled.
func markRevisionsComplete(client RevisionClient, revisions []int64) {
	if client == nil || len(revisions) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := client.MarkComplete(ctx, revisions); err != nil {
		logger.Warn("Failed to mark revisions complete", "revisions", len(revisions), "error", err)
	}
}

// releaseAllocatedRange marks every revision in the inclusive [start, end] range complete.
// It materializes the range into a pooled slice because RevisionClient accepts
// explicit revision IDs.
func releaseAllocatedRange(client RevisionClient, start, end int64) {
	if client == nil || start <= 0 || end < start {
		return
	}
	count := int(end - start + 1)
	w := revisionRangeSlicePool.Get().(*[]int64)
	if cap(*w) < count {
		*w = make([]int64, 0, count)
	}
	revisions := (*w)[:count]
	for i := range revisions {
		revisions[i] = start + int64(i)
	}
	markRevisionsComplete(client, revisions)
	for i := range revisions {
		revisions[i] = 0
	}
	*w = revisions[:0]
	revisionRangeSlicePool.Put(w)
}

// cacheEventEntries collects and writes event cache entries after successful commit.
func (cq *CommandQueue) cacheEventEntries(store *Store, txn *Transaction, prefetchCacheWrites []CacheEntry) {
	if !store.IsCacheOpen() {
		return
	}

	// Collect event_id cache entries queued by Transaction.Commit()
	eventEntries := make([]struct {
		Key   int64
		Value []byte
	}, 0, len(txn.pendingCacheWrites)+len(prefetchCacheWrites))

	// Add event_id cache entries queued by Transaction.Commit()
	// These were previously written synchronously, causing lock contention
	for _, entry := range txn.pendingCacheWrites {
		eventEntries = append(eventEntries, struct {
			Key   int64
			Value []byte
		}{
			Key:   entry.Key,   // event ID
			Value: entry.Value, // Already serialized in Transaction.Commit
		})
	}

	// Add prefetch cache entries (event_id -> serialized event)
	// These were previously written synchronously in prefetchKeysFromEvents
	for _, entry := range prefetchCacheWrites {
		eventEntries = append(eventEntries, struct {
			Key   int64
			Value []byte
		}{
			Key:   entry.Key,   // event ID
			Value: entry.Value, // Already serialized in prefetchKeysFromEvents
		})
	}

	// Write to cache synchronously to ensure cache hits on subsequent batches
	if len(eventEntries) > 0 {
		if err := store.BatchSetInCache(eventEntries); err != nil {
			logger.Warn("Failed to cache events",
				"count", len(eventEntries),
				"error", err)
		} else {
			logger.Debug("Cached events",
				"txnEntries", len(txn.pendingCacheWrites),
				"prefetchEntries", len(prefetchCacheWrites),
				"totalEntries", len(eventEntries))
		}
		// MemCache is configured to copy values on Set, so we can safely return buffers to the pool.
		for _, entry := range eventEntries {
			returnSerializeBuffer(entry.Value)
		}
	}
}

// executeBatchGroup executes a group of non-conflicting commands in a single backend transaction
func (cq *CommandQueue) executeBatchGroup(batch *BatchGroup) func() {
	if len(batch.commands) == 0 {
		return nil
	}

	// Use cq.ctx as parent so shutdown cancellation propagates to all operations.
	// The timeout prevents infinite retries under sustained contention.
	ctx, cancel := context.WithTimeout(cq.ctx, cq.batchTimeout)
	defer cancel()

	// Check for shutdown (context may already be cancelled)
	if ctx.Err() != nil {
		broadcastError(batch, errors.New("command queue closed"))
		return nil
	}

	store := cq.server.store.(*Store)
	revisionClient := store.GetRevisionClient()

	// Track allocated revision range and whether it has been completed in the success path.
	var allocStart, allocEnd int64
	var allocated bool
	var revisionsCompleted bool

	// Cache prefetch results across retries to avoid redundant work.
	// Prefetch data is read-only metadata (version, create_revision, etc.) that
	// doesn't change during retries, so we can safely reuse it.
	// Declared before defer so the closure can capture it.
	var prefetched map[string]*PrefetchedData
	var prefetchCacheWrites []CacheEntry
	var prefetchDone bool

	defer func() {
		if r := recover(); r != nil {
			logger.Error("Panic in batch execution", "panic", r)
		}

		// Mark allocated revisions complete (advances watermark).
		// Skip if already done in the success path (which marks them complete
		// before broadcasting results, so clients see updated SafeRevision).
		if !revisionsCompleted && allocated {
			releaseAllocatedRange(revisionClient, allocStart, allocEnd)
		}

		// Return prefetched data to pool
		returnPrefetchedDataMap(prefetched)
	}()

	// Variables hoisted outside loop for use in success path
	var txn *Transaction
	var resultsWrapper *commandResultsWrapper
	var results []CommandResult
	var commitSucceeded bool

	// Retry loop for handling retriable errors (e.g., serialization conflicts)
	for retries := 0; retries < cq.maxRetries; retries++ {
		// Mark previous retry's revisions as complete before allocating new ones.
		// This advances the watermark for revisions that will never be committed.
		if retries > 0 {
			if allocated {
				releaseAllocatedRange(revisionClient, allocStart, allocEnd)
				allocated = false
				allocStart = 0
				allocEnd = 0
			}
			// Release previous results wrapper before acquiring new one
			releaseCommandResults(resultsWrapper)
		}

		// Create transaction without a fixed revision.
		// Each command sets its revision from the allocated batch range.
		var err error
		txn, err = store.BeginWithRevision(ctx, 0) // revision 0 = placeholder, will be set per-command
		if err != nil {
			broadcastError(batch, err)
			return nil // defer marks allocated revisions complete
		}

		// Prime the transaction cache with a batch get of all keys
		// This reduces N individual Get queries to 1 BatchGet query
		// Also pre-computes version data to eliminate per-command GetLatest() calls
		// Only do this once - reuse cached results on retries
		if !prefetchDone {
			prefetched, prefetchCacheWrites, err = cq.prefetchKeysIntoCache(ctx, store, txn, batch)
			if err != nil {
				// Rollback and send error to all commands in batch
				txn.Rollback(ctx)
				broadcastError(batch, err)
				return nil // defer marks allocated revisions complete
			}
			prefetchDone = true
		}

		// Store prefetched data in the transaction for commands to use
		txn.prefetchedData = prefetched

		logger.Debug("executing batch group",
			"commands", len(batch.commands),
			"prefetched_keys", len(prefetched),
			"retry", retries)

		// Allocate a contiguous revision range for the whole batch.
		allocStart, allocEnd, err = revisionClient.AllocateRevisions(ctx, len(batch.commands))
		if err != nil {
			txn.Rollback(ctx)
			broadcastError(batch, err)
			return nil // no revisions allocated to complete
		}
		allocated = true

		// Execute all commands in the batch using the SAME transaction.
		// Use pool to reduce allocations (wrapper tracks slice for proper return to pool)
		resultsWrapper, results = acquireCommandResults(len(batch.commands))
		var executeErr error

		for i, qc := range batch.commands {
			revision := allocStart + int64(i)

			txn.SetRevision(revision)
			result, err := qc.Command.Execute(qc.Ctx, txn, revision)
			if err != nil {
				executeErr = err
				break
			}
			results[i] = CommandResult{Result: result}
		}

		if executeErr != nil {
			txn.Rollback(ctx)
			if backend.IsRetriableError(executeErr) {
				logger.Debug("command execution hit retriable error, retrying",
					"num_commands", len(batch.commands),
					"retry", retries+1,
					"error", executeErr,
				)
				continue // retry with next iteration
			}
			// Non-retriable execution error
			broadcastError(batch, executeErr)
			return nil // defer marks allocated revisions complete
		}

		// Commit the transaction (which commits the backend transaction)
		if err := txn.Commit(ctx); err != nil {
			if backend.IsRetriableError(err) {
				// Rollback the old transaction before retrying.
				txn.Rollback(ctx)
				logger.Debug("command batch write conflict, retrying",
					"num_commands", len(batch.commands),
					"retry", retries+1, "revision", txn.Revision(),
				)
				continue // retry with next iteration
			}

			// Rollback for non-retriable errors.
			txn.Rollback(ctx)
			broadcastError(batch, err)
			return nil // defer marks allocated revisions complete
		}

		// Commit succeeded - exit retry loop
		commitSucceeded = true
		break
	}

	// Check if we exhausted all retries without success
	if !commitSucceeded {
		broadcastError(batch, rpctypes.ErrTooManyRequests)
		return nil // defer marks allocated revisions complete
	}

	// --- Success path ---

	// Compute which watch patterns match the written keys BEFORE advancing
	// the watermark. This is a pure in-memory operation against the
	// WatchRegistry (no I/O). The result is used by NotifyKeys to wake
	// only the watchers interested in these keys.
	var matchedPatterns map[string]struct{}
	if len(batch.keys) > 0 {
		writtenKeys := make([]string, 0, len(batch.keys))
		for k := range batch.keys {
			writtenKeys = append(writtenKeys, k)
		}
		matchedPatterns = cq.server.store.MatchWatchPatternKeys(writtenKeys)
	}

	// Advance watermark BEFORE broadcasting results to clients.
	// This ensures that a client doing an immediate follow-up Range sees
	// Header.Revision >= CreateRevision (SafeRevision has advanced).
	// markRevisionsComplete triggers notifySubscribers → watermarkSubscriber,
	// but watermarkSubscriber will skip the broadcast Notify() for this
	// advance because NotifyKeys (below) stores the safe revision first.
	releaseAllocatedRange(revisionClient, allocStart, allocEnd)
	revisionsCompleted = true

	// Wait for the watermark to reach this batch's max revision. When
	// concurrent batches run in parallel, batch B (rev 100) can commit
	// before batch A (rev 99), leaving SafeRevision at 98. The read path
	// caps results at SafeRevision, so without this wait the client's
	// immediate follow-up Get could miss its own write.
	maxAllocated := allocEnd
	if err := store.WaitForRevision(ctx, maxAllocated); err != nil {
		// Context cancelled (shutdown or batch timeout) — still send
		// results since the DB commit already succeeded.
		logger.WarnContext(ctx, "WaitForRevision interrupted after commit",
			"maxRevision", maxAllocated,
			"safeRevision", store.SafeRevision(),
			"error", err)
	}

	// Send results to each command
	broadcastResults(batch, results)

	// Return results slice to pool now that we're done with it
	releaseCommandResults(resultsWrapper)

	// Determine max revision for logging
	maxRevision := allocEnd

	if logger.IsDebug() {
		logger.Debug("Batch committed",
			"batchSize", len(batch.commands),
			"maxRevision", maxRevision,
			"allocatedCount", int(allocEnd-allocStart+1))
	}

	// Return post-commit work to be executed after the in-flight semaphore is released.
	// NotifyKeys wakes watchers (~1.5s with 10K watchers) and cacheEventEntries writes
	// to the event cache (~330ms). Neither needs the in-flight slot.
	return func() {
		if len(matchedPatterns) > 0 {
			cq.server.broadcaster.NotifyKeys(matchedPatterns)
		}
		cq.cacheEventEntries(store, txn, prefetchCacheWrites)
	}
}

// PrefetchedData holds pre-computed data for a key to avoid GetLatest() calls during execution
type PrefetchedData struct {
	Version        int64  // Current version (next write will be Version+1)
	CreateRevision int64  // Create revision to preserve
	ModRevision    int64  // Modification revision (for PrevKv)
	Lease          int64  // Lease ID
	EventID        int64  // Current event's ID (for PrevEventID)
	Value          []byte // Current value (for PrevKv)
}

// prefetchKeysIntoCache performs a batch get of all keys in the batch and populates the transaction cache.
// It also returns pre-computed version data for each key to eliminate GetLatest() calls during execution.
// Returns: prefetched data, pending cache writes, error
func (cq *CommandQueue) prefetchKeysIntoCache(ctx context.Context, store *Store, txn *Transaction, batch *BatchGroup) (map[string]*PrefetchedData, []CacheEntry, error) {
	// Collect all unique user keys from the batch and check if any command needs PrevKv
	// Use pooled map to reduce allocations
	userKeys := acquireUserKeysMap()
	defer releaseUserKeysMap(userKeys)

	needsPrevKv := false
	needsValue := false
	for _, qc := range batch.commands {
		// Check if this command needs PrevKv (requires value data)
		if qc.Command.NeedsPrevKv() {
			needsPrevKv = true
		}
		// Check if this command needs current value for comparison (e.g., Compare_VALUE)
		if qc.Command.NeedsValue() {
			needsValue = true
		}
		cmdKeys := qc.Command.Keys()
		// Use pre-converted keyStrings to avoid allocation per key when available
		for i, key := range cmdKeys {
			if len(key) == 0 {
				continue // Skip empty keys
			}
			// Use cached keyStrings if available (normal Submit path),
			// otherwise fall back to string conversion (direct test/internal use)
			var keyStr string
			if i < len(qc.keyStrings) {
				keyStr = qc.keyStrings[i]
			} else {
				keyStr = string(key)
			}
			userKeys[keyStr] = key
		}
	}

	if len(userKeys) == 0 {
		return make(map[string]*PrefetchedData), nil, nil
	}

	// Convert userKeys map to slice for batch query (use pooled slice)
	keysListWrapper := acquireKeysList(len(userKeys))
	defer releaseKeysList(keysListWrapper)
	for _, key := range userKeys {
		keysListWrapper.keys = append(keysListWrapper.keys, key)
	}
	keysList := keysListWrapper.keys

	// Fast path: If no commands need PrevKv or current values, use metadata-only query (no value transfer)
	if !needsPrevKv && !needsValue {
		return cq.prefetchMetadataOnly(ctx, txn.backendTxn, userKeys, keysList)
	}

	// Slow path: At least one command needs PrevKv, use full event fetch with caching
	// Call BatchGetLatestEventIDs - if it returns results, use event-based path
	eventIDs, err := txn.backendTxn.BatchGetLatestEventIDs(ctx, keysList)
	if err != nil {
		return nil, nil, err
	}

	// Use the event-based path (kv_events/kv_latest tables)
	return cq.prefetchKeysFromEvents(ctx, txn.backendTxn, userKeys, eventIDs)
}

// prefetchMetadataOnly uses a single join query to fetch only metadata (no values).
// This is the fast path when no commands in the batch need PrevKv.
// Returns: prefetched data, nil cache writes (metadata-only bypasses cache), error
func (cq *CommandQueue) prefetchMetadataOnly(ctx context.Context, txn backend.Txn, userKeys map[string][]byte, keysList [][]byte) (map[string]*PrefetchedData, []CacheEntry, error) {
	// Use BatchGetLatestMetadata for a single query returning only metadata
	metadata, err := txn.BatchGetLatestMetadata(ctx, keysList)
	if err != nil {
		return nil, nil, err
	}

	// Convert metadata to PrefetchedData (using pool to reduce allocations)
	prefetched := make(map[string]*PrefetchedData, len(metadata))
	for keyStr, meta := range metadata {
		// Skip tombstones (deleted keys)
		if meta.EventType == backend.EventTypeDelete {
			continue
		}
		pd := prefetchedDataPool.Get().(*PrefetchedData)
		pd.Version = meta.Version
		pd.CreateRevision = meta.CreateRevision
		pd.ModRevision = meta.ModRevision
		pd.Lease = meta.LeaseID
		pd.EventID = meta.EventID
		pd.Value = nil // No value in metadata-only path
		prefetched[keyStr] = pd
	}

	// Add "not found" markers for keys that weren't found (new keys)
	// This eliminates fallback GetLatest() calls in putWithLock
	for keyStr := range userKeys {
		if _, found := prefetched[keyStr]; !found {
			// Mark as "not found" - Version=0, CreateRevision=0 means new key
			pd := prefetchedDataPool.Get().(*PrefetchedData)
			pd.Version = 0
			pd.CreateRevision = 0
			pd.ModRevision = 0
			pd.Lease = 0
			pd.EventID = 0
			pd.Value = nil
			prefetched[keyStr] = pd
		}
	}

	// No cache writes for metadata-only path (we didn't fetch full events)
	return prefetched, nil, nil
}

// serializeEventHeaderSize is the fixed header size for serialized events
const serializeEventHeaderSize = 8 + 8 + 2 + 8 + 8 + 8 + 8 + 4 + 4 // 54 bytes

// serializeBuffer wraps a byte slice for proper pooling.
// Using a wrapper struct avoids the heap escape that occurs when returning *[]byte
// (pointer to local slice variable).
type serializeBuffer struct {
	data []byte
}

// serializeEventPool provides reusable buffers for event serialization.
// MemCache is configured to copy values on Set, so we can safely return buffers to the pool.
var serializeEventPool = sync.Pool{
	New: func() interface{} {
		// Allocate buffer with capacity of 1024 bytes to reduce pool misses.
		// Profile data shows many events exceed the previous 374 byte capacity,
		// causing new buffer allocations. 1024 covers most events while keeping
		// memory overhead reasonable.
		return &serializeBuffer{
			data: make([]byte, 0, eventSerializeBufferCap),
		}
	},
}

// backendEventPool provides reusable backend.Event structs to reduce allocations.
// The Key and Value slices are allocated fresh each time, but the struct shell is reused.
var backendEventPool = sync.Pool{
	New: func() interface{} {
		return &backend.Event{}
	},
}

// byteBufPools provides size-class bucketed pools for byte buffers used by
// deserializeEvent. Bucket sizes: 1KB, 4KB, 16KB, 64KB, 256KB, 1MB.
// Buffers larger than 1MB are not pooled.
var byteBufPools [6]sync.Pool

// byteBufSizes defines the size classes for the bucketed byte buffer pool.
var byteBufSizes = [6]int{1024, 4096, 16384, 65536, 262144, 1048576}

func init() {
	for i := range byteBufPools {
		size := byteBufSizes[i]
		byteBufPools[i].New = func() interface{} {
			buf := make([]byte, size)
			return &buf
		}
	}
}

// getBuf returns a byte buffer of at least the requested size from the pool.
// Returns nil if size exceeds the maximum pool bucket (1MB).
func getBuf(size int) []byte {
	for i, bucketSize := range byteBufSizes {
		if size <= bucketSize {
			bp := byteBufPools[i].Get().(*[]byte)
			return (*bp)[:size]
		}
	}
	// Too large to pool
	return make([]byte, size)
}

// putBuf returns a byte buffer to the appropriate pool bucket.
// Buffers larger than 1MB or nil buffers are ignored.
func putBuf(buf []byte) {
	if buf == nil {
		return
	}
	c := cap(buf)
	for i, bucketSize := range byteBufSizes {
		if c == bucketSize {
			buf = buf[:c]
			byteBufPools[i].Put(&buf)
			return
		}
	}
	// Not from our pool (wrong size or too large) — let GC handle it
}

// returnBackendEvent returns a backend.Event to the pool for reuse.
// The caller MUST NOT use the event after calling this function.
func returnBackendEvent(e *backend.Event) {
	if e == nil {
		return
	}
	// Return pooled byte buffer if present
	putBuf(e.PoolBuf)
	// Clear references to allow Key/Value to be GC'd
	e.Key = nil
	e.Value = nil
	e.PoolBuf = nil
	backendEventPool.Put(e)
}

// serializeEvent converts a backend.Event to a byte slice for caching.
// Format: [EventID:8][Revision:8][EventType:2][LeaseID:8][CreateRev:8][ModRev:8][Version:8][KeyLen:4][Key:...][ValueLen:4][Value:...]
// The returned buffer is from a pool and will be reused after SetInCache copies it.
// Caller must call returnSerializeBuffer after the data has been copied.
func serializeEvent(e *backend.Event) []byte {
	keyLen := len(e.Key)
	valueLen := len(e.Value)
	totalLen := serializeEventHeaderSize + keyLen + valueLen

	// Get buffer from pool via wrapper struct (avoids heap escape from *[]byte)
	sb := serializeEventPool.Get().(*serializeBuffer)
	buf := sb.data
	if cap(buf) < totalLen {
		// Need larger buffer - allocate new one
		buf = make([]byte, totalLen)
	} else {
		buf = buf[:totalLen]
	}
	// Wrapper is discarded here. The buffer is returned to caller, who will
	// call returnSerializeBuffer to create a new wrapper and return to pool.
	// This design handles buffer resizing correctly - the wrapper is just a
	// carrier to get/put buffers from the pool without *[]byte heap escape.

	var offset int
	binary.BigEndian.PutUint64(buf[offset:], uint64(e.EventID))
	offset += 8
	binary.BigEndian.PutUint64(buf[offset:], uint64(e.Revision))
	offset += 8
	binary.BigEndian.PutUint16(buf[offset:], uint16(e.EventType))
	offset += 2
	binary.BigEndian.PutUint64(buf[offset:], uint64(e.LeaseID))
	offset += 8
	binary.BigEndian.PutUint64(buf[offset:], uint64(e.CreateRevision))
	offset += 8
	binary.BigEndian.PutUint64(buf[offset:], uint64(e.ModRevision))
	offset += 8
	binary.BigEndian.PutUint64(buf[offset:], uint64(e.Version))
	offset += 8
	binary.BigEndian.PutUint32(buf[offset:], uint32(keyLen))
	offset += 4
	copy(buf[offset:], e.Key)
	offset += keyLen
	binary.BigEndian.PutUint32(buf[offset:], uint32(valueLen))
	offset += 4
	copy(buf[offset:], e.Value)

	return buf
}

// returnSerializeBuffer returns a serialization buffer to the pool.
// Call this after the data has been copied (e.g., after SetInCache).
// Note: serializeEvent already returns the wrapper to the pool after use,
// so this function creates a new wrapper for the buffer. This is safe because
// MemCache copies values on Set, so the original wrapper is no longer needed.
func returnSerializeBuffer(buf []byte) {
	if cap(buf) <= maxPoolBufferSizeThreshold { // Don't pool very large buffers
		sb := &serializeBuffer{data: buf[:0]}
		serializeEventPool.Put(sb)
	}
}

// deserializeEvent converts a byte slice back to a backend.Event.
// The returned event is from a pool. Callers should call returnBackendEvent()
// when done to return it to the pool for reuse.
// Allocates a single buffer for Key+Value to reduce allocations from 2 to 1.
func deserializeEvent(data []byte) *backend.Event {
	if len(data) < 54 { // minimum header size
		return nil
	}

	var offset int
	e := backendEventPool.Get().(*backend.Event)

	e.EventID = int64(binary.BigEndian.Uint64(data[offset:]))
	offset += 8
	e.Revision = int64(binary.BigEndian.Uint64(data[offset:]))
	offset += 8
	e.EventType = backend.EventType(binary.BigEndian.Uint16(data[offset:]))
	offset += 2
	e.LeaseID = int64(binary.BigEndian.Uint64(data[offset:]))
	offset += 8
	e.CreateRevision = int64(binary.BigEndian.Uint64(data[offset:]))
	offset += 8
	e.ModRevision = int64(binary.BigEndian.Uint64(data[offset:]))
	offset += 8
	e.Version = int64(binary.BigEndian.Uint64(data[offset:]))
	offset += 8

	keyLen := int(binary.BigEndian.Uint32(data[offset:]))
	offset += 4
	if offset+keyLen > len(data) {
		backendEventPool.Put(e)
		return nil
	}

	// Read valueLen before allocating to get total size needed
	valueOffset := offset + keyLen
	if valueOffset+4 > len(data) {
		backendEventPool.Put(e)
		return nil
	}
	valueLen := int(binary.BigEndian.Uint32(data[valueOffset:]))
	if valueOffset+4+valueLen > len(data) {
		backendEventPool.Put(e)
		return nil
	}

	// Use pooled buffer for both Key and Value to reduce GC pressure
	totalLen := keyLen + valueLen
	if totalLen > 0 {
		combined := getBuf(totalLen)
		copy(combined[:keyLen], data[offset:offset+keyLen])
		e.Key = combined[:keyLen]

		if valueLen > 0 {
			copy(combined[keyLen:totalLen], data[valueOffset+4:valueOffset+4+valueLen])
			e.Value = combined[keyLen:totalLen]
		} else {
			e.Value = nil
		}
		e.PoolBuf = combined[:totalLen]
	} else {
		e.Key = nil
		e.Value = nil
	}

	return e
}

// CacheEntry holds a key-value pair for async cache writes
type CacheEntry struct {
	Key   int64 // event ID
	Value []byte
}

// prefetchKeysFromEvents uses split queries with event_id caching for efficient prefetch.
// This works with any backend that supports event-based storage (kv_events/kv_latest tables).
// Step 1: Batch check bitcache for all event_ids
// Step 2: Query kv_events only for cache misses
// Step 3: Queue cache writes for async processing and build PrefetchedData
// Returns: prefetched data, pending cache writes, error
func (cq *CommandQueue) prefetchKeysFromEvents(ctx context.Context, txn backend.Txn, userKeys map[string][]byte, keyToEventID map[string]int64) (map[string]*PrefetchedData, []CacheEntry, error) {
	// Step 1: Batch check bitcache for all event_ids
	store := cq.server.store.(*Store)
	events := make(map[string]*backend.Event, len(keyToEventID))
	missingEventIDs := make([]int64, 0, len(keyToEventID))
	eventIDToKey := make(map[int64]string, len(keyToEventID)) // To map results back to keys

	// Collect all event IDs for batch lookup
	// Pre-allocate with exact size to avoid append reallocation
	n := len(keyToEventID)
	eventIDs := make([]int64, n)
	keyStrings := make([]string, n)
	i := 0
	for keyStr, eventID := range keyToEventID {
		eventIDs[i] = eventID
		keyStrings[i] = keyStr
		i++
	}

	// Single batch cache lookup instead of individual Get() calls
	cachedValues, found := store.BatchGetFromCache(eventIDs)

	cacheHits := 0
	for i, eventID := range eventIDs {
		keyStr := keyStrings[i]
		if found[i] {
			// Deserialize cached event
			event := deserializeEvent(cachedValues[i])
			if event != nil {
				events[keyStr] = event
				cacheHits++
				continue
			}
		}
		// Cache miss - need to fetch from DB
		missingEventIDs = append(missingEventIDs, eventID)
		eventIDToKey[eventID] = keyStr
	}

	// Step 2: Batch fetch missing events from kv_events
	// Queue cache writes for async processing (instead of sync SetInCache)
	var pendingCacheWrites []CacheEntry
	if len(missingEventIDs) > 0 {
		fetchedEvents, err := txn.BatchGetEventsByIDs(ctx, missingEventIDs)
		if err != nil {
			logger.Debug("prefetch events: BatchGetEventsByIDs error",
				"error", err)
			return nil, nil, err
		}

		// Pre-allocate pending cache writes if we have a cache
		if store.IsCacheOpen() {
			pendingCacheWrites = make([]CacheEntry, 0, len(fetchedEvents))
		}

		// Add to events map and queue cache writes
		for eventID, event := range fetchedEvents {
			keyStr := eventIDToKey[eventID]
			events[keyStr] = event

			// Queue for async caching (instead of sync SetInCache)
			if store.IsCacheOpen() {
				pendingCacheWrites = append(pendingCacheWrites, CacheEntry{
					Key:   eventID,
					Value: serializeEvent(event),
				})
			}
		}
	}

	// Step 3: Convert backend.Event to PrefetchedData (using pool to reduce allocations)
	// We must copy event.Value because returnBackendEvent returns the pooled byte buffer.
	prefetched := make(map[string]*PrefetchedData, len(events))
	for keyStr, event := range events {
		// Skip tombstones (deleted keys) but still return event to pool
		if event.EventType == backend.EventTypeDelete {
			returnBackendEvent(event)
			continue
		}
		pd := prefetchedDataPool.Get().(*PrefetchedData)
		pd.Version = event.Version
		pd.CreateRevision = event.CreateRevision
		pd.ModRevision = event.ModRevision
		pd.Lease = event.LeaseID
		pd.EventID = event.EventID // Use EventID for PrevEventID
		pd.Value = append([]byte(nil), event.Value...)
		prefetched[keyStr] = pd
		// Return event to pool after extracting data
		returnBackendEvent(event)
	}

	// Add "not found" markers for keys that weren't found (new keys)
	// This eliminates fallback GetLatest() calls in putWithLock
	notFoundCount := 0
	for keyStr := range userKeys {
		if _, found := prefetched[keyStr]; !found {
			// Mark as "not found" - Version=0, CreateRevision=0 means new key
			pd := prefetchedDataPool.Get().(*PrefetchedData)
			pd.Version = 0
			pd.CreateRevision = 0
			pd.ModRevision = 0
			pd.Lease = 0
			pd.EventID = 0
			pd.Value = nil
			prefetched[keyStr] = pd
			notFoundCount++
		}
	}

	return prefetched, pendingCacheWrites, nil
}

// cacheWorker processes cache operations in the background
func (cq *CommandQueue) cacheWorker() {
	defer cq.cacheWg.Done()

	store, ok := cq.server.store.(*Store)
	if !ok {
		logger.Warn("Cache worker: store type assertion failed, draining channel")
		for range cq.cacheCh {
			// Discard
		}
		return
	}
	if !store.IsCacheOpen() {
		logger.Warn("Cache worker: cache is not open, draining channel")
		for range cq.cacheCh {
			// Discard
		}
		return
	}

	// Reusable buffer for batching multiple channel reads
	batchBuffer := make([]struct {
		Key   int64
		Value []byte
	}, 0, 10000) // Pre-allocate for large batches

	for eventEntries := range cq.cacheCh {
		if len(eventEntries) == 0 {
			continue
		}

		// Start with the first batch
		batchBuffer = append(batchBuffer[:0], eventEntries...)

		// Drain up to current channel length to batch writes
		// Snapshot length to avoid infinite loop as channel is constantly filled
		toDrain := len(cq.cacheCh)
	drainLoop:
		for i := 0; i < toDrain; i++ {
			select {
			case moreEntries := <-cq.cacheCh:
				if len(moreEntries) > 0 {
					batchBuffer = append(batchBuffer, moreEntries...)
				}
			default:
				// Fewer items than expected, stop
				break drainLoop
			}
		}

		// Batch cache all accumulated events in one operation
		if len(batchBuffer) > 0 {
			if err := store.BatchSetInCache(batchBuffer); err != nil {
				// Log error but don't fail - caching is best-effort
				logger.Warn("Failed to batch cache events in cache worker",
					"count", len(batchBuffer),
					"error", err)
			} else {
				logger.Info("Cache worker wrote events",
					"count", len(batchBuffer))
			}
		}
	}
}

// metricsLogger periodically logs command queue metrics
func (cq *CommandQueue) metricsLogger() {
	defer cq.metricsWg.Done()

	ticker := time.NewTicker(commandQueueMetricsIntervalSec * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-cq.ctx.Done():
			return
		case <-ticker.C:
			cq.logMetrics()
		}
	}
}

// logMetrics logs the current metrics snapshot
func (cq *CommandQueue) logMetrics() {
	now := time.Now()
	m := cq.metrics

	// Read current counters
	batches := m.batchesExecuted.Load()
	commands := m.commandsProcessed.Load()
	keyOverlaps := m.keyOverlapWaits.Load()
	semWaits := m.semaphoreWaits.Load()
	semWaitNs := m.totalSemWaitNs.Load()
	execNs := m.totalExecTimeNs.Load()
	drainFlushes := m.drainFlushes.Load()
	timerFlushes := m.timerFlushes.Load()
	sizeFlushes := m.sizeFlushes.Load()
	conflictFlushes := m.conflictFlushes.Load()

	// Calculate deltas since last snapshot
	elapsed := now.Sub(m.lastTime).Seconds()
	if elapsed <= 0 {
		return
	}

	deltaBatches := batches - m.lastBatches
	deltaCommands := commands - m.lastCommands
	deltaSemWaitNs := semWaitNs - m.lastSemWaitNs
	deltaExecNs := execNs - m.lastExecNs
	deltaDrainFlushes := drainFlushes - m.lastDrainFlushes
	deltaTimerFlushes := timerFlushes - m.lastTimerFlushes
	deltaSizeFlushes := sizeFlushes - m.lastSizeFlushes
	deltaConflictFlushes := conflictFlushes - m.lastConflictFlushes

	// Calculate rates
	batchesPerSec := float64(deltaBatches) / elapsed
	commandsPerSec := float64(deltaCommands) / elapsed

	// Calculate averages
	var avgBatchSize float64
	if deltaBatches > 0 {
		avgBatchSize = float64(deltaCommands) / float64(deltaBatches)
	}

	var keyOverlapPct float64
	if deltaBatches > 0 {
		keyOverlapPct = float64(keyOverlaps-m.lastBatches) / float64(deltaBatches) * 100
		if keyOverlapPct < 0 {
			keyOverlapPct = 0
		}
	}

	var avgSemWaitMs float64
	if semWaits > 0 {
		avgSemWaitMs = float64(deltaSemWaitNs) / float64(semWaits-m.lastBatches) / 1e6
		if avgSemWaitMs < 0 {
			avgSemWaitMs = 0
		}
	}

	var avgExecTimeMs float64
	if deltaBatches > 0 {
		avgExecTimeMs = float64(deltaExecNs) / float64(deltaBatches) / 1e6
	}

	// Build flush trigger breakdown
	totalFlushes := deltaDrainFlushes + deltaTimerFlushes + deltaSizeFlushes + deltaConflictFlushes
	var flushTrigger string
	if totalFlushes > 0 {
		flushTrigger = fmt.Sprintf("drain=%d%% timer=%d%% size=%d%% conflict=%d%%",
			deltaDrainFlushes*100/totalFlushes,
			deltaTimerFlushes*100/totalFlushes,
			deltaSizeFlushes*100/totalFlushes,
			deltaConflictFlushes*100/totalFlushes,
		)
	} else {
		flushTrigger = "none"
	}

	// Update last snapshot
	m.lastBatches = batches
	m.lastCommands = commands
	m.lastSemWaitNs = semWaitNs
	m.lastExecNs = execNs
	m.lastDrainFlushes = drainFlushes
	m.lastTimerFlushes = timerFlushes
	m.lastSizeFlushes = sizeFlushes
	m.lastConflictFlushes = conflictFlushes
	m.lastTime = now

	// Skip logging if no activity
	if deltaBatches == 0 && deltaCommands == 0 {
		return
	}

	// Log command queue stats
	logger.Info("CommandQueue stats",
		"batches/s", fmt.Sprintf("%.1f", batchesPerSec),
		"commands/s", fmt.Sprintf("%.1f", commandsPerSec),
		"avgBatch", fmt.Sprintf("%.1f", avgBatchSize),
		"keyOverlap%", fmt.Sprintf("%.1f", keyOverlapPct),
		"semWait", fmt.Sprintf("%.2fms", avgSemWaitMs),
		"execTime", fmt.Sprintf("%.2fms", avgExecTimeMs),
		"flushTrigger", flushTrigger,
	)

	// Log connection pool stats if available
	cq.logPoolStats()
}

// logPoolStats logs the postgres connection pool statistics
func (cq *CommandQueue) logPoolStats() {
	store, ok := cq.server.store.(*Store)
	if !ok {
		return
	}

	backend, ok := store.backend.(*postgres.Backend)
	if !ok {
		return
	}

	writeStats, readStats := backend.PoolStats()

	logger.Info("WritePool",
		"total", writeStats.TotalConns(),
		"inUse", writeStats.AcquiredConns(),
		"idle", writeStats.IdleConns(),
		"acquireCount", writeStats.AcquireCount(),
		"acquireDuration", fmt.Sprintf("%.2fms", float64(writeStats.AcquireDuration().Nanoseconds())/1e6),
	)

	logger.Info("ReadPool",
		"total", readStats.TotalConns(),
		"inUse", readStats.AcquiredConns(),
		"idle", readStats.IdleConns(),
		"acquireCount", readStats.AcquireCount(),
		"acquireDuration", fmt.Sprintf("%.2fms", float64(readStats.AcquireDuration().Nanoseconds())/1e6),
	)

	if watchStats := backend.WatchPoolStats(); watchStats != nil {
		logger.Info("WatchPool",
			"total", watchStats.TotalConns(),
			"inUse", watchStats.AcquiredConns(),
			"idle", watchStats.IdleConns(),
			"acquireCount", watchStats.AcquireCount(),
			"acquireDuration", fmt.Sprintf("%.2fms", float64(watchStats.AcquireDuration().Nanoseconds())/1e6),
		)
	}

	if leaseStats := backend.LeasePoolStats(); leaseStats != nil {
		logger.Info("LeasePool",
			"total", leaseStats.TotalConns(),
			"inUse", leaseStats.AcquiredConns(),
			"idle", leaseStats.IdleConns(),
			"acquireCount", leaseStats.AcquireCount(),
			"acquireDuration", fmt.Sprintf("%.2fms", float64(leaseStats.AcquireDuration().Nanoseconds())/1e6),
		)
	}
}

// summarizeInts returns a compact string representation of an int slice
func summarizeInts(vals []int) string {
	if len(vals) == 0 {
		return "[]"
	}
	if len(vals) <= 8 {
		// Show all values for small slices
		var parts []string
		for _, v := range vals {
			parts = append(parts, strconv.Itoa(v))
		}
		return "[" + strings.Join(parts, ",") + "]"
	}
	// For large slices, show first 4 and last 4
	var parts []string
	for _, v := range vals[:4] {
		parts = append(parts, strconv.Itoa(v))
	}
	parts = append(parts, "...")
	for _, v := range vals[len(vals)-4:] {
		parts = append(parts, strconv.Itoa(v))
	}
	return "[" + strings.Join(parts, ",") + "]"
}

// PutCommand implements Command for Put operations
type PutCommand struct {
	server  *Server
	request *etcdserverpb.PutRequest
	keys    [][]byte // Cached keys slice to avoid allocation on each Keys() call
}

func (c *PutCommand) Execute(ctx context.Context, txn *Transaction, revision int64) (interface{}, error) {
	return c.server.putWithLock(ctx, txn, c.request, revision)
}

func (c *PutCommand) Keys() [][]byte {
	if c.keys != nil {
		return c.keys // Return cached slice, no allocation
	}
	// Fallback for direct struct creation (e.g., in tests)
	return [][]byte{c.request.Key}
}

func (c *PutCommand) Type() string {
	return "Put"
}

func (c *PutCommand) NeedsPrevKv() bool {
	return c.request.PrevKv
}

func (c *PutCommand) NeedsValue() bool {
	return false
}

// DeleteRangeCommand implements Command for DeleteRange operations
type DeleteRangeCommand struct {
	server  *Server
	request *etcdserverpb.DeleteRangeRequest
	keys    [][]byte // Cached keys slice to avoid allocation on each Keys() call
}

// NewDeleteRangeCommand creates a new DeleteRange command
func NewDeleteRangeCommand(server *Server, request *etcdserverpb.DeleteRangeRequest) *DeleteRangeCommand {
	// Pre-compute keys once at creation
	var keys [][]byte
	if len(request.RangeEnd) == 0 {
		keys = [][]byte{request.Key}
	} else {
		// For range deletes, include both key and rangeEnd to indicate range conflict
		keys = [][]byte{request.Key, request.RangeEnd}
	}
	return &DeleteRangeCommand{
		server:  server,
		request: request,
		keys:    keys,
	}
}

func (c *DeleteRangeCommand) Execute(ctx context.Context, txn *Transaction, revision int64) (interface{}, error) {
	return c.server.executeDeleteRangeInTxn(ctx, txn, c.request, revision)
}

func (c *DeleteRangeCommand) Keys() [][]byte {
	if c.keys != nil {
		return c.keys // Return cached slice, no allocation
	}
	// Fallback for direct struct creation (e.g., in tests)
	if len(c.request.RangeEnd) == 0 {
		return [][]byte{c.request.Key}
	}
	return [][]byte{c.request.Key, c.request.RangeEnd}
}

func (c *DeleteRangeCommand) Type() string {
	return "DeleteRange"
}

func (c *DeleteRangeCommand) NeedsPrevKv() bool {
	return c.request.PrevKv
}

func (c *DeleteRangeCommand) NeedsValue() bool {
	return false
}

// TxnCommand implements Command for Txn operations
type TxnCommand struct {
	server  *Server
	request *etcdserverpb.TxnRequest
	keys    [][]byte // Cached keys slice to avoid allocation on each Keys() call
}

// NewTxnCommand creates a new Txn command
func NewTxnCommand(server *Server, request *etcdserverpb.TxnRequest) *TxnCommand {
	cmd := &TxnCommand{
		server:  server,
		request: request,
	}
	// Pre-compute keys once at creation
	cmd.keys = cmd.computeKeys()
	return cmd
}

func (c *TxnCommand) Execute(ctx context.Context, txn *Transaction, revision int64) (interface{}, error) {
	currentRevision := c.server.store.Revision()
	hdr := newResponseHeaderRevision(c.server.clusterInfo, currentRevision)

	// Evaluate all comparisons
	succeeded := true
	for _, cmp := range c.request.Compare {
		result, _, err := c.server.evaluateComparisonWithDetails(ctx, txn, cmp)
		if err != nil {
			return nil, err
		}
		if !result {
			succeeded = false
			break
		}
	}

	// Choose operations to execute based on comparison results
	var operations []*etcdserverpb.RequestOp
	if succeeded {
		operations = c.request.Success
	} else {
		operations = c.request.Failure
	}

	// Check if any operations will modify state (PUT or DELETE)
	hasWriteOperations := false
	for _, op := range operations {
		switch op.Request.(type) {
		case *etcdserverpb.RequestOp_RequestPut, *etcdserverpb.RequestOp_RequestDeleteRange:
			hasWriteOperations = true
		case *etcdserverpb.RequestOp_RequestTxn:
			// For nested transactions, we need to check recursively
			// For now, we'll be conservative and assume they might have writes
			hasWriteOperations = true
		}
	}

	// Only increment revision if there are write operations
	var revisionToUse int64
	if hasWriteOperations {
		revisionToUse = revision
	} else {
		revisionToUse = currentRevision
	}

	// Execute the operations
	responses := make([]*etcdserverpb.ResponseOp, 0, len(operations))
	for _, op := range operations {
		resp, err := c.server.executeOperation(ctx, txn, op, revisionToUse)
		if err != nil {
			return nil, err
		}
		responses = append(responses, resp)
	}

	// Update header with final revision
	hdr.Revision = revisionToUse

	response := &etcdserverpb.TxnResponse{
		Header:    hdr,
		Succeeded: succeeded,
		Responses: responses,
	}

	return response, nil
}

func (c *TxnCommand) Keys() [][]byte {
	if c.keys != nil {
		return c.keys // Return cached slice, no allocation
	}
	// Fallback for direct struct creation (e.g., in tests)
	return c.computeKeys()
}

// computeKeys collects all unique keys from Compare, Success and Failure operations.
// Compare keys are included so they are prefetched, eliminating redundant DB queries
// during compare evaluation.
func (c *TxnCommand) computeKeys() [][]byte {
	keys := make(map[string]struct{})
	// Include compare keys so they are prefetched
	for _, cmp := range c.request.Compare {
		if len(cmp.Key) > 0 {
			keys[string(cmp.Key)] = struct{}{}
		}
	}
	c.collectKeys(c.request.Success, keys)
	c.collectKeys(c.request.Failure, keys)

	result := make([][]byte, 0, len(keys))
	for key := range keys {
		result = append(result, []byte(key))
	}
	return result
}

func (c *TxnCommand) collectKeys(operations []*etcdserverpb.RequestOp, keys map[string]struct{}) {
	for _, op := range operations {
		switch req := op.Request.(type) {
		case *etcdserverpb.RequestOp_RequestPut:
			keys[string(req.RequestPut.Key)] = struct{}{}
		case *etcdserverpb.RequestOp_RequestDeleteRange:
			keys[string(req.RequestDeleteRange.Key)] = struct{}{}
			if len(req.RequestDeleteRange.RangeEnd) > 0 {
				keys[string(req.RequestDeleteRange.RangeEnd)] = struct{}{}
			}
		case *etcdserverpb.RequestOp_RequestTxn:
			c.collectKeys(req.RequestTxn.Success, keys)
			c.collectKeys(req.RequestTxn.Failure, keys)
		}
	}
}

func (c *TxnCommand) Type() string {
	return "Txn"
}

func (c *TxnCommand) NeedsPrevKv() bool {
	return c.checkPrevKvInOperations(c.request.Success) || c.checkPrevKvInOperations(c.request.Failure)
}

// NeedsValue returns true if any Compare predicate targets the key's value,
// which requires the full event prefetch path to populate PrefetchedData.Value.
func (c *TxnCommand) NeedsValue() bool {
	for _, cmp := range c.request.Compare {
		if cmp.Target == etcdserverpb.Compare_VALUE {
			return true
		}
	}
	return false
}

// checkPrevKvInOperations recursively checks if any operation in the list needs PrevKv
func (c *TxnCommand) checkPrevKvInOperations(operations []*etcdserverpb.RequestOp) bool {
	for _, op := range operations {
		switch req := op.Request.(type) {
		case *etcdserverpb.RequestOp_RequestPut:
			if req.RequestPut.PrevKv {
				return true
			}
		case *etcdserverpb.RequestOp_RequestDeleteRange:
			if req.RequestDeleteRange.PrevKv {
				return true
			}
		case *etcdserverpb.RequestOp_RequestTxn:
			// Check nested transaction recursively
			if c.checkPrevKvInOperations(req.RequestTxn.Success) || c.checkPrevKvInOperations(req.RequestTxn.Failure) {
				return true
			}
		}
	}
	return false
}

// Helper function to check if keys overlap (for range operations)
func keysOverlap(keys1, keys2 [][]byte) bool {
	for _, k1 := range keys1 {
		for _, k2 := range keys2 {
			if bytes.Equal(k1, k2) {
				return true
			}
		}
	}
	return false
}
