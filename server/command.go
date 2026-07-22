// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"errors"
	"fmt"
	"math/bits"
	"math/rand"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/backend/postgres"
	"github.com/Azure/dovetail/pkg/logger"

	"github.com/Azure/dovetail/pkg/etcderrors"
	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
)

const (
	// Command queue configuration
	commandQueueMaxRetries = 10 // Maximum number of retries for write conflicts

	// Default batch configuration (used when Options doesn't specify values)
	defaultWriteBatchSize   = 1000 // Maximum number of commands per batch (larger = better throughput, amortizes Pebble commit overhead)
	defaultWriteBatchWaitMs = 10   // Maximum milliseconds to wait before flushing a batch

	// Metrics logging interval
	commandQueueMetricsIntervalSec = 10

	// maxInFlightBatchesPerExecutor limits concurrent in-flight batches per executor
	// to prevent connection pool exhaustion. With 8 executors and 10 in-flight batches
	// each, max concurrent batches = 80, within the default write pool of 100.
	maxInFlightBatchesPerExecutor = 10

	// commitSkewRevisionWindow limits how far ahead a completed batch may publish
	// revisions beyond the current visible revision before briefly waiting for older
	// batches to catch up. This reduces large prefix holes without serializing execution.
	commitSkewRevisionWindow = int64(128)

	// commitSkewMaxWait bounds how long a completed batch may wait for the visible
	// revision to advance before publishing anyway.
	commitSkewMaxWait = 2 * time.Millisecond

	// slowCommitThreshold is the batch-commit duration above which we log a
	// warning. A commit this slow holds the batch's allocated revisions unmarked,
	// stalling the contiguous watermark (and every writer behind it). Logging
	// these makes it possible to attribute watermark stalls to backend commit
	// latency (e.g. row-lock waits) rather than in-process scheduling.
	slowCommitThreshold = 250 * time.Millisecond

	// goSchedThreshold is the batch size below which the drain loop yields the CPU
	// once via runtime.Gosched() before flushing. This gives in-flight Submit() calls
	// a chance to enqueue their commands, improving batch sizes under moderate load.
	// Inspired by gRPC-Go's loopyWriter pattern. Only one yield per drain cycle.
	goSchedThreshold = 8

	// batchExecutionTimeout is the context timeout for executing a single batch group.
	// Prevents infinite retries under sustained contention.
	batchExecutionTimeout = 30 * time.Second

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

// keysListWrapper provides reusable [][]byte slices for prefetch keysList to reduce allocations.
// Using a wrapper struct ensures proper pooling (avoids pointer-to-local-slice issues).
type keysListWrapper struct {
	keys [][]byte
	strs []string // parallel key strings (same order as keys), for not-found markers
}

// keysListPool provides reusable keysListWrapper structs.
var keysListPool = sync.Pool{
	New: func() interface{} {
		return &keysListWrapper{
			keys: make([][]byte, 0, defaultWriteBatchSize),
			strs: make([]string, 0, defaultWriteBatchSize),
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
	if cap(w.strs) < capacity {
		w.strs = make([]string, 0, capacity)
	} else {
		w.strs = w.strs[:0]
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
	for i := range w.strs {
		w.strs[i] = ""
	}
	w.keys = w.keys[:0]
	w.strs = w.strs[:0]
	keysListPool.Put(w)
}

// returnPrefetchedDataMap returns all PrefetchedData in a map to the pool.
func returnPrefetchedDataMap(m map[string]*PrefetchedData) {
	if m == nil {
		return
	}
	for _, pd := range m {
		returnPrefetchedData(pd)
	}
	clear(m)
	prefetchedMapPool.Put(m)
}

// prefetchedMapPool reuses the per-batch prefetched result map to reduce
// allocation/GC on the write hot path.
var prefetchedMapPool = sync.Pool{
	New: func() interface{} {
		return make(map[string]*PrefetchedData, defaultWriteBatchSize)
	},
}

// acquirePrefetchedMap returns a cleared prefetched map from the pool.
func acquirePrefetchedMap() map[string]*PrefetchedData {
	return prefetchedMapPool.Get().(map[string]*PrefetchedData)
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
// Default is 8 for balanced parallelism with connection pool. Set to 1 to serialize writes for debugging.
func getCommandQueueNumExecutors(opts *Options) int {
	if opts != nil && opts.WriteExecutors >= 1 {
		return opts.WriteExecutors
	}
	return 8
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

	// Batch processing configuration
	maxBatchSize   int
	maxBatchWaitMs int
	timerFlushMode bool
	batchTimeout   time.Duration // Context timeout for executing a single batch group

	commitSkew commitSkewControl

	// Global per-key ownership tracking for cross-executor write serialization.
	// Writes are routed to executors by their FIRST key only, so a multi-key
	// command touching {A,B} (or a single-key write to B) can land on different
	// executors and issue concurrent writes to the same kv_latest row, colliding
	// on the Postgres row lock. Tracking key ownership globally (not per-executor)
	// lets any batch wait for the in-flight batch that currently owns each of its
	// keys, regardless of executor, so same-key writes serialize in-process —
	// before revision allocation, so a waiting batch holds no revision and never
	// stalls the contiguous watermark.
	//
	// The map is SHARDED across activeKeyShardCount stripes to avoid a single
	// global mutex becoming a convoy point: under watcher-driven Go-scheduler
	// pressure, an executor preempted while holding one global lock would stall
	// every other executor's register/release. A batch locks only the shards its
	// keys hash to, always in ascending shard order (deadlock-free), so it remains
	// atomic across the batch's keys while disjoint batches proceed in parallel.
	keyShards [activeKeyShardCount]keyShard

	// Metrics tracking
	metrics *CommandQueueMetrics

	// Shutdown
	ctx        context.Context
	cancel     context.CancelFunc
	executorWg sync.WaitGroup // WaitGroup for executors only
	metricsWg  sync.WaitGroup // WaitGroup for metrics logger
}

type commitSkewControl struct {
	window  int64
	maxWait time.Duration
}

// Executor represents one independent executor with its own batch
type Executor struct {
	id      int
	queue   *CommandQueue
	inputCh chan *QueuedCommand
	batch   *BatchGroup
	batchMu sync.Mutex
	ctx     context.Context

	// Semaphore to limit concurrent in-flight batches per executor.
	// This creates backpressure when the connection pool is exhausted,
	// preventing unbounded goroutine accumulation waiting for DB connections.
	inFlightSem chan struct{}

	// flushBatchFn is set only by focused executor-loop tests.
	flushBatchFn func()
}

// inFlightBatch tracks a batch currently being executed
type inFlightBatch struct {
	keys map[string]struct{}
	done chan struct{}
}

// NewCommandQueue creates a new command queue with round-robin distribution
func NewCommandQueue(s *Server, maxBatchSize, maxBatchWaitMs int) *CommandQueue {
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
	maxInflight := maxInFlightBatchesPerExecutor
	batchTimeout := batchExecutionTimeout
	commitSkewWindow := commitSkewRevisionWindow
	commitSkewMaxWaitDuration := commitSkewMaxWait
	if s.opts != nil {
		if s.opts.WriteMaxRetries > 0 {
			maxRetries = s.opts.WriteMaxRetries
		}
		if s.opts.WriteMaxInflightBatches > 0 {
			maxInflight = s.opts.WriteMaxInflightBatches
		}
		if s.opts.WriteBatchTimeout > 0 {
			batchTimeout = s.opts.WriteBatchTimeout
		}
		if s.opts.WriteCommitSkewWindow > 0 {
			commitSkewWindow = s.opts.WriteCommitSkewWindow
		}
		if s.opts.WriteCommitSkewMaxWait > 0 {
			commitSkewMaxWaitDuration = s.opts.WriteCommitSkewMaxWait
		}
	}

	cq := &CommandQueue{
		server:         s,
		maxRetries:     maxRetries,
		maxBatchSize:   maxBatchSize,
		maxBatchWaitMs: maxBatchWaitMs,
		timerFlushMode: s.opts != nil && s.opts.WriteTimerFlushMode,
		ctx:            ctx,
		cancel:         cancel,
		metrics: &CommandQueueMetrics{
			lastTime: time.Now(),
		},
		batchTimeout: batchTimeout,
		commitSkew: commitSkewControl{
			window:  commitSkewWindow,
			maxWait: commitSkewMaxWaitDuration,
		},
	}
	// With WatermarkManager, transactions commit independently and visibility
	// is controlled by the database-backed watermark. No commit ordering needed.

	// Create independent executors
	// Keep this small to avoid overwhelming the backend and reduce deadlock potential
	numExecutors := getCommandQueueNumExecutors(s.opts)
	cq.executors = make([]*Executor, numExecutors)

	// Global key-ownership map, sharded to avoid a single-mutex convoy. Size each
	// shard for its share of the worst-case concurrently in-flight batch keys.
	cq.initKeyShards((numExecutors*cq.maxBatchSize*maxInflight)/activeKeyShardCount + 1)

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
	// With 8 executors and 10 in-flight batches each, max concurrent batches = 80,
	// which fits within the default write pool of 100 connections.

	for i := 0; i < numExecutors; i++ {
		cmdSlicePtr := batchCommandsPool.Get().(*[]*QueuedCommand)
		executor := &Executor{
			id:          i,
			queue:       cq,
			inputCh:     make(chan *QueuedCommand, cq.maxBatchSize), // Large buffer to avoid blocking
			ctx:         ctx,
			inFlightSem: make(chan struct{}, maxInflight),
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

	// Start metrics logger
	cq.metricsWg.Add(1)
	go cq.metricsLogger()

	return cq
}

// Close shuts down the command queue
func (cq *CommandQueue) Close() {
	cq.cancel()
	// Do NOT close executor.inputCh here. Each executor's run() loop terminates
	// via its own ctx.Done() case (which fires when cq.cancel() is called above).
	// Closing the channel here races with Submit() goroutines that are in a select
	// with the send case — if the scheduler picks the send case after the channel
	// is closed, it panics. Context cancellation is the sole shutdown signal.

	// Wait for all executors to finish.
	cq.executorWg.Wait()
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
	e.runDrainFlush()
}

// runDrainFlush immediately flushes all commands available after the first command.
func (e *Executor) runDrainFlush() {

	// Safety-net timer — a backstop that flushes an accumulating batch if the
	// drain phase somehow stalls. It is armed ONLY while a batch is accumulating
	// and stopped whenever the executor goes idle. Arming it while idle would
	// wake every executor every maxBatchWaitMs (e.g. 128 executors × 2ms ≈ 64k
	// needless wakeups/s), and since every path flushes its batch before looping
	// back to Phase 1, the idle batch is always empty and the timer has nothing
	// to flush there anyway.
	safetyInterval := time.Duration(e.queue.maxBatchWaitMs) * time.Millisecond
	safetyTimer := time.NewTimer(safetyInterval)
	stopTimer(safetyTimer) // start idle
	defer safetyTimer.Stop()

	for {
		// Phase 1: Block waiting for the first command. The batch is always empty
		// here, and the timer is stopped, so an idle executor blocks purely on
		// inputCh/ctx and consumes zero CPU (no periodic wakeups).
		select {
		case <-e.ctx.Done():
			e.flushAndShutdown()
			return

		case <-safetyTimer.C:
			// A batch armed during a prior drain phase timed out (rare). Flush any
			// pending batch, then leave the timer stopped so we don't churn.
			e.batchMu.Lock()
			hasBatch := len(e.batch.commands) > 0
			e.batchMu.Unlock()
			if hasBatch {
				e.executeBatch()
				e.queue.metrics.timerFlushes.Add(1)
			}
			stopTimer(safetyTimer)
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

			// A batch is now accumulating; arm the backstop timer for Phase 2.
			resetTimer(safetyTimer, safetyInterval)

			// Check if batch is already full after adding the first command.
			if batchLen >= e.queue.maxBatchSize {
				e.executeBatch()
				e.queue.metrics.sizeFlushes.Add(1)
				stopTimer(safetyTimer)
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
				stopTimer(safetyTimer)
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

		// Batch is flushed and empty; go idle with the timer stopped so we don't
		// wake until the next command arrives.
		stopTimer(safetyTimer)
	}
}

// runTimerFlush intentionally accumulates a batch for at most maxBatchWaitMs.
// The deadline is anchored to the first command and is not extended by arrivals.
func (e *Executor) runTimerFlush() {
	batchInterval := time.Duration(e.queue.maxBatchWaitMs) * time.Millisecond
	timer := time.NewTimer(batchInterval)
	stopTimer(timer)
	defer timer.Stop()

	for {
		select {
		case <-e.ctx.Done():
			e.flushAndShutdown()
			return
		case cmd, ok := <-e.inputCh:
			if !ok {
				e.flushAndShutdown()
				return
			}
			batchFull := e.addFirstTimerCommand(cmd)
			if batchFull {
				e.flushBatch()
				e.queue.metrics.sizeFlushes.Add(1)
				continue
			}
			resetTimer(timer, batchInterval)
		}

	accumulating:
		for {
			select {
			case <-e.ctx.Done():
				stopTimer(timer)
				e.flushAndShutdown()
				return
			case <-timer.C:
				e.flushBatch()
				e.queue.metrics.timerFlushes.Add(1)
				break accumulating
			case cmd, ok := <-e.inputCh:
				if !ok {
					stopTimer(timer)
					e.flushAndShutdown()
					return
				}

				e.batchMu.Lock()
				if e.canAddToBatchLocked(cmd) {
					e.addToBatchLocked(cmd)
					batchLen := len(e.batch.commands)
					e.batchMu.Unlock()
					if batchLen >= e.queue.maxBatchSize {
						stopTimer(timer)
						e.flushBatch()
						e.queue.metrics.sizeFlushes.Add(1)
						break accumulating
					}
					continue
				}
				e.batchMu.Unlock()

				stopTimer(timer)
				e.flushBatch()
				e.queue.metrics.conflictFlushes.Add(1)
				batchFull := e.addFirstTimerCommand(cmd)
				if batchFull {
					e.flushBatch()
					e.queue.metrics.sizeFlushes.Add(1)
					break accumulating
				}
				resetTimer(timer, batchInterval)
			}
		}
	}
}

func (e *Executor) addFirstTimerCommand(cmd *QueuedCommand) bool {
	e.batchMu.Lock()
	defer e.batchMu.Unlock()
	e.addToBatchLocked(cmd)
	return len(e.batch.commands) >= e.queue.maxBatchSize
}

func (e *Executor) flushBatch() {
	if e.flushBatchFn != nil {
		e.flushBatchFn()
		return
	}
	e.executeBatch()
}

// flushAndShutdown executes any pending batch and waits for in-flight batches.
func (e *Executor) flushAndShutdown() {
	e.batchMu.Lock()
	hasBatch := len(e.batch.commands) > 0
	e.batchMu.Unlock()
	if hasBatch {
		e.flushBatch()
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

// stopTimer stops a timer and drains its channel if it had already fired, so a
// subsequent select does not observe a stale tick.
func stopTimer(t *time.Timer) {
	if !t.Stop() {
		select {
		case <-t.C:
		default:
		}
	}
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

// batchExecOrder returns the indices of commands ordered by their minimum key,
// giving a consistent global lock-acquisition order across concurrent batch
// transactions (prevents kv_latest lock-ordering deadlocks). The returned slice
// is indexed positionally; callers keep using the original command index for
// revision assignment and result placement. For single-command batches (the
// common case) no sort is performed.
func batchExecOrder(commands []*QueuedCommand) []int {
	order := make([]int, len(commands))
	for i := range order {
		order[i] = i
	}
	if len(commands) <= 1 {
		return order
	}
	sort.Slice(order, func(a, b int) bool {
		return minKeyOf(commands[order[a]]) < minKeyOf(commands[order[b]])
	})
	return order
}

// minKeyOf returns the lexicographically smallest key of a command, used to
// order commands for consistent lock acquisition. Prefers the cached keyStrings
// populated at Submit time; falls back to Command.Keys() for direct/test use.
func minKeyOf(qc *QueuedCommand) string {
	if len(qc.keyStrings) > 0 {
		m := qc.keyStrings[0]
		for _, k := range qc.keyStrings[1:] {
			if k < m {
				m = k
			}
		}
		return m
	}
	keys := qc.Command.Keys()
	if len(keys) == 0 {
		return ""
	}
	m := string(keys[0])
	for _, k := range keys[1:] {
		if s := string(k); s < m {
			m = s
		}
	}
	return m
}

// activeKeyShardCount is the number of stripes for the sharded per-key ownership
// map. Must be a power of two (<=64 so a shard set fits in a uint64 bitmask).
const activeKeyShardCount = 64

// keyShard is one stripe of the sharded active-key ownership map.
type keyShard struct {
	mu   sync.Mutex
	keys map[string]*inFlightBatch
}

// keyShardIndex maps a key to its shard via inlined FNV-1a (no allocation).
func keyShardIndex(key string) uint32 {
	var h uint32 = 2166136261
	for i := 0; i < len(key); i++ {
		h ^= uint32(key[i])
		h *= 16777619
	}
	return h & (activeKeyShardCount - 1)
}

// shardMask returns a bitmask of the distinct shards touched by keys.
func (cq *CommandQueue) shardMask(keys map[string]struct{}) uint64 {
	var mask uint64
	for key := range keys {
		mask |= uint64(1) << keyShardIndex(key)
	}
	return mask
}

// lockShards locks every shard set in mask in ascending index order. Consistent
// ordering across all callers makes multi-shard acquisition deadlock-free.
func (cq *CommandQueue) lockShards(mask uint64) {
	for m := mask; m != 0; m &= m - 1 {
		cq.keyShards[bits.TrailingZeros64(m)].mu.Lock()
	}
}

// unlockShards releases every shard set in mask.
func (cq *CommandQueue) unlockShards(mask uint64) {
	for m := mask; m != 0; m &= m - 1 {
		cq.keyShards[bits.TrailingZeros64(m)].mu.Unlock()
	}
}

// initKeyShards allocates each shard's ownership map, sized for ~perShard keys.
func (cq *CommandQueue) initKeyShards(perShard int) {
	if perShard < 1 {
		perShard = 1
	}
	for i := range cq.keyShards {
		cq.keyShards[i].keys = make(map[string]*inFlightBatch, perShard)
	}
}

// registerBatchAndWaits registers thisBatch as the owner of each of its keys in
// the global activeKeys map and returns the done-channels of the distinct
// batches that previously owned any of those keys. The caller must wait on those
// channels before executing, which serializes writes to the same key across all
// executors (routing is by first key only, so a multi-key command's other keys —
// or a single-key write to one of them — can otherwise land on a different
// executor and collide on the kv_latest row lock at Postgres). Ownership is taken
// before revision allocation, so a waiting batch holds no revision and cannot
// stall the contiguous watermark. A batch locks only the shards its keys hash to
// (ascending order), so disjoint batches never contend.
func (cq *CommandQueue) registerBatchAndWaits(thisBatch *inFlightBatch) []chan struct{} {
	mask := cq.shardMask(thisBatch.keys)
	cq.lockShards(mask)
	defer cq.unlockShards(mask)
	seen := make(map[*inFlightBatch]struct{}, seenMapPreSize) // few dependencies in the common case
	var waitFor []chan struct{}
	for key := range thisBatch.keys {
		m := &cq.keyShards[keyShardIndex(key)].keys
		if owner, exists := (*m)[key]; exists {
			if _, already := seen[owner]; !already {
				seen[owner] = struct{}{}
				waitFor = append(waitFor, owner.done)
			}
		}
		(*m)[key] = thisBatch
	}
	return waitFor
}

// releaseBatchKeys removes thisBatch's ownership of its keys from the global
// activeKeys map. A key is only removed if thisBatch still owns it (a newer batch
// may have already taken ownership).
func (cq *CommandQueue) releaseBatchKeys(thisBatch *inFlightBatch) {
	mask := cq.shardMask(thisBatch.keys)
	cq.lockShards(mask)
	defer cq.unlockShards(mask)
	for key := range thisBatch.keys {
		m := cq.keyShards[keyShardIndex(key)].keys
		if m[key] == thisBatch {
			delete(m, key)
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

	// Register this batch as owner of its keys in the global map and get the
	// done-channels of any batches (on any executor) that currently own an
	// overlapping key. Waiting on these before executing serializes same-key
	// writes across executors, preventing concurrent kv_latest row-lock collisions.
	waitFor := e.queue.registerBatchAndWaits(thisBatch)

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

			// Release this batch's key ownership and signal completion so any
			// batches waiting on an overlapping key can proceed.
			e.queue.releaseBatchKeys(thisBatch)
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

		// Release semaphore BEFORE post-commit work (NotifyKeys).
		// These operations don't need the in-flight slot and would otherwise block
		// new batches from starting (~1.5s for NotifyKeys).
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

// waitForInFlight waits for all in-flight batches to complete. activeKeys is
// global, so during shutdown this waits for in-flight batches across all
// executors; that is safe (all executors are stopping) and callers tolerate the
// slightly broader wait.
func (e *Executor) waitForInFlight() {
	// Collect unique batches from every shard of the active-key map.
	batchSet := make(map[*inFlightBatch]struct{})
	for i := range e.queue.keyShards {
		s := &e.queue.keyShards[i]
		s.mu.Lock()
		for _, batch := range s.keys {
			batchSet[batch] = struct{}{}
		}
		s.mu.Unlock()
	}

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

func waitForCommitSkewWindow(ctx context.Context, store *Store, control commitSkewControl, maxAllocated int64) {
	if store == nil {
		return
	}
	window := control.window
	maxWait := control.maxWait
	if window <= 0 || maxWait <= 0 {
		return
	}
	targetVisible := maxAllocated - window
	if targetVisible <= 0 {
		return
	}
	if store.SafeRevision() >= targetVisible {
		return
	}
	waitCtx, cancel := context.WithTimeout(ctx, maxWait)
	defer cancel()
	_ = store.WaitForRevision(waitCtx, targetVisible)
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

	// Reuse prefetch results across retries to avoid redundant work.
	// Prefetch data is read-only metadata (version, create_revision, etc.) that
	// doesn't change during retries, so we can safely reuse it.
	// Declared before defer so the closure can capture it.
	var prefetched map[string]*PrefetchedData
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

	// Return the (final) transaction to the pool on exit. Intermediate retry
	// transactions are released at the top of each retry iteration below. Placed
	// after the prefetch-return defer above so txn is released first (it no
	// longer references the prefetched map by then).
	defer func() { releaseTransaction(txn); txn = nil }()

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
			// Release the previous iteration's transaction (already finalized;
			// its Revision() was logged before the retry).
			releaseTransaction(txn)
			txn = nil
		}

		// Create transaction without a fixed revision.
		// Each command sets its revision from the allocated batch range.
		var err error
		txn, err = store.BeginWithRevision(ctx, 0) // revision 0 = placeholder, will be set per-command
		if err != nil {
			broadcastError(batch, err)
			return nil // defer marks allocated revisions complete
		}

		// Prefetch current versions/values for all keys in the batch
		// This reduces N individual Get queries to 1 BatchGet query
		// Also pre-computes version data to eliminate per-command GetLatest() calls
		// Only do this once - reuse cached results on retries
		if !prefetchDone {
			prefetched, err = cq.prefetchBatchKeys(ctx, store, txn, batch)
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

		// Execute commands in a consistent global key order so that concurrent
		// batch transactions acquire kv_latest row locks in the same order.
		// Without this, two batches whose key sets overlap in different arrival
		// orders can deadlock (SQLSTATE 40P01), which also drives broad lock-wait
		// cascades (multi-second execTime while both nodes sit idle). Batches are
		// conflict-free — each command owns distinct keys — so ordering by first
		// key is a total order. Revisions stay assigned in arrival order
		// (allocStart+arrivalIndex) and results stay indexed by arrival position,
		// so revision/PrevKv semantics and result dispatch are unchanged.
		execOrder := batchExecOrder(batch.commands)

		for _, idx := range execOrder {
			qc := batch.commands[idx]
			revision := allocStart + int64(idx)

			txn.SetRevision(revision)
			// A caller may cancel after its command has been accepted. Use the
			// batch context so one canceled caller cannot roll back healthy peers.
			result, err := qc.Command.Execute(ctx, txn, revision)
			if err != nil {
				executeErr = err
				break
			}
			results[idx] = CommandResult{Result: result}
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
		commitStart := time.Now()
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

		// A slow commit holds this batch's allocated revisions unmarked, which
		// stalls the contiguous watermark for every writer behind it (they block
		// in WaitForRevision). Log it so stalls can be attributed to backend
		// lock-wait vs. goroutine scheduling during diagnosis.
		if commitDur := time.Since(commitStart); commitDur > slowCommitThreshold {
			logger.Warn("slow batch commit stalled watermark",
				"duration", commitDur,
				"commands", len(batch.commands),
				"allocStart", allocStart,
				"allocEnd", allocEnd)
		}

		// Commit succeeded - exit retry loop
		commitSucceeded = true
		break
	}

	// Check if we exhausted all retries without success
	if !commitSucceeded {
		broadcastError(batch, etcderrors.ErrTooManyRequests)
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

	// Mark this batch's revisions complete immediately after commit (still under
	// the in-flight semaphore, which the caller holds until this function
	// returns), so the contiguous watermark can advance as soon as contiguity
	// allows. An allocated-but-unmarked revision is a hole that stalls the
	// watermark for every writer behind it, so the commit→mark window is minimal.
	maxAllocated := allocEnd
	releaseAllocatedRange(revisionClient, allocStart, allocEnd)
	revisionsCompleted = true

	if logger.IsDebug() {
		logger.Debug("Batch committed",
			"batchSize", len(batch.commands),
			"maxRevision", allocEnd,
			"allocatedCount", int(allocEnd-allocStart+1))
	}

	// Return post-commit work to run AFTER the caller releases the in-flight
	// semaphore. Waiting for the watermark (WaitForRevision) must NOT hold an
	// in-flight slot: if it did, a lagging watermark would fill every executor's
	// slots with waiters and stall all new writes behind the slowest one — the
	// dominant tail amplifier. Correctness is unchanged: the client is still not
	// acked (broadcastResults) until SafeRevision >= this batch's revision. The
	// results are self-contained proto responses, so broadcasting them after this
	// function's pooled txn/prefetch buffers are returned is safe.
	return func() {
		// executeBatchGroup's ctx is cancelled once it returns, so use a fresh
		// bounded context off cq.ctx for the watermark wait.
		wctx, wcancel := context.WithTimeout(cq.ctx, cq.batchTimeout)
		defer wcancel()

		// Throttle how far ahead of the visible watermark this batch may publish.
		waitForCommitSkewWindow(wctx, store, cq.commitSkew, maxAllocated)

		// Wait for the watermark to reach this batch's max revision so a client's
		// immediate follow-up read (served at SafeRevision) sees its own write.
		if err := store.WaitForRevision(wctx, maxAllocated); err != nil {
			// Context cancelled (shutdown or batch timeout) — still ack since the
			// DB commit already succeeded.
			logger.WarnContext(wctx, "WaitForRevision interrupted after commit",
				"maxRevision", maxAllocated,
				"safeRevision", store.SafeRevision(),
				"error", err)
		}

		// Ack the clients now that their writes are durably visible.
		broadcastResults(batch, results)
		releaseCommandResults(resultsWrapper)

		// Wake interested watchers.
		if len(matchedPatterns) > 0 {
			cq.server.broadcaster.NotifyKeys(matchedPatterns)
		}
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

// prefetchBatchKeys performs a batch get of all keys in the batch and returns
// pre-computed version data for each key to eliminate GetLatest() calls during execution.
func (cq *CommandQueue) prefetchBatchKeys(ctx context.Context, store *Store, txn *Transaction, batch *BatchGroup) (map[string]*PrefetchedData, error) {
	// Collect the batch's keys into a pooled parallel (bytes, string) list and
	// check whether any command needs PrevKv/value. A command batch never
	// contains duplicate keys across commands (the command queue flushes on key
	// overlap) and each command's keyStrings are already de-duplicated, so the
	// union is unique — no dedup map is needed.
	keysListWrapper := acquireKeysList(len(batch.commands))
	defer releaseKeysList(keysListWrapper)

	needsPrevKv := false
	needsValue := false
	for _, qc := range batch.commands {
		if qc.Command.NeedsPrevKv() {
			needsPrevKv = true
		}
		if qc.Command.NeedsValue() {
			needsValue = true
		}
		cmdKeys := qc.Command.Keys()
		for i, key := range cmdKeys {
			if len(key) == 0 {
				continue // Skip empty keys
			}
			// Use cached keyStrings if available (normal Submit path),
			// otherwise fall back to string conversion (direct test/internal use).
			var keyStr string
			if i < len(qc.keyStrings) {
				keyStr = qc.keyStrings[i]
			} else {
				keyStr = string(key)
			}
			keysListWrapper.keys = append(keysListWrapper.keys, key)
			keysListWrapper.strs = append(keysListWrapper.strs, keyStr)
		}
	}

	if len(keysListWrapper.keys) == 0 {
		return acquirePrefetchedMap(), nil
	}

	keysList := keysListWrapper.keys
	keyStrs := keysListWrapper.strs

	// Fast path: If no commands need PrevKv or current values, use metadata-only query (no value transfer)
	if !needsPrevKv && !needsValue {
		return cq.prefetchMetadataOnly(ctx, txn.backendTxn, keyStrs, keysList)
	}

	// Slow path: at least one command needs PrevKv/value. Read the full prior
	// version (value + metadata) directly from kv_latest — no event cache, no
	// second hop to kv_events.
	return cq.prefetchWithValues(ctx, txn.backendTxn, keyStrs, keysList)
}

// prefetchWithValues fetches each key's current (prior) version — including the
// value — directly from kv_latest and builds PrefetchedData. This is the PrevKv
// path; it does not touch the event cache or kv_events.
func (cq *CommandQueue) prefetchWithValues(ctx context.Context, txn backend.Txn, keyStrs []string, keysList [][]byte) (map[string]*PrefetchedData, error) {
	events, err := txn.BatchGetLatestEvents(ctx, keysList)
	if err != nil {
		return nil, err
	}

	prefetched := acquirePrefetchedMap()
	for keyStr, event := range events {
		// BatchGetLatestEvents already filters tombstones.
		pd := prefetchedDataPool.Get().(*PrefetchedData)
		pd.Version = event.Version
		pd.CreateRevision = event.CreateRevision
		pd.ModRevision = event.ModRevision
		pd.Lease = event.LeaseID
		pd.EventID = event.EventID
		pd.Value = append([]byte(nil), event.Value...)
		prefetched[keyStr] = pd
	}

	// Add "not found" markers for keys that weren't found (new keys), so
	// putWithLock never needs a fallback GetLatest().
	for _, keyStr := range keyStrs {
		if _, found := prefetched[keyStr]; !found {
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

	return prefetched, nil
}

// prefetchMetadataOnly uses a single join query to fetch only metadata (no values).
// This is the fast path when no commands in the batch need PrevKv.
func (cq *CommandQueue) prefetchMetadataOnly(ctx context.Context, txn backend.Txn, keyStrs []string, keysList [][]byte) (map[string]*PrefetchedData, error) {
	// Use BatchGetLatestMetadata for a single query returning only metadata
	metadata, err := txn.BatchGetLatestMetadata(ctx, keysList)
	if err != nil {
		return nil, err
	}

	// Convert metadata to PrefetchedData (using pool to reduce allocations)
	prefetched := acquirePrefetchedMap()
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
	for _, keyStr := range keyStrs {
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

	return prefetched, nil
}

// backendEventPool provides reusable backend.Event structs to reduce allocations.
// The Key and Value slices are allocated fresh each time, but the struct shell is reused.
var backendEventPool = sync.Pool{
	New: func() interface{} {
		return &backend.Event{}
	},
}

// returnBackendEvent returns a backend.Event to the pool for reuse.
// The caller MUST NOT use the event after calling this function.
func returnBackendEvent(e *backend.Event) {
	if e == nil {
		return
	}
	// Clear references to allow Key/Value to be GC'd
	e.Key = nil
	e.Value = nil
	backendEventPool.Put(e)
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
