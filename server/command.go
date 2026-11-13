// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"math/bits"
	"math/rand/v2"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/backend/postgres"
	"github.com/Azure/dovetail/pkg/logger"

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

	// visibilityWaitFactor bounds, per executor, the batches that have
	// released their in-flight slot after committing and still wait for
	// their revisions to become visible: visibilityWaitFactor times the
	// in-flight limit. A batch that would exceed it keeps its slot until it
	// is answered, so a stalled watermark stops the executor after a bounded
	// number of committed, unanswered batches.
	visibilityWaitFactor = 4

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
	New: func() any {
		return make(map[string]struct{}, defaultWriteBatchSize)
	},
}

// batchCommandsPool provides reusable command slices for BatchGroup.
// Slices are reset to zero length before returning to pool.
var batchCommandsPool = sync.Pool{
	New: func() any {
		s := make([]*QueuedCommand, 0, defaultWriteBatchSize)
		return &s
	},
}

// prefetchedDataPool provides reusable PrefetchedData structs to reduce allocations.
// PrefetchedData is allocated per key in prefetch operations (~0.6M/5s at load).
var prefetchedDataPool = sync.Pool{
	New: func() any {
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
	New: func() any {
		return &commandResultsWrapper{
			results: make([]CommandResult, 0, defaultWriteBatchSize),
		}
	},
}

// revisionRangeSlicePool provides reusable int64 slices for contiguous revision ranges.
// Slices are reset to zero length before returning to the pool.
var revisionRangeSlicePool = sync.Pool{
	New: func() any {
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
	New: func() any {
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
	New: func() any {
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
	New: func() any {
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
	New: func() any {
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
	qc.ranges = nil
	queuedCommandPool.Put(qc)
}

// CommandQueueMetrics tracks performance metrics for the command queue pipeline.
// All fields use atomic operations for thread-safe access.
type CommandQueueMetrics struct {
	// sharedGuardBatches counts fenced batches that took the epoch guard in
	// shared mode.
	sharedGuardBatches atomic.Int64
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
	Execute(ctx context.Context, txn *Transaction, revision int64) (any, error)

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
	Result any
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
	// ranges are the key ranges the command reads or deletes as a whole.
	// Populated once at Submit time.
	ranges []keyRange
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
	// activeRanges extends key ownership to the key ranges of in-flight
	// range deletes and range reads, so they order with writes inside them.
	activeRanges activeRanges

	// Metrics tracking
	metrics *CommandQueueMetrics

	// Shutdown
	ctx        context.Context
	cancel     context.CancelFunc
	executorWg sync.WaitGroup // WaitGroup for executors only
	metricsWg  sync.WaitGroup // WaitGroup for metrics logger
}

// Executor represents one independent executor with its own batch
type Executor struct {
	id      int
	queue   *CommandQueue
	inbox   *commandInbox
	batch   *BatchGroup
	batchMu sync.Mutex
	ctx     context.Context

	// Semaphore to limit concurrent in-flight batches per executor.
	// This creates backpressure when the connection pool is exhausted,
	// preventing unbounded goroutine accumulation waiting for DB connections.
	inFlightSem chan struct{}
	// visibilitySem bounds the committed batches that no longer hold an
	// in-flight slot and wait for visibility; see visibilityWaitFactor.
	visibilitySem chan struct{}
	// batches counts batch goroutines, through their visibility wait, for
	// shutdown: a committed batch leaves the key-ownership map before it is
	// answered.
	batches sync.WaitGroup

	// flushBatchFn is set only by focused executor-loop tests.
	flushBatchFn func()
}

// inFlightBatch tracks a batch currently being executed
type inFlightBatch struct {
	keys map[string]struct{}
	// ranges are the key intervals the batch reads or deletes as a whole.
	ranges []keyRange
	// done closes when the batch gives up its keys: once its last segment
	// has committed and its revisions are complete, before it waits for them
	// to become visible, or when it ends without committing.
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

	for i := range numExecutors {
		cmdSlicePtr := batchCommandsPool.Get().(*[]*QueuedCommand)
		executor := &Executor{
			id:            i,
			queue:         cq,
			inbox:         newCommandInbox(),
			ctx:           ctx,
			inFlightSem:   make(chan struct{}, maxInflight),
			visibilitySem: make(chan struct{}, maxInflight*visibilityWaitFactor),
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
		cq.executorWg.Go(executor.run)
	}

	// Start metrics logger
	cq.metricsWg.Go(cq.metricsLogger)

	return cq
}

// Close shuts down the command queue
func (cq *CommandQueue) Close() {
	cq.cancel()
	// Each executor's run() loop terminates via its own ctx.Done() case (which
	// fires when cq.cancel() is called above), closes its inbox, and answers
	// every command still queued there with "command queue closed".

	// Wait for all executors to finish.
	cq.executorWg.Wait()
	// Wait for metrics logger to finish
	cq.metricsWg.Wait()
}

// Submit queues a command for execution and waits for the result
func (cq *CommandQueue) Submit(ctx context.Context, cmd Command) (any, error) {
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
	queuedCmd.ranges = commandRanges(cmd)

	// Route writes to executors based on key hash to ensure same-key writes
	// go to the same executor for proper serialization. The high bits pick the
	// executor's inbox shard, so same-key writes also share a shard and keep
	// their order.
	var keyHash uint64
	if len(cmdKeys) > 0 {
		// Use inline FNV-1a hash to avoid allocating a hasher per request
		keyHash = fnv64a(cmdKeys[0])
	} else {
		// Fallback to random for commands without keys
		keyHash = rand.Uint64()
	}
	executorIdx := keyHash % uint64(len(cq.executors))

	// Capture ResultCh before handing queuedCmd to the executor. Once the executor
	// processes the command it returns the struct to the pool, and another goroutine
	// may overwrite the ResultCh field. Reading the field after that point is a data race.
	resultCh := queuedCmd.ResultCh

	if !cq.executors[executorIdx].inbox.push(keyHash>>32, queuedCmd) {
		returnQueuedCommand(queuedCmd)
		return nil, errors.New("command queue closed")
	}

	// Wait for result. Every queued command gets one: from its batch, or from
	// the executor's shutdown, which answers whatever is still queued. The wait
	// deliberately has no case on the queue-wide context: thousands of waiters
	// selecting on one shared Done channel serialize on that channel's lock.
	// Note: The executor always returns commands to the pool after sending the result,
	// using returnOnce to ensure single return even if context is cancelled.
	select {
	case result := <-resultCh:
		// Executor will return to pool (or already has via returnOnce)
		return result.Result, result.Error
	case <-ctx.Done():
		// Context cancelled while waiting - executor will return to pool after processing
		return nil, ctx.Err()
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
	safetyTimer.Stop() // start idle
	defer safetyTimer.Stop()

	for {
		// Phase 1: Take the first command, blocking only when the inbox is empty.
		// The batch is always empty here, and the timer is stopped, so an idle
		// executor blocks purely on the inbox wake token/ctx and consumes zero
		// CPU (no periodic wakeups). A size flush can leave commands queued with
		// no wake token pending, so the inbox is always checked before blocking.
		select {
		case <-e.ctx.Done():
			e.flushAndShutdown()
			return
		default:
		}
		cmd, ok := e.inbox.pop()
		if !ok {
			select {
			case <-e.ctx.Done():
				e.flushAndShutdown()
				return
			case <-e.inbox.wake:
				continue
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
				safetyTimer.Stop()
				continue
			}
		}
		{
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
			safetyTimer.Reset(safetyInterval)

			// Check if batch is already full after adding the first command.
			if batchLen >= e.queue.maxBatchSize {
				e.executeBatch()
				e.queue.metrics.sizeFlushes.Add(1)
				safetyTimer.Stop()
				continue
			}
		}

		// Phase 2: Non-blocking drain — pull all immediately available commands.
		// This is the key insight from the LMAX Disruptor: when the executor was
		// busy executing the previous batch, commands accumulated in the inbox.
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
				safetyTimer.Stop()
				break draining
			}

			if cmd, ok := e.inbox.pop(); ok {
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
			} else {
				// Inbox empty — drain complete.
				// Gosched hint (gRPC-Go technique): if the batch is small, yield
				// the CPU once to let in-flight Submit() goroutines complete their
				// pushes. Re-check the inbox after yielding.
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
		safetyTimer.Stop()
	}
}

// runTimerFlush intentionally accumulates a batch for at most maxBatchWaitMs.
// The deadline is anchored to the first command and is not extended by arrivals.
func (e *Executor) runTimerFlush() {
	batchInterval := time.Duration(e.queue.maxBatchWaitMs) * time.Millisecond
	timer := time.NewTimer(batchInterval)
	timer.Stop()
	defer timer.Stop()

	for {
		select {
		case <-e.ctx.Done():
			e.flushAndShutdown()
			return
		default:
		}
		if cmd, ok := e.inbox.pop(); !ok {
			select {
			case <-e.ctx.Done():
				e.flushAndShutdown()
				return
			case <-e.inbox.wake:
			}
			continue
		} else {
			batchFull := e.addFirstTimerCommand(cmd)
			if batchFull {
				e.flushBatch()
				e.queue.metrics.sizeFlushes.Add(1)
				continue
			}
			timer.Reset(batchInterval)
		}

	accumulating:
		for {
			// Check the deadline before every command so a steady stream of
			// arrivals cannot postpone the flush.
			select {
			case <-e.ctx.Done():
				timer.Stop()
				e.flushAndShutdown()
				return
			case <-timer.C:
				e.flushBatch()
				e.queue.metrics.timerFlushes.Add(1)
				break accumulating
			default:
			}
			cmd, ok := e.inbox.pop()
			if !ok {
				select {
				case <-e.ctx.Done():
					timer.Stop()
					e.flushAndShutdown()
					return
				case <-timer.C:
					e.flushBatch()
					e.queue.metrics.timerFlushes.Add(1)
					break accumulating
				case <-e.inbox.wake:
				}
				continue
			}
			{
				e.batchMu.Lock()
				if e.canAddToBatchLocked(cmd) {
					e.addToBatchLocked(cmd)
					batchLen := len(e.batch.commands)
					e.batchMu.Unlock()
					if batchLen >= e.queue.maxBatchSize {
						timer.Stop()
						e.flushBatch()
						e.queue.metrics.sizeFlushes.Add(1)
						break accumulating
					}
					continue
				}
				e.batchMu.Unlock()

				timer.Stop()
				e.flushBatch()
				e.queue.metrics.conflictFlushes.Add(1)
				batchFull := e.addFirstTimerCommand(cmd)
				if batchFull {
					e.flushBatch()
					e.queue.metrics.sizeFlushes.Add(1)
					break accumulating
				}
				timer.Reset(batchInterval)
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

// flushAndShutdown closes the inbox, executes any pending batch, waits for
// in-flight batches, and answers every command left in the inbox with
// "command queue closed" (Submit no longer watches the queue context).
func (e *Executor) flushAndShutdown() {
	rest := e.inbox.close()
	e.batchMu.Lock()
	hasBatch := len(e.batch.commands) > 0
	e.batchMu.Unlock()
	if hasBatch {
		e.flushBatch()
	}
	e.waitForInFlight()
	e.batches.Wait()
	closedErr := errors.New("command queue closed")
	for _, qc := range rest {
		qc.ResultCh <- CommandResult{Error: closedErr}
		var shouldReturn bool
		qc.returnOnce.Do(func() {
			shouldReturn = true
		})
		if shouldReturn {
			returnQueuedCommand(qc)
		}
	}
}

// canAddToBatchLocked checks if a command can be added (must be called with batchMu held)
func (e *Executor) canAddToBatchLocked(cmd *QueuedCommand) bool {
	// A command with key ranges runs in a batch of its own: batch members are
	// only checked for equal keys, not for keys inside each other's ranges.
	if len(e.batch.ranges) > 0 || (len(cmd.ranges) > 0 && len(e.batch.commands) > 0) {
		return false
	}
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
	e.batch.ranges = append(e.batch.ranges, cmd.ranges...)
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
	slices.SortFunc(order, func(left, right int) int {
		return cmp.Compare(minKeyOf(commands[left]), minKeyOf(commands[right]))
	})
	return order
}

// minKeyOf returns the lexicographically smallest key of a command, used to
// order commands for consistent lock acquisition. Prefers the cached keyStrings
// populated at Submit time; falls back to Command.Keys() for direct/test use.
func minKeyOf(qc *QueuedCommand) string {
	if len(qc.keyStrings) > 0 {
		return slices.Min(qc.keyStrings)
	}
	keys := qc.Command.Keys()
	if len(keys) == 0 {
		return ""
	}
	return string(slices.MinFunc(keys, bytes.Compare))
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
//
// A batch with key ranges also waits for every in-flight owner of a key inside
// them and for every in-flight overlapping range, and a later batch writing a
// key inside one of them waits for it. It locks every shard while it registers
// so no point registration interleaves. Because ownership precedes revision
// allocation, a range operation's revision then orders with every write inside
// it: a write allocated below it has committed before it reads, and one
// allocated above it has not started.
func (cq *CommandQueue) registerBatchAndWaits(thisBatch *inFlightBatch) []chan struct{} {
	mask := cq.shardMask(thisBatch.keys)
	if len(thisBatch.ranges) > 0 {
		mask = ^uint64(0)
	}
	cq.lockShards(mask)
	defer cq.unlockShards(mask)
	seen := make(map[*inFlightBatch]struct{}, seenMapPreSize) // few dependencies in the common case
	var waitFor []chan struct{}
	if len(thisBatch.ranges) > 0 {
		for i := range cq.keyShards {
			for key, owner := range cq.keyShards[i].keys {
				for _, r := range thisBatch.ranges {
					if r.contains(key) {
						addWait(owner, seen, &waitFor)
						break
					}
				}
			}
		}
		cq.activeRanges.registerLocked(thisBatch, seen, &waitFor)
	}
	for key := range thisBatch.keys {
		m := &cq.keyShards[keyShardIndex(key)].keys
		if owner, exists := (*m)[key]; exists {
			addWait(owner, seen, &waitFor)
		}
		cq.activeRanges.waitsForKeyLocked(key, seen, &waitFor)
		(*m)[key] = thisBatch
	}
	delete(seen, thisBatch)
	waitFor = slices.DeleteFunc(waitFor, func(done chan struct{}) bool { return done == thisBatch.done })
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
	if len(thisBatch.ranges) > 0 {
		cq.activeRanges.release(thisBatch)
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
	// which stops pulling from the inbox, so commands wait there.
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
		keys:   batchToExecute.keys,
		ranges: batchToExecute.ranges,
		done:   make(chan struct{}),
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

	// release gives up the batch's key ownership and its in-flight slot,
	// once. A batch whose last segment committed calls it once its revisions
	// are complete, before the visibility wait (see BatchGroup.committed);
	// otherwise it runs when the batch ends.
	// Ownership orders writers of a key by commit, which is all a later
	// writer needs: it reads the committed row, allocates above it, and is
	// answered only once its own, higher, revision is visible.
	var releaseOnce sync.Once
	release := func() {
		releaseOnce.Do(func() {
			e.queue.releaseBatchKeys(thisBatch)
			close(thisBatch.done)
			<-e.inFlightSem
		})
	}
	// committed never blocks: with no visibility-wait slot free, the batch
	// keeps its in-flight slot and keys until it ends.
	awaitingVisibility := false
	batchToExecute.committed = func() {
		if awaitingVisibility {
			return
		}
		select {
		case e.visibilitySem <- struct{}{}:
			awaitingVisibility = true
			release()
		default:
		}
	}

	// Execute in goroutine - wait only for batches with overlapping keys
	// This allows non-overlapping batches to execute concurrently
	e.batches.Add(1)
	go func() {
		defer e.batches.Done()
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

			// Release key ownership and the in-flight slot if the batch did
			// not commit, and its visibility-wait slot if it did.
			release()
			if awaitingVisibility {
				<-e.visibilitySem
			}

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

		e.queue.executeBatchGroup(batchToExecute)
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
	ranges      []keyRange
	// committed, when set, is called once the batch's last segment has
	// committed and its revisions are complete, before the visibility wait.
	// It releases the batch's key ownership and in-flight slot if a
	// visibility-wait slot is free, and does not block.
	committed func()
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

// executeBatchGroup executes a group of non-conflicting commands in a single backend transaction
func (cq *CommandQueue) executeBatchGroup(batch *BatchGroup) {
	cq.executeFencedBatchGroup(batch)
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
		return cq.prefetchMetadataOnly(ctx, txn.reader(), keyStrs, keysList)
	}

	// Slow path: at least one command needs PrevKv/value. Read the full prior
	// version (value + metadata) directly from kv_latest — no event cache, no
	// second hop to kv_events.
	return cq.prefetchWithValues(ctx, txn.reader(), keyStrs, keysList)
}

// prefetchWithValues fetches each key's current (prior) version — including the
// value — directly from kv_latest and builds PrefetchedData. This is the PrevKv
// path; it does not touch the event cache or kv_events.
func (cq *CommandQueue) prefetchWithValues(ctx context.Context, txn transactionReader, keyStrs []string, keysList [][]byte) (map[string]*PrefetchedData, error) {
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
func (cq *CommandQueue) prefetchMetadataOnly(ctx context.Context, txn transactionReader, keyStrs []string, keysList [][]byte) (map[string]*PrefetchedData, error) {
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

// metricsLogger periodically logs command queue metrics
func (cq *CommandQueue) metricsLogger() {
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

func (c *PutCommand) Execute(ctx context.Context, txn *Transaction, revision int64) (any, error) {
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

func (c *DeleteRangeCommand) Execute(ctx context.Context, txn *Transaction, revision int64) (any, error) {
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

func (c *TxnCommand) Execute(ctx context.Context, txn *Transaction, revision int64) (any, error) {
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
		case *etcdserverpb.RequestOp_RequestRange:
			// A point read orders with writes to its key; range reads are
			// covered by commandRanges.
			if len(req.RequestRange.RangeEnd) == 0 {
				keys[string(req.RequestRange.Key)] = struct{}{}
			}
		case *etcdserverpb.RequestOp_RequestTxn:
			for _, cmp := range req.RequestTxn.Compare {
				if len(cmp.Key) > 0 {
					keys[string(cmp.Key)] = struct{}{}
				}
			}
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
	for _, branch := range [][]*etcdserverpb.RequestOp{c.request.Success, c.request.Failure} {
		for _, op := range branch {
			if nested := op.GetRequestTxn(); nested != nil && (&TxnCommand{request: nested}).NeedsValue() {
				return true
			}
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
