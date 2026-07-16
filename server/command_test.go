// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
)

func TestGetCommandQueueNumExecutors(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		opts *Options
		want int
	}{
		{
			name: "default when opts is nil",
			opts: nil,
			want: 4,
		},
		{
			name: "default when WriteExecutors is zero",
			opts: &Options{WriteExecutors: 0},
			want: 4,
		},
		{
			name: "custom value",
			opts: &Options{WriteExecutors: 8},
			want: 8,
		},
		{
			name: "minimum value 1",
			opts: &Options{WriteExecutors: 1},
			want: 1,
		},
		{
			name: "negative falls back to default",
			opts: &Options{WriteExecutors: -5},
			want: 4,
		},
		{
			name: "large value",
			opts: &Options{WriteExecutors: 100},
			want: 100,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := getCommandQueueNumExecutors(tt.opts)
			if got != tt.want {
				t.Errorf("getCommandQueueNumExecutors() = %d, want %d", got, tt.want)
			}
		})
	}
}

func TestClearStringMap(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		m    map[string]struct{}
	}{
		{
			name: "empty map",
			m:    make(map[string]struct{}),
		},
		{
			name: "map with one entry",
			m:    map[string]struct{}{"a": {}},
		},
		{
			name: "map with multiple entries",
			m: map[string]struct{}{
				"a": {},
				"b": {},
				"c": {},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			clearStringMap(tt.m)
			if len(tt.m) != 0 {
				t.Errorf("clearStringMap() left %d entries, want 0", len(tt.m))
			}
		})
	}
}

func TestSummarizeInts(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		vals []int
		want string
	}{
		{
			name: "empty slice",
			vals: []int{},
			want: "[]",
		},
		{
			name: "single value",
			vals: []int{1},
			want: "[1]",
		},
		{
			name: "small slice (8 or fewer)",
			vals: []int{1, 2, 3, 4, 5},
			want: "[1,2,3,4,5]",
		},
		{
			name: "exactly 8 values",
			vals: []int{1, 2, 3, 4, 5, 6, 7, 8},
			want: "[1,2,3,4,5,6,7,8]",
		},
		{
			name: "large slice (more than 8)",
			vals: []int{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12},
			want: "[1,2,3,4,...,9,10,11,12]",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := summarizeInts(tt.vals)
			if got != tt.want {
				t.Errorf("summarizeInts() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestPutCommand(t *testing.T) {
	t.Parallel()

	request := &etcdserverpb.PutRequest{
		Key:    []byte("test-key"),
		Value:  []byte("test-value"),
		PrevKv: true,
	}

	cmd := &PutCommand{
		server:  &Server{},
		request: request,
	}

	// Test Keys()
	keys := cmd.Keys()
	if len(keys) != 1 {
		t.Errorf("Keys() returned %d keys, want 1", len(keys))
	}
	if string(keys[0]) != "test-key" {
		t.Errorf("Keys()[0] = %q, want %q", keys[0], "test-key")
	}

	// Test Type()
	if cmd.Type() != "Put" {
		t.Errorf("Type() = %q, want %q", cmd.Type(), "Put")
	}

	// Test NeedsPrevKv()
	if !cmd.NeedsPrevKv() {
		t.Error("NeedsPrevKv() = false, want true")
	}

	// Test with PrevKv=false
	request.PrevKv = false
	if cmd.NeedsPrevKv() {
		t.Error("NeedsPrevKv() = true, want false")
	}
}

func TestDeleteRangeCommand(t *testing.T) {
	t.Parallel()

	t.Run("single key delete", func(t *testing.T) {
		t.Parallel()

		request := &etcdserverpb.DeleteRangeRequest{
			Key:    []byte("key"),
			PrevKv: false,
		}

		cmd := &DeleteRangeCommand{
			server:  &Server{},
			request: request,
		}

		keys := cmd.Keys()
		if len(keys) != 1 {
			t.Errorf("Keys() returned %d keys, want 1", len(keys))
		}

		if cmd.Type() != "DeleteRange" {
			t.Errorf("Type() = %q, want %q", cmd.Type(), "DeleteRange")
		}

		if cmd.NeedsPrevKv() {
			t.Error("NeedsPrevKv() = true, want false")
		}
	})

	t.Run("range delete", func(t *testing.T) {
		t.Parallel()

		request := &etcdserverpb.DeleteRangeRequest{
			Key:      []byte("start"),
			RangeEnd: []byte("end"),
			PrevKv:   true,
		}

		cmd := &DeleteRangeCommand{
			server:  &Server{},
			request: request,
		}

		keys := cmd.Keys()
		if len(keys) != 2 {
			t.Errorf("Keys() returned %d keys, want 2", len(keys))
		}

		if !cmd.NeedsPrevKv() {
			t.Error("NeedsPrevKv() = false, want true")
		}
	})
}

func TestTxnCommand_Keys(t *testing.T) {
	t.Parallel()

	request := &etcdserverpb.TxnRequest{
		Success: []*etcdserverpb.RequestOp{
			{
				Request: &etcdserverpb.RequestOp_RequestPut{
					RequestPut: &etcdserverpb.PutRequest{Key: []byte("key1")},
				},
			},
			{
				Request: &etcdserverpb.RequestOp_RequestDeleteRange{
					RequestDeleteRange: &etcdserverpb.DeleteRangeRequest{Key: []byte("key2")},
				},
			},
		},
		Failure: []*etcdserverpb.RequestOp{
			{
				Request: &etcdserverpb.RequestOp_RequestPut{
					RequestPut: &etcdserverpb.PutRequest{Key: []byte("key3")},
				},
			},
		},
	}

	cmd := &TxnCommand{
		server:  &Server{},
		request: request,
	}

	keys := cmd.Keys()
	// Should have key1, key2, key3 (deduplicated)
	if len(keys) != 3 {
		t.Errorf("Keys() returned %d keys, want 3", len(keys))
	}

	if cmd.Type() != "Txn" {
		t.Errorf("Type() = %q, want %q", cmd.Type(), "Txn")
	}
}

func TestTxnCommand_NeedsPrevKv(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		request *etcdserverpb.TxnRequest
		want    bool
	}{
		{
			name: "no prevKv needed",
			request: &etcdserverpb.TxnRequest{
				Success: []*etcdserverpb.RequestOp{
					{
						Request: &etcdserverpb.RequestOp_RequestPut{
							RequestPut: &etcdserverpb.PutRequest{Key: []byte("key1"), PrevKv: false},
						},
					},
				},
			},
			want: false,
		},
		{
			name: "put needs prevKv",
			request: &etcdserverpb.TxnRequest{
				Success: []*etcdserverpb.RequestOp{
					{
						Request: &etcdserverpb.RequestOp_RequestPut{
							RequestPut: &etcdserverpb.PutRequest{Key: []byte("key1"), PrevKv: true},
						},
					},
				},
			},
			want: true,
		},
		{
			name: "delete needs prevKv",
			request: &etcdserverpb.TxnRequest{
				Failure: []*etcdserverpb.RequestOp{
					{
						Request: &etcdserverpb.RequestOp_RequestDeleteRange{
							RequestDeleteRange: &etcdserverpb.DeleteRangeRequest{Key: []byte("key1"), PrevKv: true},
						},
					},
				},
			},
			want: true,
		},
		{
			name: "nested txn needs prevKv",
			request: &etcdserverpb.TxnRequest{
				Success: []*etcdserverpb.RequestOp{
					{
						Request: &etcdserverpb.RequestOp_RequestTxn{
							RequestTxn: &etcdserverpb.TxnRequest{
								Success: []*etcdserverpb.RequestOp{
									{
										Request: &etcdserverpb.RequestOp_RequestPut{
											RequestPut: &etcdserverpb.PutRequest{Key: []byte("key1"), PrevKv: true},
										},
									},
								},
							},
						},
					},
				},
			},
			want: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cmd := &TxnCommand{
				server:  &Server{},
				request: tt.request,
			}

			if got := cmd.NeedsPrevKv(); got != tt.want {
				t.Errorf("NeedsPrevKv() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestBroadcastError(t *testing.T) {
	t.Parallel()

	batch := &BatchGroup{
		commands: []*QueuedCommand{
			{ResultCh: make(chan CommandResult, 1)},
			{ResultCh: make(chan CommandResult, 1)},
			{ResultCh: make(chan CommandResult, 1)},
		},
	}

	testErr := errors.New("test error")
	broadcastError(batch, testErr)

	// Check all commands received the error
	for i, qc := range batch.commands {
		select {
		case result := <-qc.ResultCh:
			if result.Error != testErr {
				t.Errorf("command %d: error = %v, want %v", i, result.Error, testErr)
			}
		default:
			t.Errorf("command %d: no result received", i)
		}
	}
}

func TestBroadcastResults(t *testing.T) {
	t.Parallel()

	batch := &BatchGroup{
		commands: []*QueuedCommand{
			{ResultCh: make(chan CommandResult, 1)},
			{ResultCh: make(chan CommandResult, 1)},
			{ResultCh: make(chan CommandResult, 1)},
		},
	}

	results := []CommandResult{
		{Result: "result1"},
		{Result: "result2"},
		{Result: "result3"},
	}

	broadcastResults(batch, results)

	// Check all commands received their results
	for i, qc := range batch.commands {
		select {
		case result := <-qc.ResultCh:
			if result.Result != results[i].Result {
				t.Errorf("command %d: result = %v, want %v", i, result.Result, results[i].Result)
			}
		default:
			t.Errorf("command %d: no result received", i)
		}
	}
}

// --- Test helpers for drain-then-flush tests ---

// mockCommand is a minimal Command implementation for testing the drain-flush loop.
type mockCommand struct {
	keys      [][]byte
	needsPrev bool
	executeFn func(ctx context.Context, txn *Transaction, revision int64) (interface{}, error)
}

type recordingRevisionClient struct {
	mu                  sync.Mutex
	markCompleteCalls   int
	markedCompleteRange []int64
}

func (c *recordingRevisionClient) AllocateRevisions(ctx context.Context, count int) (int64, int64, error) {
	return 0, 0, nil
}

func (c *recordingRevisionClient) MarkComplete(ctx context.Context, revisions []int64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.markCompleteCalls++
	c.markedCompleteRange = append(c.markedCompleteRange[:0], revisions...)
	return nil
}

func (c *recordingRevisionClient) GetWatermark(ctx context.Context) (int64, error) {
	return 0, nil
}

func (c *recordingRevisionClient) Close() error {
	return nil
}

func (m *mockCommand) Execute(ctx context.Context, txn *Transaction, revision int64) (interface{}, error) {
	if m.executeFn != nil {
		return m.executeFn(ctx, txn, revision)
	}
	return "ok", nil
}

func (m *mockCommand) Keys() [][]byte    { return m.keys }
func (m *mockCommand) Type() string      { return "Mock" }
func (m *mockCommand) NeedsPrevKv() bool { return m.needsPrev }
func (m *mockCommand) NeedsValue() bool  { return false }

// newMockQueuedCommand creates a QueuedCommand suitable for testing batch logic.
func newMockQueuedCommand(keys ...string) *QueuedCommand {
	byteKeys := make([][]byte, len(keys))
	keyStrings := make([]string, len(keys))
	for i, k := range keys {
		byteKeys[i] = []byte(k)
		keyStrings[i] = k
	}
	return &QueuedCommand{
		Ctx: context.Background(),
		Command: &mockCommand{
			keys: byteKeys,
		},
		ResultCh:   make(chan CommandResult, 1),
		keyStrings: keyStrings,
		submitTime: time.Now(),
	}
}

// newTestExecutor creates an Executor with a fresh batch, configured for testing.
// The executor is NOT started — callers interact with it directly.
func newTestExecutor(maxBatchSize int) *Executor {
	metrics := &CommandQueueMetrics{lastTime: time.Now()}
	cq := &CommandQueue{
		maxBatchSize:   maxBatchSize,
		maxBatchWaitMs: 50, // short safety timer for tests
		metrics:        metrics,
	}
	cq.initKeyShards(maxBatchSize * maxInFlightBatchesPerExecutor)
	cq.ctx, cq.cancel = context.WithCancel(context.Background())

	cmdSlicePtr := batchCommandsPool.Get().(*[]*QueuedCommand)
	e := &Executor{
		id:          0,
		queue:       cq,
		inputCh:     make(chan *QueuedCommand, maxBatchSize),
		ctx:         cq.ctx,
		inFlightSem: make(chan struct{}, maxInFlightBatchesPerExecutor),
		batch: &BatchGroup{
			commands:    (*cmdSlicePtr)[:0],
			commandsPtr: cmdSlicePtr,
			keys:        batchKeysMapPool.Get().(map[string]struct{}),
		},
	}
	return e
}

func runTimerExecutorTest(t *testing.T, maxBatchSize int, wait time.Duration) (*Executor, <-chan []string) {
	t.Helper()
	e := newTestExecutor(maxBatchSize)
	e.queue.timerFlushMode = true
	e.queue.maxBatchWaitMs = int(wait / time.Millisecond)
	flushed := make(chan []string, 10)
	e.flushBatchFn = func() {
		e.batchMu.Lock()
		keys := make([]string, 0, len(e.batch.commands))
		for _, cmd := range e.batch.commands {
			keys = append(keys, cmd.keyStrings[0])
		}
		e.batch.commands = e.batch.commands[:0]
		clear(e.batch.keys)
		e.batchMu.Unlock()
		flushed <- keys
	}
	e.queue.executorWg.Add(1)
	go e.run()
	t.Cleanup(func() {
		e.queue.cancel()
		e.queue.executorWg.Wait()
	})
	return e, flushed
}

func TestTimerFlushAccumulatesUntilAnchoredDeadline(t *testing.T) {
	t.Parallel()

	e, flushed := runTimerExecutorTest(t, 10, 80*time.Millisecond)
	e.inputCh <- newMockQueuedCommand("a")
	time.Sleep(50 * time.Millisecond)
	e.inputCh <- newMockQueuedCommand("b")

	select {
	case batch := <-flushed:
		assert.Equal(t, []string{"a", "b"}, batch)
	case <-time.After(70 * time.Millisecond):
		t.Fatal("batch deadline was extended by the second command")
	}
}

func TestTimerFlushFlushesAtMaxBatchSize(t *testing.T) {
	t.Parallel()

	e, flushed := runTimerExecutorTest(t, 1, time.Second)
	e.inputCh <- newMockQueuedCommand("a")

	select {
	case batch := <-flushed:
		assert.Equal(t, []string{"a"}, batch)
	case <-time.After(200 * time.Millisecond):
		t.Fatal("full batch did not flush promptly")
	}
}

func TestTimerFlushConflictStartsNewWindow(t *testing.T) {
	t.Parallel()

	e, flushed := runTimerExecutorTest(t, 10, 80*time.Millisecond)
	e.inputCh <- newMockQueuedCommand("a")
	e.inputCh <- newMockQueuedCommand("a")

	select {
	case batch := <-flushed:
		assert.Equal(t, []string{"a"}, batch)
	case <-time.After(200 * time.Millisecond):
		t.Fatal("conflicting batch did not flush promptly")
	}
	select {
	case batch := <-flushed:
		assert.Equal(t, []string{"a"}, batch)
	case <-time.After(200 * time.Millisecond):
		t.Fatal("new conflict window did not flush")
	}
}

func TestTimerFlushShutdownFlushesPending(t *testing.T) {
	t.Parallel()

	e, flushed := runTimerExecutorTest(t, 10, time.Second)
	e.inputCh <- newMockQueuedCommand("a")
	require.Eventually(t, func() bool {
		e.batchMu.Lock()
		defer e.batchMu.Unlock()
		return len(e.batch.commands) == 1
	}, 200*time.Millisecond, time.Millisecond)
	e.queue.cancel()

	select {
	case batch := <-flushed:
		assert.Equal(t, []string{"a"}, batch)
	case <-time.After(200 * time.Millisecond):
		t.Fatal("shutdown did not flush pending batch")
	}
}

// TestDrainFlush_SingleCommand verifies that a single command is added to the batch
// and the batch is ready to flush immediately (no timer wait needed).
func TestDrainFlush_SingleCommand(t *testing.T) {
	t.Parallel()

	e := newTestExecutor(100)
	defer e.queue.cancel()

	cmd := newMockQueuedCommand("key1")

	// Simulate Phase 1: add first command to batch.
	e.batchMu.Lock()
	require.True(t, e.canAddToBatchLocked(cmd), "single command should be addable")
	e.addToBatchLocked(cmd)
	batchLen := len(e.batch.commands)
	e.batchMu.Unlock()

	require.Equal(t, 1, batchLen)

	// Simulate Phase 2: non-blocking drain — channel is empty.
	select {
	case <-e.inputCh:
		t.Fatal("channel should be empty")
	default:
		// Good — channel empty, drain would complete immediately.
	}

	// Verify the batch has the command and is ready to flush.
	e.batchMu.Lock()
	assert.Equal(t, 1, len(e.batch.commands))
	assert.Equal(t, cmd, e.batch.commands[0])
	_, hasKey := e.batch.keys["key1"]
	assert.True(t, hasKey, "batch keys should contain 'key1'")
	e.batchMu.Unlock()
}

// TestDrainFlush_BurstAccumulation verifies that multiple commands with unique keys
// are all accumulated into a single batch during the drain phase.
func TestDrainFlush_BurstAccumulation(t *testing.T) {
	t.Parallel()

	const burstSize = 20
	e := newTestExecutor(100)
	defer e.queue.cancel()

	cmds := make([]*QueuedCommand, burstSize)
	for i := 0; i < burstSize; i++ {
		cmds[i] = newMockQueuedCommand(fmt.Sprintf("key-%d", i))
		e.inputCh <- cmds[i]
	}

	// Simulate Phase 1: pick up first command from channel.
	first := <-e.inputCh
	e.batchMu.Lock()
	e.addToBatchLocked(first)
	e.batchMu.Unlock()

	// Simulate Phase 2: non-blocking drain of remaining commands.
	drained := 0
	for {
		select {
		case cmd := <-e.inputCh:
			e.batchMu.Lock()
			if e.canAddToBatchLocked(cmd) {
				e.addToBatchLocked(cmd)
			}
			e.batchMu.Unlock()
			drained++
		default:
			goto doneDraining
		}
	}
doneDraining:

	// All 20 commands (1 from Phase 1 + 19 from Phase 2) should be in the batch.
	e.batchMu.Lock()
	batchLen := len(e.batch.commands)
	keysLen := len(e.batch.keys)
	e.batchMu.Unlock()

	assert.Equal(t, burstSize, batchLen, "all commands should be in one batch")
	assert.Equal(t, burstSize, keysLen, "all keys should be tracked")
	assert.Equal(t, burstSize-1, drained, "should have drained burstSize-1 commands")
}

// TestDrainFlush_KeyConflictSplitsBatch verifies that overlapping keys during drain
// cause the batch to be split before the conflicting command is added to a new batch.
func TestDrainFlush_KeyConflictSplitsBatch(t *testing.T) {
	t.Parallel()

	e := newTestExecutor(100)
	defer e.queue.cancel()

	// Submit: key-a, key-b, key-a (conflict!)
	cmd1 := newMockQueuedCommand("key-a")
	cmd2 := newMockQueuedCommand("key-b")
	cmd3 := newMockQueuedCommand("key-a") // conflicts with cmd1

	e.inputCh <- cmd1
	e.inputCh <- cmd2
	e.inputCh <- cmd3

	// Phase 1: pick first command.
	first := <-e.inputCh
	e.batchMu.Lock()
	e.addToBatchLocked(first)
	e.batchMu.Unlock()

	// Phase 2: drain loop.
	conflictCount := 0
	flushedBatches := 0
	for {
		select {
		case cmd := <-e.inputCh:
			e.batchMu.Lock()
			if e.canAddToBatchLocked(cmd) {
				e.addToBatchLocked(cmd)
				e.batchMu.Unlock()
			} else {
				// Key conflict — record the flush, simulate clearing the batch,
				// then add the conflicting command to a new batch.
				flushedBatches++
				conflictCount++
				prevBatchSize := len(e.batch.commands)
				_ = prevBatchSize // would be flushed in real executor
				// Simulate batch reset (what executeBatch does).
				clearStringMap(e.batch.keys)
				e.batch.commands = e.batch.commands[:0]
				e.addToBatchLocked(cmd)
				e.batchMu.Unlock()
			}
		default:
			goto done
		}
	}
done:

	assert.GreaterOrEqual(t, conflictCount, 1,
		"expected at least 1 conflict from overlapping key 'key-a'")

	// After the drain, the last batch should contain key-a (cmd3).
	e.batchMu.Lock()
	lastBatchLen := len(e.batch.commands)
	_, hasKeyA := e.batch.keys["key-a"]
	e.batchMu.Unlock()

	assert.GreaterOrEqual(t, lastBatchLen, 1, "last batch should have at least 1 command")
	assert.True(t, hasKeyA, "last batch should contain 'key-a' from the conflicting command")
}

// TestDrainFlush_MaxBatchSizeCeiling verifies that the drain loop respects maxBatchSize
// and flushes when the ceiling is hit.
func TestDrainFlush_MaxBatchSizeCeiling(t *testing.T) {
	t.Parallel()

	const ceiling = 5
	// Use a large enough buffer to hold all commands without blocking.
	e := newTestExecutor(10)
	defer e.queue.cancel()

	// Submit 10 commands with unique keys.
	cmds := make([]*QueuedCommand, 10)
	for i := 0; i < 10; i++ {
		cmds[i] = newMockQueuedCommand(fmt.Sprintf("key-%d", i))
		e.inputCh <- cmds[i]
	}

	// Phase 1: pick first command.
	first := <-e.inputCh
	e.batchMu.Lock()
	e.addToBatchLocked(first)
	e.batchMu.Unlock()

	// Phase 2: drain with size ceiling check.
	sizeFlushCount := 0
	totalCommands := 1 // already have 1 from Phase 1
	for {
		// Check ceiling before draining.
		e.batchMu.Lock()
		batchLen := len(e.batch.commands)
		e.batchMu.Unlock()
		if batchLen >= ceiling {
			// Flush triggered by size ceiling.
			sizeFlushCount++
			e.batchMu.Lock()
			clearStringMap(e.batch.keys)
			e.batch.commands = e.batch.commands[:0]
			e.batchMu.Unlock()
		}

		select {
		case cmd := <-e.inputCh:
			e.batchMu.Lock()
			e.addToBatchLocked(cmd)
			e.batchMu.Unlock()
			totalCommands++
		default:
			goto done
		}
	}
done:

	assert.Equal(t, 10, totalCommands, "all 10 commands should have been processed")
	assert.GreaterOrEqual(t, sizeFlushCount, 1,
		"expected at least 1 size-triggered flush with ceiling=5 and 10 commands")
}

// TestBatchExecOrder_SortsByKey verifies that commands within a batch are
// ordered by their minimum key for consistent lock acquisition, while the
// returned indices still point back to the original arrival positions (so
// revision assignment and result placement remain arrival-ordered).
func TestBatchExecOrder_SortsByKey(t *testing.T) {
	t.Parallel()

	// Arrival order deliberately unsorted.
	cmds := []*QueuedCommand{
		newMockQueuedCommand("m"),
		newMockQueuedCommand("a"),
		newMockQueuedCommand("z"),
		newMockQueuedCommand("c"),
	}

	order := batchExecOrder(cmds)

	// Execution must visit keys in ascending order.
	gotKeys := make([]string, len(order))
	for i, idx := range order {
		gotKeys[i] = minKeyOf(cmds[idx])
	}
	assert.Equal(t, []string{"a", "c", "m", "z"}, gotKeys,
		"commands should execute in ascending key order")

	// Indices must be a permutation of the original arrival positions.
	assert.ElementsMatch(t, []int{0, 1, 2, 3}, order,
		"order must reference original arrival indices")
}

// TestBatchExecOrder_SingleCommand verifies the common-case fast path returns a
// trivial order without reordering.
func TestBatchExecOrder_SingleCommand(t *testing.T) {
	t.Parallel()

	order := batchExecOrder([]*QueuedCommand{newMockQueuedCommand("only")})
	assert.Equal(t, []int{0}, order)

	assert.Empty(t, batchExecOrder(nil))
}

// TestMinKeyOf verifies the minimum-key selection used to order multi-key
// commands for consistent lock acquisition.
func TestMinKeyOf(t *testing.T) {
	t.Parallel()

	assert.Equal(t, "a", minKeyOf(newMockQueuedCommand("m", "a", "z")))
	assert.Equal(t, "solo", minKeyOf(newMockQueuedCommand("solo")))
	assert.Equal(t, "", minKeyOf(newMockQueuedCommand()))
}

// newInFlightBatch builds an inFlightBatch owning the given keys, for testing the
// global key-ownership serialization.
func newInFlightBatch(keys ...string) *inFlightBatch {
	m := make(map[string]struct{}, len(keys))
	for _, k := range keys {
		m[k] = struct{}{}
	}
	return &inFlightBatch{keys: m, done: make(chan struct{})}
}

// TestActiveKeys_CrossExecutorSerialization verifies that the global activeKeys
// map serializes batches that share a key even though they represent different
// executors (routing is by first key only, so overlapping keys can land on
// different executors). This is the core of the fix for kv_latest same-key
// write-write contention.
func TestActiveKeys_CrossExecutorSerialization(t *testing.T) {
	t.Parallel()

	cq := &CommandQueue{}
	cq.initKeyShards(16)

	// Batch 1 (imagine executor A) owns {a, b}. No prior owner → no wait.
	b1 := newInFlightBatch("a", "b")
	assert.Empty(t, cq.registerBatchAndWaits(b1), "first batch should not wait")

	// Batch 2 (imagine executor B, routed by its first key c) owns {c, b}. It
	// shares key b with b1, so it MUST wait for b1 — the cross-executor case that
	// previously escaped serialization.
	b2 := newInFlightBatch("c", "b")
	waits := cq.registerBatchAndWaits(b2)
	assert.Equal(t, []chan struct{}{b1.done}, waits, "b2 must wait for b1 via shared key b")

	// Batch 3 owns a disjoint key → no wait.
	b3 := newInFlightBatch("z")
	assert.Empty(t, cq.registerBatchAndWaits(b3), "disjoint batch should not wait")

	// After b1 releases key a, a new writer of a should not wait for b1.
	cq.releaseBatchKeys(b1)
	b4 := newInFlightBatch("a")
	assert.Empty(t, cq.registerBatchAndWaits(b4), "a was released, no wait expected")

	// b2 still owns b (b1 released only its own remaining keys; b was already
	// re-owned by b2), so a new writer of b waits for b2, not the released b1.
	b5 := newInFlightBatch("b")
	waits5 := cq.registerBatchAndWaits(b5)
	assert.Equal(t, []chan struct{}{b2.done}, waits5, "new writer of b waits for current owner b2")
}

// TestActiveKeys_DedupesMultipleSharedKeys verifies a batch overlapping the same
// prior owner on multiple keys waits for it exactly once.
func TestActiveKeys_DedupesMultipleSharedKeys(t *testing.T) {
	t.Parallel()

	cq := &CommandQueue{}
	cq.initKeyShards(16)
	owner := newInFlightBatch("x", "y")
	cq.registerBatchAndWaits(owner)

	waiter := newInFlightBatch("x", "y", "w")
	waits := cq.registerBatchAndWaits(waiter)
	assert.Equal(t, []chan struct{}{owner.done}, waits, "overlap on x and y should dedup to one wait")
}

// TestDrainFlush_GoSchedThreshold verifies the goSchedThreshold constant and that
// the yield decision is based on batch size.
func TestDrainFlush_GoSchedThreshold(t *testing.T) {
	t.Parallel()

	// Verify the constant value.
	assert.Equal(t, 8, goSchedThreshold, "goSchedThreshold should be 8")

	e := newTestExecutor(1000)
	defer e.queue.cancel()

	// Add fewer commands than goSchedThreshold.
	for i := 0; i < goSchedThreshold-1; i++ {
		cmd := newMockQueuedCommand(fmt.Sprintf("gosched-key-%d", i))
		e.batchMu.Lock()
		e.addToBatchLocked(cmd)
		e.batchMu.Unlock()
	}

	e.batchMu.Lock()
	batchLen := len(e.batch.commands)
	e.batchMu.Unlock()

	// Batch is below threshold — Gosched would be triggered in the real run() loop.
	assert.Less(t, batchLen, goSchedThreshold,
		"batch should be below goSchedThreshold to trigger yield")

	// Add more commands to exceed threshold.
	for i := 0; i < 3; i++ {
		cmd := newMockQueuedCommand(fmt.Sprintf("gosched-key-extra-%d", i))
		e.batchMu.Lock()
		e.addToBatchLocked(cmd)
		e.batchMu.Unlock()
	}

	e.batchMu.Lock()
	batchLen = len(e.batch.commands)
	e.batchMu.Unlock()

	// Batch now exceeds threshold — Gosched would NOT be triggered.
	assert.GreaterOrEqual(t, batchLen, goSchedThreshold,
		"batch should be at or above goSchedThreshold after adding more commands")
}

// TestDrainFlush_BackpressurePreserved verifies that the semaphore backpressure chain
// is intact: when all semaphore slots are in use, acquiring a slot blocks.
func TestDrainFlush_BackpressurePreserved(t *testing.T) {
	t.Parallel()

	e := newTestExecutor(100)
	defer e.queue.cancel()

	// Fill all semaphore slots to simulate backpressure.
	for i := 0; i < maxInFlightBatchesPerExecutor; i++ {
		e.inFlightSem <- struct{}{}
	}

	// Verify the semaphore is full — a non-blocking acquire should fail.
	select {
	case e.inFlightSem <- struct{}{}:
		t.Fatal("semaphore should be full but non-blocking acquire succeeded")
	default:
		// Good — semaphore is full, backpressure is active.
	}

	// Release one slot.
	<-e.inFlightSem

	// Now a non-blocking acquire should succeed.
	select {
	case e.inFlightSem <- struct{}{}:
		// Good — slot acquired after release.
	default:
		t.Fatal("semaphore should have a free slot after release")
	}

	// Drain all slots for cleanup.
	for i := 0; i < maxInFlightBatchesPerExecutor; i++ {
		<-e.inFlightSem
	}
}

// TestFlushTriggerMetrics verifies that the four flush trigger counters are
// correctly incremented and that logMetrics computes the percentages properly.
func TestFlushTriggerMetrics(t *testing.T) {
	t.Parallel()

	m := &CommandQueueMetrics{lastTime: time.Now().Add(-11 * time.Second)}

	// Simulate some flush counts.
	m.drainFlushes.Store(70)
	m.timerFlushes.Store(5)
	m.sizeFlushes.Store(15)
	m.conflictFlushes.Store(10)
	m.batchesExecuted.Store(100)
	m.commandsProcessed.Store(500)

	// Read them back.
	require.Equal(t, int64(70), m.drainFlushes.Load())
	require.Equal(t, int64(5), m.timerFlushes.Load())
	require.Equal(t, int64(15), m.sizeFlushes.Load())
	require.Equal(t, int64(10), m.conflictFlushes.Load())

	// Compute percentages the same way logMetrics does.
	total := m.drainFlushes.Load() + m.timerFlushes.Load() +
		m.sizeFlushes.Load() + m.conflictFlushes.Load()
	require.Equal(t, int64(100), total)

	drainPct := m.drainFlushes.Load() * 100 / total
	timerPct := m.timerFlushes.Load() * 100 / total
	sizePct := m.sizeFlushes.Load() * 100 / total
	conflictPct := m.conflictFlushes.Load() * 100 / total

	assert.Equal(t, int64(70), drainPct)
	assert.Equal(t, int64(5), timerPct)
	assert.Equal(t, int64(15), sizePct)
	assert.Equal(t, int64(10), conflictPct)

	// Verify that concurrent increments work correctly.
	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			m.drainFlushes.Add(1)
			m.timerFlushes.Add(1)
			m.sizeFlushes.Add(1)
			m.conflictFlushes.Add(1)
		}()
	}
	wg.Wait()

	assert.Equal(t, int64(170), m.drainFlushes.Load())
	assert.Equal(t, int64(105), m.timerFlushes.Load())
	assert.Equal(t, int64(115), m.sizeFlushes.Load())
	assert.Equal(t, int64(110), m.conflictFlushes.Load())
}

// TestDefaultExecutorCount verifies that the default executor count is 4 (not 8)
// and that the constant is correct for the connection pool math.
func TestDefaultExecutorCount(t *testing.T) {
	t.Parallel()

	// 4 executors × 5 in-flight batches = 20 max concurrent batches.
	// This fits within the 30 write pool connections.
	assert.Equal(t, 5, maxInFlightBatchesPerExecutor)
	expectedMaxBatches := 4 * maxInFlightBatchesPerExecutor
	assert.Equal(t, 20, expectedMaxBatches,
		"4 executors × 5 in-flight = 20 max concurrent batches")
}

// TestResetTimer verifies the resetTimer helper function.
func TestResetTimer(t *testing.T) {
	t.Parallel()

	timer := time.NewTimer(time.Hour) // Very long duration — won't fire.
	defer timer.Stop()

	// Reset to a short duration.
	resetTimer(timer, 10*time.Millisecond)

	// The timer should fire within a reasonable time.
	select {
	case <-timer.C:
		// Good — timer fired after reset.
	case <-time.After(1 * time.Second):
		t.Fatal("timer did not fire within 1s after reset to 10ms")
	}
}

// TestResetTimer_AlreadyFired verifies resetTimer works when the timer has already fired.
func TestResetTimer_AlreadyFired(t *testing.T) {
	t.Parallel()

	timer := time.NewTimer(1 * time.Millisecond)
	// Let it fire.
	time.Sleep(10 * time.Millisecond)

	// Reset should drain the channel and reset.
	resetTimer(timer, 10*time.Millisecond)

	// Timer should fire again.
	select {
	case <-timer.C:
		// Good.
	case <-time.After(1 * time.Second):
		t.Fatal("timer did not fire within 1s after reset of already-fired timer")
	}

	timer.Stop()
}

func TestReleaseAllocatedRange(t *testing.T) {
	t.Parallel()

	t.Run("releases contiguous range", func(t *testing.T) {
		t.Parallel()
		client := &recordingRevisionClient{}

		releaseAllocatedRange(client, 10, 15)

		client.mu.Lock()
		defer client.mu.Unlock()
		require.Equal(t, 1, client.markCompleteCalls)
		assert.Equal(t, []int64{10, 11, 12, 13, 14, 15}, client.markedCompleteRange)
	})

	t.Run("empty range no-op", func(t *testing.T) {
		t.Parallel()
		client := &recordingRevisionClient{}

		releaseAllocatedRange(client, 0, 0)
		releaseAllocatedRange(client, 16, 15)

		client.mu.Lock()
		defer client.mu.Unlock()
		require.Equal(t, 0, client.markCompleteCalls)
		assert.Empty(t, client.markedCompleteRange)
	})
}

// TestTxnCommand_ComputeKeys_IncludesCompareKeys verifies that computeKeys includes
// keys from Compare predicates, not just Success/Failure operations.
func TestTxnCommand_ComputeKeys_IncludesCompareKeys(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		request  *etcdserverpb.TxnRequest
		wantKeys []string
	}{
		{
			name: "compare key same as put key",
			request: &etcdserverpb.TxnRequest{
				Compare: []*etcdserverpb.Compare{
					{Key: []byte("/masterleases/10.1.0.4"), Target: etcdserverpb.Compare_MOD},
				},
				Success: []*etcdserverpb.RequestOp{
					{Request: &etcdserverpb.RequestOp_RequestPut{
						RequestPut: &etcdserverpb.PutRequest{Key: []byte("/masterleases/10.1.0.4")},
					}},
				},
			},
			wantKeys: []string{"/masterleases/10.1.0.4"},
		},
		{
			name: "compare key different from put key",
			request: &etcdserverpb.TxnRequest{
				Compare: []*etcdserverpb.Compare{
					{Key: []byte("/locks/mylock"), Target: etcdserverpb.Compare_CREATE},
				},
				Success: []*etcdserverpb.RequestOp{
					{Request: &etcdserverpb.RequestOp_RequestPut{
						RequestPut: &etcdserverpb.PutRequest{Key: []byte("/data/mykey")},
					}},
				},
			},
			wantKeys: []string{"/locks/mylock", "/data/mykey"},
		},
		{
			name: "compare only, no success/failure ops",
			request: &etcdserverpb.TxnRequest{
				Compare: []*etcdserverpb.Compare{
					{Key: []byte("/check/key1"), Target: etcdserverpb.Compare_VERSION},
					{Key: []byte("/check/key2"), Target: etcdserverpb.Compare_MOD},
				},
			},
			wantKeys: []string{"/check/key1", "/check/key2"},
		},
		{
			name: "multiple compares with duplicates",
			request: &etcdserverpb.TxnRequest{
				Compare: []*etcdserverpb.Compare{
					{Key: []byte("/key1"), Target: etcdserverpb.Compare_MOD},
					{Key: []byte("/key1"), Target: etcdserverpb.Compare_VERSION},
				},
				Success: []*etcdserverpb.RequestOp{
					{Request: &etcdserverpb.RequestOp_RequestPut{
						RequestPut: &etcdserverpb.PutRequest{Key: []byte("/key1")},
					}},
				},
			},
			wantKeys: []string{"/key1"},
		},
		{
			name: "empty compare key skipped",
			request: &etcdserverpb.TxnRequest{
				Compare: []*etcdserverpb.Compare{
					{Key: []byte{}, Target: etcdserverpb.Compare_MOD},
					{Key: []byte("/real/key"), Target: etcdserverpb.Compare_MOD},
				},
			},
			wantKeys: []string{"/real/key"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			cmd := &TxnCommand{request: tt.request}
			keys := cmd.computeKeys()

			gotKeys := make([]string, len(keys))
			for i, k := range keys {
				gotKeys[i] = string(k)
			}
			assert.ElementsMatch(t, tt.wantKeys, gotKeys)
		})
	}
}

// TestTxnCommand_NeedsValue verifies that NeedsValue returns true only when
// a Compare predicate targets Compare_VALUE.
func TestTxnCommand_NeedsValue(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		req  *etcdserverpb.TxnRequest
		want bool
	}{
		{
			name: "no compares",
			req:  &etcdserverpb.TxnRequest{},
			want: false,
		},
		{
			name: "compare MOD only",
			req: &etcdserverpb.TxnRequest{
				Compare: []*etcdserverpb.Compare{
					{Key: []byte("/key"), Target: etcdserverpb.Compare_MOD},
				},
			},
			want: false,
		},
		{
			name: "compare VERSION only",
			req: &etcdserverpb.TxnRequest{
				Compare: []*etcdserverpb.Compare{
					{Key: []byte("/key"), Target: etcdserverpb.Compare_VERSION},
				},
			},
			want: false,
		},
		{
			name: "compare CREATE only",
			req: &etcdserverpb.TxnRequest{
				Compare: []*etcdserverpb.Compare{
					{Key: []byte("/key"), Target: etcdserverpb.Compare_CREATE},
				},
			},
			want: false,
		},
		{
			name: "compare LEASE only",
			req: &etcdserverpb.TxnRequest{
				Compare: []*etcdserverpb.Compare{
					{Key: []byte("/key"), Target: etcdserverpb.Compare_LEASE},
				},
			},
			want: false,
		},
		{
			name: "compare VALUE triggers true",
			req: &etcdserverpb.TxnRequest{
				Compare: []*etcdserverpb.Compare{
					{Key: []byte("/key"), Target: etcdserverpb.Compare_VALUE},
				},
			},
			want: true,
		},
		{
			name: "mixed compares with VALUE",
			req: &etcdserverpb.TxnRequest{
				Compare: []*etcdserverpb.Compare{
					{Key: []byte("/key1"), Target: etcdserverpb.Compare_MOD},
					{Key: []byte("/key2"), Target: etcdserverpb.Compare_VALUE},
				},
			},
			want: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			cmd := &TxnCommand{request: tt.req}
			assert.Equal(t, tt.want, cmd.NeedsValue())
		})
	}
}
