// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestCommandInboxKeepsShardOrder(t *testing.T) {
	t.Parallel()

	in := newCommandInbox()
	var want []*QueuedCommand
	for i := range 10 {
		qc := newMockQueuedCommand(fmt.Sprintf("k%d", i))
		want = append(want, qc)
		require.True(t, in.push(3, qc))
	}
	for _, qc := range want {
		got, ok := in.pop()
		require.True(t, ok)
		require.Same(t, qc, got)
	}
	_, ok := in.pop()
	require.False(t, ok)
}

func TestCommandInboxDrainsAllShards(t *testing.T) {
	t.Parallel()

	in := newCommandInbox()
	for shard := range uint64(inboxShardCount) {
		require.True(t, in.push(shard, newMockQueuedCommand(fmt.Sprintf("s%d", shard))))
	}
	// One wake token covers the whole burst.
	require.Len(t, in.wake, 1)
	n := 0
	for {
		if _, ok := in.pop(); !ok {
			break
		}
		n++
	}
	require.Equal(t, inboxShardCount, n)
}

func TestCommandInboxCloseReturnsQueuedAndRejectsPush(t *testing.T) {
	t.Parallel()

	in := newCommandInbox()
	a, b, c := newMockQueuedCommand("a"), newMockQueuedCommand("b"), newMockQueuedCommand("c")
	require.True(t, in.push(0, a))
	require.True(t, in.push(1, b))
	require.True(t, in.push(1, c))
	got, ok := in.pop() // moves everything into pending
	require.True(t, ok)
	require.Same(t, a, got)

	rest := in.close()
	require.Equal(t, []*QueuedCommand{b, c}, rest)
	require.False(t, in.push(0, newMockQueuedCommand("late")))
	_, ok = in.pop()
	require.False(t, ok)
}

// TestCommandInboxNoLostWakeup runs concurrent producers against a consumer
// that blocks on the wake token only after finding the inbox empty, and
// requires every pushed command to be received.
func TestCommandInboxNoLostWakeup(t *testing.T) {
	t.Parallel()

	const producers, perProducer = 16, 2000
	in := newCommandInbox()
	done := make(chan int)
	go func() {
		n := 0
		for n < producers*perProducer {
			if _, ok := in.pop(); ok {
				n++
				continue
			}
			select {
			case <-in.wake:
			case <-time.After(5 * time.Second):
				done <- n
				return
			}
		}
		done <- n
	}()
	var wg sync.WaitGroup
	for p := range producers {
		wg.Go(func() {
			for i := range perProducer {
				in.push(uint64(p*perProducer+i), newMockQueuedCommand("k"))
			}
		})
	}
	wg.Wait()
	require.Equal(t, producers*perProducer, <-done)
}

// TestExecutorShutdownAnswersQueuedCommands checks that commands still in the
// inbox at shutdown get "command queue closed" rather than hanging, since
// Submit no longer watches the queue context.
func TestExecutorShutdownAnswersQueuedCommands(t *testing.T) {
	t.Parallel()

	e := newTestExecutor(10)
	queued := []*QueuedCommand{newMockQueuedCommand("x"), newMockQueuedCommand("y")}
	for _, qc := range queued {
		require.True(t, e.inbox.push(0, qc))
	}
	e.queue.cancel()
	e.flushAndShutdown()
	for _, qc := range queued {
		select {
		case r := <-qc.ResultCh:
			require.EqualError(t, r.Error, "command queue closed")
		default:
			t.Fatal("queued command got no result")
		}
	}
	require.False(t, e.inbox.push(0, newMockQueuedCommand("late")))
}
