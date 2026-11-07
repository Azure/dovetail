// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"sync"
)

// inboxShardCount is the number of independently locked queues per executor.
// Submitters pick a shard by key hash, so thousands of concurrent requests
// for one executor spread across this many short critical sections instead of
// one channel lock.
const inboxShardCount = 8

type inboxShard struct {
	mu     sync.Mutex
	items  []*QueuedCommand
	closed bool
	// Keep neighbouring shards' mutexes off the same cache line.
	_ [64]byte
}

// commandInbox is an executor's multi-producer, single-consumer command queue.
//
// Producers append to a shard under its mutex and then post a token to wake
// (capacity 1). The executor waits on wake and takes every queued command in
// one pass over the shards, so a burst of N commands costs N short appends
// and one drain rather than N channel operations on a shared lock.
//
// Commands with the same first key always use the same shard, and the
// executor drains shards in a fixed order, so same-key commands keep their
// submission order.
//
// A wake token is posted after every append, and the executor only blocks
// after a drain found every shard empty, so an append is never missed: either
// the drain saw it, or its token is still pending.
type commandInbox struct {
	shards [inboxShardCount]inboxShard
	wake   chan struct{}

	// Owned by the executor goroutine.
	pending []*QueuedCommand
	next    int
}

func newCommandInbox() *commandInbox {
	return &commandInbox{wake: make(chan struct{}, 1)}
}

// push queues qc on the shard selected by shardHash. It returns false, without
// queueing, once the inbox is closed.
func (in *commandInbox) push(shardHash uint64, qc *QueuedCommand) bool {
	s := &in.shards[shardHash%inboxShardCount]
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return false
	}
	s.items = append(s.items, qc)
	s.mu.Unlock()
	select {
	case in.wake <- struct{}{}:
	default:
	}
	return true
}

// pop returns the next queued command without blocking. Executor only.
func (in *commandInbox) pop() (*QueuedCommand, bool) {
	if in.next >= len(in.pending) {
		in.refill()
		if len(in.pending) == 0 {
			return nil, false
		}
	}
	qc := in.pending[in.next]
	in.pending[in.next] = nil
	in.next++
	return qc, true
}

func (in *commandInbox) refill() {
	in.pending = in.pending[:0]
	in.next = 0
	for i := range in.shards {
		s := &in.shards[i]
		s.mu.Lock()
		if len(s.items) > 0 {
			in.pending = append(in.pending, s.items...)
			clear(s.items)
			s.items = s.items[:0]
		}
		s.mu.Unlock()
	}
}

// close rejects later pushes and returns every command still queued.
// Executor only.
func (in *commandInbox) close() []*QueuedCommand {
	rest := append([]*QueuedCommand(nil), in.pending[in.next:]...)
	clear(in.pending)
	in.pending = in.pending[:0]
	in.next = 0
	for i := range in.shards {
		s := &in.shards[i]
		s.mu.Lock()
		s.closed = true
		rest = append(rest, s.items...)
		clear(s.items)
		s.items = nil
		s.mu.Unlock()
	}
	return rest
}
