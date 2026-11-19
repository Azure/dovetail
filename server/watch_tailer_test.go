// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/proto/etcd/mvccpb"
)

// tailLog is an in-memory event log: kv_events with a safe revision.
type tailLog struct {
	mu      sync.Mutex
	events  []*backend.Event
	nextEID int64
	safe    atomic.Int64
	// allKeyReads counts unfiltered reads, the tailer's own.
	allKeyReads atomic.Int64
	// unfixedAllKeyReads counts those without backend.WithFixedScanLimit.
	unfixedAllKeyReads atomic.Int64
}

// write appends one revision holding an event per key and makes it visible.
func (l *tailLog) write(keys ...string) int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	rev := l.safe.Load() + 1
	for _, k := range keys {
		l.nextEID++
		l.events = append(l.events, &backend.Event{
			EventID: l.nextEID, Revision: rev, ModRevision: rev, CreateRevision: rev, Version: 1,
			Key: []byte(k), Value: fmt.Appendf(nil, "v%d", rev), EventType: backend.EventTypePut,
		})
	}
	l.safe.Store(rev)
	return rev
}

type tailLogSnapshot struct {
	*replayLegacySnapshot
	log *tailLog
}

func (s *tailLogSnapshot) ForEachEventInRevisionRangeFilteredAfter(ctx context.Context, min, max, after int64, limit int, key, rangeEnd []byte, fn func(*backend.Event) bool) error {
	if key == nil {
		s.log.allKeyReads.Add(1)
		if !backend.IsFixedScanLimit(ctx) {
			s.log.unfixedAllKeyReads.Add(1)
		}
	}
	return s.scan(ctx, min, max, after, limit, key, rangeEnd, fn)
}

func (l *tailLog) store() *mockBroadcasterStorer {
	snap := func(context.Context) (*Snapshot, error) {
		l.mu.Lock()
		events := append([]*backend.Event(nil), l.events...)
		l.mu.Unlock()
		return NewSnapshot(&tailLogSnapshot{replayLegacySnapshot: &replayLegacySnapshot{events: events}, log: l}), nil
	}
	return &mockBroadcasterStorer{snapshotFn: snap, safeRevisionFn: l.safe.Load, revisionFn: l.safe.Load}
}

// newTailerBroadcaster returns a broadcaster in tailer mode that is not
// running, so tests drive admitJoins and step themselves.
func newTailerBroadcaster(t *testing.T, log *tailLog, bufSize, pageLimit int) *DefaultBroadcaster {
	t.Helper()
	b := NewBroadcaster(log.store()).(*DefaultBroadcaster)
	b.watcherEventBufSize = bufSize
	b.watchIndexScanLimit = pageLimit
	b.watcherPollDuration = 5 * time.Millisecond
	b.ctx, b.cancelFn = context.WithCancel(context.Background())
	t.Cleanup(func() {
		b.cancelFn()
		b.wg.Wait()
	})
	return b
}

// pump runs the tailer until it has nothing more to read.
func pump(t *testing.T, tl *watchTailer) {
	t.Helper()
	for range 100 {
		tl.admitJoins(tl.b.ctx)
		more, err := tl.step(tl.b.ctx)
		require.NoError(t, err)
		if !more {
			return
		}
	}
	t.Fatal("tailer did not settle")
}

type delivered struct {
	key string
	rev int64
}

// drain takes everything buffered for w.
func drain(w *WatcherInfo) []delivered {
	var out []delivered
	for {
		msg, ok := w.tryReceive()
		if !ok {
			return out
		}
		if msg.event.Kv != nil {
			out = append(out, delivered{string(msg.event.Kv.Key), msg.event.Kv.ModRevision})
		}
	}
}

func TestWatchTailerDeliversMatchingEvents(t *testing.T) {
	t.Parallel()
	log := &tailLog{}
	log.write("/seed")
	b := newTailerBroadcaster(t, log, 100, 3)
	prefix := b.Get(b.RegisterWithFilter(0, []byte("/a/"), []byte("/a0"), false, false, nil))
	exact := b.Get(b.RegisterWithFilter(0, []byte("/b"), nil, false, false, nil))
	puts := b.Get(b.RegisterWithFilter(0, []byte("/"), []byte("0"), false, false, []mvccpb.Event_EventType{mvccpb.DELETE}))

	r2 := log.write("/a/1", "/b", "/c")
	r3 := log.write("/a/2")
	r4 := log.write("/c", "/a/3", "/a/4", "/b") // spans a page boundary
	pump(t, b.tailer)

	require.Equal(t, []delivered{{"/a/1", r2}, {"/a/2", r3}, {"/a/3", r4}, {"/a/4", r4}}, drain(prefix))
	require.Equal(t, []delivered{{"/b", r2}, {"/b", r4}}, drain(exact))
	require.Empty(t, drain(puts), "the filter excludes every put")
	require.Positive(t, log.allKeyReads.Load())
	require.Zero(t, log.unfixedAllKeyReads.Load(), "tailer scans are limited to the fixed scan limit")
	for _, w := range []*WatcherInfo{prefix, exact, puts} {
		rev, seq := w.LastDeliveredCursor()
		require.Equal(t, [2]int64{r4, 0}, [2]int64{rev, seq}, "members are complete through the safe revision")
		require.False(t, w.isReplaying())
	}
}

func TestWatchTailerDoesNotReadWithoutWatchers(t *testing.T) {
	t.Parallel()
	log := &tailLog{}
	b := newTailerBroadcaster(t, log, 100, 10)
	for range 5 {
		log.write("/k")
		pump(t, b.tailer)
	}
	require.Zero(t, log.allKeyReads.Load())

	w := b.Get(b.RegisterWithFilter(0, []byte("/k"), nil, false, false, nil))
	rev := log.write("/k")
	pump(t, b.tailer)
	require.Equal(t, []delivered{{"/k", rev}}, drain(w), "a new watcher starts after the current revision")
	require.Equal(t, int64(1), log.allKeyReads.Load())
}

// A joiner behind the tailer reads its gap from history; one ahead of it is
// served by cursor. Neither sees an event twice.
func TestWatchTailerJoinFillsGap(t *testing.T) {
	t.Parallel()
	log := &tailLog{}
	b := newTailerBroadcaster(t, log, 100, 10)
	member := b.Get(b.RegisterWithFilter(0, []byte("/k"), nil, false, false, nil))
	r1 := log.write("/k")
	r2 := log.write("/k")
	r3 := log.write("/k")
	pump(t, b.tailer)
	require.Len(t, drain(member), 3)

	// Registered when the safe revision was r1; the tailer is at r3.
	behind := NewWatcherInfo(1001, r1+1, []byte("/k"), nil, false, false, nil)
	behind.owner = b
	behind.SetLastDeliveredCursor(r1, 0)
	b.tailer.join(behind)
	r4 := log.write("/k")
	pump(t, b.tailer)
	require.Equal(t, []delivered{{"/k", r2}, {"/k", r3}, {"/k", r4}}, drain(behind))
	require.Equal(t, []delivered{{"/k", r4}}, drain(member))
}

// A watcher whose channel fills leaves the tailer without holding back the
// others, catches up from history once it drains, and rejoins: it gets every
// event once, in order.
func TestWatchTailerSlowWatcherCatchesUp(t *testing.T) {
	t.Parallel()
	log := &tailLog{}
	b := newTailerBroadcaster(t, log, 4, 100)
	go b.tailer.run(b.ctx)
	slow := b.Get(b.RegisterWithFilter(0, []byte("/k"), nil, false, false, nil))
	fast := b.Get(b.RegisterWithFilter(0, []byte("/k"), nil, false, false, nil))
	require.Eventually(t, func() bool {
		b.tailer.mu.Lock()
		defer b.tailer.mu.Unlock()
		return len(b.tailer.members) == 2
	}, 5*time.Second, time.Millisecond)

	var want []delivered
	var fastGot []delivered
	for range 20 {
		want = append(want, delivered{"/k", log.write("/k")})
		b.tailer.wake()
		require.Eventually(t, func() bool {
			fastGot = append(fastGot, drain(fast)...)
			return len(fastGot) == len(want)
		}, 5*time.Second, time.Millisecond, "the fast watcher is not held back")
	}
	require.Equal(t, want, fastGot)

	var slowGot []delivered
	require.Eventually(t, func() bool {
		slowGot = append(slowGot, drain(slow)...)
		return len(slowGot) >= len(want)
	}, 10*time.Second, 5*time.Millisecond)
	require.Equal(t, want, slowGot)
}

// Replay from a past revision hands off to the tailer without a gap or a
// duplicate while writes continue.
func TestWatchTailerReplayHandoff(t *testing.T) {
	t.Parallel()
	log := &tailLog{}
	b := newTailerBroadcaster(t, log, 1000, 7)
	go b.tailer.run(b.ctx)
	var want []delivered
	for range 30 {
		want = append(want, delivered{"/k", log.write("/k", "/other")})
	}
	start := want[5].rev
	w := b.Get(b.RegisterWithFilter(start, []byte("/k"), nil, false, false, nil))
	for range 30 {
		want = append(want, delivered{"/k", log.write("/other", "/k")})
		b.Notify()
	}
	var got []delivered
	require.Eventually(t, func() bool {
		got = append(got, drain(w)...)
		return len(got) >= len(want)-5
	}, 10*time.Second, 2*time.Millisecond)
	require.Equal(t, want[5:], got)
}

// A default-start watch on an instance whose safe revision trails the fence
// starts after the fence: writes acknowledged before it are not delivered, and
// Created reports the fence.
func TestWatchTailerDefaultStartAfterFence(t *testing.T) {
	t.Parallel()
	log := &tailLog{}
	log.write("/k")
	b := newTailerBroadcaster(t, log, 100, 10)
	fence := log.safe.Load() + 2 // the leader allocated past two writes not yet visible here
	w := b.Get(b.RegisterWithFilterFenced(0, fence, []byte("/k"), nil, false, false, nil))
	require.Equal(t, fence, w.createdRevision)
	require.Equal(t, fence+1, w.StartRevision())

	log.write("/k")
	log.write("/k")
	pump(t, b.tailer)
	require.Empty(t, drain(w), "writes at or below the fence precede the watch")
	rev := log.write("/k")
	pump(t, b.tailer)
	require.Equal(t, []delivered{{"/k", rev}}, drain(w))
}

func TestWatchTailerUnregisterLeaves(t *testing.T) {
	t.Parallel()
	log := &tailLog{}
	b := newTailerBroadcaster(t, log, 100, 10)
	id := b.RegisterWithFilter(0, []byte("/k"), nil, false, false, nil)
	pump(t, b.tailer)
	b.Unregister(id)
	log.write("/k")
	pump(t, b.tailer)
	b.tailer.mu.Lock()
	defer b.tailer.mu.Unlock()
	require.Empty(t, b.tailer.members)
}
