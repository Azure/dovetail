// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/proto/etcd/mvccpb"
)

// TestDeliverHistoryReadsFreeCapacityInOneQuery catches up into a 512-slot
// channel already holding one event: one read fills its 511 free slots, as
// many as history holds, rather than pages of smaller sizes.
func TestDeliverHistoryReadsFreeCapacityInOneQuery(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name     string
		rows     int
		wantDone bool
	}{
		{name: "history fits", rows: 510, wantDone: true},
		{name: "history exactly fills", rows: 511, wantDone: false},
		{name: "history exceeds free capacity", rows: 600, wantDone: false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			events := replayCursorEvents(tt.rows)
			w := NewWatcherInfo(1, 10, nil, nil, false, false, nil)
			defer w.Cancel()
			w.ch = make(chan watchEvent, 512)
			w.ch <- watchEvent{}
			var pages []pageRead
			store := &mockBroadcasterStorer{snapshotFn: func(context.Context) (*Snapshot, error) {
				return NewSnapshot(&pageRecordingSnapshot{&replayCursorSnapshot{&replayLegacySnapshot{events: events}}, w, &pages}), nil
			}}
			b := NewBroadcaster(store).(*DefaultBroadcaster)
			done, err := b.deliverHistory(t.Context(), w, 10)
			require.NoError(t, err)
			require.Equal(t, tt.wantDone, done)
			require.Equal(t, []pageRead{{limit: 511, free: 511, rows: min(tt.rows, 511)}}, pages)
			require.Len(t, w.ch, 1+min(tt.rows, 511))
		})
	}
}

// TestSendHistoricalEventsReadsFreeCapacityInOneQuery replays 510 events into
// a 512-slot channel already holding one: one page, read by one query.
func TestSendHistoricalEventsReadsFreeCapacityInOneQuery(t *testing.T) {
	t.Parallel()
	events := replayCursorEvents(510)
	w := NewWatcherInfo(1, 10, nil, nil, false, false, nil)
	defer w.Cancel()
	w.ch = make(chan watchEvent, 512)
	w.ch <- watchEvent{}
	var pages []pageRead
	store := &mockBroadcasterStorer{
		revisionFn:     func() int64 { return 10 },
		safeRevisionFn: func() int64 { return 10 },
		snapshotFn: func(context.Context) (*Snapshot, error) {
			return NewSnapshot(&pageRecordingSnapshot{&replayCursorSnapshot{&replayLegacySnapshot{events: events}}, w, &pages}), nil
		},
	}
	b := NewBroadcaster(store).(*DefaultBroadcaster)
	require.NoError(t, b.sendHistoricalEvents(t.Context(), w))
	require.Equal(t, []pageRead{{limit: 511, free: 511, rows: 510}}, pages)
	require.Len(t, w.ch, 511)
}

// TestHistoryPagesAtScanLimitAreFixed catches up and replays 150 events into
// a 512-slot channel with a scan limit of 100. Pages limited to the scan
// limit, not to free capacity, are marked as fixed, so the backend may cache
// their query as it does the tailer's.
func TestHistoryPagesAtScanLimitAreFixed(t *testing.T) {
	t.Parallel()
	for _, replay := range []bool{false, true} {
		t.Run(fmt.Sprintf("replay=%t", replay), func(t *testing.T) {
			t.Parallel()
			events := replayCursorEvents(150)
			w := NewWatcherInfo(1, 10, nil, nil, false, false, nil)
			defer w.Cancel()
			w.ch = make(chan watchEvent, 512)
			var pages []pageRead
			store := &mockBroadcasterStorer{
				revisionFn:     func() int64 { return 10 },
				safeRevisionFn: func() int64 { return 10 },
				snapshotFn: func(context.Context) (*Snapshot, error) {
					return NewSnapshot(&pageRecordingSnapshot{&replayCursorSnapshot{&replayLegacySnapshot{events: events}}, w, &pages}), nil
				},
			}
			b := NewBroadcaster(store).(*DefaultBroadcaster)
			b.watchIndexScanLimit = 100
			if replay {
				require.NoError(t, b.sendHistoricalEvents(t.Context(), w))
			} else {
				for done := false; !done; {
					var err error
					done, err = b.deliverHistory(t.Context(), w, 10)
					require.NoError(t, err)
				}
			}
			require.Len(t, w.ch, 150)
			requirePagesWithinCapacity(t, pages, 100)
			require.True(t, pages[0].fixed)
		})
	}
}

// TestDeliverHistoryLegacyRevisionFitsPage catches up 400 events of one
// revision into 500 free slots through a snapshot without cursor scans. The
// page holds the whole revision, so the legacy fallback, which pages from the
// cursor's revision, never has to page from inside it.
func TestDeliverHistoryLegacyRevisionFitsPage(t *testing.T) {
	t.Parallel()
	events := replayCursorEvents(400) // all at revision 10
	store := &mockBroadcasterStorer{snapshotFn: func(context.Context) (*Snapshot, error) {
		return NewSnapshot(&replayLegacySnapshot{events: events}), nil
	}}
	b := NewBroadcaster(store).(*DefaultBroadcaster)
	w := NewWatcherInfo(1, 10, nil, nil, false, false, nil)
	defer w.Cancel()
	w.ch = make(chan watchEvent, 500)
	done, err := b.deliverHistory(t.Context(), w, 10)
	require.NoError(t, err)
	require.True(t, done)
	require.Len(t, w.ch, 400)
}

// TestDeliverHistorySkipsFilteredFullPage catches up a watcher whose filters
// exclude whole pages of history: catch-up must move past them, not reread
// the first page forever.
func TestDeliverHistorySkipsFilteredFullPage(t *testing.T) {
	t.Parallel()
	events := append(replayCursorEvents(12), &backend.Event{ // PUTs at revision 10, then
		Revision: 11, EventID: 200, ModRevision: 11, CreateRevision: 5, Key: []byte("/key/0"), EventType: backend.EventTypeDelete,
	})
	store := &mockBroadcasterStorer{snapshotFn: func(context.Context) (*Snapshot, error) {
		return NewSnapshot(&replayCursorSnapshot{&replayLegacySnapshot{events: events}}), nil
	}}
	b := NewBroadcaster(store).(*DefaultBroadcaster)
	b.watchIndexScanLimit = 4
	w := NewWatcherInfo(1, 10, nil, nil, false, false, []mvccpb.Event_EventType{mvccpb.DELETE})
	defer w.Cancel()
	w.ch = make(chan watchEvent, 8)
	var done bool
	for reads := 0; !done; reads++ {
		require.Less(t, reads, 10, "catch-up must advance past pages its filters exclude")
		var err error
		done, err = b.deliverHistory(t.Context(), w, 11)
		require.NoError(t, err)
	}
	require.Len(t, w.ch, 1, "only the DELETE matches")
}

// TestDeliverHistoryLegacySkipsOnlyWholeRevisions catches up a DELETE-only
// watcher with four free slots through a snapshot without cursor scans, over
// revision 10 (PUT, PUT, DELETE, PUT, PUT) and a revision-11 DELETE. A legacy
// scan restarts at the cursor's revision, so moving the cursor past revision
// 10's filtered rows would leave the next, smaller page unable to scan past it.
func TestDeliverHistoryLegacySkipsOnlyWholeRevisions(t *testing.T) {
	t.Parallel()
	put := backend.EventTypePut
	del := backend.EventTypeDelete
	var events []*backend.Event
	for i, typ := range []backend.EventType{put, put, del, put, put} {
		events = append(events, &backend.Event{Revision: 10, EventID: int64(101 + i), ModRevision: 10, CreateRevision: 5, Key: fmt.Appendf(nil, "/key/%d", i), EventType: typ})
	}
	events = append(events, &backend.Event{Revision: 11, EventID: 200, ModRevision: 11, CreateRevision: 5, Key: []byte("/key/0"), EventType: del})
	store := &mockBroadcasterStorer{snapshotFn: func(context.Context) (*Snapshot, error) {
		return NewSnapshot(&replayLegacySnapshot{events: events}), nil
	}}
	b := NewBroadcaster(store).(*DefaultBroadcaster)
	w := NewWatcherInfo(1, 10, nil, nil, false, false, []mvccpb.Event_EventType{mvccpb.DELETE})
	defer w.Cancel()
	w.ch = make(chan watchEvent, 4)
	var done bool
	for reads := 0; !done; reads++ {
		require.Less(t, reads, 10, "catch-up must finish")
		var err error
		done, err = b.deliverHistory(t.Context(), w, 11)
		require.NoError(t, err)
	}
	require.Len(t, w.ch, 2, "both DELETEs are delivered without draining the channel")
}

// TestDeliverHistoryLegacyPageWithinFilteredRevision pins the legacy
// fallback's limit: a DELETE-only watcher's full page of revision 10's six
// PUTs sends nothing and cannot move the cursor into the revision, so
// catch-up rereads it until a page reaches past it to revision 11's DELETE.
func TestDeliverHistoryLegacyPageWithinFilteredRevision(t *testing.T) {
	t.Parallel()
	var events []*backend.Event
	for i := range 6 {
		events = append(events, &backend.Event{Revision: 10, EventID: int64(101 + i), ModRevision: 10, CreateRevision: 5, Key: fmt.Appendf(nil, "/key/%d", i), EventType: backend.EventTypePut})
	}
	events = append(events, &backend.Event{Revision: 11, EventID: 200, ModRevision: 11, CreateRevision: 5, Key: []byte("/key/0"), EventType: backend.EventTypeDelete})
	store := &mockBroadcasterStorer{snapshotFn: func(context.Context) (*Snapshot, error) {
		return NewSnapshot(&replayLegacySnapshot{events: events}), nil
	}}
	b := NewBroadcaster(store).(*DefaultBroadcaster)
	b.watchIndexScanLimit = 4
	w := NewWatcherInfo(1, 10, nil, nil, false, false, []mvccpb.Event_EventType{mvccpb.DELETE})
	defer w.Cancel()
	w.ch = make(chan watchEvent, 8)
	for range 2 {
		done, err := b.deliverHistory(t.Context(), w, 11)
		require.NoError(t, err)
		require.False(t, done, "the page is full")
		rev, eid := cursorOf(w)
		require.Equal(t, [2]int64{9, 0}, [2]int64{rev, eid}, "the cursor stays before revision 10")
	}
	b.watchIndexScanLimit = 8
	done, err := b.deliverHistory(t.Context(), w, 11)
	require.NoError(t, err)
	require.True(t, done, "a page past revision 10 completes catch-up")
	require.Len(t, w.ch, 1)
}

// TestDeliverHistoryCompletesRevisionsOfFilteredPage catches up a DELETE-only
// watcher over a DELETE at revision 10 and puts at later revisions. A full
// page ending in filtered rows of later revisions completes revision 10, so
// the sender need not hold its DELETE until catch-up ends.
func TestDeliverHistoryCompletesRevisionsOfFilteredPage(t *testing.T) {
	t.Parallel()
	events := []*backend.Event{{Revision: 10, EventID: 100, ModRevision: 10, CreateRevision: 5, Key: []byte("/key/d"), EventType: backend.EventTypeDelete}}
	for rev := int64(11); rev <= 20; rev++ {
		events = append(events, &backend.Event{Revision: rev, EventID: 100 + rev, ModRevision: rev, CreateRevision: 5, Key: []byte("/key/p"), EventType: backend.EventTypePut})
	}
	store := &mockBroadcasterStorer{snapshotFn: func(context.Context) (*Snapshot, error) {
		return NewSnapshot(&replayCursorSnapshot{&replayLegacySnapshot{events: events}}), nil
	}}
	b := NewBroadcaster(store).(*DefaultBroadcaster)
	b.watchIndexScanLimit = 4
	w := NewWatcherInfo(1, 10, nil, nil, false, false, []mvccpb.Event_EventType{mvccpb.DELETE})
	defer w.Cancel()
	w.ch = make(chan watchEvent, 8)
	done, err := b.deliverHistory(t.Context(), w, 20)
	require.NoError(t, err)
	require.False(t, done, "the first page is full")
	require.Len(t, w.ch, 1)
	require.Equal(t, int64(12), w.producerCompleteRevision(), "complete through the revision before the page's last row")
}

// pagedHistory returns revisions 10 through 129 of one to five events each,
// alternating between keys under /a/ and /b/, every third event a DELETE.
func pagedHistory() []*backend.Event {
	var events []*backend.Event
	eid := int64(1000)
	for rev := int64(10); rev < 130; rev++ {
		for i := range 1 + int(rev%5) {
			eid++
			typ := backend.EventTypePut
			if eid%3 == 0 {
				typ = backend.EventTypeDelete
			}
			events = append(events, &backend.Event{
				Revision: rev, EventID: eid, ModRevision: rev, CreateRevision: 5, Version: 1,
				Key: fmt.Appendf(nil, "/%c/%d", 'a'+i%2, i), EventType: typ,
			})
		}
	}
	return events
}

var pagedHistoryWatches = []struct {
	name          string
	key, rangeEnd []byte
	deletesOnly   bool
}{
	{name: "every key"},
	{name: "prefix", key: []byte("/a/"), rangeEnd: []byte("/a0")},
	{name: "deletes", deletesOnly: true},
	{name: "single key deletes", key: []byte("/b/3"), deletesOnly: true},
}

// pagedHistoryWatcher returns a watcher from revision 10 with the given
// channel capacity, and the events of pagedHistory it must receive.
func pagedHistoryWatcher(key, rangeEnd []byte, deletesOnly bool, capacity int) (*WatcherInfo, []delivered) {
	var filters []mvccpb.Event_EventType
	if deletesOnly {
		filters = []mvccpb.Event_EventType{mvccpb.DELETE}
	}
	w := NewWatcherInfo(1, 10, key, rangeEnd, false, false, filters)
	w.ch = make(chan watchEvent, capacity)
	var want []delivered
	for _, e := range pagedHistory() {
		k := string(e.Key)
		inRange := key == nil || (rangeEnd == nil && k == string(key)) ||
			(rangeEnd != nil && k >= string(key) && k < string(rangeEnd))
		if inRange && (!deletesOnly || e.EventType == backend.EventTypeDelete) {
			want = append(want, delivered{k, e.Revision})
		}
	}
	return w, want
}

// pageRead is one cursor scan's limit, the free channel capacity of the
// watcher it was read for, the rows it passed to its callback, and whether it
// was marked as limited to the fixed scan limit.
type pageRead struct {
	limit, free, rows int
	fixed             bool
}

// pageRecordingSnapshot records each cursor scan's pageRead.
type pageRecordingSnapshot struct {
	*replayCursorSnapshot
	w     *WatcherInfo
	pages *[]pageRead
}

func (s *pageRecordingSnapshot) ForEachEventInRevisionRangeFilteredAfter(ctx context.Context, min, max, after int64, limit int, key, rangeEnd []byte, fn func(*backend.Event) bool) error {
	read := pageRead{limit: limit, free: cap(s.w.ch) - len(s.w.ch), fixed: backend.IsFixedScanLimit(ctx)}
	err := s.replayCursorSnapshot.ForEachEventInRevisionRangeFilteredAfter(ctx, min, max, after, limit, key, rangeEnd, func(e *backend.Event) bool {
		read.rows++
		return fn(e)
	})
	*s.pages = append(*s.pages, read)
	return err
}

// requirePagesWithinCapacity checks that every cursor scan was limited to
// its watcher's free capacity, capped by the scan limit, read no more rows
// than that, and was marked fixed exactly when limited to the scan limit.
func requirePagesWithinCapacity(t *testing.T, pages []pageRead, scanLimit int) {
	t.Helper()
	require.NotEmpty(t, pages)
	for _, p := range pages {
		require.Equal(t, min(scanLimit, p.free), p.limit, "page read with %d free", p.free)
		require.LessOrEqual(t, p.rows, p.limit, "page read with %d free", p.free)
		require.Equal(t, p.limit == scanLimit, p.fixed, "page read with %d free", p.free)
	}
}

// drainUpTo takes at most n events buffered for w.
func drainUpTo(w *WatcherInfo, n int) []delivered {
	var out []delivered
	for range n {
		msg, ok := w.tryReceive()
		if !ok {
			break
		}
		out = append(out, delivered{string(msg.event.Kv.Key), msg.event.Kv.ModRevision})
	}
	return out
}

// TestDeliverHistoryPagesDeliverEachEventOnce catches up watchers over
// revisions of one to five events, draining a varying number of events
// between reads so each read sees different free capacity and pages end
// mid-revision, some within rows the watcher's filters exclude. Every
// matching event must arrive exactly once, in order.
func TestDeliverHistoryPagesDeliverEachEventOnce(t *testing.T) {
	t.Parallel()
	const capacity, scanLimit, through = 37, 50, 129
	// A legacy scan pages only from whole revisions; with fewer free slots
	// than its revisions' rows plus those it skips it cannot advance.
	const legacyMinFree = 8
	events := pagedHistory()
	for _, cursorScans := range []bool{true, false} {
		for _, tt := range pagedHistoryWatches {
			t.Run(fmt.Sprintf("%s/cursor=%t", tt.name, cursorScans), func(t *testing.T) {
				t.Parallel()
				w, want := pagedHistoryWatcher(tt.key, tt.rangeEnd, tt.deletesOnly, capacity)
				defer w.Cancel()
				var pages []pageRead
				store := &mockBroadcasterStorer{snapshotFn: func(context.Context) (*Snapshot, error) {
					inner := &replayLegacySnapshot{events: events}
					if !cursorScans {
						return NewSnapshot(inner), nil
					}
					return NewSnapshot(&pageRecordingSnapshot{&replayCursorSnapshot{inner}, w, &pages}), nil
				}}
				b := NewBroadcaster(store).(*DefaultBroadcaster)
				b.watchIndexScanLimit = scanLimit
				rng := rand.New(rand.NewPCG(1, 2))
				var got []delivered
				for reads, done := 0, false; !done; reads++ {
					require.Less(t, reads, 1000, "catch-up must finish")
					var err error
					done, err = b.deliverHistory(t.Context(), w, through)
					require.NoError(t, err)
					n := rng.IntN(len(w.ch) + 1)
					if !cursorScans {
						n = max(n, len(w.ch)-(capacity-legacyMinFree))
					}
					got = append(got, drainUpTo(w, n)...)
				}
				got = append(got, drain(w)...)
				require.Equal(t, want, got)
				rev, eid := w.LastDeliveredCursor()
				require.Equal(t, [2]int64{through, 0}, [2]int64{rev, eid})
				require.Equal(t, int64(through), w.producerCompleteRevision())
				if cursorScans {
					requirePagesWithinCapacity(t, pages, scanLimit)
				}
			})
		}
	}
}

// TestSendHistoricalEventsPagesDeliverEachEventOnce replays the same history
// while the consumer drains a varying number of events after each
// publication, so each admitted page sees different free capacity. Every
// matching event must arrive exactly once, in order.
func TestSendHistoricalEventsPagesDeliverEachEventOnce(t *testing.T) {
	t.Parallel()
	const capacity, scanLimit, high = 37, 50, 129
	events := pagedHistory()
	for _, tt := range pagedHistoryWatches {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			w, want := pagedHistoryWatcher(tt.key, tt.rangeEnd, tt.deletesOnly, capacity)
			defer w.Cancel()
			var pages []pageRead
			store := &mockBroadcasterStorer{
				revisionFn:     func() int64 { return high },
				safeRevisionFn: func() int64 { return high },
				snapshotFn: func(context.Context) (*Snapshot, error) {
					return NewSnapshot(&pageRecordingSnapshot{&replayCursorSnapshot{&replayLegacySnapshot{events: events}}, w, &pages}), nil
				},
			}
			b := NewBroadcaster(store).(*DefaultBroadcaster)
			b.watchIndexScanLimit = scanLimit
			rng := rand.New(rand.NewPCG(1, 2))
			var got []delivered
			b.sendReadyHook = func(w *WatcherInfo) {
				n := rng.IntN(3)
				if len(w.ch) == cap(w.ch) {
					// Admitting the next page needs a free slot, and only
					// this hook drains.
					n = max(n, 1)
				}
				got = append(got, drainUpTo(w, n)...)
			}
			require.NoError(t, b.sendHistoricalEvents(t.Context(), w))
			got = append(got, drain(w)...)
			require.Equal(t, want, got)
			require.Equal(t, int64(high), w.LastDeliveredRevision())
			requirePagesWithinCapacity(t, pages, scanLimit)
		})
	}
}
