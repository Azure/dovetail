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

func TestWatchPageLimit(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name            string
		scanLimit, free int
		want            int
	}{
		{name: "no capacity", scanLimit: 5000, free: 0, want: 0},
		{name: "negative capacity", scanLimit: 5000, free: -1, want: -1},
		{name: "one slot", scanLimit: 5000, free: 1, want: 1},
		{name: "power of two kept", scanLimit: 5000, free: 1024, want: 1024},
		{name: "rounded down to 3*2^k", scanLimit: 5000, free: 1600, want: 1536},
		{name: "rounded down to 2^k", scanLimit: 5000, free: 1500, want: 1024},
		{name: "small capacities exact", scanLimit: 5000, free: 3, want: 3},
		{name: "five rounds to four", scanLimit: 5000, free: 5, want: 4},
		{name: "seven rounds to six", scanLimit: 5000, free: 7, want: 6},
		{name: "just below power", scanLimit: 5000, free: 2047, want: 1536},
		{name: "capacity above scan limit uses scan limit exactly", scanLimit: 5000, free: 9000, want: 5000},
		{name: "capacity equal to scan limit", scanLimit: 5000, free: 5000, want: 5000},
		{name: "non power of two scan limit not reached", scanLimit: 3000, free: 2999, want: 2048},
		{name: "default buffer full", scanLimit: 5000, free: 2048, want: 2048},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tt.want, watchPageLimit(tt.scanLimit, tt.free))
		})
	}
}

func TestWatchPageLimitInvariants(t *testing.T) {
	t.Parallel()
	for _, scanLimit := range []int{1, 2, 7, 500, 5000} {
		distinct := map[int]struct{}{}
		for free := 1; free <= 2*scanLimit+3; free++ {
			got := watchPageLimit(scanLimit, free)
			bound := min(scanLimit, free)
			require.LessOrEqual(t, got, bound, "never exceeds free capacity or the scan limit")
			require.GreaterOrEqual(t, 3*got, 2*bound, "at least 2/3 of the usable capacity")
			require.GreaterOrEqual(t, got, 1)
			distinct[got] = struct{}{}
		}
		require.LessOrEqual(t, len(distinct), 26, "scan limit %d: few distinct LIMITs", scanLimit)
	}
}

func TestHistoryPageLimitRoundsOnlyCursorScans(t *testing.T) {
	t.Parallel()
	cursor := NewSnapshot(&replayCursorSnapshot{&replayLegacySnapshot{}})
	legacy := NewSnapshot(&replayLegacySnapshot{})
	require.Equal(t, 384, cursor.historyPageLimit(5000, 500))
	require.Equal(t, 5000, cursor.historyPageLimit(5000, 5000))
	require.Equal(t, 500, legacy.historyPageLimit(5000, 500), "legacy pages are not rounded")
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

// pageRead is one cursor scan's limit and the free channel capacity of the
// watcher it was read for.
type pageRead struct{ limit, free int }

// pageRecordingSnapshot records each cursor scan's pageRead.
type pageRecordingSnapshot struct {
	*replayCursorSnapshot
	w     *WatcherInfo
	pages *[]pageRead
}

func (s *pageRecordingSnapshot) ForEachEventInRevisionRangeFilteredAfter(ctx context.Context, min, max, after int64, limit int, key, rangeEnd []byte, fn func(*backend.Event) bool) error {
	*s.pages = append(*s.pages, pageRead{limit: limit, free: cap(s.w.ch) - len(s.w.ch)})
	return s.replayCursorSnapshot.ForEachEventInRevisionRangeFilteredAfter(ctx, min, max, after, limit, key, rangeEnd, fn)
}

// requireRoundedPages checks that every cursor scan used its rounded page
// size and that some left free capacity unused, so continuation after
// rounded pages was exercised.
func requireRoundedPages(t *testing.T, pages []pageRead, scanLimit int) {
	t.Helper()
	short := 0
	for _, p := range pages {
		require.Equal(t, watchPageLimit(scanLimit, p.free), p.limit, "page read with %d free", p.free)
		if p.limit < p.free {
			short++
		}
	}
	require.Positive(t, short, "some pages were rounded below free capacity")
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
// between reads so each read sees different free capacity. Cursor scans round
// those reads down, ending pages mid-revision with capacity left unused;
// every matching event must still arrive exactly once, in order.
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
					requireRoundedPages(t, pages, scanLimit)
				}
			})
		}
	}
}

// TestSendHistoricalEventsPagesDeliverEachEventOnce replays the same history
// while the consumer drains a varying number of events after each
// publication, so each admitted page sees different free capacity and is
// rounded down. Every matching event must arrive exactly once, in order.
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
			requireRoundedPages(t, pages, scanLimit)
		})
	}
}
