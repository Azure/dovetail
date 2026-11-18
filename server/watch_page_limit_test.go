// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"fmt"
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
