// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"math"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/pkg/etcderrors"
	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
	"github.com/Azure/dovetail/proto/etcd/mvccpb"
)

type liveCursorBoundaryScan struct {
	pattern          backend.WatchPatternType
	key              string
	low, high, after int64
	limit            int
	eventIDs         []int64
}

// Recording is test-thread owned: synchronous polls are the only callers, and
// the registration test holds every background poll slot until pollers exit.
type liveCursorBoundarySource struct {
	*recoverySource
	snapshots int
	scans     []liveCursorBoundaryScan
}

// mockWatchStorer's inherited CompactEvents is a no-op. Use the real Store path.
func (s *liveCursorBoundarySource) CompactEvents(ctx context.Context, revision int64) error {
	return s.marker.CompactEvents(ctx, revision)
}

func (s *liveCursorBoundarySource) WatchSnapshot(ctx context.Context) (*Snapshot, error) {
	s.snapshots++
	snap, err := s.recoverySource.WatchSnapshot(ctx)
	if err != nil {
		return nil, err
	}
	snap.snapshot = &liveCursorBoundarySnapshot{Snapshot: snap.snapshot, source: s}
	return snap, nil
}

type liveCursorBoundarySnapshot struct {
	backend.Snapshot
	source *liveCursorBoundarySource
}

func (s *liveCursorBoundarySnapshot) ScanWatchIndex(ctx context.Context, pattern backend.WatchPatternType, key []byte, low, high, after int64, limit int) (backend.WatchIndexIterator, error) {
	call := liveCursorBoundaryScan{pattern: pattern, key: string(key), low: low, high: high, after: after, limit: limit}
	iter, err := s.Snapshot.ScanWatchIndex(ctx, pattern, key, low, high, after, limit)
	if err != nil {
		return nil, err
	}
	defer iter.Close()
	var entries []backend.WatchIndexEntry
	for {
		if err := iter.Next(); err != nil {
			return nil, err
		}
		if !iter.Valid() {
			break
		}
		entry := *iter.Entry()
		entries = append(entries, entry)
		call.eventIDs = append(call.eventIDs, entry.EventID)
	}
	s.source.scans = append(s.source.scans, call)
	return newMockWatchIndexIterator(entries), nil
}

// The source assumes a complete, sorted exact-key index; it does not model
// PostgreSQL physical retention or durability.
func TestLiveCursorCompactionBoundary(t *testing.T) {
	t.Parallel()
	const q int64 = 4
	tests := []struct {
		name          string
		revision, seq int64
		low, after    int64
		compacted     bool
		returned      []int64
		values        []string
	}{
		{name: "complete immediately below marker", revision: 9, low: 10, returned: []int64{q, q + 1, q + 2}, values: []string{"boundary-first", "boundary-second", "next"}},
		{name: "partial below marker", revision: 9, seq: q, low: 9, after: q, compacted: true, returned: []int64{q, q + 1, q + 2}},
		{name: "complete two below marker", revision: 8, low: 9, compacted: true, returned: []int64{q, q + 1, q + 2}},
		{name: "complete at marker", revision: 10, low: 11, returned: []int64{q + 2}, values: []string{"next"}},
		{name: "partial at marker", revision: 10, seq: q, low: 10, after: q, returned: []int64{q + 1, q + 2}, values: []string{"boundary-second", "next"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			key := []byte("live-boundary")
			source := &liveCursorBoundarySource{recoverySource: &recoverySource{events: []*backend.Event{
				{Key: key, Revision: 10, ModRevision: 10, EventID: q, EventType: backend.EventTypePut, Value: []byte("boundary-first")},
				{Key: key, Revision: 10, ModRevision: 10, EventID: q + 1, EventType: backend.EventTypePut, Value: []byte("boundary-second")},
				{Key: key, Revision: 11, ModRevision: 11, EventID: q + 2, EventType: backend.EventTypePut, Value: []byte("next")},
			}}}
			source.safe.Store(11)
			atomic.StoreInt64(&source.marker.compactedRevision, 10)
			b := NewBroadcaster(source).(*DefaultBroadcaster)
			b.watchIndexScanLimit = 8
			// Start below every tested cursor so clamping cannot erase partial q.
			w := NewWatcherInfo(1, 9, key, nil, false, false, nil)
			t.Cleanup(w.Cancel)
			w.ch = make(chan watchEvent, 8)
			w.SetLastDeliveredCursor(tt.revision, tt.seq)
			rev, seq := w.LastDeliveredCursor()
			require.Equal(t, tt.revision, rev)
			require.Equal(t, tt.seq, seq)
			pattern, patternKey := b.getWatchPatternInfo(w)
			p := &patternPoller{patternKey: w.patternKey, backendPatternType: pattern, backendPatternKey: patternKey,
				watchers: map[*WatcherInfo]struct{}{w: {}}}
			require.Equal(t, string(key), p.patternKey)
			require.Empty(t, w.rangeEnd)

			// No cancellation consumer runs during the first synchronous poll.
			result, err := b.pollEventsForPattern(t.Context(), p)
			require.NoError(t, err)
			require.False(t, result.hasMore)
			require.NoError(t, w.ctx.Err())
			require.Equal(t, 1, source.snapshots)
			wantScans := []liveCursorBoundaryScan{{pattern: backend.WatchPatternExact, key: string(key),
				low: tt.low, high: 11, after: tt.after, limit: 8, eventIDs: tt.returned}}
			require.Equal(t, wantScans, source.scans)
			w.deliveryMu.Lock()
			signaled := w.cancelSignaled
			w.deliveryMu.Unlock()
			require.Equal(t, tt.compacted, signaled)
			if tt.compacted {
				require.Len(t, w.cancelCh, 1, "one pending reason with the consumer stopped")
				require.Empty(t, w.ch, "tryPublish rejects the signaled watch despite spare buffer capacity")
				rev, seq = minWatcherCursor([]*WatcherInfo{w})
				require.Equal(t, tt.revision, rev, "pending cancellation is still included in the scan cursor")
				require.Equal(t, tt.seq, seq)
				require.ErrorIs(t, <-w.cancelCh, etcderrors.ErrGRPCCompacted)
				w.Cancel() // Reading the reason alone does not stop subsequent scans.
				require.ErrorIs(t, w.ctx.Err(), context.Canceled)
				rev, seq = minWatcherCursor([]*WatcherInfo{w})
				require.Equal(t, int64(math.MaxInt64), rev)
				require.Zero(t, seq)
			} else {
				require.Empty(t, w.cancelCh)
				require.Len(t, w.ch, len(tt.values))
				for _, value := range tt.values {
					msg, ok := w.tryReceive()
					require.True(t, ok)
					require.Equal(t, mvccpb.PUT, msg.event.Type)
					require.Equal(t, key, msg.event.Kv.Key)
					require.Equal(t, value, string(msg.event.Kv.Value))
					wantRevision := int64(10)
					if value == "next" {
						wantRevision = 11
					}
					require.Equal(t, wantRevision, msg.storageRevision)
					require.Equal(t, wantRevision, msg.event.Kv.ModRevision)
					w.completeDelivery([]int64{msg.storageRevision})
				}
				rev, seq = w.LastDeliveredCursor()
				require.Equal(t, int64(11), rev)
				require.Zero(t, seq)
				require.Equal(t, int64(11), w.DeliveryCertificate(11))
			}
			result, err = b.pollEventsForPattern(t.Context(), p)
			require.NoError(t, err)
			require.Equal(t, patternPollResult{}, result)
			require.Equal(t, 1, source.snapshots, "unchanged safe revision must not open another snapshot")
			require.Equal(t, wantScans, source.scans)
			require.Empty(t, w.ch, "no duplicates")
			require.Empty(t, w.cancelCh, "no repeated cancellation reason")
		})
	}
}

func TestLiveCursorExplicitCompactBoundary(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	key := []byte("explicit-boundary")
	persist := &recoveryMarkerBackend{}
	source := &liveCursorBoundarySource{recoverySource: &recoverySource{events: []*backend.Event{
		{Key: key, Revision: 10, ModRevision: 10, EventID: 4, EventType: backend.EventTypePut, Value: []byte("retained-boundary")},
		{Key: key, Revision: 11, ModRevision: 11, EventID: 5, EventType: backend.EventTypePut, Value: []byte("continuation")},
	}}}
	source.safe.Store(9)
	source.marker.backend = persist
	b := NewBroadcaster(source).(*DefaultBroadcaster)
	b.ctx, b.cancelFn = context.WithCancel(ctx)
	b.watchIndexScanLimit = 8
	b.watcherEventBufSize = 8
	source.marker.SetMinActiveCompactionBoundFn(b.MinActiveCompactionBound)
	heldSlots := cap(b.pollSem)
	for range heldSlots {
		b.pollSem <- struct{}{}
	}
	// Cancellation is the only ready pollSem select case at shutdown. Join before
	// releasing slots, including fatal paths, so no background scan can race us.
	t.Cleanup(func() {
		cancel()
		b.Close()
		for range heldSlots {
			<-b.pollSem
		}
	})
	require.Positive(t, heldSlots)
	srv := &Server{store: source, broadcaster: b, opts: &Options{}}
	source.RegisterExactWatch(key)
	id := b.RegisterWithFilter(0, key, nil, false, false, nil)
	w := b.Get(id)
	require.NotNil(t, w)
	require.Equal(t, int64(10), w.startRev)
	require.Equal(t, int64(9), w.createdRevision)
	rev, seq := w.LastDeliveredCursor()
	require.Equal(t, int64(9), rev)
	require.Zero(t, seq)
	require.Equal(t, int64(9), w.DeliveryCertificate(9))
	require.False(t, w.isReplaying())
	p := w.patternPoller.Load()
	require.NotNil(t, p)
	require.True(t, p.hasWatcher(w))
	require.Equal(t, string(key), p.patternKey)
	require.Empty(t, w.rangeEnd)
	require.Zero(t, source.snapshots)

	request := &etcdserverpb.CompactionRequest{Revision: 10}
	response, err := srv.Compact(ctx, request)
	require.ErrorIs(t, err, etcderrors.ErrGRPCFutureRev)
	require.Nil(t, response)
	require.Zero(t, source.CompactedRevision())
	require.Zero(t, persist.committed.Load())
	require.Zero(t, persist.commits.Load())
	source.safe.Store(10) // Also advances recoverySource.Revision(), not just safe.
	require.Equal(t, int64(10), source.Revision())
	require.Equal(t, int64(9), source.marker.capAutoCompactionRevision(10))
	require.Nil(t, source.marker.setCompactedRevisionFn, "exercise backend Begin/Commit, not a persistence override")
	response, err = srv.Compact(ctx, request)
	require.NoError(t, err)
	require.Equal(t, int64(10), response.Header.Revision)
	require.Equal(t, int64(10), source.CompactedRevision())
	require.Equal(t, int64(10), persist.committed.Load())
	require.Equal(t, int64(1), persist.commits.Load())
	require.Equal(t, int64(9), source.marker.capAutoCompactionRevision(10), "explicit compaction bypassed the active automatic cap")

	_, err = b.pollEventsForPattern(ctx, p)
	require.NoError(t, err)
	wantScans := []liveCursorBoundaryScan{{pattern: backend.WatchPatternExact, key: string(key), low: 10, high: 10, limit: 8, eventIDs: []int64{4}}}
	require.Equal(t, 1, source.snapshots)
	require.Equal(t, wantScans, source.scans, "the real fixture scan returned the retained positive-ID boundary event")
	require.NoError(t, w.ctx.Err())
	require.Empty(t, w.cancelCh)
	require.Len(t, w.ch, 1, "the retained boundary row must be published")
	require.Equal(t, int64(9), w.DeliveryCertificate(10))

	stream := &mockWatchStream{ctx: ctx}
	snd := newTestStreamSender(stream, cancel)
	ws := &watchSession{server: srv, w: stream, ctx: ctx, sender: snd,
		closeWake: make(chan struct{}, 1), active: make(map[int64]*activeWatch)}
	aw := testActiveWatch(snd, id, w)
	aw.key, aw.session = key, ws
	ws.active[id] = aw
	w.snd.Store(snd)
	// Only the sender pump is started; there are no fake cancel/receive/stream
	// workers to join. The test is the sole cancellation consumer/session owner.
	t.Cleanup(func() {
		cancel()
		ws.finalize(aw)
		snd.closeSender()
		select {
		case <-snd.done:
		case <-time.After(5 * time.Second):
			t.Error("sender did not exit after cancellation")
		}
	})
	for _, revision := range []int64{10, 11} {
		if revision == 11 {
			source.safe.Store(11)
			_, err = b.pollEventsForPattern(ctx, p)
			require.NoError(t, err)
		}
		msg, ok := w.tryReceive()
		require.True(t, ok)
		require.Equal(t, revision, msg.storageRevision)
		require.NoError(t, srv.sendEventBatch(snd, id, revision, []*mvccpb.Event{msg.event},
			[][]byte{msg.framed}, []int64{msg.storageRevision}))
		require.Equal(t, revision, w.DeliveryCertificate(revision))
		require.Empty(t, w.cancelCh)
		require.NoError(t, ws.processCloses())
		require.False(t, aw.finalized.Load())
		require.NoError(t, w.ctx.Err())
		require.Same(t, w, b.Get(id))
		require.Same(t, aw, snd.watch(id))
		require.Same(t, snd, w.snd.Load())
		require.Same(t, aw, ws.active[id])
		require.True(t, p.hasWatcher(w))
	}
	source.mu.Lock()
	unregistered := append([]string(nil), source.exactUnregistered...)
	source.mu.Unlock()
	require.Empty(t, unregistered)
	stream.mu.Lock()
	responses := append([]*etcdserverpb.WatchResponse(nil), stream.responses...)
	stream.mu.Unlock()
	require.Len(t, responses, 2)
	for i, wire := range responses {
		assert.Equal(t, id, wire.WatchId)
		assert.False(t, wire.Canceled)
		assert.False(t, wire.Created)
		assert.Equal(t, int64(10+i), wire.Header.Revision)
		assert.Zero(t, wire.CompactRevision)
		assert.Empty(t, wire.CancelReason)
		require.Len(t, wire.Events, 1)
		assert.Equal(t, mvccpb.PUT, wire.Events[0].Type)
		assert.Equal(t, key, wire.Events[0].Kv.Key)
		assert.Equal(t, int64(10+i), wire.Events[0].Kv.ModRevision)
		assert.Equal(t, []string{"retained-boundary", "continuation"}[i], string(wire.Events[0].Kv.Value))
	}
	result, err := b.pollEventsForPattern(ctx, p)
	require.NoError(t, err)
	require.Equal(t, patternPollResult{}, result)
	require.Equal(t, 2, source.snapshots)
	wantScans = append(wantScans, liveCursorBoundaryScan{pattern: backend.WatchPatternExact, key: string(key), low: 11, high: 11, limit: 8, eventIDs: []int64{5}})
	require.Equal(t, wantScans, source.scans)
	require.Empty(t, w.cancelCh)
	require.Empty(t, w.ch)
	require.Equal(t, int64(1), persist.commits.Load())
}

func TestLiveCursorCompactionGuard(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name                         string
		marker, revision, seq, start int64
		compacted                    bool
	}{
		{name: "partial below", marker: 10, revision: 9, seq: 4, start: 1, compacted: true},
		{name: "complete two below", marker: 10, revision: 8, start: 1, compacted: true},
		{name: "clamp resets partial sequence", marker: 10, revision: 8, seq: 4, start: 10},
		{name: "zero marker", revision: 0, seq: 4, start: 1},
		{name: "first marker complete zero", marker: 1, start: 1},
		{name: "first marker partial zero", marker: 1, seq: 4, start: 1, compacted: true},
		{name: "at marker", marker: 10, revision: 10, start: 1},
		{name: "complete above marker", marker: 10, revision: 11, start: 1},
		{name: "partial above marker", marker: 10, revision: 11, seq: 4, start: 1},
		{name: "maximum marker complete predecessor", marker: math.MaxInt64, revision: math.MaxInt64 - 1, start: 1},
		{name: "maximum marker partial predecessor", marker: math.MaxInt64, revision: math.MaxInt64 - 1, seq: 4, start: 1, compacted: true},
		{name: "maximum marker two below", marker: math.MaxInt64, revision: math.MaxInt64 - 2, start: 1, compacted: true},
		{name: "maximum complete cursor", marker: math.MaxInt64, revision: math.MaxInt64, start: 1},
		{name: "maximum partial cursor", marker: math.MaxInt64, revision: math.MaxInt64, seq: 4, start: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			source := &liveCursorBoundarySource{recoverySource: &recoverySource{}}
			// Keep safe below partial cursors to isolate the guard without scanning
			// (in particular, without exercising unrelated MaxInt64 SQL bounds).
			source.safe.Store(tt.revision - 1)
			if tt.revision == math.MaxInt64 {
				source.safe.Store(math.MaxInt64)
			}
			atomic.StoreInt64(&source.marker.compactedRevision, tt.marker)
			b := NewBroadcaster(source).(*DefaultBroadcaster)
			w := NewWatcherInfo(1, tt.start, []byte("guard"), nil, false, false, nil)
			defer w.Cancel()
			// Set the raw pair, including defensive states that the monotonic
			// setter cannot reach from its initial complete-zero cursor.
			w.seqMu.Lock()
			atomic.StoreInt64(&w.lastDeliveredRevision, tt.revision)
			w.lastDeliveredSequence = tt.seq
			w.seqMu.Unlock()
			revision, seq := w.LastDeliveredCursor()
			require.Equal(t, tt.revision, revision)
			require.Equal(t, tt.seq, seq)
			p := &patternPoller{watchers: map[*WatcherInfo]struct{}{w: {}}}
			_, err := b.pollEventsForPattern(ctx, p)
			require.NoError(t, err)
			require.Zero(t, source.snapshots)
			require.NoError(t, w.ctx.Err())
			if !tt.compacted {
				require.Empty(t, w.cancelCh)
				return
			}
			require.Len(t, w.cancelCh, 1)
			reason := <-w.cancelCh
			require.ErrorIs(t, reason, etcderrors.ErrGRPCCompacted)
			stream := &mockWatchStream{ctx: ctx}
			snd := newTestStreamSender(stream, cancel)
			defer func() { snd.closeSender(); <-snd.done }()
			srv := &Server{store: source, broadcaster: b, opts: &Options{}}
			ws := &watchSession{server: srv, w: stream, ctx: ctx, sender: snd,
				closeWake: make(chan struct{}, 1), active: make(map[int64]*activeWatch)}
			aw := testActiveWatch(snd, w.watchID, w)
			aw.session = ws
			ws.active[aw.id] = aw
			b.watchers.Store(aw.id, w)
			w.snd.Store(snd)
			require.False(t, ws.handleWatchCancel(aw, reason))
			require.NoError(t, ws.processCloses())
			require.True(t, aw.finalized.Load())
			require.ErrorIs(t, w.ctx.Err(), context.Canceled)
			require.Nil(t, b.Get(aw.id))
			require.Nil(t, snd.watch(aw.id))
			require.Empty(t, ws.active)
			stream.mu.Lock()
			responses := append([]*etcdserverpb.WatchResponse(nil), stream.responses...)
			stream.mu.Unlock()
			require.Len(t, responses, 1)
			require.True(t, responses[0].Canceled)
			require.Equal(t, tt.marker, responses[0].CompactRevision)
			require.Equal(t, etcderrors.ErrGRPCCompacted.Error(), responses[0].CancelReason)
			require.Empty(t, responses[0].Events)
		})
	}
}

func TestLiveCursorCompactionBoundaryMixedWatchers(t *testing.T) {
	t.Parallel()
	key := []byte("mixed-boundary")
	source := &recoverySource{events: []*backend.Event{
		{Key: key, Revision: 10, ModRevision: 10, EventID: 5, EventType: backend.EventTypePut},
		{Key: key, Revision: 11, ModRevision: 11, EventID: 6, EventType: backend.EventTypePut},
	}}
	source.safe.Store(11)
	atomic.StoreInt64(&source.marker.compactedRevision, 10)
	b := NewBroadcaster(source).(*DefaultBroadcaster)
	b.watchIndexScanLimit = 8
	bad := NewWatcherInfo(1, 1, key, nil, false, false, nil)
	good := NewWatcherInfo(2, 1, key, nil, false, false, nil)
	defer bad.Cancel()
	defer good.Cancel()
	bad.SetLastDeliveredCursor(9, 4)
	good.SetLastDeliveredCursor(9, 0)
	p := &patternPoller{backendPatternType: backend.WatchPatternExact, backendPatternKey: key,
		watchers: map[*WatcherInfo]struct{}{bad: {}, good: {}}}
	_, err := b.pollEventsForPattern(t.Context(), p)
	require.NoError(t, err)
	require.Len(t, bad.cancelCh, 1)
	require.ErrorIs(t, <-bad.cancelCh, etcderrors.ErrGRPCCompacted)
	require.Empty(t, bad.ch)
	require.Empty(t, good.cancelCh)
	require.NoError(t, good.ctx.Err())
	for _, revision := range []int64{10, 11} {
		msg, ok := good.tryReceive()
		require.True(t, ok)
		require.Equal(t, revision, msg.storageRevision)
		good.completeDelivery([]int64{revision})
	}
	require.Empty(t, good.ch)
	require.Equal(t, int64(11), good.DeliveryCertificate(11))
}
