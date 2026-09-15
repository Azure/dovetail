// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
	"github.com/Azure/dovetail/proto/etcd/mvccpb"
)

func frontierEvent(storage, mod int64) watchEvent {
	return watchEvent{storageRevision: storage, event: &mvccpb.Event{Kv: &mvccpb.KeyValue{Key: []byte("key"), ModRevision: mod}}}
}

func TestDeliveryCertificateOutstanding(t *testing.T) {
	t.Parallel()
	w := NewWatcherInfo(1, 1, nil, nil, false, false, nil)
	defer w.Cancel()
	w.ch = make(chan watchEvent, 2)
	w.advanceProducerComplete(20)
	require.True(t, w.tryPublish(frontierEvent(10, 9)))
	require.True(t, w.tryPublish(frontierEvent(10, 9)))
	require.False(t, w.tryPublish(frontierEvent(5, 4)))
	assert.Equal(t, int64(9), w.DeliveryCertificate(30))
	_, ok := w.tryReceive()
	require.True(t, ok)
	assert.Equal(t, int64(9), w.DeliveryCertificate(30), "dequeue is not completion")
	w.completeDelivery([]int64{10})
	assert.Equal(t, int64(9), w.DeliveryCertificate(30), "same revision has another outstanding event")
	_, ok = w.tryReceive()
	require.True(t, ok)
	w.completeDelivery([]int64{10})
	assert.Equal(t, int64(20), w.DeliveryCertificate(30))
	assert.Equal(t, int64(7), w.DeliveryCertificate(7))
	assert.Zero(t, w.DeliveryCertificate(-1))
	assert.Empty(t, w.outstanding)
	assert.Empty(t, w.outstandingHeap)
	// No history accumulates behind an outstanding minimum.
	require.True(t, w.tryPublish(frontierEvent(1, 1)))
	_, _ = w.tryReceive()
	for rev := int64(2); rev < 1000; rev++ {
		require.True(t, w.tryPublish(frontierEvent(rev, rev)))
		_, _ = w.tryReceive()
		w.completeDelivery([]int64{rev})
		require.Len(t, w.outstandingHeap, 1)
		require.Len(t, w.outstanding, 1)
	}
}

func TestDeliveryCertificatePublicationRace(t *testing.T) {
	t.Parallel()
	w := NewWatcherInfo(1, 1, nil, nil, false, false, nil)
	defer w.Cancel()
	w.ch = make(chan watchEvent, 1)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for range 1000 {
			for {
				if msg, ok := w.tryReceive(); ok {
					w.completeDelivery([]int64{msg.storageRevision})
					break
				}
				select {
				case <-w.eventReady():
				case <-t.Context().Done():
					return
				}
			}
		}
	}()
	b := NewBroadcaster(&mockBroadcasterStorer{}).(*DefaultBroadcaster)
	for range 1000 {
		require.NoError(t, b.publishReplay(t.Context(), w, frontierEvent(10, 9)))
	}
	wg.Wait()
	w.advanceProducerComplete(20)
	assert.Equal(t, int64(20), w.DeliveryCertificate(20))
	assert.Empty(t, w.outstandingHeap)
}

func TestFrontierCursorOrdering(t *testing.T) {
	t.Parallel()
	w := NewWatcherInfo(1, 1, nil, nil, false, false, nil)
	defer w.Cancel()
	w.SetLastDeliveredCursor(10, 2)
	w.SetLastDeliveredCursor(10, 3)
	w.SetLastDeliveredCursor(10, 0)
	w.SetLastDeliveredCursor(10, 999)
	rev, seq := w.LastDeliveredCursor()
	assert.Equal(t, int64(10), rev)
	assert.Zero(t, seq)
	assert.Zero(t, w.DeliveryCertificate(20), "cursor setters are not source proof")
	partial := NewWatcherInfo(2, 1, nil, nil, false, false, nil)
	defer partial.Cancel()
	partial.SetLastDeliveredCursor(10, 5)
	for _, watchers := range [][]*WatcherInfo{{w, partial}, {partial, w}} {
		r, s := minWatcherCursor(watchers)
		assert.Equal(t, int64(10), r)
		assert.Equal(t, int64(5), s)
		r, s = minimumWatcherCursor(watchers, false)
		assert.Equal(t, int64(10), r)
		assert.Equal(t, int64(5), s)
	}
}

func TestFrontierLivePagesAtSafe(t *testing.T) {
	t.Parallel()
	var calls int
	storage := &mockBackendSnapshot{scanWatchIndexFn: func(_ context.Context, _ backend.WatchPatternType, _ []byte, from, through, after int64, limit int) (backend.WatchIndexIterator, error) {
		calls++
		require.Equal(t, int64(10), through)
		var entries []backend.WatchIndexEntry
		for seq := int64(1); seq <= 7 && len(entries) < limit; seq++ {
			if from <= 10 && seq > after {
				entries = append(entries, backend.WatchIndexEntry{Revision: 10, Sequence: seq, ModRevision: 9, EventKey: []byte("key")})
			}
		}
		return newMockWatchIndexIterator(entries), nil
	}}
	b := NewBroadcaster(&mockBroadcasterStorer{safeRevisionFn: func() int64 { return 10 }, snapshotFn: func(context.Context) (*Snapshot, error) { return NewSnapshot(storage), nil }}).(*DefaultBroadcaster)
	b.watchIndexScanLimit = 2
	w := NewWatcherInfo(1, 1, nil, nil, false, false, nil)
	complete := NewWatcherInfo(2, 1, nil, nil, false, false, nil)
	defer w.Cancel()
	defer complete.Cancel()
	complete.SetLastDeliveredCursor(10, 0)
	complete.advanceProducerComplete(10)
	p := &patternPoller{watchers: map[*WatcherInfo]struct{}{w: {}, complete: {}}}
	for page := 0; page < 4; page++ {
		result, err := b.pollEventsForPattern(t.Context(), p)
		require.NoError(t, err)
		assert.True(t, result.minCursorAdvanced)
		assert.Equal(t, page < 3, result.hasMore)
		wantC := int64(9)
		if page == 3 {
			wantC = 10
		}
		assert.Equal(t, wantC, w.producerComplete)
	}
	assert.Equal(t, 4, calls)
	assert.Len(t, w.ch, 7)
	assert.Empty(t, complete.ch, "complete sibling must not duplicate revision 10")
	assert.Equal(t, int64(9), w.DeliveryCertificate(10))
	for range 7 {
		msg, ok := w.tryReceive()
		require.True(t, ok)
		assert.Equal(t, int64(10), msg.storageRevision)
		w.completeDelivery([]int64{msg.storageRevision})
	}
	assert.Equal(t, int64(10), w.DeliveryCertificate(10))
}

func TestFrontierSendOwnership(t *testing.T) {
	t.Parallel()
	for _, shape := range []string{"typed", "multi", "single"} {
		for _, outcome := range []string{"success", "failure", "caller canceled", "stale"} {
			t.Run(shape+"/"+outcome, func(t *testing.T) {
				t.Parallel()
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				gate := make(chan struct{})
				mock := &mockWatchStream{ctx: ctx, blockCh: gate, enteredCh: make(chan struct{})}
				if outcome == "failure" {
					mock.sendErr = errors.New("send failed")
				}
				snd := newTestStreamSender(mock, nil)
				defer func() { snd.closeSender(); <-snd.done }()
				w := NewWatcherInfo(1, 1, nil, nil, false, false, nil)
				defer w.Cancel()
				aw := testActiveWatch(snd, 1, w)
				srv := &Server{store: &mockSafeRevStorer{safeRev: 20}}
				n := 2
				if shape == "single" {
					n = maxWatchMultiBufferFrames + 1
				}
				var events []*mvccpb.Event
				var frames [][]byte
				var revisions []int64
				for range n {
					msg := frontierEvent(10, 9)
					require.True(t, w.tryPublish(msg))
					_, ok := w.tryReceive()
					require.True(t, ok)
					events = append(events, msg.event)
					revisions = append(revisions, msg.storageRevision)
					if shape != "typed" {
						frames = append(frames, buildFramedEventVariant(msg.event, false))
					}
				}
				w.advanceProducerComplete(20)
				if outcome == "stale" {
					aw.delivering.Store(false)
				}
				result := make(chan error, 1)
				go func() { result <- srv.sendEventBatch(snd, 1, 9, events, frames, revisions) }() // Gate release or context cancellation joins below.
				if outcome == "stale" {
					require.ErrorIs(t, <-result, errStaleWatchDelivery)
					assert.Equal(t, int64(9), w.DeliveryCertificate(20))
					return
				}
				select {
				case <-mock.enteredCh:
				case <-time.After(time.Second):
					t.Fatal("send not admitted")
				}
				assert.Equal(t, int64(9), w.DeliveryCertificate(20), "in-flight work remains outstanding")
				if outcome == "caller canceled" {
					snd.cancel() // Transport remains live, so the owned send can succeed.
					require.ErrorIs(t, <-result, context.Canceled)
					clear(revisions)
				}
				close(gate)
				switch outcome {
				case "caller canceled":
					<-snd.done
				case "failure":
					require.Error(t, <-result)
				default:
					require.NoError(t, <-result)
				}
				if outcome == "failure" {
					assert.Equal(t, int64(9), w.DeliveryCertificate(20))
					return
				}
				assert.Equal(t, int64(20), w.DeliveryCertificate(20), "pump owns completion independently of pooled response and caller")
				if outcome == "success" {
					sent, err := srv.sendWatchProgress(snd, aw, nil, 8)
					require.NoError(t, err)
					assert.False(t, sent, "all representations raise the event floor")
					assert.Zero(t, atomic.LoadInt64(&w.batchesSent))
				}
			})
		}
	}
}

func TestFrontierCompactionPresenceAndInitialization(t *testing.T) {
	t.Parallel()
	for _, start := range []int64{0, 5, 50} {
		t.Run(strconv.FormatInt(start, 10), func(t *testing.T) {
			t.Parallel()
			var safe atomic.Int64
			safe.Store(20)
			b := NewBroadcaster(&mockBroadcasterStorer{safeRevisionFn: safe.Load}).(*DefaultBroadcaster)
			b.replayAdmission = newReplayAdmission(1)
			lease, err := b.replayAdmission.acquire(t.Context(), t.Context())
			require.NoError(t, err)
			defer lease.release() // Hold historical watches in registration/replay wait.
			require.NoError(t, b.Open(t.Context()))
			defer b.Close()
			_, present := b.MinActiveCompactionBound()
			require.False(t, present)
			id := b.RegisterWithFilter(start, nil, nil, false, false, nil)
			w := b.Get(id)
			want := int64(20)
			if start == 5 {
				want = 4
			}
			assert.Equal(t, int64(20), w.createdRevision)
			if start == 0 {
				assert.Equal(t, int64(21), w.startRev)
			}
			bound, present := b.MinActiveCompactionBound()
			assert.True(t, present)
			assert.Equal(t, want, bound)
			safe.Store(0)
			bound, present = b.MinActiveCompactionBound()
			assert.True(t, present)
			assert.Zero(t, bound)
			b.Unregister(id)
			_, present = b.MinActiveCompactionBound()
			assert.False(t, present)
		})
	}
}

func TestFrontierLiveProof(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"empty", "filtered", "full", "error", "blocked"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			entries := []backend.WatchIndexEntry{{Revision: 10, Sequence: 1, ModRevision: 9, EventKey: []byte("key")}}
			if mode == "empty" {
				entries = nil
			}
			storage := &mockBackendSnapshot{scanWatchIndexFn: func(context.Context, backend.WatchPatternType, []byte, int64, int64, int64, int) (backend.WatchIndexIterator, error) {
				if mode == "error" {
					return &mockWatchIndexIterator{nextErr: errors.New("scan error")}, nil
				}
				return newMockWatchIndexIterator(entries), nil
			}}
			b := NewBroadcaster(&mockBroadcasterStorer{safeRevisionFn: func() int64 { return 20 }, snapshotFn: func(context.Context) (*Snapshot, error) { return NewSnapshot(storage), nil }}).(*DefaultBroadcaster)
			if mode == "full" {
				b.watchIndexScanLimit = 1
			}
			w := NewWatcherInfo(1, 1, nil, nil, false, false, nil)
			defer w.Cancel()
			w.advanceProducerComplete(4)
			if mode == "filtered" {
				w.filters = []mvccpb.Event_EventType{mvccpb.DELETE}
			}
			if mode == "blocked" {
				w.ch = make(chan watchEvent, 1)
				require.True(t, w.tryPublish(frontierEvent(5, 5)))
			}
			_, err := b.pollEventsForWatcher(t.Context(), w)
			if mode == "error" {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			want := int64(20)
			switch mode {
			case "full":
				want = 9
			case "error", "blocked":
				want = 4
			}
			assert.Equal(t, want, w.producerComplete)
			if mode == "filtered" || mode == "empty" || mode == "error" {
				assert.Empty(t, w.outstanding)
			}
		})
	}
}

func TestFrontierConsumerFilteredCompletion(t *testing.T) {
	t.Parallel()
	for _, pool := range []bool{false, true} {
		t.Run(strconv.FormatBool(pool), func(t *testing.T) {
			t.Parallel()
			srv, w, mock := testBoundedWatchDelivery(t, 2)
			msg := frontierEvent(10, 9)
			msg.event.Kv.Key = []byte("filtered")
			require.True(t, w.tryPublish(msg))
			w.advanceProducerComplete(20)
			if pool {
				ok, _ := srv.deliverWatchBatch(w)
				require.True(t, ok)
			} else {
				srv.broadcaster = &mockStreamBroadcaster{watchers: map[int64]*WatcherInfo{1: w}}
				aw := w.snd.Load().watch(1)
				go srv.stream(mock.ctx, aw, w.snd.Load(), false) // Cancel and join below.
				w.signalEventReady()
				require.Eventually(t, func() bool { return w.DeliveryCertificate(20) == 20 }, time.Second, time.Millisecond)
				w.Cancel()
				<-aw.streamDone
			}
			assert.Equal(t, int64(20), w.DeliveryCertificate(20))
			assert.Equal(t, int64(1), atomic.LoadInt64(&w.eventsDropped))
			mock.mu.Lock()
			assert.Empty(t, mock.responses)
			mock.mu.Unlock()
		})
	}
}

func TestFrontierExplicitProgressInterleave(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	gate := make(chan struct{})
	mock := &mockWatchStream{ctx: ctx, enteredCh: make(chan struct{}), blockCh: gate}
	snd := newTestStreamSender(mock, nil)
	defer func() { snd.closeSender(); <-snd.done }()
	srv := &Server{store: &mockSafeRevStorer{safeRev: 20}}
	w := NewWatcherInfo(1, 1, nil, nil, false, false, nil)
	sibling := NewWatcherInfo(2, 1, nil, nil, false, false, nil)
	defer w.Cancel()
	defer sibling.Cancel()
	aw := testActiveWatch(snd, 1, w)
	bw := testActiveWatch(snd, 2, sibling)
	// Historical Created does not raise a floor, even above every certificate.
	aw.created.Store(false)
	created, hdr := acquireWatchResponse()
	hdr.Revision, created.Created = 100, true
	createdResult := make(chan error, 1)
	go func() { createdResult <- snd.sendWatch(aw, watchSendCreated, created, created) }() // Gate release joins.
	<-mock.enteredCh
	close(gate)
	require.NoError(t, <-createdResult)
	aw.created.Store(true)
	w.advanceProducerComplete(20)
	sibling.advanceProducerComplete(5)
	sent, err := srv.sendWatchProgress(snd, nil, []*activeWatch{aw, bw}, 0)
	require.NoError(t, err)
	require.True(t, sent)
	// Publish an event that raises only A's floor above the sibling's S.
	msg := frontierEvent(10, 9)
	require.True(t, w.tryPublish(msg))
	_, _ = w.tryReceive()
	require.NoError(t, srv.sendEventBatch(snd, 1, 9, []*mvccpb.Event{msg.event}, nil, []int64{10}))
	sent, err = srv.sendWatchProgress(snd, nil, []*activeWatch{aw, bw}, 0)
	require.NoError(t, err)
	require.False(t, sent, "explicit progress cannot regress any sibling's sent floor")
	sibling.advanceProducerComplete(20)
	sent, err = srv.sendWatchProgress(snd, nil, []*activeWatch{aw, bw}, 0)
	require.NoError(t, err)
	require.True(t, sent)
	// A previously frozen periodic marker cannot be raised to the new floor.
	sent, err = srv.sendWatchProgress(snd, aw, nil, 10)
	require.NoError(t, err)
	require.False(t, sent)
	assert.Zero(t, atomic.LoadInt64(&w.batchesSent), "suppression records no send")
	assert.Zero(t, atomic.LoadInt64(&w.deliveryErrors))
	assert.Equal(t, watchStreamFailureStats{}, srv.watchStreamFailureStats())
	mock.mu.Lock()
	defer mock.mu.Unlock()
	require.Len(t, mock.responses, 4)
	assert.Equal(t, int64(5), mock.responses[1].Header.Revision)
	assert.Equal(t, int64(20), mock.responses[3].Header.Revision)
}

func TestFrontierReplayCapturedWatermark(t *testing.T) {
	t.Parallel()
	for _, scanError := range []bool{false, true} {
		t.Run(strconv.FormatBool(scanError), func(t *testing.T) {
			t.Parallel()
			var safe atomic.Int64
			safe.Store(10)
			storage := &replayCursorSnapshot{&replayLegacySnapshot{events: replayCursorEvents(1)}}
			if scanError {
				storage.scanErr = errors.New("scan error after row")
			}
			b := NewBroadcaster(&mockBroadcasterStorer{safeRevisionFn: safe.Load, snapshotFn: func(context.Context) (*Snapshot, error) {
				safe.Store(20) // Advancing a watermark during a scan is not exhaustion proof.
				return NewSnapshot(storage), nil
			}}).(*DefaultBroadcaster)
			w := NewWatcherInfo(1, 1, nil, nil, false, true, nil)
			defer w.Cancel()
			err := b.sendHistoricalEvents(t.Context(), w)
			if scanError {
				require.Error(t, err)
				assert.Zero(t, w.producerComplete)
				assert.Empty(t, w.ch)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, int64(10), w.producerComplete)
			rev, seq := w.LastDeliveredCursor()
			assert.Equal(t, int64(10), rev)
			assert.Zero(t, seq)
			assert.Equal(t, int64(9), w.DeliveryCertificate(safe.Load()))
			require.NoError(t, b.publishReplay(t.Context(), w, progressEvent()))
			msg, _ := w.tryReceive()
			assert.Equal(t, int64(10), msg.storageRevision)
			marker, _ := w.tryReceive()
			assert.Equal(t, int64(10), marker.progressComplete)
		})
	}
}

func TestFrontierProgressAdmissionAfterSendCompletion(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	gate := make(chan struct{})
	mock := &mockWatchStream{ctx: ctx, enteredCh: make(chan struct{}), blockCh: gate}
	snd := newTestStreamSender(mock, nil)
	defer func() { snd.closeSender(); <-snd.done }()
	srv := &Server{store: &mockSafeRevStorer{safeRev: 20}}
	w := NewWatcherInfo(1, 1, nil, nil, false, false, nil)
	defer w.Cancel()
	aw := testActiveWatch(snd, 1, w)
	msg := frontierEvent(10, 9)
	require.True(t, w.tryPublish(msg))
	_, _ = w.tryReceive()
	w.advanceProducerComplete(20)
	eventResult := make(chan error, 1)
	go func() { eventResult <- srv.sendEventBatch(snd, 1, 9, []*mvccpb.Event{msg.event}, nil, []int64{10}) }() // Gate release joins below.
	<-mock.enteredCh
	require.Equal(t, int64(9), w.DeliveryCertificate(20))
	progressResult := make(chan error, 1)
	go func() {
		_, err := srv.sendWatchProgress(snd, nil, []*activeWatch{aw}, 0)
		progressResult <- err
	}() // The preceding send gate and pump shutdown bound admission.
	close(gate)
	require.NoError(t, <-eventResult)
	require.NoError(t, <-progressResult)
	mock.mu.Lock()
	defer mock.mu.Unlock()
	require.Len(t, mock.responses, 2)
	assert.Equal(t, int64(20), mock.responses[1].Header.Revision, "sample S after pump-owned completion, not before admission")
}

func TestFrontierCreatedUsesRegistrationRevision(t *testing.T) {
	t.Parallel()
	var reads atomic.Int64
	store := &mockBroadcasterStorer{safeRevisionFn: func() int64 {
		if reads.Add(1) == 1 {
			return 20
		}
		return 30
	}}
	b := NewBroadcaster(store).(*DefaultBroadcaster)
	require.NoError(t, b.Open(t.Context()))
	defer b.Close()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	mock := &mockWatchStream{ctx: ctx}
	snd := newTestStreamSender(mock, nil)
	defer func() { snd.closeSender(); <-snd.done }()
	srv := &Server{store: store, broadcaster: b, opts: &Options{MaxWatchBatchSize: 2}}
	ws := &watchSession{server: srv, w: mock, ctx: ctx, sender: snd, active: make(map[int64]*activeWatch), closeWake: make(chan struct{}, 1)}
	require.NoError(t, ws.handleRequest(&etcdserverpb.WatchRequest{RequestUnion: &etcdserverpb.WatchRequest_CreateRequest{
		CreateRequest: &etcdserverpb.WatchCreateRequest{Key: []byte("key")},
	}}))
	aw := ws.active[1]
	require.NotNil(t, aw)
	assert.Equal(t, int64(21), aw.watcher.startRev)
	assert.Equal(t, int64(20), aw.watcher.createdRevision)
	mock.mu.Lock()
	require.NotEmpty(t, mock.responses)
	assert.True(t, mock.responses[0].Created)
	assert.Equal(t, int64(20), mock.responses[0].Header.Revision)
	mock.mu.Unlock()
	ws.finalize(aw)
	<-aw.streamDone
	<-aw.cancelDone
}

func TestFrontierReplayPageProofAndEndMarker(t *testing.T) {
	t.Parallel()
	storage := &replayCursorSnapshot{&replayLegacySnapshot{events: replayCursorEvents(5)}}
	store := &mockBroadcasterStorer{safeRevisionFn: func() int64 { return 20 }, snapshotFn: func(context.Context) (*Snapshot, error) { return NewSnapshot(storage), nil }}
	b := NewBroadcaster(store).(*DefaultBroadcaster)
	b.watchIndexScanLimit = 5000
	b.watcherPollDuration = time.Hour
	require.NoError(t, b.Open(t.Context()))
	defer b.Close()
	w := NewWatcherInfo(1, 5, nil, nil, false, true, nil)
	defer w.Cancel()
	w.ch = make(chan watchEvent, 2) // Page proof uses admitted capacity, not configuration.
	w.setReplaying(true)
	w.advanceProducerComplete(4)
	var published int
	var marker *watchEvent
	b.sendReadyHook = func(w *WatcherInfo) {
		published++
		require.True(t, w.isReplaying(), "end marker must be published before live enable")
		if published <= 2 {
			assert.Equal(t, int64(4), w.producerComplete, "full page is not certified before all publication")
		} else if published <= 5 {
			assert.Equal(t, int64(9), w.producerComplete, "split storage revision remains incomplete")
		} else {
			assert.Equal(t, int64(20), w.producerComplete)
		}
		msg, ok := w.tryReceive() // Hook can safely acquire deliveryMu.
		require.True(t, ok)
		if msg.event.Kv == nil {
			marker = &msg
		}
	}
	b.wg.Add(1)
	b.replayHistoricalEvents(t.Context(), w)
	for _, call := range storage.calls {
		assert.Equal(t, 2, call.limit)
	}
	require.NotNil(t, marker)
	assert.Equal(t, int64(20), marker.progressComplete)
	assert.False(t, w.isReplaying())
	assert.NotNil(t, w.patternPoller.Load())
	assert.Equal(t, int64(9), w.DeliveryCertificate(20), "dequeued replay remains outstanding")
	w.completeDelivery([]int64{10, 10, 10, 10, 10})
	assert.Equal(t, int64(20), w.DeliveryCertificate(20))
}

func TestFrontierReplayCapacityDeadline(t *testing.T) {
	t.Parallel()
	w := NewWatcherInfo(1, 1, nil, nil, false, false, nil)
	defer w.Cancel()
	w.ch = make(chan watchEvent, 1)
	require.True(t, w.tryPublish(frontierEvent(1, 1)))
	b := NewBroadcaster(&mockBroadcasterStorer{}).(*DefaultBroadcaster)
	b.replayDeliveryTimeoutDuration = 20 * time.Millisecond
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		ticker := time.NewTicker(time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				w.RecordDrain() // Spurious capacity wakes must not extend the deadline.
			}
		}
	}()
	start := time.Now()
	err := b.publishReplay(ctx, w, frontierEvent(2, 2))
	cancel()
	wg.Wait()
	require.ErrorIs(t, err, errReplayDeliveryTimeout)
	assert.Less(t, time.Since(start), time.Second)
	assert.Len(t, w.outstanding, 1, "failed publication creates no obligation")
}
