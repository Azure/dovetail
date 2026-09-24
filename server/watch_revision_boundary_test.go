// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"bytes"
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
	"github.com/Azure/dovetail/proto/etcd/mvccpb"
)

func TestWatchDefaultRevisionBoundary(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"pool", "legacy"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			var srv *Server
			var w *WatcherInfo
			var mock *mockWatchStream
			var snd *streamSender
			var aw *activeWatch
			if mode == "pool" {
				srv, w, mock = testBoundedWatchDelivery(t, 2)
			} else {
				ctx, cancel := context.WithCancel(t.Context())
				mock = &mockWatchStream{ctx: ctx}
				snd = newTestStreamSender(mock, nil)
				w = NewWatcherInfo(1, 1, []byte("key"), nil, false, false, nil)
				aw = testActiveWatch(snd, w.watchID, w)
				w.snd.Store(snd)
				srv = &Server{store: &mockSafeRevStorer{safeRev: 10},
					broadcaster: &mockStreamBroadcaster{watchers: map[int64]*WatcherInfo{w.watchID: w}},
					opts:        &Options{MaxWatchBatchSize: 2}}
				go srv.stream(ctx, aw, snd, false) // Cancel and join in Cleanup.
				t.Cleanup(func() {
					w.Cancel()
					cancel()
					<-aw.streamDone
					snd.closeSender()
					<-snd.done
				})
			}
			for i := range 3 {
				require.True(t, w.tryPublish(watchEvent{event: &mvccpb.Event{Kv: &mvccpb.KeyValue{
					Key: []byte("key"), Value: []byte(fmt.Sprintf("value-%d", i)), ModRevision: 10,
				}}, storageRevision: 10}))
			}
			w.advanceProducerComplete(10)
			if mode == "pool" {
				srv.enqueueWatchSend(w)
				q := srv.watchSendShards[0]
				for range 4 {
					got := q.pop()
					if got == nil {
						break
					}
					require.Same(t, w, got)
					got.sendQueued.Store(false)
					srv.poolPumpWatch(got)
				}
			} else {
				w.signalEventReady()
				require.Eventually(t, func() bool {
					mock.mu.Lock()
					defer mock.mu.Unlock()
					return len(mock.responses) > 0
				}, 2*time.Second, time.Millisecond)
			}
			mock.mu.Lock()
			responses := append([]*etcdserverpb.WatchResponse(nil), mock.responses...)
			mock.mu.Unlock()
			require.Len(t, responses, 1)
			require.Len(t, responses[0].Events, 3, "the response must not split storage revision 10")
			require.False(t, responses[0].Fragment)
			for i, event := range responses[0].Events {
				require.Equal(t, fmt.Sprintf("value-%d", i), string(event.Kv.Value))
			}
		})
	}
}

func TestWatchRevisionProofWakesPool(t *testing.T) {
	t.Parallel()
	srv, w, mock := testBoundedWatchDelivery(t, 2)
	w.ch = make(chan watchEvent, 2)
	w.owner = &DefaultBroadcaster{sendReadyHook: srv.enqueueWatchSend}
	q := srv.watchSendShards[0]
	turn := func() {
		t.Helper()
		got := q.pop()
		require.Same(t, w, got)
		got.sendQueued.Store(false)
		srv.poolPumpWatch(got)
	}
	publish := func(i int) {
		t.Helper()
		require.True(t, w.tryPublish(watchEvent{event: &mvccpb.Event{Kv: &mvccpb.KeyValue{
			Key: []byte("key"), Value: []byte(fmt.Sprintf("value-%d", i)), ModRevision: 10,
		}}, storageRevision: 10}))
		srv.enqueueWatchSend(w)
	}
	publish(0)
	publish(1)
	turn() // Open channel capacity for the rest of revision 10.
	require.Nil(t, q.pop(), "an incomplete revision must not spin in the send queue")
	publish(2)
	turn()
	require.Nil(t, q.pop(), "no event or completion proof remains to wake the pool")
	mock.mu.Lock()
	require.Empty(t, mock.responses, "no partial revision may reach the client")
	mock.mu.Unlock()
	w.advanceProducerComplete(10) // No new event follows this source proof.
	turn()
	require.Nil(t, q.pop())
	mock.mu.Lock()
	responses := append([]*etcdserverpb.WatchResponse(nil), mock.responses...)
	mock.mu.Unlock()
	require.Len(t, responses, 1)
	require.Len(t, responses[0].Events, 3)
	require.False(t, responses[0].Fragment)
}

func TestWatchAdjacentRevisionsStaySeparate(t *testing.T) {
	t.Parallel()
	srv, w, mock := testBoundedWatchDelivery(t, 4)
	for _, rev := range []int64{10, 10, 11, 11} {
		require.True(t, w.tryPublish(watchEvent{event: &mvccpb.Event{Kv: &mvccpb.KeyValue{
			Key: []byte("key"), ModRevision: rev,
		}}, storageRevision: rev}))
	}
	w.advanceProducerComplete(11)
	srv.enqueueWatchSend(w)
	for range 3 {
		got := srv.watchSendShards[0].pop()
		if got == nil {
			break
		}
		got.sendQueued.Store(false)
		srv.poolPumpWatch(got)
	}
	mock.mu.Lock()
	responses := append([]*etcdserverpb.WatchResponse(nil), mock.responses...)
	mock.mu.Unlock()
	require.Len(t, responses, 2)
	for i, resp := range responses {
		require.Len(t, resp.Events, 2)
		require.False(t, resp.Fragment)
		require.Equal(t, int64(10+i), resp.Header.Revision)
		for _, event := range resp.Events {
			require.Equal(t, resp.Header.Revision, event.Kv.ModRevision)
		}
	}
}

func TestWatchOptInFragmentsByEncodedSize(t *testing.T) {
	t.Parallel()
	for _, framed := range []bool{false, true} {
		t.Run(fmt.Sprintf("framed=%t", framed), func(t *testing.T) {
			t.Parallel()
			srv, w, mock := testBoundedWatchDelivery(t, 2)
			srv.opts.MaxRequestBytes = 1 << 20 // etcd fragments above this plus 512 KiB.
			w.fragment = true
			for i := range 3 {
				event := &mvccpb.Event{Kv: &mvccpb.KeyValue{Key: []byte("key"),
					Value: bytes.Repeat([]byte{byte('a' + i)}, 600<<10), ModRevision: 10}}
				msg := watchEvent{event: event, storageRevision: 10}
				if framed {
					msg.framed = buildFramedEventVariant(event, false)
					require.NotNil(t, msg.framed)
				}
				require.True(t, w.tryPublish(msg))
			}
			w.advanceProducerComplete(10)
			srv.enqueueWatchSend(w)
			q := srv.watchSendShards[0]
			for range 4 {
				got := q.pop()
				if got == nil {
					break
				}
				got.sendQueued.Store(false)
				srv.poolPumpWatch(got)
			}
			mock.mu.Lock()
			responses := append([]*etcdserverpb.WatchResponse(nil), mock.responses...)
			mock.mu.Unlock()
			require.Equal(t, 2, len(responses))
			var delivered int
			for i, response := range responses {
				require.Equal(t, int64(10), response.Header.Revision)
				require.Equal(t, i == 0, response.Fragment)
				for _, event := range response.Events {
					require.Equal(t, byte('a'+delivered), event.Kv.Value[0])
					delivered++
				}
			}
			require.Equal(t, 3, delivered)
		})
	}
}

func TestWatchOversizedDefaultRevisionCancels(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"pool", "legacy"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			srv, w, mock := testBoundedWatchDelivery(t, 1)
			srv.opts.MaxRequestBytes = 256
			if mode == "legacy" {
				srv.opts.WatchSendWorkers = -1
				srv.broadcaster = &mockStreamBroadcaster{watchers: map[int64]*WatcherInfo{w.watchID: w}}
			}
			for range 2 {
				require.True(t, w.tryPublish(watchEvent{event: &mvccpb.Event{Kv: &mvccpb.KeyValue{
					Key: []byte("key"), ModRevision: 10, Value: bytes.Repeat([]byte{'x'}, 300<<10),
				}}, storageRevision: 10}))
			}
			w.advanceProducerComplete(10)
			if mode == "pool" {
				srv.enqueueWatchSend(w)
				for range 2 {
					got := srv.watchSendShards[0].pop()
					require.Same(t, w, got)
					got.sendQueued.Store(false)
					srv.poolPumpWatch(got)
				}
			} else {
				aw := w.snd.Load().watch(w.watchID)
				ctx, cancel := context.WithCancel(t.Context())
				go srv.stream(ctx, aw, w.snd.Load(), false) // Cancel and join in Cleanup.
				t.Cleanup(func() { cancel(); <-aw.streamDone })
				w.signalEventReady()
				require.Eventually(t, func() bool { return aw.closeRequest() != nil }, time.Second, time.Millisecond)
			}
			aw := w.snd.Load().watch(w.watchID)
			closeReq := aw.closeRequest()
			require.NotNil(t, closeReq)
			require.True(t, closeReq.sendCancel)
			require.ErrorContains(t, closeReq.reason, "maximum unfragmented response size")
			mock.mu.Lock()
			defer mock.mu.Unlock()
			require.Empty(t, mock.responses, "never publish a partial default-watch revision")
		})
	}
}

// A fragment-enabled watch must drain a large revision without retaining the
// entire revision in memory while producer completion is still outstanding.
func TestWatchOptInPendingRevisionIsBounded(t *testing.T) {
	t.Parallel()
	srv, w, _ := testBoundedWatchDelivery(t, 1)
	w.fragment = true
	const valueSize = 600 << 10
	for i := range 5 {
		require.True(t, w.tryPublish(watchEvent{event: &mvccpb.Event{Kv: &mvccpb.KeyValue{
			Key: []byte("key"), Value: bytes.Repeat([]byte{byte('a' + i)}, valueSize), ModRevision: 10,
		}}, storageRevision: 10}))
	}
	srv.enqueueWatchSend(w)
	for range 5 {
		got := srv.watchSendShards[0].pop()
		require.Same(t, w, got)
		got.sendQueued.Store(false)
		srv.poolPumpWatch(got)
	}
	require.LessOrEqual(t, w.pendingBytes, srv.watchResponseByteLimit()+valueSize,
		"opt-in watch must emit bounded fragments before the producer finishes the revision")
}

func TestWatchOptInMixedRevisionChunksStayBounded(t *testing.T) {
	t.Parallel()
	srv, w, mock := testBoundedWatchDelivery(t, 20)
	w.fragment = true
	revisions := []int64{10, 11, 11, 11, 11, 11, 11, 11, 11}
	for _, rev := range revisions {
		value := []byte("first")
		if rev == 11 {
			value = bytes.Repeat([]byte{'x'}, 600<<10)
		}
		require.True(t, w.tryPublish(watchEvent{event: &mvccpb.Event{Kv: &mvccpb.KeyValue{
			Key: []byte("key"), Value: value, ModRevision: rev,
		}}, storageRevision: rev}))
	}
	w.advanceProducerComplete(11)
	ok, _ := srv.deliverWatchBatch(w)
	require.True(t, ok)
	for range 10 {
		if len(w.pendingEvents) == 0 {
			break
		}
		ok, _ = srv.deliverWatchBatch(w)
		require.True(t, ok)
	}
	mock.mu.Lock()
	responses := append([]*etcdserverpb.WatchResponse(nil), mock.responses...)
	mock.mu.Unlock()
	require.Greater(t, len(responses), 2)
	require.Equal(t, int64(10), responses[0].Header.Revision)
	require.False(t, responses[0].Fragment)
	var secondRevisionEvents int
	for i, response := range responses[1:] {
		require.Equal(t, int64(11), response.Header.Revision)
		require.Less(t, int64(response.SizeVT()), srv.watchResponseByteLimit(), "fragment %d exceeded the etcd byte budget", i)
		require.Equal(t, i+2 < len(responses), response.Fragment)
		secondRevisionEvents += len(response.Events)
	}
	require.Equal(t, 8, secondRevisionEvents)
}

func TestWatchFragmentLeaseParksSibling(t *testing.T) {
	t.Parallel()
	srv, owner, mock := testBoundedWatchDelivery(t, 1)
	owner.fragment = true
	owner.owner = &DefaultBroadcaster{sendReadyHook: srv.enqueueWatchSend}
	snd := owner.snd.Load()
	sibling := NewWatcherInfo(2, 1, []byte("key"), nil, false, false, nil)
	sibling.owner = owner.owner
	testActiveWatch(snd, sibling.watchID, sibling)
	sibling.snd.Store(snd)
	t.Cleanup(sibling.Cancel)
	for i := range 4 {
		require.True(t, owner.tryPublish(watchEvent{event: &mvccpb.Event{Kv: &mvccpb.KeyValue{
			Key: []byte("key"), Value: bytes.Repeat([]byte{byte('a' + i)}, 600<<10), ModRevision: 10,
		}}, storageRevision: 10}))
		ok, _ := srv.deliverWatchBatch(owner)
		require.True(t, ok)
	}
	require.Equal(t, owner.watchID, snd.fragmentOwner.Load())
	require.Less(t, owner.DeliveryCertificate(10), int64(10), "partial fragments cannot certify the revision")
	require.True(t, sibling.tryPublish(watchEvent{event: &mvccpb.Event{Kv: &mvccpb.KeyValue{
		Key: []byte("key"), ModRevision: 11,
	}}, storageRevision: 11}))
	sibling.advanceProducerComplete(11)
	ok, _ := srv.deliverWatchBatch(sibling)
	require.True(t, ok)
	require.True(t, sibling.fragmentParked.Load())
	mock.mu.Lock()
	require.Equal(t, 1, len(mock.responses))
	require.True(t, mock.responses[0].Fragment)
	mock.mu.Unlock()
	control := watchSendRequest{
		kind: watchSendGeneral,
		msg: &etcdserverpb.WatchResponse{
			Header: &etcdserverpb.ResponseHeader{Revision: 10}, WatchId: -1,
		},
		done: make(chan error, 1),
	}
	select {
	case snd.requests <- control: // Pump must defer control without blocking its owner.
	case <-t.Context().Done():
		t.Fatal("sender did not accept progress behind the fragment lease")
	}
	owner.advanceProducerComplete(10)
	ok, _ = srv.deliverWatchBatch(owner)
	require.True(t, ok)
	require.Zero(t, snd.fragmentOwner.Load())
	require.Equal(t, int64(10), owner.DeliveryCertificate(10))
	require.False(t, sibling.fragmentParked.Load())
	for range 3 {
		got := srv.watchSendShards[0].pop()
		if got == nil {
			break
		}
		got.sendQueued.Store(false)
		srv.poolPumpWatch(got)
	}
	select {
	case err := <-control.done:
		require.NoError(t, err)
	case <-t.Context().Done():
		t.Fatal("parked control was not released with the final fragment")
	}
	mock.mu.Lock()
	defer mock.mu.Unlock()
	require.Equal(t, 4, len(mock.responses))
	require.True(t, mock.responses[0].Fragment)
	require.False(t, mock.responses[1].Fragment)
	require.Len(t, mock.responses[0].Events, 3)
	require.Len(t, mock.responses[1].Events, 1)
	require.Equal(t, []int64{10, 10}, []int64{mock.responses[0].Header.Revision, mock.responses[1].Header.Revision})
	seen := map[int64]bool{}
	for _, response := range mock.responses[2:] {
		seen[response.WatchId] = true
		require.False(t, response.Fragment)
	}
	require.True(t, seen[sibling.watchID])
	require.True(t, seen[-1])
}

func TestWatchFragmentLeaseOwnerCancelFailsStream(t *testing.T) {
	t.Parallel()
	srv, w, mock := testBoundedWatchDelivery(t, 1)
	w.fragment = true
	for range 4 {
		require.True(t, w.tryPublish(watchEvent{event: &mvccpb.Event{Kv: &mvccpb.KeyValue{
			Key: []byte("key"), Value: bytes.Repeat([]byte{'x'}, 600<<10), ModRevision: 10,
		}}, storageRevision: 10}))
		ok, _ := srv.deliverWatchBatch(w)
		require.True(t, ok)
	}
	snd := w.snd.Load()
	require.Equal(t, w.watchID, snd.fragmentOwner.Load())
	aw := snd.watch(w.watchID)
	aw.session.sender = snd
	aw.requestClose(context.Canceled, true)
	require.Eventually(t, func() bool { return snd.ctx.Err() != nil }, time.Second, time.Millisecond)
	mock.mu.Lock()
	defer mock.mu.Unlock()
	require.Equal(t, 1, len(mock.responses))
	require.True(t, mock.responses[0].Fragment)
	select {
	case <-snd.fatal:
	default:
		t.Fatal("an abandoned fragment group must fail the entire RPC")
	}
}

func TestWatchOptInLegacyStreamsBeforeRevisionProof(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	mock := &mockWatchStream{ctx: ctx}
	snd := newTestStreamSender(mock, nil)
	w := NewWatcherInfo(1, 1, []byte("key"), nil, false, false, nil)
	w.fragment = true
	aw := testActiveWatch(snd, w.watchID, w)
	srv := &Server{store: &mockSafeRevStorer{safeRev: 10},
		broadcaster: &mockStreamBroadcaster{watchers: map[int64]*WatcherInfo{w.watchID: w}},
		opts:        &Options{MaxWatchBatchSize: 1, WatchSendWorkers: -1}}
	t.Cleanup(func() {
		w.Cancel()
		cancel()
		<-aw.streamDone
		snd.closeSender()
		<-snd.done
	})
	for range 5 {
		require.True(t, w.tryPublish(watchEvent{event: &mvccpb.Event{Kv: &mvccpb.KeyValue{
			Key: []byte("key"), Value: bytes.Repeat([]byte{'x'}, 600<<10), ModRevision: 10,
		}}, storageRevision: 10}))
	}
	go srv.stream(ctx, aw, snd, false) // Cleanup cancels and joins the legacy owner.
	require.Eventually(t, func() bool {
		mock.mu.Lock()
		defer mock.mu.Unlock()
		return len(mock.responses) == 1 && mock.responses[0].Fragment
	}, 2*time.Second, time.Millisecond, "a bounded fragment must leave before producer completion")
	require.Less(t, w.DeliveryCertificate(10), int64(10))
	w.advanceProducerComplete(10)
	require.Eventually(t, func() bool {
		mock.mu.Lock()
		defer mock.mu.Unlock()
		return len(mock.responses) == 2
	}, 2*time.Second, time.Millisecond)
	mock.mu.Lock()
	defer mock.mu.Unlock()
	require.Len(t, mock.responses[0].Events, 3)
	require.Len(t, mock.responses[1].Events, 2)
	require.False(t, mock.responses[1].Fragment)
}

func TestWatchFragmentLeaseTimeout(t *testing.T) {
	t.Parallel()
	srv, w, _ := testBoundedWatchDelivery(t, 1)
	snd := w.snd.Load()
	snd.fragmentOwner.Store(w.watchID)
	now := time.Now()
	started := now.Add(-fragmentLeaseTimeout - time.Second).UnixNano()
	snd.fragmentSince.Store(started)
	require.NoError(t, srv.sendPartialWatchFragment(snd, w.watchID, 10, []*mvccpb.Event{{Kv: &mvccpb.KeyValue{Key: []byte("key"), ModRevision: 10}}}))
	require.Equal(t, started, snd.fragmentSince.Load(), "later pieces cannot extend the lease indefinitely")
	wd := &sendWatchdog{senders: map[*streamSender]struct{}{snd: {}}}
	wd.scanOnce(now.UnixNano())
	require.ErrorContains(t, snd.failure(), "watch fragment completion timeout")
	require.ErrorIs(t, snd.ctx.Err(), context.Canceled)
}

func TestWatchFragmentOwnerCancelBypassesDeferredControl(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	mock := &mockWatchStream{ctx: ctx, recvCh: make(chan watchRecvResult)}
	snd := newTestStreamSender(mock, nil)
	t.Cleanup(func() { snd.closeSender(); <-snd.done })
	snd.fragmentOwner.Store(1)
	ws := &watchSession{w: mock, ctx: ctx, sender: snd,
		recvCh: make(chan watchRecvResult, 2), recvDone: make(chan struct{})}
	go ws.receivePump() // Context cancellation closes the receive pump.
	select {
	case mock.recvCh <- watchRecvResult{req: &etcdserverpb.WatchRequest{RequestUnion: &etcdserverpb.WatchRequest_ProgressRequest{
		ProgressRequest: &etcdserverpb.WatchProgressRequest{},
	}}}:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	select {
	case <-ws.recvCh: // The session now waits on a control send behind the lease.
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	select {
	case mock.recvCh <- watchRecvResult{req: &etcdserverpb.WatchRequest{RequestUnion: &etcdserverpb.WatchRequest_ProgressRequest{
		ProgressRequest: &etcdserverpb.WatchProgressRequest{},
	}}}:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	select {
	case mock.recvCh <- watchRecvResult{req: &etcdserverpb.WatchRequest{RequestUnion: &etcdserverpb.WatchRequest_CancelRequest{
		CancelRequest: &etcdserverpb.WatchCancelRequest{WatchId: 1},
	}}}:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	select {
	case <-snd.ctx.Done():
		require.ErrorContains(t, snd.failure(), "fragmented watch canceled")
	case <-time.After(time.Second):
		t.Fatal("owner cancellation was blocked behind the deferred progress request")
	}
	select {
	case <-ws.recvDone:
	case <-time.After(time.Second):
		t.Fatal("watch receive pump did not stop after owner cancellation")
	}
}

func TestWatchReceivePumpUnblocksOnFragmentStart(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	mock := &mockWatchStream{ctx: ctx, recvCh: make(chan watchRecvResult)}
	snd := newTestStreamSender(mock, nil)
	snd.fragmentStart = make(chan struct{}, 1)
	t.Cleanup(func() { snd.closeSender(); <-snd.done })
	ws := &watchSession{w: mock, ctx: ctx, sender: snd,
		recvCh: make(chan watchRecvResult, 1), recvDone: make(chan struct{})}
	go ws.receivePump() // Context cancellation closes the receive pump.
	progress := watchRecvResult{req: &etcdserverpb.WatchRequest{RequestUnion: &etcdserverpb.WatchRequest_ProgressRequest{
		ProgressRequest: &etcdserverpb.WatchProgressRequest{},
	}}}
	mock.recvCh <- progress // Fill the session's request backlog.
	mock.recvCh <- progress // Pump now waits for admission with no open lease.
	snd.fragmentOwner.Store(1)
	snd.fragmentStart <- struct{}{}
	select {
	case <-snd.ctx.Done():
		require.ErrorContains(t, snd.failure(), "watch request backlog during fragmented revision")
	case <-time.After(time.Second):
		t.Fatal("request admission remained blocked after the fragment lease opened")
	}
	select {
	case <-ws.recvDone:
	case <-time.After(time.Second):
		t.Fatal("receive pump did not exit after bounded backlog failure")
	}
}

func TestWatchFragmentLeaseDefersProgress(t *testing.T) {
	t.Parallel()
	srv, w, mock := testBoundedWatchDelivery(t, 1)
	w.fragment = true
	for range 4 {
		require.True(t, w.tryPublish(watchEvent{event: &mvccpb.Event{Kv: &mvccpb.KeyValue{
			Key: []byte("key"), Value: bytes.Repeat([]byte{'x'}, 600<<10), ModRevision: 10,
		}}, storageRevision: 10}))
		ok, _ := srv.deliverWatchBatch(w)
		require.True(t, ok)
	}
	require.Equal(t, w.watchID, w.snd.Load().fragmentOwner.Load())
	require.True(t, w.tryPublish(progressEvent()))
	ok, _ := srv.deliverWatchBatch(w)
	require.True(t, ok)
	require.NotNil(t, w.pendingProgress)
	require.True(t, w.tryPublish(watchEvent{event: &mvccpb.Event{Kv: &mvccpb.KeyValue{
		Key: []byte("key"), Value: []byte("final"), ModRevision: 10,
	}}, storageRevision: 10}))
	w.advanceProducerComplete(10)
	ok, _ = srv.deliverWatchBatch(w)
	require.True(t, ok)
	ok, _ = srv.deliverWatchBatch(w)
	require.True(t, ok)
	require.True(t, w.tryPublish(progressEvent()))
	ok, _ = srv.deliverWatchBatch(w)
	require.True(t, ok)
	mock.mu.Lock()
	defer mock.mu.Unlock()
	require.Equal(t, 3, len(mock.responses), "only progress frozen after producer proof may follow the final fragment")
	require.True(t, mock.responses[0].Fragment)
	require.False(t, mock.responses[1].Fragment)
	require.NotEmpty(t, mock.responses[1].Events)
	require.Empty(t, mock.responses[2].Events)
	require.Equal(t, int64(10), mock.responses[2].Header.Revision)
}

func TestWatchFragmentLeaseSpilloverKeepsFinalPiece(t *testing.T) {
	t.Parallel()
	srv, w, mock := testBoundedWatchDelivery(t, 1)
	w.fragment = true
	for range 4 {
		require.True(t, w.tryPublish(watchEvent{event: &mvccpb.Event{Kv: &mvccpb.KeyValue{
			Key: []byte("key"), Value: bytes.Repeat([]byte{'x'}, 600<<10), ModRevision: 10,
		}}, storageRevision: 10}))
		ok, _ := srv.deliverWatchBatch(w)
		require.True(t, ok)
	}
	require.Equal(t, w.watchID, w.snd.Load().fragmentOwner.Load())
	srv.spillWatch(w)
	w.advanceProducerComplete(10)
	require.Eventually(t, func() bool {
		mock.mu.Lock()
		defer mock.mu.Unlock()
		return len(mock.responses) == 2 && !w.spilled.Load()
	}, 2*time.Second, time.Millisecond, "spill=%t pending=%t delivered=%d", w.spilled.Load(), w.hasPendingRevision.Load(), w.eventsDelivered.Load())
	mock.mu.Lock()
	defer mock.mu.Unlock()
	require.True(t, mock.responses[0].Fragment)
	require.False(t, mock.responses[1].Fragment)
	require.Equal(t, int64(10), w.DeliveryCertificate(10))
}
