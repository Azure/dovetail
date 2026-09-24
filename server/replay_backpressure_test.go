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
	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
	"github.com/Azure/dovetail/proto/etcd/mvccpb"
)

type replayBackpressureSnapshot struct {
	*replayCharacterizationSnapshot
	closed *atomic.Int64
}

func (s *replayBackpressureSnapshot) Close() error {
	err := s.replayCharacterizationSnapshot.Close()
	s.closed.Add(1)
	return err
}

type replayBackpressureSend struct {
	response *etcdserverpb.WatchResponse
	release  chan struct{}
}

// Every transport send is independently gated; cancellation releases both the
// entry handshake and the send gate, including on a failed test assertion.
type replayBackpressureStream struct {
	*mockWatchStream
	entered chan replayBackpressureSend
}

func (s *replayBackpressureStream) SendMsg(msg any) error {
	response, ok := msg.(*etcdserverpb.WatchResponse)
	if !ok {
		return fmt.Errorf("replay transport expected an unframed response, got %T", msg)
	}
	send := replayBackpressureSend{response: response.CloneVT(), release: make(chan struct{})}
	select {
	case s.entered <- send:
	case <-s.ctx.Done():
		return s.ctx.Err()
	}
	select {
	case <-send.release:
	case <-s.ctx.Done():
		return s.ctx.Err()
	}
	return s.mockWatchStream.SendMsg(msg)
}

func TestReplayPageBackpressurePendingFIFO(t *testing.T) {
	t.Parallel()
	const (
		pageSize = 5000
		buffer   = 512
		batch    = 100
		high     = int64(20)
	)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	var closed atomic.Int64
	entered := make(chan replayCharacterizationScan)
	var events []*backend.Event
	for i, owner := range []string{"A", "B"} {
		for _, event := range replayCursorEvents(pageSize + 1) {
			event.EventID += int64(i * (pageSize + 1))
			event.Key = append([]byte(owner), event.Key...)
			events = append(events, event)
		}
	}
	store := &replayPageStore{mockBroadcasterStorer: &mockBroadcasterStorer{
		revisionFn: func() int64 { return high },
		snapshotFn: func(context.Context) (*Snapshot, error) {
			return NewSnapshot(&replayBackpressureSnapshot{
				replayCharacterizationSnapshot: &replayCharacterizationSnapshot{
					replayCursorSnapshot: &replayCursorSnapshot{&replayLegacySnapshot{events: events}}, entered: entered,
				}, closed: &closed,
			}), nil
		},
	}}
	store.safe.Store(high)
	b := NewBroadcaster(store).(*DefaultBroadcaster)
	b.ctx = ctx
	b.replayAdmission = newReplayAdmission(2)
	b.watchIndexScanLimit = pageSize
	b.watcherPollDuration = time.Hour
	srv := &Server{store: &mockSafeRevStorer{safeRev: high}, opts: &Options{MaxWatchBatchSize: batch}}
	for range 3 {
		srv.watchSendShards = append(srv.watchSendShards, &watchSendShard{wake: make(chan struct{}, 1)})
	}
	b.sendReadyHook = srv.enqueueWatchSend
	var workers sync.WaitGroup
	var watchers []*WatcherInfo
	var streams []*replayBackpressureStream
	t.Cleanup(func() {
		cancel() // Release every scan/transport gate before joining owners.
		for _, w := range watchers {
			w.Cancel()
		}
		workers.Wait()
		b.wg.Wait()
		srv.wg.Wait()
	})
	for i, owner := range []string{"A", "B", "C"} {
		// Separate RPCs/shards exclude sender head-of-line blocking from the proof.
		w := NewWatcherInfo(int64(3+i), 5, []byte(owner+"/"), []byte(owner+"0"), false, false, nil)
		watchers = append(watchers, w)
		w.ch = make(chan watchEvent, buffer)
		stream := &replayBackpressureStream{mockWatchStream: &mockWatchStream{ctx: ctx}, entered: make(chan replayBackpressureSend)}
		streams = append(streams, stream)
		pumpCtx, pumpCancel := context.WithCancel(ctx)
		snd := &streamSender{w: stream, ctx: pumpCtx, cancel: pumpCancel,
			requests: make(chan watchSendRequest), fatal: make(chan error, 1), done: make(chan struct{})}
		testActiveWatch(snd, w.watchID, w)
		w.snd.Store(snd)
		// Cleanup cancels and joins the pump and gated transport.
		workers.Go(func() {
			defer pumpCancel()
			snd.run()
		})
	}
	startReplay := func(w *WatcherInfo) <-chan struct{} {
		done := make(chan struct{})
		w.setReplaying(true)
		b.wg.Add(1)
		// Exhaustion or cleanup cancellation ends replay and any live poller.
		workers.Go(func() {
			defer close(done)
			b.replayHistoricalEvents(ctx, w)
		})
		return done
	}
	a, bw, c := watchers[0], watchers[1], watchers[2]
	aDone := startReplay(a)
	aScan := waitReplayScan(t, entered)
	bDone := startReplay(bw)
	bScan := waitReplayScan(t, entered)
	cDone := startReplay(c)
	waitReplayAdmission(t, b.replayAdmission, 2, 1)
	var cWaiter *replayWaiter
	func() {
		b.replayAdmission.mu.Lock()
		defer b.replayAdmission.mu.Unlock()
		cWaiter = b.replayAdmission.waiters.Front().Value.(*replayWaiter)
		require.Equal(t, replayQueued, cWaiter.state)
	}()
	for i, scan := range []replayCharacterizationScan{aScan, bScan} {
		require.Equal(t, replayCursorCall{min: 5, max: high, limit: buffer, key: watchers[i].Key(), rangeEnd: watchers[i].RangeEnd()}, scan.call)
	}
	// Both actual SQL scans are gated, so C was queued before either release.
	close(aScan.release)
	close(bScan.release)
	cScan := waitReplayScan(t, entered)
	require.Equal(t, c.Key(), cScan.call.key)
	require.Equal(t, buffer, cScan.call.limit)
	waitReplayAdmission(t, b.replayAdmission, 1, 0)
	func() {
		b.replayAdmission.mu.Lock()
		defer b.replayAdmission.mu.Unlock()
		require.Equal(t, replayGranted, cWaiter.state)
		require.Nil(t, cWaiter.entry)
	}()
	require.Equal(t, int64(2), closed.Load())
	for i, scan := range []replayCharacterizationScan{aScan, bScan} {
		want := scan.call
		want.raw = buffer
		require.Equal(t, []replayCursorCall{want}, scan.storage.calls)
		require.Equal(t, 1, scan.storage.closeCount)
		w := watchers[i]
		require.Len(t, w.ch, buffer)
		require.Zero(t, w.drainGeneration.Load(), "C enters SQL before ANY A/B drain")
		require.Zero(t, w.eventsDelivered.Load())
		w.deliveryMu.Lock()
		complete := w.producerComplete
		w.deliveryMu.Unlock()
		require.Equal(t, int64(9), complete, "full capacity-bounded page proves only last storage revision minus one")
		require.Equal(t, int64(9), w.DeliveryCertificate(high))
		require.True(t, w.isReplaying())
		require.Nil(t, w.patternPoller.Load())
	}
	assertReplaySubscriptions(t, store, 3, 2, 1)
	store.notify(high, false)
	close(cScan.release)
	select {
	case <-cDone:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	waitReplayAdmission(t, b.replayAdmission, 0, 0)
	assertReplaySubscriptions(t, store, 3, 3, 0)

	// Only now start consumers. Continue gating real scans and SendMsg calls;
	// each owner must deliver all 5001 rows without gaps or duplicates.
	for _, q := range srv.watchSendShards {
		srv.wg.Go(func() {
			srv.runWatchSendShard(ctx, q)
		}) // Worker exits on cleanup cancellation.
	}
	var scans []replayCharacterizationScan
	aFinished, bFinished := false, false
	delivered := [2]int{}
	for !aFinished || !bFinished || delivered[0] < pageSize+1 || delivered[1] < pageSize+1 {
		select {
		case scan := <-entered:
			require.Positive(t, scan.call.limit)
			require.LessOrEqual(t, scan.call.limit, buffer)
			require.Equal(t, high, scan.call.max)
			scans = append(scans, scan)
			store.notify(high, false)
			close(scan.release)
		case send := <-streams[0].entered:
			require.NotEmpty(t, send.response.Events)
			require.Equal(t, pageSize+1, len(send.response.Events), "default watch must send the complete revision")
			delivered[0] += len(send.response.Events)
			close(send.release)
		case send := <-streams[1].entered:
			require.NotEmpty(t, send.response.Events)
			require.Equal(t, pageSize+1, len(send.response.Events), "default watch must send the complete revision")
			delivered[1] += len(send.response.Events)
			close(send.release)
		case <-aDone:
			aFinished, aDone = true, nil
		case <-bDone:
			bFinished, bDone = true, nil
		case <-ctx.Done():
			t.Fatal("ordered replay did not finish: ", ctx.Err())
		}
	}
	for i, w := range watchers[:2] {
		require.Eventually(t, func() bool { return w.eventsDelivered.Load() == pageSize+1 }, 5*time.Second, time.Millisecond)
		require.Equal(t, high, w.DeliveryCertificate(high))
		rev, seq := w.LastDeliveredCursor()
		require.Equal(t, high, rev)
		require.Zero(t, seq)
		streams[i].mu.Lock()
		var got []*mvccpb.Event
		for _, response := range streams[i].responses {
			got = append(got, response.Events...)
		}
		streams[i].mu.Unlock()
		require.Len(t, got, pageSize+1)
		for j, event := range got {
			want := events[i*(pageSize+1)+j]
			require.Equal(t, want.Key, event.Kv.Key, "row %d", j)
			require.Equal(t, want.Value, event.Kv.Value)
		}
	}
	for _, scan := range scans {
		require.Equal(t, 1, scan.storage.closeCount)
		require.Len(t, scan.storage.calls, 1)
		require.LessOrEqual(t, scan.storage.calls[0].raw, scan.call.limit)
	}
	waitReplayAdmission(t, b.replayAdmission, 0, 0)
	assertReplaySubscriptions(t, store, 3+len(scans), 3+len(scans), 0)
	require.Equal(t, int64(3+len(scans)), closed.Load())
	require.Equal(t, ReplayStats{}, b.ReplayStats())
	for _, w := range watchers {
		require.Empty(t, w.cancelCh)
	}
}
