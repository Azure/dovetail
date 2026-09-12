// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
	"github.com/Azure/dovetail/proto/etcd/mvccpb"
)

// Preserve registration arguments and never reuse IDs while another RPC survives.
type recoveryBroadcaster struct {
	mockStreamBroadcaster
	nextID     int64
	channelCap int
	registered []*WatcherInfo
}

func (b *recoveryBroadcaster) RegisterWithFilter(rev int64, key, end []byte, prev, progress bool, filters []mvccpb.Event_EventType) int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.nextID++
	wi := NewWatcherInfo(b.nextID, rev, key, end, prev, progress, filters)
	wi.ch = make(chan watchEvent, b.channelCap)
	b.watchers[wi.watchID] = wi
	b.registered = append(b.registered, wi)
	return wi.watchID
}

type recoveryStorer struct {
	mockWatchStorer
	compacted atomic.Int64
}

func (s *recoveryStorer) CompactedRevision() int64 { return s.compacted.Load() }

type recoveryCreate struct {
	rpc int64
	key string
	rev int64
}

type recoveryStream struct {
	grpc.ServerStream
	rpc     int64
	creates chan<- recoveryCreate
}

func (s *recoveryStream) RecvMsg(msg any) error {
	if err := s.ServerStream.RecvMsg(msg); err != nil {
		return err
	}
	if req, ok := msg.(*etcdserverpb.WatchRequest); ok && req.GetCreateRequest() != nil {
		create := req.GetCreateRequest()
		select {
		case s.creates <- recoveryCreate{rpc: s.rpc, key: string(create.Key), rev: create.StartRevision}:
		case <-s.Context().Done():
			return s.Context().Err()
		}
	}
	return nil
}

// This is an in-process transport integration test, not a PostgreSQL/lab test.
// Both protobuf namespaces are loaded; run with GOLANG_PROTOBUF_REGISTRATION_CONFLICT=warn.
func TestWatchRecoveryClientV3DeliveryStall(t *testing.T) {
	t.Parallel()
	testWatchRecoveryClientV3DeliveryStall(t, false, false)
}

// Characterizes a known bug, not desired semantics: queued cursors allow
// compaction past B's client resume revision before a shared delivery stall.
func TestWatchRecoveryCharacterizationQueuedCursorExposesCompaction(t *testing.T) {
	t.Parallel()
	testWatchRecoveryClientV3DeliveryStall(t, true, false)
}

// The local active bound prevents the pre-stall over-advance characterized above.
// Artificial compaction stays fixed during the unregistered retry window: this
// test does not establish reconnect retention or event-source/index completeness.
func TestWatchRecoveryDeliveryBoundWithFixedCompaction(t *testing.T) {
	t.Parallel()
	testWatchRecoveryClientV3DeliveryStall(t, true, true)
}

func testWatchRecoveryClientV3DeliveryStall(t *testing.T, compactQueued, deliveryBound bool) {
	t.Helper()
	legacyCompacted := compactQueued && !deliveryBound
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	store := &recoveryStorer{}
	broadcaster := &recoveryBroadcaster{mockStreamBroadcaster: mockStreamBroadcaster{
		watchers: make(map[int64]*WatcherInfo),
	}, channelCap: 2}
	if compactQueued {
		broadcaster.channelCap = 3
	}
	srv := &Server{
		store: store, broadcaster: broadcaster, opts: &Options{MaxWatchBatchSize: 1},
		// The test is the sole drain worker, so queued-but-unsent events are
		// deterministic rather than dependent on HTTP/2 buffer sizes or sleeps.
		watchSendShards: []*watchSendShard{{wake: make(chan struct{}, 1)}},
	}
	creates := make(chan recoveryCreate, 16)
	type rpcResult struct {
		rpc int64
		err error
	}
	results := make(chan rpcResult, 16)
	var rpcCount atomic.Int64
	gs := grpc.NewServer(grpc.StreamInterceptor(func(service any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		rpc := rpcCount.Add(1)
		wrapped := &recoveryStream{ServerStream: stream, rpc: rpc, creates: creates}
		err := srv.errorLoggingStreamInterceptor(service, wrapped, info, handler)
		select {
		case results <- rpcResult{rpc: rpc, err: err}:
		case <-ctx.Done():
		}
		return err
	}))
	etcdserverpb.RegisterWatchServer(gs, srv)
	listener := bufconn.Listen(1024 * 1024)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_ = gs.Serve(listener) // Stop and listener.Close below release Serve.
	}()
	t.Cleanup(func() {
		cancel()
		gs.Stop()
		_ = listener.Close()
		wg.Wait()
	})
	cli, err := clientv3.New(clientv3.Config{
		Context: ctx, Endpoints: []string{"passthrough:///watch-recovery"}, DialTimeout: 5 * time.Second,
		DialOptions: []grpc.DialOption{grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return listener.DialContext(ctx)
		})},
	})
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, cli.Close()) })
	conn := cli.ActiveConnection()
	conn.Connect()
	for state := conn.GetState(); state != connectivity.Ready; state = conn.GetState() {
		require.True(t, conn.WaitForStateChange(ctx, state), "gRPC transport did not become ready")
	}

	receive := func(ch clientv3.WatchChan) clientv3.WatchResponse {
		t.Helper()
		select {
		case response, ok := <-ch:
			require.True(t, ok, "logical watch silently closed")
			require.NoError(t, response.Err())
			require.False(t, response.Canceled)
			return response
		case <-ctx.Done():
			t.Fatal("logical watch hung: ", ctx.Err())
			return clientv3.WatchResponse{}
		}
	}
	nextCreate := func() recoveryCreate {
		t.Helper()
		var create recoveryCreate
		select {
		case create = <-creates:
		case <-ctx.Done():
			t.Fatal("client did not create/resume watch: ", ctx.Err())
		}
		return create
	}
	readyWatch := func(create recoveryCreate) *activeWatch {
		t.Helper()
		var aw *activeWatch
		require.Eventually(t, func() bool {
			broadcaster.mu.RLock()
			defer broadcaster.mu.RUnlock()
			for _, wi := range broadcaster.watchers {
				if string(wi.key) == create.key && wi.startRev == create.rev {
					if snd := wi.snd.Load(); snd != nil {
						aw = snd.watch(wi.watchID)
						return aw != nil && aw.streamStarted.Load()
					}
				}
			}
			return false
		}, 5*time.Second, time.Millisecond, "watch delivery never became ready")
		return aw
	}
	queue := func(aw *activeWatch, rev int64) {
		t.Helper()
		require.True(t, aw.watcher.tryPublish(watchEvent{storageRevision: rev, event: &mvccpb.Event{Type: mvccpb.PUT, Kv: &mvccpb.KeyValue{
			Key: aw.key, Value: []byte(fmt.Sprintf("value-%d", rev)), CreateRevision: 1, ModRevision: rev, Version: rev,
		}}}), "unexpectedly full event queue")
		aw.watcher.advanceProducerComplete(rev)
		if compactQueued {
			// Model the broadcaster cursor advancing after enqueue, not client receipt.
			aw.watcher.SetLastDeliveredRevision(rev)
		}
	}
	drain := func(aw *activeWatch) {
		t.Helper()
		ok, _ := srv.deliverWatchBatch(aw.watcher)
		require.True(t, ok, "event delivery failed")
	}
	expectEvent := func(ch clientv3.WatchChan, key string, rev int64) {
		t.Helper()
		response := receive(ch)
		require.False(t, response.Created, "resume must be transparent to the original channel")
		require.Len(t, response.Events, 1)
		require.Equal(t, rev, response.Header.Revision)
		event := response.Events[0]
		require.Equal(t, clientv3.EventTypePut, event.Type)
		require.Equal(t, key, string(event.Kv.Key))
		require.Equal(t, rev, event.Kv.ModRevision)
		require.Equal(t, fmt.Sprintf("value-%d", rev), string(event.Kv.Value))
	}

	channels := make(map[string]clientv3.WatchChan)
	original := make(map[string]*activeWatch)
	var failedRPC int64
	for _, key := range []string{"key-a", "key-b"} {
		ch := cli.Watch(ctx, key, clientv3.WithRev(1), clientv3.WithCreatedNotify())
		require.True(t, receive(ch).Created)
		create := nextCreate()
		aw := readyWatch(create)
		require.Equal(t, key, create.key)
		require.Equal(t, int64(1), create.rev)
		if failedRPC == 0 {
			failedRPC = create.rpc
		} else {
			require.Equal(t, failedRPC, create.rpc, "logical watches must share one physical RPC")
		}
		channels[key], original[key] = ch, aw
	}
	require.Same(t, original["key-a"].session, original["key-b"].session)

	// A separate Watcher uses a different RPC on the same client connection.
	survivor := clientv3.NewWatcher(cli)
	t.Cleanup(func() { assert.NoError(t, survivor.Close()) })
	survivorCh := survivor.Watch(ctx, "survivor", clientv3.WithRev(1), clientv3.WithCreatedNotify())
	require.True(t, receive(survivorCh).Created)
	survivorCreate := nextCreate()
	surviving := readyWatch(survivorCreate)
	require.NotEqual(t, failedRPC, survivorCreate.rpc)
	survivorRev := int64(1)
	if compactQueued {
		survivorRev = 4 // Do not let the separate RPC pin MinActiveRevision at 1.
	}
	queue(surviving, survivorRev)
	drain(surviving)
	expectEvent(survivorCh, "survivor", survivorRev)

	// Different last-received revisions catch accidental stream-wide cursors.
	for _, key := range []string{"key-a", "key-b"} {
		queue(original[key], 1)
		drain(original[key])
		expectEvent(channels[key], key, 1)
	}
	queue(original["key-a"], 2)
	drain(original["key-a"])
	expectEvent(channels["key-a"], "key-a", 2)
	queue(original["key-a"], 3)
	queue(original["key-a"], 4)
	queue(original["key-b"], 2)

	health := NewBroadcaster(&mockSafeRevStorer{safeRev: 5}).(*DefaultBroadcaster)
	currentRevision := int64(4)
	if compactQueued {
		currentRevision = 5
		queue(original["key-a"], 5)
		queue(original["key-b"], 3)
		queue(original["key-b"], 4)
		for _, aw := range []*activeWatch{original["key-a"], original["key-b"], surviving} {
			health.watchers.Store(aw.id, aw.watcher)
		}
		require.Len(t, original["key-b"].watcher.ch, 3)
		require.Equal(t, int64(5), original["key-a"].watcher.LastDeliveredRevision())
		require.Equal(t, int64(4), original["key-b"].watcher.LastDeliveredRevision())
		minRev := health.MinActiveRevision()
		require.Equal(t, int64(4), minRev)
		guard := &Store{}
		guard.SetMinActiveRevisionFn(health.MinActiveRevision)
		want := int64(3)
		if deliveryBound {
			guard.SetMinActiveCompactionBoundFn(health.MinActiveCompactionBound)
			want = 1 // B received 1; queued revision 2 remains outstanding.
			require.Equal(t, int64(1), original["key-b"].watcher.DeliveryCertificate(5))
		}
		candidate := guard.capAutoCompactionRevision(5)
		require.Equal(t, want, candidate)
		store.compacted.Store(candidate) // Compaction precedes the stall/reconnect.
		// Never advance this artificial compaction again, including while the
		// failed watches are unregistered and clientv3 is retrying the RPC.
	}

	stalled := original["key-a"].watcher
	require.Len(t, stalled.ch, cap(stalled.ch))
	stalled.deliveryMu.Lock()
	atomic.StoreInt64(&stalled.channelFullSince, time.Now().Add(-2*stuckWatcherThreshold).UnixNano())
	stalled.deliveryMu.Unlock()
	health.handleWatcherChannelFull(ctx, stalled.watchID, stalled, currentRevision)
	require.Equal(t, int64(1), health.WatchDeliveryStats().DeliveryStalls)
	select {
	case result := <-results:
		require.Equal(t, failedRPC, result.rpc)
		require.Equal(t, codes.Unavailable, status.Code(result.err))
		require.Equal(t, ErrWatchDeliveryStalled.Error(), status.Convert(result.err).Message())
	case <-ctx.Done():
		t.Fatal("stalled RPC did not terminate")
	}

	resumed := make(map[string]*activeWatch)
	seen := make(map[string]bool)
	var resumedRPC int64
	for range 2 {
		create := nextCreate()
		require.Contains(t, original, create.key)
		require.False(t, seen[create.key])
		seen[create.key] = true
		require.Equal(t, map[string]int64{"key-a": 3, "key-b": 2}[create.key], create.rev)
		require.NotEqual(t, failedRPC, create.rpc)
		require.NotEqual(t, survivorCreate.rpc, create.rpc)
		if resumedRPC == 0 {
			resumedRPC = create.rpc
		}
		require.Equal(t, resumedRPC, create.rpc)
		if !legacyCompacted || create.key == "key-a" {
			resumed[create.key] = readyWatch(create)
		}
	}
	if legacyCompacted {
		select {
		case response, ok := <-channels["key-b"]:
			require.True(t, ok, "B must report compaction before closing")
			require.True(t, response.Canceled)
			require.ErrorIs(t, response.Err(), rpctypes.ErrCompacted)
			require.Equal(t, int64(3), response.CompactRevision)
			require.Empty(t, response.Events)
		case <-ctx.Done():
			t.Fatal("B did not report compaction")
		}
		select {
		case _, ok := <-channels["key-b"]:
			require.False(t, ok, "B must close after its terminal compaction response")
		case <-ctx.Done():
			t.Fatal("compacted B channel did not close")
		}
		// Rejected B never starts delivery. Inspect its retained registration and
		// final cleanup instead of waiting for readiness or a stream goroutine.
		var rejected *WatcherInfo
		require.Eventually(t, func() bool {
			broadcaster.mu.RLock()
			defer broadcaster.mu.RUnlock()
			for _, wi := range broadcaster.registered {
				if string(wi.key) == "key-b" && wi.startRev == 2 {
					rejected = wi
					return broadcaster.unregistered[wi.watchID] == 1
				}
			}
			return false
		}, time.Second, time.Millisecond)
		require.ErrorIs(t, rejected.ctx.Err(), context.Canceled)
		require.Nil(t, rejected.snd.Load())
		require.Nil(t, resumed["key-a"].session.sender.watch(rejected.watchID))
		require.Eventually(t, func() bool {
			store.mu.Lock()
			defer store.mu.Unlock()
			return len(store.exactUnregistered) == 3
		}, time.Second, time.Millisecond, "rejected B must also release its watch pattern")
	}

	waitDone := func(done <-chan struct{}) {
		t.Helper()
		select {
		case <-done:
		case <-ctx.Done():
			t.Fatal("watch lifecycle did not shut down")
		}
	}
	for _, aw := range original {
		waitDone(aw.cancelDone)
		waitDone(aw.streamDone)
		require.True(t, aw.finalized.Load())
		require.Nil(t, aw.session.sender.watch(aw.id))
		require.Nil(t, aw.watcher.snd.Load())
		require.ErrorIs(t, aw.watcher.ctx.Err(), context.Canceled)
		broadcaster.mu.RLock()
		count := broadcaster.unregistered[aw.id]
		broadcaster.mu.RUnlock()
		require.Equal(t, 1, count)
	}
	waitDone(original["key-a"].session.sender.done)
	waitDone(original["key-a"].session.recvDone)
	store.mu.Lock()
	unregistered := append([]string(nil), store.exactUnregistered...)
	store.mu.Unlock()
	wantUnregistered := []string{"key-a", "key-b"}
	if legacyCompacted {
		wantUnregistered = append(wantUnregistered, "key-b")
	}
	require.ElementsMatch(t, wantUnregistered, unregistered)

	// Replay includes every queued-but-unsent event, followed by new live events.
	// Exactly one event per revision deliberately excludes fragmented revisions.
	lastRev := int64(5)
	if compactQueued {
		lastRev = 6 // A queued through 5; also verify a new event after replay.
	}
	for _, key := range []string{"key-a", "key-b"} {
		if legacyCompacted && key == "key-b" {
			continue
		}
		for rev := resumed[key].watcher.startRev; rev <= lastRev; rev++ {
			queue(resumed[key], rev)
			drain(resumed[key])
			expectEvent(channels[key], key, rev)
		}
	}
	if deliveryBound {
		require.Equal(t, int64(1), store.CompactedRevision(), "artificial compaction remained fixed throughout retry/replay")
	}
	queue(surviving, survivorRev+1)
	drain(surviving)
	expectEvent(survivorCh, "survivor", survivorRev+1)
	require.False(t, surviving.finalized.Load())
	require.NoError(t, surviving.session.ctx.Err())
	require.Equal(t, int64(3), rpcCount.Load(), "surviving RPC must not reconnect")
	require.Equal(t, int64(2), srv.activeWatchStreams.Load())
	require.Equal(t, watchStreamFailureStats{DeliveryStalls: 1}, srv.watchStreamFailureStats())

	require.NoError(t, survivor.Close())
	require.NoError(t, cli.Watcher.Close())
	for _, aw := range []*activeWatch{resumed["key-a"], resumed["key-b"], surviving} {
		if aw == nil {
			continue // Compacted B did not start delivery.
		}
		waitDone(aw.cancelDone)
		waitDone(aw.streamDone)
		waitDone(aw.session.sender.done)
		waitDone(aw.session.recvDone)
	}
	require.Eventually(t, func() bool { return srv.activeWatchStreams.Load() == 0 }, time.Second, time.Millisecond)
	broadcaster.mu.RLock()
	assert.Empty(t, broadcaster.watchers)
	assert.Len(t, broadcaster.unregistered, 5)
	for _, count := range broadcaster.unregistered {
		assert.Equal(t, 1, count)
	}
	broadcaster.mu.RUnlock()
}
