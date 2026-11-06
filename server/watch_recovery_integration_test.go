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

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
	"github.com/Azure/dovetail/proto/etcd/mvccpb"
)

// recoverySource supplies complete, immutable history and its corresponding
// exact-key index. Raising safe exposes another prefix of that history. Each
// snapshot has private scan state; the real broadcaster owns replay and polling.
type recoverySource struct {
	mockWatchStorer
	safe   atomic.Int64
	marker Store
	events []*backend.Event
}

func (s *recoverySource) Revision() int64          { return s.safe.Load() }
func (s *recoverySource) SafeRevision() int64      { return s.safe.Load() }
func (s *recoverySource) CompactedRevision() int64 { return s.marker.CompactedRevision() }
func (s *recoverySource) Snapshot(context.Context) (*Snapshot, error) {
	return NewSnapshot(&replayCursorSnapshot{&replayLegacySnapshot{events: s.events}}), nil
}
func (s *recoverySource) WatchSnapshot(context.Context) (*Snapshot, error) {
	return NewSnapshot(&mockBackendSnapshot{scanWatchIndexFn: func(ctx context.Context, typ backend.WatchPatternType, key []byte, low, high, after int64, limit int) (backend.WatchIndexIterator, error) {
		var entries []backend.WatchIndexEntry
		for _, event := range s.events {
			if string(event.Key) != string(key) || event.Revision < low || event.Revision > high || (event.Revision == low && event.EventID <= after) {
				continue
			}
			entries = append(entries, backend.WatchIndexEntry{
				Revision: event.Revision, Sequence: event.EventID, EventID: event.EventID,
				EventKey: event.Key, EventType: event.EventType, EventValue: event.Value,
				CreateRevision: event.CreateRevision, ModRevision: event.ModRevision, Version: event.Version,
			})
			if len(entries) == limit {
				break
			}
		}
		return newMockWatchIndexIterator(entries), ctx.Err()
	}}), nil
}

// Only the marker transaction is modeled, not PostgreSQL deletion or durability.
type recoveryMarkerBackend struct {
	backend.Backend
	committed atomic.Int64
	commits   atomic.Int64
}

type recoveryMarkerTxn struct {
	backend.Txn
	owner   *recoveryMarkerBackend
	pending int64
}

func (b *recoveryMarkerBackend) Begin(context.Context) (backend.Txn, error) {
	return &recoveryMarkerTxn{owner: b}, nil
}
func (tx *recoveryMarkerTxn) GetCompactedRevision(context.Context) (int64, error) {
	return tx.owner.committed.Load(), nil
}
func (tx *recoveryMarkerTxn) SetCompactedRevision(_ context.Context, rev int64) error {
	tx.pending = rev
	return nil
}
func (tx *recoveryMarkerTxn) Commit(context.Context) error {
	tx.owner.committed.Store(tx.pending)
	tx.owner.commits.Add(1)
	return nil
}
func (tx *recoveryMarkerTxn) Rollback() error { return nil }

type recoveryGatedCreate struct {
	recoveryCreate
	release chan struct{}
}

type recoveryGatedStream struct {
	grpc.ServerStream
	rpc       int64
	gateAfter *atomic.Int64
	creates   chan<- recoveryGatedCreate
}

func (s *recoveryGatedStream) RecvMsg(msg any) error {
	if err := s.ServerStream.RecvMsg(msg); err != nil {
		return err
	}
	if req, ok := msg.(*etcdserverpb.WatchRequest); ok && req.GetCreateRequest() != nil {
		cr := req.GetCreateRequest()
		captured := recoveryGatedCreate{recoveryCreate: recoveryCreate{s.rpc, string(cr.Key), cr.StartRevision}}
		if s.rpc > s.gateAfter.Load() {
			captured.release = make(chan struct{})
		}
		select {
		case s.creates <- captured:
		case <-s.Context().Done():
			return s.Context().Err()
		}
		if captured.release != nil {
			// Capture before watchSession receives the create, hence before either
			// registration or the handler's compaction check. Stop releases this gate.
			select {
			case <-captured.release:
			case <-s.Context().Done():
				return s.Context().Err()
			}
		}
	}
	return nil
}

type recoveryRPCResult struct {
	rpc int64
	err error
}

type realWatchRecovery struct {
	t         *testing.T
	ctx       context.Context
	source    *recoverySource
	b         *DefaultBroadcaster
	srv       *Server
	cli       *clientv3.Client
	creates   chan recoveryGatedCreate
	results   chan recoveryRPCResult
	rpcs      atomic.Int64
	gateAfter atomic.Int64
	watches   []*activeWatch // Test-thread owned; joined after transport shutdown.
}

func newRealWatchRecovery(t *testing.T, safe int64, events []*backend.Event) *realWatchRecovery {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	h := &realWatchRecovery{t: t, ctx: ctx, source: &recoverySource{events: events},
		creates: make(chan recoveryGatedCreate, 32), results: make(chan recoveryRPCResult, 32)}
	h.source.safe.Store(safe)
	h.gateAfter.Store(1 << 62)
	h.b = NewBroadcaster(h.source).(*DefaultBroadcaster)
	h.b.watcherEventBufSize = 2
	// Only start the real registration/replay/poller lifecycle. The test owns
	// draining, and explicitly invokes health/progress rather than wall-clock jobs.
	h.b.ctx, h.b.cancelFn = context.WithCancel(ctx)
	h.srv = &Server{store: h.source, broadcaster: h.b, opts: &Options{MaxWatchBatchSize: 1, WatchIndexPolling: true},
		watchSendShards: []*watchSendShard{{wake: make(chan struct{}, 1)}}}
	h.source.marker.SetMinActiveCompactionBoundFn(h.b.MinActiveCompactionBound)
	gs := grpc.NewServer(grpc.WaitForHandlers(true), grpc.StreamInterceptor(func(service any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		rpc := h.rpcs.Add(1)
		wrapped := &recoveryGatedStream{ServerStream: stream, rpc: rpc, gateAfter: &h.gateAfter, creates: h.creates}
		err := h.srv.errorLoggingStreamInterceptor(service, wrapped, info, handler)
		select {
		case h.results <- recoveryRPCResult{rpc, err}:
		case <-ctx.Done():
		}
		return err
	}))
	etcdserverpb.RegisterWatchServer(gs, h.srv)
	listener := bufconn.Listen(1024 * 1024)
	var wg sync.WaitGroup
	// Installed before Serve or any fatal assertion. Stop releases real transport
	// pumps and gated RecvMsg; broadcaster.Close joins replay/poller workers.
	t.Cleanup(func() {
		cancel()
		gs.Stop()
		_ = listener.Close()
		wg.Wait()
		h.b.Close()
		for _, aw := range h.watches {
			for _, done := range []<-chan struct{}{aw.cancelDone, aw.streamDone, aw.session.sender.done, aw.session.recvDone} {
				select {
				case <-done:
				case <-time.After(5 * time.Second):
					t.Error("watch worker did not exit after transport shutdown")
				}
			}
		}
	})
	wg.Go(func() {
		_ = gs.Serve(listener) // Cleanup Stop/Close is the shutdown path.
	})
	cli, err := clientv3.New(clientv3.Config{
		Context: ctx, Endpoints: []string{"passthrough:///real-watch-recovery"}, DialTimeout: 5 * time.Second,
		DialOptions: []grpc.DialOption{grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return listener.DialContext(ctx)
		})},
	})
	require.NoError(t, err)
	h.cli = cli
	t.Cleanup(func() { assert.NoError(t, cli.Close()) })
	conn := cli.ActiveConnection()
	conn.Connect()
	for state := conn.GetState(); state != connectivity.Ready; state = conn.GetState() {
		require.True(t, conn.WaitForStateChange(ctx, state), "transport did not become ready")
	}
	return h
}

func (h *realWatchRecovery) receive(ch clientv3.WatchChan) clientv3.WatchResponse {
	h.t.Helper()
	select {
	case response, ok := <-ch:
		require.True(h.t, ok, "watch closed before its expected response")
		return response
	case <-h.ctx.Done():
		h.t.Fatal("watch response timed out: ", h.ctx.Err())
		return clientv3.WatchResponse{}
	}
}

func (h *realWatchRecovery) nextCreate() recoveryGatedCreate {
	h.t.Helper()
	select {
	case create := <-h.creates:
		return create
	case <-h.ctx.Done():
		h.t.Fatal("watch create timed out: ", h.ctx.Err())
		return recoveryGatedCreate{}
	}
}

func (h *realWatchRecovery) ready(key string) *activeWatch {
	h.t.Helper()
	var aw *activeWatch
	require.Eventually(h.t, func() bool {
		h.b.watchers.Range(func(_, value any) bool {
			wi := value.(*WatcherInfo)
			if string(wi.key) == key {
				if snd := wi.snd.Load(); snd != nil {
					aw = snd.watch(wi.watchID)
				}
			}
			return true
		})
		return aw != nil && aw.streamStarted.Load()
	}, 5*time.Second, time.Millisecond, "watch never became ready: %s", key)
	h.watches = append(h.watches, aw)
	return aw
}

func (h *realWatchRecovery) event(ch clientv3.WatchChan, aw *activeWatch, rev int64) {
	h.t.Helper()
	var response clientv3.WatchResponse
	for {
		if len(aw.watcher.ch) > 0 || len(aw.watcher.pendingEvents) > 0 {
			ok, _ := h.srv.deliverWatchBatch(aw.watcher)
			require.True(h.t, ok)
		}
		select {
		case got, open := <-ch:
			require.True(h.t, open, "watch closed before the expected event")
			response = got
			goto delivered
		case <-aw.watcher.eventReady():
			// The producer finished the revision after the first bounded turn.
		case <-h.ctx.Done():
			h.t.Fatal("watch response timed out: ", h.ctx.Err())
		}
	}
delivered:
	require.NoError(h.t, response.Err())
	require.False(h.t, response.Created)
	require.Len(h.t, response.Events, 1)
	require.Equal(h.t, clientv3.EventTypePut, response.Events[0].Type)
	require.Equal(h.t, rev, response.Events[0].Kv.ModRevision)
	require.Equal(h.t, string(aw.key), string(response.Events[0].Kv.Key))
	require.Equal(h.t, fmt.Sprintf("value-%d", rev), string(response.Events[0].Kv.Value))
}

func (h *realWatchRecovery) ended(rpc int64, watches ...*activeWatch) {
	h.t.Helper()
	select {
	case result := <-h.results:
		require.Equal(h.t, rpc, result.rpc)
		require.Equal(h.t, codes.Unavailable, status.Code(result.err))
	case <-h.ctx.Done():
		h.t.Fatal("failed RPC did not return")
	}
	for _, aw := range watches {
		for _, done := range []<-chan struct{}{aw.cancelDone, aw.streamDone, aw.session.sender.done, aw.session.recvDone} {
			select {
			case <-done:
			case <-h.ctx.Done():
				h.t.Fatal("failed RPC workers did not exit")
			}
		}
		require.Nil(h.t, h.b.Get(aw.id), "old registration still pins the real compaction bound")
		require.True(h.t, aw.finalized.Load())
	}
}

func TestWatchRecoveryClientV3ResumeRevisions(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name                  string
		start, header, resume int64
		response              string
		repeat                bool
	}{
		{name: "zero Created positive resumes H not H plus one", header: 10, resume: 10},
		{name: "positive start survives higher Created", start: 5, header: 10, resume: 5},
		{name: "event uses last ModRevision not header", header: 10, resume: 13, response: "event"},
		{name: "progress uses header plus one", header: 10, resume: 21, response: "progress"},
		{name: "zero Created zero retries zero"},
		{name: "retry Created does not reset positive nextRev", header: 10, resume: 13, response: "event", repeat: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			h := newRealWatchRecovery(t, tt.header, nil)
			ch := h.cli.Watch(h.ctx, "resume", clientv3.WithRev(tt.start), clientv3.WithCreatedNotify())
			created := h.receive(ch)
			require.NoError(t, created.Err())
			require.True(t, created.Created)
			require.Equal(t, tt.header, created.Header.Revision)
			first := h.nextCreate()
			require.Equal(t, tt.start, first.rev)
			aw := h.ready("resume")
			resolved := tt.start
			if resolved == 0 {
				resolved = tt.header + 1
			}
			require.Equal(t, resolved, aw.watcher.startRev, "real zero-start resolution")
			if tt.start > 0 {
				require.Eventually(t, func() bool { return aw.watcher.patternPoller.Load() != nil }, 5*time.Second, time.Millisecond,
					"positive start must exhaust the real empty historical fixture")
			}
			switch tt.response {
			case "event":
				// Deliberately legal wire shape with header > last event revision.
				// The actual sender/transport/client are used, not a cursor simulation.
				require.NoError(t, h.srv.sendEventBatch(aw.session.sender, aw.id, 30,
					[]*mvccpb.Event{{Type: mvccpb.PUT, Kv: &mvccpb.KeyValue{Key: aw.key, ModRevision: 12}}}, nil, nil))
				response := h.receive(ch)
				require.NoError(t, response.Err())
				require.Equal(t, int64(30), response.Header.Revision)
				require.Len(t, response.Events, 1)
				require.Equal(t, int64(12), response.Events[0].Kv.ModRevision)
			case "progress":
				h.source.safe.Store(20)
				require.Eventually(t, func() bool { return aw.watcher.DeliveryCertificate(20) == 20 }, 5*time.Second, time.Millisecond)
				sent, err := h.srv.sendWatchProgress(aw.session.sender, aw, nil, 20)
				require.NoError(t, err)
				require.True(t, sent)
				response := h.receive(ch)
				require.True(t, response.IsProgressNotify())
				require.Equal(t, int64(20), response.Header.Revision)
			}
			rounds := 1
			if tt.repeat {
				rounds = 2
			}
			rpc := first.rpc
			for round := range rounds {
				h.gateAfter.Store(rpc)
				// Only fail after the application received the response under test.
				aw.session.sender.fail(status.Error(codes.Unavailable, "test retry"), watchStreamFailureSendError)
				h.ended(rpc, aw)
				retry := h.nextCreate()
				require.Equal(t, "resume", retry.key)
				require.Equal(t, tt.resume, retry.rev, "actual incoming clientv3 retry request")
				require.NotEqual(t, rpc, retry.rpc)
				require.NotNil(t, retry.release)
				if round+1 == rounds {
					break // Cleanup cancels the still-gated retry, including fatal paths.
				}
				h.source.safe.Store(40)
				h.gateAfter.Store(1 << 62)
				close(retry.release)
				aw = h.ready("resume")
				require.Equal(t, int64(40), aw.watcher.createdRevision)
				// clientv3 hides retry Created. A second logical watch's observed
				// Created is a barrier: it is sent only after clientv3 processes
				// the preceding retry Created. No event/progress overwrites nextRev.
				barrierCtx, cancel := context.WithCancel(h.ctx)
				barrier := h.cli.Watch(barrierCtx, "barrier", clientv3.WithCreatedNotify())
				require.True(t, h.receive(barrier).Created)
				barrierCreate := h.nextCreate()
				require.Equal(t, retry.rpc, barrierCreate.rpc)
				barrierWatch := h.ready("barrier")
				cancel()
				require.Eventually(t, func() bool { return h.b.Get(barrierWatch.id) == nil }, 5*time.Second, time.Millisecond)
				rpc = retry.rpc
			}
		})
	}
}

// Characterizes current reconnect retention, not a client-ACK guarantee: the
// application receipt gates establish clientv3's resume state only. No automatic
// compaction timer, physical event deletion, or PostgreSQL durability is modeled.
func TestWatchRecoveryClientV3UnregisteredCompactionWindow(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name   string
		marker int64 // zero selects the fresh production automatic-compaction cap
	}{
		{name: "fixed marker below resume", marker: 1},
		{name: "fixed marker equal to resume", marker: 2},
		{name: "advance while failed registrations are absent"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			var events []*backend.Event
			for _, item := range []struct {
				key string
				rev int64
			}{{"b", 1}, {"b", 2}, {"b", 3}, {"a", 8}, {"survivor", 8}, {"a", 9}, {"b", 9}, {"survivor", 9}} {
				events = append(events, &backend.Event{Key: []byte(item.key), Revision: item.rev, ModRevision: item.rev,
					EventID: int64(len(events) + 1), EventType: backend.EventTypePut, CreateRevision: 1,
					Version: item.rev, Value: []byte(fmt.Sprintf("value-%d", item.rev))})
			}
			h := newRealWatchRecovery(t, 1, events)
			persist := &recoveryMarkerBackend{}
			h.source.marker.backend = persist
			channels := make(map[string]clientv3.WatchChan)
			original := make(map[string]*activeWatch)
			var failedRPC int64
			for _, key := range []string{"a", "b"} {
				ch := h.cli.Watch(h.ctx, key, clientv3.WithRev(1), clientv3.WithCreatedNotify())
				require.True(t, h.receive(ch).Created)
				create := h.nextCreate()
				require.Equal(t, key, create.key)
				if failedRPC != 0 {
					require.Equal(t, failedRPC, create.rpc)
				}
				failedRPC = create.rpc
				channels[key], original[key] = ch, h.ready(key)
			}
			require.Same(t, original["a"].session, original["b"].session)
			survivor := clientv3.NewWatcher(h.cli)
			t.Cleanup(func() { assert.NoError(t, survivor.Close()) })
			survivorCh := survivor.Watch(h.ctx, "survivor", clientv3.WithRev(1), clientv3.WithCreatedNotify())
			require.True(t, h.receive(survivorCh).Created)
			survivorCreate := h.nextCreate()
			require.NotEqual(t, failedRPC, survivorCreate.rpc)
			s := h.ready("survivor")
			h.event(channels["b"], original["b"], 1)
			// Wait for real replay exhaustion/handoff before exposing live rows.
			for _, aw := range []*activeWatch{original["a"], original["b"], s} {
				require.Eventually(t, func() bool { return aw.watcher.patternPoller.Load() != nil }, 5*time.Second, time.Millisecond)
			}
			h.source.safe.Store(8)
			h.b.Notify()
			h.event(channels["a"], original["a"], 8)
			h.event(survivorCh, s, 8)
			b := original["b"].watcher
			require.Eventually(t, func() bool { return len(b.ch) == cap(b.ch) }, 5*time.Second, time.Millisecond)
			require.Eventually(t, func() bool { return s.watcher.DeliveryCertificate(8) == 8 }, 5*time.Second, time.Millisecond)
			require.Equal(t, 3, h.b.watcherCount())
			for _, aw := range []*activeWatch{original["a"], original["b"], s} {
				require.Same(t, aw.watcher, h.b.Get(aw.id))
			}
			require.Equal(t, int64(1), b.DeliveryCertificate(8), "B's undelivered revision 2 pins the bound, not its enqueue cursor")
			before, active := h.b.MinActiveCompactionBound()
			require.True(t, active)
			require.Equal(t, int64(1), before)
			require.Equal(t, int64(1), h.source.marker.capAutoCompactionRevision(8))
			h.gateAfter.Store(h.rpcs.Load())
			// Filling the queue alone does not record a blocked episode. Establish
			// it through production health accounting before aging its timestamp.
			h.b.handleWatcherChannelFull(h.ctx, b.watchID, b, 8)
			since := b.channelFullSince.Load()
			require.NotZero(t, since)
			require.Equal(t, WatchDeliveryStats{ChannelFullEpisodes: 1, CurrentBlocked: 1}, h.b.WatchDeliveryStats())
			// Age only the existing episode, then use the terminal stall claim and
			// session cleanup. No manual counters, unregister, or copied registry.
			b.deliveryMu.Lock()
			b.channelFullSince.Store(since - int64(2*stuckWatcherThreshold))
			b.deliveryMu.Unlock()
			h.b.handleWatcherChannelFull(h.ctx, b.watchID, b, 8)
			h.ended(failedRPC, original["a"], original["b"])
			require.Equal(t, WatchDeliveryStats{ChannelFullEpisodes: 1, DeliveryStalls: 1}, h.b.WatchDeliveryStats(),
				"cleanup must return CurrentBlocked to zero, not decrement an unrecorded episode")
			firstRetry := h.nextCreate()
			require.NotNil(t, firstRetry.release)
			require.Equal(t, 1, h.b.watcherCount(), "retry is gated before registration")
			require.Same(t, s.watcher, h.b.Get(s.id))
			require.NoError(t, s.session.ctx.Err())
			bound, present := h.b.MinActiveCompactionBound()
			require.True(t, present, "the server registry never becomes empty: S survives")
			require.Equal(t, int64(8), bound)
			freshCap := h.source.marker.capAutoCompactionRevision(8)
			require.Equal(t, int64(8), freshCap)
			marker := tt.marker
			if marker == 0 {
				marker = freshCap
			}
			require.NoError(t, h.source.marker.SetCompactedRevision(h.ctx, marker))
			require.Equal(t, marker, persist.committed.Load())
			require.Equal(t, int64(1), persist.commits.Load())
			require.Equal(t, marker, h.source.CompactedRevision())
			resumed := make(map[string]*activeWatch)
			seen := make(map[string]int64)
			for i := range 2 {
				create := firstRetry
				if i != 0 {
					// clientv3 serializes creates: the next is sent only after
					// processing the preceding Created. Every create is gated.
					create = h.nextCreate()
				}
				require.Contains(t, original, create.key)
				require.NotContains(t, seen, create.key)
				require.Equal(t, map[string]int64{"a": 9, "b": 2}[create.key], create.rev)
				require.NotEqual(t, failedRPC, create.rpc)
				require.NotEqual(t, survivorCreate.rpc, create.rpc)
				require.Equal(t, firstRetry.rpc, create.rpc, "both retry creates share one RPC")
				seen[create.key] = create.rev
				if create.key == "b" && tt.marker == 0 {
					require.Greater(t, marker, create.rev)
				} else {
					require.LessOrEqual(t, marker, create.rev)
				}
				require.NotNil(t, create.release)
				close(create.release)
				if create.key == "b" && tt.marker == 0 {
					response := h.receive(channels["b"])
					require.True(t, response.Canceled)
					require.ErrorIs(t, response.Err(), rpctypes.ErrCompacted)
					require.Equal(t, marker, response.CompactRevision)
					require.Empty(t, response.Events)
					select {
					case _, ok := <-channels["b"]:
						require.False(t, ok, "compaction must terminate B")
					case <-h.ctx.Done():
						t.Fatal("compacted channel did not close")
					}
				} else {
					resumed[create.key] = h.ready(create.key)
				}
			}
			if tt.marker != 0 {
				// Equality is exercised through historical replay, not the distinct
				// live-cursor compaction boundary. Both outstanding events arrive.
				h.event(channels["b"], resumed["b"], 2)
				h.event(channels["b"], resumed["b"], 3)
				require.Eventually(t, func() bool { return resumed["b"].watcher.patternPoller.Load() != nil }, 5*time.Second, time.Millisecond)
				require.GreaterOrEqual(t, resumed["b"].watcher.LastDeliveredRevision(), marker)
			}
			// B's compaction rejection is watch-local; A remains on the retry RPC.
			require.Equal(t, int64(3), h.rpcs.Load(), "S must never reconnect")
			h.source.safe.Store(9)
			h.b.Notify()
			h.event(channels["a"], resumed["a"], 9)
			if tt.marker != 0 {
				h.event(channels["b"], resumed["b"], 9)
			}
			h.event(survivorCh, s, 9)
			require.Equal(t, int64(3), h.rpcs.Load(), "continued delivery uses the original survivor RPC")
			require.Same(t, s.watcher, h.b.Get(s.id))
			require.False(t, s.finalized.Load())
			require.NoError(t, s.session.ctx.Err())
			require.Equal(t, watchStreamFailureStats{DeliveryStalls: 1}, h.srv.watchStreamFailureStats())
			require.Equal(t, marker, h.source.CompactedRevision())
		})
	}
}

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
	broadcaster := &recoveryBroadcaster{
		watchers: make(map[int64]*WatcherInfo), channelCap: 2}
	if compactQueued {
		broadcaster.channelCap = 3
	}
	srv := &Server{
		store: store, broadcaster: broadcaster, opts: &Options{MaxWatchBatchSize: 1, WatchIndexPolling: true},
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
	wg.Go(func() {
		_ = gs.Serve(listener) // Stop and listener.Close below release Serve.
	})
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
	stalled.channelFullSince.Store(time.Now().Add(-2 * stuckWatcherThreshold).UnixNano())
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
