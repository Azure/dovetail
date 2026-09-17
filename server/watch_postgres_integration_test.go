// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"fmt"
	"net"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/backend/postgres"
	"github.com/Azure/dovetail/pkg/etcderrors"
	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
)

type postgresWatchGateEntry struct {
	ctx      context.Context
	revision int64
	started  time.Time
}

type postgresWatchGate struct {
	t          *testing.T
	ctx        context.Context
	key        string
	armed      atomic.Bool
	expired    atomic.Bool
	releasedAt atomic.Int64
	entered    chan postgresWatchGateEntry
	release    chan struct{}
	once       sync.Once
	wg         sync.WaitGroup
}

func (g *postgresWatchGate) unblock() {
	g.once.Do(func() {
		g.releasedAt.Store(time.Now().UnixNano())
		close(g.release)
	})
}

type postgresWatchStream struct {
	grpc.ServerStream
	gate    *postgresWatchGate
	creates *atomic.Int64
}

func (s *postgresWatchStream) RecvMsg(msg any) error {
	if err := s.ServerStream.RecvMsg(msg); err != nil {
		return err
	}
	if request, ok := msg.(*etcdserverpb.WatchRequest); ok && request.GetCreateRequest() != nil {
		s.creates.Add(1)
	}
	return nil
}

func (s *postgresWatchStream) SendMsg(msg any) error {
	// Inspect a private copy, never Marshal through the production codec: doing
	// so would consume multiBufferWatchMessage's single-use buffer ownership.
	var response *etcdserverpb.WatchResponse
	var wire []byte
	switch m := msg.(type) {
	case *etcdserverpb.WatchResponse:
		response = m
	case *preEncodedMessage:
		wire = append(wire, m.data...)
	case *multiBufferWatchMessage:
		m.mu.Lock()
		wire = append(wire, m.prefix...)
		for _, frame := range m.frames {
			wire = append(wire, frame...)
		}
		m.mu.Unlock()
	default:
		return fmt.Errorf("unexpected watch send type %T", msg)
	}
	if response == nil {
		response = &etcdserverpb.WatchResponse{}
		if err := proto.Unmarshal(wire, response); err != nil {
			return fmt.Errorf("inspect watch response: %w", err)
		}
	}
	for _, event := range response.Events {
		if event.Kv == nil || string(event.Kv.Key) != s.gate.key || !s.gate.armed.CompareAndSwap(true, false) {
			continue
		}
		g := s.gate
		started := time.Now()
		budget, cancel := context.WithDeadline(g.ctx, started.Add(3*time.Second))
		// Independent of the assertion goroutine; release or expiry joins this
		// worker during cleanup, even when a require assertion calls Goexit.
		g.wg.Go(func() {
			defer cancel()
			select {
			case <-budget.Done():
			case <-g.release:
			}
			g.unblock()
			if g.releasedAt.Load() >= started.Add(3*time.Second).UnixNano() {
				g.expired.Store(true)
				g.t.Errorf("injected SendMsg gate exceeded its single 3s evidence budget")
			}
		})
		g.entered <- postgresWatchGateEntry{ctx: budget, revision: event.Kv.ModRevision, started: started}
		select {
		case <-g.release:
		case <-s.Context().Done():
			return s.Context().Err()
		}
		break
	}
	return s.ServerStream.SendMsg(msg)
}

type postgresWatchFixtureOptions struct {
	replayConcurrency, pageSize, bufferSize int
	compactionGap                           int64
	newBroadcaster                          func(Storer) Broadcaster
}

type postgresWatchFixture struct {
	ctx                              context.Context
	gate                             *postgresWatchGate
	observer                         *pgx.Conn
	srv                              *Server
	cli                              *clientv3.Client
	store                            *Store
	broadcaster                      *DefaultBroadcaster
	watches                          map[string]*activeWatch
	rpcCount, createCount, rpcErrors *atomic.Int64
}

// newPostgresWatchFixture uses only a fresh parent-owned database. Keep opt-out
// ahead of all environment parsing, connection attempts and global overrides.
func newPostgresWatchFixture(t *testing.T, options postgresWatchFixtureOptions) *postgresWatchFixture {
	t.Helper()
	if testing.Short() {
		t.Skip("real PostgreSQL watch integration is disabled in short mode")
	}
	if os.Getenv("DOVETAIL_WATCH_PG_INTEGRATION") != "1" {
		t.Skip("set DOVETAIL_WATCH_PG_INTEGRATION=1 for the parent-owned PostgreSQL test")
	}
	if options.replayConcurrency == 0 {
		options.replayConcurrency = 2
	}
	if options.pageSize == 0 {
		options.pageSize = 2
	}
	if options.bufferSize == 0 {
		options.bufferSize = 2
	}
	if options.compactionGap == 0 {
		options.compactionGap = 8
	}
	// Not parallel: NewServer.Open also writes process-global gRPC tracing state.
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	gate := &postgresWatchGate{t: t, ctx: ctx, key: "watch-pg-a", entered: make(chan postgresWatchGateEntry, 1), release: make(chan struct{})}
	var observer *pgx.Conn
	var be *postgres.Backend
	var srv *Server
	var cli *clientv3.Client
	var gs *grpc.Server
	var listener net.Listener
	var serveWG, rpcWG sync.WaitGroup
	watches := make(map[string]*activeWatch)
	opened := false
	// Install before constructing/opening anything. Server.Close and Store.Close
	// assume initialized fields, so failed Open uses guarded component teardown.
	t.Cleanup(func() {
		gate.unblock()
		// Retain lifecycle handles before Watch's supervisor removes membership.
		joining := make(map[*activeWatch]struct{})
		for _, aw := range watches {
			joining[aw] = struct{}{}
		}
		if srv != nil {
			if b, ok := srv.broadcaster.(*DefaultBroadcaster); ok {
				b.watchers.Range(func(_, value any) bool {
					w := value.(*WatcherInfo)
					if sender := w.snd.Load(); sender != nil {
						if aw := sender.watch(w.watchID); aw != nil {
							joining[aw] = struct{}{}
						}
					}
					return true
				})
			}
		}
		cancel()
		if cli != nil {
			assert.NoError(t, cli.Close())
		}
		if gs != nil {
			gs.Stop()
		}
		if listener != nil {
			_ = listener.Close()
		}
		serveWG.Wait()
		rpcWG.Wait()
		for aw := range joining {
			<-aw.cancelDone
			<-aw.streamDone
			<-aw.session.sender.done
			<-aw.session.recvDone
		}
		gate.wg.Wait()
		if opened {
			assert.NoError(t, srv.Close())
		} else if srv != nil {
			if srv.cancelFn != nil {
				srv.cancelFn()
			}
			if srv.server != nil {
				srv.server.Stop()
			}
			if srv.commandQueue != nil {
				srv.commandQueue.Close()
			}
			if srv.leaseBatcher != nil {
				srv.leaseBatcher.Close()
			}
			if srv.httpServer != nil {
				_ = srv.httpServer.Close()
			}
			if srv.mux != nil {
				srv.mux.Close()
			}
			if b, ok := srv.broadcaster.(*DefaultBroadcaster); ok && b.cancelFn != nil {
				b.Close()
			}
			store := srv.store.(*Store)
			store.closed.Store(true)
			if srv.leaderElection != nil {
				assert.NoError(t, srv.leaderElection.Stop())
			}
			srv.stopLeaseExpirationWorker()
			if srv.revisionService != nil {
				srv.revisionService.Stop()
			}
			if srv.leaderForwarder != nil {
				srv.leaderForwarder.Stop()
			}
			store.stopCompactionWorker()
			if store.watchRegistry != nil {
				assert.NoError(t, store.watchRegistry.Stop())
			}
			if store.revisionClient != nil {
				assert.NoError(t, store.revisionClient.Close())
			}
			if seq := store.revisionSequencer; seq != nil && seq.cancelFn != nil {
				assert.NoError(t, seq.Stop())
			}
			if store.cancelFn != nil {
				store.cancelFn()
			}
			if store.sequenceManager != nil {
				assert.NoError(t, store.sequenceManager.Close())
			}
			if be != nil {
				assert.NoError(t, be.Close())
			}
			store.wg.Wait()
			srv.wg.Wait()
		} else if be != nil {
			assert.NoError(t, be.Close())
		}
		if observer != nil {
			closeCtx, closeCancel := context.WithTimeout(context.Background(), time.Second)
			defer closeCancel()
			assert.NoError(t, observer.Close(closeCtx))
		}
		assert.False(t, gate.expired.Load(), "gate must be explicitly released before its deadline")
	})

	for _, entry := range os.Environ() {
		name, value, _ := strings.Cut(entry, "=")
		require.False(t, strings.HasPrefix(name, "PG") && value != "", "unset inherited %s; use only the explicit DSN", name)
	}
	dsn := os.Getenv("DOVETAIL_WATCH_PG_DSN")
	require.NotEmpty(t, dsn, "explicit opt-in requires DOVETAIL_WATCH_PG_DSN")
	database := os.Getenv("DOVETAIL_WATCH_PG_EXPECTED_DATABASE")
	require.Regexp(t, regexp.MustCompile(`^dovetail_watch_pg_[a-zA-Z0-9_]+$`), database)
	require.LessOrEqual(t, len(database), 63, "database name must not be truncated by PostgreSQL")
	port, err := strconv.ParseUint(os.Getenv("DOVETAIL_WATCH_PG_EXPECTED_PORT"), 10, 16)
	require.NoError(t, err)
	require.Positive(t, port)
	// Reject service files, hostaddr, routing and search_path/options BEFORE pgx
	// can read a service file. Only a single explicit endpoint is accepted.
	cfg, err := pgx.ParseConfigWithOptions(dsn, pgx.ParseConfigOptions{
		ConnStringAllowedKeys: []string{"host", "port", "database", "user", "password", "sslmode", "connect_timeout"}})
	if err != nil {
		t.Fatal("invalid or disallowed PostgreSQL DSN (redacted)")
	}
	require.Equal(t, "127.0.0.1", cfg.Host)
	require.Equal(t, uint16(port), cfg.Port)
	require.Equal(t, database, cfg.Database)
	require.Empty(t, cfg.Fallbacks, "no alternate hosts or TLS fallback")
	require.Empty(t, cfg.RuntimeParams, "no inherited routing or search-path overrides")
	require.Greater(t, cfg.ConnectTimeout, time.Duration(0), "DSN must set connect_timeout")
	require.LessOrEqual(t, cfg.ConnectTimeout, 5*time.Second)
	observer, err = pgx.ConnectConfig(ctx, cfg)
	require.NoError(t, err, "explicit opt-in DB connection failed")
	remote, ok := observer.PgConn().Conn().RemoteAddr().(*net.TCPAddr)
	require.True(t, ok)
	require.Equal(t, "127.0.0.1", remote.IP.String())
	require.Equal(t, int(port), remote.Port)
	var actualDB, schema string
	var schemas []string
	var relations int
	require.NoError(t, observer.QueryRow(ctx, `SELECT current_database(), current_schema(), current_schemas(false),
		(SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'public')`).Scan(
		&actualDB, &schema, &schemas, &relations))
	require.Equal(t, database, actualDB)
	require.Equal(t, "public", schema)
	require.Equal(t, []string{"public"}, schemas)
	require.Zero(t, relations, "parent must provide a fresh empty database for each run")
	t.Logf("parent-owned PostgreSQL endpoint=127.0.0.1:%d database=%s; public initially empty", port, database)

	// NewBackend allocates these pools independently: 6+4+2+2=14, plus observer.
	be, err = postgres.NewBackend(dsn, postgres.PoolConfig{
		WriteMaxConns: 6, WriteMinConns: 1, ReadMaxConns: 4, ReadMinConns: 1,
		WatchPoolMaxConns: 2, WatchPoolMinConns: 1, LeasePoolMaxConns: 2, LeasePoolMinConns: 1,
		AcquireTimeout: time.Second,
	})
	require.NoError(t, err)
	manager, err := postgres.NewRevisionCoordinator(ctx, be.GetControlPool(), backend.RevisionExecutionLimits{MaxStatements: 21, StatementTimeout: 30 * time.Second, IdleTimeout: 30 * time.Second})
	require.NoError(t, err)
	_, err = manager.BootstrapRevisionFencing(ctx, true)
	require.NoError(t, err)
	require.NoError(t, be.RefreshRevisionFencingConnections(true))
	le := NewLeaderElectionConfig()
	le.GRPCAddress = "127.0.0.1:0"
	srv, err = NewServer(&Options{
		Port: "0", Backend: be, LeaderElection: le,
		WriteExecutors: 1, WriteBatchSize: 1, WriteMaxInflightBatches: 1,
		WatcherEventBufferSize: options.bufferSize, MaxWatchBatchSize: 1, WatchIndexScanLimit: options.pageSize,
		WatchSendWorkers: 4, MaxReplayConcurrency: options.replayConcurrency, WatchPoolMaxConns: 2,
		WatcherPollInterval: 20 * time.Millisecond, WatermarkSyncInterval: 20 * time.Millisecond,
		NotifyMode: "poll", NotifyPollLeaderInterval: 20 * time.Millisecond,
		NotifyPollWatermarkInterval: 20 * time.Millisecond, NotifyPollPatternInterval: 20 * time.Millisecond,
		NotifyPollAckInterval: 20 * time.Millisecond, NotifyPollCompactionInterval: 20 * time.Millisecond,
		CompactionInterval: 50 * time.Millisecond, CompactionGap: options.compactionGap, CompactionBatchSize: 32,
		CompactionWorkMem: "4MB", CompactionStatementTimeout: time.Second, CompactionLockTimeout: 250 * time.Millisecond,
		AdminEnabled: false, PGHealthEnabled: false, PGHostMetricsEnabled: false,
		PGMaintenance: PGMaintenanceConfig{Enabled: false},
	})
	require.NoError(t, err)
	if options.newBroadcaster != nil {
		original := NewBroadcasterFn
		t.Cleanup(func() { NewBroadcasterFn = original })
		NewBroadcasterFn = options.newBroadcaster
		err = srv.Open(ctx)
		NewBroadcasterFn = original
	} else {
		err = srv.Open(ctx)
	}
	require.NoError(t, err)
	opened = true
	require.True(t, srv.IsLeader(), "normal election must start automatic compaction")
	store := srv.store.(*Store)
	broadcaster := srv.broadcaster.(*DefaultBroadcaster)

	var rpcCount, createCount, rpcErrors atomic.Int64
	gs = grpc.NewServer(
		grpc.ForceServerCodecV2(&passthroughCodecV2{}),
		grpc.ChainUnaryInterceptor(srv.errorLoggingUnaryInterceptor, srv.rangeRequestTimeoutUnaryInterceptor,
			srv.leaderForwardUnaryInterceptor, srv.rangeEncodingUnaryInterceptor),
		grpc.ChainStreamInterceptor(srv.errorLoggingStreamInterceptor,
			func(service any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
				rpcWG.Add(1)
				defer rpcWG.Done()
				rpcCount.Add(1)
				err := handler(service, &postgresWatchStream{
					ServerStream: stream, gate: gate, creates: &createCount,
				})
				if err != nil && ctx.Err() == nil {
					rpcErrors.Add(1)
				}
				return err
			}),
	)
	// SAME Server instance as Open, not a mock/store-only harness. Open's normal
	// wildcard ephemeral listener is unused; test traffic is loopback TCP only.
	etcdserverpb.RegisterKVServer(gs, srv)
	etcdserverpb.RegisterWatchServer(gs, srv)
	listener, err = net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	// gs.Stop and listener.Close release Serve; cleanup joins it before srv.Close.
	serveWG.Go(func() {
		if err := gs.Serve(listener); err != nil && ctx.Err() == nil {
			t.Errorf("extra gRPC endpoint: %v", err)
		}
	})
	cli, err = clientv3.New(clientv3.Config{Context: ctx, Endpoints: []string{listener.Addr().String()}, DialTimeout: 5 * time.Second})
	require.NoError(t, err)
	return &postgresWatchFixture{
		ctx: ctx, gate: gate, observer: observer, srv: srv, cli: cli,
		store: store, broadcaster: broadcaster, watches: watches,
		rpcCount: &rpcCount, createCount: &createCount, rpcErrors: &rpcErrors,
	}
}

// TestWatchPostgresIntegrationSendBackpressure exercises local active-watch
// retention under injected SendMsg backpressure, NOT HTTP/2 flow control or a
// reconnect guarantee. Index/source completeness is assumed by pre-registering
// both exact patterns before any writes, then verified for every written event.
// Checks cover denormalized index coverage and source retention, not index-to-
// source event-ID integrity: production builds index entries before commit IDs.
//
// The parent must create and record a fresh, uniquely named database on its owned
// PostgreSQL for EACH run. This test initializes the normal application schema,
// but NEVER creates/drops a database, starts Docker, or uses an implicit DSN.
// Required environment (all inherited PG* variables must be unset):
//
//	DOVETAIL_WATCH_PG_INTEGRATION=1
//	DOVETAIL_WATCH_PG_DSN='postgres://USER:PASSWORD@127.0.0.1:PORT/dovetail_watch_pg_UNIQUE?sslmode=disable&connect_timeout=2'
//	DOVETAIL_WATCH_PG_EXPECTED_PORT=PORT
//	DOVETAIL_WATCH_PG_EXPECTED_DATABASE=dovetail_watch_pg_UNIQUE
//	GOLANG_PROTOBUF_REGISTRATION_CONFLICT=warn
//
// Short mode and opt-out skip before config parsing or connecting. Explicit
// opt-in with bad configuration, an unavailable DB, or nonempty public fails.
func TestWatchPostgresIntegrationSendBackpressure(t *testing.T) {
	f := newPostgresWatchFixture(t, postgresWatchFixtureOptions{})
	ctx, gate, observer, srv, cli := f.ctx, f.gate, f.observer, f.srv, f.cli
	store, broadcaster, watches := f.store, f.broadcaster, f.watches
	rpcCount, createCount, rpcErrors := f.rpcCount, f.createCount, f.rpcErrors

	wait := func(budget context.Context, what string, condition func() bool) {
		t.Helper()
		ticker := time.NewTicker(5 * time.Millisecond)
		defer ticker.Stop()
		for {
			require.NoError(t, budget.Err(), what)
			if condition() {
				return
			}
			select {
			case <-budget.Done():
				t.Fatal(what, ": ", budget.Err())
			case <-ticker.C:
			}
		}
	}
	type writtenEvent struct {
		key, value string
		revision   int64
		eventID    int64
	}
	keys := []string{gate.key, "watch-pg-b"}
	expected := make(map[string][]writtenEvent)
	var all []writtenEvent
	record := func(budget context.Context, event writtenEvent) writtenEvent {
		t.Helper()
		require.NoError(t, budget.Err())
		var indexes int
		require.NoError(t, observer.QueryRow(budget, `SELECT e.event_id,
			(SELECT count(*) FROM kv_watch_index w WHERE w.pattern_type=0
			 AND w.pattern_key=$1 AND w.event_key=$1 AND w.revision=$2)
			FROM kv_events e WHERE e.key=$1 AND e.revision=$2`, []byte(event.key), event.revision).Scan(&event.eventID, &indexes))
		require.Positive(t, event.eventID)
		require.Equal(t, 1, indexes, "real pre-registered exact index must cover every write")
		// Count by identity alone before checking metadata, so malformed payloads
		// cannot masquerade as absent rows in either coverage or deletion checks.
		var value []byte
		var eventType int
		var createRevision, modRevision, version int64
		require.NoError(t, observer.QueryRow(budget, `SELECT event_value, event_type, create_revision, mod_revision, version
			FROM kv_watch_index WHERE pattern_type=0 AND pattern_key=$1 AND event_key=$1 AND revision=$2`,
			[]byte(event.key), event.revision).Scan(&value, &eventType, &createRevision, &modRevision, &version))
		wantCreate, wantVersion := event.revision, int64(1)
		for _, previous := range all {
			if previous.key == event.key {
				wantCreate = min(wantCreate, previous.revision)
				wantVersion++
			}
		}
		require.Equal(t, event.value, string(value))
		require.Equal(t, int(clientv3.EventTypePut), eventType)
		require.Equal(t, wantCreate, createRevision)
		require.Equal(t, event.revision, modRevision)
		require.Equal(t, wantVersion, version)
		if len(all) > 0 {
			require.Greater(t, event.revision, all[len(all)-1].revision)
		}
		all = append(all, event)
		expected[event.key] = append(expected[event.key], event)
		return event
	}
	put := func(budget context.Context, key, value string) writtenEvent {
		t.Helper()
		require.NoError(t, budget.Err())
		response, err := cli.Put(budget, key, value)
		require.NoError(t, err)
		return record(budget, writtenEvent{key: key, value: value, revision: response.Header.Revision})
	}
	for _, key := range keys {
		version, err := store.RegisterExactWatch([]byte(key))
		require.NoError(t, err)
		require.Positive(t, version, "real pattern registration must succeed before seeding")
	}
	for i := range 3 {
		for _, key := range keys {
			put(ctx, key, fmt.Sprintf("seed-%d", i))
		}
	}
	first := all[0]
	require.Less(t, all[len(all)-1].revision-first.revision, int64(8), "all six historical writes must fit within compaction gap")
	var initialMarker int64
	require.NoError(t, observer.QueryRow(ctx, `SELECT compacted_revision FROM kv_compaction WHERE id=1`).Scan(&initialMarker))
	require.Less(t, initialMarker, first.revision)

	receive := func(ch clientv3.WatchChan) clientv3.WatchResponse {
		t.Helper()
		select {
		case response, ok := <-ch:
			require.True(t, ok, "logical watch closed")
			require.NoError(t, response.Err())
			require.False(t, response.Canceled)
			return response
		case <-ctx.Done():
			t.Fatal("watch receive: ", ctx.Err())
			return clientv3.WatchResponse{}
		}
	}
	channels := make(map[string]clientv3.WatchChan)
	for _, key := range keys {
		// cli.Watcher is shared by both logical watches, hence one physical RPC.
		ch := cli.Watch(ctx, key, clientv3.WithRev(first.revision), clientv3.WithCreatedNotify())
		created := receive(ch)
		require.True(t, created.Created)
		require.Empty(t, created.Events)
		channels[key] = ch
		wait(ctx, "historical watch must finish replay and join its live poller", func() bool {
			var aw *activeWatch
			broadcaster.watchers.Range(func(_, value any) bool {
				wi := value.(*WatcherInfo)
				if string(wi.key) == key && wi.startRev == first.revision && !wi.isReplaying() && wi.patternPoller.Load() != nil {
					if sender := wi.snd.Load(); sender != nil {
						aw = sender.watch(wi.watchID)
					}
				}
				return true
			})
			if aw == nil || !aw.streamStarted.Load() {
				return false
			}
			watches[key] = aw
			return true
		})
	}
	require.Equal(t, int64(1), rpcCount.Load())
	require.Equal(t, int64(2), createCount.Load())
	require.Same(t, watches[keys[0]].session, watches[keys[1]].session)
	expect := func(key string, events []writtenEvent) {
		t.Helper()
		for _, want := range events {
			response := receive(channels[key])
			require.False(t, response.Created, "watch replacement is not allowed")
			require.Len(t, response.Events, 1)
			event := response.Events[0]
			require.Equal(t, clientv3.EventTypePut, event.Type)
			require.Equal(t, want.key, string(event.Kv.Key))
			require.Equal(t, want.value, string(event.Kv.Value))
			require.Equal(t, want.revision, event.Kv.ModRevision)
			require.Equal(t, want.revision, response.Header.Revision)
		}
	}
	for _, key := range keys {
		expect(key, expected[key])
		expected[key] = nil
	}
	wait(ctx, "seed delivery completion", func() bool {
		for _, aw := range watches {
			aw.watcher.deliveryMu.Lock()
			pending := len(aw.watcher.outstanding)
			aw.watcher.deliveryMu.Unlock()
			if pending != 0 {
				return false
			}
		}
		return true
	})

	gate.armed.Store(true)
	// The triggering Put can enter SendMsg before its unary response arrives.
	// Bound it from issuance too; all subsequent SQL/writes use entry.ctx only.
	triggerCtx, triggerCancel := context.WithTimeout(ctx, 3*time.Second)
	trigger, err := cli.Put(triggerCtx, gate.key, "p")
	triggerCancel()
	require.NoError(t, err)
	var entry postgresWatchGateEntry
	select {
	case entry = <-gate.entered:
	case <-ctx.Done():
		t.Fatal("live A event did not enter SendMsg gate: ", ctx.Err())
	}
	require.Equal(t, trigger.Header.Revision, entry.revision)
	p := record(entry.ctx, writtenEvent{key: gate.key, value: "p", revision: entry.revision})
	for i := range 24 {
		put(entry.ctx, keys[i%2], fmt.Sprintf("burst-%02d", i))
	}
	wait(entry.ctx, "both actual watcher channels full with outstanding gated revision", func() bool {
		for _, key := range keys {
			w := watches[key].watcher
			w.deliveryMu.Lock()
			full := cap(w.ch) == 2 && len(w.ch) == cap(w.ch) && w.channelFullSince.Load() != 0
			if key == p.key {
				pending := w.outstanding[p.revision]
				full = full && pending != nil && pending.count > 0 && w.deliveryCertificateLocked(store.SafeRevision()) < p.revision
			}
			w.deliveryMu.Unlock()
			if !full {
				return false
			}
		}
		stats := broadcaster.WatchDeliveryStats()
		return stats.ChannelFullEpisodes >= 2 && stats.CurrentBlocked == 2
	})
	require.Greater(t, store.Revision()-store.compactionGap, p.revision, "uncapped automatic candidate must pass p")
	var marker int64
	var oldIndex, oldEvent, pIndex, pEvent, pLatest bool
	probe := func(budget context.Context) {
		t.Helper()
		require.NoError(t, observer.QueryRow(budget, `SELECT
			(SELECT compacted_revision FROM kv_compaction WHERE id=1),
			EXISTS(SELECT 1 FROM kv_watch_index WHERE pattern_type=0 AND pattern_key=$5 AND event_key=$5 AND revision=$1),
			EXISTS(SELECT 1 FROM kv_events WHERE revision=$1 AND event_id=$2),
			EXISTS(SELECT 1 FROM kv_watch_index WHERE pattern_type=0 AND pattern_key=$6 AND event_key=$6 AND revision=$3),
			EXISTS(SELECT 1 FROM kv_events WHERE revision=$3 AND event_id=$4),
			EXISTS(SELECT 1 FROM kv_latest WHERE event_id=$4 OR prev_event_id=$4)`,
			first.revision, first.eventID, p.revision, p.eventID, []byte(first.key), []byte(p.key)).Scan(&marker, &oldIndex, &oldEvent, &pIndex, &pEvent, &pLatest))
	}
	wait(entry.ctx, "automatic SQL compaction must delete old seed while retaining p", func() bool {
		probe(entry.ctx)
		require.Less(t, marker, p.revision, "persisted marker crossed an outstanding delivery")
		require.True(t, pIndex, "p index deleted during blocked send")
		require.True(t, pEvent, "p event deleted during blocked send")
		return marker > initialMarker && marker > first.revision && !oldIndex && !oldEvent && !pLatest
	})
	// Evidence is captured BEFORE explicit release, never after timer recovery.
	require.NoError(t, entry.ctx.Err())
	require.False(t, gate.expired.Load())
	select {
	case <-gate.release:
		t.Fatal("gate released before compaction evidence was established")
	default:
	}
	t.Logf("gated evidence: p=(revision=%d,event_id=%d), old=(revision=%d,event_id=%d), SQL marker=%d, candidate=%d, elapsed=%s",
		p.revision, p.eventID, first.revision, first.eventID, marker, store.Revision()-store.compactionGap, time.Since(entry.started))
	gate.unblock()
	gate.wg.Wait()
	require.False(t, gate.expired.Load())
	require.Less(t, time.Since(entry.started), sendTimeout)
	for _, key := range keys {
		expect(key, expected[key])
		expected[key] = nil
	}
	for _, key := range keys {
		put(ctx, key, "sentinel")
		expect(key, expected[key])
	}
	wait(ctx, "automatic marker must pass p and delete its SQL rows while both watches remain registered", func() bool {
		for _, aw := range watches {
			value, exists := broadcaster.watchers.Load(aw.id)
			require.True(t, exists)
			require.Same(t, aw.watcher, value)
			require.False(t, aw.finalized.Load())
			require.NoError(t, aw.session.ctx.Err())
		}
		probe(ctx)
		return marker > p.revision && !pIndex && !pEvent && !pLatest
	})
	wait(ctx, "all recorded writes must finish delivery without outstanding events", func() bool {
		for key, aw := range watches {
			var want int64
			for _, event := range all {
				if event.key == key {
					want++
				}
			}
			w := aw.watcher
			w.deliveryMu.Lock()
			pending := len(w.outstanding)
			queued := len(w.ch)
			w.deliveryMu.Unlock()
			delivered := w.eventsDelivered.Load()
			require.LessOrEqual(t, delivered, want, "duplicate delivery")
			if pending != 0 || queued != 0 || delivered != want {
				return false
			}
		}
		return true
	})
	require.Equal(t, int64(1), rpcCount.Load(), "physical RPC must not be replaced")
	require.Equal(t, int64(2), createCount.Load(), "logical watches must not be recreated")
	require.Zero(t, rpcErrors.Load())
	require.Equal(t, int64(1), srv.activeWatchStreams.Load())
	require.Equal(t, watchStreamFailureStats{}, srv.watchStreamFailureStats())
	require.Equal(t, ReplayStats{}, broadcaster.ReplayStats())
	require.Zero(t, broadcaster.WatchDeliveryStats().DeliveryStalls)
	for _, aw := range watches {
		require.Zero(t, aw.watcher.deliveryErrors.Load())
		require.Zero(t, aw.watcher.eventsDropped.Load())
	}
	for _, ch := range channels {
		select {
		case extra := <-ch:
			t.Fatalf("unexpected response after sentinel: %+v", extra)
		default:
		}
	}
	t.Logf("post-release SQL marker=%d passed p=%d and removed its index/event; %d writes verified on one Watch RPC", marker, p.revision, len(all))
}

func TestWatchPostgresIntegrationLiveCompactionBoundary(t *testing.T) {
	f := newPostgresWatchFixture(t, postgresWatchFixtureOptions{pageSize: 8, bufferSize: 8, compactionGap: 1 << 40})
	ctx, b := f.ctx, f.broadcaster
	const key = "watch-pg-live-boundary"
	// No watch exists yet, so taking every slot after Open cannot race a live
	// poll. Keep the real poll loop before its guard until Compact has persisted M.
	held := cap(b.pollSem)
	require.Positive(t, held)
	for range held {
		select {
		case b.pollSem <- struct{}{}:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	var releaseOnce sync.Once
	release := func() {
		releaseOnce.Do(func() {
			for range held {
				<-b.pollSem
			}
		})
	}
	t.Cleanup(release) // Runs before fixture shutdown, including fatal paths.
	version, registrationErr := f.store.RegisterExactWatch([]byte(key))
	require.NoError(t, registrationErr)
	require.Positive(t, version)
	seed, err := f.cli.Put(ctx, key, "seed")
	require.NoError(t, err)
	require.Eventually(t, func() bool { return f.store.SafeRevision() >= seed.Header.Revision }, 5*time.Second, time.Millisecond)
	ch := f.cli.Watch(ctx, key, clientv3.WithCreatedNotify())
	receive := func() clientv3.WatchResponse {
		t.Helper()
		select {
		case response, ok := <-ch:
			require.True(t, ok, "logical watch closed")
			require.NoError(t, response.Err())
			require.False(t, response.Canceled)
			return response
		case <-ctx.Done():
			t.Fatal("watch receive: ", ctx.Err())
			return clientv3.WatchResponse{}
		}
	}
	created := receive()
	require.True(t, created.Created)
	require.Empty(t, created.Events)
	var aw *activeWatch
	require.Eventually(t, func() bool {
		b.watchers.Range(func(_, value any) bool {
			w := value.(*WatcherInfo)
			if string(w.key) == key {
				if sender := w.snd.Load(); sender != nil {
					aw = sender.watch(w.watchID)
				}
			}
			return true
		})
		return aw != nil && aw.streamStarted.Load()
	}, 5*time.Second, time.Millisecond)
	f.watches[key] = aw
	w := aw.watcher
	r, seq := w.LastDeliveredCursor()
	require.Equal(t, seed.Header.Revision, r)
	require.Zero(t, seq)
	require.Equal(t, r+1, w.startRev)
	require.False(t, w.isReplaying())
	p := w.patternPoller.Load()
	require.NotNil(t, p)
	require.True(t, p.hasWatcher(w))
	marker := r + 1
	_, err = f.srv.Compact(ctx, &etcdserverpb.CompactionRequest{Revision: marker})
	require.ErrorIs(t, err, etcderrors.ErrGRPCFutureRev)
	boundary, err := f.cli.Put(ctx, key, "retained-boundary")
	require.NoError(t, err)
	require.Equal(t, marker, boundary.Header.Revision, "real writes must establish adjacent revisions, not a synthetic cursor")
	require.Eventually(t, func() bool { return f.store.SafeRevision() >= marker }, 5*time.Second, time.Millisecond)
	_, err = f.cli.Compact(ctx, marker)
	require.NoError(t, err)
	var persisted int64
	var sourceRows, indexRows int
	var value []byte
	require.NoError(t, f.observer.QueryRow(ctx, `SELECT
		(SELECT compacted_revision FROM kv_compaction WHERE id=1),
		(SELECT count(*) FROM kv_events WHERE key=$1 AND revision=$2),
		(SELECT count(*) FROM kv_watch_index WHERE pattern_type=0 AND pattern_key=$1 AND event_key=$1 AND revision=$2),
		(SELECT event_value FROM kv_watch_index WHERE pattern_type=0 AND pattern_key=$1 AND event_key=$1 AND revision=$2)`,
		[]byte(key), marker).Scan(&persisted, &sourceRows, &indexRows, &value))
	require.Equal(t, marker, persisted)
	require.Equal(t, marker, f.store.CompactedRevision())
	require.Equal(t, 1, sourceRows)
	require.Equal(t, 1, indexRows)
	require.Equal(t, "retained-boundary", string(value))
	r, seq = w.LastDeliveredCursor()
	require.Equal(t, marker-1, r)
	require.Zero(t, seq)
	require.Empty(t, w.ch)
	require.Empty(t, w.cancelCh)
	release()
	for i, want := range []string{"retained-boundary", "continuation"} {
		if i == 1 {
			next, err := f.cli.Put(ctx, key, want)
			require.NoError(t, err)
			require.Equal(t, marker+1, next.Header.Revision)
		}
		response := receive()
		require.False(t, response.Created)
		require.Len(t, response.Events, 1)
		event := response.Events[0]
		require.Equal(t, clientv3.EventTypePut, event.Type)
		require.Equal(t, key, string(event.Kv.Key))
		require.Equal(t, want, string(event.Kv.Value))
		require.Equal(t, marker+int64(i), event.Kv.ModRevision)
		require.Equal(t, event.Kv.ModRevision, response.Header.Revision)
		require.Eventually(t, func() bool { return w.DeliveryCertificate(f.store.SafeRevision()) >= event.Kv.ModRevision }, 5*time.Second, time.Millisecond)
		require.Same(t, w, b.Get(aw.id))
		require.False(t, aw.finalized.Load())
		require.True(t, p.hasWatcher(w))
		require.NoError(t, w.ctx.Err())
		require.Empty(t, w.cancelCh)
	}
	require.Equal(t, int64(1), f.rpcCount.Load())
	require.Equal(t, int64(1), f.createCount.Load())
	require.Zero(t, f.rpcErrors.Load())
	require.Equal(t, ReplayStats{}, b.ReplayStats())
	require.Equal(t, watchStreamFailureStats{}, f.srv.watchStreamFailureStats())
	select {
	case extra := <-ch:
		t.Fatalf("unexpected response after continuation: %+v", extra)
	default:
	}
}
