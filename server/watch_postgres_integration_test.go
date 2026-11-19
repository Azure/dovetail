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
	"testing/synctest"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/backend/postgres"
	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
)

// startupBoundContext returns the context of a server whose startup, but not
// lifetime, bound limits: bound's end cancels ctx until started is called,
// which reports whether startup finished first. Only cancel ends ctx after.
func startupBoundContext(bound context.Context) (ctx context.Context, started func() bool, cancel context.CancelFunc) {
	ctx, cancel = context.WithCancel(context.WithoutCancel(bound))
	return ctx, context.AfterFunc(bound, cancel), cancel
}

func TestStartupBoundContext(t *testing.T) {
	t.Parallel()
	t.Run("blocked startup is cancelled at the deadline", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			bound, cancelBound := context.WithTimeout(t.Context(), time.Minute)
			defer cancelBound()
			ctx, started, cancel := startupBoundContext(bound)
			defer cancel()
			begin := time.Now()
			<-ctx.Done()
			require.Equal(t, time.Minute, time.Since(begin))
			require.False(t, started(), "startup did not finish first")
		})
	})
	for _, tt := range []struct {
		name string
		end  func(cancelBound context.CancelFunc)
	}{
		{name: "started server outlives the deadline", end: func(context.CancelFunc) { time.Sleep(2 * time.Minute) }},
		{name: "started server outlives teardown's cancel", end: func(cancelBound context.CancelFunc) { cancelBound() }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				bound, cancelBound := context.WithTimeout(t.Context(), time.Minute)
				defer cancelBound()
				ctx, started, cancel := startupBoundContext(bound)
				require.True(t, started())
				tt.end(cancelBound)
				synctest.Wait()
				require.Error(t, bound.Err())
				require.NoError(t, ctx.Err(), "only cancel ends a started server")
				cancel()
				require.ErrorIs(t, ctx.Err(), context.Canceled)
			})
		})
	}
	t.Run("teardown before startup ends it", func(t *testing.T) {
		t.Parallel()
		bound, cancelBound := context.WithCancel(t.Context())
		ctx, started, cancel := startupBoundContext(bound)
		defer cancel()
		cancelBound()
		<-ctx.Done()
		require.False(t, started())
	})
}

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
	// As in production, Close alone ends the server: teardown cancels ctx
	// before Close, and a server rooted in ctx would lose its revision
	// observer before the compaction acker removes its row on Close. ctx
	// bounds only the server's startup, so a stuck Open still fails in time.
	serverCtx, serverStarted, cancelServer := startupBoundContext(ctx)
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
			if store.compactionAcker != nil {
				assert.NoError(t, store.compactionAcker.Stop())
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
		cancelServer()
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
		err = srv.Open(serverCtx)
		NewBroadcasterFn = original
	} else {
		err = srv.Open(serverCtx)
	}
	startedInTime := serverStarted()
	require.NoError(t, err)
	opened = true
	require.True(t, startedInTime, "server startup outlived the fixture deadline")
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
