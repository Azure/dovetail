// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/backend/postgres"
	"github.com/Azure/dovetail/pkg/etcderrors"
	"github.com/Azure/dovetail/pkg/snapshot"
	pb "github.com/Azure/dovetail/proto"
	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
	"github.com/Azure/dovetail/proto/etcd/mvccpb"
)

// Uses a unique disposable database and ephemeral listener ports. It never
// starts/stops shared compose stacks or uses the main integration-test fixture.
func TestRevisionRuntimeProduction(t *testing.T) {
	t.Run("Transactions", func(t *testing.T) {
		for _, group := range []string{"Basic", "NestedDeletes", "CrossCommand"} {
			t.Run(group, func(t *testing.T) { testRevisionRuntimeProduction(t, group) })
		}
	})
	for _, group := range []string{"InitialRevision", "ReadFreshness", "Compaction", "FollowerWatch", "ShutdownDrain", "Recovery", "Offline", "RangeOrdering", "CASStress", "SharedCompactionGuard", "SelectionBackoff", "PassBudget", "Revisit", "MapStress", "StaleMap", "MapBackoff", "IdleReuse", "FailedDelete", "FatalDelete", "MapBudget", "MaplessBatch", "SlowMap", "Resurrect", "ResurrectNatural", "ResurrectProbed"} {
		t.Run(group, func(t *testing.T) {
			if group == "Recovery" {
				for _, child := range []string{"TakeoverAndUnknown", "VisibilityAndRelinquish"} {
					t.Run(child, func(t *testing.T) { testRevisionRuntimeProduction(t, child) })
				}
				return
			}
			testRevisionRuntimeProduction(t, group)
		})
	}
}

func testRevisionRuntimeProduction(t *testing.T, group string) {
	if testing.Short() {
		t.Skip("requires disposable PostgreSQL")
	}
	dsn := os.Getenv("DOVETAIL_REVISION_TEST_DSN")
	if dsn == "" {
		t.Skip("set DOVETAIL_REVISION_TEST_DSN")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	admin, err := pgx.Connect(ctx, dsn)
	require.NoError(t, err)
	defer admin.Close(context.Background())
	name := "runtime_" + uuid.NewString()
	var citus bool
	require.NoError(t, admin.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_extension WHERE extname='citus')`).Scan(&citus))
	_, err = admin.Exec(ctx, "CREATE DATABASE "+pgx.Identifier{name}.Sanitize())
	require.NoError(t, err)
	defer func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanupCancel()
		_, err := admin.Exec(cleanupCtx, "DROP DATABASE "+pgx.Identifier{name}.Sanitize())
		require.NoError(t, err)
	}()
	databaseDSN := dsn + " database=" + name
	if len(dsn) >= 8 && (dsn[:8] == "postgres") {
		parsed, err := url.Parse(dsn)
		require.NoError(t, err)
		parsed.Path = "/" + name
		databaseDSN = parsed.String()
	}
	if citus {
		owned, err := pgx.Connect(ctx, databaseDSN)
		require.NoError(t, err)
		_, err = owned.Exec(ctx, `CREATE EXTENSION citus`)
		closeErr := owned.Close(ctx)
		require.NoError(t, err)
		require.NoError(t, closeErr)
	}
	var clients []*grpc.ClientConn
	var servers []*Server
	var backends []*postgres.Backend
	defer func() {
		var cleanupErr error
		for i := len(clients) - 1; i >= 0; i-- {
			cleanupErr = errors.Join(cleanupErr, clients[i].Close())
		}
		cleanupErr = errors.Join(cleanupErr, closeRuntimeFixtureServers(servers))
		for i := len(backends) - 1; i >= 0; i-- {
			cleanupErr = errors.Join(cleanupErr, backends[i].Close())
		}
		if cleanupErr != nil {
			t.Errorf("runtime fixture cleanup: %v", cleanupErr)
		}
	}()
	newBackend := func() *postgres.Backend {
		be, err := postgres.NewBackend(databaseDSN, postgres.PoolConfig{WriteMaxConns: 6, ReadMaxConns: 6, LeasePoolMaxConns: 2})
		require.NoError(t, err)
		backends = append(backends, be)
		return be
	}
	be := newBackend()
	if citus {
		require.Equal(t, postgres.PGFlavorCitus, be.Features(ctx).Flavor)
	}
	manager, err := postgres.NewRevisionCoordinator(ctx, be.GetControlPool(), backend.RevisionExecutionLimits{MaxStatements: 21, StatementTimeout: 30 * time.Second, IdleTimeout: 30 * time.Second})
	require.NoError(t, err)
	state, err := manager.LoadRevisionState(ctx)
	require.NoError(t, err)
	require.False(t, state.Active, "backend constructor must not initialize fencing")
	uninitialized, err := NewServer(&Options{Backend: newBackend(), ListenAddress: "127.0.0.1:0", NotifyMode: "poll", LeaderElection: &LeaderElectionConfig{GRPCAddress: "127.0.0.1:0"}})
	require.NoError(t, err)
	servers = append(servers, uninitialized)
	require.ErrorIs(t, uninitialized.Open(ctx), backend.ErrRevisionFencingInactive)
	_, err = manager.BootstrapRevisionFencing(ctx, true)
	require.NoError(t, err)
	require.NoError(t, be.RefreshRevisionFencingConnections(true))
	started := 0
	activationControl := &fixtureActivationControl{}
	start := func(be *postgres.Backend) (*Server, etcdserverpb.KVClient) {
		var observationInterval time.Duration
		if group == "ReadFreshness" && started > 0 {
			observationInterval = time.Hour
		}
		var responseLimit int64
		var rangeInflight int
		var encodedBudget int64
		if group == "InitialRevision" {
			responseLimit, rangeInflight, encodedBudget = 4096, 1, 4096
		}
		s, err := NewServer(&Options{Backend: be, ListenAddress: "127.0.0.1:0", NotifyMode: "poll", CompactionInterval: -1,
			MaxRangeResponseBytes: responseLimit, RangeMaxInflight: rangeInflight, LatestDirectRangeMaxInflight: rangeInflight, LatestDirectRangeEncodedBudgetBytes: encodedBudget,
			WatermarkSyncInterval: observationInterval,
			MaxRequestBytes:       1572864, WatchSendWorkers: -1, StuckWatermarkTimeout: time.Second,
			LeaderElection: &LeaderElectionConfig{GRPCAddress: "127.0.0.1:0"}})
		require.NoError(t, err)
		servers = append(servers, s)
		s.revisionController.manager = &fixtureActivationManager{RevisionManager: s.revisionController.manager, control: activationControl}
		if group == "ReadFreshness" && started > 0 {
			o := s.revisionController.observer
			o.provider = &fixtureDiscoveryGate{RevisionDiscoveryProvider: o.provider}
		}
		seq := s.revisionController.sequencer
		seq.manager = &fixturePublicationGate{RevisionManager: seq.manager}
		require.NoError(t, s.Open(ctx))
		conn, err := grpc.NewClient(s.ListenAddress(), grpc.WithTransportCredentials(insecure.NewCredentials()))
		require.NoError(t, err)
		clients = append(clients, conn)
		started++
		return s, etcdserverpb.NewKVClient(conn)
	}
	a, kvA := start(be)
	storeA := a.store.(*Store)
	require.Nil(t, storeA.revisionSequencer)
	require.Nil(t, a.leaderElection)
	if group == "RangeOrdering" {
		testRuntimeRangeDeleteOrdering(t, ctx, kvA)
		requireSharedGuardUse(t, a)
		return
	}
	if group == "CASStress" {
		testRuntimeConcurrentCAS(t, ctx, kvA)
		requireSharedGuardUse(t, a)
		return
	}
	if group == "StaleMap" {
		testRuntimeStaleMap(t, ctx, storeA, kvA, be)
		return
	}
	if group == "MapBackoff" {
		testRuntimeMapBackoff(t, ctx, storeA, kvA, be)
		return
	}
	if group == "IdleReuse" {
		testRuntimeIdleMapReuse(t, ctx, storeA, kvA, be)
		return
	}
	if group == "Resurrect" {
		testRuntimeTombstoneOrder(t, ctx, storeA, kvA, be, true, false)
		return
	}
	if group == "ResurrectNatural" {
		testRuntimeTombstoneOrder(t, ctx, storeA, kvA, be, false, false)
		return
	}
	if group == "ResurrectProbed" {
		testRuntimeTombstoneOrder(t, ctx, storeA, kvA, be, false, true)
		return
	}
	if group == "SlowMap" {
		testRuntimeSlowMap(t, ctx, storeA, kvA, be)
		return
	}
	if group == "MaplessBatch" {
		testRuntimeMaplessBatch(t, ctx, storeA, kvA, be)
		return
	}
	if group == "MapBudget" {
		testRuntimeMapBudget(t, ctx, storeA, kvA, be)
		return
	}
	if group == "FatalDelete" {
		testRuntimeFencedFatalDelete(t, ctx, storeA, kvA, be)
		return
	}
	if group == "FailedDelete" {
		testRuntimeFencedFailedDelete(t, ctx, storeA, kvA, be)
		return
	}
	if group == "Revisit" {
		testRuntimeFencedRevisit(t, ctx, storeA, kvA, be)
		return
	}
	if group == "MapStress" {
		testRuntimeMapStress(t, ctx, storeA, kvA, be)
		return
	}
	if group == "PassBudget" {
		testRuntimeFencedPassBudget(t, ctx, storeA, kvA, be)
		return
	}
	if group == "SelectionBackoff" {
		testRuntimeSelectionBackoff(t, ctx, storeA, kvA, be)
		return
	}
	if group == "SharedCompactionGuard" {
		testRuntimeSharedCompactionGuard(t, ctx, storeA, kvA, be)
		return
	}
	if group == "ShutdownDrain" {
		entered, release := make(chan struct{}), make(chan struct{})
		var releaseOnce sync.Once
		resume := func() { releaseOnce.Do(func() { close(release) }) }
		var wg sync.WaitGroup
		defer func() { resume(); wg.Wait() }()
		operationDone, closeDone := make(chan error, 1), make(chan error, 1)
		wg.Add(1)
		go func() {
			defer wg.Done()
			operationDone <- storeA.withGuardedMetadata(ctx, 11, true, func(ctx context.Context, tx backend.Txn) error {
				close(entered)
				select {
				case <-release:
				case <-ctx.Done():
					return ctx.Err()
				}
				return tx.GrantLease(ctx, 87654, 60)
			})
		}()
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		wg.Add(1)
		go func() { defer wg.Done(); closeDone <- a.Close() }()
		require.Eventually(t, storeA.revisionOperationsStopping, time.Second, time.Millisecond)
		require.ErrorIs(t, storeA.withGuardedMetadata(ctx, 11, true, func(context.Context, backend.Txn) error { return nil }), backend.ErrRevisionAdmissionClosed)
		resume()
		require.NoError(t, <-operationDone, "graceful shutdown must not cancel the admitted COMMIT")
		require.NoError(t, <-closeDone)
		wg.Wait()
		inspect, err := pgx.Connect(ctx, databaseDSN)
		require.NoError(t, err)
		defer inspect.Close(context.Background())
		var leases, registry int
		require.NoError(t, inspect.QueryRow(ctx, `SELECT (SELECT count(*) FROM kv_leases WHERE lease_id=87654),(SELECT count(*) FROM watch_registry_ack WHERE instance_id=$1)`, storeA.instanceID).Scan(&leases, &registry))
		require.Equal(t, 1, leases)
		require.Zero(t, registry)
		return
	}
	if group == "InitialRevision" {
		before, err := storeA.captureRevisionRuntime(ctx)
		require.NoError(t, err)
		for _, request := range []*etcdserverpb.RangeRequest{
			{Key: []byte("initial")},
			{Key: []byte("/registry/pods/"), RangeEnd: []byte("/registry/pods0"), CountOnly: true},
			{Key: []byte("/registry/pods/"), RangeEnd: []byte("/registry/pods0"), Limit: 10000},
		} {
			response, err := kvA.Range(ctx, request)
			require.NoError(t, err)
			require.Equal(t, int64(1), response.Header.Revision)
			require.Empty(t, response.Kvs)
			require.Zero(t, response.Count)
			require.False(t, response.More)
		}
		put, err := kvA.Put(ctx, &etcdserverpb.PutRequest{Key: []byte("initial"), Value: []byte("first")})
		require.NoError(t, err)
		require.Equal(t, int64(2), put.Header.Revision)
		after, err := storeA.captureRevisionRuntime(ctx)
		require.NoError(t, err)
		require.Equal(t, before.Token, after.Token)
		response, err := kvA.Range(ctx, &etcdserverpb.RangeRequest{Key: []byte("initial")})
		require.NoError(t, err)
		require.Equal(t, int64(2), response.Header.Revision)
		require.Len(t, response.Kvs, 1)
		require.Equal(t, "first", string(response.Kvs[0].Value))
		return
	}
	if group == "Offline" {
		_, err := kvA.Put(ctx, &etcdserverpb.PutRequest{Key: []byte("offline-seed"), Value: []byte("durable")})
		require.NoError(t, err)
		_, err = storeA.Restore(ctx, "unused", true)
		require.Error(t, err)
		require.NoError(t, a.Close())
		var leftovers int
		inspect, err := pgx.Connect(ctx, databaseDSN)
		require.NoError(t, err)
		require.NoError(t, inspect.QueryRow(ctx, `SELECT count(*) FROM watch_registry_ack WHERE instance_id=$1`, storeA.instanceID).Scan(&leftovers))
		require.Zero(t, leftovers)
		require.NoError(t, inspect.Close(ctx))
		maintenance := newBackend()
		testRevisionRuntimeOffline(t, ctx, maintenance)
		return
	}
	if group == "Basic" {
		t.Run("publication retry without application replay", func(t *testing.T) {
			if be.Features(ctx).Flavor != postgres.PGFlavorVanilla {
				t.Skip("PostgreSQL trigger injection")
			}
			t.Cleanup(func() {
				var cleanupErrors []error
				for _, sql := range []string{
					`DROP TRIGGER IF EXISTS runtime_retry_trigger ON revision_watermark`,
					`DROP FUNCTION IF EXISTS runtime_retry_once()`,
					`DROP SEQUENCE IF EXISTS runtime_retry_fault`,
				} {
					cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
					_, err := be.GetPool().Exec(cleanupCtx, sql)
					cleanupCancel()
					if err != nil {
						cleanupErrors = append(cleanupErrors, err)
					}
				}
				for _, err := range cleanupErrors {
					t.Errorf("trigger fixture cleanup: %v", err)
				}
			})
			_, err := be.GetPool().Exec(ctx, `CREATE SEQUENCE runtime_retry_fault; CREATE FUNCTION runtime_retry_once() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF nextval('runtime_retry_fault')=1 THEN RAISE EXCEPTION 'injected' USING ERRCODE='40001'; END IF; RETURN NEW; END $$;
		CREATE CONSTRAINT TRIGGER runtime_retry_trigger AFTER UPDATE ON revision_watermark DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION runtime_retry_once()`)
			require.NoError(t, err)
			h, err := storeA.captureRevisionRuntime(ctx)
			require.NoError(t, err)
			resp, err := kvA.Put(ctx, &etcdserverpb.PutRequest{Key: []byte("publication-retry"), Value: []byte("once")})
			require.NoError(t, err)
			var count int
			require.NoError(t, be.GetPool().QueryRow(ctx, `SELECT count(*) FROM kv_events WHERE key=$1`, []byte("publication-retry")).Scan(&count))
			require.Equal(t, 1, count)
			require.GreaterOrEqual(t, storeA.SafeRevision(), resp.Header.Revision)
			after, err := storeA.captureRevisionRuntime(ctx)
			require.NoError(t, err)
			require.Equal(t, h.Token, after.Token)
		})
	}
	first, err := kvA.Put(ctx, &etcdserverpb.PutRequest{Key: []byte("key"), Value: []byte("first")})
	require.NoError(t, err)
	require.GreaterOrEqual(t, storeA.SafeRevision(), first.Header.Revision)
	// Compose the real queue and backend with a gate after the queue
	// allocation and prefetch. This is not a fault injected in the public Put handler.
	if group == "Basic" {
		retryHandle, err := storeA.captureRevisionRuntime(ctx)
		require.NoError(t, err)
		gate := &revisionRetryBackend{Backend: be, handle: retryHandle}
		retryStore := &Store{backend: gate, revisionController: a.revisionController, revisionObserver: storeA.revisionObserver, compactionAcker: storeA.compactionAcker, sequenceManager: storeA.sequenceManager}
		retryServer := &Server{store: retryStore, opts: a.opts, clusterInfo: a.clusterInfo, broadcaster: a.broadcaster}
		queue := &CommandQueue{server: retryServer, ctx: ctx, batchTimeout: 5 * time.Second, maxRetries: 3}
		result := make(chan CommandResult, 1)
		queue.executeFencedBatchGroup(&BatchGroup{commands: []*QueuedCommand{{Command: AcquirePutCommand(retryServer, &etcdserverpb.PutRequest{Key: []byte("retry-key"), Value: []byte("retried"), PrevKv: true}), ResultCh: result}}})
		retried := <-result
		require.NoError(t, retried.Error)
		require.Equal(t, 2, gate.attempts)
		require.Equal(t, 2, gate.prefetches)
		require.Equal(t, backend.RevisionOutcomeAborted, gate.outcomes[0])
		require.Greater(t, gate.revisions[1], gate.revisions[0])
		require.Equal(t, "interleaved", string(retried.Result.(*etcdserverpb.PutResponse).PrevKv.Value))
		transaction, err := kvA.Txn(ctx, &etcdserverpb.TxnRequest{Success: []*etcdserverpb.RequestOp{
			{Request: &etcdserverpb.RequestOp_RequestPut{RequestPut: &etcdserverpb.PutRequest{Key: []byte("txn-range"), Value: []byte("buffered")}}},
			{Request: &etcdserverpb.RequestOp_RequestTxn{RequestTxn: &etcdserverpb.TxnRequest{Success: []*etcdserverpb.RequestOp{
				{Request: &etcdserverpb.RequestOp_RequestRange{RequestRange: &etcdserverpb.RangeRequest{Key: []byte("txn-range"), Revision: -1}}},
			}}}},
		}})
		require.NoError(t, err)
		inside := transaction.Responses[1].GetResponseTxn().Responses[0].GetResponseRange()
		require.Len(t, inside.Kvs, 1)
		require.Equal(t, "buffered", string(inside.Kvs[0].Value))
		require.Equal(t, transaction.Header.Revision, inside.Kvs[0].ModRevision)
	}
	if group == "NestedDeletes" {
		t.Run("nested pending delete and watch predecessors", func(t *testing.T) {
			conn, err := grpc.NewClient(a.ListenAddress(), grpc.WithTransportCredentials(insecure.NewCredentials()))
			require.NoError(t, err)
			defer conn.Close()
			for _, existing := range []bool{false, true} {
				for _, prevKv := range []bool{false, true} {
					for _, point := range []bool{false, true} {
						t.Run(fmt.Sprintf("existing=%t/prev=%t/point=%t", existing, prevKv, point), func(t *testing.T) {
							key := []byte(fmt.Sprintf("nested-delete/%t/%t/%t/k", existing, prevKv, point))
							end := append(append([]byte{}, key...), 0)
							if point {
								end = nil
							}
							var baselineRevision int64
							if existing {
								seed, err := kvA.Put(ctx, &etcdserverpb.PutRequest{Key: key, Value: []byte("baseline")})
								require.NoError(t, err)
								baselineRevision = seed.Header.Revision
							}
							watchCtx, cancelWatch := context.WithTimeout(ctx, 10*time.Second)
							defer cancelWatch()
							openWatch := func(start int64) etcdserverpb.Watch_WatchClient {
								stream, err := etcdserverpb.NewWatchClient(conn).Watch(watchCtx)
								require.NoError(t, err)
								require.NoError(t, stream.Send(&etcdserverpb.WatchRequest{RequestUnion: &etcdserverpb.WatchRequest_CreateRequest{CreateRequest: &etcdserverpb.WatchCreateRequest{Key: key, PrevKv: true, StartRevision: start}}}))
								created, err := stream.Recv()
								require.NoError(t, err)
								require.True(t, created.Created)
								return stream
							}
							live := openWatch(0)
							wrap := func(op *etcdserverpb.RequestOp) *etcdserverpb.RequestOp {
								return &etcdserverpb.RequestOp{Request: &etcdserverpb.RequestOp_RequestTxn{RequestTxn: &etcdserverpb.TxnRequest{Success: []*etcdserverpb.RequestOp{op}}}}
							}
							response, err := kvA.Txn(ctx, &etcdserverpb.TxnRequest{Success: []*etcdserverpb.RequestOp{
								wrap(&etcdserverpb.RequestOp{Request: &etcdserverpb.RequestOp_RequestPut{RequestPut: &etcdserverpb.PutRequest{Key: key, Value: []byte("pending")}}}),
								wrap(&etcdserverpb.RequestOp{Request: &etcdserverpb.RequestOp_RequestDeleteRange{RequestDeleteRange: &etcdserverpb.DeleteRangeRequest{Key: key, RangeEnd: end, PrevKv: prevKv}}}),
							}})
							require.NoError(t, err)
							deleted := response.Responses[1].GetResponseTxn().Responses[0].GetResponseDeleteRange()
							require.Equal(t, int64(1), deleted.Deleted)
							if prevKv {
								require.Len(t, deleted.PrevKvs, 1)
								require.Equal(t, "pending", string(deleted.PrevKvs[0].Value))
								require.Equal(t, response.Header.Revision, deleted.PrevKvs[0].ModRevision)
								version := int64(1)
								if existing {
									version = 2
								}
								require.Equal(t, version, deleted.PrevKvs[0].Version)
							} else {
								require.Empty(t, deleted.PrevKvs)
							}
							verify := func(stream etcdserverpb.Watch_WatchClient) {
								var events []*mvccpb.Event
								for len(events) < 2 {
									resp, err := stream.Recv()
									require.NoError(t, err)
									require.False(t, resp.Canceled)
									events = append(events, resp.Events...)
								}
								require.Len(t, events, 2)
								require.Equal(t, mvccpb.PUT, events[0].Type)
								require.Equal(t, mvccpb.DELETE, events[1].Type)
								for _, event := range events {
									require.Equal(t, response.Header.Revision, event.Kv.ModRevision)
									if existing {
										require.NotNil(t, event.PrevKv)
										require.Equal(t, "baseline", string(event.PrevKv.Value))
										require.Equal(t, baselineRevision, event.PrevKv.ModRevision)
									} else {
										require.Nil(t, event.PrevKv)
									}
								}
							}
							verify(live)
							verify(openWatch(response.Header.Revision))
						})
					}
				}
			}
		})
		t.Run("pending lease masks SQL candidate under cap", func(t *testing.T) {
			for _, key := range []string{"pending-cap/a", "pending-cap/b"} {
				_, err := kvA.Put(ctx, &etcdserverpb.PutRequest{Key: []byte(key), Value: []byte("sql")})
				require.NoError(t, err)
			}
			h, err := storeA.captureRevisionRuntime(ctx)
			require.NoError(t, err)
			setupCtx, setupCancel := context.WithTimeout(context.WithValue(ctx, revisionRuntimeContextKey{}, h), 5*time.Second)
			defer setupCancel()
			// Both metadata transactions retain h; neither allocates a KV revision.
			// Each budget is setup 7 + guard 2 + one write + COMMIT.
			require.NoError(t, storeA.withGuardedMetadata(setupCtx, 11, true, func(ctx context.Context, tx backend.Txn) error { return tx.GrantLease(ctx, 77123, 60) }))
			require.NoError(t, storeA.withRevisionMetadata(setupCtx, 1, func(tx postgres.RevisionMetadataSQL) error {
				_, err := tx.Exec(setupCtx, `UPDATE kv_leases SET expires_at=NOW()-interval '1 hour' WHERE lease_id=77123`)
				return err
			}))
			var expired bool
			require.NoError(t, be.GetPool().QueryRow(setupCtx, `SELECT expires_at <= NOW() FROM kv_leases WHERE lease_id=77123`).Scan(&expired))
			require.True(t, expired)
			response, _, err := runFixtureRevision(setupCtx, h, false, storeA.WaitForRevision, func(ctx context.Context) (fixtureRevisionTxn, error) {
				tx, err := storeA.beginRevisionPreparation(ctx, h, 3, false, false)
				if err != nil {
					return nil, err
				}
				return fixtureFrontendTxn{tx}, nil
			}, func(ctx context.Context, raw fixtureRevisionTxn, revision int64) (any, error) {
				txn := raw.(fixtureFrontendTxn).Transaction
				original, err := txn.prepared.GetLatestEvent(ctx, []byte("pending-cap/a"))
				if err != nil {
					return nil, err
				}
				if original == nil {
					return nil, errors.New("missing pending-cap baseline")
				}
				if err := txn.SetEventDirect([]byte("pending-cap/a"), &RevisionEntry{Key: []byte("pending-cap/a"), Value: []byte("expired-pending"), Revision: revision, ModRevision: revision, CreateRevision: original.CreateRevision, Version: original.Version + 1, Lease: 77123, PrevEventID: original.EventID}, revision); err != nil {
					return nil, err
				}
				limited := &Server{opts: &Options{MaxDeleteRange: 1}, store: storeA}
				deleted, err := limited.executeDeleteRangeInTxn(ctx, txn, &etcdserverpb.DeleteRangeRequest{Key: []byte("pending-cap/a"), RangeEnd: []byte("pending-cap/z"), PrevKv: true}, revision)
				if err != nil {
					return nil, err
				}
				if err := txn.Commit(ctx); err != nil {
					return nil, err
				}
				return deleted, nil
			})
			require.NoError(t, err)
			deleted := response.(*etcdserverpb.DeleteRangeResponse)
			require.Equal(t, int64(1), deleted.Deleted)
			require.Equal(t, "pending-cap/b", string(deleted.PrevKvs[0].Key))
		})
		t.Run("unbounded nested delete merges SQL and pending", func(t *testing.T) {
			prefix := "zz-nested-unbounded/"
			_, err := kvA.Put(ctx, &etcdserverpb.PutRequest{Key: []byte(prefix + "b"), Value: []byte("neighbor")})
			require.NoError(t, err)
			wrap := func(op *etcdserverpb.RequestOp) *etcdserverpb.RequestOp {
				return &etcdserverpb.RequestOp{Request: &etcdserverpb.RequestOp_RequestTxn{RequestTxn: &etcdserverpb.TxnRequest{Success: []*etcdserverpb.RequestOp{op}}}}
			}
			del := func() *etcdserverpb.RequestOp {
				return wrap(&etcdserverpb.RequestOp{Request: &etcdserverpb.RequestOp_RequestDeleteRange{RequestDeleteRange: &etcdserverpb.DeleteRangeRequest{Key: []byte(prefix), RangeEnd: []byte{0}, PrevKv: true}}})
			}
			response, err := kvA.Txn(ctx, &etcdserverpb.TxnRequest{Success: []*etcdserverpb.RequestOp{
				wrap(&etcdserverpb.RequestOp{Request: &etcdserverpb.RequestOp_RequestPut{RequestPut: &etcdserverpb.PutRequest{Key: []byte(prefix + "a"), Value: []byte("pending")}}}), del(), del(),
			}})
			require.NoError(t, err)
			deleted := response.Responses[1].GetResponseTxn().Responses[0].GetResponseDeleteRange()
			require.Equal(t, int64(2), deleted.Deleted)
			require.Equal(t, prefix+"a", string(deleted.PrevKvs[0].Key))
			require.Equal(t, "pending", string(deleted.PrevKvs[0].Value))
			require.Equal(t, prefix+"b", string(deleted.PrevKvs[1].Key))
			require.Zero(t, response.Responses[2].GetResponseTxn().Responses[0].GetResponseDeleteRange().Deleted)
		})
		return
	}
	if group == "CrossCommand" {
		t.Run("cross-command isolation", func(t *testing.T) {
			// Drive the production queue with an exact group, avoiding nondeterministic
			// producer timing. Each etcd Txn remains one atomic command.
			queue := &CommandQueue{server: a, ctx: ctx, batchTimeout: 5 * time.Second, maxRetries: 3}
			run := func(commands ...Command) []CommandResult {
				batch := &BatchGroup{}
				channels := make([]chan CommandResult, len(commands))
				for i, command := range commands {
					channels[i] = make(chan CommandResult, 1)
					batch.commands = append(batch.commands, &QueuedCommand{Command: command, ResultCh: channels[i]})
				}
				queue.executeFencedBatchGroup(batch)
				results := make([]CommandResult, len(commands))
				for i, ch := range channels {
					results[i] = <-ch
					require.NoError(t, results[i].Error)
				}
				return results
			}
			put := func(key, value string) Command {
				return AcquirePutCommand(a, &etcdserverpb.PutRequest{Key: []byte(key), Value: []byte(value)})
			}
			read := func(key string) *etcdserverpb.RequestOp {
				return &etcdserverpb.RequestOp{Request: &etcdserverpb.RequestOp_RequestRange{RequestRange: &etcdserverpb.RangeRequest{Key: []byte(key)}}}
			}
			// A command's own error fails only that command, not the others
			// batched with it.
			runRaw := func(commands ...Command) []CommandResult {
				batch := &BatchGroup{}
				channels := make([]chan CommandResult, len(commands))
				for i, command := range commands {
					channels[i] = make(chan CommandResult, 1)
					batch.commands = append(batch.commands, &QueuedCommand{Command: command, ResultCh: channels[i]})
				}
				queue.executeFencedBatchGroup(batch)
				results := make([]CommandResult, len(commands))
				for i, ch := range channels {
					results[i] = <-ch
				}
				return results
			}
			isolated := runRaw(
				AcquirePutCommand(a, &etcdserverpb.PutRequest{Key: []byte("isolate/bad"), Value: []byte("v"), Lease: 424242}),
				put("isolate/good", "v"),
			)
			require.ErrorIs(t, isolated[0].Error, etcderrors.ErrGRPCLeaseNotFound)
			require.NoError(t, isolated[1].Error, "a neighbor's lease error must not fail this put")
			good, err := kvA.Range(ctx, &etcdserverpb.RangeRequest{Key: []byte("isolate/good")})
			require.NoError(t, err)
			require.Len(t, good.Kvs, 1)
			bad, err := kvA.Range(ctx, &etcdserverpb.RangeRequest{Key: []byte("isolate/bad")})
			require.NoError(t, err)
			require.Empty(t, bad.Kvs)

			// Disjoint CAS txns share a segment and keep per-command outcomes.
			casTxn := func(key string, modRevision int64, lease int64) Command {
				return NewTxnCommand(a, &etcdserverpb.TxnRequest{
					Compare: []*etcdserverpb.Compare{{Key: []byte(key), Target: etcdserverpb.Compare_MOD, Result: etcdserverpb.Compare_EQUAL,
						TargetUnion: &etcdserverpb.Compare_ModRevision{ModRevision: modRevision}}},
					Success: []*etcdserverpb.RequestOp{{Request: &etcdserverpb.RequestOp_RequestPut{RequestPut: &etcdserverpb.PutRequest{Key: []byte(key), Value: []byte("cas"), Lease: lease}}}},
					Failure: []*etcdserverpb.RequestOp{{Request: &etcdserverpb.RequestOp_RequestRange{RequestRange: &etcdserverpb.RangeRequest{Key: []byte(key)}}}},
				})
			}
			seed := map[string]int64{}
			for _, key := range []string{"cas/a", "cas/b", "cas/c"} {
				resp, err := kvA.Put(ctx, &etcdserverpb.PutRequest{Key: []byte(key), Value: []byte("seed")})
				require.NoError(t, err)
				seed[key] = resp.Header.Revision
			}
			casResults := run(casTxn("cas/a", seed["cas/a"], 0), casTxn("cas/b", seed["cas/b"]-1, 0), casTxn("cas/c", seed["cas/c"], 0))
			aResp := casResults[0].Result.(*etcdserverpb.TxnResponse)
			bResp := casResults[1].Result.(*etcdserverpb.TxnResponse)
			cResp := casResults[2].Result.(*etcdserverpb.TxnResponse)
			require.True(t, aResp.Succeeded)
			require.False(t, bResp.Succeeded, "stale compare takes the failure branch")
			require.True(t, cResp.Succeeded)
			require.Less(t, aResp.Header.Revision, cResp.Header.Revision)
			bRange := bResp.Responses[0].GetResponseRange()
			require.Len(t, bRange.Kvs, 1)
			require.Equal(t, "seed", string(bRange.Kvs[0].Value))
			for key, want := range map[string]string{"cas/a": "cas", "cas/b": "seed", "cas/c": "cas"} {
				got, err := kvA.Range(ctx, &etcdserverpb.RangeRequest{Key: []byte(key)})
				require.NoError(t, err)
				require.Len(t, got.Kvs, 1)
				require.Equal(t, want, string(got.Kvs[0].Value), key)
			}
			// One txn's lease error fails only that txn.
			for _, key := range []string{"cas/d", "cas/e", "cas/f"} {
				resp, err := kvA.Put(ctx, &etcdserverpb.PutRequest{Key: []byte(key), Value: []byte("seed")})
				require.NoError(t, err)
				seed[key] = resp.Header.Revision
			}
			mixed := runRaw(casTxn("cas/d", seed["cas/d"], 0), casTxn("cas/e", seed["cas/e"], 424242), casTxn("cas/f", seed["cas/f"], 0))
			require.NoError(t, mixed[0].Error)
			require.ErrorIs(t, mixed[1].Error, etcderrors.ErrGRPCLeaseNotFound)
			require.NoError(t, mixed[2].Error)
			require.True(t, mixed[0].Result.(*etcdserverpb.TxnResponse).Succeeded)
			require.True(t, mixed[2].Result.(*etcdserverpb.TxnResponse).Succeeded)
			for key, want := range map[string]string{"cas/d": "cas", "cas/e": "seed", "cas/f": "cas"} {
				got, err := kvA.Range(ctx, &etcdserverpb.RangeRequest{Key: []byte(key)})
				require.NoError(t, err)
				require.Equal(t, want, string(got.Kvs[0].Value), key)
			}
			baseline, err := kvA.Put(ctx, &etcdserverpb.PutRequest{Key: []byte("cross/a"), Value: []byte("baseline")})
			require.NoError(t, err)
			results := run(NewTxnCommand(a, &etcdserverpb.TxnRequest{Success: []*etcdserverpb.RequestOp{
				{Request: &etcdserverpb.RequestOp_RequestPut{RequestPut: &etcdserverpb.PutRequest{Key: []byte("cross/y"), Value: []byte("txn")}}}, read("cross/a"),
			}}), put("cross/a", "later"))
			txnResponse := results[0].Result.(*etcdserverpb.TxnResponse)
			rangeResponse := txnResponse.Responses[1].GetResponseRange()
			require.Len(t, rangeResponse.Kvs, 1)
			require.Equal(t, "baseline", string(rangeResponse.Kvs[0].Value))
			require.Equal(t, baseline.Header.Revision, rangeResponse.Kvs[0].ModRevision)
			require.Less(t, txnResponse.Header.Revision, results[1].Result.(*etcdserverpb.PutResponse).Header.Revision)
			results = run(put("cross/a", "earlier"), NewTxnCommand(a, &etcdserverpb.TxnRequest{Success: []*etcdserverpb.RequestOp{read("cross/a")}}))
			putRevision := results[0].Result.(*etcdserverpb.PutResponse).Header.Revision
			rangeResponse = results[1].Result.(*etcdserverpb.TxnResponse).Responses[0].GetResponseRange()
			require.Len(t, rangeResponse.Kvs, 1)
			require.Equal(t, "earlier", string(rangeResponse.Kvs[0].Value))
			require.Equal(t, putRevision, rangeResponse.Kvs[0].ModRevision)
			require.GreaterOrEqual(t, rangeResponse.Header.Revision, putRevision)
			_, err = kvA.Put(ctx, &etcdserverpb.PutRequest{Key: []byte("cross-delete/b"), Value: []byte("existing")})
			require.NoError(t, err)
			results = run(put("cross-delete/i", "inserted"), NewDeleteRangeCommand(a, &etcdserverpb.DeleteRangeRequest{Key: []byte("cross-delete/a"), RangeEnd: []byte("cross-delete/z"), PrevKv: true}))
			deletion := results[1].Result.(*etcdserverpb.DeleteRangeResponse)
			require.Equal(t, int64(2), deletion.Deleted)
			require.Len(t, deletion.PrevKvs, 2)
			for _, kv := range deletion.PrevKvs {
				require.Equal(t, int64(1), kv.Version)
				if string(kv.Key) == "cross-delete/i" {
					require.Equal(t, "inserted", string(kv.Value))
					require.Equal(t, results[0].Result.(*etcdserverpb.PutResponse).Header.Revision, kv.ModRevision)
				} else {
					require.Equal(t, "existing", string(kv.Value))
				}
			}
			remaining, err := kvA.Range(ctx, &etcdserverpb.RangeRequest{Key: []byte("cross-delete/a"), RangeEnd: []byte("cross-delete/z")})
			require.NoError(t, err)
			require.Empty(t, remaining.Kvs)
			// Inspect actual frozen commit input: independent point commands stay
			// together and execute in arrival order, not lexicographic key order.
			originalHandle, err := storeA.captureRevisionRuntime(ctx)
			require.NoError(t, err)
			capture := &revisionSegmentBackend{Backend: be, store: storeA}
			segmentStore := &Store{backend: capture, revisionController: a.revisionController, revisionObserver: storeA.revisionObserver, compactionAcker: storeA.compactionAcker, sequenceManager: storeA.sequenceManager}
			segmentServer := &Server{store: segmentStore, opts: a.opts, clusterInfo: a.clusterInfo, broadcaster: a.broadcaster}
			segmentQueue := &CommandQueue{server: segmentServer, ctx: ctx, batchTimeout: 5 * time.Second, maxRetries: 3}
			commands := []Command{
				AcquirePutCommand(segmentServer, &etcdserverpb.PutRequest{Key: []byte("order/z"), Value: []byte("z")}),
				AcquirePutCommand(segmentServer, &etcdserverpb.PutRequest{Key: []byte("order/a"), Value: []byte("a")}),
				NewTxnCommand(segmentServer, &etcdserverpb.TxnRequest{Success: []*etcdserverpb.RequestOp{read("order/a")}}),
			}
			batch := &BatchGroup{}
			for _, command := range commands {
				batch.commands = append(batch.commands, &QueuedCommand{Command: command, ResultCh: make(chan CommandResult, 1)})
			}
			channels := []chan CommandResult{batch.commands[0].ResultCh, batch.commands[1].ResultCh, batch.commands[2].ResultCh}
			segmentQueue.executeFencedBatchGroup(batch)
			orderResults := make([]CommandResult, len(channels))
			for i, ch := range channels {
				orderResults[i] = <-ch
				require.NoError(t, orderResults[i].Error)
			}
			for _, attempt := range capture.attempts {
				t.Logf("order attempt=%d prepareToken=%+v requestToken=%+v keys=%v visibleBefore=%d lastRevision=%d returned=%t outcome=%v result=%t cause=%T sqlstate=%s error=%v", attempt.index, attempt.prepareToken, attempt.requestToken, attempt.keys, attempt.visibleBefore, attempt.lastRevision, attempt.returned, attempt.outcome, attempt.result != nil, attempt.err, revisionOrderSQLState(attempt.err), attempt.err)
			}
			t.Logf("order recorder: preparations=%d command responses=%d", len(capture.attempts), len(orderResults))
			require.NoError(t, validateRevisionOrder(capture.attempts, originalHandle.Token))
			zRevision := orderResults[0].Result.(*etcdserverpb.PutResponse).Header.Revision
			aRevision := orderResults[1].Result.(*etcdserverpb.PutResponse).Header.Revision
			require.Less(t, zRevision, aRevision)
			readTxn := orderResults[2].Result.(*etcdserverpb.TxnResponse)
			require.True(t, readTxn.Succeeded)
			require.GreaterOrEqual(t, readTxn.Header.Revision, aRevision)
			require.Len(t, readTxn.Responses, 1)
			readResult := readTxn.Responses[0].GetResponseRange()
			require.Equal(t, int64(1), readResult.Count)
			require.Len(t, readResult.Kvs, 1)
			require.Equal(t, []byte("order/a"), readResult.Kvs[0].Key)
			require.Equal(t, []byte("a"), readResult.Kvs[0].Value)
			require.Equal(t, aRevision, readResult.Kvs[0].ModRevision)
			for _, expected := range []struct {
				key, value string
				revision   int64
			}{{"order/z", "z", zRevision}, {"order/a", "a", aRevision}} {
				latest, err := kvA.Range(ctx, &etcdserverpb.RangeRequest{Key: []byte(expected.key)})
				require.NoError(t, err)
				require.Equal(t, int64(1), latest.Count)
				require.Len(t, latest.Kvs, 1)
				require.Equal(t, []byte(expected.key), latest.Kvs[0].Key)
				require.Equal(t, []byte(expected.value), latest.Kvs[0].Value)
				require.Equal(t, int64(1), latest.Kvs[0].Version)
				require.Equal(t, expected.revision, latest.Kvs[0].CreateRevision)
				require.Equal(t, expected.revision, latest.Kvs[0].ModRevision)
				var count int
				require.NoError(t, be.GetPool().QueryRow(ctx, `SELECT count(*) FROM kv_events WHERE key=$1`, []byte(expected.key)).Scan(&count))
				require.Equal(t, 1, count, "no application replay for %s", expected.key)
			}
		})
		return
	}
	var sequenceBefore int64
	require.NoError(t, be.GetPool().QueryRow(ctx, `SELECT last_value FROM revision_seq`).Scan(&sequenceBefore))
	b, kvB := start(newBackend())
	if group == "ReadFreshness" {
		testRuntimeReadFreshness(t, ctx, a, b, kvA, kvB)
		return
	}
	if group == "Compaction" {
		testRuntimeCompactionPeerAcknowledgment(t, ctx, a, b, kvA, be)
		return
	}
	if group == "FollowerWatch" {
		testRuntimeFollowerWatchFence(t, ctx, a, b, kvA, kvB, etcdserverpb.NewWatchClient(clients[len(clients)-1]))
		return
	}
	readyOwner := func(previous backend.RevisionToken) (*Server, *Store, RevisionRuntimeHandle) {
		t.Helper()
		var owner *Server
		var store *Store
		var handle RevisionRuntimeHandle
		require.Eventually(t, func() bool {
			discovery, err := manager.LoadRevisionDiscovery(ctx)
			if err != nil || !discovery.State.Active || !discovery.State.Ready || !discovery.State.Open || discovery.State.Token == previous {
				return false
			}
			for _, candidate := range []*Server{a, b} {
				candidateStore := candidate.store.(*Store)
				if candidateStore.instanceID != discovery.State.Token.Owner {
					continue
				}
				captured, err := candidate.revisionController.Capture()
				if err != nil || captured.Token != discovery.State.Token || captured.Context.Err() != nil {
					return false
				}
				state, err := captured.Client.State(ctx)
				if err != nil || state.Claim != discovery.State.Claim || state.Token != captured.Token || !state.Active || !state.Ready || !state.Open {
					return false
				}
				owner, store, handle = candidate, candidateStore, captured
				return true
			}
			return false
		}, 10*time.Second, 20*time.Millisecond)
		return owner, store, handle
	}
	require.False(t, b.IsLeader())
	var sequenceAfter int64
	require.NoError(t, be.GetPool().QueryRow(ctx, `SELECT last_value FROM revision_seq`).Scan(&sequenceAfter))
	require.Equal(t, sequenceBefore, sequenceAfter, "follower startup cannot allocate or reset legacy revision sequence")
	forwarded, err := kvB.Put(ctx, &etcdserverpb.PutRequest{Key: []byte("key"), Value: []byte("forwarded")})
	require.NoError(t, err)
	require.Positive(t, b.ForwardedRPCCount())
	leaseConn, err := grpc.NewClient(b.ListenAddress(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer leaseConn.Close()
	leases := etcdserverpb.NewLeaseClient(leaseConn)
	grant, err := leases.LeaseGrant(ctx, &etcdserverpb.LeaseGrantRequest{TTL: 60})
	require.NoError(t, err)
	_, err = kvB.Put(ctx, &etcdserverpb.PutRequest{Key: []byte("leased"), Value: []byte("value"), Lease: grant.ID})
	require.NoError(t, err)
	keepalive, err := leases.LeaseKeepAlive(ctx)
	require.NoError(t, err)
	require.NoError(t, keepalive.Send(&etcdserverpb.LeaseKeepAliveRequest{ID: grant.ID}))
	renewal, err := keepalive.Recv()
	require.NoError(t, err)
	require.Positive(t, renewal.TTL)
	require.NoError(t, keepalive.CloseSend())
	revoked, err := leases.LeaseRevoke(ctx, &etcdserverpb.LeaseRevokeRequest{ID: grant.ID})
	require.NoError(t, err)
	require.Greater(t, revoked.Header.Revision, forwarded.Header.Revision)
	deleted, err := kvB.Range(ctx, &etcdserverpb.RangeRequest{Key: []byte("leased")})
	require.NoError(t, err)
	require.Empty(t, deleted.Kvs)
	isRecovery := group == "TakeoverAndUnknown" || group == "VisibilityAndRelinquish"
	if !isRecovery {
		return
	}
	if group == "TakeoverAndUnknown" {
		owner, ownerStore, h := readyOwner(backend.RevisionToken{})
		remote, err := NewRemoteFencedRevisionClient(owner.RevisionAddress(), h.Token, grpc.WithTransportCredentials(insecure.NewCredentials()))
		require.NoError(t, err)
		defer remote.Close()
		r, err := remote.Allocate(ctx, 1)
		require.NoError(t, err)
		old, err := ownerStore.beginRevisionPreparation(ctx, h, 1, false, false)
		require.NoError(t, err)
		defer old.Rollback(ctx)
		prior, err := old.prepared.GetLatestEvent(ctx, []byte("key"))
		require.NoError(t, err)
		// One leaked allocation, with no later writes, must trigger recovery.
		_, guardStore, guardHandle := readyOwner(h.Token)
		_, err = old.prepared.CommitBatch(ctx, &backend.CommitBatchRequest{RevisionToken: h.Token, Events: []backend.EventWrite{{
			Key: []byte("key"), Value: []byte("stale"), Revision: r.Start, ModRevision: r.Start,
			CreateRevision: prior.CreateRevision, Version: prior.Version + 1, PrevEventID: prior.EventID,
		}}})
		require.Error(t, err, "old pre-guard write must not commit after recovery")
		got, err := kvB.Range(ctx, &etcdserverpb.RangeRequest{Key: []byte("key")})
		require.NoError(t, err)
		require.Len(t, got.Kvs, 1)
		require.Equal(t, "forwarded", string(got.Kvs[0].Value))
		require.Equal(t, forwarded.Header.Revision, got.Kvs[0].ModRevision)
		require.Error(t, h.Client.Complete(ctx, []int64{r.Start}), "stale completion is rejected")
		require.Error(t, remote.Complete(ctx, []int64{r.Start}), "stale completion RPC is rejected")
		for name := range a.fencedServer.GetServiceInfo() {
			require.NotEqual(t, pb.RevisionService_ServiceDesc.ServiceName, name, "legacy revision RPC must not be registered")
		}
		guarded, err := guardStore.backend.(backend.RevisionBackend).BeginFenced(ctx, guardHandle.Token, backend.RevisionExecutionLimits{MaxStatements: 11, StatementTimeout: 30 * time.Second, IdleTimeout: 30 * time.Second})
		require.NoError(t, err)
		defer guarded.Rollback()
		require.NoError(t, guarded.(backend.RevisionGuardTxn).GuardRevision(ctx))
		guardState, err := guardHandle.Client.State(ctx)
		require.NoError(t, err)
		retireCtx, retireCancel := context.WithTimeout(ctx, backend.RevisionOperationTimeout)
		err = guardHandle.Client.Retire(retireCtx)
		retireCancel()
		require.NoError(t, err)
		// Retire closes local admission immediately; durable close is asynchronous.
		// Bound the SQL observation itself, independently of the stuck detector.
		closedState, closeErr := func() (backend.RevisionState, error) {
			observeCtx, observeCancel := context.WithTimeout(ctx, backend.RevisionOperationTimeout)
			defer observeCancel()
			ticker := time.NewTicker(10 * time.Millisecond)
			defer ticker.Stop()
			var last backend.RevisionState
			var lastErr error
			for {
				last, lastErr = manager.LoadRevisionState(observeCtx)
				if lastErr == nil && !last.Ready && !last.Open {
					return last, nil
				}
				select {
				case <-observeCtx.Done():
					return last, fmt.Errorf("durable close observation: %w; last state=%+v load error=%v", observeCtx.Err(), last, lastErr)
				case <-ticker.C:
				}
			}
		}()
		require.NoError(t, closeErr)
		require.True(t, closedState.Active)
		require.False(t, closedState.Ready)
		require.False(t, closedState.Open)
		require.Equal(t, guardHandle.Token, closedState.Token, "old guard still prevents the new epoch")
		require.Positive(t, closedState.Claim.ID)
		require.GreaterOrEqual(t, closedState.Claim.ID, guardState.Claim.ID)
		require.NotEmpty(t, closedState.Claim.Owner)
		// A writer already inside the guard may finish, but readiness cannot
		// advance until its transaction ends and the new epoch barrier commits.
		require.NoError(t, guarded.GrantLease(ctx, 99172, 60))
		verifyCtx, verifyCancel := context.WithTimeout(ctx, backend.RevisionOperationTimeout)
		stillClosed, err := manager.LoadRevisionState(verifyCtx)
		verifyCancel()
		require.NoError(t, err)
		require.True(t, stillClosed.Active)
		// Claims may advance while the old guard still blocks the write epoch.
		require.GreaterOrEqual(t, stillClosed.Claim.ID, closedState.Claim.ID)
		require.NotEmpty(t, stillClosed.Claim.Owner)
		require.Equal(t, guardHandle.Token, stillClosed.Token)
		require.False(t, stillClosed.Ready)
		require.False(t, stillClosed.Open)
		require.NoError(t, guarded.Commit(ctx))
		_, currentStore, current := readyOwner(guardHandle.Token)
		require.Greater(t, current.Token.Epoch, guardHandle.Token.Epoch)
		activationHold, err := activationControl.arm(ctx, manager, current.Token)
		require.NoError(t, err)
		defer activationControl.release(activationHold)
		var committed *Transaction
		_, unknownOwnership, err := runFixtureRevision(ctx, current, true, nil, func(ctx context.Context) (fixtureRevisionTxn, error) {
			txn, err := currentStore.beginRevisionPreparation(ctx, current, 0, false, false)
			if err != nil {
				return nil, err
			}
			committed = txn
			return txn.prepared, nil
		}, func(ctx context.Context, raw fixtureRevisionTxn, revision int64) (any, error) {
			result, err := raw.(backend.PreparedRevisionTxn).CommitBatch(ctx, &backend.CommitBatchRequest{RevisionToken: current.Token, Events: []backend.EventWrite{{Key: []byte("ambiguous"), Value: []byte("committed"), Revision: revision, ModRevision: revision, CreateRevision: revision, Version: 1}}})
			if err != nil && result != nil {
				return nil, fmt.Errorf("failed ambiguous setup returned a result: %v", err)
			}
			return result, err
		})
		if unknownOwnership != nil {
			defer unknownOwnership.retire()
		}
		require.NoError(t, err)
		reservation := unknownOwnership.reservation
		require.Equal(t, current.Token, reservation.Token)
		require.Greater(t, reservation.Start, stillClosed.ReservedThrough)
		// Recovery may close admission, but activation cannot publish the reserved
		// interval until both endpoints have proved this physical write is invisible.
		for _, client := range []etcdserverpb.KVClient{kvA, kvB} {
			invisible, err := client.Range(ctx, &etcdserverpb.RangeRequest{Key: []byte("ambiguous")})
			require.NoError(t, err)
			require.Empty(t, invisible.Kvs)
			require.Less(t, invisible.Header.Revision, reservation.Start)
			_, err = client.Range(ctx, &etcdserverpb.RangeRequest{Key: []byte("ambiguous"), Revision: reservation.Start})
			require.Error(t, err)
			require.Equal(t, etcderrors.ErrGRPCFutureRev.Error(), err.Error())
		}
		// Simulate loss of the COMMIT reply after a real durable commit. Cleanup
		// must consult the unknown outcome, not publish an invented completion.
		committed.prepared = unknownCommittedPreparation{committed.prepared}
		receipts := &fixtureUnknownClient{FencedRevisionClient: current.Client}
		reported := current
		reported.Client = receipts
		require.Error(t, completeRevisionAttempt(reported, committed, []int64{reservation.Start}))
		require.Zero(t, receipts.completions)
		require.Equal(t, 1, receipts.retirements)
		unknownOwnership.once.Do(func() {}) // The explicit unknown-outcome retirement owns cleanup.
		activationControl.release(activationHold)
		_, compactionStore, compactionHandle := readyOwner(current.Token)
		require.NoError(t, compactionStore.WaitForRevision(ctx, reservation.Start))
		require.NoError(t, b.store.(*Store).WaitForRevision(ctx, reservation.Start))
		visible, err := kvB.Range(ctx, &etcdserverpb.RangeRequest{Key: []byte("ambiguous")})
		require.NoError(t, err)
		require.Len(t, visible.Kvs, 1)
		require.Equal(t, "committed", string(visible.Kvs[0].Value))
		var ambiguousEvents int
		require.NoError(t, be.GetPool().QueryRow(ctx, `SELECT count(*) FROM kv_events WHERE key=$1`, []byte("ambiguous")).Scan(&ambiguousEvents))
		require.Equal(t, 1, ambiguousEvents)
		compactionCtx := context.WithValue(ctx, revisionRuntimeContextKey{}, compactionHandle)
		require.NoError(t, compactionStore.SetCompactedRevision(compactionCtx, forwarded.Header.Revision))
		require.NoError(t, compactionStore.compactFencedRows(compactionCtx))

		t.Logf("production fencing: follower forwarded revision %d; leaked allocation %d recovered without a later write", forwarded.Header.Revision, r.Start)
		return
	}
	_, compactionStore, compactionHandle := readyOwner(backend.RevisionToken{})
	compactionCtx := context.WithValue(ctx, revisionRuntimeContextKey{}, compactionHandle)
	require.NoError(t, compactionStore.SetCompactedRevision(compactionCtx, forwarded.Header.Revision))
	require.NoError(t, compactionStore.compactFencedRows(compactionCtx))
	// A committed DELETE with accepted completion but held publication must
	// reconstruct the previous value until the durable prefix includes it.
	_, deleteStore, deleteHandle := readyOwner(backend.RevisionToken{})
	_, deleteOwnership, err := runFixtureRevision(ctx, deleteHandle, true, nil, func(ctx context.Context) (fixtureRevisionTxn, error) {
		txn, err := deleteStore.beginRevisionPreparation(ctx, deleteHandle, 1, false, false)
		if err != nil {
			return nil, err
		}
		return txn.prepared, nil
	}, func(ctx context.Context, raw fixtureRevisionTxn, revision int64) (any, error) {
		txn := raw.(backend.PreparedRevisionTxn)
		previous, err := txn.GetLatestEvent(ctx, []byte("key"))
		if err != nil {
			return nil, err
		}
		if previous == nil || string(previous.Value) != "forwarded" {
			return nil, errors.New("DELETE setup baseline is not forwarded")
		}
		result, err := txn.CommitBatch(ctx, &backend.CommitBatchRequest{RevisionToken: deleteHandle.Token, Events: []backend.EventWrite{{Key: []byte("key"), Revision: revision, ModRevision: revision, CreateRevision: previous.CreateRevision, Version: previous.Version, PrevEventID: previous.EventID, IsDelete: true}}})
		if err != nil && result != nil {
			return nil, fmt.Errorf("failed DELETE returned a result: %v", err)
		}
		return result, err
	})
	if deleteOwnership != nil {
		defer deleteOwnership.retire()
	}
	require.NoError(t, err)
	deletion := deleteOwnership.reservation
	publicationGate := deleteStore.revisionController.sequencer.manager.(*fixturePublicationGate)
	hold, err := publicationGate.arm(deleteHandle.Token, deletion.Start)
	require.NoError(t, err)
	var completionWG sync.WaitGroup
	completionDone := make(chan error, 1)
	completionWG.Add(1)
	// Release and join before ownership retirement and before closing servers.
	defer func() { hold.Release(); completionWG.Wait() }()
	go func() {
		defer completionWG.Done()
		completionDone <- deleteOwnership.complete()
	}()
	select {
	case <-hold.entered:
	case err := <-completionDone:
		t.Fatalf("DELETE completion ended before publication gate: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	for _, client := range []etcdserverpb.KVClient{kvA, kvB} {
		beforeDelete, err := client.Range(ctx, &etcdserverpb.RangeRequest{Key: []byte("key")})
		require.NoError(t, err)
		require.Len(t, beforeDelete.Kvs, 1)
		require.Equal(t, "forwarded", string(beforeDelete.Kvs[0].Value))
		require.Less(t, beforeDelete.Header.Revision, deletion.Start, "successful DELETE allocation remains unpublished")
		_, err = client.Range(ctx, &etcdserverpb.RangeRequest{Key: []byte("key"), Revision: deletion.Start})
		require.Error(t, err)
		require.Equal(t, etcderrors.ErrGRPCFutureRev.Error(), err.Error())
	}
	hold.Release()
	require.NoError(t, <-completionDone)
	completionWG.Wait()
	require.NoError(t, storeA.WaitForRevision(ctx, deletion.Start))
	require.NoError(t, b.store.(*Store).WaitForRevision(ctx, deletion.Start))
	for _, client := range []etcdserverpb.KVClient{kvA, kvB} {
		afterDelete, err := client.Range(ctx, &etcdserverpb.RangeRequest{Key: []byte("key")})
		require.NoError(t, err)
		require.Empty(t, afterDelete.Kvs)
	}
	released, releasedStore, releasedHandle := readyOwner(backend.RevisionToken{})
	peer, releasedKV, followerKV := b, kvA, kvB
	if released == b {
		peer, releasedKV, followerKV = a, kvB, kvA
	}
	followerBaseline := peer.ForwardedRPCCount()
	_, err = followerKV.Put(ctx, &etcdserverpb.PutRequest{Key: []byte("before-release"), Value: []byte("forwarded")})
	require.NoError(t, err)
	require.Greater(t, peer.ForwardedRPCCount(), followerBaseline)
	releasedBaseline := released.ForwardedRPCCount()
	require.NoError(t, released.ReleaseLeadership(ctx))
	require.NoError(t, released.ReleaseLeadership(ctx))
	newOwner, _, _ := readyOwner(releasedHandle.Token)
	require.Same(t, peer, newOwner)
	require.Eventually(t, func() bool {
		d, err := released.revisionController.RoutingInfo(ctx)
		return err == nil && d.State.Active && d.State.Ready && d.State.Open && d.State.Token.Owner == peer.store.(*Store).instanceID
	}, time.Second, 10*time.Millisecond)
	forwardAfterRelease, err := releasedKV.Put(ctx, &etcdserverpb.PutRequest{Key: []byte("after-release"), Value: []byte("forwarded")})
	require.NoError(t, err)
	require.Greater(t, released.ForwardedRPCCount(), releasedBaseline)
	require.NoError(t, releasedStore.WaitForRevision(ctx, forwardAfterRelease.Header.Revision))
}

func testRevisionRuntimeOffline(t *testing.T, parent context.Context, be *postgres.Backend) {
	ctx, cancel := context.WithTimeout(parent, 20*time.Second)
	defer cancel()
	manager := be.RevisionManager().(*postgres.RevisionCoordinator)
	_, err := be.GetControlPool().Exec(ctx, `SET synchronous_commit=off`)
	require.NoError(t, err)
	before, err := manager.LoadRevisionState(ctx)
	require.NoError(t, err)
	err = manager.RunOfflineRevisionMaintenance(ctx, true, func(tx pgx.Tx) (int64, error) {
		var durability string
		require.NoError(t, tx.QueryRow(ctx, `SHOW synchronous_commit`).Scan(&durability))
		require.Equal(t, "on", durability)
		_, err := tx.Exec(ctx, `DELETE FROM kv_latest`)
		require.NoError(t, err)
		return 0, errors.New("injected import failure")
	})
	require.ErrorContains(t, err, "injected import failure")
	after, err := manager.LoadRevisionState(ctx)
	require.NoError(t, err)
	require.False(t, after.Open)
	require.False(t, after.Ready)
	require.Greater(t, after.Token.Epoch, before.Token.Epoch)
	var count int
	require.NoError(t, be.GetPool().QueryRow(ctx, `SELECT count(*) FROM kv_latest`).Scan(&count))
	require.Positive(t, count)
	path := t.TempDir() + "/restore.db"
	snap, err := be.GetSnapshot(ctx)
	require.NoError(t, err)
	_, err = snapshot.Export(ctx, snap.(snapshot.Source), path, snapshot.ExportOptions{MemberID: 1, RaftTerm: 1})
	require.NoError(t, err)
	require.NoError(t, snap.Close())
	restorer := snapshot.NewRestorer(be.GetPool(), snapshot.RestoreOptions{Force: true, ConfirmOffline: true})
	dry := snapshot.NewRestorer(nil, snapshot.RestoreOptions{DryRun: true})
	require.NoError(t, dry.Restore(ctx, path))
	refused := snapshot.NewRestorer(be.GetPool(), snapshot.RestoreOptions{Force: true})
	require.ErrorIs(t, refused.Restore(ctx, path), backend.ErrRevisionOfflineRequired)
	require.NoError(t, restorer.Restore(ctx, path))
	restored, err := manager.LoadRevisionState(ctx)
	require.NoError(t, err)
	require.False(t, restored.Open)
	require.GreaterOrEqual(t, restored.VisibleRevision, after.ReservedThrough)
}

type unknownCommittedPreparation struct{ backend.PreparedRevisionTxn }

func (unknownCommittedPreparation) TransactionOutcome() backend.TransactionOutcome {
	return backend.RevisionOutcomeUnknown
}

type revisionRetryBackend struct {
	*postgres.Backend
	handle               RevisionRuntimeHandle
	attempts, prefetches int
	outcomes             []backend.TransactionOutcome
	revisions            []int64
}

type revisionSegmentBackend struct {
	*postgres.Backend
	store    *Store
	attempts []*revisionOrderAttempt
}

func (b *revisionSegmentBackend) BeginRevisionPreparation(ctx context.Context, token backend.RevisionToken, limits backend.RevisionPreparationLimits) (backend.PreparedRevisionTxn, error) {
	attempt := &revisionOrderAttempt{index: len(b.attempts), prepareToken: token, visibleBefore: b.store.SafeRevision()}
	b.attempts = append(b.attempts, attempt)
	tx, err := b.Backend.BeginRevisionPreparation(ctx, token, limits)
	if err != nil {
		attempt.err, attempt.returned, attempt.outcome = err, true, fixtureBeginOutcome(err)
		return nil, err
	}
	return &revisionSegmentPreparation{PreparedRevisionTxn: tx, attempt: attempt}, nil
}

type revisionSegmentPreparation struct {
	backend.PreparedRevisionTxn
	attempt *revisionOrderAttempt
}

func (t *revisionSegmentPreparation) CommitBatch(ctx context.Context, req *backend.CommitBatchRequest) (*backend.CommitBatchResult, error) {
	t.attempt.commitCalls++
	t.attempt.commitEntered = true
	t.attempt.requestToken = req.RevisionToken
	for _, event := range req.Events {
		t.attempt.keys = append(t.attempt.keys, string(event.Key))
		t.attempt.lastRevision = max(t.attempt.lastRevision, event.Revision)
	}
	result, err := t.PreparedRevisionTxn.CommitBatch(ctx, req)
	t.attempt.result, t.attempt.err = result, err
	if result != nil {
		copyResult := *result
		t.attempt.result = &copyResult
	}
	t.attempt.outcome, t.attempt.returned = t.TransactionOutcome(), true
	return result, err
}

func (b *revisionRetryBackend) BeginRevisionPreparation(ctx context.Context, token backend.RevisionToken, limits backend.RevisionPreparationLimits) (backend.PreparedRevisionTxn, error) {
	b.attempts++
	tx, err := b.Backend.BeginRevisionPreparation(ctx, token, limits)
	if err != nil {
		return nil, err
	}
	return &revisionRetryPreparation{PreparedRevisionTxn: tx, backend: b, limits: limits}, nil
}

type revisionRetryPreparation struct {
	backend.PreparedRevisionTxn
	backend *revisionRetryBackend
	limits  backend.RevisionPreparationLimits
}

// BatchGetLatestEvents interleaves a write to the prefetched key after the
// first attempt has allocated and read, so that attempt must abort and retry.
func (t *revisionRetryPreparation) BatchGetLatestEvents(ctx context.Context, keys [][]byte) (map[string]*backend.Event, error) {
	t.backend.prefetches++
	events, err := t.PreparedRevisionTxn.BatchGetLatestEvents(ctx, keys)
	if err != nil || t.backend.prefetches != 1 {
		return events, err
	}
	b := t.backend
	// The outer queue owns an earlier unfinished revision: acknowledge the
	// transferred child allocation, but visibility must wait for the outer retry.
	_, ownership, err := runFixtureRevision(ctx, b.handle, true, nil, func(ctx context.Context) (fixtureRevisionTxn, error) {
		return b.Backend.BeginRevisionPreparation(ctx, b.handle.Token, t.limits)
	}, func(ctx context.Context, raw fixtureRevisionTxn, revision int64) (any, error) {
		result, err := raw.(backend.PreparedRevisionTxn).CommitBatch(ctx, &backend.CommitBatchRequest{RevisionToken: b.handle.Token, Events: []backend.EventWrite{{Key: []byte("retry-key"), Value: []byte("interleaved"), Revision: revision, ModRevision: revision, CreateRevision: revision, Version: 1}}})
		if err != nil && result != nil {
			return nil, fmt.Errorf("failed fixture write returned a result: %v", err)
		}
		return result, err
	})
	if ownership != nil {
		defer ownership.retire()
	}
	if err != nil {
		return nil, err
	}
	if err := ownership.complete(); err != nil {
		return nil, err
	}
	return events, nil
}
func (t *revisionRetryPreparation) CommitBatch(ctx context.Context, req *backend.CommitBatchRequest) (*backend.CommitBatchResult, error) {
	t.backend.revisions = append(t.backend.revisions, req.Events[0].Revision)
	result, err := t.PreparedRevisionTxn.CommitBatch(ctx, req)
	t.backend.outcomes = append(t.backend.outcomes, t.TransactionOutcome())
	return result, err
}

// testRuntimeFollowerWatchFence creates a watch on the follower and requires
// every write, on either instance, to reach it through the follower's tailer.
func testRuntimeFollowerWatchFence(t *testing.T, ctx context.Context, a, b *Server, kvA, kvB etcdserverpb.KVClient, watchB etcdserverpb.WatchClient) {
	t.Helper()
	leader, err := a.revisionController.RoutingInfo(ctx)
	require.NoError(t, err)
	require.Equal(t, a.store.(*Store).instanceID, leader.State.Token.Owner, "the first server leads")
	first, err := kvA.Put(ctx, &etcdserverpb.PutRequest{Key: []byte("follower-watch/0"), Value: []byte("before")})
	require.NoError(t, err)
	streamCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	stream, err := watchB.Watch(streamCtx)
	require.NoError(t, err)
	require.NoError(t, stream.Send(&etcdserverpb.WatchRequest{RequestUnion: &etcdserverpb.WatchRequest_CreateRequest{CreateRequest: &etcdserverpb.WatchCreateRequest{
		Key: []byte("follower-watch/"), RangeEnd: []byte("follower-watch0"), StartRevision: first.Header.Revision}}}))
	want := map[int64]bool{first.Header.Revision: true}
	for i, kv := range []etcdserverpb.KVClient{kvB, kvA} {
		put, err := kv.Put(ctx, &etcdserverpb.PutRequest{Key: fmt.Appendf(nil, "follower-watch/%d", i+1), Value: []byte("after")})
		require.NoError(t, err)
		want[put.Header.Revision] = true
	}
	created := false
	for len(want) > 0 {
		resp, err := stream.Recv()
		require.NoError(t, err, "follower watch create must be answered")
		require.False(t, resp.Canceled, "follower watch canceled: %s", resp.CancelReason)
		created = created || resp.Created
		for _, ev := range resp.Events {
			delete(want, ev.Kv.ModRevision)
		}
	}
	require.True(t, created)
}

// testRuntimeRangeDeleteOrdering races a range delete against Puts that
// create new keys inside its range. Revision order is the history: a key
// put at or below the delete's revision must be gone afterwards, and one put
// above it must survive.
func testRuntimeRangeDeleteOrdering(t *testing.T, ctx context.Context, kv etcdserverpb.KVClient) {
	t.Helper()
	const rounds, writers = 150, 8
	type put struct {
		key string
		rev int64
	}
	var violations []string
	for round := range rounds {
		prefix := fmt.Sprintf("rangeorder/%03d/", round)
		rangeEnd := []byte(prefix[:len(prefix)-1] + "0") // the prefix with its trailing '/' incremented
		puts := make([]put, writers)
		var deleted *etcdserverpb.DeleteRangeResponse
		var wg sync.WaitGroup
		start := make(chan struct{})
		for i := range writers {
			wg.Go(func() {
				<-start
				key := fmt.Sprintf("%s%02d", prefix, i)
				resp, err := kv.Put(ctx, &etcdserverpb.PutRequest{Key: []byte(key), Value: []byte("v")})
				if assert.NoError(t, err) {
					puts[i] = put{key, resp.Header.Revision}
				}
			})
		}
		wg.Go(func() {
			<-start
			resp, err := kv.DeleteRange(ctx, &etcdserverpb.DeleteRangeRequest{Key: []byte(prefix), RangeEnd: rangeEnd})
			if assert.NoError(t, err) {
				deleted = resp
			}
		})
		close(start)
		wg.Wait()
		require.NotNil(t, deleted)
		left, err := kv.Range(ctx, &etcdserverpb.RangeRequest{Key: []byte(prefix), RangeEnd: rangeEnd})
		require.NoError(t, err)
		alive := map[string]bool{}
		for _, kvp := range left.Kvs {
			alive[string(kvp.Key)] = true
		}
		deleteRev := deleted.Header.Revision
		for _, p := range puts {
			if p.rev <= deleteRev && alive[p.key] {
				violations = append(violations, fmt.Sprintf("round %d: %s put at %d survived delete at %d (deleted %d)", round, p.key, p.rev, deleteRev, deleted.Deleted))
			}
			if p.rev > deleteRev && !alive[p.key] {
				violations = append(violations, fmt.Sprintf("round %d: %s put at %d lost to delete at %d", round, p.key, p.rev, deleteRev))
			}
		}
	}
	require.Empty(t, violations)
}

// testRuntimeConcurrentCAS runs compare-and-swap from many clients on a few
// keys. Each success must build on the value it compared: a key's final
// version is one more than its successful swaps.
func testRuntimeConcurrentCAS(t *testing.T, ctx context.Context, kv etcdserverpb.KVClient) {
	t.Helper()
	const keys, clients, attempts = 4, 32, 40
	for k := range keys {
		_, err := kv.Put(ctx, &etcdserverpb.PutRequest{Key: fmt.Appendf(nil, "cas-stress/%d", k), Value: []byte("seed")})
		require.NoError(t, err)
	}
	var successes [keys]atomic.Int64
	var wg sync.WaitGroup
	for c := range clients {
		wg.Go(func() {
			key := fmt.Appendf(nil, "cas-stress/%d", c%keys)
			for range attempts {
				got, err := kv.Range(ctx, &etcdserverpb.RangeRequest{Key: key})
				if !assert.NoError(t, err) || !assert.Len(t, got.Kvs, 1) {
					return
				}
				resp, err := kv.Txn(ctx, &etcdserverpb.TxnRequest{
					Compare: []*etcdserverpb.Compare{{Key: key, Target: etcdserverpb.Compare_MOD, Result: etcdserverpb.Compare_EQUAL,
						TargetUnion: &etcdserverpb.Compare_ModRevision{ModRevision: got.Kvs[0].ModRevision}}},
					Success: []*etcdserverpb.RequestOp{{Request: &etcdserverpb.RequestOp_RequestPut{RequestPut: &etcdserverpb.PutRequest{Key: key, Value: fmt.Appendf(nil, "c%d", c)}}}},
				})
				if !assert.NoError(t, err) {
					return
				}
				if resp.Succeeded {
					successes[c%keys].Add(1)
				}
			}
		})
	}
	wg.Wait()
	for k := range keys {
		got, err := kv.Range(ctx, &etcdserverpb.RangeRequest{Key: fmt.Appendf(nil, "cas-stress/%d", k)})
		require.NoError(t, err)
		require.Len(t, got.Kvs, 1)
		require.Positive(t, successes[k].Load())
		require.Equal(t, 1+successes[k].Load(), got.Kvs[0].Version, "key %d: every successful swap must build on the last", k)
	}
}

// requireSharedGuardUse checks that the group's point writes took the epoch
// guard in shared mode.
func requireSharedGuardUse(t *testing.T, s *Server) {
	t.Helper()
	require.Positive(t, s.commandQueue.metrics.sharedGuardBatches.Load(), "the shared guard was never taken")
}

// testRuntimeSharedCompactionGuard holds the epoch row FOR SHARE, as an open
// write batch does, and runs every compaction metadata operation: none may
// wait for it. A takeover's epoch UPDATE must still wait for each shared
// metadata operation.
func testRuntimeSharedCompactionGuard(t *testing.T, ctx context.Context, store *Store, kv etcdserverpb.KVClient, be *postgres.Backend) {
	for i := range 5 {
		_, err := kv.DeleteRange(ctx, &etcdserverpb.DeleteRangeRequest{Key: []byte("shared-compaction")})
		require.NoError(t, err)
		_, err = kv.Put(ctx, &etcdserverpb.PutRequest{Key: []byte("shared-compaction"), Value: []byte{byte(i)}})
		require.NoError(t, err)
	}
	_, err := kv.DeleteRange(ctx, &etcdserverpb.DeleteRangeRequest{Key: []byte("shared-compaction")})
	require.NoError(t, err)
	after, err := kv.Put(ctx, &etcdserverpb.PutRequest{Key: []byte("shared-compaction-after"), Value: []byte("v")})
	require.NoError(t, err)
	revision := after.Header.Revision // the tombstone is below it
	retainForTest(t, ctx, be, []byte("shared-compaction"), []byte("shared-compaction\x00"), revision)

	batch, err := be.GetPool().Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = batch.Rollback(context.Background()) }()
	_, err = batch.Exec(ctx, `SELECT 1 FROM revision_epoch WHERE id FOR SHARE`)
	require.NoError(t, err)

	for _, op := range []struct {
		name string
		run  func(context.Context) error
	}{
		{"SetCompactedRevision", func(ctx context.Context) error { return store.SetCompactedRevision(ctx, revision) }},
		{"ackCompactedRevision", func(ctx context.Context) error { return store.compactionAcker.ackCompactedRevision(ctx, revision) }},
		{"compactFencedRows", store.compactFencedRows},
		{"cleanupStaleAcks", func(context.Context) error {
			// It logs rather than returns its error; an exclusive guard would
			// wait out the 5 s operation deadline behind the batch.
			begin := time.Now()
			store.compactionAcker.cleanupStaleAcks()
			if elapsed := time.Since(begin); elapsed > 2*time.Second {
				return fmt.Errorf("stale ack cleanup took %s", elapsed)
			}
			return nil
		}},
	} {
		opCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		err := op.run(opCtx)
		cancel()
		require.NoError(t, err, "%s must not wait for a write batch holding the shared guard", op.name)
	}
	var tombstones, puts, deletes int
	count := func() {
		t.Helper()
		require.NoError(t, be.GetPool().QueryRow(ctx, `SELECT (SELECT count(*) FROM kv_latest WHERE key=$1),
			(SELECT count(*) FROM kv_events WHERE key=$1 AND revision<$2 AND event_type=0),
			(SELECT count(*) FROM kv_events WHERE key=$1 AND revision<$2 AND event_type=1)`,
			[]byte("shared-compaction"), revision).Scan(&tombstones, &puts, &deletes))
	}
	count()
	require.Zero(t, tombstones, "the tombstone below the compacted revision is deleted")
	require.Zero(t, puts, "the deleted key's puts are no one's previous value and are deleted")
	require.Positive(t, deletes, "its tombstone events stay until a pass finds its older puts gone")
	// The next pass, revisiting at once, deletes the tombstone events too
	// (also while the batch still holds the shared guard).
	store.fencedRevisitEvery = time.Nanosecond
	require.NoError(t, store.compactFencedRows(ctx))
	store.fencedRevisitEvery = 0
	count()
	require.Zero(t, deletes, "the deleted key's tombstone events follow its puts")
	require.NoError(t, batch.Rollback(ctx))
	if flavor := be.Features(ctx).Flavor; flavor != postgres.PGFlavorVanilla && flavor != postgres.PGFlavorCitus {
		// The takeover probe relies on PostgreSQL's lock_timeout and row-lock
		// queueing; YugabyteDB resolves the conflict by aborting a holder.
		return
	}

	for _, op := range []struct {
		name string
		run  func(context.Context, func()) error
	}{
		{"withSharedRevisionMetadata", func(ctx context.Context, hold func()) error {
			return store.withSharedRevisionMetadata(ctx, "probe_shared_guard", 1, func(postgres.RevisionMetadataSQL) error { hold(); return nil })
		}},
		{"withSharedGuardedMetadata", func(ctx context.Context, hold func()) error {
			return store.withSharedGuardedMetadata(ctx, "ack_compaction", 11, func(context.Context, backend.Txn) error { hold(); return nil })
		}},
	} {
		entered, release, done := make(chan struct{}), make(chan struct{}), make(chan error, 1)
		go func() { // Shutdown: release is closed below on every path.
			done <- op.run(ctx, func() { close(entered); <-release })
		}()
		select {
		case <-entered:
		case <-ctx.Done():
			close(release)
			t.Fatal(ctx.Err())
		}
		takeover, err := be.GetPool().Begin(ctx)
		require.NoError(t, err)
		_, err = takeover.Exec(ctx, `SET LOCAL lock_timeout = '200ms'`)
		require.NoError(t, err)
		_, err = takeover.Exec(ctx, `UPDATE revision_epoch SET counter=counter WHERE id`)
		_ = takeover.Rollback(ctx)
		close(release)
		require.NoError(t, <-done)
		var pgErr *pgconn.PgError
		require.ErrorAs(t, err, &pgErr, "%s: a takeover's epoch UPDATE must wait for it", op.name)
		require.Equal(t, "55P03", pgErr.Code, op.name)
	}
}

// testRuntimeSelectionBackoff makes every fenced selection time out, by holding
// a lock that the selection's AccessShare lock waits for past its statement
// timeout, and checks that the selection batch halves to the minimum, that the
// timeout leaves pooled connections clean, and that success regrows the batch
// to the compaction batch size and leadership gain resets it.
func testRuntimeSelectionBackoff(t *testing.T, ctx context.Context, store *Store, kv etcdserverpb.KVClient, be *postgres.Backend) {
	if flavor := be.Features(ctx).Flavor; flavor != postgres.PGFlavorVanilla && flavor != postgres.PGFlavorCitus {
		// Other flavours run the selection without PostgreSQL settings, so it
		// has no statement timeout to back off from.
		require.Empty(t, store.fencedSelectionGUCs(flavor))
		require.NoError(t, store.compactFencedRows(ctx))
		require.Zero(t, store.compactionSelectionTimeouts.Load())
		return
	}
	for i := range 5 {
		_, err := kv.Put(ctx, &etcdserverpb.PutRequest{Key: []byte("backoff"), Value: []byte{byte(i)}})
		require.NoError(t, err)
	}
	after, err := kv.Put(ctx, &etcdserverpb.PutRequest{Key: []byte("backoff-after"), Value: []byte("v")})
	require.NoError(t, err)
	require.NoError(t, store.SetCompactedRevision(ctx, after.Header.Revision))
	store.compactionStatementTimeout = 50 * time.Millisecond
	// Discover the streams before kv_events is locked.
	require.NoError(t, store.compactFencedRows(ctx))
	requireStreamBatches(t, store, 1000)

	blocker, err := be.GetPool().Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = blocker.Rollback(context.Background()) }()
	_, err = blocker.Exec(ctx, `LOCK TABLE kv_events IN ACCESS EXCLUSIVE MODE`)
	require.NoError(t, err)
	for i, want := range []int{500, 250, 125, 100, 100} {
		err := store.compactFencedRows(ctx)
		require.Error(t, err)
		require.True(t, isStatementTimeoutErr(err), "%v", err)
		requireStreamBatches(t, store, want)
		require.Equal(t, int64(want), store.compactionSelectionBatch.Load(), "exported batch")
		require.Equal(t, int64(i+1), store.compactionSelectionTimeouts.Load(), "exported consecutive timeouts")
	}
	// A lock timeout says nothing about the batch size and keeps it.
	store.compactionLockTimeout, store.compactionStatementTimeout = 20*time.Millisecond, 0
	err = store.compactFencedRows(ctx)
	require.Error(t, err)
	var pgErr *pgconn.PgError
	require.ErrorAs(t, err, &pgErr)
	require.Equal(t, "55P03", pgErr.Code)
	requireStreamBatches(t, store, 100)
	require.Equal(t, int64(5), store.compactionSelectionTimeouts.Load())
	store.compactionLockTimeout, store.compactionStatementTimeout = 0, 50*time.Millisecond
	require.NoError(t, blocker.Rollback(ctx))
	// The fixture holds fewer events than one batch: a fast partial batch
	// says nothing about the cost of a full one and keeps the size (growth
	// is covered by TestNextFencedSelectionBatch).
	for range 3 {
		require.NoError(t, store.compactFencedRows(ctx))
		requireStreamBatches(t, store, 100)
		require.Zero(t, store.compactionSelectionTimeouts.Load())
	}
	// Any other failure keeps the batch as it is.
	for _, stream := range store.fencedStreams {
		stream.batch = 400
	}
	store.compactionWorkMem = "not-a-size"
	err = store.compactFencedRows(ctx)
	require.Error(t, err)
	require.False(t, isCompactionTimeoutErr(err), "%v", err)
	requireStreamBatches(t, store, 400)
	require.Zero(t, store.compactionSelectionTimeouts.Load())
	store.compactionWorkMem = ""
	// No SET LOCAL survives on a pooled connection.
	var conns []*pgxpool.Conn
	defer func() {
		for _, c := range conns {
			c.Release()
		}
	}()
	for range 6 {
		c, err := be.GetPool().Acquire(ctx)
		require.NoError(t, err)
		conns = append(conns, c)
		var sort, timeout string
		require.NoError(t, c.QueryRow(ctx, `SELECT current_setting('enable_incremental_sort'), current_setting('statement_timeout')`).Scan(&sort, &timeout))
		require.Equal(t, "on", sort)
		require.NotEqual(t, "50ms", timeout)
	}
	store.compactionSelectionTimeouts.Store(3)
	store.resetOrphanSweep()
	require.Nil(t, store.fencedStreams)
	require.Zero(t, store.compactionSelectionBatch.Load())
	require.Zero(t, store.compactionSelectionTimeouts.Load())
}

// testRuntimeFencedPassBudget checks that one fenced compaction pass deletes
// batch after batch within its budget, so compaction can keep up with
// ingest, instead of one batch per tick.
func testRuntimeFencedPassBudget(t *testing.T, ctx context.Context, store *Store, kv etcdserverpb.KVClient, be *postgres.Backend) {
	const keys, puts = 20, 600
	for i := range puts {
		_, err := kv.Put(ctx, &etcdserverpb.PutRequest{Key: fmt.Appendf(nil, "budget-%02d", i%keys), Value: []byte{byte(i)}})
		require.NoError(t, err)
	}
	after, err := kv.Put(ctx, &etcdserverpb.PutRequest{Key: []byte("budget-after"), Value: []byte("v")})
	require.NoError(t, err)
	require.NoError(t, store.SetCompactedRevision(ctx, after.Header.Revision))
	retainForTest(t, ctx, be, []byte("budget-"), []byte("budget."), after.Header.Revision)
	left := func() int {
		t.Helper()
		var n int
		require.NoError(t, be.GetPool().QueryRow(ctx, `SELECT count(*) FROM kv_events WHERE key >= $1 AND key < $2 AND revision < $3`, []byte("budget-"), []byte("budget."), after.Header.Revision).Scan(&n))
		return n
	}
	// Ten-event batches: several per partition, so one batch per stream per
	// pass cannot finish.
	store.compactionBatchSize = 10

	// A pass stops at its budget, also within a stream: with each batch
	// slowed to 20 ms and a 50 ms budget, a worker gets through a few
	// batches, not its whole stream (several batches of ten).
	store.compactionInterval = 100 * time.Millisecond
	store.fencedBatchHook = func(_ *fencedStream, phase string) error {
		if phase == "select" {
			time.Sleep(20 * time.Millisecond)
		}
		return nil
	}
	begin := time.Now()
	require.NoError(t, store.compactFencedRows(ctx))
	store.fencedBatchHook = nil
	require.Less(t, time.Since(begin), time.Second, "the pass must end near its budget")
	require.Greater(t, left(), puts-200, "a pass must stop at its budget, also within a stream")

	if flavor := be.Features(ctx).Flavor; flavor == postgres.PGFlavorVanilla && !be.KVEventsRangePartitioned() {
		var partitions int
		require.NoError(t, be.GetPool().QueryRow(ctx, `SELECT count(*) FROM pg_inherits WHERE inhparent = 'public.kv_events'::regclass`).Scan(&partitions))
		require.Positive(t, partitions)
		require.Len(t, store.fencedStreams, partitions, "one stream per kv_events partition")
		for _, stream := range store.fencedStreams {
			require.True(t, strings.HasPrefix(stream.tables.candidateRelation(), `"public"."kv_events_p`), stream.tables.candidateRelation())
		}
	} else if be.KVEventsRangePartitioned() {
		// One stream over the retained partition: tier-0 leaves retire whole.
		require.Len(t, store.fencedStreams, 1)
		require.Equal(t, retainedCompactionTables, store.fencedStreams[0].tables)
	} else {
		require.Len(t, store.fencedStreams, 1)
	}

	// With a budget to spare, one pass deletes batch after batch.
	store.compactionInterval = 10 * time.Second
	begin = time.Now()
	require.NoError(t, store.compactFencedRows(ctx))
	t.Logf("one pass took %s", time.Since(begin))
	// Each key keeps only what kv_latest references: its latest event and
	// that event's previous value.
	require.LessOrEqual(t, left(), 2*keys, "one pass must delete beyond a single batch per stream")
}

// testRuntimeFencedRevisit checks that a stream revisits events that were
// protected when it first examined them, once the compacted revision has
// passed their successors, and that it does not rescan an idle store's
// events below the compacted revision on every pass.
func testRuntimeFencedRevisit(t *testing.T, ctx context.Context, store *Store, kv etcdserverpb.KVClient, be *postgres.Backend) {
	put := func(key string) int64 {
		t.Helper()
		resp, err := kv.Put(ctx, &etcdserverpb.PutRequest{Key: []byte(key), Value: []byte("v")})
		require.NoError(t, err)
		return resp.Header.Revision
	}
	exists := func(revision int64) bool {
		t.Helper()
		var n int
		require.NoError(t, be.GetPool().QueryRow(ctx, `SELECT count(*) FROM kv_events WHERE revision = $1`, revision).Scan(&n))
		return n > 0
	}
	store.compactionInterval = 10 * time.Second
	first := put("revisit")
	c1 := put("revisit-other")
	require.NoError(t, store.SetCompactedRevision(ctx, c1))
	retainForTest(t, ctx, be, []byte("revisit"), []byte("revisit\x00"), c1)
	require.NoError(t, store.compactFencedRows(ctx))
	require.True(t, exists(first), "kv_latest still references the key's only event")

	// The key moves on and the compacted revision passes its next event:
	// first is now no event's needed previous value, but it lies below
	// where every stream has already looked.
	put("revisit")
	put("revisit")
	c2 := put("revisit-other")
	require.NoError(t, store.SetCompactedRevision(ctx, c2))
	retainForTest(t, ctx, be, []byte("revisit"), []byte("revisit\x00"), c2)
	for range 3 {
		require.NoError(t, store.compactFencedRows(ctx))
	}
	// Passes may reuse the map at c1, and a revisit that deleted nothing
	// waits for the revisit interval; past it the stream rewinds and finds
	// first deletable.
	store.fencedRevisitEvery = time.Nanosecond
	for range 2 {
		require.NoError(t, store.compactFencedRows(ctx))
	}
	store.fencedRevisitEvery = 0
	require.False(t, exists(first), "an event protected when first examined must be revisited")
	// The revisit just rewound every stream; let them settle on the tail.
	for range 2 {
		require.NoError(t, store.compactFencedRows(ctx))
	}

	// Idle passes: nothing more to delete, so streams resume where they
	// stopped instead of rescanning from the oldest event every pass.
	for range 3 {
		require.NoError(t, store.compactFencedRows(ctx))
	}
	rewound := 0
	for _, stream := range store.fencedStreams {
		var below int
		require.NoError(t, be.GetPool().QueryRow(ctx, `SELECT count(*) FROM `+stream.tables.candidateRelation()+` WHERE revision < $1`, c2).Scan(&below))
		if below > 0 && stream.revision == 0 {
			rewound++
		}
	}
	require.Zero(t, rewound, "an idle stream must not rewind every pass")
	// Past the revisit interval, it does rewind.
	store.fencedRevisitEvery = time.Nanosecond
	require.NoError(t, store.compactFencedRows(ctx))
	for _, stream := range store.fencedStreams {
		require.Zero(t, stream.revision, "a stream rewinds once the revisit interval has passed")
	}
	store.fencedRevisitEvery = 0
}

// requireStreamBatches checks that every fenced compaction stream's batch is
// want.
func requireStreamBatches(t *testing.T, store *Store, want int) {
	t.Helper()
	require.NotEmpty(t, store.fencedStreams)
	for _, stream := range store.fencedStreams {
		require.Equal(t, want, stream.batch, "stream %s", stream.tables.candidateRelation())
	}
}

// retainForTest moves the tier-0 rows with keys in [start, end) and
// revisions below below into kv_events_retained, as retirement would, on a
// range-partitioned kv_events: row compaction runs there only, and the
// tests of its mechanics need rows to compact. It does nothing on other
// layouts.
func retainForTest(t *testing.T, ctx context.Context, be *postgres.Backend, start, end []byte, below int64) {
	t.Helper()
	if !be.KVEventsRangePartitioned() {
		return
	}
	_, err := be.GetPool().Exec(ctx, `UPDATE kv_events SET tier = 1 WHERE tier = 0 AND key >= $1 AND key < $2 AND revision < $3`, start, end, below)
	require.NoError(t, err)
}

// retainAllForTest is retainForTest for every key.
func retainAllForTest(t *testing.T, ctx context.Context, be *postgres.Backend, below int64) {
	t.Helper()
	if !be.KVEventsRangePartitioned() {
		return
	}
	_, err := be.GetPool().Exec(ctx, `UPDATE kv_events SET tier = 1 WHERE tier = 0 AND revision < $1`, below)
	require.NoError(t, err)
}
