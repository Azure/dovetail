// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"net/url"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/backend/postgres"
	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
)

// leaseOwnershipServer starts a fenced server on a disposable database.
func leaseOwnershipServer(t *testing.T, ctx context.Context, opts Options) (*Server, *postgres.Backend, *grpc.ClientConn) {
	t.Helper()
	if testing.Short() {
		t.Skip("requires disposable PostgreSQL")
	}
	dsn := os.Getenv("DOVETAIL_REVISION_TEST_DSN")
	if dsn == "" {
		t.Skip("set DOVETAIL_REVISION_TEST_DSN")
	}
	admin, err := pgx.Connect(ctx, dsn)
	require.NoError(t, err)
	t.Cleanup(func() { _ = admin.Close(context.Background()) })
	name := "lease_owner_" + uuid.NewString()
	_, err = admin.Exec(ctx, "CREATE DATABASE "+pgx.Identifier{name}.Sanitize())
	require.NoError(t, err)
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, _ = admin.Exec(cleanupCtx, "DROP DATABASE "+pgx.Identifier{name}.Sanitize()+" WITH (FORCE)")
	})
	parsed, err := url.Parse(dsn)
	require.NoError(t, err)
	parsed.Path = "/" + name
	be, err := postgres.NewBackend(parsed.String(), postgres.PoolConfig{WriteMaxConns: 6, ReadMaxConns: 6, LeasePoolMaxConns: 2})
	require.NoError(t, err)
	manager, err := postgres.NewRevisionCoordinator(ctx, be.GetControlPool(), backend.RevisionExecutionLimits{MaxStatements: 21, StatementTimeout: 30 * time.Second, IdleTimeout: 30 * time.Second})
	require.NoError(t, err)
	_, err = manager.BootstrapRevisionFencing(ctx, true)
	require.NoError(t, err)
	require.NoError(t, be.RefreshRevisionFencingConnections(true))
	opts.Backend, opts.ListenAddress, opts.NotifyMode, opts.CompactionInterval = be, "127.0.0.1:0", "poll", -1
	opts.WatchSendWorkers, opts.LeaderElection = -1, &LeaderElectionConfig{GRPCAddress: "127.0.0.1:0"}
	s, err := NewServer(&opts)
	require.NoError(t, err)
	require.NoError(t, s.Open(ctx))
	conn, err := grpc.NewClient(s.ListenAddress(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = conn.Close()
		_ = s.Close()
		_ = be.Close()
	})
	return s, be, conn
}

// leasePauseBackend holds the first lease preparation's COMMIT until
// released, after the mutation has allocated and read the lease's keys.
type leasePauseBackend struct {
	*postgres.Backend
	entered, release chan struct{}
	once             sync.Once
}

func (b *leasePauseBackend) BeginLeaseRevisionPreparation(ctx context.Context, token backend.RevisionToken, limits backend.RevisionPreparationLimits) (backend.PreparedRevisionTxn, error) {
	tx, err := b.Backend.BeginLeaseRevisionPreparation(ctx, token, limits)
	if err != nil {
		return nil, err
	}
	return &leasePausePreparation{PreparedRevisionTxn: tx, backend: b}, nil
}

type leasePausePreparation struct {
	backend.PreparedRevisionTxn
	backend *leasePauseBackend
}

func (t *leasePausePreparation) CommitBatch(ctx context.Context, req *backend.CommitBatchRequest) (*backend.CommitBatchResult, error) {
	t.backend.once.Do(func() {
		close(t.backend.entered)
		select {
		case <-t.backend.release:
		case <-ctx.Done():
		}
	})
	return t.PreparedRevisionTxn.CommitBatch(ctx, req)
}

// TestLeaseRevokeKeyOwnership revokes a lease whose key a Txn reads. The
// revoke is held after it allocated its revision L and read the key, before
// it commits the delete. A Txn sent then must not read the key and report a
// revision at or above L at which the key is already deleted. A writing Txn
// (a compare on the key, then a Put of another key) registers the key in the
// command queue, so it waits for the revoke's key ownership and sees the key
// deleted. A read-only Txn (Then Get) registers no keys and answers at the
// visible revision, below L until the revoke completes, so it may read the
// key; either way its view must hold at its header revision.
func TestLeaseRevokeKeyOwnership(t *testing.T) {
	for _, tc := range []struct {
		name    string
		writing bool
	}{{"ReadOnly", false}, {"Writing", true}} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
			defer cancel()
			s, be, conn := leaseOwnershipServer(t, ctx, leaseOwnershipOptions())
			testLeaseRevokeKeyOwnership(t, ctx, s, be, conn, tc.writing)
		})
	}
}

func leaseOwnershipOptions() Options { return Options{} }

func testLeaseRevokeKeyOwnership(t *testing.T, ctx context.Context, s *Server, be *postgres.Backend, conn *grpc.ClientConn, writing bool) {
	t.Helper()
	kv, leases := etcdserverpb.NewKVClient(conn), etcdserverpb.NewLeaseClient(conn)
	key, other := []byte("lease-owner/k"), []byte("lease-owner/j")
	grant, err := leases.LeaseGrant(ctx, &etcdserverpb.LeaseGrantRequest{TTL: 600})
	require.NoError(t, err)
	_, err = kv.Put(ctx, &etcdserverpb.PutRequest{Key: key, Value: []byte("v"), Lease: grant.ID})
	require.NoError(t, err)

	// Run the revoke against a store whose lease preparations pause at
	// COMMIT, sharing the server's command queue, sequencer and observer.
	store := s.store.(*Store)
	pause := &leasePauseBackend{Backend: be, entered: make(chan struct{}), release: make(chan struct{})}
	pausedStore := &Store{backend: pause, revisionController: store.revisionController, revisionObserver: store.revisionObserver, sequenceManager: store.sequenceManager}
	pausedServer := &Server{store: pausedStore, opts: s.opts, clusterInfo: s.clusterInfo, broadcaster: s.broadcaster, commandQueue: s.commandQueue}
	type revokeResult struct {
		revision int64
		err      error
	}
	revoked := make(chan revokeResult, 1)
	go func() {
		revision, err := pausedServer.mutateFencedLeases(ctx, []int64{grant.ID}, false)
		revoked <- revokeResult{revision, err}
	}()
	select {
	case <-pause.entered:
	case <-ctx.Done():
		t.Fatal("revoke never reached COMMIT")
	}

	request := &etcdserverpb.TxnRequest{Success: []*etcdserverpb.RequestOp{{Request: &etcdserverpb.RequestOp_RequestRange{RequestRange: &etcdserverpb.RangeRequest{Key: key}}}}}
	if writing {
		request = &etcdserverpb.TxnRequest{
			Compare: []*etcdserverpb.Compare{{Key: key, Target: etcdserverpb.Compare_CREATE, Result: etcdserverpb.Compare_GREATER,
				TargetUnion: &etcdserverpb.Compare_CreateRevision{CreateRevision: 0}}},
			Success: []*etcdserverpb.RequestOp{{Request: &etcdserverpb.RequestOp_RequestPut{RequestPut: &etcdserverpb.PutRequest{Key: other, Value: []byte("seen")}}}},
			Failure: []*etcdserverpb.RequestOp{{Request: &etcdserverpb.RequestOp_RequestPut{RequestPut: &etcdserverpb.PutRequest{Key: other, Value: []byte("missing")}}}},
		}
	}
	type txnResult struct {
		resp *etcdserverpb.TxnResponse
		err  error
	}
	txned := make(chan txnResult, 1)
	go func() {
		resp, err := kv.Txn(ctx, request)
		txned <- txnResult{resp, err}
	}()
	// Let the Txn run as far as it can while the revoke is held.
	time.Sleep(300 * time.Millisecond)
	close(pause.release)

	r := <-revoked
	require.NoError(t, r.err)
	require.Positive(t, r.revision)
	got := <-txned
	require.NoError(t, got.err)
	sawKey := got.resp.Succeeded
	if !writing {
		sawKey = len(got.resp.Responses[0].GetResponseRange().Kvs) == 1
	}
	at, err := kv.Range(ctx, &etcdserverpb.RangeRequest{Key: key, Revision: got.resp.Header.Revision})
	require.NoError(t, err)
	require.Equal(t, len(at.Kvs) == 1, sawKey, "the Txn's view of the key must hold at its header revision %d (revoke at %d)", got.resp.Header.Revision, r.revision)
	if writing {
		require.False(t, sawKey, "the Txn waited for the revoke's key ownership")
		require.GreaterOrEqual(t, got.resp.Header.Revision, r.revision, "the Txn ran after the revoke")
	}
}

// staleLeaseKeysBackend reports no keys for any lease to reads made before
// the mutation's transaction, as if the key had been attached after them.
type staleLeaseKeysBackend struct{ *postgres.Backend }

func (b *staleLeaseKeysBackend) GetSnapshot(ctx context.Context) (backend.Snapshot, error) {
	snap, err := b.Backend.GetSnapshot(ctx)
	if err != nil {
		return nil, err
	}
	return staleLeaseKeysSnapshot{snap}, nil
}

type staleLeaseKeysSnapshot struct{ backend.Snapshot }

func (staleLeaseKeysSnapshot) GetKeysForLeases(context.Context, []int64) (map[int64][][]byte, error) {
	return map[int64][][]byte{}, nil
}

// TestLeaseRevokeUnownedKey checks that a revoke never deletes a key it does
// not own: one attached to the lease after the keys were read for ownership.
func TestLeaseRevokeUnownedKey(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	s, be, conn := leaseOwnershipServer(t, ctx, leaseOwnershipOptions())
	kv, leases := etcdserverpb.NewKVClient(conn), etcdserverpb.NewLeaseClient(conn)
	key := []byte("lease-owner/unowned")
	grant, err := leases.LeaseGrant(ctx, &etcdserverpb.LeaseGrantRequest{TTL: 600})
	require.NoError(t, err)
	_, err = kv.Put(ctx, &etcdserverpb.PutRequest{Key: key, Value: []byte("v"), Lease: grant.ID})
	require.NoError(t, err)

	store := s.store.(*Store)
	staleStore := &Store{backend: &staleLeaseKeysBackend{Backend: be}, revisionController: store.revisionController, revisionObserver: store.revisionObserver, sequenceManager: store.sequenceManager}
	staleServer := &Server{store: staleStore, opts: s.opts, clusterInfo: s.clusterInfo, broadcaster: s.broadcaster, commandQueue: s.commandQueue}
	_, err = staleServer.mutateFencedLeases(ctx, []int64{grant.ID}, false)
	require.ErrorIs(t, err, errLeaseKeysChanged, "revoke")
	// Expire the lease with the reaper stopped, so only this sub-batch acts.
	s.stopLeaseExpirationWorker()
	_, err = be.GetPool().Exec(ctx, `UPDATE kv_leases SET expires_at = now() - interval '1 minute' WHERE lease_id = $1`, grant.ID)
	require.NoError(t, err)
	_, err = staleServer.mutateFencedLeases(ctx, []int64{grant.ID}, true)
	require.ErrorIs(t, err, errLeaseKeysChanged, "expiry")
	got, err := kv.Range(ctx, &etcdserverpb.RangeRequest{Key: key})
	require.NoError(t, err)
	require.Len(t, got.Kvs, 1, "the unowned key was not deleted")
}
