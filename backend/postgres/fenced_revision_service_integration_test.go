// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres_test

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/backend/postgres"
	pb "github.com/Azure/dovetail/proto"
	"github.com/Azure/dovetail/server"
)

// Opt-in only: the fixture owns a UUID schema and never starts containers or
// activates production. The control pool is separate from the writer pool.
func TestFencedRevisionServiceIntegrationTakeover(t *testing.T) {
	t.Parallel()
	b, pool, prefix := postgres.NewRevisionFencingTestBackend(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	_, err := pool.Exec(ctx, `
		CREATE TABLE cluster_leader (id BOOLEAN PRIMARY KEY CHECK(id),instance_id TEXT NOT NULL,grpc_address TEXT NOT NULL,acquired_at TIMESTAMPTZ NOT NULL DEFAULT now(),heartbeat_at TIMESTAMPTZ NOT NULL DEFAULT now());
		CREATE TABLE kv_compaction (id INTEGER PRIMARY KEY CHECK(id=1),compacted_revision BIGINT NOT NULL,updated_at TIMESTAMPTZ NOT NULL DEFAULT now());
		INSERT INTO kv_compaction VALUES(1,0,now());`)
	require.NoError(t, err)
	config := pool.Config().Copy()
	config.MaxConns = 2
	control, err := pgxpool.NewWithConfig(ctx, config)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.Zero(t, control.Stat().AcquiredConns(), "control connection leak")
		control.Close()
	})
	limits := backend.RevisionExecutionLimits{MaxStatements: 100, StatementTimeout: 3 * time.Second, IdleTimeout: 5 * time.Second}
	manager, err := postgres.NewRevisionCoordinator(ctx, control, limits)
	require.NoError(t, err)
	bootstrap, err := manager.BootstrapRevisionFencing(ctx, true)
	require.NoError(t, err)
	require.True(t, bootstrap.Active)
	require.NoError(t, b.RefreshRevisionFencingConnections(true))
	events := make(chan server.FencedRevisionRecoveryRequest, 2)
	seq, err := server.NewFencedRevisionSequencer(manager, server.FencedRevisionSequencerOptions{
		StuckWatermarkTimeout: time.Minute,
		OnRecoveryRequest:     func(event server.FencedRevisionRecoveryRequest) { events <- event },
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, seq.Close()) })
	activate := func(claim backend.RevisionClaim) backend.RevisionReservation {
		t.Helper()
		reservation, err := manager.ActivateRevisionEpoch(ctx, claim, 10)
		require.NoError(t, err)
		state, err := manager.LoadRevisionState(ctx)
		require.NoError(t, err)
		require.False(t, state.Ready)
		require.NoError(t, seq.InstallTerm(ctx, state, reservation))
		require.NoError(t, seq.MarkReady(ctx, claim, reservation.Token))
		return reservation
	}
	claimA, err := manager.ClaimRevisionLeadership(ctx, prefix+"A", "bufconn", time.Minute)
	require.NoError(t, err)
	a := activate(claimA)
	listener := bufconn.Listen(1 << 20)
	rpcServer := grpc.NewServer()
	pb.RegisterFencedRevisionServiceServer(rpcServer, server.NewFencedRevisionService(seq))
	done := make(chan struct{})
	// Cleanup Stop/Close terminates and joins the only test server worker.
	go func() { defer close(done); _ = rpcServer.Serve(listener) }()
	t.Cleanup(func() { rpcServer.Stop(); _ = listener.Close(); <-done })
	newClient := func(token backend.RevisionToken) *server.RemoteFencedRevisionClient {
		t.Helper()
		client, err := server.NewRemoteFencedRevisionClient("passthrough:///revision-integration", token,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, client.Close()) })
		return client
	}
	oldClient := newClient(a.Token)
	oldRange, err := oldClient.Allocate(ctx, 12) // Exercise exact durable extension.
	require.NoError(t, err)
	require.Equal(t, a.Start, oldRange.Start)
	require.Equal(t, a.EndExclusive+2, oldRange.EndExclusive)
	oldTx, err := b.BeginFenced(ctx, a.Token, limits)
	require.NoError(t, err)
	defer oldTx.Rollback()
	key := []byte(prefix + "K")
	oldRequest := &backend.CommitBatchRequest{RevisionToken: a.Token, Events: []backend.EventWrite{{
		Key: key, Value: []byte("old"), Revision: oldRange.Start, ModRevision: oldRange.Start, CreateRevision: oldRange.Start, Version: 1,
	}}}
	// BEGIN has not acquired the epoch mutation guard. A new activation must
	// fence this prepared request before it can mutate either table.
	require.NoError(t, oldClient.Retire(ctx))
	select {
	case event := <-events:
		require.Equal(t, claimA, event.Claim)
		require.Equal(t, a.Token, event.Token)
		require.NoError(t, manager.CloseRevisionAdmission(ctx, event.Claim))
	case <-ctx.Done():
		t.Fatal("missing recovery request")
	}
	require.NoError(t, manager.ReleaseRevisionLeadership(ctx, claimA))
	claimB, err := manager.ClaimRevisionLeadership(ctx, prefix+"B", "bufconn", time.Minute)
	require.NoError(t, err)
	newReservation := activate(claimB)
	require.Equal(t, oldRange.EndExclusive, newReservation.Start)
	_, err = oldTx.CommitBatch(ctx, oldRequest)
	require.ErrorIs(t, err, backend.ErrRevisionAdmissionClosed)
	require.Equal(t, backend.RevisionOutcomeAborted, oldTx.(backend.RevisionOutcomeTxn).TransactionOutcome())
	var rows int64
	require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM kv_events`).Scan(&rows))
	require.Zero(t, rows)
	require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM kv_latest`).Scan(&rows))
	require.Zero(t, rows)
	freshClient := newClient(newReservation.Token)
	r, err := freshClient.Allocate(ctx, 1)
	require.NoError(t, err)
	require.Equal(t, newReservation.Start, r.Start)
	freshTx, err := b.BeginFenced(ctx, r.Token, limits)
	require.NoError(t, err)
	defer freshTx.Rollback()
	result, err := freshTx.CommitBatch(ctx, &backend.CommitBatchRequest{RevisionToken: r.Token, Events: []backend.EventWrite{{
		Key: key, Value: []byte("new"), Revision: r.Start, ModRevision: r.Start, CreateRevision: r.Start, Version: 1,
	}}})
	require.NoError(t, err)
	require.Equal(t, r.Start, result.MaxRevision)
	require.NoError(t, freshClient.Complete(ctx, []int64{r.Start}))
	durable, err := manager.LoadRevisionState(ctx)
	require.NoError(t, err)
	require.Equal(t, r.Start, durable.VisibleRevision)
	local, err := freshClient.State(ctx)
	require.NoError(t, err)
	require.Equal(t, durable, local)
	require.True(t, durable.Ready)
	for _, err := range []error{oldClient.Complete(ctx, []int64{oldRange.Start}), oldClient.Retire(ctx)} {
		require.Equal(t, codes.Unavailable, status.Code(err))
	}
	_, err = oldClient.Allocate(ctx, 1)
	require.Equal(t, codes.Unavailable, status.Code(err))
	after, err := manager.LoadRevisionState(ctx)
	require.NoError(t, err)
	require.Equal(t, durable, after, "old client cannot retire or advance replacement")
	var revision int64
	require.NoError(t, pool.QueryRow(ctx, `SELECT revision FROM kv_latest WHERE key=$1`, key).Scan(&revision))
	require.Equal(t, r.Start, revision)
}
