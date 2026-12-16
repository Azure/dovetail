// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/Azure/dovetail/backend"
	pb "github.com/Azure/dovetail/proto"
)

func TestRevisionDrainPermits(t *testing.T) {
	t.Parallel()
	s, other := &Store{}, &Store{}
	ctx, release, err := s.acquireRevisionOperation(t.Context())
	require.NoError(t, err)
	done := s.stopRevisionOperations()
	_, _, err = s.acquireRevisionOperation(t.Context())
	require.ErrorIs(t, err, backend.ErrRevisionAdmissionClosed)
	_, _, err = other.acquireRevisionOperation(ctx)
	require.ErrorIs(t, err, backend.ErrRevisionAdmissionClosed)
	_, _, err = s.acquireRevisionPermit(t.Context(), true)
	require.ErrorIs(t, err, backend.ErrRevisionAdmissionClosed)
	nested, nestedRelease, err := s.acquireRevisionOperation(ctx)
	require.NoError(t, err)
	require.Equal(t, ctx, nested)
	nestedRelease()
	require.NoError(t, ctx.Err())
	select {
	case <-done:
		t.Fatal("nested release drained live outer operation")
	default:
	}
	release()
	release()
	<-done
	_, _, err = s.acquireRevisionOperation(ctx)
	require.Error(t, err)
	cleanup, endCleanup, err := s.acquireRevisionPermit(t.Context(), true)
	require.NoError(t, err)
	require.True(t, s.revisionOperationAllowed(cleanup))
	_, _, err = s.acquireRevisionOperation(t.Context())
	require.ErrorIs(t, err, backend.ErrRevisionAdmissionClosed)
	endCleanup()
}

func TestRevisionDrainGraceAndCancellation(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s := &Store{}
		ctx, release, err := s.acquireRevisionOperation(t.Context())
		require.NoError(t, err)
		defer release()
		start := time.Now()
		require.ErrorIs(t, s.drainRevisionOperations(), ErrDrainTimeout)
		require.Equal(t, revisionDrainGrace, time.Since(start))
		require.NoError(t, ctx.Err(), "waiting itself must not cancel an admitted operation")
		s.cancelRevisionOperations()
		require.ErrorIs(t, ctx.Err(), context.Canceled)
		_, _, err = s.acquireRevisionPermit(t.Context(), true)
		require.ErrorIs(t, err, backend.ErrRevisionAdmissionClosed, "cancellation is not proof of completion")
		release()
		require.NoError(t, s.drainRevisionOperations())
	})
}

func TestServerAndStoreCloseDrainBeforeCancel(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		store := &Store{}
		s := &Server{store: store}
		store.serverOwner = s
		ctx, release, err := store.acquireRevisionOperation(t.Context())
		require.NoError(t, err)
		var wg sync.WaitGroup
		defer func() { release(); wg.Wait() }()
		closed := make(chan error, 2)
		wg.Add(1)
		go func() { defer wg.Done(); closed <- s.Close() }()
		synctest.Wait()
		require.True(t, store.revisionOperationsStopping())
		require.NoError(t, ctx.Err())
		require.False(t, store.closed.Load())
		time.Sleep(20 * time.Millisecond)
		require.NoError(t, ctx.Err())
		wg.Add(1)
		go func() { defer wg.Done(); closed <- store.Close() }()
		release()
		require.NoError(t, <-closed)
		require.NoError(t, <-closed)
		require.True(t, store.closed.Load())
	})
}

func TestDrainPreservesMetadataUnknown(t *testing.T) {
	t.Parallel()
	m := newControllerTestManager()
	c, err := NewRevisionController(m, controllerTestOptions())
	require.NoError(t, err)
	defer c.Close()
	s := &Store{revisionController: c}
	client := &runtimeCleanupClient{}
	h := RevisionRuntimeHandle{Token: backend.RevisionToken{Epoch: 1, Owner: "original"}, Client: client, Context: t.Context()}
	ctx := context.WithValue(t.Context(), revisionRuntimeContextKey{}, h)
	cause := &backend.RevisionOutcomeError{Outcome: backend.RevisionOutcomeUnknown, Err: errors.New("lost COMMIT reply")}
	err = s.withRevisionMetadataOperation(ctx, "drain_probe", func(ctx context.Context, token backend.RevisionToken) error {
		s.stopRevisionOperations()
		require.Equal(t, h.Token, token)
		require.NoError(t, ctx.Err())
		return cause
	})
	require.ErrorIs(t, err, cause)
	require.Equal(t, 1, client.retirements)
	require.NoError(t, s.drainRevisionOperations())
}

func TestDrainingCompletionRPCAdmission(t *testing.T) {
	t.Parallel()
	s := &Server{store: &Store{}}
	s.closed.Store(true)
	for _, method := range []string{pb.FencedRevisionService_Complete_FullMethodName, pb.FencedRevisionService_GetState_FullMethodName, pb.FencedRevisionService_RequestRecovery_FullMethodName, pb.FencedRevisionService_Allocate_FullMethodName} {
		called := false
		_, err := s.errorLoggingUnaryInterceptor(t.Context(), nil, &grpc.UnaryServerInfo{FullMethod: method}, func(context.Context, any) (any, error) { called = true; return nil, nil })
		if method == pb.FencedRevisionService_Allocate_FullMethodName {
			require.Equal(t, codes.Unavailable, status.Code(err))
			require.False(t, called)
		} else {
			require.NoError(t, err)
			require.True(t, called)
		}
	}
	s.requestMu.Lock()
	s.completionsClosed = true
	s.requestMu.Unlock()
	require.False(t, s.admitRequest(pb.FencedRevisionService_Complete_FullMethodName))
	s.requestWG.Wait()
}

func TestDrainingCompletionRPCWire(t *testing.T) {
	t.Parallel()
	seq, _, token, _ := newFencedTestSequencer(t, 10)
	r, err := seq.Allocate(t.Context(), token, 1)
	require.NoError(t, err)
	s := &Server{store: &Store{}}
	s.closed.Store(true)
	conn, _ := fencedTestRPC(t, NewFencedRevisionService(seq), grpc.ChainUnaryInterceptor(s.errorLoggingUnaryInterceptor))
	client := pb.NewFencedRevisionServiceClient(conn)
	_, err = client.Allocate(t.Context(), &pb.FencedRevisionAllocateRequest{ProtocolVersion: 2, ExpectedToken: fencedRevisionWireToken(token), Count: 1})
	require.Equal(t, codes.Unavailable, status.Code(err))
	_, err = client.Complete(t.Context(), &pb.FencedRevisionCompleteRequest{ProtocolVersion: 2, ExpectedToken: fencedRevisionWireToken(token), Revisions: []int64{r.Start}})
	require.NoError(t, err)
	_, err = client.Complete(t.Context(), &pb.FencedRevisionCompleteRequest{ProtocolVersion: 1, ExpectedToken: fencedRevisionWireToken(token), Revisions: []int64{r.Start}})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	s.requestMu.Lock()
	s.completionsClosed = true
	s.requestMu.Unlock()
	_, err = client.GetState(t.Context(), &pb.FencedRevisionStateRequest{ProtocolVersion: 2})
	require.Equal(t, codes.Unavailable, status.Code(err))
	s.requestWG.Wait()
}

func TestRevisionRPCDrainWaitsForBackend(t *testing.T) {
	t.Parallel()
	for _, operation := range []string{"allocate", "complete"} {
		t.Run(operation, func(t *testing.T) {
			t.Parallel()
			seq, manager, token, _ := newFencedTestSequencer(t, 1)
			reservation, err := seq.Allocate(t.Context(), token, 1)
			require.NoError(t, err)
			entered := make(chan context.Context, 1)
			backendDone := make(chan error, 1)
			resume := make(chan struct{})
			var once sync.Once
			release := func() { once.Do(func() { close(resume) }) }
			block := func(ctx context.Context) error {
				entered <- ctx
				select {
				case <-resume:
				case <-ctx.Done():
				}
				err := ctx.Err()
				backendDone <- err
				return err
			}
			if operation == "allocate" {
				manager.reserveHook = func(ctx context.Context, r backend.RevisionReservation) (backend.RevisionReservation, error) {
					return r, block(ctx)
				}
			} else {
				manager.publishHook = func(ctx context.Context, _ int64) error { return block(ctx) }
			}
			store := &Store{}
			s := &Server{store: store}
			store.serverOwner = s
			wire := grpc.NewServer(grpc.ChainUnaryInterceptor(s.errorLoggingUnaryInterceptor))
			s.fencedServer = wire
			pb.RegisterFencedRevisionServiceServer(wire, NewFencedRevisionService(seq))
			listener := bufconn.Listen(1 << 20)
			var wg sync.WaitGroup
			wg.Add(1)
			go func() { defer wg.Done(); _ = wire.Serve(listener) }()
			defer func() { release(); wire.Stop(); listener.Close(); wg.Wait() }()
			conn, err := grpc.NewClient("passthrough:///drain", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
			require.NoError(t, err)
			defer conn.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			client := pb.NewFencedRevisionServiceClient(conn)
			rpcDone, closeDone := make(chan error, 1), make(chan error, 1)
			wg.Add(1)
			go func() {
				defer wg.Done()
				var err error
				if operation == "allocate" {
					_, err = client.Allocate(ctx, &pb.FencedRevisionAllocateRequest{ProtocolVersion: 2, ExpectedToken: fencedRevisionWireToken(token), Count: 1})
				} else {
					_, err = client.Complete(ctx, &pb.FencedRevisionCompleteRequest{ProtocolVersion: 2, ExpectedToken: fencedRevisionWireToken(token), Revisions: []int64{reservation.Start}})
				}
				rpcDone <- err
			}()
			var backendCtx context.Context
			select {
			case backendCtx = <-entered:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			wg.Add(1)
			go func() { defer wg.Done(); closeDone <- s.Close() }()
			require.Eventually(t, store.revisionOperationsStopping, time.Second, time.Millisecond)
			require.NoError(t, backendCtx.Err(), "Close must drain rather than cancel the in-flight backend call")
			_, err = client.Allocate(ctx, &pb.FencedRevisionAllocateRequest{ProtocolVersion: 2, ExpectedToken: fencedRevisionWireToken(token), Count: 1})
			require.Equal(t, codes.Unavailable, status.Code(err))
			_, err = client.GetState(ctx, &pb.FencedRevisionStateRequest{ProtocolVersion: 2})
			require.NoError(t, err, "completion admission remains open during the first wait")
			release()
			// The handler's backend work must succeed; transport Stop may race its
			// already completed reply, so inspect the RPC permit lifetime directly.
			<-rpcDone
			require.NoError(t, <-closeDone)
			require.NoError(t, <-backendDone)
		})
	}
}

func TestRevisionDrainSealsAndRereadsCurrentChannel(t *testing.T) {
	t.Parallel()
	for _, expire := range []bool{false, true} {
		t.Run(map[bool]string{false: "release", true: "same deadline expires"}[expire], func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				store := &Store{}
				s := &Server{store: store}
				s.closed.Store(true)
				ctx, cancel := context.WithTimeout(t.Context(), revisionDrainGrace)
				defer cancel()
				first := store.stopRevisionOperations()
				require.NoError(t, waitRevisionDrain(ctx, first))
				time.Sleep(20 * time.Second)
				rpcCtx, release, admitted := s.admitUnaryRequest(t.Context(), pb.FencedRevisionService_Complete_FullMethodName)
				require.True(t, admitted)
				defer func() { release(); s.requestWG.Done() }()
				second := s.sealRevisionCompletionAdmission()
				require.NotEqual(t, first, second)
				_, _, admitted = s.admitUnaryRequest(t.Context(), pb.FencedRevisionService_Complete_FullMethodName)
				require.False(t, admitted)
				select {
				case <-second:
					t.Fatal("second wait missed newly admitted completion")
				default:
				}
				start := time.Now()
				if expire {
					require.ErrorIs(t, waitRevisionDrain(ctx, second), ErrDrainTimeout)
					require.Equal(t, 10*time.Second, time.Since(start))
					store.cancelRevisionOperations()
					require.ErrorIs(t, rpcCtx.Err(), context.Canceled)
					_, _, err := store.acquireRevisionPermit(t.Context(), true)
					require.Error(t, err)
				} else {
					release()
					require.NoError(t, waitRevisionDrain(ctx, second))
				}
			})
		})
	}
}

type drainLeaseBackend struct {
	backend.Backend
	backend.RevisionBackend
	tx *drainLeaseTxn
}

func (b *drainLeaseBackend) BeginLeaseFenced(context.Context, backend.RevisionToken, backend.RevisionExecutionLimits) (backend.PipelinedTxn, error) {
	return b.tx, nil
}

type drainLeaseTxn struct {
	backend.PipelinedTxn
	rolled bool
}

func (t *drainLeaseTxn) Rollback() error { t.rolled = true; return nil }

func TestFencedBeginLeaseRequiresOuterPermit(t *testing.T) {
	t.Parallel()
	store := &Store{revisionController: &RevisionController{}}
	_, err := store.BeginLease(t.Context())
	require.ErrorIs(t, err, backend.ErrRevisionAdmissionClosed)
	ctx, release, err := store.acquireRevisionOperation(t.Context())
	require.NoError(t, err)
	defer release()
	_, err = (&Store{revisionController: &RevisionController{}}).BeginLease(ctx)
	require.ErrorIs(t, err, backend.ErrRevisionAdmissionClosed)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = store.BeginLease(canceled)
	require.ErrorIs(t, err, backend.ErrRevisionAdmissionClosed)
	physical := &drainLeaseTxn{}
	store.backend = &drainLeaseBackend{tx: physical}
	ctx = context.WithValue(ctx, revisionRuntimeContextKey{}, RevisionRuntimeHandle{Token: backend.RevisionToken{Epoch: 1, Owner: "owner"}, Context: t.Context()})
	done := store.stopRevisionOperations()
	tx, err := store.BeginLease(ctx)
	require.NoError(t, err)
	select {
	case <-done:
		t.Fatal("live lease permit was not tracked")
	default:
	}
	require.NoError(t, tx.backendTxn.Rollback())
	require.True(t, physical.rolled)
	select {
	case <-done:
		t.Fatal("rollback must not release the outer permit")
	default:
	}
	release()
	<-done
	_, err = store.BeginLease(ctx)
	require.ErrorIs(t, err, backend.ErrRevisionAdmissionClosed)
}
