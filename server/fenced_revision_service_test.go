// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"errors"
	"math"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"

	"github.com/Azure/dovetail/backend"
	pb "github.com/Azure/dovetail/proto"
)

func fencedTestRPC(t *testing.T, service pb.FencedRevisionServiceServer, options ...grpc.ServerOption) (*grpc.ClientConn, []grpc.DialOption) {
	t.Helper()
	listener := bufconn.Listen(1 << 20)
	s := grpc.NewServer(options...)
	pb.RegisterFencedRevisionServiceServer(s, service)
	done := make(chan struct{})
	// Stop and listener.Close terminate Serve; cleanup joins it.
	go func() { defer close(done); _ = s.Serve(listener) }()
	t.Cleanup(func() { s.Stop(); _ = listener.Close(); <-done })
	dial := []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) })}
	conn, err := grpc.NewClient("passthrough:///fenced-test", dial...)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	return conn, dial
}

func TestFencedRevisionServiceValidation(t *testing.T) {
	t.Parallel()
	s, m, token, _ := newFencedTestSequencer(t, 10)
	conn, _ := fencedTestRPC(t, NewFencedRevisionService(s))
	client := pb.NewFencedRevisionServiceClient(conn)
	tests := []struct {
		name    string
		version uint32
		token   *pb.FencedRevisionToken
		count   uint64
		code    codes.Code
	}{
		{"no version", 0, fencedRevisionWireToken(token), 1, codes.FailedPrecondition},
		{"old version", 1, fencedRevisionWireToken(token), 1, codes.FailedPrecondition},
		{"future version", 3, fencedRevisionWireToken(token), 1, codes.FailedPrecondition},
		{"no token", 2, nil, 1, codes.InvalidArgument},
		{"zero epoch", 2, &pb.FencedRevisionToken{Owner: token.Owner}, 1, codes.InvalidArgument},
		{"no owner", 2, &pb.FencedRevisionToken{Epoch: 1}, 1, codes.InvalidArgument},
		{"stale", 2, &pb.FencedRevisionToken{Epoch: 2, Owner: token.Owner}, 1, codes.Unavailable},
		{"zero count", 2, fencedRevisionWireToken(token), 0, codes.InvalidArgument},
		{"unsigned overflow", 2, fencedRevisionWireToken(token), uint64(math.MaxInt64) + 1, codes.InvalidArgument},
		{"revision overflow", 2, fencedRevisionWireToken(token), math.MaxInt64, codes.InvalidArgument},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := client.Allocate(t.Context(), &pb.FencedRevisionAllocateRequest{ProtocolVersion: tt.version, ExpectedToken: tt.token, Count: tt.count})
			require.Equal(t, tt.code, status.Code(err))
		})
	}
	_, err := client.Complete(t.Context(), &pb.FencedRevisionCompleteRequest{ProtocolVersion: 2, ExpectedToken: fencedRevisionWireToken(token), Revisions: make([]int64, 4097)})
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	_, err = client.Complete(t.Context(), &pb.FencedRevisionCompleteRequest{ProtocolVersion: 2, ExpectedToken: fencedRevisionWireToken(token), Revisions: []int64{101}})
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	_, err = client.RequestRecovery(t.Context(), &pb.FencedRevisionRecoveryRequest{ProtocolVersion: 2, ExpectedToken: fencedRevisionWireToken(token), Reason: 257})
	require.Equal(t, codes.InvalidArgument, status.Code(err), "validate enum before narrowing")
	_, err = client.GetState(t.Context(), &pb.FencedRevisionStateRequest{})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	require.Empty(t, m.reserves)
	require.Empty(t, m.publications)
	state, err := QueryFencedRevisionState(t.Context(), conn)
	require.NoError(t, err)
	require.True(t, state.Ready)
}

func TestFencedRevisionServiceTypedErrors(t *testing.T) {
	t.Parallel()
	tests := []struct {
		err  error
		code codes.Code
	}{
		{backend.ErrRevisionAdmissionClosed, codes.Unavailable},
		{backend.ErrRevisionClaimLost, codes.Unavailable},
		{backend.ErrRevisionFencingInactive, codes.Unavailable},
		{backend.ErrRevisionToken, codes.InvalidArgument},
		{backend.ErrRevisionLimit, codes.InvalidArgument},
		{backend.ErrRevisionOverflow, codes.InvalidArgument},
		{context.Canceled, codes.Canceled},
		{context.DeadlineExceeded, codes.DeadlineExceeded},
		{errors.New("database password must not leak"), codes.Internal},
	}
	for _, tt := range tests {
		err := fencedRevisionStatus(&backend.RevisionOutcomeError{Outcome: backend.RevisionOutcomeUnknown, Err: tt.err})
		require.Equal(t, tt.code, status.Code(err))
		if tt.code == codes.Internal {
			require.NotContains(t, err.Error(), "password")
		}
	}
}

func TestFencedRevisionServiceLostAllocationReply(t *testing.T) {
	t.Parallel()
	s, m, token, events := newFencedTestSequencer(t, 1)
	conn, dial := fencedTestRPC(t, NewFencedRevisionService(s), grpc.UnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		response, err := handler(ctx, req)
		if info.FullMethod == pb.FencedRevisionService_Allocate_FullMethodName && err == nil {
			return nil, status.Error(codes.Unavailable, "simulated lost allocation reply")
		}
		return response, err
	}))
	client, err := NewRemoteFencedRevisionClient("passthrough:///fenced-test", token, dial...)
	require.NoError(t, err)
	defer client.Close()
	r, err := client.Allocate(t.Context(), 2)
	require.Error(t, err)
	require.Zero(t, r)
	state, err := QueryFencedRevisionState(t.Context(), conn)
	require.NoError(t, err)
	require.Equal(t, int64(100), state.VisibleRevision)
	m.mu.Lock()
	require.Equal(t, []int64{1}, m.reserves, "no application retry on lost reply")
	m.mu.Unlock()
	require.NoError(t, client.Retire(t.Context()))
	event := fencedTestEvent(t, events)
	require.Equal(t, token, event.Token)
	require.Equal(t, state.Claim, event.Claim)
	require.Equal(t, FencedRevisionUnknownOutcome, event.Reason)
	state, err = QueryFencedRevisionState(t.Context(), conn)
	require.NoError(t, err)
	require.False(t, state.Ready)
	require.Equal(t, int64(100), state.VisibleRevision)
}

func TestFencedRevisionServiceRemoteCancellationRetiresPublisher(t *testing.T) {
	t.Parallel()
	s, m, token, events := newFencedTestSequencer(t, 10)
	entered := make(chan struct{})
	m.publishHook = func(ctx context.Context, _ int64) error { close(entered); <-ctx.Done(); return ctx.Err() }
	_, dial := fencedTestRPC(t, NewFencedRevisionService(s))
	client, err := NewRemoteFencedRevisionClient("passthrough:///fenced-test", token, dial...)
	require.NoError(t, err)
	defer client.Close()
	_, err = client.Allocate(t.Context(), 1)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- client.Complete(ctx, []int64{101}) }() // cancel terminates RPC
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("publication did not start")
	}
	cancel()
	require.Error(t, <-done)
	require.Equal(t, FencedRevisionUnknownOutcome, fencedTestEvent(t, events).Reason)
	state, _ := s.State(t.Context())
	require.Equal(t, int64(100), state.VisibleRevision)
	require.False(t, state.Ready)
}

func TestFencedRevisionServiceGeneratedWireRoundTrip(t *testing.T) {
	t.Parallel()
	token := &pb.FencedRevisionToken{Epoch: 7, Owner: "incarnation"}
	claim := &pb.FencedRevisionClaim{Id: 9, Owner: token.Owner}
	state := &pb.FencedRevisionState{Active: true, Open: true, Ready: true, Token: token, Claim: claim, Floor: 10, ReservedThrough: 20, VisibleRevision: 15}
	reservation := &pb.FencedRevisionReservation{Token: token, Start: 16, EndExclusive: 18}
	for _, message := range []interface {
		proto.Message
		MarshalVT() ([]byte, error)
		SizeVT() int
	}{
		token, claim, state, reservation,
		&pb.FencedRevisionAllocateRequest{ProtocolVersion: 2, ExpectedToken: token, Count: math.MaxUint64},
		&pb.FencedRevisionAllocateResponse{ProtocolVersion: 2, Reservation: reservation},
		&pb.FencedRevisionCompleteRequest{ProtocolVersion: 2, ExpectedToken: token, Revisions: []int64{16, 17, math.MaxInt64, -1}},
		&pb.FencedRevisionAck{ProtocolVersion: 2, Token: token},
		&pb.FencedRevisionStateRequest{ProtocolVersion: 2},
		&pb.FencedRevisionStateResponse{ProtocolVersion: 2, State: state},
		&pb.FencedRevisionRecoveryRequest{ProtocolVersion: 2, ExpectedToken: token, Reason: pb.FencedRevisionRecoveryReason_FENCED_REVISION_RECOVERY_UNKNOWN_OUTCOME},
		&pb.AllocateRevisionsRequest{Count: 3},
		&pb.AllocateRevisionsResponse{Start: 10, End: 13},
		&pb.MarkCompleteRequest{Revisions: []int64{10, 11, 12}},
		&pb.MarkCompleteResponse{Watermark: 12},
		&pb.GetWatermarkRequest{},
		&pb.GetWatermarkResponse{Watermark: 12},
	} {
		t.Run(string(message.ProtoReflect().Descriptor().Name()), func(t *testing.T) {
			t.Parallel()
			wire, err := message.MarshalVT()
			require.NoError(t, err)
			require.Len(t, wire, message.SizeVT())
			decoded := message.ProtoReflect().New().Interface()
			require.NoError(t, proto.Unmarshal(wire, decoded))
			require.True(t, proto.Equal(message, decoded))
			wire, err = proto.Marshal(message)
			require.NoError(t, err)
			decoded = message.ProtoReflect().New().Interface()
			require.NoError(t, decoded.(interface{ UnmarshalVT([]byte) error }).UnmarshalVT(wire))
			require.True(t, proto.Equal(message, decoded))
		})
	}
}
