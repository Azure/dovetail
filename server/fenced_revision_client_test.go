// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/Azure/dovetail/backend"
	pb "github.com/Azure/dovetail/proto"
)

func TestFencedRevisionClientBoundToken(t *testing.T) {
	t.Parallel()
	for _, remote := range []bool{false, true} {
		t.Run(map[bool]string{false: "local", true: "remote"}[remote], func(t *testing.T) {
			t.Parallel()
			s, m, token, _ := newFencedTestSequencer(t, 10)
			conn, dial := fencedTestRPC(t, NewFencedRevisionService(s))
			newClient := func(token backend.RevisionToken) FencedRevisionClient {
				var client FencedRevisionClient
				var err error
				if remote {
					client, err = NewRemoteFencedRevisionClient("passthrough:///fenced-test", token, dial...)
				} else {
					client, err = NewLocalFencedRevisionClient(s, token)
				}
				require.NoError(t, err)
				t.Cleanup(func() { require.NoError(t, client.Close()) })
				return client
			}
			old := newClient(token)
			r, err := old.Allocate(t.Context(), 2)
			require.NoError(t, err)
			require.NoError(t, old.Complete(t.Context(), []int64{r.Start + 1}))
			state, err := old.State(t.Context())
			require.NoError(t, err)
			require.Equal(t, int64(100), state.VisibleRevision)
			require.NoError(t, old.Complete(t.Context(), []int64{r.Start}))
			want := fencedTestReplace(t, s, m)
			_, err = old.Allocate(t.Context(), 1)
			require.Error(t, err)
			err = old.Complete(t.Context(), []int64{r.Start})
			require.Error(t, err)
			if remote {
				require.Equal(t, codes.Unavailable, status.Code(err))
			} else {
				require.ErrorIs(t, err, backend.ErrRevisionAdmissionClosed)
			}
			require.Error(t, old.Retire(t.Context()))
			_, err = old.State(t.Context())
			require.ErrorIs(t, err, backend.ErrRevisionAdmissionClosed)
			discovered, err := QueryFencedRevisionState(t.Context(), conn)
			require.NoError(t, err)
			require.Equal(t, want, discovered)
			fresh := newClient(discovered.Token)
			next, err := fresh.Allocate(t.Context(), 1)
			require.NoError(t, err)
			require.Greater(t, next.Start, r.EndExclusive)
			require.NoError(t, fresh.Complete(t.Context(), []int64{next.Start}))
			state, err = fresh.State(t.Context())
			require.NoError(t, err)
			require.True(t, state.Ready)
			require.Equal(t, next.Start, state.VisibleRevision)
		})
	}
}

type fencedMalformedClient struct {
	pb.FencedRevisionServiceClient
	allocation *pb.FencedRevisionAllocateResponse
	state      *pb.FencedRevisionStateResponse
	ack        *pb.FencedRevisionAck
	calls      int
}

func (c *fencedMalformedClient) Allocate(context.Context, *pb.FencedRevisionAllocateRequest, ...grpc.CallOption) (*pb.FencedRevisionAllocateResponse, error) {
	c.calls++
	return c.allocation, nil
}
func (c *fencedMalformedClient) GetState(context.Context, *pb.FencedRevisionStateRequest, ...grpc.CallOption) (*pb.FencedRevisionStateResponse, error) {
	c.calls++
	return c.state, nil
}
func (c *fencedMalformedClient) Complete(context.Context, *pb.FencedRevisionCompleteRequest, ...grpc.CallOption) (*pb.FencedRevisionAck, error) {
	c.calls++
	return c.ack, nil
}
func (c *fencedMalformedClient) RequestRecovery(context.Context, *pb.FencedRevisionRecoveryRequest, ...grpc.CallOption) (*pb.FencedRevisionAck, error) {
	c.calls++
	return c.ack, nil
}

func TestFencedRevisionClientRejectsMalformedReservations(t *testing.T) {
	t.Parallel()
	token := backend.RevisionToken{Epoch: 1, Owner: "owner"}
	tests := []struct {
		name     string
		response *pb.FencedRevisionAllocateResponse
	}{
		{"nil", nil},
		{"version", &pb.FencedRevisionAllocateResponse{ProtocolVersion: 1}},
		{"missing reservation", &pb.FencedRevisionAllocateResponse{ProtocolVersion: 2}},
		{"missing token", &pb.FencedRevisionAllocateResponse{ProtocolVersion: 2, Reservation: &pb.FencedRevisionReservation{Start: 1, EndExclusive: 2}}},
		{"zero token", &pb.FencedRevisionAllocateResponse{ProtocolVersion: 2, Reservation: &pb.FencedRevisionReservation{Token: &pb.FencedRevisionToken{}, Start: 1, EndExclusive: 2}}},
		{"wrong token", &pb.FencedRevisionAllocateResponse{ProtocolVersion: 2, Reservation: &pb.FencedRevisionReservation{Token: &pb.FencedRevisionToken{Epoch: 2, Owner: "owner"}, Start: 1, EndExclusive: 2}}},
		{"negative start", &pb.FencedRevisionAllocateResponse{ProtocolVersion: 2, Reservation: &pb.FencedRevisionReservation{Token: fencedRevisionWireToken(token), Start: -1, EndExclusive: 0}}},
		{"wrong count", &pb.FencedRevisionAllocateResponse{ProtocolVersion: 2, Reservation: &pb.FencedRevisionReservation{Token: fencedRevisionWireToken(token), Start: 1, EndExclusive: 3}}},
		{"overflow", &pb.FencedRevisionAllocateResponse{ProtocolVersion: 2, Reservation: &pb.FencedRevisionReservation{Token: fencedRevisionWireToken(token), Start: math.MaxInt64, EndExclusive: math.MinInt64}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			wire := &fencedMalformedClient{allocation: tt.response}
			client := &RemoteFencedRevisionClient{client: wire, token: token}
			r, err := client.Allocate(t.Context(), 1)
			require.ErrorIs(t, err, backend.ErrRevisionToken)
			require.Zero(t, r)
			require.Equal(t, 1, wire.calls)
		})
	}
}

func TestFencedRevisionClientRejectsMalformedStateAndAck(t *testing.T) {
	t.Parallel()
	token := backend.RevisionToken{Epoch: 1, Owner: "owner"}
	tests := []struct {
		name   string
		mutate func(*pb.FencedRevisionStateResponse)
	}{
		{"version", func(r *pb.FencedRevisionStateResponse) { r.ProtocolVersion = 1 }},
		{"missing", func(r *pb.FencedRevisionStateResponse) { r.State = nil }},
		{"inactive", func(r *pb.FencedRevisionStateResponse) { r.State.Active = false }},
		{"zero token", func(r *pb.FencedRevisionStateResponse) { r.State.Token.Epoch = 0 }},
		{"claim", func(r *pb.FencedRevisionStateResponse) { r.State.Claim.Id = 0 }},
		{"owner", func(r *pb.FencedRevisionStateResponse) { r.State.Claim.Owner = "other" }},
		{"negative floor", func(r *pb.FencedRevisionStateResponse) { r.State.Floor = -1 }},
		{"visible below floor", func(r *pb.FencedRevisionStateResponse) { r.State.VisibleRevision = 0 }},
		{"visible above reserved", func(r *pb.FencedRevisionStateResponse) { r.State.VisibleRevision = 11 }},
		{"reserved overflow", func(r *pb.FencedRevisionStateResponse) { r.State.ReservedThrough = math.MaxInt64 }},
		{"closed ready", func(r *pb.FencedRevisionStateResponse) { r.State.Open = false }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			r := &pb.FencedRevisionStateResponse{ProtocolVersion: 2, State: &pb.FencedRevisionState{Active: true, Token: fencedRevisionWireToken(token),
				Claim: &pb.FencedRevisionClaim{Id: 1, Owner: "owner"}, Open: true, Ready: true, Floor: 1, VisibleRevision: 1, ReservedThrough: 10}}
			tt.mutate(r)
			wire := &fencedMalformedClient{state: r}
			client := &RemoteFencedRevisionClient{client: wire, token: token}
			state, err := client.State(t.Context())
			require.ErrorIs(t, err, backend.ErrRevisionToken)
			require.Zero(t, state)
		})
	}
	for _, ack := range []*pb.FencedRevisionAck{nil, {}, {ProtocolVersion: 2}, {ProtocolVersion: 1, Token: fencedRevisionWireToken(token)}, {ProtocolVersion: 2, Token: &pb.FencedRevisionToken{Epoch: 2, Owner: "owner"}}} {
		wire := &fencedMalformedClient{ack: ack}
		client := &RemoteFencedRevisionClient{client: wire, token: token}
		require.ErrorIs(t, client.Complete(t.Context(), []int64{1}), backend.ErrRevisionToken)
		require.ErrorIs(t, client.Retire(t.Context()), backend.ErrRevisionToken)
	}
}

func TestFencedRevisionClientLimitsAndCredentials(t *testing.T) {
	t.Parallel()
	token := backend.RevisionToken{Epoch: 1, Owner: "owner"}
	_, err := NewRemoteFencedRevisionClient("localhost:1", backend.RevisionToken{})
	require.ErrorIs(t, err, backend.ErrRevisionToken)
	_, err = NewRemoteFencedRevisionClient("localhost:1", token)
	require.Error(t, err, "credentials must be supplied explicitly")
	_, err = NewLocalFencedRevisionClient(nil, token)
	require.Error(t, err)
	wire := &fencedMalformedClient{}
	client := &RemoteFencedRevisionClient{client: wire, token: token}
	_, err = client.Allocate(t.Context(), -1)
	require.ErrorIs(t, err, backend.ErrRevisionLimit)
	require.ErrorIs(t, client.Complete(t.Context(), make([]int64, 4097)), backend.ErrRevisionLimit)
	require.Zero(t, wire.calls, "oversized completion rejected before any RPC, never split")
}

func TestFencedRevisionClientClosedDiscoveryKeepsPrefixToken(t *testing.T) {
	t.Parallel()
	for _, owner := range []string{"next-owner", ""} {
		t.Run(owner, func(t *testing.T) {
			t.Parallel()
			token := backend.RevisionToken{Epoch: 1, Owner: "old-owner"}
			wire := &fencedMalformedClient{state: &pb.FencedRevisionStateResponse{ProtocolVersion: 2,
				State: &pb.FencedRevisionState{Active: true, Token: fencedRevisionWireToken(token),
					Claim: &pb.FencedRevisionClaim{Id: 2, Owner: owner}, Floor: 1, VisibleRevision: 3, ReservedThrough: 10}}}
			client := &RemoteFencedRevisionClient{client: wire, token: token}
			state, err := client.State(t.Context())
			require.NoError(t, err)
			require.False(t, state.Ready)
			require.Equal(t, token, state.Token)
			require.Equal(t, owner, state.Claim.Owner)
		})
	}
}
