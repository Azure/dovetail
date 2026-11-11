// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"errors"
	"math"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/Azure/dovetail/backend"
	pb "github.com/Azure/dovetail/proto"
)

const FencedRevisionProtocolVersion uint32 = 2

// FencedRevisionService is registered only by its caller. It starts no listener
// and does not alter legacy service registration or transport credentials.
type FencedRevisionService struct {
	pb.UnimplementedFencedRevisionServiceServer
	sequencer *FencedRevisionSequencer
}

func NewFencedRevisionService(sequencer *FencedRevisionSequencer) *FencedRevisionService {
	return &FencedRevisionService{sequencer: sequencer}
}

func fencedRevisionWireToken(token backend.RevisionToken) *pb.FencedRevisionToken {
	return &pb.FencedRevisionToken{Epoch: token.Epoch, Owner: token.Owner}
}

func fencedRevisionDomainToken(token *pb.FencedRevisionToken) backend.RevisionToken {
	return backend.RevisionToken{Epoch: token.GetEpoch(), Owner: token.GetOwner()}
}

func fencedRevisionRequest(version uint32, token *pb.FencedRevisionToken) (backend.RevisionToken, error) {
	if version != FencedRevisionProtocolVersion {
		return backend.RevisionToken{}, status.Error(codes.FailedPrecondition, "revision protocol version must be 2")
	}
	t := fencedRevisionDomainToken(token)
	if !t.Valid() {
		return t, status.Error(codes.InvalidArgument, backend.ErrRevisionToken.Error())
	}
	return t, nil
}

func fencedRevisionStatus(err error) error {
	if err == nil {
		return nil
	}
	code := codes.Internal
	switch {
	case errors.Is(err, context.Canceled):
		code = codes.Canceled
	case errors.Is(err, context.DeadlineExceeded):
		code = codes.DeadlineExceeded
	case errors.Is(err, backend.ErrRevisionAdmissionClosed), errors.Is(err, backend.ErrRevisionClaimLost), errors.Is(err, backend.ErrRevisionFencingInactive):
		code = codes.Unavailable
	case errors.Is(err, backend.ErrRevisionLimit), errors.Is(err, backend.ErrRevisionToken), errors.Is(err, backend.ErrRevisionOverflow), errors.Is(err, backend.ErrRevisionFencingRequired):
		code = codes.InvalidArgument
	case errors.Is(err, backend.ErrRevisionHorizon):
		code = codes.ResourceExhausted
	}
	// SQL details stay below the service boundary; no duplicate logging here.
	if code == codes.Internal {
		return status.Error(code, "revision manager operation failed")
	}
	return status.Error(code, err.Error())
}

func (s *FencedRevisionService) Allocate(ctx context.Context, request *pb.FencedRevisionAllocateRequest) (*pb.FencedRevisionAllocateResponse, error) {
	token, err := fencedRevisionRequest(request.GetProtocolVersion(), request.GetExpectedToken())
	if err != nil {
		return nil, err
	}
	if request.Count == 0 || request.Count > math.MaxInt64 {
		return nil, fencedRevisionStatus(backend.ErrRevisionLimit)
	}
	r, err := s.sequencer.Allocate(ctx, token, int64(request.Count))
	if err != nil {
		return nil, fencedRevisionStatus(err)
	}
	return &pb.FencedRevisionAllocateResponse{ProtocolVersion: FencedRevisionProtocolVersion,
		Reservation: &pb.FencedRevisionReservation{Token: fencedRevisionWireToken(r.Token), Start: r.Start, EndExclusive: r.EndExclusive}}, nil
}

func (s *FencedRevisionService) Complete(ctx context.Context, request *pb.FencedRevisionCompleteRequest) (*pb.FencedRevisionAck, error) {
	token, err := fencedRevisionRequest(request.GetProtocolVersion(), request.GetExpectedToken())
	if err != nil {
		return nil, err
	}
	if err := s.sequencer.MarkComplete(ctx, token, request.Revisions); err != nil {
		return nil, fencedRevisionStatus(err)
	}
	return &pb.FencedRevisionAck{ProtocolVersion: FencedRevisionProtocolVersion, Token: fencedRevisionWireToken(token)}, nil
}

func (s *FencedRevisionService) GetState(ctx context.Context, request *pb.FencedRevisionStateRequest) (*pb.FencedRevisionStateResponse, error) {
	if request.GetProtocolVersion() != FencedRevisionProtocolVersion {
		return nil, status.Error(codes.FailedPrecondition, "revision protocol version must be 2")
	}
	state, err := s.sequencer.State(ctx)
	if err != nil {
		return nil, fencedRevisionStatus(err)
	}
	return &pb.FencedRevisionStateResponse{ProtocolVersion: FencedRevisionProtocolVersion, State: &pb.FencedRevisionState{
		Active: state.Active, Token: fencedRevisionWireToken(state.Token),
		Claim: &pb.FencedRevisionClaim{Id: state.Claim.ID, Owner: state.Claim.Owner}, Open: state.Open, Ready: state.Ready,
		Floor: state.Floor, ReservedThrough: state.ReservedThrough, VisibleRevision: state.VisibleRevision}}, nil
}

func (s *FencedRevisionService) RequestRecovery(ctx context.Context, request *pb.FencedRevisionRecoveryRequest) (*pb.FencedRevisionAck, error) {
	token, err := fencedRevisionRequest(request.GetProtocolVersion(), request.GetExpectedToken())
	if err != nil {
		return nil, err
	}
	if request.Reason < pb.FencedRevisionRecoveryReason_FENCED_REVISION_RECOVERY_UNKNOWN_OUTCOME || request.Reason > pb.FencedRevisionRecoveryReason_FENCED_REVISION_RECOVERY_COMPLETION_BUDGET {
		return nil, fencedRevisionStatus(backend.ErrRevisionLimit)
	}
	if err := s.sequencer.RequestRecovery(ctx, token, FencedRevisionRecoveryReason(request.Reason)); err != nil {
		return nil, fencedRevisionStatus(err)
	}
	return &pb.FencedRevisionAck{ProtocolVersion: FencedRevisionProtocolVersion, Token: fencedRevisionWireToken(token)}, nil
}
