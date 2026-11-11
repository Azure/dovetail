// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"fmt"
	"math"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/Azure/dovetail/backend"
	pb "github.com/Azure/dovetail/proto"
)

// FencedRevisionClient is bound to a single immutable token. Discovery never
// rebinds a client. After an unknown write/allocation outcome the parent must
// request recovery, not retry allocation or invent a completion.
type FencedRevisionClient interface {
	Allocate(context.Context, int64) (backend.RevisionReservation, error)
	Complete(context.Context, []int64) error
	State(context.Context) (backend.RevisionState, error)
	Retire(context.Context) error
	Close() error
}

type LocalFencedRevisionClient struct {
	sequencer *FencedRevisionSequencer
	token     backend.RevisionToken
}

func NewLocalFencedRevisionClient(sequencer *FencedRevisionSequencer, token backend.RevisionToken) (*LocalFencedRevisionClient, error) {
	if sequencer == nil || !token.Valid() {
		return nil, backend.ErrRevisionToken
	}
	return &LocalFencedRevisionClient{sequencer: sequencer, token: token}, nil
}

func (c *LocalFencedRevisionClient) Allocate(ctx context.Context, count int64) (backend.RevisionReservation, error) {
	return c.sequencer.Allocate(ctx, c.token, count)
}

func (c *LocalFencedRevisionClient) Complete(ctx context.Context, revisions []int64) error {
	return c.sequencer.MarkComplete(ctx, c.token, revisions)
}

func (c *LocalFencedRevisionClient) State(ctx context.Context) (backend.RevisionState, error) {
	s, err := c.sequencer.State(ctx)
	if err == nil && s.Token != c.token {
		return backend.RevisionState{}, backend.ErrRevisionAdmissionClosed
	}
	return s, err
}

func (c *LocalFencedRevisionClient) Retire(ctx context.Context) error {
	return c.sequencer.RequestRecovery(ctx, c.token, FencedRevisionUnknownOutcome)
}

// Close does not own the sequencer or close durable admission.
func (c *LocalFencedRevisionClient) Close() error { return nil }

type RemoteFencedRevisionClient struct {
	conn   *grpc.ClientConn
	client pb.FencedRevisionServiceClient
	token  backend.RevisionToken
}

var _ FencedRevisionClient = (*LocalFencedRevisionClient)(nil)
var _ FencedRevisionClient = (*RemoteFencedRevisionClient)(nil)

// NewRemoteFencedRevisionClient requires caller-supplied transport credentials
// via grpc.DialOption. There is no implicit plaintext fallback, leader watcher,
// rebinding, application retry, or transparent completion splitting.
func NewRemoteFencedRevisionClient(address string, token backend.RevisionToken, options ...grpc.DialOption) (*RemoteFencedRevisionClient, error) {
	if !token.Valid() {
		return nil, backend.ErrRevisionToken
	}
	options = append(options, grpc.WithDisableRetry())
	conn, err := grpc.NewClient(address, options...)
	if err != nil {
		return nil, fmt.Errorf("connect fenced revision client: %w", err)
	}
	return &RemoteFencedRevisionClient{conn: conn, client: pb.NewFencedRevisionServiceClient(conn), token: token}, nil
}

func (c *RemoteFencedRevisionClient) Allocate(ctx context.Context, count int64) (backend.RevisionReservation, error) {
	var r backend.RevisionReservation
	if count <= 0 {
		return r, backend.ErrRevisionLimit
	}
	response, err := c.client.Allocate(ctx, &pb.FencedRevisionAllocateRequest{ProtocolVersion: FencedRevisionProtocolVersion,
		ExpectedToken: fencedRevisionWireToken(c.token), Count: uint64(count)})
	if err != nil {
		if status.Code(err) == codes.ResourceExhausted {
			// The leader refused for want of partitions; see Allocate. The
			// fenced revision service maps only ErrRevisionHorizon to
			// ResourceExhausted, so any ResourceExhausted from the leader,
			// a gRPC message-size limit included, is taken as a horizon
			// stall: the caller retries without retiring the term.
			return r, fmt.Errorf("allocate fenced revisions: %w: %w", backend.ErrRevisionHorizon, err)
		}
		return r, fmt.Errorf("allocate fenced revisions: %w", err)
	}
	if response.GetProtocolVersion() != FencedRevisionProtocolVersion {
		return r, backend.ErrRevisionToken
	}
	wire := response.GetReservation()
	r = backend.RevisionReservation{Token: fencedRevisionDomainToken(wire.GetToken()), Start: wire.GetStart(), EndExclusive: wire.GetEndExclusive()}
	if r.Token != c.token || r.Start <= 0 || count > math.MaxInt64-r.Start || r.EndExclusive != r.Start+count {
		return backend.RevisionReservation{}, backend.ErrRevisionToken
	}
	return r, nil
}

func fencedRevisionValidateAck(ack *pb.FencedRevisionAck, token backend.RevisionToken) error {
	if ack.GetProtocolVersion() != FencedRevisionProtocolVersion || fencedRevisionDomainToken(ack.GetToken()) != token {
		return backend.ErrRevisionToken
	}
	return nil
}

func (c *RemoteFencedRevisionClient) Complete(ctx context.Context, revisions []int64) error {
	if len(revisions) > FencedRevisionCompletionLimit {
		return backend.ErrRevisionLimit
	}
	response, err := c.client.Complete(ctx, &pb.FencedRevisionCompleteRequest{ProtocolVersion: FencedRevisionProtocolVersion,
		ExpectedToken: fencedRevisionWireToken(c.token), Revisions: revisions})
	if err != nil {
		return fmt.Errorf("complete fenced revisions: %w", err)
	}
	return fencedRevisionValidateAck(response, c.token)
}

// QueryFencedRevisionState is explicit discovery on a caller-owned channel. It
// sends only the protocol version and never upgrades an existing bound client.
// A closed or unready state is returned as such; discovery does not grant readiness.
func QueryFencedRevisionState(ctx context.Context, conn grpc.ClientConnInterface) (backend.RevisionState, error) {
	return queryFencedRevisionState(ctx, pb.NewFencedRevisionServiceClient(conn))
}

func queryFencedRevisionState(ctx context.Context, client pb.FencedRevisionServiceClient) (backend.RevisionState, error) {
	var s backend.RevisionState
	response, err := client.GetState(ctx, &pb.FencedRevisionStateRequest{ProtocolVersion: FencedRevisionProtocolVersion})
	if err != nil {
		return s, fmt.Errorf("query fenced revision state: %w", err)
	}
	if response.GetProtocolVersion() != FencedRevisionProtocolVersion || response.GetState() == nil {
		return s, backend.ErrRevisionToken
	}
	w := response.State
	s = backend.RevisionState{Active: w.Active, Token: fencedRevisionDomainToken(w.Token),
		Claim: backend.RevisionClaim{ID: w.GetClaim().GetId(), Owner: w.GetClaim().GetOwner()},
		Open:  w.Open, Ready: w.Ready, Floor: w.Floor, ReservedThrough: w.ReservedThrough, VisibleRevision: w.VisibleRevision}
	if !s.Active || s.Token.Epoch < 0 || (s.Token.Epoch == 0 && s.Token.Owner != "") || (s.Token.Epoch > 0 && !s.Token.Valid()) ||
		s.Claim.ID < 0 || (s.Claim.ID == 0 && s.Claim.Owner != "") ||
		s.Floor < 0 || s.VisibleRevision < s.Floor || s.ReservedThrough < s.VisibleRevision || s.ReservedThrough == math.MaxInt64 ||
		(s.Ready && (!s.Open || !s.Token.Valid() || s.Claim.ID == 0 || s.Claim.Owner != s.Token.Owner)) {
		return backend.RevisionState{}, backend.ErrRevisionToken
	}
	return s, nil
}

func (c *RemoteFencedRevisionClient) State(ctx context.Context) (backend.RevisionState, error) {
	s, err := queryFencedRevisionState(ctx, c.client)
	if err == nil && s.Token != c.token {
		return backend.RevisionState{}, backend.ErrRevisionAdmissionClosed
	}
	return s, err
}

func (c *RemoteFencedRevisionClient) Retire(ctx context.Context) error {
	response, err := c.client.RequestRecovery(ctx, &pb.FencedRevisionRecoveryRequest{ProtocolVersion: FencedRevisionProtocolVersion,
		ExpectedToken: fencedRevisionWireToken(c.token), Reason: pb.FencedRevisionRecoveryReason_FENCED_REVISION_RECOVERY_UNKNOWN_OUTCOME})
	if err != nil {
		return fmt.Errorf("retire fenced revisions: %w", err)
	}
	return fencedRevisionValidateAck(response, c.token)
}

func (c *RemoteFencedRevisionClient) Close() error { return c.conn.Close() }
