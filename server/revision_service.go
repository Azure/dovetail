// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"

	"github.com/Azure/dovetail/pkg/logger"
	pb "github.com/Azure/dovetail/proto"
)

// defaultMaxAllocCount caps the number of revisions a single AllocateRevisions
// request may reserve until server bootstrap raises it to the write batch size.
// This keeps a safe baseline while bounding the cost of a single RPC.
const defaultMaxAllocCount = 1024

// RevisionService implements the gRPC RevisionService for leader instances.
// It wraps the local RevisionSequencer and exposes it over gRPC so followers
// can allocate revisions and mark them complete through the leader.
type RevisionService struct {
	pb.UnimplementedRevisionServiceServer

	sequencer     *RevisionSequencer
	server        *grpc.Server
	listener      net.Listener
	maxAllocCount atomic.Int64

	// embeddedOpts and registerEmbedded co-locate the etcd KV/Lease/Watch
	// services (and their codec + interceptors) on the same intra-cluster
	// gRPC listener so followers can forward mutating RPCs to the leader's
	// already-advertised address (cluster_leader.grpc_address) without a
	// separate listener or schema change.
	embeddedOpts     []grpc.ServerOption
	registerEmbedded func(*grpc.Server)

	mu      sync.RWMutex
	started bool
	address string
}

// ConfigureEmbeddedServices registers additional gRPC server options (codec,
// interceptors) and a service-registration callback that are applied when the
// service starts. This is used by the leader to co-host the etcd KV/Lease/Watch
// services on the intra-cluster listener for follower write forwarding. It must
// be called before Start.
func (s *RevisionService) ConfigureEmbeddedServices(opts []grpc.ServerOption, register func(*grpc.Server)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.embeddedOpts = opts
	s.registerEmbedded = register
}

// NewRevisionService creates a new RevisionService wrapping the given sequencer.
func NewRevisionService(sequencer *RevisionSequencer) *RevisionService {
	s := &RevisionService{
		sequencer: sequencer,
	}
	s.maxAllocCount.Store(defaultMaxAllocCount)
	return s
}

// SetMaxAllocCount raises the maximum revision allocation count accepted by
// AllocateRevisions. Values below the default keep the default cap. This is
// configured during server bootstrap to match the write batch size.
func (s *RevisionService) SetMaxAllocCount(n int) {
	if n < defaultMaxAllocCount {
		n = defaultMaxAllocCount
	}
	s.maxAllocCount.Store(int64(n))
}

// Start starts the gRPC server on the given address. If tlsConfig is non-nil,
// the listener requires TLS with the provided configuration (typically with
// tls.RequireAndVerifyClientCert for intra-cluster mutual authentication).
func (s *RevisionService) Start(address string, tlsConfig *tls.Config) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.started {
		return errors.New("revision service already started")
	}

	listener, err := net.Listen("tcp", address)
	if err != nil {
		return fmt.Errorf("failed to listen on %s: %w", address, err)
	}

	s.listener = listener
	s.address = listener.Addr().String()

	var opts []grpc.ServerOption
	opts = append(opts, s.embeddedOpts...)
	if tlsConfig != nil {
		opts = append(opts, grpc.Creds(credentials.NewTLS(tlsConfig)))
	}
	s.server = grpc.NewServer(opts...)
	pb.RegisterRevisionServiceServer(s.server, s)
	if s.registerEmbedded != nil {
		s.registerEmbedded(s.server)
	}
	s.started = true

	go func() {
		logger.Info("Starting revision gRPC service", "address", s.address, "tls", tlsConfig != nil)
		if err := s.server.Serve(listener); err != nil {
			logger.Error("Revision gRPC service error", "error", err)
		}
	}()

	return nil
}

// Stop gracefully stops the gRPC server.
func (s *RevisionService) Stop() {
	s.mu.Lock()
	defer s.mu.Unlock()

	if !s.started {
		return
	}

	if s.server != nil {
		s.server.GracefulStop()
	}
	s.started = false
	logger.Info("Revision gRPC service stopped")
}

// Address returns the address the server is listening on.
func (s *RevisionService) Address() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.address
}

// AllocateRevisions implements the gRPC AllocateRevisions method.
// It allocates the requested number of revisions from the local sequencer.
func (s *RevisionService) AllocateRevisions(ctx context.Context, req *pb.AllocateRevisionsRequest) (*pb.AllocateRevisionsResponse, error) {
	if req.Count <= 0 {
		return nil, status.Error(codes.InvalidArgument, "count must be positive")
	}
	maxAllocCount := s.maxAllocCount.Load()
	if int64(req.Count) > maxAllocCount {
		return nil, status.Errorf(codes.InvalidArgument, "count must not exceed %d", maxAllocCount)
	}

	start, _, end, err := s.sequencer.AllocateRevisions(ctx, int(req.Count))
	if err != nil {
		return nil, status.Errorf(codes.Internal, "failed to allocate revisions: %v", err)
	}

	return &pb.AllocateRevisionsResponse{
		Start: start,
		End:   end,
	}, nil
}

// MarkComplete implements the gRPC MarkComplete method.
// It marks the given revisions as complete in the local sequencer.
func (s *RevisionService) MarkComplete(ctx context.Context, req *pb.MarkCompleteRequest) (*pb.MarkCompleteResponse, error) {
	s.sequencer.MarkCompleteBatch(req.Revisions)

	return &pb.MarkCompleteResponse{
		Watermark: s.sequencer.GetVisibleRevision(),
	}, nil
}

// GetWatermark implements the gRPC GetWatermark method.
// It returns the current visible revision from the local sequencer.
func (s *RevisionService) GetWatermark(ctx context.Context, req *pb.GetWatermarkRequest) (*pb.GetWatermarkResponse, error) {
	return &pb.GetWatermarkResponse{
		Watermark: s.sequencer.GetVisibleRevision(),
	}, nil
}
