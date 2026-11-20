// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/pkg/etcderrors"
	pb "github.com/Azure/dovetail/proto/etcd/etcdserverpb"
	"github.com/Azure/dovetail/proto/etcd/mvccpb"
)

const (
	rangeStreamMaxInflight  = 32
	rangeStreamInitialRows  = 10
	rangeStreamMaxRows      = 1024
	rangeStreamTargetBytes  = 1 << 20
	rangeStreamMaxWireBytes = 16 << 20
	// Space for the wrapper and final response metadata, even at max varint size.
	rangeStreamEnvelopeReserve = 128
)

type rangeStreamStore interface {
	ReadRevisionAcquirer
	GetBackendSnapshot(context.Context) (backend.Snapshot, error)
}

func (s *Server) RangeStream(req *pb.RangeRequest, stream pb.KV_RangeStreamServer) error {
	if err := validateRangeStreamRequest(req); err != nil {
		return err
	}
	ctx := stream.Context()
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.rangeStreamInflightSem != nil {
		select {
		case s.rangeStreamInflightSem <- struct{}{}:
			defer func() { <-s.rangeStreamInflightSem }()
		default:
			return etcderrors.ErrTooManyRequests
		}
	}
	store, ok := s.store.(rangeStreamStore)
	if !ok {
		return status.Error(codes.Unimplemented, "RangeStream storage unavailable")
	}
	headerRevision, err := store.AcquireReadRevision(ctx, req.Serializable)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return status.Errorf(codes.Unavailable, "failed to acquire read revision: %v", err)
	}
	if req.Revision > headerRevision {
		return etcderrors.ErrGRPCFutureRev
	}
	dataRevision := req.Revision
	if dataRevision <= 0 {
		dataRevision = headerRevision
	}
	header := newResponseHeaderRevision(s.clusterInfo, headerRevision)
	if dataRevision == 0 {
		// A zero visible prefix is empty, not an unrestricted latest read.
		return stream.Send(&pb.RangeStreamResponse{RangeResponse: &pb.RangeResponse{Header: header}})
	}

	end := req.RangeEnd
	switch {
	case len(end) == 0:
		end = rangeStreamNextKey(req.Key)
	case bytes.Equal(end, []byte{0}):
		end = nil
	}
	opts := backend.RangeQueryOptions{
		StartKey:   req.Key,
		EndKey:     end,
		SortTarget: backend.SortByKey,
		SortOrder:  backend.SortAscend,
		KeysOnly:   req.KeysOnly,
	}
	if req.CountOnly {
		count, err := s.countRangeStream(ctx, store, dataRevision, opts)
		if err != nil {
			return err
		}
		return stream.Send(&pb.RangeStreamResponse{RangeResponse: &pb.RangeResponse{Header: header, Count: count}})
	}

	remaining := req.Limit
	if remaining <= 0 {
		remaining = math.MaxInt64
	}
	pageRows := int64(rangeStreamInitialRows)
	var delivered int64
	for {
		opts.Limit = min(pageRows, remaining)
		var kvs []*mvccpb.KeyValue
		var more bool
		err := s.withRangeStreamSnapshot(ctx, store, dataRevision, false, func(queryCtx context.Context, snapshot backend.Snapshot) error {
			pager, ok := snapshot.(backend.RangeStreamSnapshot)
			if !ok {
				return status.Error(codes.Unimplemented, "RangeStream storage unavailable")
			}
			var err error
			kvs, more, err = pager.RangeStreamPage(queryCtx, dataRevision, &opts, rangeStreamTargetBytes, rangeStreamMaxWireBytes-rangeStreamEnvelopeReserve)
			return err
		})
		if err != nil {
			if errors.Is(err, backend.ErrRangeStreamKVTooLarge) {
				return status.Error(codes.ResourceExhausted, "RangeStream key-value exceeds maximum chunk size")
			}
			return err
		}
		if more && len(kvs) == 0 {
			return status.Error(codes.Internal, "RangeStream page did not advance")
		}
		n := int64(len(kvs))
		remaining -= n
		delivered += n
		if more {
			opts.StartKey = rangeStreamNextKey(kvs[len(kvs)-1].Key)
		}
		resp := &pb.RangeResponse{Kvs: kvs}
		done := !more || remaining == 0
		if done {
			resp.Header, resp.More, resp.Count = header, more, delivered
			if more {
				count, err := s.countRangeStream(ctx, store, dataRevision, opts)
				if err != nil {
					return err
				}
				resp.Count += count
			}
		}
		chunk := &pb.RangeStreamResponse{RangeResponse: resp}
		if chunk.SizeVT() > rangeStreamMaxWireBytes {
			return status.Error(codes.ResourceExhausted, "RangeStream key-value exceeds maximum chunk size")
		}
		if err := stream.Send(chunk); err != nil {
			return err
		}
		if done {
			return nil
		}
		if n == pageRows {
			pageRows = min(2*pageRows, rangeStreamMaxRows)
		}
	}
}

func validateRangeStreamRequest(req *pb.RangeRequest) error {
	if len(req.GetKey()) == 0 {
		return etcderrors.ErrGRPCEmptyKey
	}
	if _, ok := pb.RangeRequest_SortOrder_name[int32(req.SortOrder)]; !ok {
		return etcderrors.ErrGRPCInvalidSortOption
	}
	if _, ok := pb.RangeRequest_SortTarget_name[int32(req.SortTarget)]; !ok {
		return etcderrors.ErrGRPCInvalidSortOption
	}
	// Non-key targets are custom sorts even with NONE (unary etcd treats
	// them as ASCEND). A non-key sort is incompatible with a keyset cursor.
	if req.SortTarget != pb.RangeRequest_KEY || req.SortOrder == pb.RangeRequest_DESCEND {
		return status.Error(codes.Unimplemented, "RangeStream does not support custom sort orders")
	}
	if req.MinModRevision != 0 || req.MaxModRevision != 0 || req.MinCreateRevision != 0 || req.MaxCreateRevision != 0 {
		return status.Error(codes.Unimplemented, "RangeStream does not support revision filters")
	}
	return nil
}

func rangeStreamNextKey(key []byte) []byte {
	return append(bytes.Clone(key), 0)
}

func (s *Server) countRangeStream(ctx context.Context, store rangeStreamStore, revision int64, opts backend.RangeQueryOptions) (int64, error) {
	opts.CountOnly = true
	opts.Limit = 0
	var count int64
	err := s.withRangeStreamSnapshot(ctx, store, revision, true, func(queryCtx context.Context, snapshot backend.Snapshot) error {
		var err error
		_, count, _, err = snapshot.RangeAtRevisionWithOptions(queryCtx, revision, &opts)
		return err
	})
	return count, err
}

func (s *Server) withRangeStreamSnapshot(ctx context.Context, store rangeStreamStore, revision int64, countOnly bool, query func(context.Context, backend.Snapshot) error) (err error) {
	// Bound each database operation, not the lifetime of the gRPC stream. The
	// transport observes the client deadline and is stopped during shutdown.
	timeout := s.opts.RangeRequestTimeout
	if timeout == 0 {
		timeout = DefaultRangeRequestTimeout
	}
	if maximum := s.opts.RangeRequestMaxTimeout; maximum > 0 {
		timeout = min(timeout, maximum)
	}
	ctx, cancel := context.WithTimeout(backend.WithRangeRequest(ctx), timeout)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return err
	}
	release, err := s.acquireRangeAdmission(ctx, countOnly)
	if err != nil {
		return err
	}
	defer release()
	snapshot, err := store.GetBackendSnapshot(ctx)
	if err != nil {
		return fmt.Errorf("failed to open RangeStream snapshot: %w", err)
	}
	defer func() {
		if closeErr := snapshot.Close(); err == nil && closeErr != nil {
			err = fmt.Errorf("failed to close RangeStream snapshot: %w", closeErr)
		}
	}()
	compacted, err := snapshot.GetCompactedRevision(ctx)
	if err != nil {
		return fmt.Errorf("failed to read RangeStream compaction marker: %w", err)
	}
	if revision < compacted {
		return etcderrors.ErrGRPCCompacted
	}
	return query(ctx, snapshot)
}
