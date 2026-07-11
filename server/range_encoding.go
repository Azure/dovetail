// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"fmt"
	"math"
	"sync/atomic"

	"github.com/Azure/dovetail/backend/postgres"
	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/encoding"
	"google.golang.org/grpc/mem"
)

type rangeEncodingMetrics struct {
	lifecycleActive  atomic.Int64
	lifecycleWaiters atomic.Int64
	encodedBytes     atomic.Int64
	encodedWaiters   atomic.Int64
	cancellations    atomic.Uint64
	encodingFailures atomic.Uint64
}

func (s *Server) rangeEncodingUnaryInterceptor(
	ctx context.Context,
	req any,
	info *grpc.UnaryServerInfo,
	handler grpc.UnaryHandler,
) (any, error) {
	request, eligible := s.latestDirectRangeEncodingRequest(info.FullMethod, req)
	if !eligible {
		return handler(ctx, req)
	}

	s.rangeEncodingMetrics.lifecycleWaiters.Add(1)
	lifecycleRelease, err := acquireAdmission(ctx, s.rangeLifecycleSem)
	s.rangeEncodingMetrics.lifecycleWaiters.Add(-1)
	if err != nil {
		s.rangeEncodingMetrics.cancellations.Add(1)
		return nil, err
	}
	s.rangeEncodingMetrics.lifecycleActive.Add(1)
	releaseLifecycle := func() {
		s.rangeEncodingMetrics.lifecycleActive.Add(-1)
		lifecycleRelease()
	}
	lifecycleOwned := true
	defer func() {
		if lifecycleOwned {
			releaseLifecycle()
		}
	}()

	result, err := handler(ctx, request)
	if err != nil {
		return nil, err
	}
	resp, ok := result.(*etcdserverpb.RangeResponse)
	if !ok {
		s.rangeEncodingMetrics.encodingFailures.Add(1)
		return nil, fmt.Errorf("range encoding interceptor received %T, want *etcdserverpb.RangeResponse", result)
	}

	size := resp.SizeVT()
	if err := checkRangeResponseSize(resp, s.opts.MaxRangeResponseBytes); err != nil {
		return nil, err
	}
	if mem.IsBelowBufferPoolingThreshold(size) {
		return resp, nil
	}
	if err := s.setRangeIdentityCompressor(ctx); err != nil {
		s.rangeEncodingMetrics.encodingFailures.Add(1)
		return nil, fmt.Errorf("failed to disable Range response compression: %w", err)
	}
	s.rangeEncodingMetrics.encodedWaiters.Add(1)
	if err := s.rangeEncodedSem.Acquire(ctx, int64(size)); err != nil {
		s.rangeEncodingMetrics.encodedWaiters.Add(-1)
		s.rangeEncodingMetrics.cancellations.Add(1)
		return nil, err
	}
	s.rangeEncodingMetrics.encodedWaiters.Add(-1)
	s.rangeEncodingMetrics.encodedBytes.Add(int64(size))
	releaseBytes := func() {
		s.rangeEncodingMetrics.encodedBytes.Add(-int64(size))
		s.rangeEncodedSem.Release(int64(size))
	}
	byteOwned := true
	defer func() {
		if byteOwned {
			releaseBytes()
		}
	}()

	encoded := make([]byte, size)
	n, err := resp.MarshalToVT(encoded)
	if err != nil {
		s.rangeEncodingMetrics.encodingFailures.Add(1)
		return nil, fmt.Errorf("failed to encode Range response: %w", err)
	}
	if n != size || len(encoded) != cap(encoded) {
		s.rangeEncodingMetrics.encodingFailures.Add(1)
		return nil, fmt.Errorf("Range response encoded size mismatch: size=%d encoded=%d capacity=%d", size, n, cap(encoded))
	}

	wrapper := &managedPreEncodedMessage{
		response:         resp,
		data:             encoded,
		byteRelease:      releaseBytes,
		lifecycleRelease: releaseLifecycle,
	}
	byteOwned = false
	lifecycleOwned = false
	return wrapper, nil
}

func (s *Server) setRangeIdentityCompressor(ctx context.Context) error {
	if s.rangeSetIdentityCompressor != nil {
		return s.rangeSetIdentityCompressor(ctx)
	}
	return grpc.SetSendCompressor(ctx, encoding.Identity)
}

func (s *Server) latestDirectRangeEncodingRequest(method string, req any) (*etcdserverpb.RangeRequest, bool) {
	if s.rangeLifecycleSem == nil || s.rangeEncodedSem == nil || method != etcdserverpb.KV_Range_FullMethodName {
		return nil, false
	}
	request, ok := req.(*etcdserverpb.RangeRequest)
	if !ok || request.Revision != 0 || len(request.RangeEnd) == 0 || request.CountOnly {
		return nil, false
	}
	store, ok := s.store.(*Store)
	if !ok {
		return nil, false
	}
	if _, ok := store.backend.(*postgres.Backend); !ok {
		return nil, false
	}
	return request, true
}

func acquireAdmission(ctx context.Context, sem chan struct{}) (func(), error) {
	select {
	case sem <- struct{}{}:
		return func() { <-sem }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func validateRangeEncodingOptions(opts *Options) error {
	lifecycleEnabled := opts.LatestDirectRangeMaxInflight > 0
	budgetEnabled := opts.LatestDirectRangeEncodedBudgetBytes > 0
	if lifecycleEnabled != budgetEnabled {
		return fmt.Errorf("latest direct Range lifecycle and encoded-byte limits must be enabled together")
	}
	if !lifecycleEnabled {
		if opts.LatestDirectRangeMaxInflight < 0 || opts.LatestDirectRangeEncodedBudgetBytes < 0 {
			return fmt.Errorf("latest direct Range lifecycle and encoded-byte limits cannot be negative")
		}
		return nil
	}
	if opts.MaxRangeResponseBytes <= 0 {
		return fmt.Errorf("latest direct Range encoding requires MaxRangeResponseBytes to be positive")
	}
	if opts.MaxRangeResponseBytes > math.MaxInt32 {
		return fmt.Errorf("latest direct Range encoding requires MaxRangeResponseBytes to be at most %d", math.MaxInt32)
	}
	if opts.RangeMaxInflight <= 0 {
		return fmt.Errorf("latest direct Range encoding requires RangeMaxInflight to be positive")
	}
	if opts.LatestDirectRangeMaxInflight < opts.RangeMaxInflight {
		return fmt.Errorf("latest direct Range lifecycle limit (%d) must be at least RangeMaxInflight (%d)", opts.LatestDirectRangeMaxInflight, opts.RangeMaxInflight)
	}
	if opts.LatestDirectRangeEncodedBudgetBytes < opts.MaxRangeResponseBytes {
		return fmt.Errorf("latest direct Range encoded-byte budget (%d) must be at least MaxRangeResponseBytes (%d)", opts.LatestDirectRangeEncodedBudgetBytes, opts.MaxRangeResponseBytes)
	}
	return nil
}
