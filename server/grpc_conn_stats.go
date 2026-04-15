// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"sync/atomic"

	"google.golang.org/grpc/stats"
)

// grpcConnStats implements grpc/stats.Handler to track active gRPC connections
// and total accepts/closes for observability.
type grpcConnStats struct {
	activeConns  atomic.Int64
	totalAccepts atomic.Int64
	totalCloses  atomic.Int64
}

// connCtxKey is the context key for connection tagging.
type connCtxKey struct{}

// TagRPC is a no-op; we only care about connection lifecycle.
func (s *grpcConnStats) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context {
	return ctx
}

// HandleRPC is a no-op; we only care about connection lifecycle.
func (s *grpcConnStats) HandleRPC(_ context.Context, _ stats.RPCStats) {}

// TagConn tags the context when a new gRPC connection is accepted.
func (s *grpcConnStats) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context {
	return context.WithValue(ctx, connCtxKey{}, true)
}

// HandleConn increments/decrements the active connection gauge.
func (s *grpcConnStats) HandleConn(_ context.Context, cs stats.ConnStats) {
	switch cs.(type) {
	case *stats.ConnBegin:
		s.activeConns.Add(1)
		s.totalAccepts.Add(1)
	case *stats.ConnEnd:
		s.activeConns.Add(-1)
		s.totalCloses.Add(1)
	}
}

// ActiveConns returns the current count of active gRPC connections.
func (s *grpcConnStats) ActiveConns() int64 {
	return s.activeConns.Load()
}

// TotalAccepts returns the cumulative connection accept count.
func (s *grpcConnStats) TotalAccepts() int64 {
	return s.totalAccepts.Load()
}

// TotalCloses returns the cumulative connection close count.
func (s *grpcConnStats) TotalCloses() int64 {
	return s.totalCloses.Load()
}
