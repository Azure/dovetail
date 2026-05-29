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

	// tlsRegistry, when non-nil, supplies captured *tls.ConnectionState for
	// each accepted connection. The state is injected into the per-connection
	// context so unary/stream interceptors can authenticate the peer even
	// though TLS is terminated outside of gRPC's TransportCredentials path.
	tlsRegistry *tlsConnRegistry
}

// connCtxKey is the context key for connection tagging.
type connCtxKey struct{}

// TagRPC is a no-op; we only care about connection lifecycle.
func (s *grpcConnStats) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context {
	return ctx
}

// HandleRPC is a no-op; we only care about connection lifecycle.
func (s *grpcConnStats) HandleRPC(_ context.Context, _ stats.RPCStats) {}

// TagConn tags the context when a new gRPC connection is accepted. When a TLS
// registry is configured it also surfaces the captured *tls.ConnectionState
// for this connection so interceptors can authenticate the peer.
func (s *grpcConnStats) TagConn(ctx context.Context, info *stats.ConnTagInfo) context.Context {
	ctx = context.WithValue(ctx, connCtxKey{}, true)
	if s.tlsRegistry != nil && info != nil && info.RemoteAddr != nil {
		ctx = s.tlsRegistry.contextWithTLSState(ctx, info.RemoteAddr.String())
	}
	return ctx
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
