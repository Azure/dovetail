package server

import (
	"context"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/stats"

	"github.com/Azure/dovetail/pkg/logger"
)

// grpcConnStatsInterval is how often gRPC connection metrics are logged.
const grpcConnStatsInterval = 10 * time.Second

// grpcConnStats implements grpc/stats.Handler to track active gRPC connections
// and total accepts/closes for observability. It also runs an optional periodic
// logger goroutine following the same pattern as CommandQueue.metricsLogger.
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

// startLogger runs a periodic logger that reports gRPC connection deltas.
// It follows the CommandQueue.metricsLogger pattern: ticker + skip-if-idle.
// The goroutine exits when ctx is cancelled.
func (s *grpcConnStats) startLogger(ctx context.Context, wg interface {
	Add(int)
	Done()
}) {
	wg.Add(1)
	go func() {
		defer wg.Done()
		ticker := time.NewTicker(grpcConnStatsInterval)
		defer ticker.Stop()

		var lastAccepts, lastCloses int64
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				accepts := s.totalAccepts.Load()
				closes := s.totalCloses.Load()
				active := s.activeConns.Load()

				deltaAccepts := accepts - lastAccepts
				deltaCloses := closes - lastCloses
				lastAccepts = accepts
				lastCloses = closes

				// Skip logging when idle (no connection changes)
				if deltaAccepts == 0 && deltaCloses == 0 {
					continue
				}

				logger.Info("gRPC connections",
					"active", active,
					"accepts", deltaAccepts,
					"closes", deltaCloses,
					"total_accepts", accepts,
					"total_closes", closes,
				)
			}
		}
	}()
}
