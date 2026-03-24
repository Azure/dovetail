package server

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/stats"
)

func TestGRPCConnStats_HandleConn(t *testing.T) {
	t.Parallel()

	s := &grpcConnStats{}

	// Initially zero
	assert.Equal(t, int64(0), s.ActiveConns())
	assert.Equal(t, int64(0), s.TotalAccepts())
	assert.Equal(t, int64(0), s.TotalCloses())

	// Simulate connection open
	ctx := s.TagConn(context.Background(), &stats.ConnTagInfo{})
	s.HandleConn(ctx, &stats.ConnBegin{})
	assert.Equal(t, int64(1), s.ActiveConns())
	assert.Equal(t, int64(1), s.TotalAccepts())
	assert.Equal(t, int64(0), s.TotalCloses())

	// Open another
	ctx2 := s.TagConn(context.Background(), &stats.ConnTagInfo{})
	s.HandleConn(ctx2, &stats.ConnBegin{})
	assert.Equal(t, int64(2), s.ActiveConns())
	assert.Equal(t, int64(2), s.TotalAccepts())

	// Close one
	s.HandleConn(ctx, &stats.ConnEnd{})
	assert.Equal(t, int64(1), s.ActiveConns())
	assert.Equal(t, int64(1), s.TotalCloses())

	// Close the other
	s.HandleConn(ctx2, &stats.ConnEnd{})
	assert.Equal(t, int64(0), s.ActiveConns())
	assert.Equal(t, int64(2), s.TotalCloses())
}

func TestGRPCConnStats_TagRPCAndHandleRPC_NoOp(t *testing.T) {
	t.Parallel()

	s := &grpcConnStats{}

	// TagRPC should return the same context
	ctx := context.Background()
	result := s.TagRPC(ctx, &stats.RPCTagInfo{})
	assert.Equal(t, ctx, result)

	// HandleRPC should not panic
	s.HandleRPC(ctx, &stats.InPayload{})
}

func TestGRPCConnStats_StartLogger(t *testing.T) {
	t.Parallel()

	s := &grpcConnStats{}
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup

	s.startLogger(ctx, &wg)

	// Simulate some activity so the logger has data
	s.HandleConn(context.Background(), &stats.ConnBegin{})

	// Let the logger tick at least once (interval is 10s, but we just need
	// to verify it starts and shuts down cleanly)
	time.Sleep(50 * time.Millisecond)

	cancel()
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		// Logger shut down cleanly
	case <-time.After(5 * time.Second):
		require.Fail(t, "logger goroutine did not shut down within timeout")
	}
}
