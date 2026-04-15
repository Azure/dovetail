// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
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
