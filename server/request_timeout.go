// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/Azure/dovetail/backend"
)

// DefaultRangeRequestTimeout bounds unary Range requests without a client deadline.
const DefaultRangeRequestTimeout = 30 * time.Second

func (s *Server) rangeRequestTimeoutUnaryInterceptor(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
	if info.FullMethod != "/etcdserverpb.KV/Range" {
		return handler(ctx, req)
	}

	now := time.Now()
	deadline, ok := ctx.Deadline()
	if !ok {
		timeout := s.opts.RangeRequestTimeout
		if timeout == 0 {
			timeout = DefaultRangeRequestTimeout
		}
		deadline = now.Add(timeout)
	}
	if maximum := s.opts.RangeRequestMaxTimeout; maximum > 0 && deadline.After(now.Add(maximum)) {
		deadline = now.Add(maximum)
	}
	ctx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	ctx = backend.WithRangeRequest(ctx)

	// Run synchronously: cancellation must not leave detached handler work behind.
	resp, err := handler(ctx, req)
	if err == nil {
		return resp, nil
	}
	// Inspect the bounded context before our deferred cancel, and only on failure.
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return resp, status.Error(codes.DeadlineExceeded, err.Error())
	case errors.Is(err, context.Canceled):
		return resp, status.Error(codes.Canceled, err.Error())
	case ctx.Err() != nil:
		return resp, status.FromContextError(ctx.Err()).Err()
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "57014" {
		code := codes.Canceled
		if pgErr.Message == "canceling statement due to statement timeout" {
			code = codes.DeadlineExceeded
		}
		return resp, status.Error(code, err.Error())
	}
	return resp, err
}
