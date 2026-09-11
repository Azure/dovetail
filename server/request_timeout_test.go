// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
)

func TestRangeRequestTimeoutDeadline(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		fallback time.Duration
		client   time.Duration
		maximum  time.Duration
		want     time.Duration
	}{
		{name: "absent uses compiled default", want: 30 * time.Second},
		{name: "absent uses configured fallback", fallback: time.Minute, want: time.Minute},
		{name: "short client preserved", client: 5 * time.Second, want: 5 * time.Second},
		{name: "long client preserved", client: time.Hour, want: time.Hour},
		{name: "maximum clamps default", maximum: 10 * time.Second, want: 10 * time.Second},
		{name: "maximum clamps fallback", fallback: time.Minute, maximum: 10 * time.Second, want: 10 * time.Second},
		{name: "maximum clamps client", client: time.Hour, maximum: time.Minute, want: time.Minute},
		{name: "maximum preserves short client", client: 5 * time.Second, maximum: time.Minute, want: 5 * time.Second},
		{name: "maximum preserves shorter fallback", fallback: 5 * time.Second, maximum: time.Minute, want: 5 * time.Second},
		{name: "expired client preserved", client: -time.Second, want: -time.Second},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			s := &Server{opts: &Options{RangeRequestTimeout: tt.fallback, RangeRequestMaxTimeout: tt.maximum}}
			parent := context.Background()
			clientDeadline := time.Now().Add(tt.client)
			if tt.client != 0 {
				var cancel context.CancelFunc
				parent, cancel = context.WithDeadline(parent, clientDeadline)
				defer cancel()
			}
			req := &etcdserverpb.RangeRequest{}
			response := &etcdserverpb.RangeResponse{}
			var handlerCtx context.Context
			start := time.Now()
			resp, err := s.rangeRequestTimeoutUnaryInterceptor(parent, req, &grpc.UnaryServerInfo{FullMethod: "/etcdserverpb.KV/Range"}, func(ctx context.Context, got interface{}) (interface{}, error) {
				handlerCtx = ctx
				assert.Same(t, req, got)
				deadline, ok := ctx.Deadline()
				require.True(t, ok)
				if tt.client != 0 && tt.want == tt.client {
					assert.Equal(t, clientDeadline, deadline)
				} else {
					assert.False(t, deadline.Before(start.Add(tt.want)))
					assert.False(t, deadline.After(time.Now().Add(tt.want)))
				}
				return response, nil
			})
			require.NoError(t, err)
			assert.Same(t, response, resp)
			require.NotNil(t, handlerCtx)
			assert.Error(t, handlerCtx.Err(), "derived context must be canceled on return")
			if tt.client >= 0 {
				assert.NoError(t, parent.Err(), "cleanup must not cancel the parent")
			}
		})
	}
}

func TestRangeRequestTimeoutMethodPassthrough(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		method string
		req    interface{}
	}{
		{name: "put", method: "/etcdserverpb.KV/Put", req: &etcdserverpb.PutRequest{}},
		{name: "delete", method: "/etcdserverpb.KV/DeleteRange", req: &etcdserverpb.DeleteRangeRequest{}},
		{name: "txn containing range", method: "/etcdserverpb.KV/Txn", req: &etcdserverpb.TxnRequest{Success: []*etcdserverpb.RequestOp{{Request: &etcdserverpb.RequestOp_RequestRange{RequestRange: &etcdserverpb.RangeRequest{}}}}}},
		{name: "other range name", method: "/other.KV/Range"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			// Nil options ensure unrelated methods do not even read the policy.
			s := &Server{}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			cancel()
			wantErr := fmt.Errorf("wrapped: %w", context.Canceled)
			response := &etcdserverpb.RangeResponse{}
			resp, err := s.rangeRequestTimeoutUnaryInterceptor(ctx, tt.req, &grpc.UnaryServerInfo{FullMethod: tt.method}, func(gotCtx context.Context, req interface{}) (interface{}, error) {
				assert.Same(t, ctx, gotCtx)
				assert.Equal(t, tt.req, req)
				return response, wantErr
			})
			assert.Same(t, response, resp)
			assert.Same(t, wantErr, err)
		})
	}
}

func TestRangeRequestTimeoutErrors(t *testing.T) {
	t.Parallel()
	otherErr := errors.New("query failed")
	tests := []struct {
		name      string
		err       error
		cancel    bool
		expire    bool
		want      codes.Code
		unchanged bool
	}{
		{name: "wrapped deadline", err: fmt.Errorf("query: %w", context.DeadlineExceeded), want: codes.DeadlineExceeded},
		{name: "wrapped cancellation", err: fmt.Errorf("query: %w", context.Canceled), want: codes.Canceled},
		{name: "bounded deadline with unrelated error", err: otherErr, expire: true, want: codes.DeadlineExceeded},
		{name: "parent canceled with unrelated error", err: otherErr, cancel: true, want: codes.Canceled},
		{name: "context overrides grpc error", err: status.Error(codes.Internal, "query failed"), expire: true, want: codes.DeadlineExceeded},
		{name: "statement timeout", err: fmt.Errorf("query: %w", &pgconn.PgError{Code: "57014", Message: "canceling statement due to statement timeout"}), want: codes.DeadlineExceeded},
		{name: "user cancellation", err: &pgconn.PgError{Code: "57014", Message: "canceling statement due to user request"}, want: codes.Canceled},
		{name: "unknown cancellation", err: &pgconn.PgError{Code: "57014", Message: "unknown cancellation"}, want: codes.Canceled},
		{name: "statement timeout message must be exact", err: &pgconn.PgError{Code: "57014", Message: "canceling statement due to statement timeout (extra)"}, want: codes.Canceled},
		{name: "other SQLSTATE unchanged", err: &pgconn.PgError{Code: "55P03", Message: "canceling statement due to statement timeout"}, want: codes.Unknown, unchanged: true},
		{name: "context overrides postgres cancellation", err: &pgconn.PgError{Code: "57014", Message: "canceling statement due to user request"}, expire: true, want: codes.DeadlineExceeded},
		{name: "unrelated error unchanged before cleanup", err: otherErr, want: codes.Unknown, unchanged: true},
		{name: "grpc error unchanged", err: status.Error(codes.ResourceExhausted, "too large"), want: codes.ResourceExhausted, unchanged: true},
		{name: "success despite deadline", expire: true, want: codes.OK},
		{name: "success despite cancellation", cancel: true, want: codes.OK},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			s := &Server{opts: &Options{}}
			if tt.expire {
				s.opts.RangeRequestTimeout = time.Nanosecond
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			response := &etcdserverpb.RangeResponse{}
			resp, err := s.rangeRequestTimeoutUnaryInterceptor(ctx, nil, &grpc.UnaryServerInfo{FullMethod: "/etcdserverpb.KV/Range"}, func(ctx context.Context, _ interface{}) (interface{}, error) {
				if tt.cancel {
					cancel()
				}
				if tt.expire || tt.cancel {
					<-ctx.Done()
				}
				return response, tt.err
			})
			assert.Same(t, response, resp)
			assert.Equal(t, tt.want, status.Code(err))
			if tt.unchanged {
				assert.Same(t, tt.err, err)
			}
		})
	}
}

func TestRangeRequestTimeoutNegativeOptions(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		opts Options
	}{
		{name: "range-request-timeout", opts: Options{RangeRequestTimeout: -time.Second}},
		{name: "range-request-max-timeout", opts: Options{RangeRequestMaxTimeout: -time.Second}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			s, err := NewServer(&tt.opts)
			require.ErrorContains(t, err, tt.name)
			assert.Nil(t, s)
		})
	}
}
