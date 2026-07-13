// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

// Package etcderrors defines etcd-compatible gRPC error sentinels.
// These are the exact error values that etcd clients expect when
// the server rejects a request for a known reason.
package etcderrors

import (
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var (
	ErrGRPCCompacted     = status.Error(codes.OutOfRange, "etcdserver: mvcc: required revision has been compacted")
	ErrGRPCFutureRev     = status.Error(codes.OutOfRange, "etcdserver: mvcc: required revision is a future revision")
	ErrGRPCLeaseProvided = status.Error(codes.InvalidArgument, "etcdserver: lease is provided")
	ErrGRPCValueProvided = status.Error(codes.InvalidArgument, "etcdserver: value is provided")
	ErrGRPCDuplicateKey  = status.Error(codes.InvalidArgument, "etcdserver: duplicate key given in txn request")
	ErrGRPCWatchCanceled = status.Error(codes.Canceled, "etcdserver: watch canceled")
	ErrTooManyRequests   = status.Error(codes.ResourceExhausted, "etcdserver: too many requests")
)
