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
	// ErrGRPCEmptyKey is returned when a request does not provide a key.
	ErrGRPCEmptyKey = status.Error(codes.InvalidArgument, "etcdserver: key is not provided")
	// ErrGRPCInvalidSortOption is returned for an unknown Range sort enum value.
	ErrGRPCInvalidSortOption = status.Error(codes.InvalidArgument, "etcdserver: invalid sort option")
	// ErrGRPCCompacted is returned when the requested revision has been compacted.
	ErrGRPCCompacted = status.Error(codes.OutOfRange, "etcdserver: mvcc: required revision has been compacted")
	// ErrGRPCFutureRev is returned when the requested revision has not yet been committed.
	ErrGRPCFutureRev = status.Error(codes.OutOfRange, "etcdserver: mvcc: required revision is a future revision")
	// ErrGRPCLeaseProvided is returned when a lease is unexpectedly provided in a request.
	ErrGRPCLeaseProvided = status.Error(codes.InvalidArgument, "etcdserver: lease is provided")
	// ErrGRPCLeaseNotFound is returned when a Put references a missing lease.
	ErrGRPCLeaseNotFound = status.Error(codes.NotFound, "etcdserver: requested lease not found")
	// ErrGRPCValueProvided is returned when a value is unexpectedly provided in a request.
	ErrGRPCValueProvided = status.Error(codes.InvalidArgument, "etcdserver: value is provided")
	// ErrGRPCDuplicateKey is returned when a transaction request contains duplicate keys.
	ErrGRPCDuplicateKey = status.Error(codes.InvalidArgument, "etcdserver: duplicate key given in txn request")
	// ErrGRPCWatchCanceled is returned when a watch stream is canceled by the server.
	ErrGRPCWatchCanceled = status.Error(codes.Canceled, "etcdserver: watch canceled")
	// ErrTooManyRequests is returned when the server is overloaded with requests.
	ErrTooManyRequests = status.Error(codes.ResourceExhausted, "etcdserver: too many requests")
)
