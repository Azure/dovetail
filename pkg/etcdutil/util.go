// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

// Package etcdutil provides etcd-compatible utility functions and constants.
package etcdutil

import (
	"context"
	"errors"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	// AutoWatchID is the watcher ID passed in WatchStream.Watch when no
	// user-provided ID is available. An ID will automatically be assigned.
	AutoWatchID = 0

	// InvalidWatchID represents an invalid watch ID and prevents
	// duplication with an existing watch.
	InvalidWatchID = -1
)

// IsConnCanceled returns true if error is from a closed gRPC connection.
func IsConnCanceled(err error) bool {
	if err == nil {
		return false
	}

	// >= gRPC v1.23.x
	s, ok := status.FromError(err)
	if ok {
		// connection is canceled or server has already closed the connection
		return s.Code() == codes.Canceled || s.Message() == "transport is closing"
	}

	// >= gRPC v1.10.x
	if errors.Is(err, context.Canceled) {
		return true
	}

	// <= gRPC v1.7.x returns 'errors.New("grpc: the client connection is closing")'
	return strings.Contains(err.Error(), "grpc: the client connection is closing")
}
