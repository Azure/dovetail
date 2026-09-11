// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package backend

import "context"

type rangeRequestKey struct{}

// WithRangeRequest marks a top-level Range RPC for database timeout enforcement.
// Internal Range operations (such as those in Txn or watch) must not add this marker.
func WithRangeRequest(ctx context.Context) context.Context {
	return context.WithValue(ctx, rangeRequestKey{}, true)
}

// IsRangeRequest reports whether ctx belongs to a top-level Range RPC.
func IsRangeRequest(ctx context.Context) bool {
	marked, _ := ctx.Value(rangeRequestKey{}).(bool)
	return marked
}
