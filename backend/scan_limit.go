// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package backend

import "context"

type fixedScanLimitKey struct{}

// WithFixedScanLimit marks a history scan whose limit is the configured watch
// scan limit, which every call shares, rather than a page sized by a
// watcher's free capacity. Backends may cache the scan's query for that limit.
func WithFixedScanLimit(ctx context.Context) context.Context {
	return context.WithValue(ctx, fixedScanLimitKey{}, true)
}

// IsFixedScanLimit reports whether ctx marks a scan limited to the configured
// watch scan limit.
func IsFixedScanLimit(ctx context.Context) bool {
	marked, _ := ctx.Value(fixedScanLimitKey{}).(bool)
	return marked
}
