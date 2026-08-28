// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

// Package etcdutil provides etcd-compatible utility functions and constants.
package etcdutil

const (
	// AutoWatchID is the watcher ID passed in WatchStream.Watch when no
	// user-provided ID is available. An ID will automatically be assigned.
	AutoWatchID = 0

	// InvalidWatchID represents an invalid watch ID and prevents
	// duplication with an existing watch.
	InvalidWatchID = -1
)
