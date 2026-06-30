// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package mvccpb

// Aliases for backwards compatibility with gogo-generated enum constants.
// The upstream etcd API exposed these as top-level constants (mvccpb.PUT,
// mvccpb.DELETE) rather than the standard protoc-gen-go style (Event_PUT,
// Event_DELETE).
const (
	PUT    = Event_PUT
	DELETE = Event_DELETE
)
