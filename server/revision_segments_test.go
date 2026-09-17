// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
	"github.com/Azure/dovetail/proto/etcd/mvccpb"
)

func TestFencedCommandSegments(t *testing.T) {
	t.Parallel()
	put := &QueuedCommand{Command: &PutCommand{}}
	pointDelete := &QueuedCommand{Command: &DeleteRangeCommand{request: &etcdserverpb.DeleteRangeRequest{}}}
	txn := &QueuedCommand{Command: &TxnCommand{}}
	rangeDelete := &QueuedCommand{Command: &DeleteRangeCommand{request: &etcdserverpb.DeleteRangeRequest{RangeEnd: []byte{0}}}}
	for _, tc := range []struct {
		name     string
		commands []*QueuedCommand
		lengths  []int
	}{
		{"empty", nil, nil},
		{"independent points", []*QueuedCommand{put, pointDelete, put}, []int{3}},
		{"txn then put", []*QueuedCommand{txn, put}, []int{1, 1}},
		{"put then txn", []*QueuedCommand{put, txn}, []int{1, 1}},
		{"range delete", []*QueuedCommand{put, rangeDelete, put, pointDelete}, []int{1, 1, 2}},
		{"adjacent isolated", []*QueuedCommand{txn, txn, rangeDelete}, []int{1, 1, 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var lengths []int
			for remaining := tc.commands; len(remaining) > 0; {
				n := fencedSegmentLength(remaining)
				lengths = append(lengths, n)
				remaining = remaining[n:]
			}
			require.Equal(t, tc.lengths, lengths)
		})
	}
	large := make([]*QueuedCommand, FencedRevisionCompletionLimit+1)
	for i := range large {
		large[i] = put
	}
	require.Equal(t, FencedRevisionCompletionLimit, fencedSegmentLength(large))
}

func TestPreparedRangeRejectsFuturePendingEntry(t *testing.T) {
	t.Parallel()
	for _, kind := range []mvccpb.Event_EventType{mvccpb.PUT, mvccpb.DELETE} {
		t.Run(kind.String(), func(t *testing.T) {
			t.Parallel()
			observer, err := NewRevisionObserver(newControllerTestManager(), RevisionObserverOptions{})
			require.NoError(t, err)
			defer observer.Close()
			observer.snapshot.Store(&revisionObservation{discovery: backend.RevisionDiscovery{State: backend.RevisionState{VisibleRevision: 10}}})
			s := &Server{store: &Store{revisionObserver: observer}}
			txn := &Transaction{revision: 11, prepared: &preparedRangeFixture{}, pendingLatest: map[string]*pendingEntry{
				"key": {entry: &RevisionEntry{Key: []byte("key"), ModRevision: 11, Type: kind}},
			}}
			_, err = s.executePreparedRange(t.Context(), txn, &etcdserverpb.RangeRequest{Key: []byte("key")}, 10)
			require.ErrorIs(t, err, backend.ErrRevisionPreparationChanged, "use response revision, not mutable txn revision")
		})
	}
}
