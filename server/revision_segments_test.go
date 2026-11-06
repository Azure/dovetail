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
	putKey := func(key string) *QueuedCommand {
		return &QueuedCommand{Command: &PutCommand{request: &etcdserverpb.PutRequest{Key: []byte(key)}}}
	}
	putOp := func(key string) *etcdserverpb.RequestOp {
		return &etcdserverpb.RequestOp{Request: &etcdserverpb.RequestOp_RequestPut{RequestPut: &etcdserverpb.PutRequest{Key: []byte(key)}}}
	}
	rangeOp := func(key, end string) *etcdserverpb.RequestOp {
		return &etcdserverpb.RequestOp{Request: &etcdserverpb.RequestOp_RequestRange{RequestRange: &etcdserverpb.RangeRequest{Key: []byte(key), RangeEnd: []byte(end)}}}
	}
	txnOf := func(req *etcdserverpb.TxnRequest) *QueuedCommand {
		return &QueuedCommand{Command: &TxnCommand{request: req}}
	}
	cas := func(key string) *QueuedCommand {
		return txnOf(&etcdserverpb.TxnRequest{
			Compare: []*etcdserverpb.Compare{{Key: []byte(key), Target: etcdserverpb.Compare_MOD}},
			Success: []*etcdserverpb.RequestOp{putOp(key)},
			Failure: []*etcdserverpb.RequestOp{rangeOp(key, "")},
		})
	}
	readTxn := func(key, end string) *QueuedCommand {
		return txnOf(&etcdserverpb.TxnRequest{Success: []*etcdserverpb.RequestOp{rangeOp(key, end)}})
	}
	rangeCompare := txnOf(&etcdserverpb.TxnRequest{Compare: []*etcdserverpb.Compare{{Key: []byte("a"), RangeEnd: []byte("b")}}})
	nested := txnOf(&etcdserverpb.TxnRequest{Success: []*etcdserverpb.RequestOp{{Request: &etcdserverpb.RequestOp_RequestTxn{RequestTxn: &etcdserverpb.TxnRequest{}}}}})
	txnRangeDelete := txnOf(&etcdserverpb.TxnRequest{Success: []*etcdserverpb.RequestOp{{Request: &etcdserverpb.RequestOp_RequestDeleteRange{RequestDeleteRange: &etcdserverpb.DeleteRangeRequest{Key: []byte("a"), RangeEnd: []byte("b")}}}}})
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
		{"disjoint CAS txns share", []*QueuedCommand{cas("a"), cas("b"), cas("c")}, []int{3}},
		{"txn after put on its key", []*QueuedCommand{putKey("a"), cas("a"), cas("b")}, []int{1, 2}},
		{"put after txn on its key", []*QueuedCommand{cas("a"), putKey("b"), putKey("a")}, []int{2, 1}},
		{"overlapping txns", []*QueuedCommand{cas("a"), cas("a")}, []int{1, 1}},
		{"puts may overlap each other", []*QueuedCommand{putKey("a"), putKey("a"), cas("b")}, []int{3}},
		{"point read in txn", []*QueuedCommand{readTxn("a", ""), cas("b")}, []int{2}},
		{"range read in txn", []*QueuedCommand{readTxn("a", "b"), cas("c")}, []int{1, 1}},
		{"range compare", []*QueuedCommand{rangeCompare, cas("c")}, []int{1, 1}},
		{"nested txn", []*QueuedCommand{nested, cas("c")}, []int{1, 1}},
		{"range delete inside txn", []*QueuedCommand{txnRangeDelete, cas("c")}, []int{1, 1}},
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
