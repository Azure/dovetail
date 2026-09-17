// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/pkg/etcderrors"
	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
	"github.com/Azure/dovetail/proto/etcd/mvccpb"
)

type preparedRangeFixture struct {
	backend.PreparedRevisionTxn
	events     []*backend.Event
	compacted  int64
	historical int64
}

func (p *preparedRangeFixture) GetCompactedRevision(context.Context) (int64, error) {
	return p.compacted, nil
}
func (p *preparedRangeFixture) RangeRevisionEvents(_ context.Context, _, _ []byte, rev int64) ([]*backend.Event, error) {
	p.historical = rev
	return p.events, nil
}

func TestPreparedRangeOverlay(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		request *etcdserverpb.RangeRequest
		keys    []string
		count   int64
		more    bool
		value   string
	}{
		{"latest", &etcdserverpb.RangeRequest{}, []string{"a", "c"}, 2, false, "new"},
		{"negative", &etcdserverpb.RangeRequest{Revision: -1}, []string{"a", "c"}, 2, false, "new"},
		{"historical", &etcdserverpb.RangeRequest{Revision: 5}, []string{"a", "b"}, 2, false, "old"},
		{"limit", &etcdserverpb.RangeRequest{Limit: 1}, []string{"a"}, 2, true, "new"},
		{"filtered count", &etcdserverpb.RangeRequest{MinModRevision: 11}, nil, 2, false, ""},
		{"count only", &etcdserverpb.RangeRequest{CountOnly: true, Limit: 1, MinModRevision: 11}, nil, 2, false, ""},
		{"keys only", &etcdserverpb.RangeRequest{KeysOnly: true}, []string{"a", "c"}, 2, false, ""},
		{"sort value", &etcdserverpb.RangeRequest{SortTarget: etcdserverpb.RangeRequest_VALUE, SortOrder: etcdserverpb.RangeRequest_DESCEND}, []string{"c", "a"}, 2, false, "zzz"},
		{"sort mod", &etcdserverpb.RangeRequest{SortTarget: etcdserverpb.RangeRequest_MOD, SortOrder: etcdserverpb.RangeRequest_DESCEND}, []string{"c", "a"}, 2, false, "zzz"},
		{"sort create", &etcdserverpb.RangeRequest{SortTarget: etcdserverpb.RangeRequest_CREATE, SortOrder: etcdserverpb.RangeRequest_ASCEND}, []string{"a", "c"}, 2, false, "new"},
		{"sort version", &etcdserverpb.RangeRequest{SortTarget: etcdserverpb.RangeRequest_VERSION, SortOrder: etcdserverpb.RangeRequest_ASCEND}, []string{"c", "a"}, 2, false, "zzz"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			reader := &preparedRangeFixture{events: []*backend.Event{{Key: []byte("a"), Value: []byte("old"), ModRevision: 5, CreateRevision: 2, Version: 1}, {Key: []byte("b"), Value: []byte("removed"), ModRevision: 5}}}
			txn := &Transaction{revision: 10, prepared: reader, pendingLatest: map[string]*pendingEntry{
				"a": {entry: &RevisionEntry{Key: []byte("a"), Value: []byte("new"), CreateRevision: 2, ModRevision: 10, Version: 2, Lease: 77}},
				"b": {entry: &RevisionEntry{Key: []byte("b"), Type: mvccpb.DELETE}},
				"c": {entry: &RevisionEntry{Key: []byte("c"), Value: []byte("zzz"), CreateRevision: 10, ModRevision: 10, Version: 1}},
			}}
			s := &Server{store: &mockStorer{}}
			// Use a durable observer with a known historical bound.
			observer, _ := NewRevisionObserver(newControllerTestManager(), RevisionObserverOptions{})
			defer observer.Close()
			observer.snapshot.Store(&revisionObservation{discovery: backend.RevisionDiscovery{State: backend.RevisionState{VisibleRevision: 10}}})
			s.store = &Store{revisionObserver: observer}
			tc.request.Key, tc.request.RangeEnd = []byte("a"), []byte("z")
			response, err := s.executePreparedRange(t.Context(), txn, tc.request, 10)
			require.NoError(t, err)
			require.Equal(t, tc.count, response.Count)
			require.Equal(t, tc.more, response.More)
			var keys []string
			for _, kv := range response.Kvs {
				keys = append(keys, string(kv.Key))
			}
			require.Equal(t, tc.keys, keys)
			if len(keys) > 0 {
				require.Equal(t, tc.value, string(response.Kvs[0].Value))
			}
			require.Equal(t, int64(10), response.Header.Revision)
		})
	}
}

func TestPreparedRangeRevisionErrors(t *testing.T) {
	t.Parallel()
	observer, _ := NewRevisionObserver(newControllerTestManager(), RevisionObserverOptions{})
	defer observer.Close()
	observer.snapshot.Store(&revisionObservation{discovery: backend.RevisionDiscovery{State: backend.RevisionState{VisibleRevision: 10}}})
	s := &Server{store: &Store{revisionObserver: observer}}
	txn := &Transaction{prepared: &preparedRangeFixture{compacted: 5}}
	_, err := s.executePreparedRange(t.Context(), txn, &etcdserverpb.RangeRequest{Revision: 4}, 10)
	require.ErrorIs(t, err, etcderrors.ErrGRPCCompacted)
	_, err = s.executePreparedRange(t.Context(), txn, &etcdserverpb.RangeRequest{Revision: 11}, 10)
	require.ErrorIs(t, err, etcderrors.ErrGRPCFutureRev)
	_, err = s.executePreparedRange(t.Context(), &Transaction{}, &etcdserverpb.RangeRequest{}, 10)
	require.ErrorIs(t, err, backend.ErrRevisionPlanRequired)
}

func TestPreparedRangeRejectsAheadOfHeader(t *testing.T) {
	t.Parallel()
	reader := &preparedRangeFixture{events: []*backend.Event{{Key: []byte("key"), ModRevision: 11}}}
	observer, _ := NewRevisionObserver(newControllerTestManager(), RevisionObserverOptions{})
	defer observer.Close()
	observer.snapshot.Store(&revisionObservation{discovery: backend.RevisionDiscovery{State: backend.RevisionState{VisibleRevision: 10}}})
	s := &Server{store: &Store{revisionObserver: observer}}
	_, err := s.executePreparedRange(t.Context(), &Transaction{prepared: reader}, &etcdserverpb.RangeRequest{Key: []byte("key")}, 10)
	require.ErrorIs(t, err, backend.ErrRevisionPreparationChanged)
}
