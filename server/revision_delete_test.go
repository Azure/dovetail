// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
	"github.com/Azure/dovetail/proto/etcd/mvccpb"
)

type preparedDeleteFixture struct {
	backend.PreparedRevisionTxn
	candidates []backend.DeleteCandidate
	alive      bool
	limit      int64
	leaseReads int
}

func (p *preparedDeleteFixture) IsLeaseAlive(context.Context, int64) (bool, error) {
	p.leaseReads++
	return p.alive, nil
}
func (p *preparedDeleteFixture) ForEachDeleteCandidate(_ context.Context, _, _ []byte, _ bool, limit int64, fn func(*backend.DeleteCandidate) bool) (int64, error) {
	p.limit = limit
	for i := range p.candidates {
		if limit > 0 && int64(i) >= limit {
			break
		}
		if !fn(&p.candidates[i]) {
			break
		}
	}
	return int64(len(p.candidates)), nil
}

func TestPreparedDeletePendingMerge(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		cap   int64
		alive bool
		want  []string
	}{
		{"unlimited expired masks database", 0, false, []string{"b", "c"}},
		{"cap expired masks database", 1, false, []string{"b"}},
		{"cap live replacement", 1, true, []string{"a"}},
		{"unlimited live replacement", 0, true, []string{"a", "b", "c"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			reader := &preparedDeleteFixture{alive: tc.alive, candidates: []backend.DeleteCandidate{{Key: []byte("a"), Value: []byte("sql-a"), EventID: 8}, {Key: []byte("b"), Value: []byte("sql-b"), EventID: 9}}}
			txn := &Transaction{prepared: reader, pendingLatest: map[string]*pendingEntry{
				"a": {entry: &RevisionEntry{Key: []byte("a"), Value: []byte("pending-a"), ModRevision: 10, CreateRevision: 2, Version: 3, Lease: 77, PrevEventID: 8}},
				"c": {entry: &RevisionEntry{Key: []byte("c"), Value: []byte("pending-c"), ModRevision: 10, CreateRevision: 10, Version: 1}},
				"d": {entry: &RevisionEntry{Key: []byte("d"), Type: mvccpb.DELETE}},
				"0": {entry: &RevisionEntry{Key: []byte("0"), Value: []byte("disjoint")}},
			}}
			s := &Server{opts: &Options{MaxDeleteRange: tc.cap}}
			resp, err := s.executeDeleteRangeInTxn(t.Context(), txn, &etcdserverpb.DeleteRangeRequest{Key: []byte("a"), RangeEnd: []byte{0}, PrevKv: true}, 10)
			require.NoError(t, err)
			var keys []string
			for _, kv := range resp.PrevKvs {
				keys = append(keys, string(kv.Key))
				if string(kv.Key) == "a" {
					require.Equal(t, "pending-a", string(kv.Value))
					require.Equal(t, int64(10), kv.ModRevision)
					require.Equal(t, int64(3), kv.Version)
				}
			}
			require.Equal(t, tc.want, keys)
			require.Equal(t, 1, reader.leaseReads)
			if tc.cap > 0 {
				require.Equal(t, tc.cap+3, reader.limit)
			} else {
				require.Zero(t, reader.limit)
			}
			for _, qe := range txn.queuedEntries {
				if string(qe.key) == "a" || string(qe.key) == "c" {
					require.Empty(t, qe.entry.Value)
					if string(qe.key) == "a" {
						require.Equal(t, int64(8), qe.entry.PrevEventID)
					} else {
						require.Zero(t, qe.entry.PrevEventID)
					}
				}
				ReleaseRevisionEntry(qe.entry)
			}
		})
	}
}

func TestPreparedDeleteLimitOverflow(t *testing.T) {
	t.Parallel()
	pending := map[string]*pendingEntry{"a": {entry: &RevisionEntry{}}}
	_, err := preparedDeleteQueryLimit(math.MaxInt64, []byte("a"), []byte{0}, pending)
	require.ErrorIs(t, err, backend.ErrRevisionLimit)
	limit, err := preparedDeleteQueryLimit(0, []byte("a"), []byte{0}, pending)
	require.NoError(t, err)
	require.Zero(t, limit)
}

func TestPreparedDeleteBudgetBothBranches(t *testing.T) {
	t.Parallel()
	put := &etcdserverpb.RequestOp{Request: &etcdserverpb.RequestOp_RequestPut{RequestPut: &etcdserverpb.PutRequest{IgnoreLease: true}}}
	del := &etcdserverpb.RequestOp{Request: &etcdserverpb.RequestOp_RequestDeleteRange{RequestDeleteRange: &etcdserverpb.DeleteRangeRequest{}}}
	inner := &etcdserverpb.RequestOp{Request: &etcdserverpb.RequestOp_RequestTxn{RequestTxn: &etcdserverpb.TxnRequest{Success: []*etcdserverpb.RequestOp{put, del}, Failure: []*etcdserverpb.RequestOp{put, del}}}}
	reads, err := PreparationReadBudgetForCommands([]Command{&TxnCommand{request: &etcdserverpb.TxnRequest{Success: []*etcdserverpb.RequestOp{put, del}, Failure: []*etcdserverpb.RequestOp{inner}}}})
	require.NoError(t, err)
	require.Equal(t, 1+6*2+3*3, reads)
}
