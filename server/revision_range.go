// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"bytes"
	"cmp"
	"context"
	"slices"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/pkg/etcderrors"
	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
	"github.com/Azure/dovetail/proto/etcd/mvccpb"
)

func (s *Server) executePreparedRange(ctx context.Context, txn *Transaction, request *etcdserverpb.RangeRequest, revision int64) (*etcdserverpb.RangeResponse, error) {
	if txn == nil || txn.prepared == nil {
		return nil, backend.ErrRevisionPlanRequired
	}
	request = normalizeRangeRequestRevision(request)
	compacted, err := txn.prepared.GetCompactedRevision(ctx)
	if err != nil {
		return nil, err
	}
	if request.Revision > 0 && request.Revision < compacted {
		return nil, etcderrors.ErrGRPCCompacted
	}
	if request.Revision > s.store.SafeRevision() {
		return nil, etcderrors.ErrGRPCFutureRev
	}
	events, err := txn.prepared.RangeRevisionEvents(ctx, request.Key, request.RangeEnd, request.Revision)
	if err != nil {
		return nil, err
	}
	values := make(map[string]*mvccpb.KeyValue, len(events))
	for _, e := range events {
		if request.Revision == 0 && e.ModRevision > revision {
			// An allocation can precede a later committed writer. Re-evaluate
			// this logical attempt at a fresh revision, never return future data
			// beneath the enclosing transaction's response header.
			return nil, backend.ErrRevisionPreparationChanged
		}
		if e.EventType == backend.EventTypeDelete {
			continue
		}
		values[string(e.Key)] = &mvccpb.KeyValue{Key: bytes.Clone(e.Key), Value: bytes.Clone(e.Value), CreateRevision: e.CreateRevision, ModRevision: e.ModRevision, Version: e.Version, Lease: e.LeaseID}
	}
	if request.Revision == 0 {
		for key, pending := range txn.pendingLatest {
			if !txnDeleteIntervalsContain([]txnDeleteInterval{{start: request.Key, end: request.RangeEnd}}, []byte(key)) {
				continue
			}
			e := pending.entry
			if e.ModRevision > revision {
				return nil, backend.ErrRevisionPreparationChanged
			}
			if e.Type == mvccpb.DELETE {
				delete(values, key)
				continue
			}
			values[key] = &mvccpb.KeyValue{Key: bytes.Clone(e.Key), Value: bytes.Clone(e.Value), CreateRevision: e.CreateRevision, ModRevision: e.ModRevision, Version: e.Version, Lease: e.Lease}
		}
	}
	response := &etcdserverpb.RangeResponse{Header: newResponseHeaderRevision(s.clusterInfo, revision), Count: int64(len(values))}
	// Count is the key predicate cardinality before revision filters, and
	// CountOnly does not apply either filters or limit, matching existing Range.
	if request.CountOnly {
		return response, nil
	}
	for _, kv := range values {
		if rangeKeyValueMatchesRequest(kv, request) {
			response.Kvs = append(response.Kvs, kv)
		}
	}
	slices.SortFunc(response.Kvs, func(a, b *mvccpb.KeyValue) int {
		order := bytes.Compare(a.Key, b.Key)
		if request.SortOrder != etcdserverpb.RangeRequest_NONE {
			switch request.SortTarget {
			case etcdserverpb.RangeRequest_VERSION:
				order = cmp.Compare(a.Version, b.Version)
			case etcdserverpb.RangeRequest_CREATE:
				order = cmp.Compare(a.CreateRevision, b.CreateRevision)
			case etcdserverpb.RangeRequest_MOD:
				order = cmp.Compare(a.ModRevision, b.ModRevision)
			case etcdserverpb.RangeRequest_VALUE:
				order = bytes.Compare(a.Value, b.Value)
			}
			if order == 0 {
				order = bytes.Compare(a.Key, b.Key)
			}
			if request.SortOrder == etcdserverpb.RangeRequest_DESCEND {
				order = -order
			}
		}
		return order
	})
	if request.Limit > 0 && int64(len(response.Kvs)) > request.Limit {
		response.More = true
		response.Kvs = response.Kvs[:request.Limit]
	}
	if request.KeysOnly {
		for _, kv := range response.Kvs {
			kv.Value = nil
		}
	}
	return response, nil
}
