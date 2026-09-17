// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"bytes"
	"context"
	"math"
	"slices"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
	"github.com/Azure/dovetail/proto/etcd/mvccpb"
)

func preparedDeleteQueryLimit(limit int64, start, end []byte, pending map[string]*pendingEntry) (int64, error) {
	if limit <= 0 {
		return 0, nil
	}
	interval := []txnDeleteInterval{{start: start, end: end}}
	for key := range pending {
		if !txnDeleteIntervalsContain(interval, []byte(key)) {
			continue
		}
		if limit == math.MaxInt64 {
			return 0, backend.ErrRevisionLimit
		}
		limit++
	}
	return limit, nil
}

func (s *Server) executePreparedDeleteRange(ctx context.Context, txn *Transaction, request *etcdserverpb.DeleteRangeRequest, revision int64) (*etcdserverpb.DeleteRangeResponse, error) {
	limit, err := preparedDeleteQueryLimit(s.opts.MaxDeleteRange, request.Key, request.RangeEnd, txn.pendingLatest)
	if err != nil {
		return nil, err
	}
	candidates := make(map[string]*backend.DeleteCandidate)
	_, err = txn.prepared.ForEachDeleteCandidate(ctx, request.Key, request.RangeEnd, request.PrevKv, limit, func(c *backend.DeleteCandidate) bool {
		copy := *c
		copy.Key, copy.Value = bytes.Clone(c.Key), bytes.Clone(c.Value)
		candidates[string(copy.Key)] = &copy
		return true
	})
	if err != nil {
		return nil, err
	}
	interval := []txnDeleteInterval{{start: request.Key, end: request.RangeEnd}}
	for key, pending := range txn.pendingLatest {
		if !txnDeleteIntervalsContain(interval, []byte(key)) {
			continue
		}
		// A pending tombstone or expired attachment masks the SQL candidate;
		// it must not resurrect that key's older database version.
		delete(candidates, key)
		e := pending.entry
		if e.Type == mvccpb.DELETE {
			continue
		}
		if e.Lease > 0 {
			alive, err := txn.prepared.IsLeaseAlive(ctx, e.Lease)
			if err != nil {
				return nil, err
			}
			if !alive {
				continue
			}
		}
		candidates[key] = &backend.DeleteCandidate{Key: bytes.Clone(e.Key), Value: bytes.Clone(e.Value), EventID: e.PrevEventID,
			CreateRevision: e.CreateRevision, ModRevision: e.ModRevision, Version: e.Version, LeaseID: e.Lease}
	}
	keys := make([]string, 0, len(candidates))
	for key := range candidates {
		keys = append(keys, key)
	}
	slices.Sort(keys) // Go string order is bytewise key order.
	if s.opts.MaxDeleteRange > 0 && int64(len(keys)) > s.opts.MaxDeleteRange {
		keys = keys[:s.opts.MaxDeleteRange]
	}
	response := &etcdserverpb.DeleteRangeResponse{Header: newResponseHeaderRevision(s.clusterInfo, revision)}
	// Candidate data is independent of pendingLatest, which deleteKey mutates.
	for _, key := range keys {
		c := candidates[key]
		kv := &mvccpb.KeyValue{Key: c.Key, Value: c.Value, CreateRevision: c.CreateRevision, ModRevision: c.ModRevision, Version: c.Version, Lease: c.LeaseID}
		prev, err := s.deleteKey(ctx, kv, c.EventID, revision, txn)
		if err != nil {
			return nil, err
		}
		response.Deleted++
		if request.PrevKv {
			response.PrevKvs = append(response.PrevKvs, prev)
		}
	}
	return response, nil
}
