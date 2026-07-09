// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"bytes"
	"context"
	"errors"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/backend/postgres"
	"github.com/Azure/dovetail/pkg/logger"

	"github.com/Azure/dovetail/pkg/etcderrors"
	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
	"github.com/Azure/dovetail/proto/etcd/mvccpb"
)

func (s *Server) executeRangeInTxn(ctx context.Context, request *etcdserverpb.RangeRequest, responseRevision int64) (*etcdserverpb.RangeResponse, error) {
	resp := &etcdserverpb.RangeResponse{Header: newResponseHeaderRevision(s.clusterInfo, responseRevision)}

	// For latest Range queries (not historical, not single-key), serve directly
	// from kv_latest via the read pool (one pooled query per request, no batching).
	// Otherwise fall through to the snapshot path below (which materializes values
	// from kv_events) — only reachable for non-postgres backends in tests.
	if request.Revision == 0 && len(request.RangeEnd) > 0 {
		if store, ok := s.store.(*Store); ok {
			if _, isPG := store.backend.(*postgres.Backend); isPG {
				return s.executeRangeDirect(ctx, request, resp, store, responseRevision)
			}
		}
	}

	// Single-key lookups for latest value - try stateless path first.
	// This avoids connection pool contention by not acquiring a dedicated transaction.
	if len(request.RangeEnd) == 0 && request.Revision == 0 {
		if store, ok := s.store.(*Store); ok {
			event, found, err := store.GetLatestStateless(ctx, request.Key)
			if err != nil {
				return nil, err
			}
			if found && event != nil {
				// Filter tombstones
				if event.EventType == backend.EventTypeDelete {
					return resp, nil
				}

				// On the leader, kv_latest may contain keys committed
				// out-of-order ahead of the watermark (SafeRevision).
				// Fall back to kv_events for the version at or before
				// the response revision. Skipped on followers where the
				// watermark lags due to pg_notify propagation latency.
				if !s.isFollower() && responseRevision > 0 && event.ModRevision > responseRevision {
					fallbackEvent, fbErr := store.GetEventAtRevisionStateless(ctx, request.Key, responseRevision)
					if fbErr != nil {
						return nil, fbErr
					}
					if fallbackEvent == nil || fallbackEvent.EventType == backend.EventTypeDelete {
						return resp, nil
					}
					event = fallbackEvent
				}

				kv := &mvccpb.KeyValue{
					Key:            event.Key,
					CreateRevision: event.CreateRevision,
					ModRevision:    event.ModRevision,
					Version:        event.Version,
					Lease:          event.LeaseID,
					Value:          event.Value,
				}
				if request.KeysOnly {
					kv.Value = nil
				}
				resp.Kvs = append(resp.Kvs, kv)
				resp.Count = 1
				return resp, nil
			}
			// Not found via stateless path - return empty response
			return resp, nil
		}
	}

	var err error
	// Create a new snapshot for the queries because under concurrent writes, the passed in snapshot might be too
	// old and not able to see latest commits.
	txnSnapshot, err := s.store.Snapshot(ctx)
	if err != nil {
		return nil, err
	}
	defer txnSnapshot.Close()

	// Single-key lookups at specific revision
	if request.Revision != 0 && len(request.RangeEnd) == 0 {
		if request.Revision < s.store.CompactedRevision() {
			return nil, etcderrors.ErrGRPCCompacted
		}
		entry, err := txnSnapshot.GetAtRevision(ctx, request.Key, request.Revision)
		if err != nil {
			return nil, err
		}
		if entry == nil || entry.Kv == nil || entry.Type == mvccpb.DELETE {
			return resp, nil
		}

		resp.Kvs = append(resp.Kvs, entry.Kv)
		resp.Count = 1
		return resp, nil
	}

	// Single-key lookups for latest value
	if len(request.RangeEnd) == 0 {
		packed, err := txnSnapshot.GetLatest(ctx, request.Key)
		if err != nil {
			return nil, err
		}

		if packed != nil {
			if packed.EventType() == mvccpb.DELETE {
				return resp, nil
			}

			if logger.IsDebug() {
				logger.DebugContext(ctx, "Range latest key",
					"key", string(packed.Key()),
					"modRev", packed.ModRevision(),
					"createRev", packed.CreateRevision(),
					"version", packed.Version(),
					"lease", packed.Lease())
			}

			kv := &mvccpb.KeyValue{
				Key:            packed.Key(),
				CreateRevision: packed.CreateRevision(),
				ModRevision:    packed.ModRevision(),
				Version:        packed.Version(),
				Lease:          packed.Lease(),
				Value:          packed.Value(),
			}

			if request.KeysOnly {
				kv.Value = nil
			}
			resp.Kvs = append(resp.Kvs, kv)
			resp.Count = 1
		}

		return resp, nil
	}

	// Range queries via SQL pushdown. Latest (non-historical) ranges are always
	// served by the direct-latest multiplexer above; only historical (revisioned)
	// ranges reach this snapshot path.
	if request.Revision == 0 {
		return nil, errors.New("latest range queries must be served by the read multiplexer")
	}
	opts := buildRangeQueryOptions(request)

	var entries []backend.LatestEntry
	var hasMore bool
	entries, resp.Count, hasMore, err = txnSnapshot.RangeAtRevisionWithOptions(ctx, request.Revision, opts)
	if err != nil {
		return nil, err
	}

	// For CountOnly, we're done (racy counts from out-of-order commits are acceptable)
	if request.CountOnly {
		return resp, nil
	}

	// Fetch actual values from cache
	events, err := txnSnapshot.GetEventsOrdered(ctx, entries)
	if err != nil {
		return nil, err
	}

	// Build KeyValue slice from events
	kvs := make([]*mvccpb.KeyValue, 0, len(events))
	for _, event := range events {
		kv := &mvccpb.KeyValue{
			Key:            event.Key,
			CreateRevision: event.CreateRevision,
			ModRevision:    event.ModRevision,
			Version:        event.Version,
			Lease:          event.LeaseID,
			Value:          event.Value,
		}

		if request.KeysOnly {
			kv.Value = nil
		}

		kvs = append(kvs, kv)
	}

	resp.Kvs = kvs
	resp.More = hasMore

	if logger.IsDebug() {
		for _, kv := range resp.Kvs {
			logger.DebugContext(ctx, "Range Found", "key", string(kv.Key), "modRev", kv.ModRevision, "createRev", kv.CreateRevision, "version", kv.Version, "lease", kv.Lease)
		}
	}

	return resp, nil
}

// executeRangeDirect handles latest Range queries by serving them directly from
// kv_latest through the read pool (one pooled query per request; pgxpool blocks on
// Acquire when the pool is saturated, bounding concurrency to the pool size).
func (s *Server) executeRangeDirect(ctx context.Context, request *etcdserverpb.RangeRequest, resp *etcdserverpb.RangeResponse, store *Store, responseRevision int64) (*etcdserverpb.RangeResponse, error) {
	// Bound concurrent LIST materialization to protect the heap under a list storm
	// (thousands of simultaneous full-namespace LISTs). nil sem = unbounded.
	if s.rangeInflightSem != nil {
		select {
		case s.rangeInflightSem <- struct{}{}:
			defer func() { <-s.rangeInflightSem }()
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	opts := buildRangeQueryOptions(request)

	// Single-hop direct-latest path: full serving data (including value) comes
	// straight from kv_latest in a single hop (no second fetch from kv_events).
	directRows, count, hasMore, err := store.RangeLatestDirect(ctx, opts)
	if err != nil {
		return nil, err
	}

	resp.Count = count
	resp.More = hasMore

	// For CountOnly, we're done (racy counts from out-of-order commits are acceptable)
	if request.CountOnly {
		return resp, nil
	}

	kvs := make([]*mvccpb.KeyValue, 0, len(directRows))
	// Back the common-path KeyValue structs with one contiguous array (one
	// allocation) rather than one heap object per row, to keep the LIST path's
	// object count — and thus GC mark/sweep cost — low under high concurrency.
	// Key/Value byte slices already point into the scan arenas (no copy here).
	kvBacking := make([]mvccpb.KeyValue, len(directRows))
	kvNext := 0
	for _, row := range directRows {
		if !s.isFollower() && responseRevision > 0 && row.ModRevision > responseRevision {
			// kv_latest was updated beyond SafeRevision by a concurrent batch.
			// Fall back to kv_events for the version at or before SafeRevision.
			fallback, fbErr := store.GetEventAtRevisionStateless(ctx, row.Key, responseRevision)
			if fbErr != nil {
				return nil, fbErr
			}
			if fallback == nil || fallback.EventType == backend.EventTypeDelete {
				continue // Key did not exist at SafeRevision
			}
			kv := &mvccpb.KeyValue{
				Key:            fallback.Key,
				CreateRevision: fallback.CreateRevision,
				ModRevision:    fallback.ModRevision,
				Version:        fallback.Version,
				Lease:          fallback.LeaseID,
				Value:          fallback.Value,
			}
			if request.KeysOnly {
				kv.Value = nil
			}
			kvs = append(kvs, kv)
			continue
		}

		kv := &kvBacking[kvNext]
		kvNext++
		kv.Key = row.Key
		kv.CreateRevision = row.CreateRevision
		kv.ModRevision = row.ModRevision
		kv.Version = row.Version
		kv.Lease = row.LeaseID
		if !request.KeysOnly {
			kv.Value = row.Value
		}
		kvs = append(kvs, kv)
	}

	resp.Kvs = kvs

	if logger.IsDebug() {
		for _, kv := range resp.Kvs {
			logger.DebugContext(ctx, "Range Found (direct)", "key", string(kv.Key), "modRev", kv.ModRevision, "createRev", kv.CreateRevision, "version", kv.Version, "lease", kv.Lease)
		}
	}

	return resp, nil
}

// buildRangeQueryOptions converts a RangeRequest to RangeQueryOptions for SQL pushdown.
func buildRangeQueryOptions(request *etcdserverpb.RangeRequest) *backend.RangeQueryOptions {
	opts := &backend.RangeQueryOptions{
		StartKey:          request.Key,
		MinModRevision:    request.MinModRevision,
		MaxModRevision:    request.MaxModRevision,
		MinCreateRevision: request.MinCreateRevision,
		MaxCreateRevision: request.MaxCreateRevision,
		Limit:             request.Limit,
		CountOnly:         request.CountOnly,
		KeysOnly:          request.KeysOnly,
	}

	// Compute EndKey based on request type
	if bytes.Equal(request.RangeEnd, []byte("\x00")) {
		// \x00 means unbounded (WithFromKey) - query all keys >= startKey
		opts.EndKey = nil
	} else if isPrefixRange(request.Key, request.RangeEnd) {
		// Prefix query - convert to proper end key by incrementing last byte
		opts.EndKey = make([]byte, len(request.Key))
		copy(opts.EndKey, request.Key)
		if len(opts.EndKey) > 0 {
			opts.EndKey[len(opts.EndKey)-1]++
		}
	} else {
		// Explicit range
		opts.EndKey = request.RangeEnd
	}

	// Map sort target
	switch request.SortTarget {
	case etcdserverpb.RangeRequest_KEY:
		opts.SortTarget = backend.SortByKey
	case etcdserverpb.RangeRequest_CREATE:
		opts.SortTarget = backend.SortByCreate
	case etcdserverpb.RangeRequest_MOD:
		opts.SortTarget = backend.SortByMod
	case etcdserverpb.RangeRequest_VERSION:
		opts.SortTarget = backend.SortByVersion
	case etcdserverpb.RangeRequest_VALUE:
		opts.SortTarget = backend.SortByValue
	default:
		opts.SortTarget = backend.SortByKey
	}

	// Map sort order
	switch request.SortOrder {
	case etcdserverpb.RangeRequest_ASCEND:
		opts.SortOrder = backend.SortAscend
	case etcdserverpb.RangeRequest_DESCEND:
		opts.SortOrder = backend.SortDescend
	default:
		opts.SortOrder = backend.SortAscend
	}

	return opts
}
