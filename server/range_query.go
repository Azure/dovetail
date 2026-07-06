// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"bytes"
	"context"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/pkg/logger"

	"github.com/Azure/dovetail/pkg/etcderrors"
	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
	"github.com/Azure/dovetail/proto/etcd/mvccpb"
)

func (s *Server) executeRangeInTxn(ctx context.Context, request *etcdserverpb.RangeRequest, responseRevision int64) (*etcdserverpb.RangeResponse, error) {
	resp := &etcdserverpb.RangeResponse{Header: newResponseHeaderRevision(s.clusterInfo, responseRevision)}

	// For latest Range queries (not historical, not single-key), try the multiplexed path.
	// This avoids per-query connection pool acquisition which is the main bottleneck.
	if request.Revision == 0 && len(request.RangeEnd) > 0 {
		if store, ok := s.store.(*Store); ok {
			return s.executeRangeViaMultiplexer(ctx, request, resp, store, responseRevision)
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

	// Range queries - use SQL pushdown (fallback path for historical queries)
	opts := buildRangeQueryOptions(request)

	var entries []backend.LatestEntry
	var hasMore bool

	if request.Revision != 0 {
		// Historical range query
		entries, resp.Count, hasMore, err = txnSnapshot.RangeAtRevisionWithOptions(ctx, request.Revision, opts)
	} else {
		// Latest range query (fallback when multiplexer not available)
		entries, resp.Count, hasMore, err = txnSnapshot.RangeLatestWithOptions(ctx, opts)
	}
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

// executeRangeViaMultiplexer handles latest Range queries using the multiplexed path.
// This avoids per-query connection pool acquisition, reducing contention.
func (s *Server) executeRangeViaMultiplexer(ctx context.Context, request *etcdserverpb.RangeRequest, resp *etcdserverpb.RangeResponse, store *Store, responseRevision int64) (*etcdserverpb.RangeResponse, error) {
	opts := buildRangeQueryOptions(request)

	// Try the single-hop direct-latest path first. Eligible requests return full
	// serving data directly from kv_latest, bypassing EventCache/EventFetchBatcher
	// and the GetEventsOrderedStateless pipeline.
	directRows, entries, count, hasMore, err := store.RangeLatestDirect(ctx, opts)
	if err != nil {
		return nil, err
	}

	resp.Count = count
	resp.More = hasMore

	// For CountOnly, we're done (racy counts from out-of-order commits are acceptable)
	if request.CountOnly {
		return resp, nil
	}

	if directRows != nil {
		// Direct-latest path: build the response straight from kv_latest rows.
		kvs := make([]*mvccpb.KeyValue, 0, len(directRows))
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

			kv := &mvccpb.KeyValue{
				Key:            row.Key,
				CreateRevision: row.CreateRevision,
				ModRevision:    row.ModRevision,
				Version:        row.Version,
				Lease:          row.LeaseID,
				Value:          row.Value,
			}
			if request.KeysOnly {
				kv.Value = nil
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

	// Legacy path: metadata entries + event fetch for non-eligible requests.
	// Fetch actual values using stateless event fetcher
	events, err := store.GetEventsOrderedStateless(ctx, entries)
	if err != nil {
		return nil, err
	}

	// Build KeyValue slice from events.
	// On the leader, when responseRevision == SafeRevision, keys whose
	// kv_latest has been updated beyond SafeRevision need a fallback to
	// kv_events. This is skipped on followers where the local watermark
	// lags behind PostgreSQL due to pg_notify propagation latency.
	kvs := make([]*mvccpb.KeyValue, 0, len(events))
	for _, event := range events {
		if !s.isFollower() && responseRevision > 0 && event.ModRevision > responseRevision {
			// kv_latest was updated beyond SafeRevision by a concurrent batch.
			// Fall back to kv_events for the version at or before SafeRevision.
			fallback, fbErr := store.GetEventAtRevisionStateless(ctx, event.Key, responseRevision)
			if fbErr != nil {
				return nil, fbErr
			}
			if fallback == nil || fallback.EventType == backend.EventTypeDelete {
				continue // Key did not exist at SafeRevision
			}
			event = fallback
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

		kvs = append(kvs, kv)
	}

	resp.Kvs = kvs

	if logger.IsDebug() {
		for _, kv := range resp.Kvs {
			logger.DebugContext(ctx, "Range Found (multiplexed)", "key", string(kv.Key), "modRev", kv.ModRevision, "createRev", kv.CreateRevision, "version", kv.Version, "lease", kv.Lease)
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
