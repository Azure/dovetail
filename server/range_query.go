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

func (s *Server) executeRangeInTxn(ctx context.Context, request *etcdserverpb.RangeRequest, responseRevision int64, allowShadowServe bool) (*etcdserverpb.RangeResponse, error) {
	request = normalizeRangeRequestRevision(request)
	resp := &etcdserverpb.RangeResponse{Header: newResponseHeaderRevision(s.clusterInfo, responseRevision)}

	// Latest Range queries are served directly from kv_latest. The backend
	// reconstructs ahead-of-SafeRevision rows for leaders before applying range
	// semantics; followers intentionally use their latest local view.
	if request.Revision == 0 && len(request.RangeEnd) > 0 {
		if store, ok := s.store.(*Store); ok {
			if _, isPG := store.backend.(*postgres.Backend); isPG {
				return s.executeRangeDirect(ctx, request, resp, store, responseRevision, allowShadowServe)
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
				appendExactRangeResult(resp, request, kv)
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

		appendExactRangeResult(resp, request, entry.Kv)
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

			appendExactRangeResult(resp, request, kv)
		}

		return resp, nil
	}

	// Range queries via SQL pushdown. Latest PostgreSQL ranges return through the
	// direct path above; only historical ranges reach this snapshot path.
	if request.Revision == 0 {
		return nil, errors.New("latest range queries must be served directly")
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

func normalizeRangeRequestRevision(request *etcdserverpb.RangeRequest) *etcdserverpb.RangeRequest {
	if request.Revision >= 0 {
		return request
	}
	requestCopy := request.CloneVT()
	requestCopy.Revision = 0
	return requestCopy
}

func appendExactRangeResult(resp *etcdserverpb.RangeResponse, request *etcdserverpb.RangeRequest, kv *mvccpb.KeyValue) {
	resp.Count = 1
	if request.CountOnly || !rangeKeyValueMatchesRequest(kv, request) {
		return
	}

	result := &mvccpb.KeyValue{
		Key:            kv.Key,
		CreateRevision: kv.CreateRevision,
		ModRevision:    kv.ModRevision,
		Version:        kv.Version,
		Value:          kv.Value,
		Lease:          kv.Lease,
	}
	if request.KeysOnly {
		result.Value = nil
	}
	resp.Kvs = append(resp.Kvs, result)
}

func rangeKeyValueMatchesRequest(kv *mvccpb.KeyValue, request *etcdserverpb.RangeRequest) bool {
	return (request.MinModRevision == 0 || kv.ModRevision >= request.MinModRevision) &&
		(request.MaxModRevision == 0 || kv.ModRevision <= request.MaxModRevision) &&
		(request.MinCreateRevision == 0 || kv.CreateRevision >= request.MinCreateRevision) &&
		(request.MaxCreateRevision == 0 || kv.CreateRevision <= request.MaxCreateRevision)
}

// executeRangeDirect handles latest Range queries by serving them directly from
// kv_latest through the read pool (one pooled query per request; pgxpool blocks on
// Acquire when the pool is saturated, bounding concurrency to the pool size).
func (s *Server) executeRangeDirect(ctx context.Context, request *etcdserverpb.RangeRequest, resp *etcdserverpb.RangeResponse, store *Store, responseRevision int64, allowShadowServe bool) (*etcdserverpb.RangeResponse, error) {
	// Shadow serving is eligible only on the leader/single-instance, for
	// top-level (non-Txn) canonical /registry/.../ prefix ranges whose range end
	// is the exact prefix successor. The classifier is a superset of what the
	// shadow can answer; TryCount returns ok=false for anything it cannot serve
	// exactly (not ready, lagging the pinned revision, or deeper than maxDepth),
	// so a miss safely falls through to the authoritative SQL COUNT path.
	shadowEligible := allowShadowServe && !s.isFollower() &&
		isCanonicalKubernetesPrefixRange(request.Key, request.RangeEnd)

	// CountOnly fast path: evaluated BEFORE the read-pool admission acquire so a
	// memory-served count consumes no pool slot and does not couple to pgxpool
	// saturation. The count and Header.Revision are both pinned to
	// responseRevision (== SafeRevision on the leader), matching etcd semantics.
	if shadowEligible && request.CountOnly {
		if count, ok := store.CanonicalPrefixCount(request.Key, responseRevision); ok {
			resp.Count = count
			resp.More = false
			store.recordCanonicalCountOnlyHit()
			return resp, nil
		}
	}

	release, err := s.acquireRangeAdmission(ctx, request.CountOnly)
	if err != nil {
		return nil, err
	}
	defer release()

	opts := buildRangeQueryOptions(request)

	// List total: use the shadow's pre-filter live-key total (pinned to the same
	// revision as this page) as the returned Count, suppressing the SQL COUNT(*).
	// Page rows and More are still computed from the Limit+1 SQL page. This is
	// correct with or without revision filters because etcd Count is pre-filter.
	if shadowEligible && !request.CountOnly {
		if count, ok := store.CanonicalPrefixCount(request.Key, responseRevision); ok {
			c := count
			opts.KnownCount = &c
			store.recordCanonicalListTotalHit()
		}
	}

	// Single-hop direct-latest path: full serving data (including value) comes
	// straight from kv_latest in a single hop (no second fetch from kv_events).
	safeRevision := int64(0)
	if !s.isFollower() {
		safeRevision = responseRevision
	}
	if carrier := directRangeCarrierFromContext(ctx); carrier != nil && !request.CountOnly {
		carrier.start(resp.Header)
		count, hasMore, err := store.RangeLatestDirectEncoded(ctx, opts, safeRevision, carrier)
		if err != nil {
			return nil, err
		}
		resp.Count = count
		resp.More = hasMore
		return resp, nil
	}

	directRows, count, hasMore, err := store.RangeLatestDirect(ctx, opts, safeRevision)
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

func (s *Server) acquireRangeAdmission(ctx context.Context, countOnly bool) (func(), error) {
	// Count-only ranges do not materialize values, but receive a separate bound so
	// they cannot consume every read connection or saturate PostgreSQL under load.
	inflightSem := s.rangeInflightSem
	if countOnly {
		inflightSem = s.rangeCountInflightSem
	}
	if inflightSem == nil {
		return func() {}, nil
	}

	select {
	case inflightSem <- struct{}{}:
		return func() { <-inflightSem }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// buildRangeQueryOptions converts a RangeRequest to RangeQueryOptions for SQL pushdown.
func buildRangeQueryOptions(request *etcdserverpb.RangeRequest) *backend.RangeQueryOptions {
	opts := &backend.RangeQueryOptions{
		StartKey:                  request.Key,
		MinModRevision:            request.MinModRevision,
		MaxModRevision:            request.MaxModRevision,
		MinCreateRevision:         request.MinCreateRevision,
		MaxCreateRevision:         request.MaxCreateRevision,
		Limit:                     request.Limit,
		CountOnly:                 request.CountOnly,
		KeysOnly:                  request.KeysOnly,
		CanonicalKubernetesPrefix: isCanonicalKubernetesPrefixRange(request.Key, request.RangeEnd),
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

	opts.SortTarget = mapSortTarget(request.SortTarget)
	opts.SortOrder = mapSortOrder(request.SortOrder)

	return opts
}

// mapSortTarget converts a protobuf sort target enum to the backend equivalent.
func mapSortTarget(target etcdserverpb.RangeRequest_SortTarget) backend.SortTarget {
	switch target {
	case etcdserverpb.RangeRequest_KEY:
		return backend.SortByKey
	case etcdserverpb.RangeRequest_CREATE:
		return backend.SortByCreate
	case etcdserverpb.RangeRequest_MOD:
		return backend.SortByMod
	case etcdserverpb.RangeRequest_VERSION:
		return backend.SortByVersion
	case etcdserverpb.RangeRequest_VALUE:
		return backend.SortByValue
	default:
		return backend.SortByKey
	}
}

// mapSortOrder converts a protobuf sort order enum to the backend equivalent.
func mapSortOrder(order etcdserverpb.RangeRequest_SortOrder) backend.SortOrder {
	switch order {
	case etcdserverpb.RangeRequest_ASCEND:
		return backend.SortAscend
	case etcdserverpb.RangeRequest_DESCEND:
		return backend.SortDescend
	default:
		return backend.SortAscend
	}
}
