package server

import (
	"bytes"
	"context"
	"fmt"
	"hash/fnv"
	"strconv"
	"strings"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/pkg/logger"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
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
			return nil, rpctypes.ErrGRPCCompacted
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

	// Digest and summary logging for exact-revision queries.
	// These queries are used by kube-apiserver's cache consistency check
	// (DetectCacheInconsistency) which computes an FNV-1 digest over
	// namespace/name/resourceVersion per object.  We compute the same
	// digest Dovetail-side so that if the digests differ we know the
	// divergence is in the watch cache, not in Dovetail's snapshot.
	if request.Revision != 0 {
		if len(resp.Kvs) > 0 {
			var minMod, maxMod int64
			prevKey := ""
			outOfOrder := false
			duplicateKeys := 0
			modAboveRequested := 0
			seenKeys := make(map[string]struct{}, len(resp.Kvs))

			for i, kv := range resp.Kvs {
				keyStr := string(kv.Key)

				// Anomaly detection
				if _, seen := seenKeys[keyStr]; seen {
					duplicateKeys++
				}
				seenKeys[keyStr] = struct{}{}

				if keyStr < prevKey {
					outOfOrder = true
				}
				prevKey = keyStr

				if kv.ModRevision > request.Revision {
					modAboveRequested++
				}

				if i == 0 || kv.ModRevision < minMod {
					minMod = kv.ModRevision
				}
				if kv.ModRevision > maxMod {
					maxMod = kv.ModRevision
				}
			}

			// Compute FNV-1 digest matching kube-apiserver's algorithm.
			// The prefix (request.Key) is used to extract namespace/name from each key.
			digest := computeK8sDigest(string(request.Key), resp.Kvs)

			logger.InfoContext(ctx, "Exact-revision Range result",
				"revision", request.Revision,
				"key", string(request.Key),
				"end", string(request.RangeEnd),
				"count", len(resp.Kvs),
				"totalCount", resp.Count,
				"hasMore", resp.More,
				"firstKey", string(resp.Kvs[0].Key),
				"lastKey", string(resp.Kvs[len(resp.Kvs)-1].Key),
				"minModRevision", minMod,
				"maxModRevision", maxMod,
				"duplicateKeys", duplicateKeys,
				"outOfOrder", outOfOrder,
				"modAboveRequested", modAboveRequested,
				"fnv1Digest", digest,
			)
		} else {
			logger.InfoContext(ctx, "Exact-revision Range result",
				"revision", request.Revision,
				"key", string(request.Key),
				"end", string(request.RangeEnd),
				"count", 0,
				"totalCount", resp.Count,
				"hasMore", resp.More,
				"fnv1Digest", "0",
			)
		}
	}

	if logger.IsDebug() {
		for _, kv := range resp.Kvs {
			logger.DebugContext(ctx, "Range Found", "key", string(kv.Key), "modRev", kv.ModRevision, "createRev", kv.CreateRevision, "version", kv.Version, "lease", kv.Lease)
		}
	}

	return resp, nil
}

// computeK8sDigest computes an FNV-1 digest over the response KVs that matches
// the algorithm used by kube-apiserver's DetectCacheInconsistency checker.
//
// The kube-apiserver feeds each object's namespace, name, and resourceVersion
// (ModRevision as a decimal string) into a single running fnv.New64() hash:
//
//	h.Write([]byte(namespace))
//	h.Write([]byte("/"))
//	h.Write([]byte(name))
//	h.Write([]byte("/"))
//	h.Write([]byte(strconv.FormatInt(modRevision, 10)))
//
// The prefix parameter (e.g. "/registry/pods/") is stripped from each key to
// extract namespace and name.  For namespaced resources the remaining path is
// "namespace/name"; for cluster-scoped resources it is just "name".
//
// IMPORTANT: This digest is only valid for a single page of results.  The
// kube-apiserver accumulates the hash across all pages using the same hasher,
// so for paginated responses the caller must combine page digests or compare
// only when hasMore==false.
func computeK8sDigest(prefix string, kvs []*mvccpb.KeyValue) string {
	h := fnv.New64()
	for _, kv := range kvs {
		namespace, name := extractNamespaceName(prefix, string(kv.Key))
		h.Write([]byte(namespace))
		h.Write([]byte("/"))
		h.Write([]byte(name))
		h.Write([]byte("/"))
		h.Write([]byte(strconv.FormatInt(kv.ModRevision, 10)))
	}
	return fmt.Sprintf("%x", h.Sum64())
}

// extractNamespaceName parses namespace and name from an etcd key by stripping
// the given prefix.  For namespaced resources (e.g. key="/registry/pods/default/nginx",
// prefix="/registry/pods/") it returns ("default", "nginx").  For cluster-scoped
// resources (e.g. key="/registry/nodes/worker-1", prefix="/registry/nodes/") it
// returns ("", "worker-1").
func extractNamespaceName(prefix, key string) (namespace, name string) {
	remaining := strings.TrimPrefix(key, prefix)
	if idx := strings.Index(remaining, "/"); idx >= 0 {
		return remaining[:idx], remaining[idx+1:]
	}
	return "", remaining
}

// executeRangeViaMultiplexer handles latest Range queries using the multiplexed path.
// This avoids per-query connection pool acquisition, reducing contention.
func (s *Server) executeRangeViaMultiplexer(ctx context.Context, request *etcdserverpb.RangeRequest, resp *etcdserverpb.RangeResponse, store *Store, responseRevision int64) (*etcdserverpb.RangeResponse, error) {
	opts := buildRangeQueryOptions(request)

	// Use multiplexed path for latest range queries
	entries, count, hasMore, err := store.RangeLatestMultiplexed(ctx, opts)
	if err != nil {
		return nil, err
	}

	resp.Count = count
	resp.More = hasMore

	// For CountOnly, we're done (racy counts from out-of-order commits are acceptable)
	if request.CountOnly {
		return resp, nil
	}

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
