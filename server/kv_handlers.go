package server

import (
	"context"
	"time"

	"github.com/Azure/dovetail/pkg/logger"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	// putTimeout is the context timeout for the Put RPC.
	putTimeout = 10 * time.Second
)

func (s *Server) Range(ctx context.Context, request *etcdserverpb.RangeRequest) (resp *etcdserverpb.RangeResponse, err error) {
	if logger.IsDebug() {
		ctx = logger.WithRequestID(ctx, nextRequestID())
		defer s.logRPC(ctx, "Range", "key", string(request.Key), "end", string(request.RangeEnd), "limit", request.Limit, "revision", request.Revision)(err)
	}

	// Check if the requested revision has been compacted
	if request.Revision != 0 && request.Revision < s.store.CompactedRevision() {
		err = rpctypes.ErrGRPCCompacted
		return nil, err
	}

	// For latest queries (Revision==0), use SafeRevision for the response
	// header to guarantee consistency with the watch cache. SafeRevision is a
	// watermark: all revisions <= it have been committed with no gaps.
	// This prevents kube-apiserver watch cache divergence where the header
	// claims a revision whose preceding data is not yet fully visible.
	//
	// The actual data query still uses the fast kv_latest path (multiplexer
	// or stateless) by leaving request.Revision == 0. We bound the data via
	// MaxModRevision so kv_latest only returns keys with ModRevision <= SafeRevision,
	// ensuring the returned data is consistent with the header revision.
	var responseRevision int64
	if request.Revision == 0 {
		responseRevision = s.store.SafeRevision()

		// SafeRevision should never be below CompactedRevision, but guard
		// against edge cases (e.g., freshly restored backup).
		if responseRevision > 0 && responseRevision < s.store.CompactedRevision() {
			responseRevision = s.store.CompactedRevision()
		}

		// Cap kv_latest data at SafeRevision so the returned keys are
		// consistent with the header revision. Without this, kv_latest
		// may include keys committed out-of-order ahead of the watermark,
		// causing kube-apiserver's watch cache consistency check to fail.
		if responseRevision > 0 {
			if request.MaxModRevision == 0 || request.MaxModRevision > responseRevision {
				request.MaxModRevision = responseRevision
			}
		}
	} else {
		// Exact-revision query (e.g., kube-apiserver cache consistency check).
		// Use the requested revision for the response header so the caller
		// sees the revision it asked for.  The query itself uses the
		// kv_events DISTINCT ON path (in executeRangeInTxn) to reconstruct
		// point-in-time state, which correctly surfaces keys whose
		// kv_latest row has since been overwritten by a newer revision.
		responseRevision = request.Revision
		logger.InfoContext(ctx, "Exact-revision Range query",
			"requestedRevision", request.Revision,
			"responseRevision", responseRevision,
			"safeRevision", s.store.SafeRevision(),
			"maxCommittedRevision", s.store.MaxCommittedRevision(),
			"key", string(request.Key),
			"end", string(request.RangeEnd),
			"limit", request.Limit,
		)
	}
	resp, err = s.executeRangeInTxn(ctx, request, responseRevision)
	if err != nil {
		return nil, err
	}

	s.setCommonHeaders(resp.Header)

	return resp, err
}

func (s *Server) Put(ctx context.Context, request *etcdserverpb.PutRequest) (resp *etcdserverpb.PutResponse, err error) {
	timeout := putTimeout
	if s.opts.PutTimeout > 0 {
		timeout = s.opts.PutTimeout
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	defer s.logRPC(ctx, "Put", "key", string(request.Key), "prevKv", request.PrevKv, "lease", request.Lease)(err)

	// Validate request size (matches etcd --max-request-bytes behavior)
	if s.opts.MaxRequestBytes > 0 {
		requestSize := int64(len(request.Key) + len(request.Value))
		if requestSize > s.opts.MaxRequestBytes {
			return nil, status.Errorf(codes.InvalidArgument, "etcdserver: request is too large")
		}
	}

	// Early validation - create header inline only if needed for error returns
	if request.Lease != 0 && request.IgnoreLease {
		hdr := newResponseHeaderRevision(s.clusterInfo, s.store.Revision())
		return &etcdserverpb.PutResponse{Header: hdr}, rpctypes.ErrGRPCLeaseProvided
	}
	if len(request.Value) > 0 && request.IgnoreValue {
		hdr := newResponseHeaderRevision(s.clusterInfo, s.store.Revision())
		return &etcdserverpb.PutResponse{Header: hdr}, rpctypes.ErrGRPCValueProvided
	}

	// Submit command to queue for batched execution (use pooled command)
	cmd := AcquirePutCommand(s, request)
	result, err := s.commandQueue.Submit(ctx, cmd)
	// Don't release here - executor will handle it via returnQueuedCommand
	if err != nil {
		return nil, err
	}

	resp = result.(*etcdserverpb.PutResponse)
	s.setCommonHeaders(resp.Header)
	return resp, nil
}

func (s *Server) putWithLock(ctx context.Context, txn *Transaction, request *etcdserverpb.PutRequest, revision int64) (*etcdserverpb.PutResponse, error) {
	// Create a response
	hdr := newResponseHeaderRevision(s.clusterInfo, revision)
	response := &etcdserverpb.PutResponse{
		Header: hdr,
	}

	// Determine the lease to use based on ignoreLease flag
	leaseToUse := request.Lease

	// Create a new KeyValue object (use pool to reduce allocations)
	revEntry := AcquireRevisionEntry()
	revEntry.Revision = revision
	revEntry.CreateRevision = revision
	revEntry.ModRevision = revision
	revEntry.Version = 1
	revEntry.Lease = leaseToUse
	revEntry.Key = request.Key
	revEntry.Type = mvccpb.PUT
	revEntry.Value = request.Value
	// Clear fields that might have stale data from pool
	revEntry.EventID = 0
	revEntry.PrevEventID = 0
	revEntry.PrevKvValue = nil
	revEntry.PrevKvCreateRevision = 0
	revEntry.PrevKvModRevision = 0
	revEntry.PrevKvVersion = 0
	revEntry.PrevKvLease = 0

	// Check for prefetched data first to avoid GetLatest() call
	keyStr := string(request.Key)
	if prefetched, ok := txn.prefetchedData[keyStr]; ok && prefetched != nil {
		if prefetched.CreateRevision == 0 {
			// New key - no previous version exists
			// revEntry already has correct defaults (Version=1, CreateRevision=revision)
			// Nothing to do here
		} else {
			// Existing key - use prefetched data
			if request.IgnoreLease {
				revEntry.Lease = prefetched.Lease
			}

			revEntry.CreateRevision = prefetched.CreateRevision
			revEntry.Version = prefetched.Version + 1

			// Return the previous key-value pair if requested
			if request.PrevKv {
				response.PrevKv = &mvccpb.KeyValue{
					Key:            request.Key,
					Value:          prefetched.Value,
					ModRevision:    prefetched.ModRevision,
					Version:        prefetched.Version,
					Lease:          prefetched.Lease,
					CreateRevision: prefetched.CreateRevision,
				}
			}
			revEntry.PrevEventID = prefetched.EventID
		}
	} else {
		// Fallback to GetLatest() for keys not in prefetch (should not happen if prefetch covers all keys)
		logger.Debug("putWithLock: fallback to GetLatest",
			"key", keyStr,
			"prefetchedData_nil", txn.prefetchedData == nil,
			"prefetchedData_len", len(txn.prefetchedData))
		packed, err := txn.GetLatest(ctx, request.Key)
		if err != nil {
			return nil, err
		}

		if packed != nil {
			// Handle ignoreLease flag - preserve existing lease if ignoreLease=true
			if request.IgnoreLease {
				revEntry.Lease = packed.Lease()
			}

			revEntry.CreateRevision = packed.CreateRevision()
			revEntry.Version = packed.Version() + 1

			// Return the previous key-value pair if requested
			if request.PrevKv {
				response.PrevKv = &mvccpb.KeyValue{
					Key:            request.Key,
					Value:          packed.Value(),
					ModRevision:    packed.ModRevision(),
					Version:        packed.Version(),
					Lease:          packed.Lease(),
					CreateRevision: packed.CreateRevision(),
				}
			}
			revEntry.PrevEventID = packed.EventID()
		}
	}

	packedEntry, releasePackBuf := PackRevisionEntryPooled(revEntry)
	// Return revEntry to pool now that it's packed (PackRevisionEntryPooled copies all data)
	ReleaseRevisionEntry(revEntry)

	if err := txn.SetEvent(request.Key, packedEntry, revision); err != nil {
		releasePackBuf()
		return nil, err
	}
	// SetEvent calls Unpack() which copies all data out of the packed buffer,
	// so it's safe to release the pooled buffer now.
	releasePackBuf()

	// NOTE: Lease-key mapping is now written by Transaction.Commit() as part of the
	// batch query execution when packedEntry.Lease is set. No separate call needed.

	response.Header.Revision = revision
	s.setCommonHeaders(response.Header)

	return response, nil
}

func (s *Server) DeleteRange(ctx context.Context, request *etcdserverpb.DeleteRangeRequest) (resp *etcdserverpb.DeleteRangeResponse, err error) {
	defer s.logRPC(ctx, "DeleteRange", "key", string(request.Key), "end", string(request.RangeEnd), "prevKv", request.PrevKv)(err)

	// Submit command to queue for batched execution
	cmd := NewDeleteRangeCommand(s, request)
	result, err := s.commandQueue.Submit(ctx, cmd)
	if err != nil {
		return nil, err
	}

	resp = result.(*etcdserverpb.DeleteRangeResponse)
	s.setCommonHeaders(resp.Header)
	return resp, nil
}

func (s *Server) deleteKey(ctx context.Context, prev mvccpb.KeyValue, prevEventID int64, revision int64, txn *Transaction) (*mvccpb.KeyValue, error) {
	if len(prev.Key) > 0 {
		// Create PackedRevisionEntry for the DELETE event (use pool to reduce allocations)
		// For DELETE events, we store the previous value in the entry and PrevEventID
		// This allows PrevKv to work even after compaction
		revEntry := AcquireRevisionEntry()
		revEntry.Revision = revision
		revEntry.CreateRevision = prev.CreateRevision
		revEntry.ModRevision = revision
		revEntry.Version = prev.Version
		revEntry.Lease = prev.Lease
		revEntry.Key = prev.Key
		revEntry.EventID = 0 // Will be set in SetEvent
		revEntry.PrevEventID = prevEventID
		revEntry.Type = mvccpb.DELETE
		revEntry.Value = prev.Value // Store the previous value, not a marshaled Event
		// Clear PrevKv fields (not used for DELETE)
		revEntry.PrevKvValue = nil
		revEntry.PrevKvCreateRevision = 0
		revEntry.PrevKvModRevision = 0
		revEntry.PrevKvVersion = 0
		revEntry.PrevKvLease = 0

		packed, releasePackBuf := PackRevisionEntryPooled(revEntry)
		// Return revEntry to pool now that it's packed (PackRevisionEntryPooled copies all data)
		ReleaseRevisionEntry(revEntry)

		if err := txn.SetEvent(prev.Key, packed, revision); err != nil {
			releasePackBuf()
			return nil, err
		}
		// SetEvent calls Unpack() which copies all data out of the packed buffer,
		// so it's safe to release the pooled buffer now.
		releasePackBuf()

		return &prev, nil
	}
	return nil, nil
}

func (s *Server) Compact(ctx context.Context, request *etcdserverpb.CompactionRequest) (resp *etcdserverpb.CompactionResponse, err error) {
	defer s.logRPC(ctx, "Compact", "revision", request.Revision)(err)

	compactRevision := request.Revision
	currentRevision := s.store.Revision()
	currentCompacted := s.store.CompactedRevision()

	// In multi-instance mode, SafeRevision() (watermark from leader) may be ahead
	// of this instance's local maxCommittedRevision. Use the higher value to avoid
	// incorrectly rejecting valid compaction requests as "future revision".
	safeRevision := s.store.SafeRevision()
	if safeRevision > currentRevision {
		currentRevision = safeRevision
	}

	// Validate the revision
	if compactRevision <= 0 || compactRevision == currentCompacted {
		return nil, rpctypes.ErrGRPCCompacted
	}

	logger.InfoContext(ctx, "Compact request received", "revision", compactRevision, "currentRevision", currentRevision, "compactedRevision", currentCompacted)
	if compactRevision > currentRevision {
		return nil, rpctypes.ErrGRPCFutureRev
	}

	if compactRevision <= currentCompacted {
		return nil, rpctypes.ErrGRPCCompacted
	}

	// Cap at minimum active watcher cursor to avoid compacting data that
	// watchers still need for PrevKv lookups, matching the cap applied in
	// backgroundCompactionWorker's auto-advance and USR2 paths.
	if store, ok := s.store.(*Store); ok {
		if fn := store.minActiveRevisionFn; fn != nil {
			if minRev := fn(); minRev > 0 && compactRevision >= minRev {
				compactRevision = minRev - 1
				logger.InfoContext(ctx, "Compact API capped by active watcher",
					"requestedRevision", request.Revision, "cappedRevision", compactRevision, "minWatcherRevision", minRev)
			}
		}
	}

	// After capping, if the revision no longer advances compaction, return success
	// without performing a no-op compaction.
	if compactRevision <= currentCompacted {
		return &etcdserverpb.CompactionResponse{
			Header: newResponseHeaderRevision(s.clusterInfo, currentRevision),
		}, nil
	}

	// Use async compaction - updates compacted revision immediately and queues background deletion
	if err := s.store.CompactEvents(ctx, compactRevision); err != nil {
		return nil, err
	}

	return &etcdserverpb.CompactionResponse{
		Header: newResponseHeaderRevision(s.clusterInfo, currentRevision),
	}, nil
}
