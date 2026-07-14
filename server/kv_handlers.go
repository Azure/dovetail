// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"errors"
	"time"

	"github.com/Azure/dovetail/pkg/logger"

	"github.com/Azure/dovetail/pkg/etcderrors"
	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
	"github.com/Azure/dovetail/proto/etcd/mvccpb"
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

	// etcd treats every non-positive revision as a latest read.
	request = normalizeRangeRequestRevision(request)

	// Check if the requested revision has been compacted
	if request.Revision != 0 && request.Revision < s.store.CompactedRevision() {
		err = etcderrors.ErrGRPCCompacted
		return nil, err
	}

	// For latest queries (Revision==0), choose the response header revision:
	//
	// Leader / single-instance: use SafeRevision — a contiguous watermark
	// where all revisions <= it have been committed with no gaps. This
	// prevents kube-apiserver watch cache divergence. The read path falls
	// back to kv_events for any key whose kv_latest has ModRevision >
	// SafeRevision (rare: only during out-of-order concurrent commits).
	//
	// Follower: use MaxCommittedRevision (= Revision()) — the watermark
	// propagated from the leader. Data filtering is skipped on followers
	// because kv_latest may legitimately contain revisions beyond the
	// follower's local watermark due to pg_notify propagation latency.
	var responseRevision int64
	if request.Revision == 0 {
		if s.isFollower() {
			responseRevision = s.store.Revision()
		} else {
			responseRevision = s.store.SafeRevision()
		}

		// responseRevision should never be below CompactedRevision, but guard
		// against edge cases (e.g., freshly restored backup).
		if responseRevision > 0 && responseRevision < s.store.CompactedRevision() {
			responseRevision = s.store.CompactedRevision()
		}
	} else {
		// Exact-revision query (e.g., kube-apiserver cache consistency check).
		// Use the requested revision for the response header so the caller
		// sees the revision it asked for.  The query itself uses the
		// kv_events DISTINCT ON path (in executeRangeInTxn) to reconstruct
		// point-in-time state, which correctly surfaces keys whose
		// kv_latest row has since been overwritten by a newer revision.
		responseRevision = request.Revision
	}
	resp, err = s.executeRangeInTxn(ctx, request, responseRevision, true)
	if err != nil {
		return nil, err
	}

	s.setCommonHeaders(resp.Header)
	if err = checkRangeResponseSize(resp, s.opts.MaxRangeResponseBytes); err != nil {
		return nil, err
	}

	return resp, err
}

func checkRangeResponseSize(resp *etcdserverpb.RangeResponse, maximum int64) error {
	if maximum > 0 && int64(resp.SizeVT()) > maximum {
		return status.Errorf(codes.ResourceExhausted, "etcdserver: range response exceeds maximum size of %d bytes", maximum)
	}
	return nil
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
		hdr := newResponseHeaderRevision(s.clusterInfo, effectiveRevision(s.store))
		return &etcdserverpb.PutResponse{Header: hdr}, etcderrors.ErrGRPCLeaseProvided
	}
	if len(request.Value) > 0 && request.IgnoreValue {
		hdr := newResponseHeaderRevision(s.clusterInfo, effectiveRevision(s.store))
		return &etcdserverpb.PutResponse{Header: hdr}, etcderrors.ErrGRPCValueProvided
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

func (s *Server) deleteKey(ctx context.Context, prev *mvccpb.KeyValue, prevEventID int64, revision int64, txn *Transaction) (*mvccpb.KeyValue, error) {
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

		return prev, nil
	}
	return nil, nil
}

func (s *Server) Compact(ctx context.Context, request *etcdserverpb.CompactionRequest) (resp *etcdserverpb.CompactionResponse, err error) {
	defer s.logRPC(ctx, "Compact", "revision", request.Revision)(err)

	compactRevision := request.Revision
	currentRevision := effectiveRevision(s.store)
	currentCompacted := s.store.CompactedRevision()

	// Validate the revision
	if compactRevision <= 0 || compactRevision == currentCompacted {
		return nil, etcderrors.ErrGRPCCompacted
	}

	logger.InfoContext(ctx, "Compact request received", "revision", compactRevision, "currentRevision", currentRevision, "compactedRevision", currentCompacted)
	if compactRevision > currentRevision {
		return nil, etcderrors.ErrGRPCFutureRev
	}

	if compactRevision <= currentCompacted {
		return nil, etcderrors.ErrGRPCCompacted
	}

	// Use async compaction - updates compacted revision immediately and queues background deletion
	// Note: no watcher capping here — the Compact API must match etcd semantics.
	// Internal paths (auto-advance, USR2) in backgroundCompactionWorker apply
	// their own capping via minActiveRevisionFn to protect active watchers.
	if err := s.store.CompactEvents(ctx, compactRevision); err != nil {
		if errors.Is(err, errAlreadyCompacted) {
			return nil, etcderrors.ErrGRPCCompacted
		}
		return nil, err
	}

	return &etcdserverpb.CompactionResponse{
		Header: newResponseHeaderRevision(s.clusterInfo, currentRevision),
	}, nil
}
