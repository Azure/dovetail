package server

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/pkg/logger"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	// txnTimeout is the context timeout for the Txn RPC.
	txnTimeout = 10 * time.Second

	// leaseExpiredCheckTimeout is the context timeout for querying the database
	// to check whether a lease has expired during transaction validation.
	leaseExpiredCheckTimeout = 500 * time.Millisecond

	// leaseExpiredCacheTTL is how long a cached lease-expired result is considered
	// valid.  A short TTL avoids opening a new snapshot (read-pool connection) for
	// every key with a lease during range queries and Txn comparisons, while still
	// detecting expiry within a bounded delay.
	leaseExpiredCacheTTL = 2 * time.Second
)

// leaseExpiredEntry is a short-lived cache entry for isLeaseExpired results.
type leaseExpiredEntry struct {
	expired  bool
	cachedAt time.Time
}

func (s *Server) Txn(ctx context.Context, request *etcdserverpb.TxnRequest) (resp *etcdserverpb.TxnResponse, err error) {
	timeout := txnTimeout
	if s.opts.TxnTimeout > 0 {
		timeout = s.opts.TxnTimeout
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	if logger.IsDebug() {
		ctx = logger.WithRequestID(ctx, nextRequestID())

		// Format transaction details for logging
		comparesStr := s.formatCompares(request.Compare)
		successStr := s.formatOperations(request.Success)
		failureStr := s.formatOperations(request.Failure)

		defer s.logRPC(ctx, "Txn", "compares", comparesStr, "success", successStr, "failures", failureStr)(err)
	}

	// Validate total request size across all operations
	if s.opts.MaxRequestBytes > 0 {
		var totalSize int64
		for _, op := range request.Success {
			if put := op.GetRequestPut(); put != nil {
				totalSize += int64(len(put.Key) + len(put.Value))
			}
		}
		for _, op := range request.Failure {
			if put := op.GetRequestPut(); put != nil {
				totalSize += int64(len(put.Key) + len(put.Value))
			}
		}
		if totalSize > s.opts.MaxRequestBytes {
			return nil, status.Errorf(codes.InvalidArgument, "etcdserver: request is too large")
		}
	}

	// Submit command to queue for batched execution
	cmd := NewTxnCommand(s, request)
	result, err := s.commandQueue.Submit(ctx, cmd)
	if err != nil {
		return nil, err
	}

	resp = result.(*etcdserverpb.TxnResponse)
	s.setCommonHeaders(resp.Header)

	// Log the final revision returned to the caller
	if logger.IsDebug() {
		logger.DebugContext(ctx, "Txn completed", "revision",
			slog.Group("resp", "revision", resp.Header.Revision, "succeeded", resp.Succeeded))
	}

	return resp, nil
}

func (s *Server) evaluateComparison(ctx context.Context, txn *Transaction, cmp *etcdserverpb.Compare) (bool, error) {
	// Get the current value of the key
	var kv *mvccpb.KeyValue
	packed, err := txn.GetLatest(ctx, cmp.Key)
	if err != nil {
		return false, err
	}
	if packed != nil {
		kv = &mvccpb.KeyValue{
			Key:            packed.Key(),
			ModRevision:    packed.ModRevision(),
			Version:        packed.Version(),
			Lease:          packed.Lease(),
			CreateRevision: packed.CreateRevision(),
			Value:          packed.Value(),
		}
	}

	switch cmp.Target {
	case etcdserverpb.Compare_VALUE:
		if kv == nil {
			// Key doesn't exist - in etcd, value comparisons against non-existent keys always fail
			return false, nil
		}
		return s.compareValues(kv.Value, cmp.TargetUnion.(*etcdserverpb.Compare_Value).Value, cmp.Result), nil

	case etcdserverpb.Compare_VERSION:
		keyVersion := int64(0)
		if kv != nil {
			keyVersion = kv.Version
		}
		targetVersion := cmp.TargetUnion.(*etcdserverpb.Compare_Version).Version
		return s.compareInt64(keyVersion, targetVersion, cmp.Result), nil

	case etcdserverpb.Compare_CREATE:
		createRev := int64(0)
		if kv != nil {
			createRev = kv.CreateRevision
		}
		targetCreate := cmp.TargetUnion.(*etcdserverpb.Compare_CreateRevision).CreateRevision
		return s.compareInt64(createRev, targetCreate, cmp.Result), nil

	case etcdserverpb.Compare_MOD:
		modRev := int64(0)
		if kv != nil {
			modRev = kv.ModRevision
		}
		targetMod := cmp.TargetUnion.(*etcdserverpb.Compare_ModRevision).ModRevision
		return s.compareInt64(modRev, targetMod, cmp.Result), nil

	case etcdserverpb.Compare_LEASE:
		lease := int64(0)
		if kv != nil {
			lease = kv.Lease
		}
		targetLease := cmp.TargetUnion.(*etcdserverpb.Compare_Lease).Lease
		return s.compareInt64(lease, targetLease, cmp.Result), nil

	default:
		return false, status.Errorf(codes.InvalidArgument, "unknown comparison target: %v", cmp.Target)
	}
}

// isLeaseExpired returns true if the lease does not exist or has expired.
// Results are cached for leaseExpiredCacheTTL to avoid opening a new snapshot
// (read-pool connection) for every key with a lease during range queries and
// Txn comparisons.
func (s *Server) isLeaseExpired(leaseID int64) bool {
	if leaseID == 0 {
		return false
	}

	now := time.Now()

	// Fast path: check the cache under a read lock.
	s.leaseExpiredCacheMu.RLock()
	entry, ok := s.leaseExpiredCache[leaseID]
	s.leaseExpiredCacheMu.RUnlock()
	if ok && now.Sub(entry.cachedAt) < leaseExpiredCacheTTL {
		return entry.expired
	}

	// Slow path: query the database.
	ctx, cancel := context.WithTimeout(context.Background(), leaseExpiredCheckTimeout)
	defer cancel()

	snapshot, err := s.store.Snapshot(ctx)
	if err != nil {
		// On error, assume lease is expired to be safe
		return true
	}
	defer snapshot.Close()

	expires, _, err := snapshot.GetLease(ctx, leaseID)
	if err != nil || expires == -1 {
		// Lease not found or error - treat as expired
		s.cacheLeaseExpired(leaseID, true, now)
		return true
	}

	expired := now.UTC().Unix() > expires
	s.cacheLeaseExpired(leaseID, expired, now)
	return expired
}

// cacheLeaseExpired stores a lease-expired result in the short-lived cache.
func (s *Server) cacheLeaseExpired(leaseID int64, expired bool, now time.Time) {
	s.leaseExpiredCacheMu.Lock()
	s.leaseExpiredCache[leaseID] = leaseExpiredEntry{expired: expired, cachedAt: now}
	s.leaseExpiredCacheMu.Unlock()
}

// evaluateComparisonWithDetails evaluates a comparison and returns both result and detailed info for logging
func (s *Server) evaluateComparisonWithDetails(ctx context.Context, txn *Transaction, cmp *etcdserverpb.Compare) (bool, string, error) {
	var kv *mvccpb.KeyValue
	var keyExists bool
	var eventType mvccpb.Event_EventType
	// Get the current value of the key using the transaction to ensure we see
	// uncommitted writes from the same batch (for proper Txn compare-and-swap semantics)
	packed, err := txn.GetLatest(ctx, cmp.Key)
	if err != nil {
		return false, "", err
	}

	if packed != nil {
		eventType = packed.EventType()

		if eventType != mvccpb.DELETE {
			keyExists = true
			kv = &mvccpb.KeyValue{
				Key:            packed.Key(),
				ModRevision:    packed.ModRevision(),
				Version:        packed.Version(),
				Lease:          packed.Lease(),
				CreateRevision: packed.CreateRevision(),
				Value:          packed.Value(),
			}

			// Check if the lease is expired, if so, we treat it as not available
			if s.isLeaseExpired(kv.Lease) {
				keyExists = false
				kv = nil
			}
		}
	}

	var result bool
	var details string

	switch cmp.Target {
	case etcdserverpb.Compare_VALUE:
		if !keyExists {
			return false, fmt.Sprintf("key %s does not exist", cmp.Key), nil
		}

		var actualValue []byte
		if kv != nil {
			actualValue = kv.Value
		}
		targetValue := cmp.TargetUnion.(*etcdserverpb.Compare_Value).Value
		result = s.compareValues(actualValue, targetValue, cmp.Result)

		details = fmt.Sprintf("%s: actual=%q %s expected=%q -> %t",
			string(cmp.Key), string(actualValue), comparisonResultOperator(cmp.Result), string(targetValue), result)

	case etcdserverpb.Compare_VERSION:
		actualVersion := int64(0)
		if kv != nil {
			actualVersion = kv.Version
		}
		targetVersion := cmp.TargetUnion.(*etcdserverpb.Compare_Version).Version
		result = s.compareInt64(actualVersion, targetVersion, cmp.Result)

		details = fmt.Sprintf("%s: actual_version=%d %s expected_version=%d -> %t",
			string(cmp.Key), actualVersion, comparisonResultOperator(cmp.Result), targetVersion, result)

	case etcdserverpb.Compare_CREATE:
		actualCreateRev := int64(0)
		if kv != nil {
			actualCreateRev = kv.CreateRevision
		}
		targetCreate := cmp.TargetUnion.(*etcdserverpb.Compare_CreateRevision).CreateRevision
		result = s.compareInt64(actualCreateRev, targetCreate, cmp.Result)

		details = fmt.Sprintf("%s: actual_create=%d %s expected_create=%d -> %t",
			string(cmp.Key), actualCreateRev, comparisonResultOperator(cmp.Result), targetCreate, result)

	case etcdserverpb.Compare_MOD:
		actualModRev := int64(0)
		if kv != nil && eventType != mvccpb.DELETE {
			actualModRev = kv.ModRevision
		}

		if kv != nil && s.isLeaseExpired(kv.Lease) {
			actualModRev = 0
		}

		targetMod := cmp.TargetUnion.(*etcdserverpb.Compare_ModRevision).ModRevision
		result = s.compareInt64(actualModRev, targetMod, cmp.Result)

		details = fmt.Sprintf("%s: actual_mod=%d %s expected_mod=%d -> %t",
			string(cmp.Key), actualModRev, comparisonResultOperator(cmp.Result), targetMod, result)

	case etcdserverpb.Compare_LEASE:
		actualLease := int64(0)
		if kv != nil {
			actualLease = kv.Lease
		}
		targetLease := cmp.TargetUnion.(*etcdserverpb.Compare_Lease).Lease
		result = s.compareInt64(actualLease, targetLease, cmp.Result)

		details = fmt.Sprintf("%s: actual_lease=%d %s expected_lease=%d -> %t",
			string(cmp.Key), actualLease, comparisonResultOperator(cmp.Result), targetLease, result)

	default:
		return false, "", status.Errorf(codes.InvalidArgument, "unknown comparison target: %v", cmp.Target)
	}

	return result, details, nil
}

func (s *Server) compareValues(a, b []byte, result etcdserverpb.Compare_CompareResult) bool {
	cmp := bytes.Compare(a, b)
	switch result {
	case etcdserverpb.Compare_EQUAL:
		return cmp == 0
	case etcdserverpb.Compare_NOT_EQUAL:
		return cmp != 0
	case etcdserverpb.Compare_LESS:
		return cmp < 0
	case etcdserverpb.Compare_GREATER:
		return cmp > 0
	default:
		return false
	}
}

func (s *Server) compareInt64(a, b int64, result etcdserverpb.Compare_CompareResult) bool {
	switch result {
	case etcdserverpb.Compare_EQUAL:
		return a == b
	case etcdserverpb.Compare_NOT_EQUAL:
		return a != b
	case etcdserverpb.Compare_LESS:
		return a < b
	case etcdserverpb.Compare_GREATER:
		return a > b
	default:
		return false
	}
}

func (s *Server) executeOperation(ctx context.Context, txn *Transaction, op *etcdserverpb.RequestOp, revision int64) (*etcdserverpb.ResponseOp, error) {
	switch req := op.Request.(type) {
	case *etcdserverpb.RequestOp_RequestRange:
		resp, err := s.executeRangeInTxn(ctx, req.RequestRange, revision)
		if err != nil {
			return nil, err
		}
		return &etcdserverpb.ResponseOp{
			Response: &etcdserverpb.ResponseOp_ResponseRange{ResponseRange: resp},
		}, nil

	case *etcdserverpb.RequestOp_RequestPut:
		resp, err := s.executePutInTxn(ctx, txn, req.RequestPut, revision)
		if err != nil {
			return nil, err
		}
		return &etcdserverpb.ResponseOp{
			Response: &etcdserverpb.ResponseOp_ResponsePut{ResponsePut: resp},
		}, nil

	case *etcdserverpb.RequestOp_RequestDeleteRange:
		resp, err := s.executeDeleteRangeInTxn(ctx, txn, req.RequestDeleteRange, revision)
		if err != nil {
			return nil, err
		}
		return &etcdserverpb.ResponseOp{
			Response: &etcdserverpb.ResponseOp_ResponseDeleteRange{ResponseDeleteRange: resp},
		}, nil

	case *etcdserverpb.RequestOp_RequestTxn:
		// Nested transactions - recursively handle
		resp, err := s.executeTxnInTxn(ctx, txn, req.RequestTxn, revision)
		if err != nil {
			return nil, err
		}
		return &etcdserverpb.ResponseOp{
			Response: &etcdserverpb.ResponseOp_ResponseTxn{ResponseTxn: resp},
		}, nil

	default:
		return nil, status.Errorf(codes.InvalidArgument, "unknown operation type")
	}
}

func (s *Server) executeTxnInTxn(ctx context.Context, txn *Transaction, req *etcdserverpb.TxnRequest, revision int64) (*etcdserverpb.TxnResponse, error) {
	// For nested transactions, we reuse the existing transaction
	// Evaluate comparisons
	succeeded := true
	for _, cmp := range req.Compare {
		result, err := s.evaluateComparison(ctx, txn, cmp)
		if err != nil {
			return nil, err
		}
		if !result {
			succeeded = false
			break
		}
	}

	// Choose operations
	var operations []*etcdserverpb.RequestOp
	if succeeded {
		operations = req.Success
	} else {
		operations = req.Failure
	}

	// Execute operations
	responses := make([]*etcdserverpb.ResponseOp, 0, len(operations))
	for _, op := range operations {
		resp, err := s.executeOperation(ctx, txn, op, revision)
		if err != nil {
			return nil, err
		}
		responses = append(responses, resp)
	}

	return &etcdserverpb.TxnResponse{
		Header: &etcdserverpb.ResponseHeader{
			Revision: revision,
		},
		Succeeded: succeeded,
		Responses: responses,
	}, nil
}

func (s *Server) executePutInTxn(ctx context.Context, txn *Transaction, request *etcdserverpb.PutRequest, revision int64) (*etcdserverpb.PutResponse, error) {
	hdr := newResponseHeaderRevision(s.clusterInfo, revision)
	if request.Lease != 0 && request.IgnoreLease {
		err := rpctypes.ErrGRPCLeaseProvided
		return &etcdserverpb.PutResponse{Header: hdr}, err
	}

	if len(request.Value) > 0 && request.IgnoreValue {
		err := rpctypes.ErrGRPCValueProvided
		return &etcdserverpb.PutResponse{Header: hdr}, err
	}

	resp, err := s.putWithLock(ctx, txn, request, revision)
	if err != nil {
		return nil, err
	}
	return resp, nil
}

// keyValueFromPacked creates a KeyValue from a PackedRevisionEntry.
func keyValueFromPacked(packed PackedRevisionEntry) mvccpb.KeyValue {
	return mvccpb.KeyValue{
		Key:            packed.Key(),
		Value:          packed.Value(),
		CreateRevision: packed.CreateRevision(),
		ModRevision:    packed.ModRevision(),
		Version:        packed.Version(),
		Lease:          packed.Lease(),
	}
}

func (s *Server) executeDeleteRangeInTxn(ctx context.Context, txn *Transaction, request *etcdserverpb.DeleteRangeRequest, revision int64) (response *etcdserverpb.DeleteRangeResponse, err error) {
	hdr := &etcdserverpb.ResponseHeader{
		Revision: revision,
	}

	response = &etcdserverpb.DeleteRangeResponse{
		Header: hdr,
	}

	// Single key delete: use existing fast path
	if len(request.RangeEnd) == 0 {
		packed, err := txn.GetLatest(ctx, request.Key)
		if err != nil {
			return nil, err
		}
		if packed != nil {
			// Check if it's a DELETE event
			eventType := packed.EventType()
			if eventType == mvccpb.DELETE {
				return response, nil
			}

			kv := keyValueFromPacked(packed)

			prev, err := s.deleteKey(ctx, kv, packed.EventID(), revision, txn)
			if err != nil {
				return nil, err
			}

			if prev != nil {
				response.Deleted = 1
				if request.PrevKv {
					response.PrevKvs = append(response.PrevKvs, prev)
				}
			}
		}
		return response, nil
	}

	// Range delete: stream candidates to avoid loading all into memory at once.
	// This cuts peak memory by not holding the raw query results AND the queued entries simultaneously.
	var setEventErr error // Capture errors from callback
	var deleted int64     // Track number of deletions for limit enforcement

	count, err := txn.ForEachDeleteCandidate(ctx, request.Key, request.RangeEnd, request.PrevKv, s.opts.MaxDeleteRange,
		func(c *backend.DeleteCandidate) bool {
			// Enforce max delete range limit
			if s.opts.MaxDeleteRange > 0 && deleted >= s.opts.MaxDeleteRange {
				return false // Stop iteration
			}

			// Create the DELETE event entry
			revEntry := &RevisionEntry{
				Revision:       revision,
				CreateRevision: c.CreateRevision,
				ModRevision:    revision,
				Version:        c.Version,
				Lease:          c.LeaseID,
				Key:            c.Key,
				EventID:        0, // Will be set during commit
				PrevEventID:    c.EventID,
				Type:           mvccpb.DELETE,
				Value:          c.Value, // Only populated if PrevKv requested
			}

			// Use SetEventDirect to avoid pack/unpack overhead - we already have the RevisionEntry
			if setEventErr = txn.SetEventDirect(c.Key, revEntry, revision); setEventErr != nil {
				return false // Stop iteration on error
			}
			deleted++

			// Build PrevKv response if requested
			if request.PrevKv {
				response.PrevKvs = append(response.PrevKvs, &mvccpb.KeyValue{
					Key:            c.Key,
					CreateRevision: c.CreateRevision,
					ModRevision:    c.ModRevision,
					Version:        c.Version,
					Lease:          c.LeaseID,
					Value:          c.Value,
				})
			}
			return true // Continue iteration
		})

	if setEventErr != nil {
		return nil, setEventErr
	}
	if err != nil {
		return nil, err
	}

	response.Deleted = count
	return response, nil
}

// leaseExpiredCacheCleanup periodically evicts expired entries from the
// leaseExpiredCache to prevent unbounded memory growth.  Runs until ctx
// is cancelled.  Each tick removes entries older than leaseExpiredCacheTTL.
func (s *Server) leaseExpiredCacheCleanup(ctx context.Context) {
	defer s.wg.Done()

	const cleanupInterval = 30 * time.Second
	ticker := time.NewTicker(cleanupInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			s.leaseExpiredCacheMu.Lock()
			for id, entry := range s.leaseExpiredCache {
				if now.Sub(entry.cachedAt) >= leaseExpiredCacheTTL {
					delete(s.leaseExpiredCache, id)
				}
			}
			s.leaseExpiredCacheMu.Unlock()
		}
	}
}
