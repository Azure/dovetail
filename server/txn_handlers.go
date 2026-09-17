// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"math"
	"time"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/pkg/logger"

	"github.com/Azure/dovetail/pkg/etcderrors"
	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
	"github.com/Azure/dovetail/proto/etcd/mvccpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	// txnTimeout is the context timeout for the Txn RPC.
	txnTimeout = 10 * time.Second
)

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

	if err := validateTxnWriteIntervals(request); err != nil {
		return nil, err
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

type txnDeleteInterval struct {
	start []byte
	end   []byte
}

func validateTxnWriteIntervals(request *etcdserverpb.TxnRequest) error {
	if _, _, err := collectTxnWriteIntervals(request.Success); err != nil {
		return err
	}
	_, _, err := collectTxnWriteIntervals(request.Failure)
	return err
}

// collectTxnWriteIntervals mirrors etcd's branch-aware duplicate-key validation.
// Delete/Delete overlap is valid, while a Put may not overlap another Put or
// Delete in any operations that can execute in the same selected branch.
func collectTxnWriteIntervals(ops []*etcdserverpb.RequestOp) (map[string]struct{}, []txnDeleteInterval, error) {
	deletes := collectDeleteIntervals(ops)

	puts := make(map[string]struct{})
	for _, op := range ops {
		request := op.GetRequestTxn()
		if request == nil {
			continue
		}

		thenPuts, thenDeletes, err := collectTxnWriteIntervals(request.Success)
		if err != nil {
			return nil, nil, err
		}
		elsePuts, elseDeletes, err := collectTxnWriteIntervals(request.Failure)
		if err != nil {
			return nil, nil, err
		}

		if err := mergeNestedTxnPuts(puts, deletes, thenPuts, elsePuts); err != nil {
			return nil, nil, err
		}
		deletes = append(deletes, thenDeletes...)
		deletes = append(deletes, elseDeletes...)
	}

	for _, op := range ops {
		request := op.GetRequestPut()
		if request == nil {
			continue
		}
		key := string(request.Key)
		if _, exists := puts[key]; exists || txnDeleteIntervalsContain(deletes, request.Key) {
			return nil, nil, etcderrors.ErrGRPCDuplicateKey
		}
		puts[key] = struct{}{}
	}

	return puts, deletes, nil
}

// collectDeleteIntervals extracts delete-range intervals from the given request ops.
func collectDeleteIntervals(ops []*etcdserverpb.RequestOp) []txnDeleteInterval {
	deletes := make([]txnDeleteInterval, 0)
	for _, op := range ops {
		request := op.GetRequestDeleteRange()
		if request == nil {
			continue
		}
		deletes = append(deletes, txnDeleteInterval{start: request.Key, end: request.RangeEnd})
	}
	return deletes
}

// mergeNestedTxnPuts merges put keys from nested then/else branches into the
// accumulated puts map. It returns ErrGRPCDuplicateKey if a key conflict is detected.
// Keys appearing in both thenPuts and elsePuts are allowed (mutually exclusive branches).
func mergeNestedTxnPuts(puts map[string]struct{}, deletes []txnDeleteInterval, thenPuts, elsePuts map[string]struct{}) error {
	for key := range thenPuts {
		if _, exists := puts[key]; exists || txnDeleteIntervalsContain(deletes, []byte(key)) {
			return etcderrors.ErrGRPCDuplicateKey
		}
		puts[key] = struct{}{}
	}
	for key := range elsePuts {
		if _, exists := puts[key]; exists {
			if _, mutuallyExclusive := thenPuts[key]; !mutuallyExclusive {
				return etcderrors.ErrGRPCDuplicateKey
			}
		}
		if txnDeleteIntervalsContain(deletes, []byte(key)) {
			return etcderrors.ErrGRPCDuplicateKey
		}
		puts[key] = struct{}{}
	}
	return nil
}

func txnDeleteIntervalsContain(intervals []txnDeleteInterval, key []byte) bool {
	for _, interval := range intervals {
		if len(interval.end) == 0 {
			if bytes.Equal(interval.start, key) {
				return true
			}
			continue
		}
		if bytes.Compare(key, interval.start) < 0 {
			continue
		}
		if len(interval.end) == 1 && interval.end[0] == 0 || bytes.Compare(key, interval.end) < 0 {
			return true
		}
	}
	return false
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
		resp, err := s.executePreparedRange(ctx, txn, req.RequestRange, revision)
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
		err := etcderrors.ErrGRPCLeaseProvided
		return &etcdserverpb.PutResponse{Header: hdr}, err
	}

	if len(request.Value) > 0 && request.IgnoreValue {
		err := etcderrors.ErrGRPCValueProvided
		return &etcdserverpb.PutResponse{Header: hdr}, err
	}

	resp, err := s.putWithLock(ctx, txn, request, revision)
	if err != nil {
		return nil, err
	}
	return resp, nil
}

// keyValueFromPacked creates a KeyValue from a PackedRevisionEntry.
func keyValueFromPacked(packed PackedRevisionEntry) *mvccpb.KeyValue {
	return &mvccpb.KeyValue{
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
			if txn.prepared != nil && kv.Lease > 0 {
				if _, pending := txn.pendingLatest[string(request.Key)]; pending {
					alive, err := txn.prepared.IsLeaseAlive(ctx, kv.Lease)
					if err != nil {
						return nil, err
					}
					if !alive {
						return response, nil
					}
				}
			}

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

	if txn.prepared != nil {
		return s.executePreparedDeleteRange(ctx, txn, request, revision)
	}

	// Range delete: stream candidates to avoid loading all into memory at once.
	// This cuts peak memory by not holding the raw query results AND the queued entries simultaneously.
	var setEventErr error // Capture errors from callback
	var deleted int64     // Track number of deletions for limit enforcement
	queryLimit := deleteCandidateQueryLimit(s.opts.MaxDeleteRange, request.Key, request.RangeEnd, txn.pendingLatest)

	count, err := txn.ForEachDeleteCandidate(ctx, request.Key, request.RangeEnd, request.PrevKv, queryLimit,
		func(c *backend.DeleteCandidate) bool {
			// Enforce max delete range limit
			if s.opts.MaxDeleteRange > 0 && deleted >= s.opts.MaxDeleteRange {
				return false // Stop iteration
			}

			if pending, ok := txn.pendingLatest[string(c.Key)]; ok && pending.entry.Type == mvccpb.DELETE {
				return true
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

	_ = count // The backend count includes keys already deleted earlier in this transaction.
	response.Deleted = deleted
	return response, nil
}

func deleteCandidateQueryLimit(limit int64, start, end []byte, pending map[string]*pendingEntry) int64 {
	if limit <= 0 {
		return limit
	}
	interval := []txnDeleteInterval{{start: start, end: end}}
	for key, entry := range pending {
		if entry.entry.Type != mvccpb.DELETE || !txnDeleteIntervalsContain(interval, []byte(key)) {
			continue
		}
		if limit == math.MaxInt64 {
			return 0
		}
		limit++
	}
	return limit
}
