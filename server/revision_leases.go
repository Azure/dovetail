// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"errors"
	"math/rand"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/proto/etcd/mvccpb"
)

func (w *leaseBatchWorker) executeFencedLeaseBatch(batch []*leaseRequest) {
	s := w.batcher.s
	store := s.store.(*Store)
	ctx, release, admissionErr := store.acquireRevisionOperation(w.ctx)
	if admissionErr != nil {
		for _, req := range batch {
			req.resultCh <- leaseResult{err: status.Error(codes.Unavailable, "revision store is draining")}
		}
		return
	}
	defer release()
	ctx, cancel := context.WithTimeout(ctx, revisionOperationTimeout)
	defer cancel()
	var requests []*leaseRequest
	var ids []int64
	for _, req := range batch {
		if req.op == leaseOpRevoke {
			rev, err := s.mutateFencedLeases(ctx, []int64{req.leaseID}, false)
			req.resultCh <- leaseResult{leaseID: req.leaseID, revision: rev, err: err}
			continue
		}
		requests = append(requests, req)
		if req.op == leaseOpKeepalive {
			ids = append(ids, req.leaseID)
		}
	}
	if len(requests) == 0 {
		return
	}
	discovery, discoveryErr := s.revisionController.RoutingInfo(ctx)
	if discoveryErr != nil || !discovery.State.Ready || !discovery.State.Open {
		for _, req := range requests {
			req.resultCh <- leaseResult{err: status.Error(codes.Unavailable, "revision leader not ready")}
		}
		return
	}
	var client FencedRevisionClient
	var clientErr error
	if discovery.State.Token.Owner == store.instanceID {
		client, clientErr = NewLocalFencedRevisionClient(s.revisionController.Sequencer(), discovery.State.Token)
	} else {
		transport := insecure.NewCredentials()
		if tls := s.intraClusterClientTLSConfig(); tls != nil {
			transport = credentials.NewTLS(tls)
		}
		client, clientErr = NewRemoteFencedRevisionClient(discovery.Address, discovery.State.Token, grpc.WithTransportCredentials(transport))
	}
	if clientErr != nil {
		for _, req := range requests {
			req.resultCh <- leaseResult{err: status.Error(codes.Unavailable, "revision recovery client unavailable")}
		}
		return
	}
	defer client.Close()
	handle := RevisionRuntimeHandle{Token: discovery.State.Token, Client: client, Context: ctx}
	ctx = context.WithValue(ctx, revisionRuntimeContextKey{}, handle)
	// Guard before the renewal DML; no result is acknowledged until COMMIT.
	var renewed map[int64]int32
	grantIDs := make(map[*leaseRequest]int64)
	for _, req := range requests {
		if req.op == leaseOpGrant {
			grantIDs[req] = rand.Int63()
		}
	}
	err := store.withGuardedMetadata(ctx, 11+len(requests), true, func(ctx context.Context, txn backend.Txn) error {
		renewed = nil
		var err error
		if len(ids) > 0 {
			renewed, err = txn.KeepaliveLeasesBatch(ctx, ids)
			if err != nil {
				return err
			}
		}
		for _, req := range requests {
			if req.op == leaseOpGrant {
				if err := txn.GrantLease(ctx, grantIDs[req], int32(req.ttl)); err != nil {
					return err
				}
			}
		}
		return nil
	})
	for _, req := range requests {
		if err == nil && req.op == leaseOpGrant {
			req.leaseID = grantIDs[req]
		}
		result := leaseResult{leaseID: req.leaseID, ttl: req.ttl, err: err}
		if err == nil && req.op == leaseOpKeepalive {
			if ttl, ok := renewed[req.leaseID]; ok {
				result.ttl = int64(ttl)
			} else {
				result.err = errLeaseNotFound
			}
		}
		req.resultCh <- result
	}
}

// mutateFencedLeases revokes one lease (expired=false) or expires a batch of
// leases in one fenced transaction. A revision is allocated only once the
// transaction has found keys to delete: as in etcd, a revoke that deletes no
// key writes no event and leaves the store revision unchanged. It returns the
// revision a revoke's deletes were written at, or 0 if it deleted no key.
func (s *Server) mutateFencedLeases(ctx context.Context, leaseIDs []int64, expired bool) (revision int64, err error) {
	store := s.store.(*Store)
	ctx, release, err := store.acquireRevisionOperation(ctx)
	if err != nil {
		return 0, status.Error(codes.Unavailable, "revision store is draining")
	}
	defer release()
	h, err := store.captureRevisionRuntime(ctx)
	if err != nil {
		return 0, status.Error(codes.Unavailable, "revision leader not ready")
	}
	ctx, cancel := context.WithTimeout(ctx, leaseExpiryCycleTimeout)
	defer cancel()
	stop := context.AfterFunc(h.Context, cancel)
	defer stop()
	for retry := 0; retry < maxLeaseRetries; retry++ {
		err = func() error {
			revision = 0
			var revisions []int64
			// allocate reserves count consecutive revisions for this attempt
			// and returns the first. Every allocated revision is completed
			// with the attempt, whatever its outcome.
			allocate := func(count int) (int64, error) {
				r, err := h.Client.Allocate(ctx, int64(count))
				if err != nil {
					retireRevisionRuntime(h)
					return 0, err
				}
				if r.Token != h.Token || r.EndExclusive-r.Start != int64(count) {
					retireRevisionRuntime(h)
					return 0, backend.ErrRevisionToken
				}
				for i := range int64(count) {
					revisions = append(revisions, r.Start+i)
				}
				return r.Start, nil
			}
			var txn *Transaction
			completed := false
			defer func() {
				if !completed && txn != nil {
					_ = completeRevisionAttempt(h, txn, revisions)
				}
				releaseTransaction(txn)
			}()
			// Own the keys this attempt may delete before beginning and
			// allocating, as a write batch does (see keyOwnership).
			keys, keysErr := s.leaseMutationKeys(ctx, leaseIDs)
			if keysErr != nil {
				return keysErr
			}
			owned, ownErr := s.commandQueue.acquireKeys(ctx, keys)
			if ownErr != nil {
				return ownErr
			}
			defer owned.release()
			txn, err = store.beginRevisionPreparation(ctx, h, len(leaseIDs)+2, true)
			if err != nil {
				beginOutcome := backend.RevisionOutcomeUnknown
				if receipt, ok := errors.AsType[*backend.RevisionOutcomeError](err); ok {
					beginOutcome = receipt.Outcome
				}
				if beginOutcome != backend.RevisionOutcomeAborted {
					retireRevisionRuntime(h)
					return attachApplicationCause(completionFailure(beginOutcome, err, "application_outcome", time.Now()), err)
				}
				return err
			}
			if expired {
				err = s.expireLeaseKeysBatch(ctx, txn, leaseIDs, allocate, owned)
			} else {
				revision, err = s.revokeFencedLease(ctx, txn, leaseIDs[0], allocate, owned)
			}
			if err == nil {
				err = txn.Commit(ctx)
			} else {
				_ = txn.Rollback(ctx)
			}
			outcome := txn.TransactionOutcome()
			completionErr := completeRevisionAttempt(h, txn, revisions)
			completed = true
			if completionErr != nil {
				return attachApplicationCause(completionErr, err)
			}
			if err != nil && outcome != backend.RevisionOutcomeAborted {
				return status.Error(codes.Unavailable, "lease mutation outcome unknown")
			}
			if err == nil && len(revisions) > 0 {
				err = store.WaitForRevision(ctx, revisions[len(revisions)-1])
				if err != nil {
					return completionFailure(backend.RevisionOutcomeCommitted, err, "visibility", time.Now())
				}
			}
			return err
		}()
		if err == nil || !revisionApplicationRetryable(err) {
			return revision, err
		}
	}
	return revision, err
}

// revokeFencedLease queues the deletes of a revoked lease's keys, in key
// order as etcd deletes them, and of the lease itself. Only if there is a
// key to delete does it allocate a revision, for all of them, and return it.
func (s *Server) revokeFencedLease(ctx context.Context, txn *Transaction, leaseID int64, allocate func(int) (int64, error), owned *keyOwnership) (int64, error) {
	lease, err := txn.prepared.GetLeaseNew(ctx, leaseID)
	if err != nil {
		return 0, err
	}
	if lease == nil {
		return 0, errLeaseNotFound
	}
	keys, err := txn.GetKeysForLease(ctx, leaseID)
	if err != nil {
		return 0, err
	}
	events, err := txn.prepared.BatchGetLatestEvents(ctx, keys)
	if err != nil {
		return 0, err
	}
	// Check ownership of every key to delete before allocating, so an
	// attempt that must retry consumes no revision.
	for _, key := range keys {
		if event := events[string(key)]; event != nil && event.LeaseID == leaseID && !owned.owns(event.Key) {
			return 0, errLeaseKeysChanged
		}
	}
	var revision int64
	// events is a map; keys is in key order.
	for _, key := range keys {
		event := events[string(key)]
		if event == nil || event.LeaseID != leaseID {
			continue
		}
		if revision == 0 {
			if revision, err = allocate(1); err != nil {
				return 0, err
			}
			txn.SetRevision(revision)
		}
		kv := &mvccpb.KeyValue{Key: event.Key, Value: event.Value, CreateRevision: event.CreateRevision, ModRevision: event.ModRevision, Version: event.Version, Lease: event.LeaseID}
		if _, err := s.deleteKey(ctx, kv, event.EventID, revision, txn); err != nil {
			return 0, err
		}
	}
	return revision, txn.DeleteLease(leaseID)
}
