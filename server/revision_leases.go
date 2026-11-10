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
			r, err := h.Client.Allocate(ctx, 1)
			if err != nil {
				retireRevisionRuntime(h)
				return err
			}
			revision = r.Start
			var txn *Transaction
			completed := false
			beginOutcome := backend.RevisionOutcomePending
			defer func() {
				if !completed {
					if txn == nil && beginOutcome != backend.RevisionOutcomeAborted {
						retireRevisionRuntime(h)
					} else {
						_ = completeRevisionAttempt(h, txn, []int64{revision})
					}
				}
				releaseTransaction(txn)
			}()
			txn, err = store.beginRevisionPreparation(ctx, h, len(leaseIDs)+2, true)
			if err != nil {
				beginOutcome = backend.RevisionOutcomeUnknown
				if receipt, ok := errors.AsType[*backend.RevisionOutcomeError](err); ok {
					beginOutcome = receipt.Outcome
				}
				if beginOutcome != backend.RevisionOutcomeAborted {
					retireRevisionRuntime(h)
					completed = true
					return attachApplicationCause(completionFailure(beginOutcome, err, "application_outcome", time.Now()), err)
				}
				completionErr := completeRevisionAttempt(h, nil, []int64{revision})
				completed = true
				if completionErr != nil {
					return attachApplicationCause(completionErr, err)
				}
				return err
			}
			txn.SetRevision(revision)
			if expired {
				err = s.expireLeaseKeysBatch(ctx, txn, nil, leaseIDs)
			} else {
				lease, loadErr := txn.prepared.GetLeaseNew(ctx, leaseIDs[0])
				err = loadErr
				if err == nil && lease == nil {
					err = errLeaseNotFound
				}
				if err == nil {
					keys, loadErr := txn.GetKeysForLease(ctx, leaseIDs[0])
					err = loadErr
					if err == nil {
						events, loadErr := txn.prepared.BatchGetLatestEvents(ctx, keys)
						err = loadErr
						if err == nil {
							// In key order, as etcd deletes a revoked lease's
							// keys; events is a map.
							for _, key := range keys {
								event := events[string(key)]
								if event == nil || event.LeaseID != leaseIDs[0] {
									continue
								}
								kv := &mvccpb.KeyValue{Key: event.Key, Value: event.Value, CreateRevision: event.CreateRevision, ModRevision: event.ModRevision, Version: event.Version, Lease: event.LeaseID}
								if _, err = s.deleteKey(ctx, kv, event.EventID, revision, txn); err != nil {
									break
								}
							}
						}
					}
					if err == nil {
						err = txn.DeleteLease(leaseIDs[0])
					}
				}
			}
			if err == nil {
				err = txn.Commit(ctx)
			} else {
				_ = txn.Rollback(ctx)
			}
			outcome := txn.TransactionOutcome()
			completionErr := completeRevisionAttempt(h, txn, []int64{revision})
			completed = true
			if completionErr != nil {
				return attachApplicationCause(completionErr, err)
			}
			if err != nil && outcome != backend.RevisionOutcomeAborted {
				return status.Error(codes.Unavailable, "lease mutation outcome unknown")
			}
			if err == nil {
				err = store.WaitForRevision(ctx, revision)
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
