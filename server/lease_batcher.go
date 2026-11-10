// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Azure/dovetail/pkg/logger"
)

// errLeaseNotFound is delivered by the batcher when a keepalive or revoke targets
// a lease that no longer exists. The submitting handler translates it into a
// gRPC NotFound status, matching the non-batched lease handlers.
var errLeaseNotFound = errors.New("lease not found")

// Lease batcher tuning. Lease operations (grant/keepalive/revoke) deliberately
// bypass the CommandQueue, so without coalescing each RPC independently acquires
// its own lease-pool connection and commits a single-op transaction. Under a
// large burst of concurrent LeaseGrant requests this demands one connection per
// in-flight grant, forcing the pool to construct connections on demand (a full
// TCP+TLS round-trip to the database) and producing "slow lease pool acquire"
// stalls. The batcher fans concurrent lease operations into a few multi-op
// transactions on a few connections instead.
const (
	defaultLeaseBatchSize   = 256
	defaultLeaseBatchWaitMs = 2
	defaultLeaseWorkers     = 16
)

// leaseOpType identifies which lease operation a batched request performs.
type leaseOpType int

const (
	leaseOpGrant leaseOpType = iota
	leaseOpKeepalive
	leaseOpRevoke
)

// leaseResult is the outcome of a single batched lease operation, delivered back
// to the submitting handler on its dedicated result channel.
type leaseResult struct {
	leaseID  int64
	ttl      int64
	revision int64
	err      error
}

// leaseRequest is a single lease operation queued onto the batcher. ctx is the
// submitting caller's context, used only to stop that caller from waiting on its
// result; it is never used for the shared batch transaction (a single caller
// cancelling must not abort operations belonging to other callers in the batch).
type leaseRequest struct {
	op       leaseOpType
	ttl      int64 // grant: requested TTL seconds
	leaseID  int64 // keepalive/revoke: target lease ID
	ctx      context.Context
	resultCh chan leaseResult
}

// leaseBatcher coalesces concurrent lease operations into batched transactions
// executed on a small number of lease-pool connections.
type leaseBatcher struct {
	s          *Server
	workers    []*leaseBatchWorker
	nextWorker atomic.Uint64

	maxBatchSize   int
	maxBatchWaitMs int

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// leaseBatchWorker owns a single goroutine that accumulates and flushes batches.
type leaseBatchWorker struct {
	id      int
	batcher *leaseBatcher
	inputCh chan *leaseRequest
	batch   []*leaseRequest
	batchMu sync.Mutex
	ctx     context.Context
}

// newLeaseBatcher constructs and starts the lease batcher with internal
// defaults. The batcher uses its own background context so that the lifetime of
// a batch transaction is decoupled from any individual caller's context.
func newLeaseBatcher(s *Server) *leaseBatcher {
	ctx, cancel := context.WithCancel(context.Background())

	lb := &leaseBatcher{
		s:              s,
		maxBatchSize:   defaultLeaseBatchSize,
		maxBatchWaitMs: defaultLeaseBatchWaitMs,
		ctx:            ctx,
		cancel:         cancel,
	}

	numWorkers := defaultLeaseWorkers
	lb.workers = make([]*leaseBatchWorker, numWorkers)
	for workerIndex := range numWorkers {
		worker := &leaseBatchWorker{
			id:      workerIndex,
			batcher: lb,
			inputCh: make(chan *leaseRequest, lb.maxBatchSize),
			batch:   make([]*leaseRequest, 0, lb.maxBatchSize),
			ctx:     ctx,
		}
		lb.workers[workerIndex] = worker
		lb.wg.Go(worker.run)
	}

	logger.Info("lease batcher initialized",
		"workers", numWorkers,
		"maxBatchSize", lb.maxBatchSize,
		"maxBatchWaitMs", lb.maxBatchWaitMs,
	)

	return lb
}

// Close stops all workers and waits for in-flight batches to finish. Requests
// still queued are answered with an error by the workers' drain on shutdown.
func (lb *leaseBatcher) Close() {
	lb.cancel()
	for _, w := range lb.workers {
		close(w.inputCh)
	}
	lb.wg.Wait()
}

// Submit enqueues a lease operation and blocks until its result is available,
// the caller's context is cancelled, or the batcher is shutting down.
func (lb *leaseBatcher) Submit(ctx context.Context, req *leaseRequest) leaseResult {
	req.ctx = ctx
	req.resultCh = make(chan leaseResult, 1)

	workerIdx := lb.nextWorker.Add(1) % uint64(len(lb.workers))
	w := lb.workers[workerIdx]

	select {
	case w.inputCh <- req:
	case <-ctx.Done():
		return leaseResult{err: ctx.Err()}
	case <-lb.ctx.Done():
		return leaseResult{err: lb.ctx.Err()}
	}

	select {
	case res := <-req.resultCh:
		return res
	case <-ctx.Done():
		return leaseResult{err: ctx.Err()}
	case <-lb.ctx.Done():
		return leaseResult{err: lb.ctx.Err()}
	}
}

// run accumulates requests and flushes them on size or time triggers. The
// shutdown path is documented: cancel() + closing inputCh both cause the loop to
// flush any pending batch and return, releasing the WaitGroup.
func (w *leaseBatchWorker) run() {
	flushInterval := time.Duration(w.batcher.maxBatchWaitMs) * time.Millisecond
	timer := time.NewTimer(flushInterval)
	// Start idle: arm the flush timer only while a batch is accumulating and stop
	// it after each flush. Arming it while idle would wake every worker every
	// flushInterval (e.g. 16 workers × 2ms ≈ 8k needless wakeups/s), and since
	// executeBatch empties the batch, an idle worker's timer has nothing to flush.
	timer.Stop()
	defer timer.Stop()

	for {
		select {
		case <-w.ctx.Done():
			w.executeBatch()
			return
		case <-timer.C:
			// Flush the pending batch; leave the timer stopped until the next
			// request arrives so idle workers don't keep waking.
			w.executeBatch()
		case req, ok := <-w.inputCh:
			if !ok {
				w.executeBatch()
				return
			}
			w.batchMu.Lock()
			first := len(w.batch) == 0
			w.batch = append(w.batch, req)
			full := len(w.batch) >= w.batcher.maxBatchSize
			w.batchMu.Unlock()
			if full {
				w.executeBatch()
				timer.Stop()
			} else if first {
				// First request of a new batch — arm the flush backstop.
				timer.Reset(flushInterval)
			}
		}
	}
}

// executeBatch swaps out the pending batch and processes it. Grants and
// keepalives share one transaction (both are revision-free); revokes each run in
// their own transaction (each needs a distinct allocated revision) but still on
// the batcher's connections, collapsing the per-RPC acquire storm.
func (w *leaseBatchWorker) executeBatch() {
	w.batchMu.Lock()
	batch := w.batch
	w.batch = make([]*leaseRequest, 0, w.batcher.maxBatchSize)
	w.batchMu.Unlock()

	if len(batch) == 0 {
		return
	}

	s := w.batcher.s
	if store, ok := s.store.(*Store); ok && store.revisionController != nil {
		w.executeFencedLeaseBatch(batch)
		return
	}

	// Separate revokes (own transaction, need a revision) from grants (shared
	// txn) and keepalives (a single batched UPDATE).
	var grants, keepalives []*leaseRequest
	for _, req := range batch {
		switch req.op {
		case leaseOpRevoke:
			w.processRevoke(req)
		case leaseOpGrant:
			grants = append(grants, req)
		case leaseOpKeepalive:
			keepalives = append(keepalives, req)
		}
	}

	if len(grants) == 0 && len(keepalives) == 0 {
		return
	}

	// Use the batcher's own context so a single caller cancelling cannot abort
	// the transaction that serves the whole batch.
	txn, err := s.store.BeginLease(w.ctx)
	if err != nil {
		err = fmt.Errorf("lease batch: begin transaction: %w", err)
		for _, req := range grants {
			req.resultCh <- leaseResult{err: err}
		}
		for _, req := range keepalives {
			req.resultCh <- leaseResult{err: err}
		}
		return
	}
	defer func() {
		if rbErr := txn.Rollback(w.ctx); rbErr != nil {
			logger.WarnContext(w.ctx, "lease batch: rollback failed", "error", rbErr)
		}
	}()

	// Keepalives: renew all of them in ONE statement. This runs as an autocommit
	// UPDATE (the pipelined txn's BEGIN is not sent until commit), so renewals are
	// durably visible immediately — replacing the previous per-lease
	// GetLease SELECT + UPDATE round-trips (the dominant lease-burst DB cost) with
	// a single round-trip for the whole batch. Leases missing from the result are
	// answered NotFound.
	if len(keepalives) > 0 {
		ids := make([]int64, 0, len(keepalives))
		seen := make(map[int64]struct{}, len(keepalives))
		for _, req := range keepalives {
			if _, ok := seen[req.leaseID]; !ok {
				seen[req.leaseID] = struct{}{}
				ids = append(ids, req.leaseID)
			}
		}
		renewed, kerr := txn.KeepaliveLeasesBatch(w.ctx, ids)
		if kerr != nil {
			kerr = fmt.Errorf("lease batch: keepalive: %w", kerr)
			for _, req := range keepalives {
				req.resultCh <- leaseResult{err: kerr}
			}
		} else {
			for _, req := range keepalives {
				if ttl, ok := renewed[req.leaseID]; ok {
					req.resultCh <- leaseResult{leaseID: req.leaseID, ttl: int64(ttl)}
				} else {
					req.resultCh <- leaseResult{err: errLeaseNotFound}
				}
			}
		}
	}

	// Grants: queue the INSERTs and commit them in the shared pipelined txn.
	applied := grants[:0:0]
	for _, req := range grants {
		leaseID := rand.Int64()
		expires := time.Now().UTC().Unix() + req.ttl
		if serr := txn.SetLease(leaseID, expires, req.ttl); serr != nil {
			req.resultCh <- leaseResult{err: fmt.Errorf("lease batch: set lease: %w", serr)}
			continue
		}
		req.leaseID = leaseID
		applied = append(applied, req)
	}

	if len(applied) == 0 {
		// Only keepalives (already answered above); nothing to commit.
		return
	}

	if cerr := txn.Commit(w.ctx); cerr != nil {
		for _, req := range applied {
			req.resultCh <- leaseResult{err: cerr}
		}
		return
	}

	for _, req := range applied {
		req.resultCh <- leaseResult{leaseID: req.leaseID, ttl: req.ttl}
	}
}

// processRevoke executes a single lease revoke in its own transaction so it can
// own a distinct allocated revision for its key-delete events, while still using
// the batcher's connection. Mirrors the revision/MarkComplete handling of the
// direct LeaseRevoke path.
func (w *leaseBatchWorker) processRevoke(req *leaseRequest) {
	s := w.batcher.s

	// GetRevisionClient lives on the concrete *Store, not the Storer interface;
	// mirror the direct LeaseRevoke handler's type assertion (see LeaseRevoke).
	var revClient RevisionClient
	if st, ok := s.store.(*Store); ok {
		revClient = st.GetRevisionClient()
	}
	var allocated int64

	txn, err := s.store.BeginLease(w.ctx)
	if err != nil {
		req.resultCh <- leaseResult{err: fmt.Errorf("lease batch: begin revoke transaction: %w", err)}
		return
	}
	defer func() {
		if rbErr := txn.Rollback(w.ctx); rbErr != nil {
			logger.WarnContext(w.ctx, "lease batch: revoke rollback failed", "error", rbErr)
		}
		if allocated > 0 {
			markRevisionsComplete(revClient, []int64{allocated})
		}
	}()

	// Verify the lease exists.
	expires, ttl, gerr := txn.GetLease(w.ctx, req.leaseID)
	if gerr != nil {
		req.resultCh <- leaseResult{err: fmt.Errorf("lease batch: revoke get lease: %w", gerr)}
		return
	}
	if (expires == -1 && ttl == -1) || (expires == 0 && ttl == 0) {
		req.resultCh <- leaseResult{err: errLeaseNotFound}
		return
	}

	// Allocate a revision only if there is a key to delete: as in etcd, a
	// revoke without keys writes no event and leaves the revision unchanged.
	allocate := func() (int64, error) {
		if revClient != nil {
			rev, _, aerr := revClient.AllocateRevisions(w.ctx, 1)
			if aerr != nil {
				return 0, fmt.Errorf("lease batch: allocate revision: %w", aerr)
			}
			allocated = rev
			txn.SetRevision(rev)
		}
		return txn.Revision(), nil
	}

	snapshot, serr := s.store.Snapshot(w.ctx)
	if serr != nil {
		req.resultCh <- leaseResult{err: fmt.Errorf("lease batch: revoke snapshot: %w", serr)}
		return
	}
	revision, eerr := s.revokeLeaseKeys(w.ctx, txn, snapshot, req.leaseID, allocate)
	snapshot.Close()
	if eerr != nil {
		req.resultCh <- leaseResult{err: fmt.Errorf("lease batch: expire lease keys: %w", eerr)}
		return
	}

	if cerr := txn.Commit(w.ctx); cerr != nil {
		req.resultCh <- leaseResult{err: cerr}
		return
	}

	req.resultCh <- leaseResult{leaseID: req.leaseID, revision: revision}
}
