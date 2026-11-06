// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"errors"
	"math"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/pkg/logger"
	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
)

// PreparationReadBudgetForCommands bounds SQL from the request tree, including
// both branches of nested transactions. Range deletion itself is one bulk read.
func PreparationReadBudgetForCommands(commands []Command) (int, error) {
	reads := 1 // shared prefetch
	puts, deletes := 0, 0
	var budgetErr error
	add := func(n int) {
		if n < 0 || reads > math.MaxInt-8-n {
			budgetErr = backend.ErrRevisionLimit
			return
		}
		reads += n
	}
	var walk func(*etcdserverpb.TxnRequest)
	walk = func(req *etcdserverpb.TxnRequest) {
		if budgetErr != nil {
			return
		}
		add(len(req.Compare))
		for _, branch := range [][]*etcdserverpb.RequestOp{req.Success, req.Failure} {
			for _, op := range branch {
				switch request := op.Request.(type) {
				case *etcdserverpb.RequestOp_RequestRange:
					add(backend.RevisionRangePreparationReadBudget)
				case *etcdserverpb.RequestOp_RequestPut:
					add(2)
					puts++
				case *etcdserverpb.RequestOp_RequestDeleteRange:
					add(2)
					deletes++
				case *etcdserverpb.RequestOp_RequestTxn:
					walk(request.RequestTxn)
				}
			}
		}
	}
	for _, command := range commands {
		switch c := command.(type) {
		case *PutCommand:
			add(2)
			puts++
		case *DeleteRangeCommand:
			add(2)
			deletes++
		case *TxnCommand:
			walk(c.request)
		default:
			return 0, backend.ErrRevisionLimit
		}
	}
	// Any Put (including IgnoreLease) can leave a leased pending entry seen
	// by every later delete. Count both branches conservatively before BEGIN.
	if budgetErr != nil {
		return 0, budgetErr
	}
	if deletes > 0 && puts > (math.MaxInt-8-reads)/deletes {
		return 0, backend.ErrRevisionLimit
	}
	add(puts * deletes)
	if budgetErr != nil {
		return 0, budgetErr
	}
	return reads, nil
}

func (cq *CommandQueue) executeFencedBatchGroup(batch *BatchGroup) func() {
	if len(batch.commands) == 0 {
		return nil
	}
	store := cq.server.store.(*Store)
	ctx, release, admissionErr := store.acquireRevisionOperation(cq.ctx)
	if admissionErr != nil {
		broadcastError(batch, status.Error(codes.Unavailable, "revision store is draining"))
		return nil
	}
	defer release()
	ctx, cancel := context.WithTimeout(ctx, cq.batchTimeout)
	defer cancel()
	h, err := store.captureRevisionRuntime(ctx)
	if err != nil {
		broadcastError(batch, status.Error(codes.Unavailable, "revision leader not ready"))
		return nil
	}
	stop := context.AfterFunc(h.Context, cancel)
	defer stop()
	// Isolate commands with potentially overlapping read/range predicates.
	// One immutable term owns all segments, and no segment allocates until the
	// previous one has committed, completed, and become durably visible.
	// A segment aborted by one command's own error is re-run one command at a
	// time, so only that command receives the error.
	singlesUntil := 0
	for start := 0; start < len(batch.commands); {
		end := start + 1
		if start >= singlesUntil {
			end = start + fencedSegmentLength(batch.commands[start:])
		}
		after, proceed, split := cq.executeFencedBatch(ctx, h, &BatchGroup{commands: batch.commands[start:end], keys: batch.keys})
		if split {
			singlesUntil = end
			continue
		}
		if proceed && end == len(batch.commands) {
			return after
		}
		if after != nil {
			after()
		}
		if !proceed {
			broadcastError(&BatchGroup{commands: batch.commands[end:]}, status.Error(codes.Unavailable, "preceding revision segment did not become durably visible"))
			return nil
		}
		start = end
	}
	return nil
}

// fencedSegmentLength returns how many leading commands share one revision
// transaction. Point writes share freely, as before. A Txn joins only if it
// touches single keys (point compares and point Put/Delete/Range ops, no
// nested Txn) and none of them is touched by another command in the segment,
// and later commands must avoid its keys; so no command's compare or read
// can observe another's write in the same transaction. Range deletes and
// other Txns stay isolated.
func fencedSegmentLength(commands []*QueuedCommand) int {
	limit := min(len(commands), FencedRevisionCompletionLimit)
	allKeys := make(map[string]struct{})
	txnKeys := make(map[string]struct{})
	for i, qc := range commands[:limit] {
		keys, isTxn, shareable := fencedCommandFootprint(qc.Command)
		if shareable {
			conflicts := txnKeys
			if isTxn {
				conflicts = allKeys
			}
			for _, key := range keys {
				if _, overlap := conflicts[key]; overlap {
					shareable = false
					break
				}
			}
		}
		if !shareable {
			if i == 0 {
				return 1
			}
			return i
		}
		for _, key := range keys {
			allKeys[key] = struct{}{}
			if isTxn {
				txnKeys[key] = struct{}{}
			}
		}
	}
	return limit
}

// fencedCommandFootprint returns every key a command reads or writes, and
// whether it can share a segment at all.
func fencedCommandFootprint(command Command) (keys []string, isTxn, shareable bool) {
	switch c := command.(type) {
	case *PutCommand:
		if c.request == nil {
			return nil, false, true
		}
		return []string{string(c.request.Key)}, false, true
	case *DeleteRangeCommand:
		if c.request == nil {
			return nil, false, true
		}
		if len(c.request.RangeEnd) != 0 {
			return nil, false, false
		}
		return []string{string(c.request.Key)}, false, true
	case *TxnCommand:
		if c.request == nil {
			return nil, true, false
		}
		for _, cmp := range c.request.Compare {
			if len(cmp.RangeEnd) != 0 {
				return nil, true, false
			}
			keys = append(keys, string(cmp.Key))
		}
		for _, branch := range [][]*etcdserverpb.RequestOp{c.request.Success, c.request.Failure} {
			for _, op := range branch {
				switch r := op.Request.(type) {
				case *etcdserverpb.RequestOp_RequestPut:
					keys = append(keys, string(r.RequestPut.Key))
				case *etcdserverpb.RequestOp_RequestDeleteRange:
					if len(r.RequestDeleteRange.RangeEnd) != 0 {
						return nil, true, false
					}
					keys = append(keys, string(r.RequestDeleteRange.Key))
				case *etcdserverpb.RequestOp_RequestRange:
					if len(r.RequestRange.RangeEnd) != 0 {
						return nil, true, false
					}
					keys = append(keys, string(r.RequestRange.Key))
				default: // nested Txn or unknown
					return nil, true, false
				}
			}
		}
		return keys, true, true
	}
	return nil, false, false
}

// executeFencedBatch runs one segment. proceed reports that every command was
// answered and later segments may run: the segment committed and became
// visible, or its single command failed with its own error and was cleanly
// aborted. split reports that a command's own non-retryable error aborted a
// multi-command segment; nothing was answered, and the caller re-runs the
// commands one at a time.
func (cq *CommandQueue) executeFencedBatch(ctx context.Context, h RevisionRuntimeHandle, batch *BatchGroup) (after func(), proceed, split bool) {
	store := cq.server.store.(*Store)
	commands := make([]Command, len(batch.commands))
	for i, qc := range batch.commands {
		commands[i] = qc.Command
	}
	reads, err := PreparationReadBudgetForCommands(commands)
	if err != nil {
		broadcastError(batch, err)
		return nil, false, false
	}
	var txn *Transaction
	var revisions []int64
	var prefetched map[string]*PrefetchedData
	var resultsWrapper *commandResultsWrapper
	var results []CommandResult
	responded := false
	beginOutcome := backend.RevisionOutcomePending
	defer func() {
		if panicValue := recover(); panicValue != nil {
			logger.Error("panic in fenced command batch", "panic", panicValue)
		}
		if len(revisions) > 0 {
			if txn == nil && beginOutcome != backend.RevisionOutcomeAborted {
				retireRevisionRuntime(h)
			} else {
				_ = completeRevisionAttempt(h, txn, revisions)
			}
		} else if txn != nil {
			_ = txn.Rollback(ctx)
		}
		returnPrefetchedDataMap(prefetched)
		releaseCommandResults(resultsWrapper)
		releaseTransaction(txn)
		if !responded {
			broadcastError(batch, status.Error(codes.Unavailable, "revision write did not become durably visible"))
		}
	}()
	for retry := 0; retry < cq.maxRetries; retry++ {
		reservation, allocErr := h.Client.Allocate(ctx, int64(len(batch.commands)))
		if allocErr != nil {
			retireRevisionRuntime(h)
			return nil, false, false
		}
		if reservation.Token != h.Token || reservation.EndExclusive-reservation.Start != int64(len(batch.commands)) {
			retireRevisionRuntime(h)
			return nil, false, false
		}
		revisions = make([]int64, len(batch.commands))
		for i := range revisions {
			revisions[i] = reservation.Start + int64(i)
		}
		beginOutcome = backend.RevisionOutcomePending
		txn, err = store.beginRevisionPreparation(ctx, h, reads, false)
		if err != nil {
			beginOutcome = backend.RevisionOutcomeUnknown
			if receipt, ok := errors.AsType[*backend.RevisionOutcomeError](err); ok {
				beginOutcome = receipt.Outcome
			}
			if beginOutcome != backend.RevisionOutcomeAborted {
				retireRevisionRuntime(h)
				revisions = nil
				broadcastError(batch, attachApplicationCause(completionFailure(beginOutcome, err, "application_outcome", time.Now()), err))
				responded = true
				return nil, false, false
			}
			completionErr := completeRevisionAttempt(h, nil, revisions)
			revisions = nil
			if completionErr != nil {
				broadcastError(batch, attachApplicationCause(completionErr, err))
				responded = true
				return nil, false, false
			}
			if backend.IsRevisionAbortRetryable(err) {
				continue
			}
			broadcastError(batch, err)
			responded = true
			return nil, false, false
		}
		prefetched, err = cq.prefetchBatchKeys(ctx, store, txn, batch)
		if err == nil {
			txn.prefetchedData = prefetched
			resultsWrapper, results = acquireCommandResults(len(batch.commands))
			for i := range batch.commands {
				txn.SetRevision(revisions[i])
				results[i].Result, err = batch.commands[i].Command.Execute(ctx, txn, revisions[i])
				if err != nil {
					break
				}
			}
		}
		if err == nil {
			err = txn.Commit(ctx)
		} else {
			_ = txn.Rollback(ctx)
		}
		outcome := txn.TransactionOutcome()
		if completionErr := completeRevisionAttempt(h, txn, revisions); completionErr != nil {
			revisions = nil
			broadcastError(batch, attachApplicationCause(completionErr, err))
			responded = true
			return nil, false, false
		}
		maxRevision := revisions[len(revisions)-1]
		revisions = nil
		if err == nil {
			if err = store.WaitForRevision(ctx, maxRevision); err != nil {
				broadcastError(batch, completionFailure(backend.RevisionOutcomeCommitted, err, "visibility", time.Now()))
				responded = true
				return nil, false, false
			}
			keys := make([]string, 0, len(batch.keys))
			for key := range batch.keys {
				keys = append(keys, key)
			}
			patterns := store.MatchWatchPatternKeys(keys)
			broadcastResults(batch, results)
			responded = true
			return func() {
				if len(patterns) > 0 {
					cq.server.broadcaster.NotifyKeys(patterns)
				}
			}, true, false
		}
		if outcome != backend.RevisionOutcomeAborted {
			return nil, false, false
		}
		if !revisionApplicationRetryable(err) {
			responded = true
			if len(batch.commands) > 1 {
				return nil, false, true
			}
			// The command's own error, cleanly aborted and completed: the term is
			// unaffected, so later segments may proceed.
			broadcastError(batch, err)
			return nil, true, false
		}
		// Observations and revisions belong to one attempt, never a retry.
		releaseTransaction(txn)
		txn = nil
		returnPrefetchedDataMap(prefetched)
		prefetched = nil
		releaseCommandResults(resultsWrapper)
		resultsWrapper = nil
	}
	return nil, false, false
}
