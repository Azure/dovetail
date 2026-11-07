// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"sync"
	"sync/atomic"

	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
)

// keyRange is a half-open key interval [start, end) a command reads or
// deletes as a whole. unbounded marks an etcd range_end of "\x00": every key
// at or after start.
type keyRange struct {
	start, end string
	unbounded  bool
}

func newKeyRange(key, rangeEnd []byte) keyRange {
	if len(rangeEnd) == 1 && rangeEnd[0] == 0 {
		return keyRange{start: string(key), unbounded: true}
	}
	return keyRange{start: string(key), end: string(rangeEnd)}
}

func (r keyRange) contains(key string) bool {
	return key >= r.start && (r.unbounded || key < r.end)
}

func (r keyRange) overlaps(o keyRange) bool {
	return (r.unbounded || o.start < r.end) && (o.unbounded || r.start < o.end)
}

// commandRanges returns the key ranges cmd reads or deletes as a whole.
// Point keys are covered by Keys(); these are the intervals between them that
// key ownership must also cover, so that a range operation orders with every
// write to a key inside it.
func commandRanges(cmd Command) []keyRange {
	switch c := cmd.(type) {
	case *DeleteRangeCommand:
		if len(c.request.RangeEnd) > 0 {
			return []keyRange{newKeyRange(c.request.Key, c.request.RangeEnd)}
		}
	case *TxnCommand:
		var ranges []keyRange
		collectTxnRanges(c.request, &ranges)
		return ranges
	}
	return nil
}

func collectTxnRanges(txn *etcdserverpb.TxnRequest, ranges *[]keyRange) {
	for _, ops := range [][]*etcdserverpb.RequestOp{txn.Success, txn.Failure} {
		for _, op := range ops {
			switch req := op.Request.(type) {
			case *etcdserverpb.RequestOp_RequestDeleteRange:
				if len(req.RequestDeleteRange.RangeEnd) > 0 {
					*ranges = append(*ranges, newKeyRange(req.RequestDeleteRange.Key, req.RequestDeleteRange.RangeEnd))
				}
			case *etcdserverpb.RequestOp_RequestRange:
				if len(req.RequestRange.RangeEnd) > 0 {
					*ranges = append(*ranges, newKeyRange(req.RequestRange.Key, req.RequestRange.RangeEnd))
				}
			case *etcdserverpb.RequestOp_RequestTxn:
				collectTxnRanges(req.RequestTxn, ranges)
			}
		}
	}
}

// rangeOwner is one in-flight batch's claim on a key range.
type rangeOwner struct {
	r     keyRange
	batch *inFlightBatch
}

// activeRanges tracks the key ranges owned by in-flight batches. A batch that
// registers ranges holds every key shard lock while it does, so point-key
// registrations (which hold their own shards' locks) never run concurrently
// with it; mu orders lookups against removal at release. Lock order: shard
// locks, then mu.
type activeRanges struct {
	mu     sync.Mutex
	owners []rangeOwner
	// count is len(owners). Point registrations read it without mu as a fast
	// path: it cannot rise while they hold a shard lock, and a concurrent
	// release only lowers it.
	count atomic.Int32
}

// waitsForKeyLocked appends the done channels of in-flight batches whose
// ranges contain key. Caller holds at least one shard lock.
func (a *activeRanges) waitsForKeyLocked(key string, seen map[*inFlightBatch]struct{}, waitFor *[]chan struct{}) {
	if a.count.Load() == 0 {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, o := range a.owners {
		if o.r.contains(key) {
			addWait(o.batch, seen, waitFor)
		}
	}
}

// registerLocked records batch's ranges, appending the done channels of
// in-flight batches with overlapping ranges. Caller holds every shard lock.
func (a *activeRanges) registerLocked(batch *inFlightBatch, seen map[*inFlightBatch]struct{}, waitFor *[]chan struct{}) {
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, r := range batch.ranges {
		for _, o := range a.owners {
			if o.r.overlaps(r) {
				addWait(o.batch, seen, waitFor)
			}
		}
	}
	for _, r := range batch.ranges {
		a.owners = append(a.owners, rangeOwner{r: r, batch: batch})
	}
	a.count.Store(int32(len(a.owners)))
}

// release removes batch's ranges.
func (a *activeRanges) release(batch *inFlightBatch) {
	a.mu.Lock()
	defer a.mu.Unlock()
	kept := a.owners[:0]
	for _, o := range a.owners {
		if o.batch != batch {
			kept = append(kept, o)
		}
	}
	clear(a.owners[len(kept):])
	a.owners = kept
	a.count.Store(int32(len(a.owners)))
}

func addWait(batch *inFlightBatch, seen map[*inFlightBatch]struct{}, waitFor *[]chan struct{}) {
	if _, already := seen[batch]; already {
		return
	}
	seen[batch] = struct{}{}
	*waitFor = append(*waitFor, batch.done)
}

// sharedGuardBatch reports whether batch may take the epoch guard in shared
// mode, because key ownership alone serializes everything it touches. That holds for point Puts and Deletes and for Txns made only of
// point operations, without leases, whose keys (compares, reads and writes)
// are all owned. Range operations, lease-attached writes and everything
// outside the command queue keep the exclusive guard.
func (cq *CommandQueue) sharedGuardBatch(batch *BatchGroup) bool {
	if len(batch.ranges) > 0 {
		return false
	}
	for _, qc := range batch.commands {
		if len(qc.ranges) > 0 || !pointCommandWithoutLease(qc.Command) {
			return false
		}
	}
	return true
}

func pointCommandWithoutLease(cmd Command) bool {
	switch c := cmd.(type) {
	case *PutCommand:
		return c.request.Lease == 0
	case *DeleteRangeCommand:
		return len(c.request.RangeEnd) == 0
	case *TxnCommand:
		return pointTxnWithoutLease(c.request)
	}
	return false
}

func pointTxnWithoutLease(txn *etcdserverpb.TxnRequest) bool {
	for _, cmp := range txn.Compare {
		if len(cmp.RangeEnd) > 0 {
			return false
		}
	}
	for _, ops := range [][]*etcdserverpb.RequestOp{txn.Success, txn.Failure} {
		for _, op := range ops {
			switch req := op.Request.(type) {
			case *etcdserverpb.RequestOp_RequestPut:
				if req.RequestPut.Lease != 0 {
					return false
				}
			case *etcdserverpb.RequestOp_RequestDeleteRange:
				if len(req.RequestDeleteRange.RangeEnd) > 0 {
					return false
				}
			case *etcdserverpb.RequestOp_RequestRange:
				if len(req.RequestRange.RangeEnd) > 0 {
					return false
				}
			case *etcdserverpb.RequestOp_RequestTxn:
				if !pointTxnWithoutLease(req.RequestTxn) {
					return false
				}
			default:
				return false
			}
		}
	}
	return true
}
