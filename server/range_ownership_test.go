// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
)

func TestKeyRangeContainsAndOverlaps(t *testing.T) {
	t.Parallel()
	ab := newKeyRange([]byte("a"), []byte("b"))
	toEnd := newKeyRange([]byte("m"), []byte{0})
	tests := []struct {
		name string
		got  bool
		want bool
	}{
		{"start is inside", ab.contains("a"), true},
		{"end is outside", ab.contains("b"), false},
		{"inside", ab.contains("a/x"), true},
		{"before", ab.contains("0"), false},
		{"unbounded contains later keys", toEnd.contains("zzz"), true},
		{"unbounded excludes earlier keys", toEnd.contains("l"), false},
		{"touching ranges do not overlap", ab.overlaps(newKeyRange([]byte("b"), []byte("c"))), false},
		{"nested ranges overlap", ab.overlaps(newKeyRange([]byte("a/"), []byte("a0"))), true},
		{"unbounded overlaps a later range", toEnd.overlaps(newKeyRange([]byte("x"), []byte("y"))), true},
		{"unbounded misses an earlier range", toEnd.overlaps(ab), false},
		{"two unbounded ranges overlap", toEnd.overlaps(newKeyRange([]byte("z"), []byte{0})), true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tc.want, tc.got)
		})
	}
}

func newOwnershipQueue() *CommandQueue {
	cq := &CommandQueue{}
	cq.initKeyShards(4)
	return cq
}

func ownershipBatch(ranges []keyRange, keys ...string) *inFlightBatch {
	b := &inFlightBatch{keys: map[string]struct{}{}, ranges: ranges, done: make(chan struct{})}
	for _, k := range keys {
		b.keys[k] = struct{}{}
	}
	return b
}

// A range batch waits for in-flight writes to keys inside its range and for
// overlapping ranges; a later write inside it waits for it; disjoint work
// does not wait, and a batch never waits for itself.
func TestRangeOwnershipOrdering(t *testing.T) {
	t.Parallel()
	cq := newOwnershipQueue()
	inside := ownershipBatch(nil, "p/1")
	outside := ownershipBatch(nil, "q/1")
	require.Empty(t, cq.registerBatchAndWaits(inside))
	require.Empty(t, cq.registerBatchAndWaits(outside))

	del := ownershipBatch([]keyRange{newKeyRange([]byte("p/"), []byte("p0"))}, "p/", "p0")
	require.ElementsMatch(t, []chan struct{}{inside.done}, cq.registerBatchAndWaits(del),
		"the range waits for the write inside it, not the one outside or itself")

	later := ownershipBatch(nil, "p/2")
	require.ElementsMatch(t, []chan struct{}{del.done}, cq.registerBatchAndWaits(later))
	unrelated := ownershipBatch(nil, "q/2")
	require.Empty(t, cq.registerBatchAndWaits(unrelated))

	overlapping := ownershipBatch([]keyRange{newKeyRange([]byte("p/5"), []byte{0})}, "p/5")
	require.ElementsMatch(t, []chan struct{}{del.done, outside.done, unrelated.done}, cq.registerBatchAndWaits(overlapping),
		"an unbounded range waits for the overlapping range and for every later key's writer; p/2 is before it")

	for _, b := range []*inFlightBatch{inside, outside, del, later, unrelated, overlapping} {
		cq.releaseBatchKeys(b)
	}
	require.Zero(t, cq.activeRanges.count.Load())
	require.Empty(t, cq.registerBatchAndWaits(ownershipBatch(nil, "p/3")), "released ranges no longer hold writes")
}

func TestSharedGuardBatchClassification(t *testing.T) {
	t.Parallel()
	point := func(cmd Command) *QueuedCommand { return &QueuedCommand{Command: cmd, ranges: commandRanges(cmd)} }
	put := func(key string, lease int64) Command {
		return &PutCommand{request: &etcdserverpb.PutRequest{Key: []byte(key), Lease: lease}}
	}
	del := func(key, end string) Command {
		var rangeEnd []byte
		if end != "" {
			rangeEnd = []byte(end)
		}
		return &DeleteRangeCommand{request: &etcdserverpb.DeleteRangeRequest{Key: []byte(key), RangeEnd: rangeEnd}}
	}
	txn := func(ops ...*etcdserverpb.RequestOp) Command {
		return &TxnCommand{request: &etcdserverpb.TxnRequest{
			Compare: []*etcdserverpb.Compare{{Key: []byte("c"), Target: etcdserverpb.Compare_MOD}},
			Success: ops,
		}}
	}
	opPut := func(key string, lease int64) *etcdserverpb.RequestOp {
		return &etcdserverpb.RequestOp{Request: &etcdserverpb.RequestOp_RequestPut{RequestPut: &etcdserverpb.PutRequest{Key: []byte(key), Lease: lease}}}
	}
	opRange := func(key, end string) *etcdserverpb.RequestOp {
		var rangeEnd []byte
		if end != "" {
			rangeEnd = []byte(end)
		}
		return &etcdserverpb.RequestOp{Request: &etcdserverpb.RequestOp_RequestRange{RequestRange: &etcdserverpb.RangeRequest{Key: []byte(key), RangeEnd: rangeEnd}}}
	}
	tests := []struct {
		name     string
		commands []Command
		want     bool
	}{
		{"puts", []Command{put("a", 0), put("b", 0)}, true},
		{"point delete", []Command{del("a", "")}, true},
		{"point txn", []Command{txn(opPut("a", 0), opRange("b", ""))}, true},
		{"lease-attached put", []Command{put("a", 0), put("b", 7)}, false},
		{"range delete", []Command{del("a", "b")}, false},
		{"txn with a range read", []Command{txn(opRange("a", "b"))}, false},
		{"txn with a lease-attached put", []Command{txn(opPut("a", 7))}, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			batch := &BatchGroup{}
			for _, c := range tc.commands {
				batch.commands = append(batch.commands, point(c))
			}
			require.Equal(t, tc.want, (&CommandQueue{}).sharedGuardBatch(batch))
		})
	}
}
