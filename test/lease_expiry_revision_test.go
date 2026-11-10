// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package test

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// TestLeaseExpiryRevokesEachLeaseAtItsOwnRevision lets several leases expire
// together and requires each lease's keys to be deleted at a revision of
// its own, in key order, as etcd revokes every expired lease as a separate
// write. Leases without keys write nothing and consume no revision.
func TestLeaseExpiryRevokesEachLeaseAtItsOwnRevision(t *testing.T) {
	cli := mustSetup(t)
	ctx := t.Context()
	prefix := fmt.Sprintf("lease-expiry-rev-%d/", time.Now().UnixNano())

	keyCounts := []int{1, 2, 3, 5, 0, 0}
	keyLease := make(map[string]int)
	leaseKeys := make([][]string, len(keyCounts))
	leases := make([]clientv3.LeaseID, len(keyCounts))
	for i := range keyCounts {
		lease, err := cli.Grant(ctx, 2)
		require.NoError(t, err)
		leases[i] = lease.ID
	}
	var puts []string
	for i, n := range keyCounts {
		for k := range n {
			key := fmt.Sprintf("%s%d/%02d", prefix, i, k)
			keyLease[key] = i
			leaseKeys[i] = append(leaseKeys[i], key)
			puts = append(puts, key)
		}
	}
	// Attach out of order, so neither insertion nor event order happens to
	// be key order.
	rand.Shuffle(len(puts), func(i, j int) { puts[i], puts[j] = puts[j], puts[i] })
	for _, key := range puts {
		_, err := cli.Put(ctx, key, "v", clientv3.WithLease(leases[keyLease[key]]))
		require.NoError(t, err)
	}
	head, err := cli.Get(ctx, prefix, clientv3.WithPrefix(), clientv3.WithCountOnly())
	require.NoError(t, err)
	require.EqualValues(t, len(puts), head.Count)

	watchCtx, cancel := context.WithCancel(clientv3.WithRequireLeader(ctx))
	defer cancel()
	ch := cli.Watch(watchCtx, prefix, clientv3.WithPrefix(), clientv3.WithRev(head.Header.Revision+1))
	var deleted []*clientv3.Event
	timeout := time.After(15 * time.Second)
	for len(deleted) < len(puts) {
		select {
		case wr := <-ch:
			require.NoError(t, wr.Err())
			deleted = append(deleted, wr.Events...)
		case <-timeout:
			t.Fatalf("got %d of %d expiry delete events", len(deleted), len(puts))
		}
	}

	byRevision := make(map[int64][]string)
	var revisions []int64
	for _, e := range deleted {
		require.Equal(t, mvccpb.DELETE, e.Type)
		rev := e.Kv.ModRevision
		if _, ok := byRevision[rev]; !ok {
			revisions = append(revisions, rev)
		}
		byRevision[rev] = append(byRevision[rev], string(e.Kv.Key))
	}
	require.Len(t, revisions, 4, "each expired lease with keys is revoked at its own revision: %v", byRevision)
	seen := make(map[int]bool)
	for _, rev := range revisions {
		keys := byRevision[rev]
		owner := keyLease[keys[0]]
		require.False(t, seen[owner], "lease %d deleted at more than one revision: %v", owner, byRevision)
		seen[owner] = true
		require.Equal(t, leaseKeys[owner], keys, "revision %d deletes exactly one lease's keys, in key order", rev)
	}
	slices.Sort(revisions)
	for i, rev := range revisions {
		require.Equal(t, head.Header.Revision+1+int64(i), rev, "expiry revisions are consecutive: %v", revisions)
	}

	// Give the key-less leases time to expire too; they must not move the
	// revision.
	require.Eventually(t, func() bool {
		for _, id := range leases[4:] {
			ttl, err := cli.TimeToLive(ctx, id)
			if err != nil || ttl.TTL != -1 {
				return false
			}
		}
		return true
	}, 10*time.Second, 100*time.Millisecond)
	time.Sleep(2 * time.Second)
	after, err := cli.Get(ctx, prefix, clientv3.WithPrefix(), clientv3.WithCountOnly())
	require.NoError(t, err)
	require.Zero(t, after.Count)
	require.Equal(t, revisions[len(revisions)-1], after.Header.Revision,
		"expiring leases without keys leaves the revision unchanged")
}
