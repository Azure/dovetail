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

// TestLeaseRevokeDeletesKeysInKeyOrder revokes a lease with many keys and
// requires one revision whose delete events come in key order, as etcd
// emits them: watchers and historical replays see a revoke's deletes in
// that order.
func TestLeaseRevokeDeletesKeysInKeyOrder(t *testing.T) {
	cli := mustSetup(t)
	ctx := t.Context()
	prefix := fmt.Sprintf("lease-order-%d/", time.Now().UnixNano())
	lease, err := cli.Grant(ctx, 3600)
	require.NoError(t, err)
	var keys []string
	for i := range 16 {
		keys = append(keys, fmt.Sprintf("%s%02d", prefix, i))
	}
	// Attach them out of order, so neither insertion order nor event order
	// happens to be key order.
	for _, i := range rand.Perm(len(keys)) {
		_, err := cli.Put(ctx, keys[i], "v", clientv3.WithLease(lease.ID))
		require.NoError(t, err)
	}
	head, err := cli.Get(ctx, prefix, clientv3.WithPrefix(), clientv3.WithCountOnly())
	require.NoError(t, err)
	watchCtx, cancel := context.WithCancel(clientv3.WithRequireLeader(ctx))
	defer cancel()
	ch := cli.Watch(watchCtx, prefix, clientv3.WithPrefix(), clientv3.WithRev(head.Header.Revision+1))
	_, err = cli.Revoke(ctx, lease.ID)
	require.NoError(t, err)

	var deleted []*clientv3.Event
	timeout := time.After(watchTimeout())
	for len(deleted) < len(keys) {
		select {
		case resp := <-ch:
			require.NoError(t, resp.Err())
			deleted = append(deleted, resp.Events...)
		case <-timeout:
			t.Fatalf("got %d of %d delete events", len(deleted), len(keys))
		}
	}
	got := make([]string, len(deleted))
	for i, e := range deleted {
		require.Equal(t, mvccpb.DELETE, e.Type)
		require.Equal(t, deleted[0].Kv.ModRevision, e.Kv.ModRevision, "a revoke deletes its keys at one revision")
		got[i] = string(e.Kv.Key)
	}
	require.True(t, slices.IsSorted(got), "a revoke deletes its keys in key order: %v", got)
	require.Equal(t, keys, got)
}
