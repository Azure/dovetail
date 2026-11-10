// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package test

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// TestLeaseRevokeHeaderRevision requires a LeaseRevoke response header to
// carry the revision its key deletes were written at, even while other
// clients write concurrently, as etcd's does: etcd applies the revoke as
// one write and fills the header with the store revision right after it.
// A lease with no keys writes nothing, so its revoke leaves the revision
// unchanged.
func TestLeaseRevokeHeaderRevision(t *testing.T) {
	cli := mustSetup(t)
	ctx := t.Context()
	prefix := fmt.Sprintf("lease-revoke-rev-%d/", time.Now().UnixNano())

	t.Run("NoKeys", func(t *testing.T) {
		lease, err := cli.Grant(ctx, 3600)
		require.NoError(t, err)
		_, err = cli.Put(ctx, prefix+"marker", "v")
		require.NoError(t, err)
		before, err := cli.Get(ctx, prefix+"marker")
		require.NoError(t, err)
		resp, err := cli.Revoke(ctx, lease.ID)
		require.NoError(t, err)
		require.Equal(t, before.Header.Revision, resp.Header.Revision,
			"revoking a lease without keys writes nothing")
		after, err := cli.Get(ctx, prefix+"marker")
		require.NoError(t, err)
		require.Equal(t, before.Header.Revision, after.Header.Revision,
			"revoking a lease without keys leaves the revision unchanged")
	})

	for _, keyCount := range []int{1, 5} {
		t.Run(fmt.Sprintf("Keys%dConcurrentWrites", keyCount), func(t *testing.T) {
			writeCtx, stopWrites := context.WithCancel(ctx)
			var wg sync.WaitGroup
			for w := range 4 {
				wg.Go(func() {
					for i := 0; writeCtx.Err() == nil; i++ {
						_, _ = cli.Put(writeCtx, fmt.Sprintf("%snoise/%d/%d", prefix, keyCount, w), strconv.Itoa(i))
					}
				})
			}
			defer wg.Wait()
			defer stopWrites()

			for iter := range 15 {
				leasePrefix := fmt.Sprintf("%skeys%d/%02d/", prefix, keyCount, iter)
				lease, err := cli.Grant(ctx, 3600)
				require.NoError(t, err)
				for k := range keyCount {
					_, err := cli.Put(ctx, fmt.Sprintf("%s%02d", leasePrefix, k), "v", clientv3.WithLease(lease.ID))
					require.NoError(t, err)
				}
				head, err := cli.Get(ctx, leasePrefix, clientv3.WithPrefix(), clientv3.WithCountOnly())
				require.NoError(t, err)
				require.EqualValues(t, keyCount, head.Count)

				watchCtx, cancel := context.WithCancel(clientv3.WithRequireLeader(ctx))
				ch := cli.Watch(watchCtx, leasePrefix, clientv3.WithPrefix(), clientv3.WithRev(head.Header.Revision+1))
				resp, err := cli.Revoke(ctx, lease.ID)
				require.NoError(t, err)

				var deleted []*clientv3.Event
				timeout := time.After(watchTimeout())
				for len(deleted) < keyCount {
					select {
					case wr := <-ch:
						require.NoError(t, wr.Err())
						deleted = append(deleted, wr.Events...)
					case <-timeout:
						cancel()
						t.Fatalf("iteration %d: got %d of %d delete events", iter, len(deleted), keyCount)
					}
				}
				cancel()
				for _, e := range deleted {
					require.Equal(t, mvccpb.DELETE, e.Type)
					require.Equal(t, resp.Header.Revision, e.Kv.ModRevision,
						"iteration %d: the revoke header carries its deletes' revision", iter)
				}
			}
		})
	}
}
