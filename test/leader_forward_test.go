// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/Azure/dovetail/server"
	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// TestLeaderForwardingSingleWriter validates the single-writer / leader-forwarding
// model in a multi-instance deployment:
//   - follower mutations (Put/DeleteRange/Txn) and unary lease writes
//     (LeaseGrant/LeaseRevoke) are transparently forwarded to the leader,
//   - LeaseKeepAlive (a stream) and normal/non-canonical reads stay local,
//   - canonical /registry/ CountOnly and paginated list-total reads are
//     forwarded so the count is authoritative,
//   - after a leadership transition the new leader re-primes its shadow and
//     forwarding re-targets the new leader.
//
// Single-writer is proven via the follower's ForwardedRPCCount() delta: a
// forwarded RPC short-circuits before the follower's local command queue, so an
// increment means the follower did not author the mutation locally. (All
// instances share one PostgreSQL database, so DB-row inspection cannot attribute
// authorship.)
func TestLeaderForwardingSingleWriter(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping multi-instance leader-forwarding test in short mode")
	}
	if !isMultiInstance() {
		t.Skip("requires DOVETAIL_INSTANCES=2 or 3")
	}
	if testMTLSEnabled() {
		t.Skip("single-endpoint sub-clients are not wired for mTLS in this test")
	}

	cli, servers := mustSetupMultiPostgresWithServers(t)
	ctx := context.Background()
	endpoints := cli.Endpoints()

	leaderIdx, followerIdx := findLeaderFollower(t, servers)
	t.Logf("initial leader=instance%d follower=instance%d", leaderIdx, followerIdx)

	follower := servers[followerIdx]
	followerCli := mustSingleEndpointClient(t, endpoints[followerIdx])
	defer func() { _ = followerCli.Close() }()

	uniq := fmt.Sprintf("/registry/leaderfwd-%d/", time.Now().UnixNano())

	// (1) A follower Put is forwarded to the leader (single-writer proof) and is
	// visible cluster-wide.
	t.Run("WriteForwarded", func(t *testing.T) {
		before := follower.ForwardedRPCCount()
		_, err := followerCli.Put(ctx, uniq+"a", "1")
		require.NoError(t, err)
		require.Greater(t, follower.ForwardedRPCCount(), before,
			"follower Put must be forwarded to the leader, not authored locally")

		require.Eventually(t, func() bool {
			r, err := cli.Get(ctx, uniq+"a")
			return err == nil && len(r.Kvs) == 1 && string(r.Kvs[0].Value) == "1"
		}, 10*time.Second, 100*time.Millisecond, "forwarded write must be visible cluster-wide")
	})

	// (2) Unary lease writes forward; the keepalive stream stays local.
	t.Run("LeaseForwarding", func(t *testing.T) {
		before := follower.ForwardedRPCCount()
		gr, err := followerCli.Grant(ctx, 60)
		require.NoError(t, err)
		require.Greater(t, follower.ForwardedRPCCount(), before, "LeaseGrant must be forwarded")

		beforeKA := follower.ForwardedRPCCount()
		_, err = followerCli.KeepAliveOnce(ctx, gr.ID)
		require.NoError(t, err)
		require.Equal(t, beforeKA, follower.ForwardedRPCCount(),
			"LeaseKeepAlive stream must be served locally, not forwarded")

		beforeRev := follower.ForwardedRPCCount()
		_, err = followerCli.Revoke(ctx, gr.ID)
		require.NoError(t, err)
		require.Greater(t, follower.ForwardedRPCCount(), beforeRev, "LeaseRevoke must be forwarded")
	})

	// (3) Canonical CountOnly and paginated list-total reads are forwarded and
	// return the correct pre-filter total.
	t.Run("CanonicalCountForwarded", func(t *testing.T) {
		for _, k := range []string{"x", "y", "z"} {
			_, err := followerCli.Put(ctx, uniq+k, "v")
			require.NoError(t, err)
		}
		// Four keys now exist under uniq: a, x, y, z.
		require.Eventually(t, func() bool {
			before := follower.ForwardedRPCCount()
			r, err := followerCli.Get(ctx, uniq, clientv3.WithPrefix(), clientv3.WithCountOnly())
			if err != nil {
				return false
			}
			return follower.ForwardedRPCCount() > before && r.Count == 4
		}, 10*time.Second, 100*time.Millisecond, "canonical CountOnly must be forwarded and exact")

		before := follower.ForwardedRPCCount()
		r, err := followerCli.Get(ctx, uniq,
			clientv3.WithPrefix(),
			clientv3.WithLimit(2),
			clientv3.WithSort(clientv3.SortByKey, clientv3.SortAscend))
		require.NoError(t, err)
		require.Greater(t, follower.ForwardedRPCCount(), before,
			"canonical paginated LIST must be forwarded")
		require.Equal(t, int64(4), r.Count, "Count is the pre-filter total, independent of Limit")
		require.Len(t, r.Kvs, 2)
		require.True(t, r.More)
	})

	// (4) Normal, non-canonical reads are served locally (not forwarded).
	t.Run("NormalRangeLocal", func(t *testing.T) {
		_, err := followerCli.Put(ctx, uniq+"seed", "v")
		require.NoError(t, err)

		before := follower.ForwardedRPCCount()
		_, err = followerCli.Get(ctx, "/other/keyspace/", clientv3.WithPrefix())
		require.NoError(t, err)
		require.Equal(t, before, follower.ForwardedRPCCount(),
			"non-canonical range must be served locally, not forwarded")
	})

	// (5) A leadership transition re-primes the new leader's shadow and forwarding
	// re-targets the new leader.
	t.Run("LeadershipTransition", func(t *testing.T) {
		currentLeader := func() int {
			for i, s := range servers {
				if s.IsLeader() {
					return i
				}
			}
			return -1
		}

		// Drive a leadership transition by releasing the current leader and
		// letting the election settle to a single stable leader before the
		// next attempt. Releasing with a full settle window (rather than in a
		// tight loop) avoids a release/re-claim storm that never converges.
		newLeaderIdx := -1
		for range 12 {
			if l := currentLeader(); l >= 0 {
				_ = servers[l].ReleaseLeadership(ctx)
			}
			var settled int
			require.Eventually(t, func() bool {
				settled = currentLeader()
				return settled >= 0
			}, 10*time.Second, 100*time.Millisecond, "election must settle to a leader")
			if settled != leaderIdx {
				newLeaderIdx = settled
				break
			}
		}
		if newLeaderIdx < 0 {
			// Fallback: the original instance kept re-winning. That is still a
			// valid promotion path — its shadow was stopped on loss and
			// re-primed on re-acquisition.
			newLeaderIdx = currentLeader()
		}
		require.GreaterOrEqual(t, newLeaderIdx, 0)
		t.Logf("post-transition leader=instance%d (original=instance%d)", newLeaderIdx, leaderIdx)

		// Choose an instance that is not the current leader to act as a follower.
		fIdx := -1
		for i := range servers {
			if i != newLeaderIdx {
				fIdx = i
				break
			}
		}
		require.GreaterOrEqual(t, fIdx, 0)

		newFollower := servers[fIdx]
		newFollowerCli := mustSingleEndpointClient(t, endpoints[fIdx])
		defer func() { _ = newFollowerCli.Close() }()

		// The leader serves correct canonical counts (shadow re-primed on
		// promotion; SQL fall-through if not yet caught up) and forwarding from
		// the follower re-targets the current leader. Five keys: a, x, y, z, seed.
		require.Eventually(t, func() bool {
			before := newFollower.ForwardedRPCCount()
			r, err := newFollowerCli.Get(ctx, uniq, clientv3.WithPrefix(), clientv3.WithCountOnly())
			if err != nil {
				return false
			}
			return newFollower.ForwardedRPCCount() > before && r.Count == 5
		}, 20*time.Second, 200*time.Millisecond,
			"leader must serve correct canonical counts and receive re-targeted forwards")

		// A follower write still forwards (to the current leader) and succeeds.
		before := newFollower.ForwardedRPCCount()
		_, err := newFollowerCli.Put(ctx, uniq+"after", "1")
		require.NoError(t, err)
		require.Greater(t, newFollower.ForwardedRPCCount(), before,
			"follower write must forward to the leader")
	})
}

// findLeaderFollower waits for a stable single-leader election and returns the
// indexes of the leader and an arbitrary follower.
func findLeaderFollower(t *testing.T, servers []*server.Server) (leaderIdx, followerIdx int) {
	t.Helper()
	leaderIdx, followerIdx = -1, -1
	require.Eventually(t, func() bool {
		leaderIdx, followerIdx = -1, -1
		for i, s := range servers {
			if s.IsLeader() {
				leaderIdx = i
			} else {
				followerIdx = i
			}
		}
		return leaderIdx >= 0 && followerIdx >= 0
	}, 15*time.Second, 200*time.Millisecond, "expected exactly one leader and at least one follower")
	return leaderIdx, followerIdx
}

// mustSingleEndpointClient builds a clientv3.Client pinned to a single endpoint
// so a request deterministically lands on a specific instance.
func mustSingleEndpointClient(t *testing.T, endpoint string) *clientv3.Client {
	t.Helper()
	c, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{endpoint},
		DialTimeout: 5 * time.Second,
	})
	require.NoError(t, err)
	return c
}
