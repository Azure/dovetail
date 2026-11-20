// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package test

import (
	"context"
	"testing"
	"time"

	"github.com/Azure/dovetail/server"

	"github.com/stretchr/testify/require"
)

// TestRevisionService_LeaderFollowerIntegration tests that a follower can
// allocate revisions and mark them complete through the leader's gRPC service.
func TestRevisionService_LeaderFollowerIntegration(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test")
	}

	checkDockerRunning(t)

	// Acquire test lock
	testMutex.Lock()
	defer testMutex.Unlock()

	ctx := context.Background()
	pg := GetSharedPostgres(ctx)

	// Ensure the cluster_leader table exists and is cleared
	err := ensureClusterLeaderTable(ctx, pg.Pool())
	require.NoError(t, err)
	_, err = pg.Pool().Exec(ctx, "DELETE FROM cluster_leader")
	require.NoError(t, err)

	// Create leader election config with short timeouts
	leConfig := &server.LeaderElectionConfig{
		HeartbeatInterval: 100 * time.Millisecond,
		LeaseTimeout:      500 * time.Millisecond,
		GRPCAddress:       ":0", // Will be set by revision service
	}

	// Create leader election instances
	leaderElection := server.NewLeaderElection(pg.Pool(), "leader-instance", leConfig)
	followerElection := server.NewLeaderElection(pg.Pool(), "follower-instance", leConfig)

	// Start leader election
	err = leaderElection.Start(ctx)
	require.NoError(t, err)
	defer leaderElection.Stop()

	// Wait for leader to be elected
	time.Sleep(200 * time.Millisecond)
	require.True(t, leaderElection.IsLeader(), "leader-instance should be leader")

	// Create a revision sequencer for the leader
	leaderSequencer := server.NewRevisionSequencerForTest(pg.Pool(), "leader-instance")
	// Join the broadcaster before releasing testMutex; it shares the next test's notification channel.
	defer leaderSequencer.Stop()
	leaderSequencer.SetInitialState(0, 100000) // Start at 0 with 100k upper bound

	// Create revision service on leader
	revisionService := server.NewRevisionService(leaderSequencer)
	err = revisionService.Start(":0", nil)
	require.NoError(t, err)
	defer revisionService.Stop()

	// Update leader's gRPC address so followers can find it
	leaderAddr := revisionService.Address()
	t.Logf("Leader revision service at %s", leaderAddr)

	// Start follower election
	err = followerElection.Start(ctx)
	require.NoError(t, err)
	defer followerElection.Stop()

	// Wait for follower to see leader
	time.Sleep(200 * time.Millisecond)
	require.False(t, followerElection.IsLeader(), "follower-instance should not be leader")

	// Create remote client that connects to leader
	remoteClient := server.NewRemoteRevisionClient(followerElection, nil)
	err = remoteClient.ConnectToAddress(leaderAddr)
	require.NoError(t, err)
	defer remoteClient.Close()

	// Test: Follower allocates revisions through leader
	start, end, err := remoteClient.AllocateRevisions(ctx, 5)
	require.NoError(t, err)
	require.Equal(t, int64(1), start, "first allocation should start at 1")
	require.Equal(t, int64(5), end, "first allocation of 5 should end at 5")

	// Allocate more
	start2, end2, err := remoteClient.AllocateRevisions(ctx, 3)
	require.NoError(t, err)
	require.Equal(t, int64(6), start2, "second allocation should start at 6")
	require.Equal(t, int64(8), end2, "second allocation of 3 should end at 8")

	// Test: Get watermark (should be 0 initially, nothing marked complete)
	watermark, err := remoteClient.GetWatermark(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(0), watermark, "initial watermark should be 0")

	// Test: Mark revisions complete
	err = remoteClient.MarkComplete(ctx, []int64{1, 2, 3, 4, 5})
	require.NoError(t, err)

	// Check watermark advanced
	watermark, err = remoteClient.GetWatermark(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(5), watermark, "watermark should advance to 5 after completing 1-5")

	// Mark remaining complete
	err = remoteClient.MarkComplete(ctx, []int64{6, 7, 8})
	require.NoError(t, err)

	watermark, err = remoteClient.GetWatermark(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(8), watermark, "watermark should advance to 8 after completing 6-8")
}

// TestRevisionService_LocalClientIntegration tests that the local client
// works correctly with a real revision sequencer.
func TestRevisionService_LocalClientIntegration(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test")
	}

	checkDockerRunning(t)

	// Acquire test lock
	testMutex.Lock()
	defer testMutex.Unlock()

	ctx := context.Background()
	pg := GetSharedPostgres(ctx)

	// Create a revision sequencer
	sequencer := server.NewRevisionSequencerForTest(pg.Pool(), "test-instance")
	defer sequencer.Stop()
	sequencer.SetInitialState(0, 100000)

	// Create local client
	localClient := server.NewLocalRevisionClient(sequencer)
	defer localClient.Close()

	// Allocate revisions
	start, end, err := localClient.AllocateRevisions(ctx, 10)
	require.NoError(t, err)
	require.Equal(t, int64(1), start)
	require.Equal(t, int64(10), end)

	// Get watermark (should be 0)
	wm, err := localClient.GetWatermark(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(0), wm)

	// Mark all complete in order
	for i := int64(1); i <= 10; i++ {
		err = localClient.MarkComplete(ctx, []int64{i})
		require.NoError(t, err)
	}

	// Watermark should be at 10
	wm, err = localClient.GetWatermark(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(10), wm)
}

// TestWatermarkBroadcasting tests that watermark updates are broadcast from leader
// to followers via pg_notify.
func TestWatermarkBroadcasting(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test")
	}

	checkDockerRunning(t)

	// Acquire test lock
	testMutex.Lock()
	defer testMutex.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	pg := GetSharedPostgres(ctx)

	// Create leader sequencer with real pool (in leader mode)
	leaderSequencer := server.NewRevisionSequencerForTest(pg.Pool(), "leader-instance")
	defer leaderSequencer.Stop()
	leaderSequencer.SetInitialState(0, 100000)

	// Create follower sequencer with real pool (in follower mode)
	followerSequencer := server.NewRevisionSequencerForTest(pg.Pool(), "follower-instance")
	defer followerSequencer.Stop()
	followerSequencer.SetInitialState(0, 100000) // Same initial state
	followerSequencer.StopLeaderWorkers()        // Switch to follower mode

	// Start follower's watermark listener
	err := followerSequencer.StartFollowerListener(ctx)
	require.NoError(t, err)

	// Give listener time to connect and subscribe
	time.Sleep(200 * time.Millisecond)
	require.Zero(t, followerSequencer.GetVisibleRevision(), "watermark advanced before the test leader completed any revisions")

	// Subscribe to follower's watermark updates
	followerWatermarkCh := followerSequencer.Subscribe()
	defer followerSequencer.Unsubscribe(followerWatermarkCh)

	// Leader allocates and marks revisions complete
	// This should broadcast watermark via pg_notify
	start, _, _, err := leaderSequencer.AllocateRevisions(ctx, 5)
	require.NoError(t, err)
	require.Equal(t, int64(1), start)

	// Mark revisions 1-5 complete in order
	for i := int64(1); i <= 5; i++ {
		leaderSequencer.MarkComplete(i)
	}

	// Wait for follower to receive watermark updates until it reaches 5
	// Each MarkComplete may broadcast a separate notification, so we may receive
	// intermediate watermarks (1, 2, 3, 4) before reaching 5
	timeout := time.After(5 * time.Second)
	var lastWatermark int64
	for {
		select {
		case wm := <-followerWatermarkCh:
			t.Logf("Follower received watermark update: %d", wm)
			lastWatermark = wm
			if wm >= 5 {
				// Reached expected watermark
				goto done
			}
		case <-timeout:
			t.Fatalf("timeout waiting for follower watermark update, last received: %d", lastWatermark)
		}
	}
done:

	// Verify follower's local watermark is updated
	require.Equal(t, int64(5), lastWatermark)
	require.Equal(t, int64(5), followerSequencer.GetVisibleRevision())
}
