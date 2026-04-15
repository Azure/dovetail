// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Azure/dovetail/server"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

// ensureClusterLeaderTable creates the cluster_leader table if it doesn't exist.
// This is needed because the leader election tests use the pool directly
// without going through the full backend initialization.
func ensureClusterLeaderTable(ctx context.Context, pool *pgxpool.Pool) error {
	_, err := pool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS cluster_leader (
			id BOOLEAN PRIMARY KEY DEFAULT true CHECK (id = true),
			instance_id TEXT NOT NULL,
			grpc_address TEXT NOT NULL,
			acquired_at TIMESTAMPTZ NOT NULL DEFAULT now(),
			heartbeat_at TIMESTAMPTZ NOT NULL DEFAULT now()
		)
	`)
	return err
}

// TestLeaderElection_SingleLeader verifies that only one instance becomes leader
// when multiple instances compete for leadership.
func TestLeaderElection_SingleLeader(t *testing.T) {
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

	// Create 3 leader election instances with short timeouts for testing
	config := &server.LeaderElectionConfig{
		HeartbeatInterval: 100 * time.Millisecond,
		LeaseTimeout:      500 * time.Millisecond,
		GRPCAddress:       ":50051",
	}

	le1 := server.NewLeaderElection(pg.Pool(), "instance-1", config)
	le2 := server.NewLeaderElection(pg.Pool(), "instance-2", config)
	le3 := server.NewLeaderElection(pg.Pool(), "instance-3", config)

	// Start all instances
	err = le1.Start(ctx)
	require.NoError(t, err)
	defer le1.Stop()

	err = le2.Start(ctx)
	require.NoError(t, err)
	defer le2.Stop()

	err = le3.Start(ctx)
	require.NoError(t, err)
	defer le3.Stop()

	// Wait for leader election to stabilize
	time.Sleep(300 * time.Millisecond)

	// Count how many are leader
	leaderCount := 0
	var leaderInstance string
	if le1.IsLeader() {
		leaderCount++
		leaderInstance = "instance-1"
	}
	if le2.IsLeader() {
		leaderCount++
		leaderInstance = "instance-2"
	}
	if le3.IsLeader() {
		leaderCount++
		leaderInstance = "instance-3"
	}

	// Verify exactly one leader
	require.Equal(t, 1, leaderCount, "expected exactly one leader, got %d", leaderCount)
	t.Logf("Leader is %s", leaderInstance)

	// Verify GetLeader returns the correct leader
	leader, err := le1.GetLeader(ctx)
	require.NoError(t, err)
	require.NotNil(t, leader)
	require.Equal(t, leaderInstance, leader.InstanceID)
}

// TestLeaderElection_Failover verifies that another instance becomes leader
// when the current leader releases leadership.
func TestLeaderElection_Failover(t *testing.T) {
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

	// Create 2 leader election instances with short timeouts
	config := &server.LeaderElectionConfig{
		HeartbeatInterval: 100 * time.Millisecond,
		LeaseTimeout:      500 * time.Millisecond,
		GRPCAddress:       ":50051",
	}

	le1 := server.NewLeaderElection(pg.Pool(), "instance-1", config)
	le2 := server.NewLeaderElection(pg.Pool(), "instance-2", config)

	// Track leadership changes
	var le1BecameLeader, le1LostLeadership, le2BecameLeader atomic.Bool
	le1.OnBecomeLeader(func() { le1BecameLeader.Store(true) })
	le1.OnLoseLeadership(func() { le1LostLeadership.Store(true) })
	le2.OnBecomeLeader(func() { le2BecameLeader.Store(true) })

	// Start instance 1 first
	err = le1.Start(ctx)
	require.NoError(t, err)

	// Wait for it to become leader
	time.Sleep(200 * time.Millisecond)
	require.True(t, le1.IsLeader(), "instance-1 should be leader")

	// Start instance 2
	err = le2.Start(ctx)
	require.NoError(t, err)
	defer le2.Stop()

	// Instance 2 should not be leader yet
	time.Sleep(200 * time.Millisecond)
	require.False(t, le2.IsLeader(), "instance-2 should not be leader yet")
	require.True(t, le1.IsLeader(), "instance-1 should still be leader")

	// Have instance 1 release leadership
	err = le1.Release(ctx)
	require.NoError(t, err)
	require.False(t, le1.IsLeader(), "instance-1 should no longer be leader after release")
	le1.Stop()

	// Wait for instance 2 to claim leadership
	time.Sleep(700 * time.Millisecond) // > LeaseTimeout

	require.True(t, le2.IsLeader(), "instance-2 should become leader after failover")

	// Verify callbacks were called
	require.True(t, le1BecameLeader.Load(), "instance-1 OnBecomeLeader should have been called")
	require.True(t, le1LostLeadership.Load(), "instance-1 OnLoseLeadership should have been called")
	require.True(t, le2BecameLeader.Load(), "instance-2 OnBecomeLeader should have been called")
}

// TestLeaderElection_LeaseTimeout verifies that leadership is transferred
// when the leader stops heartbeating (simulating a crash).
func TestLeaderElection_LeaseTimeout(t *testing.T) {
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

	// Create config with very short timeouts for testing
	config := &server.LeaderElectionConfig{
		HeartbeatInterval: 50 * time.Millisecond,
		LeaseTimeout:      200 * time.Millisecond,
		GRPCAddress:       ":50051",
	}

	// Instance 1 will claim leadership and then "crash" (stop without releasing)
	le1 := server.NewLeaderElection(pg.Pool(), "instance-1", config)

	// Instance 2 will take over after timeout
	le2 := server.NewLeaderElection(pg.Pool(), "instance-2", config)

	// Start instance 1 and wait for it to become leader
	err = le1.Start(ctx)
	require.NoError(t, err)

	time.Sleep(150 * time.Millisecond)
	require.True(t, le1.IsLeader(), "instance-1 should be leader")

	// Get the leader info before "crash"
	leaderBefore, err := le1.GetLeader(ctx)
	require.NoError(t, err)
	require.Equal(t, "instance-1", leaderBefore.InstanceID)

	// "Crash" instance 1 by canceling its context (stop heartbeating)
	// We do this by directly calling Stop without Release
	le1.Stop()

	// Start instance 2
	err = le2.Start(ctx)
	require.NoError(t, err)
	defer le2.Stop()

	// Wait for lease to timeout and instance 2 to claim
	time.Sleep(500 * time.Millisecond) // > LeaseTimeout + some buffer

	require.True(t, le2.IsLeader(), "instance-2 should become leader after timeout")

	// Verify the database shows instance 2 as leader
	leaderAfter, err := le2.GetLeader(ctx)
	require.NoError(t, err)
	require.Equal(t, "instance-2", leaderAfter.InstanceID)
}

// TestLeaderElection_ConcurrentClaim verifies that concurrent claims
// result in exactly one leader.
func TestLeaderElection_ConcurrentClaim(t *testing.T) {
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

	// Create a pool with enough connections for 5 concurrent instances.
	// Each instance holds 1 listener connection + needs connections for heartbeat/claim.
	// The default pool size (max(4, NumCPU)) is too small and causes deadlock.
	poolConfig, err := pgxpool.ParseConfig(pg.DSN())
	require.NoError(t, err)
	poolConfig.MaxConns = 20
	pool, err := pgxpool.NewWithConfig(ctx, poolConfig)
	require.NoError(t, err)
	defer pool.Close()

	config := &server.LeaderElectionConfig{
		HeartbeatInterval: 100 * time.Millisecond,
		LeaseTimeout:      500 * time.Millisecond,
		GRPCAddress:       ":50051",
	}

	// Create 5 instances
	instances := make([]*server.LeaderElection, 5)
	for i := 0; i < 5; i++ {
		instances[i] = server.NewLeaderElection(pool,
			"instance-"+string(rune('A'+i)), config)
	}

	// Start all instances concurrently
	var wg sync.WaitGroup
	var startErr atomic.Value
	for _, le := range instances {
		wg.Add(1)
		go func(le *server.LeaderElection) {
			defer wg.Done()
			if err := le.Start(ctx); err != nil {
				startErr.Store(err)
			}
		}(le)
	}
	wg.Wait()

	// Cleanup
	defer func() {
		for _, le := range instances {
			le.Stop()
		}
	}()

	if err := startErr.Load(); err != nil {
		t.Fatalf("failed to start instance: %v", err)
	}

	// Wait for election to stabilize
	time.Sleep(500 * time.Millisecond)

	// Count leaders
	leaderCount := 0
	var leaderID string
	for i, le := range instances {
		if le.IsLeader() {
			leaderCount++
			leaderID = "instance-" + string(rune('A'+i))
		}
	}

	require.Equal(t, 1, leaderCount, "expected exactly one leader among 5 concurrent instances")
	t.Logf("Leader among 5 concurrent instances: %s", leaderID)
}

// TestLeaderElection_OnLeaderChangeCallback verifies that OnLeaderChange callbacks
// are called when leadership changes.
func TestLeaderElection_OnLeaderChangeCallback(t *testing.T) {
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

	config := &server.LeaderElectionConfig{
		HeartbeatInterval: 100 * time.Millisecond,
		LeaseTimeout:      500 * time.Millisecond,
		GRPCAddress:       ":50051",
	}

	le1 := server.NewLeaderElection(pg.Pool(), "instance-1", config)
	le2 := server.NewLeaderElection(pg.Pool(), "instance-2", config)

	// Track leader changes received by instance 2
	var leaderChanges []*server.LeaderInfo
	var leaderChangesMu sync.Mutex
	le2.OnLeaderChange(func(leader *server.LeaderInfo) {
		leaderChangesMu.Lock()
		leaderChanges = append(leaderChanges, leader)
		leaderChangesMu.Unlock()
	})

	// Start instance 1 first
	err = le1.Start(ctx)
	require.NoError(t, err)

	time.Sleep(200 * time.Millisecond)

	// Start instance 2
	err = le2.Start(ctx)
	require.NoError(t, err)
	defer le2.Stop()

	time.Sleep(200 * time.Millisecond)

	// Have instance 1 release leadership (triggers NOTIFY)
	err = le1.Release(ctx)
	require.NoError(t, err)
	le1.Stop()

	// Wait for notification to propagate
	time.Sleep(300 * time.Millisecond)

	// Check that le2 received leader change notification
	leaderChangesMu.Lock()
	changeCount := len(leaderChanges)
	leaderChangesMu.Unlock()

	// We should have received at least one leader change notification
	require.GreaterOrEqual(t, changeCount, 1, "expected at least one leader change notification")
}

// TestLeaderElection_CompactionOnlyOnLeader verifies that compaction-related
// callbacks are only triggered for the leader instance.
func TestLeaderElection_CompactionOnlyOnLeader(t *testing.T) {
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

	config := &server.LeaderElectionConfig{
		HeartbeatInterval: 100 * time.Millisecond,
		LeaseTimeout:      500 * time.Millisecond,
		GRPCAddress:       ":50051",
	}

	// Create two leader election instances
	le1 := server.NewLeaderElection(pg.Pool(), "instance-1", config)
	le2 := server.NewLeaderElection(pg.Pool(), "instance-2", config)

	// Track leader/follower callbacks
	var le1BecameLeader atomic.Bool
	var le1LostLeader atomic.Bool
	var le2BecameLeader atomic.Bool
	var le2LostLeader atomic.Bool

	le1.OnBecomeLeader(func() {
		le1BecameLeader.Store(true)
		t.Log("le1 became leader")
	})
	le1.OnLoseLeadership(func() {
		le1LostLeader.Store(true)
		t.Log("le1 lost leadership")
	})
	le2.OnBecomeLeader(func() {
		le2BecameLeader.Store(true)
		t.Log("le2 became leader")
	})
	le2.OnLoseLeadership(func() {
		le2LostLeader.Store(true)
		t.Log("le2 lost leadership")
	})

	// Start le1 first - should become leader
	err = le1.Start(ctx)
	require.NoError(t, err)

	time.Sleep(200 * time.Millisecond)
	require.True(t, le1.IsLeader(), "le1 should be leader")
	require.True(t, le1BecameLeader.Load(), "le1 OnBecomeLeader should have been called")
	require.False(t, le1LostLeader.Load(), "le1 OnLoseLeadership should not have been called yet")

	// Start le2 - should not become leader
	err = le2.Start(ctx)
	require.NoError(t, err)
	defer le2.Stop()

	time.Sleep(200 * time.Millisecond)
	require.False(t, le2.IsLeader(), "le2 should not be leader")
	require.False(t, le2BecameLeader.Load(), "le2 OnBecomeLeader should not have been called")

	// Release le1's leadership - le2 should take over
	err = le1.Release(ctx)
	require.NoError(t, err)
	le1.Stop()

	// Wait for le2 to claim leadership
	time.Sleep(600 * time.Millisecond)

	require.True(t, le1LostLeader.Load(), "le1 OnLoseLeadership should have been called")
	require.True(t, le2.IsLeader(), "le2 should now be leader")
	require.True(t, le2BecameLeader.Load(), "le2 OnBecomeLeader should have been called")
}
