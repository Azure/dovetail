package server

import (
	"os"
	"testing"
	"time"
)

// Tests for leader_election.go - pure logic portions only (no DB dependencies)

func TestLeaderElectionConfig_Defaults(t *testing.T) {
	t.Parallel()

	// Clear any env vars that might be set
	os.Unsetenv("DOVETAIL_LEADER_HEARTBEAT_INTERVAL")
	os.Unsetenv("DOVETAIL_LEADER_LEASE_TIMEOUT")
	os.Unsetenv("DOVETAIL_GRPC_ADDRESS")

	config := NewLeaderElectionConfig()

	if config.HeartbeatInterval != DefaultLeaderHeartbeatInterval {
		t.Errorf("HeartbeatInterval = %v, want %v", config.HeartbeatInterval, DefaultLeaderHeartbeatInterval)
	}

	if config.LeaseTimeout != DefaultLeaderLeaseTimeout {
		t.Errorf("LeaseTimeout = %v, want %v", config.LeaseTimeout, DefaultLeaderLeaseTimeout)
	}

	if config.GRPCAddress != ":50051" {
		t.Errorf("GRPCAddress = %q, want %q", config.GRPCAddress, ":50051")
	}
}

func TestLeaderElectionConfig_EnvOverrides(t *testing.T) {
	// Save and restore original env vars
	origHeartbeat := os.Getenv("DOVETAIL_LEADER_HEARTBEAT_INTERVAL")
	origTimeout := os.Getenv("DOVETAIL_LEADER_LEASE_TIMEOUT")
	origGRPC := os.Getenv("DOVETAIL_GRPC_ADDRESS")
	defer func() {
		if origHeartbeat != "" {
			os.Setenv("DOVETAIL_LEADER_HEARTBEAT_INTERVAL", origHeartbeat)
		} else {
			os.Unsetenv("DOVETAIL_LEADER_HEARTBEAT_INTERVAL")
		}
		if origTimeout != "" {
			os.Setenv("DOVETAIL_LEADER_LEASE_TIMEOUT", origTimeout)
		} else {
			os.Unsetenv("DOVETAIL_LEADER_LEASE_TIMEOUT")
		}
		if origGRPC != "" {
			os.Setenv("DOVETAIL_GRPC_ADDRESS", origGRPC)
		} else {
			os.Unsetenv("DOVETAIL_GRPC_ADDRESS")
		}
	}()

	t.Run("heartbeat interval from env", func(t *testing.T) {
		os.Setenv("DOVETAIL_LEADER_HEARTBEAT_INTERVAL", "500ms")
		os.Unsetenv("DOVETAIL_LEADER_LEASE_TIMEOUT")
		os.Unsetenv("DOVETAIL_GRPC_ADDRESS")

		config := NewLeaderElectionConfig()
		if config.HeartbeatInterval != 500*time.Millisecond {
			t.Errorf("HeartbeatInterval = %v, want 500ms", config.HeartbeatInterval)
		}
	})

	t.Run("lease timeout from env", func(t *testing.T) {
		os.Unsetenv("DOVETAIL_LEADER_HEARTBEAT_INTERVAL")
		os.Setenv("DOVETAIL_LEADER_LEASE_TIMEOUT", "10s")
		os.Unsetenv("DOVETAIL_GRPC_ADDRESS")

		config := NewLeaderElectionConfig()
		if config.LeaseTimeout != 10*time.Second {
			t.Errorf("LeaseTimeout = %v, want 10s", config.LeaseTimeout)
		}
	})

	t.Run("grpc address from env", func(t *testing.T) {
		os.Unsetenv("DOVETAIL_LEADER_HEARTBEAT_INTERVAL")
		os.Unsetenv("DOVETAIL_LEADER_LEASE_TIMEOUT")
		os.Setenv("DOVETAIL_GRPC_ADDRESS", ":9999")

		config := NewLeaderElectionConfig()
		if config.GRPCAddress != ":9999" {
			t.Errorf("GRPCAddress = %q, want %q", config.GRPCAddress, ":9999")
		}
	})

	t.Run("invalid duration uses default", func(t *testing.T) {
		os.Setenv("DOVETAIL_LEADER_HEARTBEAT_INTERVAL", "not-a-duration")
		os.Unsetenv("DOVETAIL_LEADER_LEASE_TIMEOUT")
		os.Unsetenv("DOVETAIL_GRPC_ADDRESS")

		config := NewLeaderElectionConfig()
		if config.HeartbeatInterval != DefaultLeaderHeartbeatInterval {
			t.Errorf("HeartbeatInterval = %v, want default %v", config.HeartbeatInterval, DefaultLeaderHeartbeatInterval)
		}
	})
}

func TestLeaderElection_IsLeader(t *testing.T) {
	t.Parallel()

	t.Run("returns false initially", func(t *testing.T) {
		t.Parallel()
		le := &LeaderElection{}
		if le.IsLeader() {
			t.Error("IsLeader() = true, want false")
		}
	})

	t.Run("returns true after atomic set", func(t *testing.T) {
		t.Parallel()
		le := &LeaderElection{}
		le.isLeader.Store(true)
		if !le.IsLeader() {
			t.Error("IsLeader() = false, want true")
		}
	})

	t.Run("returns false after atomic clear", func(t *testing.T) {
		t.Parallel()
		le := &LeaderElection{}
		le.isLeader.Store(true)
		le.isLeader.Store(false)
		if le.IsLeader() {
			t.Error("IsLeader() = true, want false")
		}
	})
}

func TestLeaderElection_Callbacks(t *testing.T) {
	t.Parallel()

	t.Run("OnBecomeLeader callbacks are called", func(t *testing.T) {
		t.Parallel()
		le := &LeaderElection{}

		called := false
		le.OnBecomeLeader(func() {
			called = true
		})

		le.notifyBecomeLeader()

		if !called {
			t.Error("OnBecomeLeader callback was not called")
		}
	})

	t.Run("OnLoseLeadership callbacks are called", func(t *testing.T) {
		t.Parallel()
		le := &LeaderElection{}

		called := false
		le.OnLoseLeadership(func() {
			called = true
		})

		le.notifyLoseLeadership()

		if !called {
			t.Error("OnLoseLeadership callback was not called")
		}
	})

	t.Run("OnLeaderChange callbacks are called with leader info", func(t *testing.T) {
		t.Parallel()
		le := &LeaderElection{}

		var receivedLeader *LeaderInfo
		le.OnLeaderChange(func(leader *LeaderInfo) {
			receivedLeader = leader
		})

		testLeader := &LeaderInfo{
			InstanceID:  "test-instance",
			GRPCAddress: ":50051",
		}
		le.notifyLeaderChange(testLeader)

		if receivedLeader == nil {
			t.Fatal("OnLeaderChange callback was not called")
		}
		if receivedLeader.InstanceID != "test-instance" {
			t.Errorf("InstanceID = %q, want %q", receivedLeader.InstanceID, "test-instance")
		}
	})

	t.Run("multiple callbacks are all called", func(t *testing.T) {
		t.Parallel()
		le := &LeaderElection{}

		callCount := 0
		le.OnBecomeLeader(func() { callCount++ })
		le.OnBecomeLeader(func() { callCount++ })
		le.OnBecomeLeader(func() { callCount++ })

		le.notifyBecomeLeader()

		if callCount != 3 {
			t.Errorf("callCount = %d, want 3", callCount)
		}
	})
}

func TestLeaderInfo(t *testing.T) {
	t.Parallel()

	t.Run("fields accessible", func(t *testing.T) {
		t.Parallel()
		now := time.Now()
		info := LeaderInfo{
			InstanceID:  "instance-123",
			GRPCAddress: "localhost:50051",
			AcquiredAt:  now,
			HeartbeatAt: now.Add(time.Second),
		}

		if info.InstanceID != "instance-123" {
			t.Errorf("InstanceID = %q, want %q", info.InstanceID, "instance-123")
		}
		if info.GRPCAddress != "localhost:50051" {
			t.Errorf("GRPCAddress = %q, want %q", info.GRPCAddress, "localhost:50051")
		}
		if !info.AcquiredAt.Equal(now) {
			t.Errorf("AcquiredAt = %v, want %v", info.AcquiredAt, now)
		}
		if !info.HeartbeatAt.Equal(now.Add(time.Second)) {
			t.Errorf("HeartbeatAt = %v, want %v", info.HeartbeatAt, now.Add(time.Second))
		}
	})
}

func TestNewLeaderElection(t *testing.T) {
	t.Parallel()

	t.Run("creates instance with provided values", func(t *testing.T) {
		t.Parallel()
		config := &LeaderElectionConfig{
			HeartbeatInterval: 2 * time.Second,
			LeaseTimeout:      10 * time.Second,
			GRPCAddress:       ":9999",
		}

		le := NewLeaderElection(nil, "test-instance", config)

		if le.instanceID != "test-instance" {
			t.Errorf("instanceID = %q, want %q", le.instanceID, "test-instance")
		}
		if le.config.HeartbeatInterval != 2*time.Second {
			t.Errorf("HeartbeatInterval = %v, want 2s", le.config.HeartbeatInterval)
		}
		if le.config.LeaseTimeout != 10*time.Second {
			t.Errorf("LeaseTimeout = %v, want 10s", le.config.LeaseTimeout)
		}
		if le.config.GRPCAddress != ":9999" {
			t.Errorf("GRPCAddress = %q, want %q", le.config.GRPCAddress, ":9999")
		}
	})

	t.Run("uses default config when nil", func(t *testing.T) {
		t.Parallel()
		// Clear env vars to ensure defaults
		os.Unsetenv("DOVETAIL_LEADER_HEARTBEAT_INTERVAL")
		os.Unsetenv("DOVETAIL_LEADER_LEASE_TIMEOUT")
		os.Unsetenv("DOVETAIL_GRPC_ADDRESS")

		le := NewLeaderElection(nil, "test-instance", nil)

		if le.config == nil {
			t.Fatal("config is nil, want default config")
		}
		if le.config.HeartbeatInterval != DefaultLeaderHeartbeatInterval {
			t.Errorf("HeartbeatInterval = %v, want default %v", le.config.HeartbeatInterval, DefaultLeaderHeartbeatInterval)
		}
	})
}
