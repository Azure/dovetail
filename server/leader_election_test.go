// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"testing"
	"time"
)

// Tests for leader_election.go - pure logic portions only (no DB dependencies)

func TestLeaderElectionConfig_Defaults(t *testing.T) {
	t.Parallel()

	config := NewLeaderElectionConfig()

	if config.HeartbeatInterval != DefaultLeaderHeartbeatInterval {
		t.Errorf("HeartbeatInterval = %v, want %v", config.HeartbeatInterval, DefaultLeaderHeartbeatInterval)
	}

	if config.LeaseTimeout != DefaultLeaderLeaseTimeout {
		t.Errorf("LeaseTimeout = %v, want %v", config.LeaseTimeout, DefaultLeaderLeaseTimeout)
	}

	if config.GRPCAddress != "127.0.0.1:50051" {
		t.Errorf("GRPCAddress = %q, want %q", config.GRPCAddress, "127.0.0.1:50051")
	}
}

func TestLeaderElectionConfig_FieldOverrides(t *testing.T) {
	t.Parallel()

	// Configuration is now handled via CLI flags and the standard flag binding
	// system, not direct env var reads. Verify that fields can be set directly.
	t.Run("heartbeat interval override", func(t *testing.T) {
		t.Parallel()
		config := NewLeaderElectionConfig()
		config.HeartbeatInterval = 500 * time.Millisecond
		if config.HeartbeatInterval != 500*time.Millisecond {
			t.Errorf("HeartbeatInterval = %v, want 500ms", config.HeartbeatInterval)
		}
	})

	t.Run("lease timeout override", func(t *testing.T) {
		t.Parallel()
		config := NewLeaderElectionConfig()
		config.LeaseTimeout = 10 * time.Second
		if config.LeaseTimeout != 10*time.Second {
			t.Errorf("LeaseTimeout = %v, want 10s", config.LeaseTimeout)
		}
	})

	t.Run("grpc address override", func(t *testing.T) {
		t.Parallel()
		config := NewLeaderElectionConfig()
		config.GRPCAddress = ":9999"
		if config.GRPCAddress != ":9999" {
			t.Errorf("GRPCAddress = %q, want %q", config.GRPCAddress, ":9999")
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

		le := NewLeaderElection(nil, "test-instance", nil)

		if le.config == nil {
			t.Fatal("config is nil, want default config")
		}
		if le.config.HeartbeatInterval != DefaultLeaderHeartbeatInterval {
			t.Errorf("HeartbeatInterval = %v, want default %v", le.config.HeartbeatInterval, DefaultLeaderHeartbeatInterval)
		}
	})
}
