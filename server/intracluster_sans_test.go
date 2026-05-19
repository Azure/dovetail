// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"net"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBuildIntraClusterSANs(t *testing.T) {
	t.Parallel()

	containsDNS := func(sans intraClusterSANs, dns string) bool {
		for _, d := range sans.DNSNames {
			if d == dns {
				return true
			}
		}
		return false
	}
	containsIP := func(sans intraClusterSANs, want string) bool {
		target := net.ParseIP(want)
		for _, ip := range sans.IPs {
			if ip.Equal(target) {
				return true
			}
		}
		return false
	}

	t.Run("nil config", func(t *testing.T) {
		t.Parallel()
		sans, err := buildIntraClusterSANs(nil)
		require.NoError(t, err)
		assert.True(t, containsDNS(sans, "localhost"))
		assert.True(t, containsIP(sans, "127.0.0.1"))
	})

	t.Run("empty address", func(t *testing.T) {
		t.Parallel()
		sans, err := buildIntraClusterSANs(&LeaderElectionConfig{GRPCAddress: ""})
		require.NoError(t, err)
		assert.True(t, containsDNS(sans, "localhost"))
	})

	t.Run("loopback host:port", func(t *testing.T) {
		t.Parallel()
		sans, err := buildIntraClusterSANs(&LeaderElectionConfig{GRPCAddress: "127.0.0.1:50051"})
		require.NoError(t, err)
		assert.True(t, containsIP(sans, "127.0.0.1"))
		// No duplicate DNS addition for loopback
		assert.NotContains(t, sans.DNSNames, "127.0.0.1")
	})

	t.Run("dns hostname adds DNS SAN", func(t *testing.T) {
		t.Parallel()
		sans, err := buildIntraClusterSANs(&LeaderElectionConfig{GRPCAddress: "dovetail-1:50051"})
		require.NoError(t, err)
		assert.True(t, containsDNS(sans, "dovetail-1"))
	})

	t.Run("ipv4 host adds IP SAN", func(t *testing.T) {
		t.Parallel()
		sans, err := buildIntraClusterSANs(&LeaderElectionConfig{GRPCAddress: "10.0.0.5:50051"})
		require.NoError(t, err)
		assert.True(t, containsIP(sans, "10.0.0.5"))
	})

	t.Run("bare host without port", func(t *testing.T) {
		t.Parallel()
		sans, err := buildIntraClusterSANs(&LeaderElectionConfig{GRPCAddress: "dovetail-leader"})
		require.NoError(t, err)
		assert.True(t, containsDNS(sans, "dovetail-leader"))
	})
}
