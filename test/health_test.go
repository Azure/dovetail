// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package test

import (
	"context"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestHealthLeaderFailover(t *testing.T) {
	if testing.Short() || os.Getenv("DOVETAIL_INSTANCES") != "2" || testMTLSEnabled() || os.Getenv("ETCD") == "1" || os.Getenv("BACKEND") == "etcd" {
		t.Skip("requires two plaintext Dovetail instances with PostgreSQL")
	}
	_, servers := mustSetupMultiPostgresWithServers(t)
	leader, follower := findLeaderFollower(t, servers)
	client := &http.Client{Timeout: time.Second}
	defer client.CloseIdleConnections()
	probe := func(i int, path string) int {
		t.Helper()
		resp, err := client.Get("http://" + servers[i].ListenAddress() + path)
		require.NoError(t, err)
		defer resp.Body.Close()
		return resp.StatusCode
	}
	check := func(active, passive int) {
		t.Helper()
		for _, path := range []string{"/readyz", "/health/leader"} {
			require.Equal(t, http.StatusOK, probe(active, path))
			require.Equal(t, http.StatusServiceUnavailable, probe(passive, path))
		}
		require.Equal(t, http.StatusOK, probe(passive, "/livez"))
	}
	check(leader, follower)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	require.NoError(t, servers[leader].ReleaseLeadership(ctx))
	require.Equal(t, http.StatusServiceUnavailable, probe(leader, "/readyz"))
	require.Eventually(t, servers[follower].IsLeader, 20*time.Second, 100*time.Millisecond)
	check(follower, leader)
}
