// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/Azure/dovetail/server"
)

func TestPrometheusAdminSnapshots(t *testing.T) {
	if testing.Short() || os.Getenv("ETCD") == "1" || os.Getenv("BACKEND") == "etcd" || isMultiInstance() {
		t.Skip("requires a single Dovetail instance with PostgreSQL")
	}
	cli, s := mustSetupPostgresWithServer(t, func(o *server.Options) {
		o.AdminEnabled = true
		o.AdminMetricsDir = t.TempDir()
		o.PGHealthEnabled = true
	})
	require.NotNil(t, s.GetAdminStore())
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	const key = "/private-watch-key"
	watches := cli.Watch(ctx, key, clientv3.WithCreatedNotify())
	waitForWatchCreated(t, watches, watchTimeout())
	lease, err := cli.Grant(ctx, 60)
	require.NoError(t, err)
	_, err = cli.Put(ctx, key, "value", clientv3.WithLease(lease.ID))
	require.NoError(t, err)
	_, err = cli.Txn(ctx).Then(clientv3.OpGet(key)).Commit()
	require.NoError(t, err)

	var text string
	require.Eventually(t, func() bool {
		w := httptest.NewRecorder()
		s.ServeMetrics(w, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		text = w.Body.String()
		return strings.Contains(text, `dovetail_rpc_requests_total{method="Txn"} 1`+"\n") &&
			strings.Contains(text, "dovetail_watch_active_watchers 1\n") &&
			strings.Contains(text, "dovetail_postgres_connections ")
	}, 15*time.Second, 100*time.Millisecond)
	require.NotContains(t, text, key)
	require.Contains(t, text, `dovetail_rpc_requests_total{method="LeaseGrant"} 1`+"\n")
	require.Contains(t, text, `dovetail_rpc_requests_total{method="Put"} 1`+"\n")
	require.Contains(t, text, `dovetail_pool_connections{pool="read",state="idle"}`)
	// Publication and persistence are separate writes. Check the stable watch
	// count rather than comparing two potentially different sample times.
	require.Eventually(t, func() bool {
		raw, err := s.GetAdminStore().ReadLatest("watch")
		var sample server.WatchSnapshot
		return err == nil && json.Unmarshal(raw, &sample) == nil && sample.ActiveWatchers == 1
	}, time.Second, 10*time.Millisecond)
}
