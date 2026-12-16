// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/Azure/dovetail/backend/postgres"
)

func scrapeMetrics(s *Server) string {
	w := httptest.NewRecorder()
	s.ServeMetrics(w, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	return w.Body.String()
}

func TestPrometheusHTTP(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		method    string
		collector *AdminCollector
		want      int
	}{
		{http.MethodGet, nil, http.StatusServiceUnavailable},
		{http.MethodPost, &AdminCollector{}, http.StatusMethodNotAllowed},
		{http.MethodGet, &AdminCollector{}, http.StatusOK},
	} {
		t.Run(fmt.Sprintf("%s/%d", tt.method, tt.want), func(t *testing.T) {
			t.Parallel()
			w := httptest.NewRecorder()
			s := &Server{adminCollector: tt.collector}
			s.ServeMetrics(w, httptest.NewRequest(tt.method, "/metrics", nil))
			require.Equal(t, tt.want, w.Code)
			switch tt.want {
			case http.StatusMethodNotAllowed:
				assert.Equal(t, "GET", w.Header().Get("Allow"))
			case http.StatusOK:
				assert.Equal(t, "text/plain; version=0.0.4; charset=utf-8", w.Header().Get("Content-Type"))
				assert.Equal(t, string(timestampHeader), w.Body.String())
			}
		})
	}
}

func TestPrometheusExistingSnapshots(t *testing.T) {
	t.Parallel()
	store := openTestAdminStore(t)
	s := &Server{store: &Store{}, grpcConnStats: &grpcConnStats{}}
	r := NewMetricsRecorder()
	c := NewAdminCollector(store, s, r)
	s.adminCollector = c
	const method = "/etcdserverpb.KV/Range"
	r.Seed([]MethodSnapshot{{Method: method, Count: 9, ErrorCount: 2}})
	r.Record(method, 25*time.Millisecond, status.Error(codes.NotFound, "private message"))
	r.Record("/unknown/secret", time.Second, nil)
	c.collectMetrics(t.Context())
	pg := &PGHealthCollector{store: store, metrics: &c.metrics}
	pg.writeJSON(categoryPGOverview, timestamped{Timestamp: time.UnixMilli(123456), Snapshot: postgres.PGOverview{TotalConnections: 42}})
	data, err := store.ReadLatest(categoryRPC)
	require.NoError(t, err)
	var snap RPCSnapshot
	require.NoError(t, json.Unmarshal(data, &snap))
	require.Equal(t, int64(10), snap.Methods[0].Count)
	first := scrapeMetrics(s)
	for _, line := range []string{
		`dovetail_metrics_snapshot_timestamp_seconds{category="pg_overview"} 123.456`,
		`dovetail_postgres_connections 42`,
		`dovetail_rpc_requests_total{method="Range"} 10`,
		`dovetail_rpc_errors_total{method="Range"} 3`,
		`dovetail_rpc_errors_by_code_total{method="Range",code="NotFound"} 1`,
		`# TYPE dovetail_rpc_duration_seconds gauge`,
		`dovetail_rpc_duration_seconds{method="Range",quantile="0.99"} 0.025`,
		`dovetail_rpc_duration_avg_seconds{method="Range"} 0.025`,
		`dovetail_watch_active_watchers 0`,
		`dovetail_grpc_active_connections 0`,
	} {
		assert.Contains(t, first, "\n"+line+"\n")
	}
	assert.Contains(t, first, "dovetail_process_goroutines ")
	for _, text := range []string{"private", "secret", "_bucket{", `category="pool"`, "dovetail_postgres_host_"} {
		assert.NotContains(t, first, text)
	}
	// Recording an RPC between scrapes must not change cached output or cause
	// the scrape to consume the next window of samples.
	r.Record(method, time.Second, nil)
	require.Equal(t, first, scrapeMetrics(s))
	c.collectRPCMetrics()
	second := scrapeMetrics(s)
	assert.Contains(t, second, `dovetail_rpc_duration_avg_seconds{method="Range"} 1`+"\n")
	c.collectRPCMetrics()
	idle := scrapeMetrics(s)
	assert.NotContains(t, idle, `dovetail_rpc_duration_seconds{`)
	assert.Contains(t, idle, `dovetail_rpc_requests_total{method="Range"} 11`)
	// Scrapes do not need a live server, database, or admin store.
	c.store = nil
	c.recorder = nil
	c.server = nil
	require.Equal(t, idle, scrapeMetrics(s))
}

func TestPrometheusCategoryReplacement(t *testing.T) {
	t.Parallel()
	s := &Server{adminCollector: &AdminCollector{}}
	p := &s.adminCollector.metrics
	at := time.Unix(500, 0)
	p.publish(categoryWatch, at, WatchSnapshot{EventsDelivered: 31, Watchers: []WatcherHealthSnap{{Key: "/private"}}, StreamFailureSendError: 9})
	p.publish(categoryPool, at, PoolSnapshot{Read: PoolStatEntry{AcquiredConns: 2, AcquireDuration: 1500 * time.Millisecond}})
	p.publish(categoryKeySpace, at, KeySpaceSnapshot{TotalKeys: 21, ResourceTypes: []ResourceTypeInfo{{ResourceType: "private"}}})
	p.publish(categoryPGHost, at, postgres.PGHost{Available: true})
	first := scrapeMetrics(s)
	assert.NotContains(t, first, "private")
	assert.NotContains(t, first, `pool="lease"`)
	assert.Contains(t, first, `dovetail_pool_connections{pool="read",state="acquired"} 2`)
	assert.Contains(t, first, `dovetail_pool_acquire_seconds_total{pool="read"} 1.5`)
	assert.Contains(t, first, `dovetail_watch_stream_failures_total{reason="send_error"} 9`)
	assert.Contains(t, first, "# TYPE dovetail_watch_events_delivered gauge\ndovetail_watch_events_delivered 31\n")
	assert.Contains(t, first, `category="pg_host"`)
	p.publish(categoryPGHost, at, postgres.PGHost{})
	p.publish(categoryWatch, at.Add(time.Second), WatchSnapshot{EventsDelivered: 1})
	second := scrapeMetrics(s)
	assert.NotContains(t, second, `category="pg_host"`)
	assert.Contains(t, second, "dovetail_watch_events_delivered 1\n")
	assert.Contains(t, second, `dovetail_metrics_snapshot_timestamp_seconds{category="watch"} 501`)
	assert.Contains(t, second, `dovetail_metrics_snapshot_timestamp_seconds{category="pool"} 500`)
	assert.Equal(t, 1, strings.Count(second, "# TYPE dovetail_metrics_snapshot_timestamp_seconds "))
}

func TestPrometheusEncoding(t *testing.T) {
	t.Parallel()
	var w metricWriter
	w.family("test", "Example.", "gauge")
	w.sample(2, "label", "a\"b\\c\nλ")
	for _, v := range []float64{math.NaN(), math.Inf(-1), math.Inf(1)} {
		w.sample(v)
	}
	require.Equal(t, "# HELP dovetail_test Example.\n# TYPE dovetail_test gauge\n"+`dovetail_test{label="a\"b\\c\nλ"} 2`+"\n", string(w.buf))
}

func TestPrometheusConcurrentScrapes(t *testing.T) {
	t.Parallel()
	s := &Server{adminCollector: &AdminCollector{}}
	publish := func(i int) {
		s.adminCollector.metrics.publish(categoryWatch, time.Unix(int64(i), 0), WatchSnapshot{ActiveWatchers: i})
	}
	publish(1)
	var wg sync.WaitGroup
	// Each worker performs a fixed number of operations and joins before return.
	wg.Go(func() {
		for i := 2; i <= 200; i++ {
			publish(i)
		}
	})
	for range 4 {
		wg.Go(func() {
			for range 100 {
				text := scrapeMetrics(s)
				_, rest, ok := strings.Cut(text, `dovetail_metrics_snapshot_timestamp_seconds{category="watch"} `)
				if !assert.True(t, ok) {
					return
				}
				ts, _, _ := strings.Cut(rest, "\n")
				if !assert.Contains(t, text, "dovetail_watch_active_watchers "+ts+"\n") {
					return
				}
			}
		})
	}
	wg.Wait()
}
