// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"math"
	"net/http"
	"slices"
	"strconv"
	"sync/atomic"
	"time"
	"unicode/utf8"
)

// Fixed slots keep the output order stable. The two existing collectors
// publish independently; scrapes never touch the recorder, Pebble or PostgreSQL.
var metricCategories = [...]string{
	categoryRPC, categoryCommandQ, categoryPool, categoryWatch, categoryRevision,
	categoryReadPipeline, categoryProcess, categoryGRPCConn, categoryKeySpace,
	categoryPGOverview, categoryPGLocks, categoryPGSizes, categoryPGVacuum,
	categoryPGIndexes, categoryPGSlowQueries, categoryPGBGWriterWAL,
	categoryPGReplication, categoryPGIO, categoryPGHost, categoryPGBloat, categoryPGFeatures,
}

type prometheusSnapshots struct {
	slots [len(metricCategories)]atomic.Pointer[metricSnapshot]
}

// Published slices are immutable, including while an old scrape is writing.
type metricSnapshot struct {
	text      []byte
	timestamp []byte
}

const timestampMetric = "metrics_snapshot_timestamp_seconds"

var timestampHeader = []byte("# HELP dovetail_metrics_snapshot_timestamp_seconds Unix time of the latest snapshot by category.\n" +
	"# TYPE dovetail_metrics_snapshot_timestamp_seconds gauge\n")

func (p *prometheusSnapshots) publish(category string, at time.Time, snapshot any) {
	if p == nil {
		return
	}
	i := slices.Index(metricCategories[:], category)
	if i < 0 {
		return
	}
	w := metricWriter{name: timestampMetric}
	if prev := p.slots[i].Load(); prev != nil {
		w.buf = make([]byte, 0, len(prev.text)+128)
	}
	w.sample(float64(at.UnixMilli())/1000, "category", category)
	boundary := len(w.buf)
	switch s := snapshot.(type) {
	case RPCSnapshot:
		renderRPC(&w, s)
	case CommandQueueSnapshot:
		renderCommandQueue(&w, s)
	case PoolSnapshot:
		renderPools(&w, s)
	case WatchSnapshot:
		renderWatch(&w, s)
	case RevisionSnapshot:
		renderRevision(&w, s)
	case ReadPipelineSnapshot:
		renderReadPipeline(&w, s)
	case ProcessSnapshot:
		renderProcess(&w, s)
	case GRPCConnSnapshot:
		renderGRPC(&w, s)
	case KeySpaceSnapshot:
		w.gauge("keyspace_active_keys", "Live keys in the latest keyspace scan.", float64(s.TotalKeys))
		if s.eventsAvailable {
			w.gauge("keyspace_estimated_events", "Estimated rows in the event log.", float64(s.estimatedEvents))
		}
	default:
		renderPostgres(&w, snapshot)
	}
	if len(w.buf) == boundary {
		// A previously available optional source may have disappeared.
		p.slots[i].Store(nil)
		return
	}
	p.slots[i].Store(&metricSnapshot{text: w.buf[boundary:], timestamp: w.buf[:boundary]})
}

// ServeMetrics serves Prometheus text on the admin listener only.
func (s *Server) ServeMetrics(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if s.adminCollector == nil {
		http.Error(w, "admin metrics unavailable", http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	// Load each pointer once so the timestamp and samples agree even if a
	// collector replaces its slot mid-response. Keep each family contiguous.
	var snapshots [len(metricCategories)]*metricSnapshot
	if _, err := w.Write(timestampHeader); err != nil {
		return
	}
	for i := range snapshots {
		snap := s.adminCollector.metrics.slots[i].Load()
		if snap != nil {
			snapshots[i] = snap
			if _, err := w.Write(snap.timestamp); err != nil {
				return
			}
		}
	}
	for _, snap := range snapshots {
		if snap != nil {
			if _, err := w.Write(snap.text); err != nil {
				return
			}
		}
	}
}

// metricWriter encodes a single category, never a live request. Names, help
// strings and label names are constants; only label values need escaping.
type metricWriter struct {
	buf  []byte
	name string
}

func (w *metricWriter) family(name, help, kind string) {
	w.name = name
	w.buf = append(w.buf, "# HELP dovetail_"...)
	w.buf = append(w.buf, name...)
	w.buf = append(w.buf, ' ')
	w.buf = append(w.buf, help...)
	w.buf = append(w.buf, "\n# TYPE dovetail_"...)
	w.buf = append(w.buf, name...)
	w.buf = append(w.buf, ' ')
	w.buf = append(w.buf, kind...)
	w.buf = append(w.buf, '\n')
}

func (w *metricWriter) sample(value float64, labels ...string) {
	if math.IsNaN(value) || math.IsInf(value, 0) {
		return
	}
	w.buf = append(w.buf, "dovetail_"...)
	w.buf = append(w.buf, w.name...)
	for i := 0; i < len(labels); i += 2 {
		if i == 0 {
			w.buf = append(w.buf, '{')
		} else {
			w.buf = append(w.buf, ',')
		}
		w.buf = append(w.buf, labels[i]...)
		w.buf = append(w.buf, '=', '"')
		for _, r := range labels[i+1] {
			switch r {
			case '\\', '"':
				w.buf = append(w.buf, '\\', byte(r))
			case '\n':
				w.buf = append(w.buf, '\\', 'n')
			default:
				w.buf = utf8.AppendRune(w.buf, r)
			}
		}
		w.buf = append(w.buf, '"')
	}
	if len(labels) > 0 {
		w.buf = append(w.buf, '}')
	}
	w.buf = append(w.buf, ' ')
	w.buf = strconv.AppendFloat(w.buf, value, 'f', -1, 64)
	w.buf = append(w.buf, '\n')
}

func (w *metricWriter) gauge(name, help string, value float64) {
	w.family(name, help, "gauge")
	w.sample(value)
}

func (w *metricWriter) counter(name, help string, value float64) {
	w.family(name, help, "counter")
	w.sample(value)
}

func boolFloat(b bool) float64 {
	if b {
		return 1
	}
	return 0
}
