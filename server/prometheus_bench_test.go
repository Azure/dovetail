// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/Azure/dovetail/backend/postgres"
)

// Avoid charging the renderer for building requests or buffering responses.
type discardMetrics struct{ header http.Header }

func (d discardMetrics) Header() http.Header       { return d.header }
func (discardMetrics) Write(p []byte) (int, error) { return len(p), nil }
func (discardMetrics) WriteHeader(int)             {}

type bufferedMetrics struct {
	bytes.Buffer
	header http.Header
}

func (w *bufferedMetrics) Header() http.Header { return w.header }
func (*bufferedMetrics) WriteHeader(int)       {}

func BenchmarkPrometheus(b *testing.B) {
	s := &Server{adminCollector: &AdminCollector{}}
	at := time.Now()
	rpc := RPCSnapshot{}
	for method := range rpcMethodNames {
		rpc.Methods = append(rpc.Methods, MethodSnapshot{Method: method, Count: 1000, Histogram: []int64{1}, ErrorsByCode: map[string]int64{"Unavailable": 1}})
	}
	for _, c := range []struct {
		name     string
		snapshot any
	}{
		{categoryRPC, rpc}, {categoryWatch, WatchSnapshot{}}, {categoryPGOverview, postgres.PGOverview{}},
		{categoryRevision, RevisionSnapshot{rangePartitioned: true}}, {categoryCommandQ, CommandQueueSnapshot{}},
		{categoryPool, PoolSnapshot{}}, {categoryReadPipeline, ReadPipelineSnapshot{}}, {categoryProcess, ProcessSnapshot{}}, {categoryGRPCConn, GRPCConnSnapshot{}},
	} {
		p := &s.adminCollector.metrics
		p.publish(c.name, at, c.snapshot)
		b.Run("render/"+c.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				p.publish(c.name, at, c.snapshot)
			}
		})
	}
	r := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	b.Run("scrape", func(b *testing.B) {
		w := &discardMetrics{make(http.Header)}
		b.ReportAllocs()
		for b.Loop() {
			s.ServeMetrics(w, r)
		}
	})
	b.Run("scrapeWithCopy", func(b *testing.B) {
		w := &bufferedMetrics{header: make(http.Header)}
		s.ServeMetrics(w, r)
		b.SetBytes(int64(w.Len()))
		b.ReportAllocs()
		for b.Loop() {
			w.Reset()
			s.ServeMetrics(w, r)
		}
	})
	b.Run("parallel", func(b *testing.B) {
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			w := &discardMetrics{make(http.Header)}
			for pb.Next() {
				s.ServeMetrics(w, r)
			}
		})
	})
	b.Run("publishWhileScraping", func(b *testing.B) {
		// Stop the publisher and join it as soon as the scrape loop finishes.
		var wg sync.WaitGroup
		ctx, cancel := context.WithCancel(b.Context())
		wg.Go(func() {
			for ctx.Err() == nil {
				s.adminCollector.metrics.publish(categoryWatch, at, WatchSnapshot{})
			}
		})
		w := &discardMetrics{make(http.Header)}
		for b.Loop() {
			s.ServeMetrics(w, r)
		}
		cancel()
		wg.Wait()
	})
}
