// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package main

import (
	"context"
	"fmt"
	"math/rand/v2"
	"sync"
	"time"

	"golang.org/x/time/rate"

	clientv3 "go.etcd.io/etcd/client/v3"
)

// Reader performs range/list queries to simulate API server cache misses
// and initial LIST operations (thundering herd on startup).
type Reader struct {
	clients  []*clientv3.Client
	cfg      Config
	reporter *Reporter
}

// NewReader creates a Reader.
func NewReader(clients []*clientv3.Client, cfg Config, reporter *Reporter) *Reader {
	return &Reader{
		clients:  clients,
		cfg:      cfg,
		reporter: reporter,
	}
}

// Run performs continuous range queries at the configured QPS for the given duration.
// It simulates:
// - LIST with prefix (controller cache rebuild)
// - GET single key (cache miss)
// - COUNT queries (used by quota admission)
func (r *Reader) Run(ctx context.Context, keys []string, duration time.Duration) {
	if len(keys) == 0 {
		return
	}

	limiter := rate.NewLimiter(rate.Limit(r.cfg.RangeQPS), r.cfg.RangeQPS)
	var wg sync.WaitGroup
	sem := make(chan struct{}, r.cfg.ReaderConcurrency)

	deadline := time.After(duration)
	startTime := time.Now()
	logTicker := time.NewTicker(10 * time.Second)
	defer logTicker.Stop()

	queryPrefixes := []string{
		"/registry/pods/",
		"/registry/deployments/",
		"/registry/replicasets/",
		"/registry/events/",
		"/registry/services/",
	}

	i := 0
	for {
		select {
		case <-ctx.Done():
			wg.Wait()
			return
		case <-deadline:
			wg.Wait()
			fmt.Printf("    [reader] completed: %d range queries in %s\n", i, time.Since(startTime).Round(time.Second))
			return
		case <-logTicker.C:
			elapsed := time.Since(startTime)
			fmt.Printf("    [reader] %d range queries (%.0f ops/s, %s elapsed)\n", i, float64(i)/elapsed.Seconds(), elapsed.Round(time.Second))
			continue
		default:
		}

		if err := limiter.Wait(ctx); err != nil {
			break
		}

		sem <- struct{}{}
		wg.Add(1)

		go func(idx int) {
			defer wg.Done()
			defer func() { <-sem }()

			cli := r.clients[idx%len(r.clients)]

			// Alternate between different query types
			switch idx % 4 {
			case 0:
				// Prefix list (simulates controller LIST)
				prefix := queryPrefixes[idx%len(queryPrefixes)]
				ns := fmt.Sprintf("ns-%d", rand.IntN(r.cfg.Namespaces))
				fullPrefix := prefix + ns + "/"
				r.rangeWithPrefix(ctx, cli, fullPrefix)
			case 1:
				// Single key GET (simulates cache miss)
				key := keys[rand.IntN(len(keys))]
				r.getKey(ctx, cli, key)
			case 2:
				// Count-only query (simulates quota check)
				prefix := queryPrefixes[idx%len(queryPrefixes)]
				r.countWithPrefix(ctx, cli, prefix)
			case 3:
				// Wide prefix list (simulates full resource type list)
				prefix := queryPrefixes[idx%len(queryPrefixes)]
				r.rangeWithPrefix(ctx, cli, prefix)
			}
		}(i)
		i++
	}

	wg.Wait()
}

func (r *Reader) rangeWithPrefix(ctx context.Context, cli *clientv3.Client, prefix string) {
	start := time.Now()
	_, err := cli.Get(ctx, prefix,
		clientv3.WithPrefix(),
		clientv3.WithLimit(500), // Simulate paginated list
	)
	elapsed := time.Since(start)
	if err != nil {
		r.reporter.RecordError(OpRange)
		return
	}
	r.reporter.Record(OpRange, elapsed)
}

func (r *Reader) getKey(ctx context.Context, cli *clientv3.Client, key string) {
	start := time.Now()
	_, err := cli.Get(ctx, key)
	elapsed := time.Since(start)
	if err != nil {
		r.reporter.RecordError(OpRange)
		return
	}
	r.reporter.Record(OpRange, elapsed)
}

func (r *Reader) countWithPrefix(ctx context.Context, cli *clientv3.Client, prefix string) {
	start := time.Now()
	_, err := cli.Get(ctx, prefix,
		clientv3.WithPrefix(),
		clientv3.WithCountOnly(),
	)
	elapsed := time.Since(start)
	if err != nil {
		r.reporter.RecordError(OpRange)
		return
	}
	r.reporter.Record(OpRange, elapsed)
}
