// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package main

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"golang.org/x/time/rate"
)

// DeleteBench runs a focused delete benchmark: populate keys, optionally establish
// watches, then delete all keys and report throughput/latency metrics.
type DeleteBench struct {
	clients      []*clientv3.Client
	watchClients []*clientv3.Client
	cfg          Config
	reporter     *Reporter
}

// NewDeleteBench creates a DeleteBench.
func NewDeleteBench(clients []*clientv3.Client, watchClients []*clientv3.Client, cfg Config, reporter *Reporter) *DeleteBench {
	return &DeleteBench{
		clients:      clients,
		watchClients: watchClients,
		cfg:          cfg,
		reporter:     reporter,
	}
}

// Run executes the delete benchmark.
func (d *DeleteBench) Run(ctx context.Context) error {
	if err := validateWatchConfig(d.cfg); err != nil {
		return err
	}
	totalKeys := d.cfg.Namespaces * d.cfg.KeysPerNS
	fmt.Println("=== etcdbench: Delete Benchmark ===")
	fmt.Printf("  Endpoints:   %v\n", d.cfg.Endpoints)
	fmt.Printf("  Keys:        %d\n", totalKeys)
	fmt.Printf("  Watches:     %d logical subscriptions (%s)\n", d.cfg.WatchCount, d.cfg.WatchStreamMode)
	fmt.Printf("  Concurrency: %d goroutines\n", d.cfg.Concurrency)
	fmt.Printf("  Delete QPS:  %d (0 = unlimited)\n", d.cfg.QPS)
	fmt.Printf("  Value size:  %d bytes\n", d.cfg.ValueSize)
	fmt.Println()

	start := time.Now()

	// Phase 1: Start watches (if configured).
	var cancelWatches context.CancelFunc
	var watchWg *sync.WaitGroup
	if d.cfg.WatchCount > 0 {
		fmt.Printf("[phase 1] Starting %d watch streams...\n", d.cfg.WatchCount)
		watcher := NewWatcher(d.watchClients, d.cfg, d.reporter)
		var err error
		cancelWatches, watchWg, err = watcher.Start(ctx)
		if err != nil {
			return err
		}
		defer func() {
			cancelWatches()
			watchWg.Wait()
		}()
		fmt.Printf("[phase 1] %d watches established\n", watcher.Stats(time.Now()).Established)
	} else {
		fmt.Println("[phase 1] Skipping watches (--watches=0)")
	}

	// Phase 2: Create keys using simple Put (setup — not measured).
	fmt.Printf("[phase 2] Creating %d keys (setup)...\n", totalKeys)
	phaseStart := time.Now()

	allKeys, err := d.createKeys(ctx, totalKeys)
	if err != nil {
		return err
	}
	fmt.Printf("[phase 2] Created %d keys in %s\n", len(allKeys), time.Since(phaseStart).Round(time.Millisecond))

	if ctx.Err() != nil {
		return ctx.Err()
	}

	// Phase 3: Delete all keys — this is the measured phase.
	deleteReporter := NewReporter()
	fmt.Printf("[phase 3] Deleting %d keys...\n", len(allKeys))
	deleteStart := time.Now()
	d.deleteKeys(ctx, allKeys, deleteReporter)
	deleteElapsed := time.Since(deleteStart)
	fmt.Printf("[phase 3] Deleted %d keys in %s\n", len(allKeys), deleteElapsed.Round(time.Millisecond))

	if cancelWatches != nil {
		cancelWatches()
		watchWg.Wait()
	}
	elapsed := time.Since(start)
	fmt.Printf("\n[done] Delete benchmark completed in %s\n", elapsed.Round(time.Second))

	deleteReporter.Report(deleteElapsed)
	if cancelWatches != nil {
		fmt.Println("Watch observations across setup and delete (not a delivery-completeness check):")
		d.reporter.Report(elapsed)
	}
	return nil
}

// createKeys populates keys using simple Put across k8s-style resource prefixes.
// No rate limit — setup is not measured, so go as fast as possible.
func (d *DeleteBench) createKeys(ctx context.Context, totalKeys int) ([]string, error) {

	// Distribute keys across resource-type prefixes matching watcher subscriptions.
	type keyBatch struct {
		prefix string
		count  int
	}
	batches := []keyBatch{
		{"pods", int(float64(totalKeys) * 0.60)},
		{"deployments", int(float64(totalKeys) * 0.05)},
		{"replicasets", int(float64(totalKeys) * 0.05)},
		{"events", int(float64(totalKeys) * 0.15)},
		{"services", int(float64(totalKeys) * 0.05)},
		{"endpointslices", int(float64(totalKeys) * 0.05)},
		{"configmaps", int(float64(totalKeys) * 0.03)},
		{"secrets", int(float64(totalKeys) * 0.02)},
	}

	value := string(makeValue(d.cfg.ValueSize, d.cfg.ValueEntropy))
	var mu sync.Mutex
	var allKeys []string
	var created atomic.Int64

	// Time-based progress reporter.
	progressDone := make(chan struct{})
	go func() {
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				n := created.Load()
				fmt.Printf("    [setup] %d/%d keys created\n", n, totalKeys)
			case <-progressDone:
				return
			}
		}
	}()
	defer close(progressDone)

	// Use high concurrency for setup regardless of delete concurrency setting.
	const setupConcurrency = 500
	sem := make(chan struct{}, setupConcurrency)
	var wg sync.WaitGroup

	for _, b := range batches {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		for i := 0; i < b.count; i++ {
			if ctx.Err() != nil {
				break
			}
			ns := fmt.Sprintf("ns-%d", i%d.cfg.Namespaces)
			key := fmt.Sprintf("/registry/%s/%s/obj-%d", b.prefix, ns, i)

			sem <- struct{}{}
			wg.Add(1)
			go func(key string, clientIdx int) {
				defer wg.Done()
				defer func() { <-sem }()

				cli := d.clients[clientIdx%len(d.clients)]
				_, err := cli.Put(ctx, key, value)
				if err != nil {
					errCount := created.Load() // approximate
					if errCount <= 5 {
						fmt.Printf("    [setup] ERROR creating key: %v\n", err)
					}
					return
				}
				created.Add(1)
				mu.Lock()
				allKeys = append(allKeys, key)
				mu.Unlock()
			}(key, i)
		}
	}

	wg.Wait()
	return allKeys, nil
}

// deleteKeys deletes keys concurrently, recording per-operation latency.
func (d *DeleteBench) deleteKeys(ctx context.Context, keys []string, reporter *Reporter) {
	var limiter *rate.Limiter
	if d.cfg.QPS > 0 {
		limiter = rate.NewLimiter(rate.Limit(d.cfg.QPS), d.cfg.QPS)
	}

	var wg sync.WaitGroup
	sem := make(chan struct{}, d.cfg.Concurrency)

	var deleted atomic.Int64
	total := len(keys)

	// Time-based progress reporter.
	startTime := time.Now()
	progressDone := make(chan struct{})
	go func() {
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				n := deleted.Load()
				r := float64(n) / time.Since(startTime).Seconds()
				fmt.Printf("    [delete] %d/%d keys deleted (%.0f keys/s)\n", n, total, r)
			case <-progressDone:
				return
			}
		}
	}()
	defer close(progressDone)

	for i, key := range keys {
		if ctx.Err() != nil {
			break
		}
		if limiter != nil {
			if err := limiter.Wait(ctx); err != nil {
				break
			}
		}

		sem <- struct{}{}
		wg.Add(1)

		go func(key string, clientIdx int) {
			defer wg.Done()
			defer func() { <-sem }()

			cli := d.clients[clientIdx%len(d.clients)]
			opStart := time.Now()

			_, err := cli.Delete(ctx, key)
			elapsed := time.Since(opStart)
			if err != nil {
				reporter.RecordError(OpDelete)
				errCount := reporter.ErrorCount(OpDelete)
				if errCount <= 5 || errCount%1000 == 0 {
					fmt.Printf("    [delete] ERROR: %v (total errors: %d)\n", err, errCount)
				}
				return
			}
			reporter.Record(OpDelete, elapsed)
			deleted.Add(1)
		}(key, i)
	}

	wg.Wait()
}
