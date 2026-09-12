// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package main

import (
	"context"
	"fmt"
	"sync"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
)

// Runner orchestrates the full benchmark lifecycle, simulating the etcd load pattern
// of a 5000-node Kubernetes cluster under CL2 load testing.
//
// Timeline:
//
//	Phase 1 (seed):        Bulk create initial keys with NO watches attached
//	Phase 2 (watch attach):Start watches after seed data exists
//	Phase 3 (steady-state): Concurrent updates + reads + lease keepalive
//	Phase 4 (cooldown):    Delete keys, measure watch delivery
type Runner struct {
	clients       []*clientv3.Client
	watchClients  []*clientv3.Client
	readerClients []*clientv3.Client
	cfg           Config
	reporter      *Reporter
}

// NewRunner creates a Runner.
func NewRunner(clients []*clientv3.Client, watchClients []*clientv3.Client, readerClients []*clientv3.Client, cfg Config, reporter *Reporter) *Runner {
	return &Runner{
		clients:       clients,
		watchClients:  watchClients,
		readerClients: readerClients,
		cfg:           cfg,
		reporter:      reporter,
	}
}

// Run executes the full benchmark.
func (r *Runner) Run(ctx context.Context) error {
	if err := validateWatchConfig(r.cfg); err != nil {
		return err
	}
	totalKeys := r.cfg.Namespaces * r.cfg.KeysPerNS
	fmt.Printf("=== etcdbench: Simulating %d-key workload ===\n", totalKeys)
	fmt.Printf("  Endpoints:   %v\n", r.cfg.Endpoints)
	fmt.Printf("  Concurrency: %d goroutines\n", r.cfg.Concurrency)
	fmt.Printf("  Target QPS:  %d\n", r.cfg.QPS)
	fmt.Printf("  Watches:     %d logical subscriptions (%s)\n", r.cfg.WatchCount, r.cfg.WatchStreamMode)
	fmt.Printf("  Leases:      %d (TTL=%ds)\n", r.cfg.LeaseCount, r.cfg.LeaseTTL)
	fmt.Printf("  Value size:  %d bytes\n", r.cfg.ValueSize)
	fmt.Println()

	start := time.Now()

	// Phase 1: Seed — bulk create keys across multiple resource type prefixes
	// with NO watches attached. This avoids benchmarking a watch-fanout storm
	// during initial population and better reflects steady-state behavior.
	fmt.Printf("[phase 1] Creating %d keys (seed)...\n", totalKeys)
	phaseStart := time.Now()
	writer := NewWriter(r.clients, r.cfg, r.reporter)

	// Distribute keys across resource types like a real K8s cluster. When
	// cfg.Resources is empty, this returns the legacy K8s-shaped mix.
	batches := resourceBatches(r.cfg, totalKeys)

	var allKeys []string
	for _, b := range batches {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		fmt.Printf("  Creating %d %s keys...\n", b.count, b.prefix)
		keys := writer.CreateKeys(ctx, b.count, b.prefix)
		allKeys = append(allKeys, keys...)
	}
	fmt.Printf("[phase 1] Created %d keys total in %s\n", len(allKeys), time.Since(phaseStart).Round(time.Second))

	// Phase 2: Start watches after seed data exists
	fmt.Println("[phase 2] Starting watch streams...")
	watcher := NewWatcher(r.watchClients, r.cfg, r.reporter)
	cancelWatches, watchWg, err := watcher.Start(ctx)
	if err != nil {
		return err
	}
	defer func() {
		cancelWatches()
		watchWg.Wait()
	}()

	fmt.Printf("[phase 2] %d watches established\n", watcher.Stats(time.Now()).Established)

	// Phase 3: Steady state — concurrent updates, reads, and leases
	fmt.Printf("[phase 3] Steady state (%s): updates + reads + leases\n", r.cfg.SteadyDuration)
	steadyStart := time.Now()

	var steadyWg sync.WaitGroup

	// Start updater (simulates controller reconciliation)
	updater := NewUpdater(r.clients, r.cfg, r.reporter)
	steadyWg.Add(1)
	go func() {
		defer steadyWg.Done()
		updater.Run(ctx, allKeys, r.cfg.SteadyDuration)
	}()

	// Start multi-key txns (simulates batch status updates)
	steadyWg.Add(1)
	go func() {
		defer steadyWg.Done()
		updater.RunMultiKeyTxn(ctx, allKeys, r.cfg.SteadyDuration)
	}()

	// Start reader (simulates LIST/GET cache misses)
	reader := NewReader(r.readerClients, r.cfg, r.reporter)
	steadyWg.Add(1)
	go func() {
		defer steadyWg.Done()
		reader.Run(ctx, allKeys, r.cfg.SteadyDuration)
	}()

	// Start leaser (simulates node heartbeats)
	leaser := NewLeaser(r.clients, r.cfg, r.reporter)
	steadyWg.Add(1)
	go func() {
		defer steadyWg.Done()
		leaser.Run(ctx, r.cfg.SteadyDuration)
	}()

	steadyWg.Wait()
	fmt.Printf("[phase 3] Steady state completed in %s\n", time.Since(steadyStart).Round(time.Second))

	if ctx.Err() != nil {
		return ctx.Err()
	}

	// Phase 4: Cooldown — delete all keys
	fmt.Printf("[phase 4] Deleting %d keys (cooldown)...\n", len(allKeys))
	deleteStart := time.Now()
	writer.DeleteKeys(ctx, allKeys)
	fmt.Printf("[phase 4] Deleted %d keys in %s\n", len(allKeys), time.Since(deleteStart).Round(time.Second))

	cancelWatches()
	watchWg.Wait()
	elapsed := time.Since(start)
	fmt.Printf("\n[done] Benchmark completed in %s\n", elapsed.Round(time.Second))

	// Print final report
	r.reporter.Report(elapsed)

	return nil
}
