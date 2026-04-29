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
//	Phase 1 (warm-up):     Create initial keys + start watches
//	Phase 2 (ramp-up):     Bulk create keys to target count
//	Phase 3 (steady-state): Concurrent updates + reads + lease keepalive
//	Phase 4 (cooldown):    Delete keys, measure watch delivery
type Runner struct {
	clients      []*clientv3.Client
	watchClients []*clientv3.Client
	cfg          Config
	reporter     *Reporter
}

// NewRunner creates a Runner.
func NewRunner(clients []*clientv3.Client, watchClients []*clientv3.Client, cfg Config, reporter *Reporter) *Runner {
	return &Runner{
		clients:      clients,
		watchClients: watchClients,
		cfg:          cfg,
		reporter:     reporter,
	}
}

// Run executes the full benchmark.
func (r *Runner) Run(ctx context.Context) error {
	totalKeys := r.cfg.Namespaces * r.cfg.KeysPerNS
	fmt.Printf("=== etcdbench: Simulating %d-key workload ===\n", totalKeys)
	fmt.Printf("  Endpoints:   %v\n", r.cfg.Endpoints)
	fmt.Printf("  Concurrency: %d goroutines\n", r.cfg.Concurrency)
	fmt.Printf("  Target QPS:  %d\n", r.cfg.QPS)
	fmt.Printf("  Watches:     %d streams\n", r.cfg.WatchCount)
	fmt.Printf("  Leases:      %d (TTL=%ds)\n", r.cfg.LeaseCount, r.cfg.LeaseTTL)
	fmt.Printf("  Value size:  %d bytes\n", r.cfg.ValueSize)
	fmt.Println()

	start := time.Now()

	// Phase 1: Start watches (they need to be active before writes begin)
	fmt.Println("[phase 1] Starting watch streams...")
	watcher := NewWatcher(r.watchClients, r.cfg, r.reporter)
	cancelWatches, watchWg := watcher.Start(ctx)
	defer func() {
		cancelWatches()
		watchWg.Wait()
	}()

	// Give watches a moment to establish
	time.Sleep(2 * time.Second)
	fmt.Printf("[phase 1] %d watches active\n", watcher.Active())

	// Phase 2: Ramp-up — bulk create keys across multiple resource type prefixes
	fmt.Printf("[phase 2] Creating %d keys (ramp-up)...\n", totalKeys)
	phaseStart := time.Now()
	writer := NewWriter(r.clients, r.cfg, r.reporter)

	// Distribute keys across resource types like a real K8s cluster
	type keyBatch struct {
		prefix string
		count  int
	}
	batches := []keyBatch{
		{"pods", int(float64(totalKeys) * 0.60)},           // Pods are the majority
		{"deployments", int(float64(totalKeys) * 0.05)},    // Deployments
		{"replicasets", int(float64(totalKeys) * 0.05)},    // ReplicaSets
		{"events", int(float64(totalKeys) * 0.15)},         // Events (high churn)
		{"services", int(float64(totalKeys) * 0.05)},       // Services
		{"endpointslices", int(float64(totalKeys) * 0.05)}, // EndpointSlices
		{"configmaps", int(float64(totalKeys) * 0.03)},     // ConfigMaps
		{"secrets", int(float64(totalKeys) * 0.02)},        // Secrets
	}

	var allKeys []string
	for _, b := range batches {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		fmt.Printf("  Creating %d %s keys...\n", b.count, b.prefix)
		keys := writer.CreateKeys(ctx, b.count, b.prefix)
		allKeys = append(allKeys, keys...)
	}
	fmt.Printf("[phase 2] Created %d keys total in %s\n", len(allKeys), time.Since(phaseStart).Round(time.Second))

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
	reader := NewReader(r.clients, r.cfg, r.reporter)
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

	elapsed := time.Since(start)
	fmt.Printf("\n[done] Benchmark completed in %s\n", elapsed.Round(time.Second))

	// Print final report
	r.reporter.Report(elapsed)

	return nil
}
