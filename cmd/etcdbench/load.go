// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package main

import (
	"context"
	"fmt"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
)

// runLoad executes the "load" mode: write a dataset of the configured shape
// using CAS-create semantics and then print the standard reporter summary.
// No watches, readers, updaters, or leases are started.
//
// CAS-create makes re-runs over an existing dataset idempotent at the storage
// layer; the reporter will show inflated Txn "error" counts on the second run
// because the CAS comparison fails for every existing key.
func runLoad(ctx context.Context, clients []*clientv3.Client, cfg Config, reporter *Reporter) error {
	totalKeys := cfg.Namespaces * cfg.KeysPerNS
	batches := resourceBatches(cfg, totalKeys)

	fmt.Printf("=== etcdbench: Loading %d-key dataset ===\n", totalKeys)
	fmt.Printf("  Endpoints:    %v\n", cfg.Endpoints)
	fmt.Printf("  Namespaces:   %d\n", cfg.Namespaces)
	fmt.Printf("  Concurrency:  %d goroutines\n", cfg.Concurrency)
	fmt.Printf("  Target QPS:   %d\n", cfg.QPS)
	fmt.Printf("  Value size:   %d bytes\n", cfg.ValueSize)
	fmt.Printf("  Value entropy:%s\n", cfg.ValueEntropy)
	if cfg.KeyLength > 0 {
		fmt.Printf("  Key length:   %d bytes (padded)\n", cfg.KeyLength)
	} else {
		fmt.Printf("  Key length:   natural\n")
	}
	fmt.Printf("  Resource mix:\n")
	for _, b := range batches {
		fmt.Printf("    %-15s %d keys\n", b.prefix, b.count)
	}
	fmt.Println()

	start := time.Now()
	writer := NewWriter(clients, cfg, reporter)
	for _, b := range batches {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if b.count <= 0 {
			continue
		}
		fmt.Printf("[load] Creating %d %s keys...\n", b.count, b.prefix)
		writer.CreateKeys(ctx, b.count, b.prefix)
	}

	elapsed := time.Since(start)
	fmt.Printf("\n[done] Dataset load completed in %s\n", elapsed.Round(time.Second))
	reporter.Report(elapsed)
	return nil
}
