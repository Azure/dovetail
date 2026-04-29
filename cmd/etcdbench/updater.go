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

// Updater performs compare-and-swap updates on existing keys to simulate
// controller reconciliation loops (status updates, label changes, etc.).
type Updater struct {
	clients  []*clientv3.Client
	cfg      Config
	reporter *Reporter
}

// NewUpdater creates an Updater that distributes work across the given clients.
func NewUpdater(clients []*clientv3.Client, cfg Config, reporter *Reporter) *Updater {
	return &Updater{
		clients:  clients,
		cfg:      cfg,
		reporter: reporter,
	}
}

// Run performs CAS updates on the given keys for the specified duration.
// Each update reads the current ModRevision and does a Txn If(ModRevision == r) Then(Put).
// This simulates the K8s controller pattern: GET → modify → UPDATE with resourceVersion.
func (u *Updater) Run(ctx context.Context, keys []string, duration time.Duration) {
	if len(keys) == 0 {
		return
	}

	// Target QPS for updates = create QPS * churn ratio
	targetQPS := u.cfg.QPS * u.cfg.ChurnRatio
	limiter := rate.NewLimiter(rate.Limit(targetQPS), targetQPS)

	var wg sync.WaitGroup
	sem := make(chan struct{}, u.cfg.Concurrency)

	deadline := time.After(duration)
	value := randomValue(u.cfg.ValueSize)
	startTime := time.Now()
	logTicker := time.NewTicker(10 * time.Second)
	defer logTicker.Stop()

	i := 0
	for {
		select {
		case <-ctx.Done():
			wg.Wait()
			return
		case <-deadline:
			wg.Wait()
			fmt.Printf("    [updater] completed: %d CAS updates in %s\n", i, time.Since(startTime).Round(time.Second))
			return
		case <-logTicker.C:
			elapsed := time.Since(startTime)
			fmt.Printf("    [updater] %d CAS updates (%.0f ops/s, %s elapsed)\n", i, float64(i)/elapsed.Seconds(), elapsed.Round(time.Second))
			continue
		default:
		}

		if err := limiter.Wait(ctx); err != nil {
			break
		}

		sem <- struct{}{}
		wg.Add(1)

		// Pick a random key to update
		key := keys[rand.IntN(len(keys))]

		go func(key string, clientIdx int) {
			defer wg.Done()
			defer func() { <-sem }()

			cli := u.clients[clientIdx%len(u.clients)]

			// First, get current revision
			getResp, err := cli.Get(ctx, key)
			if err != nil || len(getResp.Kvs) == 0 {
				u.reporter.RecordError(OpTxn)
				return
			}

			modRev := getResp.Kvs[0].ModRevision

			// CAS update: only succeed if ModRevision matches (optimistic concurrency)
			start := time.Now()
			_, err = cli.Txn(ctx).
				If(clientv3.Compare(clientv3.ModRevision(key), "=", modRev)).
				Then(clientv3.OpPut(key, string(value))).
				Commit()

			elapsed := time.Since(start)
			if err != nil {
				u.reporter.RecordError(OpTxn)
				return
			}
			u.reporter.Record(OpTxn, elapsed)
		}(key, i)
		i++
	}

	wg.Wait()
}

// RunMultiKeyTxn performs multi-key transactions to simulate controller batch updates
// (e.g., updating a ReplicaSet status + multiple pod statuses in one txn).
func (u *Updater) RunMultiKeyTxn(ctx context.Context, keys []string, duration time.Duration) {
	if len(keys) < 3 {
		return
	}

	// Lower QPS for multi-key txns (these are heavier)
	limiter := rate.NewLimiter(rate.Limit(u.cfg.QPS/10), u.cfg.QPS/10)
	var wg sync.WaitGroup
	sem := make(chan struct{}, u.cfg.Concurrency/4)

	deadline := time.After(duration)
	value := randomValue(u.cfg.ValueSize)
	startTime := time.Now()
	logTicker := time.NewTicker(10 * time.Second)
	defer logTicker.Stop()

	i := 0
	for {
		select {
		case <-ctx.Done():
			wg.Wait()
			return
		case <-deadline:
			wg.Wait()
			fmt.Printf("    [multi-txn] completed: %d multi-key txns in %s\n", i, time.Since(startTime).Round(time.Second))
			return
		case <-logTicker.C:
			elapsed := time.Since(startTime)
			fmt.Printf("    [multi-txn] %d multi-key txns (%.0f ops/s, %s elapsed)\n", i, float64(i)/elapsed.Seconds(), elapsed.Round(time.Second))
			continue
		default:
		}

		if err := limiter.Wait(ctx); err != nil {
			break
		}

		sem <- struct{}{}
		wg.Add(1)

		// Pick 2-3 random keys
		k1 := keys[rand.IntN(len(keys))]
		k2 := keys[rand.IntN(len(keys))]

		go func(k1, k2 string, clientIdx int) {
			defer wg.Done()
			defer func() { <-sem }()

			cli := u.clients[clientIdx%len(u.clients)]

			start := time.Now()
			_, err := cli.Txn(ctx).
				If(clientv3.Compare(clientv3.CreateRevision(k1), ">", 0)).
				Then(
					clientv3.OpPut(k1, string(value)),
					clientv3.OpPut(k2, string(value)),
				).
				Commit()

			elapsed := time.Since(start)
			if err != nil {
				u.reporter.RecordError(OpTxn)
				return
			}
			u.reporter.Record(OpTxn, elapsed)
		}(k1, k2, i)
		i++
	}

	wg.Wait()
}

// prefixes returns the key prefixes used during the benchmark for targeting updates.
func prefixes() []string {
	return []string{
		"/registry/pods",
		"/registry/deployments",
		"/registry/replicasets",
		"/registry/events",
		"/registry/services",
		"/registry/endpointslices",
	}
}

// keyForIndex generates a key for the given prefix/namespace/index pattern.
func keyForIndex(prefix string, ns int, idx int) string {
	return fmt.Sprintf("/registry/%s/ns-%d/obj-%d", prefix, ns, idx)
}
