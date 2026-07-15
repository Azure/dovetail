// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"golang.org/x/time/rate"
)

// leaseKeyPrefix is the coordination.k8s.io Lease keyspace used by the
// lease-update workload (mirrors kubelet node-heartbeat Leases).
const leaseKeyPrefix = "/registry/leases/kube-node-lease/"

// microTimeFormat matches Kubernetes metav1.MicroTime (RFC3339 microseconds).
const microTimeFormat = "2006-01-02T15:04:05.000000Z"

func leaseKey(i int) string {
	return fmt.Sprintf("%snode-%d", leaseKeyPrefix, i)
}

// leaseObject is a compact coordination.k8s.io/v1 Lease value. Only the fields a
// kubelet lease renewal touches are modeled, keeping the payload small and the
// update shape realistic.
type leaseObject struct {
	HolderIdentity       string `json:"holderIdentity"`
	LeaseDurationSeconds int    `json:"leaseDurationSeconds"`
	AcquireTime          string `json:"acquireTime"`
	RenewTime            string `json:"renewTime"`
}

func encodeLease(node, ttl int, acquire, renew time.Time) string {
	b, _ := json.Marshal(leaseObject{
		HolderIdentity:       fmt.Sprintf("node-%d", node),
		LeaseDurationSeconds: ttl,
		AcquireTime:          acquire.UTC().Format(microTimeFormat),
		RenewTime:            renew.UTC().Format(microTimeFormat),
	})
	return string(b)
}

// parseLeaseSizes parses a CSV of positive lease-count tiers.
func parseLeaseSizes(csv string) ([]int, error) {
	fields := strings.Split(csv, ",")
	sizes := make([]int, 0, len(fields))
	for _, f := range fields {
		f = strings.TrimSpace(f)
		if f == "" {
			continue
		}
		n, err := strconv.Atoi(f)
		if err != nil || n <= 0 {
			return nil, fmt.Errorf("invalid lease size %q (must be a positive integer)", f)
		}
		sizes = append(sizes, n)
	}
	if len(sizes) == 0 {
		return nil, errors.New("no lease sizes provided")
	}
	return sizes, nil
}

// runLease implements S5 Scenario E "lease update throughput": for each tier it
// creates N Lease objects, then runs one renew goroutine per lease that
// optimistically PATCHes spec.renewTime on a jittered interval (mirroring the
// kubelet lease-renew loop, including its 5-attempt retry-on-conflict), and
// reports achieved PATCH/s, latency percentiles, and retry classification.
func runLease(ctx context.Context, clients []*clientv3.Client, cfg Config, explicitLeases bool) error {
	var sizes []int
	if explicitLeases {
		sizes = []int{cfg.LeaseCount}
	} else {
		var err error
		sizes, err = parseLeaseSizes(cfg.LeaseSizes)
		if err != nil {
			return err
		}
	}

	fmt.Printf("\n=== Lease update throughput (Scenario E) ===\n")
	fmt.Printf("  tiers=%v renew-interval=%s jitter=%.3f retries=%d stagger=%s duration=%s\n",
		sizes, cfg.LeaseRenewInterval, cfg.LeaseRenewJitter, cfg.LeaseRetries, cfg.LeaseStagger, cfg.SteadyDuration)
	fmt.Printf("  key-prefix=%s clients=%d create-qps=%d create-concurrency=%d\n\n",
		leaseKeyPrefix, len(clients), cfg.QPS, cfg.Concurrency)

	for _, n := range sizes {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err := runLeaseTier(ctx, clients, cfg, n); err != nil {
			return fmt.Errorf("lease tier %d: %w", n, err)
		}
	}
	return nil
}

// leaseCounters accumulates the retry classification across a tier.
type leaseCounters struct {
	firstTry     atomic.Int64
	retrySuccess atomic.Int64
	unrecovered  atomic.Int64
	retries      atomic.Int64
}

func runLeaseTier(ctx context.Context, clients []*clientv3.Client, cfg Config, n int) error {
	fmt.Printf("--- tier: %d leases ---\n", n)

	// Phase 1: create the N Lease objects, paced by create QPS/concurrency.
	createStart := time.Now()
	if err := createLeaseObjects(ctx, clients, cfg, n); err != nil {
		return err
	}
	fmt.Printf("  created %d lease objects in %s\n", n, time.Since(createStart).Round(time.Millisecond))

	// Phase 2: one renew goroutine per lease for the steady duration.
	reporter := NewReporter()
	counters := &leaseCounters{}
	tierCtx, cancel := context.WithTimeout(ctx, cfg.SteadyDuration)
	defer cancel()

	var wg sync.WaitGroup
	steadyStart := time.Now()
	for i := 0; i < n; i++ {
		wg.Add(1)
		cli := clients[i%len(clients)]
		go func(node int, cli *clientv3.Client) {
			defer wg.Done()
			renewLeaseLoop(tierCtx, cli, cfg, node, reporter, counters)
		}(i, cli)
	}
	wg.Wait()
	elapsed := time.Since(steadyStart)

	// Report renewal latency via the standard reporter, then the retry summary.
	reporter.Report(elapsed)
	successes := reporter.Count(OpLease)
	patchPerSec := float64(successes) / elapsed.Seconds()
	fmt.Printf("  lease-renew: patch/s=%.1f first_try=%d retry_success=%d unrecovered=%d total_retries=%d\n\n",
		patchPerSec,
		counters.firstTry.Load(),
		counters.retrySuccess.Load(),
		counters.unrecovered.Load(),
		counters.retries.Load(),
	)

	// Phase 3: delete this tier's keys before the next tier (clean isolation).
	deleteLeaseObjects(ctx, clients[0])
	return nil
}

// createLeaseObjects writes N initial Lease keys, rate-limited by cfg.QPS and
// bounded by cfg.Concurrency.
func createLeaseObjects(ctx context.Context, clients []*clientv3.Client, cfg Config, n int) error {
	var limiter *rate.Limiter
	if cfg.QPS > 0 {
		limiter = rate.NewLimiter(rate.Limit(cfg.QPS), cfg.QPS)
	}
	sem := make(chan struct{}, cfg.Concurrency)
	var wg sync.WaitGroup
	var firstErr atomic.Value // error
	now := time.Now()
	val := encodeLease(0, cfg.LeaseTTL, now, now)
	_ = val // per-node value built below

	for i := 0; i < n; i++ {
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
		cli := clients[i%len(clients)]
		go func(node int, cli *clientv3.Client) {
			defer wg.Done()
			defer func() { <-sem }()
			v := encodeLease(node, cfg.LeaseTTL, now, now)
			if _, err := cli.Put(ctx, leaseKey(node), v); err != nil {
				firstErr.CompareAndSwap(nil, err)
			}
		}(i, cli)
	}
	wg.Wait()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if e := firstErr.Load(); e != nil {
		return fmt.Errorf("failed to create lease objects: %w", e.(error))
	}
	return nil
}

// renewLeaseLoop runs the jittered kubelet-style renew loop for one lease until
// the context is cancelled (tier deadline).
func renewLeaseLoop(ctx context.Context, cli *clientv3.Client, cfg Config, node int, reporter *Reporter, counters *leaseCounters) {
	key := leaseKey(node)

	// Stagger the goroutine start over the configured window.
	if cfg.LeaseStagger > 0 {
		delay := time.Duration(rand.Int63n(int64(cfg.LeaseStagger)))
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
	}

	for {
		if ctx.Err() != nil {
			return
		}
		start := time.Now()
		attempt, ok := renewLeaseOnce(ctx, cli, cfg, node, key)
		if ctx.Err() != nil {
			return
		}
		switch {
		case ok && attempt == 1:
			counters.firstTry.Add(1)
			reporter.Record(OpLease, time.Since(start))
		case ok:
			counters.retrySuccess.Add(1)
			counters.retries.Add(int64(attempt - 1))
			reporter.Record(OpLease, time.Since(start))
		default:
			counters.unrecovered.Add(1)
			counters.retries.Add(int64(cfg.LeaseRetries - 1))
			reporter.RecordError(OpLease)
		}

		// Sliding jittered sleep: interval + [0, jitter*interval).
		base := cfg.LeaseRenewInterval
		sleep := base
		if cfg.LeaseRenewJitter > 0 {
			sleep += time.Duration(rand.Float64() * cfg.LeaseRenewJitter * float64(base))
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(sleep):
		}
	}
}

// renewLeaseOnce performs up to cfg.LeaseRetries immediate optimistic updates of
// the lease's renewTime (Get current ModRevision, then Txn-guarded Put). It
// returns the 1-based attempt number that succeeded and whether any attempt
// succeeded. No sleep is inserted between attempts (matches kubelet
// retryUpdateLease).
func renewLeaseOnce(ctx context.Context, cli *clientv3.Client, cfg Config, node int, key string) (int, bool) {
	acquire := time.Now()
	for attempt := 1; attempt <= cfg.LeaseRetries; attempt++ {
		if ctx.Err() != nil {
			return attempt, false
		}
		getResp, err := cli.Get(ctx, key)
		if err != nil || len(getResp.Kvs) == 0 {
			continue
		}
		modRev := getResp.Kvs[0].ModRevision
		val := encodeLease(node, cfg.LeaseTTL, acquire, time.Now())
		txnResp, err := cli.Txn(ctx).
			If(clientv3.Compare(clientv3.ModRevision(key), "=", modRev)).
			Then(clientv3.OpPut(key, val)).
			Commit()
		if err != nil {
			continue
		}
		if txnResp.Succeeded {
			return attempt, true
		}
	}
	return cfg.LeaseRetries, false
}

// deleteLeaseObjects removes the whole lease keyspace for the current tier. It
// uses a bounded background context so cleanup still runs if the benchmark ctx
// was cancelled.
func deleteLeaseObjects(ctx context.Context, cli *clientv3.Client) {
	var delCtx context.Context
	if ctx.Err() == nil {
		var cancel context.CancelFunc
		delCtx, cancel = context.WithTimeout(ctx, 2*time.Minute)
		defer cancel()
	} else {
		var cancel context.CancelFunc
		delCtx, cancel = context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
	}
	if _, err := cli.Delete(delCtx, leaseKeyPrefix, clientv3.WithPrefix()); err != nil {
		fmt.Fprintf(os.Stderr, "  warning: failed to clean up lease keys: %v\n", err)
	}
}
