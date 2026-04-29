// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package main

import (
	"context"
	"fmt"
	"sync"
	"time"

	"golang.org/x/time/rate"

	clientv3 "go.etcd.io/etcd/client/v3"
)

// Leaser manages lease creation and keepalive to simulate node heartbeats.
// In Kubernetes, each node maintains a Lease object in kube-node-lease namespace
// with a 10s TTL, renewed every ~4s. This creates steady background write pressure.
type Leaser struct {
	clients  []*clientv3.Client
	cfg      Config
	reporter *Reporter
}

// NewLeaser creates a Leaser.
func NewLeaser(clients []*clientv3.Client, cfg Config, reporter *Reporter) *Leaser {
	return &Leaser{
		clients:  clients,
		cfg:      cfg,
		reporter: reporter,
	}
}

// Run creates leases and maintains them with keepalive for the specified duration.
// Each lease gets a key attached to simulate the node lease object.
func (l *Leaser) Run(ctx context.Context, duration time.Duration) {
	// Phase 1: Create all leases at a controlled rate
	limiter := rate.NewLimiter(rate.Limit(l.cfg.QPS), l.cfg.QPS)
	var wg sync.WaitGroup

	type leaseInfo struct {
		id  clientv3.LeaseID
		key string
		cli *clientv3.Client
	}

	var mu sync.Mutex
	var leases []leaseInfo

	sem := make(chan struct{}, l.cfg.Concurrency)

	fmt.Printf("[leaser] Creating %d leases (TTL=%ds)...\n", l.cfg.LeaseCount, l.cfg.LeaseTTL)
	for i := 0; i < l.cfg.LeaseCount; i++ {
		if ctx.Err() != nil {
			break
		}
		if err := limiter.Wait(ctx); err != nil {
			break
		}

		sem <- struct{}{}
		wg.Add(1)

		go func(idx int) {
			defer wg.Done()
			defer func() { <-sem }()

			cli := l.clients[idx%len(l.clients)]
			start := time.Now()

			grant, err := cli.Grant(ctx, int64(l.cfg.LeaseTTL))
			if err != nil {
				l.reporter.RecordError(OpLease)
				return
			}

			// Attach a key to the lease (simulates node lease object)
			key := fmt.Sprintf("/registry/leases/kube-node-lease/node-%d", idx)
			_, err = cli.Put(ctx, key, fmt.Sprintf("node-%d", idx), clientv3.WithLease(grant.ID))
			elapsed := time.Since(start)
			if err != nil {
				l.reporter.RecordError(OpLease)
				return
			}
			l.reporter.Record(OpLease, elapsed)

			mu.Lock()
			leases = append(leases, leaseInfo{id: grant.ID, key: key, cli: cli})
			mu.Unlock()
		}(i)
	}
	wg.Wait()
	fmt.Printf("[leaser] Created %d leases\n", len(leases))

	// Phase 2: Keep leases alive until duration expires
	leaseCtx, cancel := context.WithTimeout(ctx, duration)
	defer cancel()

	// Each lease needs periodic keepalive. In real K8s, nodes renew every ~4s.
	// Use KeepAlive which sends keepalive RPCs automatically.
	var kaWg sync.WaitGroup
	for _, li := range leases {
		kaWg.Add(1)
		go func(li leaseInfo) {
			defer kaWg.Done()

			ch, err := li.cli.KeepAlive(leaseCtx, li.id)
			if err != nil {
				return
			}
			// Drain the keepalive response channel until context is done
			for {
				select {
				case <-leaseCtx.Done():
					return
				case _, ok := <-ch:
					if !ok {
						return
					}
				}
			}
		}(li)
	}

	kaWg.Wait()
}
