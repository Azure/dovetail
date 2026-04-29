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
)

// Watcher manages concurrent watch streams to simulate kubelet and controller watches.
// In a real K8s cluster, each kubelet watches pods assigned to its node, and each controller
// watches its resource type with a prefix watch. At the etcd level, these become prefix watches
// on /registry/<resource>/.
type Watcher struct {
	clients  []*clientv3.Client
	cfg      Config
	reporter *Reporter
	active   atomic.Int64
}

// NewWatcher creates a Watcher.
func NewWatcher(clients []*clientv3.Client, cfg Config, reporter *Reporter) *Watcher {
	return &Watcher{
		clients:  clients,
		cfg:      cfg,
		reporter: reporter,
	}
}

// Start launches the configured number of watch streams distributed across prefixes.
// It returns a cancel function that stops all watchers, and a WaitGroup to wait on.
func (w *Watcher) Start(ctx context.Context) (cancel context.CancelFunc, wg *sync.WaitGroup) {
	watchCtx, watchCancel := context.WithCancel(ctx)
	wg = &sync.WaitGroup{}

	// Distribute watches across key prefixes to simulate:
	// - kubelets watching /registry/pods/ (majority)
	// - controllers watching /registry/deployments/, /registry/replicasets/
	// - kube-proxy watching /registry/services/, /registry/endpointslices/
	// - event watchers
	watchPrefixes := []struct {
		prefix string
		share  float64 // fraction of total watches
	}{
		{"/registry/pods/", 0.50},           // kubelet watches (largest share)
		{"/registry/events/", 0.15},         // event watchers
		{"/registry/services/", 0.10},       // kube-proxy
		{"/registry/endpointslices/", 0.10}, // kube-proxy
		{"/registry/deployments/", 0.05},    // deployment controller
		{"/registry/replicasets/", 0.05},    // replicaset controller
		{"/registry/configmaps/", 0.03},     // kubelet configmap watches
		{"/registry/secrets/", 0.02},        // kubelet secret watches
	}

	watchIdx := 0
	for _, wp := range watchPrefixes {
		count := int(float64(w.cfg.WatchCount) * wp.share)
		for i := 0; i < count; i++ {
			wg.Add(1)
			cli := w.clients[watchIdx%len(w.clients)]
			prefix := wp.prefix

			go func(cli *clientv3.Client, prefix string) {
				defer wg.Done()
				w.active.Add(1)
				defer w.active.Add(-1)

				w.runWatch(watchCtx, cli, prefix)
			}(cli, prefix)

			watchIdx++
		}
	}

	fmt.Printf("[watcher] Started %d watch streams\n", watchIdx)

	// Periodic watch stats logging
	go func() {
		ticker := time.NewTicker(10 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				fmt.Printf("    [watcher] active=%d, events_received=%d, errors=%d\n",
					w.Active(), w.reporter.Count(OpWatch), w.reporter.ErrorCount(OpWatch))
			}
		}
	}()

	return watchCancel, wg
}

// Active returns the number of currently active watch streams.
func (w *Watcher) Active() int64 {
	return w.active.Load()
}

// runWatch runs a single watch stream, recording event delivery latency.
func (w *Watcher) runWatch(ctx context.Context, cli *clientv3.Client, prefix string) {
	watcher := clientv3.NewWatcher(cli)
	defer watcher.Close()

	watchCh := watcher.Watch(ctx, prefix,
		clientv3.WithPrefix(),
		clientv3.WithProgressNotify(),
	)

	for {
		select {
		case <-ctx.Done():
			return
		case resp, ok := <-watchCh:
			if !ok {
				return
			}
			if resp.Err() != nil {
				w.reporter.RecordError(OpWatch)
				return
			}
			// Record delivery time for each event
			now := time.Now()
			for range resp.Events {
				// We can't measure true end-to-end latency without embedding timestamps
				// in values, but we record the receive time to measure throughput
				w.reporter.Record(OpWatch, time.Since(now))
			}
		}
	}
}
