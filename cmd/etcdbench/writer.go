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

// Writer performs bulk Put operations using Txn (compare-and-swap) to simulate
// Kubernetes object creation (which always uses resourceVersion-based CAS).
type Writer struct {
	clients  []*clientv3.Client
	cfg      Config
	reporter *Reporter
}

// NewWriter creates a Writer that distributes work across the given clients.
func NewWriter(clients []*clientv3.Client, cfg Config, reporter *Reporter) *Writer {
	return &Writer{
		clients:  clients,
		cfg:      cfg,
		reporter: reporter,
	}
}

// CreateKeys creates keys across all configured namespaces at the configured QPS.
// It uses Txn with If(CreateRevision == 0) to simulate Kubernetes create semantics.
// Returns the list of keys created.
func (w *Writer) CreateKeys(ctx context.Context, count int, keyPrefix string) []string {
	var limiter *rate.Limiter
	if w.cfg.QPS > 0 {
		limiter = rate.NewLimiter(rate.Limit(w.cfg.QPS), w.cfg.QPS)
	}
	var mu sync.Mutex
	var keys []string
	var wg sync.WaitGroup

	sem := make(chan struct{}, w.cfg.Concurrency)
	value := makeValue(w.cfg.ValueSize, w.cfg.ValueEntropy)

	startTime := time.Now()
	lastReport := startTime

	for i := 0; i < count; i++ {
		if ctx.Err() != nil {
			break
		}
		if limiter != nil {
			if err := limiter.Wait(ctx); err != nil {
				break
			}
		}

		if i > 0 && time.Since(lastReport) >= 5*time.Second {
			lastReport = time.Now()
			elapsed := time.Since(startTime)
			r := float64(i) / elapsed.Seconds()
			eta := time.Duration(float64(count-i)/r) * time.Second
			fmt.Printf("    [writer] %s: %d/%d keys (%.0f keys/s, ETA %s)\n", keyPrefix, i, count, r, eta.Round(time.Second))
		}

		sem <- struct{}{}
		wg.Add(1)

		ns := fmt.Sprintf("ns-%d", i%w.cfg.Namespaces)
		key, err := makeKey(keyPrefix, ns, i, w.cfg.KeyLength)
		if err != nil {
			// Should be unreachable: validateKeyLength is called at startup.
			<-sem
			wg.Done()
			fmt.Printf("    [writer] ERROR generating key: %v\n", err)
			break
		}

		go func(key string, clientIdx int) {
			defer wg.Done()
			defer func() { <-sem }()

			cli := w.clients[clientIdx%len(w.clients)]
			start := time.Now()

			// CAS create: only succeed if key doesn't exist (CreateRevision == 0)
			txnResp, err := cli.Txn(ctx).
				If(clientv3.Compare(clientv3.CreateRevision(key), "=", 0)).
				Then(clientv3.OpPut(key, string(value))).
				Commit()

			elapsed := time.Since(start)
			if err != nil {
				w.reporter.RecordError(OpTxn)
				errCount := w.reporter.ErrorCount(OpTxn)
				if errCount <= 5 || errCount%1000 == 0 {
					fmt.Printf("    [writer] ERROR creating key: %v (total errors: %d)\n", err, errCount)
				}
				return
			}
			_ = txnResp
			w.reporter.Record(OpTxn, elapsed)

			mu.Lock()
			keys = append(keys, key)
			mu.Unlock()
		}(key, i)
	}

	wg.Wait()
	return keys
}

// DeleteKeys deletes the given keys at the configured QPS.
func (w *Writer) DeleteKeys(ctx context.Context, keys []string) {
	var limiter *rate.Limiter
	if w.cfg.QPS > 0 {
		limiter = rate.NewLimiter(rate.Limit(w.cfg.QPS), w.cfg.QPS)
	}
	var wg sync.WaitGroup
	sem := make(chan struct{}, w.cfg.Concurrency)

	startTime := time.Now()
	lastReport := startTime

	for i, key := range keys {
		if i > 0 && time.Since(lastReport) >= 5*time.Second {
			lastReport = time.Now()
			elapsed := time.Since(startTime)
			r := float64(i) / elapsed.Seconds()
			eta := time.Duration(float64(len(keys)-i)/r) * time.Second
			fmt.Printf("    [delete] %d/%d keys (%.0f keys/s, ETA %s)\n", i, len(keys), r, eta.Round(time.Second))
		}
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

			cli := w.clients[clientIdx%len(w.clients)]
			start := time.Now()

			_, err := cli.Delete(ctx, key)
			elapsed := time.Since(start)
			if err != nil {
				w.reporter.RecordError(OpDelete)
				return
			}
			w.reporter.Record(OpDelete, elapsed)
		}(key, i)
	}

	wg.Wait()
}
