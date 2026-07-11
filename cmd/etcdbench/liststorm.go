// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package main

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"golang.org/x/time/rate"
	"google.golang.org/grpc"
)

// listStormStats accumulates aggregate counters across all LIST requests.
type listStormStats struct {
	attempts      atomic.Int64 // total LIST attempts (including retries)
	conns         atomic.Int64 // total fresh client connections opened
	success       atomic.Int64 // logical LISTs that eventually succeeded
	failed        atomic.Int64 // logical LISTs that exhausted all retries
	retries       atomic.Int64 // total retry attempts (attempts beyond the first per LIST)
	keysRead      atomic.Int64 // total kv pairs read across successful LISTs
	bytesRead     atomic.Int64 // total key+value bytes read across successful LISTs
	responses     atomic.Int64 // successful Range responses, including paginated responses
	responseKeys  atomic.Int64 // kv pairs received across successful Range responses
	responseBytes atomic.Int64 // key+value bytes received across successful Range responses
	done          atomic.Int64 // logical LISTs finished (success+failed)
}

// runListStorm implements the "liststorm" mode: a thundering herd of independent
// listers, each performing a full-namespace LIST over a single prefix, where every
// individual request (and every retry) uses its own fresh client connection with a
// unique User-Agent. This reproduces the "list storm" scenario where thousands of
// uncoordinated clients (e.g. Cilium agents) LIST the same namespace at once,
// each opening a new TCP connection rather than reusing a pool.
//
// The canonical workload uses one unbounded Range per logical LIST, matching an
// uncached Kubernetes List request without an API limit. A positive
// ListStormPageLimit selects an alternate paginated stress profile.
func runListStorm(ctx context.Context, populateClients []*clientv3.Client, cfg Config, totalKeys int, reporter *Reporter) error {
	ctx, cancel := context.WithTimeout(ctx, cfg.ListStormTotalTimeout)
	defer cancel()
	nReq := cfg.ListStormPods * cfg.ListStormReqsPerPod

	fmt.Printf("=== etcdbench: LIST-storm ===\n")
	fmt.Printf("  Endpoints:      %v\n", cfg.Endpoints)
	fmt.Printf("  Dataset:        %d keys x %dB under %q\n", totalKeys, cfg.ValueSize, cfg.ListStormPrefix)
	fmt.Printf("  Pods:           %d\n", cfg.ListStormPods)
	fmt.Printf("  Reqs/pod:       %d (=> %d concurrent LISTs)\n", cfg.ListStormReqsPerPod, nReq)
	fmt.Printf("  Max retries:    %d (linear backoff %s/attempt)\n", cfg.ListStormMaxRetries, cfg.ListStormBackoffStep)
	if cfg.ListStormPageLimit > 0 {
		fmt.Printf("  Page limit:     %d (chunked)\n", cfg.ListStormPageLimit)
	} else {
		fmt.Printf("  Range shape:    one unbounded Range per LIST\n")
	}
	if cfg.ListStormInflight > 0 {
		fmt.Printf("  Inflight cap:   %d concurrent LISTs\n", cfg.ListStormInflight)
	} else {
		fmt.Printf("  Inflight cap:   unbounded\n")
	}
	fmt.Println()

	// --- Phase 1: populate ---
	if !cfg.ListStormSkipPopulate {
		fmt.Printf("[phase 1] Populating %d keys under %q...\n", totalKeys, cfg.ListStormPrefix)
		pstart := time.Now()
		created, err := populateListStorm(ctx, populateClients, cfg, totalKeys, reporter)
		if err != nil {
			return err
		}
		fmt.Printf("[phase 1] Created %d keys in %s\n", created, time.Since(pstart).Round(time.Second))
	} else {
		fmt.Printf("[phase 1] Verifying existing dataset (--liststorm-skip-populate)...\n")
		if err := verifyListStormDataset(ctx, populateClients, cfg, totalKeys); err != nil {
			return err
		}
		fmt.Printf("[phase 1] Verified %d keys with %dB values\n", totalKeys, cfg.ValueSize)
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}

	// --- Phase 2: storm ---
	fmt.Printf("[phase 2] Releasing %d simultaneous LISTs...\n", nReq)
	stats := &listStormStats{}

	var sem chan struct{}
	if cfg.ListStormInflight > 0 {
		sem = make(chan struct{}, cfg.ListStormInflight)
	}

	startCh := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(nReq)
	for pod := 0; pod < cfg.ListStormPods; pod++ {
		for req := 0; req < cfg.ListStormReqsPerPod; req++ {
			go func(podID, reqID int) {
				defer wg.Done()
				<-startCh // barrier: all pods start at once
				if sem != nil {
					select {
					case sem <- struct{}{}:
						defer func() { <-sem }()
					case <-ctx.Done():
						stats.done.Add(1)
						return
					}
				}
				doOneList(ctx, cfg, reporter, stats, podID, reqID)
				stats.done.Add(1)
			}(pod, req)
		}
	}

	// Progress logger.
	stormStart := time.Now()
	progressDone := make(chan struct{})
	go func() {
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-progressDone:
				return
			case <-ticker.C:
				el := time.Since(stormStart)
				done := stats.done.Load()
				ok := stats.success.Load()
				responses := stats.responses.Load()
				fmt.Printf("    [liststorm] %d/%d lists done (ok=%d fail=%d attempts=%d conns=%d, %.0f lists/s); responses=%d keys=%d bytes=%.1f MiB (%.0f responses/s, %s)\n",
					done, nReq, ok, stats.failed.Load(), stats.attempts.Load(), stats.conns.Load(),
					float64(done)/el.Seconds(), responses, stats.responseKeys.Load(),
					float64(stats.responseBytes.Load())/(1024*1024), float64(responses)/el.Seconds(), el.Round(time.Second))
			}
		}
	}()

	close(startCh) // release the herd
	wg.Wait()
	close(progressDone)
	stormElapsed := time.Since(stormStart)

	// --- Phase 3: report ---
	fmt.Printf("[phase 3] Storm drained in %s\n", stormElapsed.Round(time.Second))
	fmt.Println()
	fmt.Println("---------------- LIST-storm summary ----------------")
	fmt.Printf("  concurrent LISTs:   %d (%d pods x %d reqs)\n", nReq, cfg.ListStormPods, cfg.ListStormReqsPerPod)
	fmt.Printf("  succeeded:          %d\n", stats.success.Load())
	fmt.Printf("  failed (exhausted): %d\n", stats.failed.Load())
	fmt.Printf("  total attempts:     %d\n", stats.attempts.Load())
	fmt.Printf("  total retries:      %d\n", stats.retries.Load())
	fmt.Printf("  connections opened: %d\n", stats.conns.Load())
	fmt.Printf("  keys read (sum):    %d\n", stats.keysRead.Load())
	fmt.Printf("  bytes read (sum):   %.1f MB\n", float64(stats.bytesRead.Load())/(1024*1024))
	if ok := stats.success.Load(); ok > 0 {
		fmt.Printf("  keys/LIST (avg):    %d\n", stats.keysRead.Load()/ok)
	}
	fmt.Println("----------------------------------------------------")

	reporter.Report(stormElapsed)
	return ctx.Err()
}

// doOneList performs a single logical LIST with retries. Each attempt uses a fresh
// connection with a unique User-Agent (liststorm-<pod>-<req>-<attempt>). The
// latency recorded on success is that of the successful attempt.
func doOneList(ctx context.Context, cfg Config, reporter *Reporter, stats *listStormStats, podID, reqID int) {
	for attempt := 1; attempt <= cfg.ListStormMaxRetries; attempt++ {
		if ctx.Err() != nil {
			return
		}
		stats.attempts.Add(1)
		ua := fmt.Sprintf("liststorm-%d-%d-%d", podID, reqID, attempt)

		start := time.Now()
		attemptCtx, cancel := context.WithTimeout(ctx, cfg.ListStormAttemptTimeout)
		keys, bytes, err := listOnce(attemptCtx, cfg, ua, stats)
		cancel()
		if err == nil {
			stats.success.Add(1)
			stats.keysRead.Add(int64(keys))
			stats.bytesRead.Add(bytes)
			if attempt > 1 {
				stats.retries.Add(int64(attempt - 1))
			}
			reporter.Record(OpList, time.Since(start))
			return
		}

		reporter.RecordError(OpList)
		// Linear backoff: attempt * step.
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Duration(attempt) * cfg.ListStormBackoffStep):
		}
	}
	stats.failed.Add(1)
}

// listOnce opens a fresh client (unique User-Agent), performs one full-namespace
// LIST over the prefix (chunked into pages when ListStormPageLimit > 0, discarding
// each page to bound memory), and closes the client. Returns keys and bytes read.
func listOnce(ctx context.Context, cfg Config, userAgent string, stats *listStormStats) (int, int64, error) {
	tlsCfg, err := buildTLSConfig(cfg.TLS)
	if err != nil {
		return 0, 0, err
	}
	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   cfg.Endpoints,
		DialTimeout: 10 * time.Second,
		TLS:         tlsCfg,
		DialOptions: []grpc.DialOption{grpc.WithUserAgent(userAgent)},
	})
	if err != nil {
		return 0, 0, err
	}
	defer cli.Close()
	stats.conns.Add(1)

	prefix := cfg.ListStormPrefix

	// Count-only: a single count request over the prefix (no rows, minimal bytes).
	if cfg.ListStormCountOnly {
		resp, gerr := cli.Get(ctx, prefix, clientv3.WithPrefix(), clientv3.WithCountOnly())
		if gerr != nil {
			return 0, 0, gerr
		}
		stats.responses.Add(1)
		stats.responseKeys.Add(resp.Count)
		return int(resp.Count), 0, nil
	}

	// Unchunked: a single Get returns the whole namespace in one response.
	if cfg.ListStormPageLimit <= 0 {
		opts := []clientv3.OpOption{clientv3.WithPrefix()}
		if cfg.ListStormKeysOnly {
			opts = append(opts, clientv3.WithKeysOnly())
		}
		resp, gerr := cli.Get(ctx, prefix, opts...)
		if gerr != nil {
			return 0, 0, gerr
		}
		var bytes int64
		for _, kv := range resp.Kvs {
			bytes += int64(len(kv.Key) + len(kv.Value))
		}
		stats.responses.Add(1)
		stats.responseKeys.Add(int64(len(resp.Kvs)))
		stats.responseBytes.Add(bytes)
		return len(resp.Kvs), bytes, nil
	}

	// Chunked: page through [prefix, prefixEnd) on this one connection, discarding
	// each page so peak memory is one page rather than the whole namespace.
	rangeEnd := clientv3.GetPrefixRangeEnd(prefix)
	fetch := func(ctx context.Context, startKey string) (int, int64, []byte, bool, error) {
		opts := []clientv3.OpOption{
			clientv3.WithRange(rangeEnd),
			clientv3.WithLimit(int64(cfg.ListStormPageLimit)),
		}
		if cfg.ListStormKeysOnly {
			opts = append(opts, clientv3.WithKeysOnly())
		}
		resp, gerr := cli.Get(ctx, startKey, opts...)
		if gerr != nil {
			return 0, 0, nil, false, gerr
		}
		var b int64
		var last []byte
		for _, kv := range resp.Kvs {
			b += int64(len(kv.Key) + len(kv.Value))
			last = kv.Key
		}
		return len(resp.Kvs), b, last, resp.More, nil
	}
	return pageList(ctx, fetch, prefix, func(n int, bytes int64) {
		stats.responses.Add(1)
		stats.responseKeys.Add(int64(n))
		stats.responseBytes.Add(bytes)
	})
}

func validateListStormConfig(cfg Config, totalKeys int) error {
	if cfg.ListStormPods <= 0 || cfg.ListStormReqsPerPod <= 0 {
		return errors.New("pods and requests per pod must be positive")
	}
	if cfg.ListStormMaxRetries <= 0 {
		return errors.New("max retries must be positive")
	}
	if cfg.ListStormPageLimit < 0 || cfg.ListStormInflight < 0 {
		return errors.New("page limit and inflight limit cannot be negative")
	}
	if cfg.ListStormBackoffStep < 0 {
		return errors.New("backoff step cannot be negative")
	}
	if cfg.ListStormAttemptTimeout <= 0 || cfg.ListStormTotalTimeout <= 0 {
		return errors.New("attempt and total timeouts must be positive")
	}
	if cfg.ListStormPrefix == "" || totalKeys <= 0 || cfg.ValueSize <= 0 {
		return errors.New("prefix, key count, and value size must be non-zero")
	}
	return nil
}

func verifyListStormDataset(ctx context.Context, clients []*clientv3.Client, cfg Config, totalKeys int) error {
	if len(clients) == 0 {
		return errors.New("no clients available for dataset verification")
	}
	resp, err := clients[0].Get(ctx, cfg.ListStormPrefix, clientv3.WithPrefix(), clientv3.WithLimit(16))
	if err != nil {
		return fmt.Errorf("failed to sample liststorm dataset: %w", err)
	}
	if resp.Count != int64(totalKeys) {
		return fmt.Errorf("liststorm dataset contains %d keys, want %d", resp.Count, totalKeys)
	}
	if len(resp.Kvs) == 0 {
		return errors.New("liststorm dataset sample is empty")
	}
	for _, kv := range resp.Kvs {
		if len(kv.Value) != cfg.ValueSize {
			return fmt.Errorf("liststorm key %q has %d-byte value, want %d", kv.Key, len(kv.Value), cfg.ValueSize)
		}
	}
	return nil
}

// pageFn fetches one LIST page starting at (and including) startKey. It returns the
// number of kv pairs in the page, their total byte size, the last key seen (nil for
// an empty page), whether more pages remain, and any error.
type pageFn func(ctx context.Context, startKey string) (n int, bytes int64, lastKey []byte, more bool, err error)

type pageProgressFn func(n int, bytes int64)

// pageList drives a chunked LIST to completion: it repeatedly fetches pages,
// advancing the start key past the last key of each page, until the server reports
// no more pages (or returns an empty page). Pages are not retained.
func pageList(ctx context.Context, fetch pageFn, startKey string, progress pageProgressFn) (int, int64, error) {
	var keys int
	var bytes int64
	for {
		n, b, last, more, err := fetch(ctx, startKey)
		if err != nil {
			return keys, bytes, err
		}
		keys += n
		bytes += b
		if progress != nil {
			progress(n, b)
		}
		if !more || n == 0 {
			break
		}
		startKey = nextKey(last)
	}
	return keys, bytes, nil
}

// nextKey returns the smallest key strictly greater than k (k followed by a 0 byte),
// used as the exclusive continue point for the next LIST page.
func nextKey(k []byte) string {
	nk := make([]byte, len(k)+1)
	copy(nk, k)
	nk[len(k)] = 0
	return string(nk)
}

// populateListStorm CAS-creates totalKeys keys (cm-<i>) under cfg.ListStormPrefix
// with cfg.ValueSize-byte values, distributed across the given client pool at
// cfg.QPS with cfg.Concurrency goroutines.
func populateListStorm(ctx context.Context, clients []*clientv3.Client, cfg Config, totalKeys int, reporter *Reporter) (int, error) {
	if len(clients) == 0 {
		return 0, errors.New("no clients for populate")
	}
	value := makeValue(cfg.ValueSize, cfg.ValueEntropy)

	var limiter *rate.Limiter
	if cfg.QPS > 0 {
		limiter = rate.NewLimiter(rate.Limit(cfg.QPS), cfg.QPS)
	}
	conc := cfg.Concurrency
	if conc <= 0 {
		conc = 500
	}
	sem := make(chan struct{}, conc)
	var wg sync.WaitGroup
	var created atomic.Int64

	startTime := time.Now()
	lastReport := startTime
	for i := 0; i < totalKeys; i++ {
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
			el := time.Since(startTime)
			r := float64(i) / el.Seconds()
			eta := time.Duration(float64(totalKeys-i)/r) * time.Second
			fmt.Printf("    [populate] %d/%d keys (%.0f keys/s, ETA %s)\n", i, totalKeys, r, eta.Round(time.Second))
		}

		sem <- struct{}{}
		wg.Add(1)
		key := fmt.Sprintf("%scm-%d", cfg.ListStormPrefix, i)
		go func(key string, idx int) {
			defer wg.Done()
			defer func() { <-sem }()
			cli := clients[idx%len(clients)]
			start := time.Now()
			_, err := cli.Txn(ctx).
				If(clientv3.Compare(clientv3.CreateRevision(key), "=", 0)).
				Then(clientv3.OpPut(key, string(value))).
				Commit()
			if err != nil {
				reporter.RecordError(OpTxn)
				return
			}
			reporter.Record(OpTxn, time.Since(start))
			created.Add(1)
		}(key, i)
	}
	wg.Wait()
	return int(created.Load()), nil
}
