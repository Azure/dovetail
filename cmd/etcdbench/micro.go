// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package main

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// MicroConfig holds the parameters for --mode=micro. Micro workloads isolate a
// single hot path (CAS txn, linearizable Get, paginated List, watch delivery,
// watch creation) so before/after comparisons of server changes are
// attributable to that path.
type MicroConfig struct {
	Workload      string        // cas, get, paginate, watchlat, watchcreate
	Concurrency   []int         // concurrency sweep (cas, get)
	StepDuration  time.Duration // measured duration per sweep step
	Warmup        time.Duration // unmeasured warm-up per sweep step
	Keys          int           // working-set keys (cas, get, paginate)
	ValueSize     int           // value bytes
	Prefix        string        // benchmark-owned key prefix
	Serializable  bool          // get: issue serializable instead of linearizable reads
	PreloadRevs   int           // cas: writes issued before measuring (advances revisions)
	CASWatches    int           // cas: nested prefix watches matching every written key
	PageLimit     int           // paginate: page size
	Iterations    int           // paginate: full lists; watchcreate: creates
	IdlePrefixes  int           // watchlat: watched prefixes that receive no writes
	WriteQPS      int           // watchlat: writes per second on the active prefix
	Stalled       int           // watchlat: paused watchers on the active prefix during measurement
	JSONOut       string        // optional path for machine-readable results
	Label         string        // free-form label copied into results
	WatchersPerOp int           // watchcreate: concurrent create workers
	SeedOnly      bool          // write the workload's dataset and exit
	SkipSeed      bool          // assume the dataset was written by a SeedOnly run
	Shard         int           // this process's shard of a multi-process run (cas, get)
	Shards        int           // processes in the run; 1 when not sharded
	StartAt       time.Time     // when to start measuring; zero to start at once
	Histogram     bool          // include latency histograms in JSON results

	BoundedPreload bool // load only the numbered CAS key ranges

	// revs holds every key's ModRevision under Prefix, loaded before a cas
	// run starts so workers need not read a key before first updating it.
	revs map[string]int64
}

// shards returns the number of processes sharing the run, at least 1.
func (mc MicroConfig) shards() int { return max(mc.Shards, 1) }

// keyCount returns the working-set size of a cas run: every worker of every
// shard owns at least one key.
func (mc MicroConfig) keyCount() int {
	return max(mc.Keys, slices.Max(mc.Concurrency)*mc.shards())
}

// MicroResult is one measured step of a micro workload.
type MicroResult struct {
	Label       string             `json:"label,omitempty"`
	Workload    string             `json:"workload"`
	Metric      string             `json:"metric"`
	Concurrency int                `json:"concurrency"`
	Ops         int64              `json:"ops"`
	TotalOps    int64              `json:"total_ops"` // includes unmeasured warm-up ops
	Errors      int64              `json:"errors"`
	Seconds     float64            `json:"seconds"`
	Throughput  float64            `json:"throughput"`
	P50Ms       float64            `json:"p50_ms"`
	P90Ms       float64            `json:"p90_ms"`
	P99Ms       float64            `json:"p99_ms"`
	MaxMs       float64            `json:"max_ms"`
	Extra       map[string]float64 `json:"extra,omitempty"`
	// Histogram holds the measured latencies (--micro-histogram) so results
	// of several processes can be merged.
	Histogram *MicroHistogram `json:"histogram,omitempty"`
}

func parseConcurrencyList(s string) ([]int, error) {
	var out []int
	for part := range strings.SplitSeq(s, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		n, err := strconv.Atoi(part)
		if err != nil || n <= 0 {
			return nil, fmt.Errorf("invalid concurrency %q", part)
		}
		out = append(out, n)
	}
	if len(out) == 0 {
		return nil, errors.New("empty concurrency list")
	}
	return out, nil
}

// latencies is a goroutine-safe latency sample collector.
type latencies struct {
	mu      sync.Mutex
	samples []time.Duration
	errs    atomic.Int64
	total   atomic.Int64 // successful ops including warm-up, for server-side per-op ratios
}

func (l *latencies) add(d time.Duration) {
	l.mu.Lock()
	l.samples = append(l.samples, d)
	l.mu.Unlock()
}

func (l *latencies) result(workload, metric string, concurrency int, elapsed time.Duration) MicroResult {
	l.mu.Lock()
	defer l.mu.Unlock()
	s := slices.Clone(l.samples)
	slices.Sort(s)
	ms := func(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }
	r := MicroResult{
		Workload:    workload,
		Metric:      metric,
		Concurrency: concurrency,
		Ops:         int64(len(s)),
		Errors:      l.errs.Load(),
		Seconds:     elapsed.Seconds(),
		TotalOps:    max(l.total.Load(), int64(len(s))),
	}
	if elapsed > 0 {
		r.Throughput = float64(len(s)) / elapsed.Seconds()
	}
	if len(s) > 0 {
		r.P50Ms = ms(percentile(s, 50))
		r.P90Ms = ms(percentile(s, 90))
		r.P99Ms = ms(percentile(s, 99))
		r.MaxMs = ms(s[len(s)-1])
	}
	r.Histogram = newMicroHistogram(s)
	return r
}

// openMatchingWatches opens n prefix watches on successively shorter
// prefixes of prefix, so every key under it matches all n patterns, and
// drains them until the returned stop is called.
func openMatchingWatches(ctx context.Context, watchClients []*clientv3.Client, prefix string, n int) (func(), error) {
	if n > len(prefix) {
		return nil, fmt.Errorf("--micro-cas-watches %d exceeds the %d prefixes of %q", n, len(prefix), prefix)
	}
	watchCtx, cancel := context.WithCancel(clientv3.WithRequireLeader(ctx))
	var wg sync.WaitGroup
	for i := range n {
		ch := watchClients[i%len(watchClients)].Watch(watchCtx, prefix[:len(prefix)-i], clientv3.WithPrefix(), clientv3.WithCreatedNotify())
		created, ok := <-ch
		if !ok || created.Err() != nil || !created.Created {
			cancel()
			wg.Wait()
			return nil, fmt.Errorf("watch %q was not created: %v", prefix[:len(prefix)-i], created.Err())
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range ch {
			}
		}()
	}
	fmt.Printf("micro/cas: %d matching prefix watches\n", n)
	return func() { cancel(); wg.Wait() }, nil
}

func microKey(prefix string, i int) string {
	return fmt.Sprintf("%s%08d", prefix, i)
}

// microSeed writes the dataset a workload expects. It runs as a separate
// --micro-seed-only invocation so server-side statistics can be reset between
// seeding and measurement.
func microSeed(ctx context.Context, clients []*clientv3.Client, mc MicroConfig) error {
	switch mc.Workload {
	case "cas":
		fmt.Printf("micro/cas: seeding %d keys under %s\n", mc.keyCount(), mc.Prefix)
		if err := seedKeys(ctx, clients, mc.Prefix, mc.keyCount(), mc.ValueSize); err != nil {
			return err
		}
		if mc.PreloadRevs > 0 {
			fmt.Printf("micro/cas: preloading %d revisions\n", mc.PreloadRevs)
			return seedKeys(ctx, clients, mc.Prefix+"preload/", mc.PreloadRevs, 64)
		}
		return nil
	case "get", "paginate":
		fmt.Printf("micro/%s: seeding %d keys under %s\n", mc.Workload, mc.Keys, mc.Prefix)
		return seedKeys(ctx, clients, mc.Prefix, mc.Keys, mc.ValueSize)
	default:
		return nil
	}
}

func runMicro(ctx context.Context, clients, watchClients []*clientv3.Client, mc MicroConfig) error {
	if !mc.SkipSeed {
		if err := microSeed(ctx, clients, mc); err != nil {
			return err
		}
	}
	if mc.SeedOnly {
		return nil
	}
	if mc.Workload == "cas" {
		// Before the start time, so every shard measures the same window.
		var revs map[string]int64
		var err error
		if mc.BoundedPreload {
			revs, err = loadSeededRevisions(ctx, clients[0], mc.Prefix, mc.keyCount())
		} else {
			revs, err = loadRevisions(ctx, clients[0], mc.Prefix)
		}
		if err != nil {
			return err
		}
		mc.revs = revs
	}
	if !mc.StartAt.IsZero() {
		if err := waitUntil(ctx, mc.StartAt); err != nil {
			return err
		}
	}
	var (
		results []MicroResult
		err     error
	)
	switch mc.Workload {
	case "cas":
		results, err = microCAS(ctx, clients, watchClients, mc)
	case "get":
		results, err = microGet(ctx, clients, mc)
	case "paginate":
		results, err = microPaginate(ctx, clients, mc)
	case "watchlat":
		results, err = microWatchLatency(ctx, clients, watchClients, mc)
	case "watchcreate":
		results, err = microWatchCreate(ctx, clients, watchClients, mc)
	default:
		return fmt.Errorf("unknown micro workload %q (valid: cas, get, paginate, watchlat, watchcreate)", mc.Workload)
	}
	if err != nil {
		return err
	}
	for i := range results {
		results[i].Label = mc.Label
		if !mc.Histogram {
			results[i].Histogram = nil
		}
		r := results[i]
		fmt.Printf("%-12s %-14s c=%-4d ops=%-8d err=%-4d %9.1f/s  p50=%7.2fms p90=%7.2fms p99=%7.2fms max=%7.2fms",
			r.Workload, r.Metric, r.Concurrency, r.Ops, r.Errors, r.Throughput, r.P50Ms, r.P90Ms, r.P99Ms, r.MaxMs)
		for _, k := range slices.Sorted(func(yield func(string) bool) {
			for k := range r.Extra {
				if !yield(k) {
					return
				}
			}
		}) {
			fmt.Printf(" %s=%.2f", k, r.Extra[k])
		}
		fmt.Println()
	}
	if mc.JSONOut != "" {
		data, err := json.MarshalIndent(results, "", "  ")
		if err != nil {
			return fmt.Errorf("failed to marshal results: %w", err)
		}
		if err := os.WriteFile(mc.JSONOut, data, 0o644); err != nil {
			return fmt.Errorf("failed to write results: %w", err)
		}
	}
	return nil
}

// loadSeededRevisions bounds both ends of each request so Range does not
// count the entire remaining prefix on each page. The final exclusive bound
// must not be microKey(prefix, 100000000): that sorts before the last
// eight-digit key. Only the numbered keys written by seedKeys are in scope.
func loadSeededRevisions(ctx context.Context, cli *clientv3.Client, prefix string, n int) (map[string]int64, error) {
	if n < 1 || n > 100_000_000 {
		return nil, fmt.Errorf("bounded CAS preload requires 1 to 100000000 keys, got %d", n)
	}
	const page = 10_000
	revs := make(map[string]int64, n)
	for first := 0; first < n; first += page {
		end := min(first+page, n)
		resp, err := cli.Get(ctx, microKey(prefix, first), clientv3.WithRange(microKey(prefix, end-1)+"\x00"),
			clientv3.WithKeysOnly(), clientv3.WithLimit(page))
		if err != nil {
			return nil, fmt.Errorf("failed to load CAS revisions [%d,%d): %w", first, end, err)
		}
		if resp.More || len(resp.Kvs) != end-first {
			return nil, fmt.Errorf("incomplete CAS seed [%d,%d): got %d keys, more=%t", first, end, len(resp.Kvs), resp.More)
		}
		for _, kv := range resp.Kvs {
			revs[string(kv.Key)] = kv.ModRevision
		}
	}
	return revs, nil
}

// loadRevisions returns the ModRevision of every key under prefix, read with
// a paginated keys-only list, as a Kubernetes client knows them from its
// informer cache.
func loadRevisions(ctx context.Context, cli *clientv3.Client, prefix string) (map[string]int64, error) {
	const page = 10000
	revs := make(map[string]int64)
	end := clientv3.GetPrefixRangeEnd(prefix)
	for key := prefix; ; {
		resp, err := cli.Get(ctx, key, clientv3.WithRange(end), clientv3.WithKeysOnly(),
			clientv3.WithLimit(page))
		if err != nil {
			return nil, fmt.Errorf("failed to list revisions under %s: %w", prefix, err)
		}
		for _, kv := range resp.Kvs {
			revs[string(kv.Key)] = kv.ModRevision
		}
		if !resp.More || len(resp.Kvs) == 0 {
			return revs, nil
		}
		key = string(resp.Kvs[len(resp.Kvs)-1].Key) + "\x00"
	}
}

// seedKeys writes keys [0,n) under prefix using bounded parallelism.
func seedKeys(ctx context.Context, clients []*clientv3.Client, prefix string, n, valueSize int) error {
	value := string(makeValue(valueSize, "prng"))
	var (
		next    atomic.Int64
		wg      sync.WaitGroup
		firstMu sync.Mutex
		first   error
	)
	workers := min(256, max(1, n))
	for w := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			cli := clients[w%len(clients)]
			for {
				i := int(next.Add(1) - 1)
				if i >= n || ctx.Err() != nil {
					return
				}
				if _, err := cli.Put(ctx, microKey(prefix, i), value); err != nil {
					firstMu.Lock()
					if first == nil {
						first = fmt.Errorf("seed put %d: %w", i, err)
					}
					firstMu.Unlock()
					return
				}
			}
		}()
	}
	wg.Wait()
	return first
}

// sweep runs worker at each concurrency level for warmup+step. Samples are
// recorded only while measuring is set. Each worker gets its own index for
// key partitioning; workers exit when their context is cancelled. Results
// report the concurrency of the whole run: with n shards, each level runs on
// every shard.
func sweep(ctx context.Context, mc MicroConfig, workload, metric string, worker func(ctx context.Context, idx, concurrency int, lat *latencies, measuring *atomic.Bool)) []MicroResult {
	var results []MicroResult
	for _, c := range mc.Concurrency {
		if ctx.Err() != nil {
			break
		}
		lat := &latencies{}
		var measuring atomic.Bool
		stepCtx, cancel := context.WithCancel(ctx)
		var wg sync.WaitGroup
		for i := range c {
			wg.Add(1)
			go func() {
				defer wg.Done()
				// Each RPC derives a cancelable context from the one it
				// is given, which adds and removes a child under that
				// context's mutex. Sharing stepCtx across thousands of
				// workers serializes every call on one lock, so each
				// worker gets its own child; cancelling stepCtx still
				// ends them all.
				workerCtx, workerCancel := context.WithCancel(stepCtx)
				defer workerCancel()
				worker(workerCtx, i, c, lat, &measuring)
			}()
		}
		select {
		case <-time.After(mc.Warmup):
		case <-ctx.Done():
		}
		measuring.Store(true)
		start := time.Now()
		select {
		case <-time.After(mc.StepDuration):
		case <-ctx.Done():
		}
		measuring.Store(false)
		elapsed := time.Since(start)
		cancel()
		wg.Wait()
		results = append(results, lat.result(workload, metric, c*mc.shards(), elapsed))
	}
	return results
}

// microCAS issues Kubernetes-shaped optimistic updates:
// Txn(If ModRevision(k)==rev).Then(Put k).Else(Get k). Each worker owns a
// disjoint key slice, across shards too, so the compare normally succeeds.
func microCAS(ctx context.Context, clients, watchClients []*clientv3.Client, mc MicroConfig) ([]MicroResult, error) {
	keys := mc.keyCount()
	value := string(makeValue(mc.ValueSize, "prng"))
	// The watches belong to the whole run, so only the first shard opens them.
	if mc.CASWatches > 0 && mc.Shard == 0 {
		stop, err := openMatchingWatches(ctx, watchClients, mc.Prefix, mc.CASWatches)
		if err != nil {
			return nil, err
		}
		defer stop()
	}
	return sweep(ctx, mc, "cas", "txn", func(ctx context.Context, idx, c int, lat *latencies, measuring *atomic.Bool) {
		cli := clients[idx%len(clients)]
		// Worker g = shard*c+idx of the run's c*shards workers owns keys g,
		// g+c*shards, g+2*c*shards, ...
		total, g := c*mc.shards(), mc.Shard*c+idx
		owned := make([]string, 0, keys/total+1)
		for k := g; k < keys; k += total {
			owned = append(owned, microKey(mc.Prefix, k))
		}
		revs := make(map[string]int64, len(owned))
		for _, k := range owned {
			if rev, ok := mc.revs[k]; ok {
				revs[k] = rev
			}
		}
		for i := 0; ctx.Err() == nil; i++ {
			key := owned[i%len(owned)]
			rev, ok := revs[key]
			if !ok {
				resp, err := cli.Get(ctx, key)
				if err != nil || len(resp.Kvs) == 0 {
					continue
				}
				rev = resp.Kvs[0].ModRevision
			}
			start := time.Now()
			resp, err := cli.Txn(ctx).
				If(clientv3.Compare(clientv3.ModRevision(key), "=", rev)).
				Then(clientv3.OpPut(key, value)).
				Else(clientv3.OpGet(key)).
				Commit()
			d := time.Since(start)
			if err != nil {
				if ctx.Err() == nil && measuring.Load() {
					lat.errs.Add(1)
				}
				delete(revs, key)
				continue
			}
			lat.total.Add(1)
			if measuring.Load() {
				lat.add(d)
			}
			if resp.Succeeded {
				revs[key] = resp.Header.Revision
			} else {
				delete(revs, key)
			}
		}
	}), nil
}

// microGet issues single-key Gets on random keys from the working set.
func microGet(ctx context.Context, clients []*clientv3.Client, mc MicroConfig) ([]MicroResult, error) {
	metric := "get_linearizable"
	var opts []clientv3.OpOption
	if mc.Serializable {
		metric = "get_serializable"
		opts = append(opts, clientv3.WithSerializable())
	}
	return sweep(ctx, mc, "get", metric, func(ctx context.Context, idx, c int, lat *latencies, measuring *atomic.Bool) {
		cli := clients[idx%len(clients)]
		// Seeded by the worker's index in the whole run so shards read
		// different key sequences.
		rng := rand.New(rand.NewPCG(uint64(mc.Shard*c+idx), 0x5eed))
		for ctx.Err() == nil {
			key := microKey(mc.Prefix, rng.IntN(mc.Keys))
			start := time.Now()
			_, err := cli.Get(ctx, key, opts...)
			d := time.Since(start)
			if err == nil {
				lat.total.Add(1)
			}
			if !measuring.Load() {
				continue
			}
			if err != nil {
				if ctx.Err() == nil {
					lat.errs.Add(1)
				}
				continue
			}
			lat.add(d)
		}
	}), nil
}

// microPaginate performs full paginated Lists the way the Kubernetes
// apiserver does: the first page at the latest revision, subsequent pages
// pinned to the first page's revision and started at the continue key.
func microPaginate(ctx context.Context, clients []*clientv3.Client, mc MicroConfig) ([]MicroResult, error) {
	cli := clients[0]
	end := clientv3.GetPrefixRangeEnd(mc.Prefix)
	first, rest, full := &latencies{}, &latencies{}, &latencies{}
	var pagesTotal, keysTotal int64
	start := time.Now()
	for it := 0; it < mc.Iterations && ctx.Err() == nil; it++ {
		listStart := time.Now()
		key := mc.Prefix
		var rev int64
		ok := true
		for page := 0; ; page++ {
			opts := []clientv3.OpOption{clientv3.WithRange(end), clientv3.WithLimit(int64(mc.PageLimit))}
			if rev != 0 {
				opts = append(opts, clientv3.WithRev(rev))
			}
			pStart := time.Now()
			resp, err := cli.Get(ctx, key, opts...)
			d := time.Since(pStart)
			if err != nil {
				full.errs.Add(1)
				ok = false
				break
			}
			if page == 0 {
				first.add(d)
				rev = resp.Header.Revision
			} else {
				rest.add(d)
			}
			pagesTotal++
			keysTotal += int64(len(resp.Kvs))
			if !resp.More || len(resp.Kvs) == 0 {
				break
			}
			key = string(resp.Kvs[len(resp.Kvs)-1].Key) + "\x00"
		}
		if ok {
			full.add(time.Since(listStart))
		}
	}
	elapsed := time.Since(start)
	fr := full.result("paginate", "full_list", 1, elapsed)
	fr.Extra = map[string]float64{"pages": float64(pagesTotal), "keys": float64(keysTotal)}
	return []MicroResult{
		fr,
		first.result("paginate", "first_page", 1, elapsed),
		rest.result("paginate", "continue_page", 1, elapsed),
	}, nil
}

// microWatchLatency measures commit-to-delivery latency on one active prefix
// while IdlePrefixes other prefixes are watched but receive no writes. Values
// carry the send timestamp so latency is measured in one process clock.
func microWatchLatency(ctx context.Context, clients, watchClients []*clientv3.Client, mc MicroConfig) ([]MicroResult, error) {
	wctx, cancel := context.WithCancel(ctx)
	defer cancel()
	for i := range mc.IdlePrefixes {
		wc := watchClients[i%len(watchClients)]
		ch := wc.Watch(wctx, fmt.Sprintf("%sidle/%04d/", mc.Prefix, i), clientv3.WithPrefix(), clientv3.WithPrevKV(), clientv3.WithCreatedNotify())
		select {
		case <-ch:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		go func() {
			for range ch { //nolint:revive // drain until wctx is cancelled
			}
		}()
	}
	active := mc.Prefix + "active/"
	ch := watchClients[0].Watch(wctx, active, clientv3.WithPrefix(), clientv3.WithPrevKV(), clientv3.WithCreatedNotify())
	select {
	case <-ch:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	fmt.Printf("micro/watchlat: %d idle prefixes + 1 active (%d stalled watchers), %d writes/s\n", mc.IdlePrefixes, mc.Stalled, mc.WriteQPS)

	delivery, writes := &latencies{}, &latencies{}
	var measuring atomic.Bool
	var events atomic.Int64
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for resp := range ch {
			now := time.Now()
			for _, ev := range resp.Events {
				if len(ev.Kv.Value) < 8 {
					continue
				}
				sent := time.Unix(0, int64(binary.BigEndian.Uint64(ev.Kv.Value)))
				if measuring.Load() {
					delivery.add(now.Sub(sent))
					events.Add(1)
				}
			}
		}
	}()

	pad := makeValue(max(mc.ValueSize, 8), "prng")
	interval := time.Second / time.Duration(max(mc.WriteQPS, 1))
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	warmEnd := time.Now().Add(mc.Warmup)
	stop := warmEnd.Add(mc.StepDuration)
	var start time.Time
	cli := clients[0]
	for i := 0; ; i++ {
		if !measuring.Load() && time.Now().After(warmEnd) {
			measuring.Store(true)
			start = time.Now()
			if mc.Stalled > 0 {
				go pauseWatchers(wctx, watchClients, active, mc.Stalled)
			}
		}
		if time.Now().After(stop) || ctx.Err() != nil {
			break
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
		}
		val := slices.Clone(pad)
		now := time.Now()
		binary.BigEndian.PutUint64(val, uint64(now.UnixNano()))
		_, err := cli.Put(ctx, microKey(active, i%64), string(val))
		if err == nil {
			writes.total.Add(1)
		}
		if measuring.Load() {
			if err != nil {
				writes.errs.Add(1)
			} else {
				writes.add(time.Since(now))
			}
		}
	}
	elapsed := time.Since(start)
	// Allow in-flight events to arrive before closing the watch.
	time.Sleep(time.Second)
	measuring.Store(false)
	cancel()
	wg.Wait()
	dr := delivery.result("watchlat", "delivery", 1, elapsed)
	dr.Extra = map[string]float64{"idle_prefixes": float64(mc.IdlePrefixes), "stalled_watchers": float64(mc.Stalled)}
	return []MicroResult{dr, writes.result("watchlat", "put", 1, elapsed)}, nil
}

// microWatchCreate measures watch-create latency (until the Created response)
// for prefixes that are already watched, as in an apiserver reconnect storm.
func microWatchCreate(ctx context.Context, clients, watchClients []*clientv3.Client, mc MicroConfig) ([]MicroResult, error) {
	wctx, cancel := context.WithCancel(ctx)
	defer cancel()
	const prefixes = 8
	for i := range prefixes {
		p := fmt.Sprintf("%screate/%02d/", mc.Prefix, i)
		ch := watchClients[0].Watch(wctx, p, clientv3.WithPrefix(), clientv3.WithCreatedNotify())
		select {
		case <-ch:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		go func() {
			for range ch { //nolint:revive // drain until wctx is cancelled
			}
		}()
	}
	lat := &latencies{}
	var next atomic.Int64
	var wg sync.WaitGroup
	start := time.Now()
	for w := range max(mc.WatchersPerOp, 1) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			wc := watchClients[w%len(watchClients)]
			for {
				i := int(next.Add(1) - 1)
				if i >= mc.Iterations || ctx.Err() != nil {
					return
				}
				p := fmt.Sprintf("%screate/%02d/", mc.Prefix, i%prefixes)
				t0 := time.Now()
				ch := wc.Watch(wctx, p, clientv3.WithPrefix(), clientv3.WithPrevKV(), clientv3.WithCreatedNotify())
				select {
				case resp, ok := <-ch:
					if !ok || resp.Err() != nil || !resp.Created {
						lat.errs.Add(1)
						continue
					}
					lat.add(time.Since(t0))
				case <-ctx.Done():
					return
				}
				go func() {
					for range ch { //nolint:revive // drain until wctx is cancelled
					}
				}()
			}
		}()
	}
	wg.Wait()
	elapsed := time.Since(start)
	return []MicroResult{lat.result("watchcreate", "create", max(mc.WatchersPerOp, 1), elapsed)}, nil
}

// pauseWatchers models clients that stop reading (GC pause, CPU starvation,
// network stall) on the measured pattern. Each round opens n watch streams
// that never read; the server fills their buffers and ends them with its
// send timeout, and the next round starts. Streams use other connections
// than the measured watch so only server-side effects show.
func pauseWatchers(ctx context.Context, watchClients []*clientv3.Client, prefix string, n int) {
	create := &pb.WatchCreateRequest{Key: []byte(prefix), RangeEnd: []byte(clientv3.GetPrefixRangeEnd(prefix))}
	for {
		roundCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
		for i := range n {
			conn := watchClients[(i+1)%len(watchClients)].ActiveConnection()
			stream, err := pb.NewWatchClient(conn).Watch(roundCtx)
			if err == nil {
				err = stream.Send(&pb.WatchRequest{RequestUnion: &pb.WatchRequest_CreateRequest{CreateRequest: create}})
			}
			if err != nil && ctx.Err() == nil {
				fmt.Fprintf(os.Stderr, "micro/watchlat: paused watch: %v\n", err)
			}
		}
		<-roundCtx.Done()
		cancel()
		if ctx.Err() != nil {
			return
		}
	}
}
