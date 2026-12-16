// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

// etcdbench is a load testing tool that simulates the etcd operation patterns of a
// large Kubernetes cluster under ClusterLoader2 (CL2) benchmark conditions.
//
// It exercises an etcd-compatible server (etcd or Dovetail) directly using the etcd
// client v3 API, without requiring a Kubernetes API server, kubelets, or controllers.
//
// The workload pattern mirrors what a 5000-node K8s cluster generates:
//   - Bulk key creation via Txn CAS (simulating object creation)
//   - High-rate CAS updates (simulating controller reconciliation)
//   - Many concurrent watch streams (simulating kubelets + controllers)
//   - Range queries with prefix/limit (simulating LIST operations)
//   - Lease grant + keepalive (simulating node heartbeats)
//
// Usage:
//
//	etcdbench --endpoints=localhost:2379
//	etcdbench --endpoints=dovetail:2379 --keys=150000 --watches=10000 --qps=5000
//	etcdbench --endpoints=host:2379 --cert=cert.pem --key=key.pem --cacert=ca.pem
package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
)

func main() {
	cfg := DefaultConfig()

	// Connection flags
	var endpoints string
	flag.StringVar(&endpoints, "endpoints", "localhost:2379", "Comma-separated etcd endpoints")
	var watchEndpoints string
	flag.StringVar(&watchEndpoints, "watch-endpoints", "", "Comma-separated endpoints for watch clients (default: --endpoints)")
	flag.StringVar(&cfg.TLS.CertFile, "cert", "", "TLS client certificate file")
	flag.StringVar(&cfg.TLS.KeyFile, "key", "", "TLS client key file")
	flag.StringVar(&cfg.TLS.CAFile, "cacert", "", "TLS CA certificate file")
	flag.BoolVar(&cfg.TLS.SkipVerify, "tls-skip-verify", false, "Skip TLS verification")

	// Workload flags
	var totalKeys int
	flag.IntVar(&totalKeys, "keys", cfg.Namespaces*cfg.KeysPerNS, "Total number of keys to create")
	flag.IntVar(&cfg.Namespaces, "namespaces", cfg.Namespaces, "Number of namespace prefixes")
	flag.IntVar(&cfg.ValueSize, "value-size", cfg.ValueSize, "Value size in bytes")
	flag.IntVar(&cfg.WatchCount, "watches", cfg.WatchCount, "Number of logical watch subscriptions (full/delete modes)")
	flag.StringVar(&cfg.WatchStreamMode, "watch-stream-mode", cfg.WatchStreamMode, "full/delete: multiplexed (one shared Watcher per client) or physical (separate Watcher per logical watch)")
	flag.StringVar(&cfg.WatchScope, "watch-scope", cfg.WatchScope, "full/delete: namespace (resource/namespace prefix) or cluster (resource prefix), independent of stream mode")
	flag.DurationVar(&cfg.WatchStartupTimeout, "watch-startup-timeout", cfg.WatchStartupTimeout, "full/delete: time allowed for all watch creation acknowledgements, not watch lifetime")
	flag.DurationVar(&cfg.WatchStaleAfter, "watch-stale-after", cfg.WatchStaleAfter, "full/delete: response-age threshold for observational stale count; never cancels watches or proves disconnection")
	flag.IntVar(&cfg.Concurrency, "concurrency", cfg.Concurrency, "Number of concurrent worker goroutines")
	flag.IntVar(&cfg.QPS, "qps", cfg.QPS, "Target operations per second for writes")
	flag.IntVar(&cfg.LeaseCount, "leases", cfg.LeaseCount, "Number of leases (simulates node heartbeats)")
	flag.IntVar(&cfg.LeaseTTL, "lease-ttl", cfg.LeaseTTL, "Lease TTL in seconds")
	flag.IntVar(&cfg.ChurnRatio, "churn-ratio", cfg.ChurnRatio, "Update-to-create QPS ratio during steady state")
	flag.IntVar(&cfg.RangeQPS, "range-qps", cfg.RangeQPS, "Range/list query rate")
	flag.IntVar(&cfg.ReaderConcurrency, "reader-concurrency", cfg.ReaderConcurrency, "Maximum concurrent reader goroutines")

	// Dataset shape flags
	flag.IntVar(&cfg.KeyLength, "key-length", cfg.KeyLength, "If >0, pad keys to this byte length (default 0 = natural length)")
	flag.StringVar(&cfg.ValueEntropy, "value-entropy", cfg.ValueEntropy, "Value content: random (default), prng (fast deterministic PRNG), or compressible (repeating block — exercises TOAST/LZ4 compression; not K8s-shaped)")
	flag.StringVar(&cfg.Resources, "resources", cfg.Resources, "Comma-separated resource:weight mix, e.g. \"pods:60,events:15\". Empty = default K8s mix. Honored by full and load modes.")

	// Duration flags
	flag.DurationVar(&cfg.SteadyDuration, "duration", cfg.SteadyDuration, "Duration of steady-state phase")
	flag.DurationVar(&cfg.WarmupDuration, "warmup", cfg.WarmupDuration, "Duration of warm-up phase")

	// Mode
	var mode string
	flag.StringVar(&mode, "mode", "full", "Benchmark mode: full (default CL2 simulation), delete (focused delete benchmark), load (write a dataset and exit), liststorm (thundering-herd full-namespace LIST), lease (lease update throughput sweep), slowwatch (slow-consumer watch benchmark), or micro (single hot-path micro workloads)")

	// Clients
	var numClients int
	flag.IntVar(&numClients, "clients", 10, "Number of etcd client connections")

	// List-storm flags (--mode=liststorm)
	flag.IntVar(&cfg.ListStormPods, "liststorm-pods", cfg.ListStormPods, "list-storm: number of lister pods")
	flag.IntVar(&cfg.ListStormReqsPerPod, "liststorm-reqs-per-pod", cfg.ListStormReqsPerPod, "list-storm: concurrent LISTs per pod")
	flag.IntVar(&cfg.ListStormMaxRetries, "liststorm-max-retries", cfg.ListStormMaxRetries, "list-storm: max attempts per LIST")
	flag.DurationVar(&cfg.ListStormBackoffStep, "liststorm-backoff-step", cfg.ListStormBackoffStep, "list-storm: linear backoff step (sleep = attempt*step)")
	flag.StringVar(&cfg.ListStormPrefix, "liststorm-prefix", cfg.ListStormPrefix, "list-storm: key prefix to LIST")
	flag.IntVar(&cfg.ListStormPageLimit, "liststorm-page-limit", cfg.ListStormPageLimit, "list-storm: page size for chunked LIST (0 = single unchunked Get)")
	flag.IntVar(&cfg.ListStormInflight, "liststorm-inflight", cfg.ListStormInflight, "list-storm: global cap on concurrent in-flight LISTs (0 = unbounded)")
	flag.DurationVar(&cfg.ListStormAttemptTimeout, "liststorm-attempt-timeout", cfg.ListStormAttemptTimeout, "list-storm: timeout for each LIST attempt")
	flag.DurationVar(&cfg.ListStormTotalTimeout, "liststorm-total-timeout", cfg.ListStormTotalTimeout, "list-storm: timeout for the complete storm")
	flag.BoolVar(&cfg.ListStormSkipPopulate, "liststorm-skip-populate", cfg.ListStormSkipPopulate, "list-storm: reuse existing dataset instead of populating")
	flag.BoolVar(&cfg.ListStormCountOnly, "liststorm-count-only", cfg.ListStormCountOnly, "list-storm: issue count-only LISTs (minimal bytes; isolates server from network)")
	flag.BoolVar(&cfg.ListStormKeysOnly, "liststorm-keys-only", cfg.ListStormKeysOnly, "list-storm: issue keys-only LISTs (no values; ~10x less network)")

	// Lease-update flags (--mode=lease): S5 Scenario E lease update throughput
	flag.StringVar(&cfg.LeaseSizes, "lease-sizes", cfg.LeaseSizes, "lease: CSV of lease-count tiers to sweep (ignored if -leases is set explicitly)")
	flag.DurationVar(&cfg.LeaseRenewInterval, "lease-renew-interval", cfg.LeaseRenewInterval, "lease: per-lease renew interval")
	flag.Float64Var(&cfg.LeaseRenewJitter, "lease-renew-jitter", cfg.LeaseRenewJitter, "lease: jitter factor applied to the renew interval")
	flag.IntVar(&cfg.LeaseRetries, "lease-retries", cfg.LeaseRetries, "lease: immediate optimistic-update attempts per renew")
	flag.DurationVar(&cfg.LeaseStagger, "lease-stagger", cfg.LeaseStagger, "lease: window over which per-lease renew goroutines start")

	// Slow-watch flags (--mode=slowwatch)
	flag.StringVar(&cfg.SlowWatchPrefix, "slowwatch-prefix", cfg.SlowWatchPrefix, "slowwatch: benchmark-owned watched key prefix")
	flag.IntVar(&cfg.SlowWatchKeys, "slowwatch-keys", cfg.SlowWatchKeys, "slowwatch: number of keys updated in a ring")
	flag.IntVar(&cfg.SlowWatchFastWatchers, "slowwatch-fast-watchers", cfg.SlowWatchFastWatchers, "slowwatch: number of unrestricted control watchers")
	flag.IntVar(&cfg.SlowWatchSlowWatchers, "slowwatch-slow-watchers", cfg.SlowWatchSlowWatchers, "slowwatch: number of throttled or paused watchers")
	flag.IntVar(&cfg.SlowWatchConsumeQPS, "slowwatch-consume-qps", cfg.SlowWatchConsumeQPS, "slowwatch: events consumed per second by each slow watcher (0 = unrestricted)")
	flag.DurationVar(&cfg.SlowWatchPauseAfter, "slowwatch-pause-after", cfg.SlowWatchPauseAfter, "slowwatch: delay before first complete pause (0 = no pauses)")
	flag.DurationVar(&cfg.SlowWatchPauseDuration, "slowwatch-pause-duration", cfg.SlowWatchPauseDuration, "slowwatch: duration of each complete pause")
	flag.DurationVar(&cfg.SlowWatchPauseInterval, "slowwatch-pause-interval", cfg.SlowWatchPauseInterval, "slowwatch: interval between pause starts (0 = one-shot pause)")
	flag.DurationVar(&cfg.SlowWatchDrainTimeout, "slowwatch-drain-timeout", cfg.SlowWatchDrainTimeout, "slowwatch: catch-up time allowed after writes stop")

	// Micro flags (--mode=micro)
	var micro MicroConfig
	var microConcurrency string
	flag.StringVar(&micro.Workload, "micro-workload", "cas", "micro: workload (cas, get, paginate, rangecompare, watchlat, watchcreate)")
	flag.StringVar(&microConcurrency, "micro-concurrency", "1,16,64,256", "micro: CSV concurrency sweep (cas, get, rangecompare)")
	flag.DurationVar(&micro.StepDuration, "micro-step-duration", 20*time.Second, "micro: measured duration per step")
	flag.DurationVar(&micro.Warmup, "micro-warmup", 3*time.Second, "micro: unmeasured warm-up per step")
	flag.BoolVar(&micro.BoundedPreload, "micro-cas-bounded-preload", false, "micro/cas: load seeded revisions in bounded key ranges before the timed step")
	flag.IntVar(&micro.Keys, "micro-keys", 10000, "micro: working-set keys (cas, get, paginate, rangecompare)")
	flag.IntVar(&micro.ValueSize, "micro-value-size", 1024, "micro: value size in bytes")
	flag.StringVar(&micro.Prefix, "micro-prefix", "/registry/micro/", "micro: benchmark-owned key prefix")
	flag.BoolVar(&micro.Serializable, "micro-serializable", false, "micro/get: serializable instead of linearizable reads")
	flag.IntVar(&micro.PreloadRevs, "micro-preload-revisions", 0, "micro/cas: revisions to write before measuring")
	flag.IntVar(&micro.CASWatches, "micro-cas-watches", 0, "micro/cas: nested prefix watches matching every written key (opened by shard 0 only)")
	flag.IntVar(&micro.PageLimit, "micro-page-limit", 500, "micro/paginate and rangecompare: page size")
	flag.IntVar(&micro.Iterations, "micro-iterations", 20, "micro: full lists per step (paginate, rangecompare) or creates (watchcreate)")
	flag.IntVar(&micro.IdlePrefixes, "micro-idle-prefixes", 100, "micro/watchlat: watched prefixes receiving no writes")
	flag.IntVar(&micro.WriteQPS, "micro-write-qps", 50, "micro/watchlat: writes per second on the active prefix")
	flag.IntVar(&micro.Stalled, "micro-stalled-watchers", 0, "micro/watchlat: watchers on the active prefix that stop reading during measurement")
	flag.IntVar(&micro.WatchersPerOp, "micro-create-workers", 16, "micro/watchcreate: concurrent create workers")
	flag.StringVar(&micro.JSONOut, "micro-json", "", "micro: write results as JSON to this path")
	flag.BoolVar(&micro.SeedOnly, "micro-seed-only", false, "micro: write the workload dataset and exit")
	flag.BoolVar(&micro.SkipSeed, "micro-skip-seed", false, "micro: skip dataset writes (dataset from a prior --micro-seed-only run)")
	flag.StringVar(&micro.Label, "micro-label", "", "micro: label copied into results")
	var microShard string
	var microStartAt int64
	flag.StringVar(&microShard, "micro-shard", "", "micro: i/n to run shard i of a run split across n etcdbench processes; concurrency is per process (cas, get)")
	flag.Int64Var(&microStartAt, "micro-start-at", 0, "micro: unix time in seconds to start measuring, so sharded processes run in step (0: at once)")
	flag.BoolVar(&micro.Histogram, "micro-histogram", false, "micro: include latency histograms in --micro-json results for merging across processes")
	var rangeCompare rangeCompareConfig
	flag.StringVar(&rangeCompare.mode, "micro-range-mode", "unary", "micro/rangecompare: unary, paginated, stream, or stream-merge")
	flag.StringVar(&rangeCompare.profile, "micro-range-profile", "full", "micro/rangecompare: full, keys-only, or count-only")
	flag.Int64Var(&rangeCompare.limit, "micro-range-limit", 0, "micro/rangecompare: total returned key limit (0 = unbounded; not for count-only)")
	flag.Int64Var(&rangeCompare.revision, "micro-range-revision", 0, "micro/rangecompare: fixed read revision (0 = latest; positive requires --micro-skip-seed)")
	flag.IntVar(&rangeCompare.maxRecv, "micro-range-max-recv-bytes", 64<<20, "micro/rangecompare: per-message gRPC receive limit for every mode")
	flag.DurationVar(&rangeCompare.timeout, "micro-range-timeout", 30*time.Second, "micro/rangecompare: deadline for one complete list")
	var crash CrashConfig
	flag.StringVar(&crash.Log, "crash-log", "", "crash-write/crash-verify: log of attempted and acknowledged writes")
	flag.StringVar(&crash.Prefix, "crash-prefix", "/registry/crash/", "crash-write: key prefix")
	flag.IntVar(&crash.Workers, "crash-workers", 32, "crash-write: concurrent writers")
	flag.DurationVar(&crash.Duration, "crash-duration", 60*time.Second, "crash-write: how long to keep writing")
	var gap WatchGapConfig
	flag.StringVar(&gap.Prefix, "watchgap-prefix", "/registry/watchgap/", "watchgap: key prefix (a new sub-prefix per round)")
	flag.IntVar(&gap.Rounds, "watchgap-rounds", 100, "watchgap: rounds, each registering a new watch pattern")
	flag.IntVar(&gap.Writers, "watchgap-writers", 16, "watchgap: concurrent writers per round")
	flag.DurationVar(&gap.WriteFor, "watchgap-write-for", 600*time.Millisecond, "watchgap: write duration per round")
	flag.DurationVar(&gap.WatchAfter, "watchgap-watch-after", 200*time.Millisecond, "watchgap: create the watch this long into the round")
	flag.DurationVar(&gap.DrainWithin, "watchgap-drain", 2*time.Second, "watchgap: time allowed for delivery after writes stop")

	flag.Parse()
	if err := startPprof(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	if err := validateWatchConfig(cfg); err != nil {
		fmt.Fprintf(os.Stderr, "invalid watch configuration: %v\n", err)
		os.Exit(2)
	}
	if numClients <= 0 {
		fmt.Fprintln(os.Stderr, "--clients must be positive")
		os.Exit(2)
	}

	if mode == "micro" {
		c, err := parseConcurrencyList(microConcurrency)
		if err != nil {
			fmt.Fprintf(os.Stderr, "invalid --micro-concurrency: %v\n", err)
			os.Exit(2)
		}
		micro.Concurrency = c
		if micro.Shard, micro.Shards, err = parseMicroShard(microShard); err != nil {
			fmt.Fprintf(os.Stderr, "invalid --micro-shard: %v\n", err)
			os.Exit(2)
		}
		if micro.Shards > 1 && micro.Workload != "cas" && micro.Workload != "get" {
			fmt.Fprintln(os.Stderr, "micro: --micro-shard supports only the cas and get workloads")
			os.Exit(2)
		}
		if microStartAt != 0 {
			micro.StartAt = time.Unix(microStartAt, 0)
		}
		if micro.Workload != "rangecompare" && (micro.Keys <= 0 || micro.PageLimit <= 0 || micro.Iterations <= 0 || micro.WriteQPS <= 0 || micro.StepDuration <= 0) {
			fmt.Fprintln(os.Stderr, "micro: keys, page-limit, iterations, write-qps and step-duration must be positive")
			os.Exit(2)
		}
	}

	// Resolve endpoints
	cfg.Endpoints = strings.Split(endpoints, ",")
	if mode == "micro" && micro.Workload == "rangecompare" {
		if err := rangeCompare.validate(micro, cfg.Endpoints); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(2)
		}
		ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
		defer cancel()
		if err := rangeCompare.run(ctx, cfg, micro, numClients); err != nil && !errors.Is(err, context.Canceled) {
			fmt.Fprintf(os.Stderr, "benchmark failed: %v\n", err)
			os.Exit(1)
		}
		return
	}

	// Apply delete-mode defaults for flags the user didn't explicitly set.
	if mode == "delete" {
		explicitFlags := map[string]bool{}
		flag.Visit(func(f *flag.Flag) { explicitFlags[f.Name] = true })
		if !explicitFlags["keys"] {
			totalKeys = 10000
		}
		if !explicitFlags["watches"] {
			cfg.WatchCount = 10
		}
		if !explicitFlags["concurrency"] {
			cfg.Concurrency = 100
		}
		if !explicitFlags["qps"] {
			cfg.QPS = 0 // unlimited — measure max throughput
		}
		if !explicitFlags["value-size"] {
			cfg.ValueSize = 256
		}
		if !explicitFlags["namespaces"] {
			cfg.Namespaces = 100
		}
	}

	// Apply list-storm defaults (scenario: 150k ConfigMaps x 1024B) for flags the
	// user didn't explicitly set.
	if mode == "liststorm" {
		explicitFlags := map[string]bool{}
		flag.Visit(func(f *flag.Flag) { explicitFlags[f.Name] = true })
		if !explicitFlags["keys"] {
			totalKeys = 150000
		}
		if !explicitFlags["value-size"] {
			cfg.ValueSize = 1024
		}
		if err := validateListStormConfig(cfg, totalKeys); err != nil {
			fmt.Fprintf(os.Stderr, "invalid liststorm configuration: %v\n", err)
			os.Exit(2)
		}
	}

	// Apply lease-mode defaults for flags the user didn't explicitly set. The
	// steady-state phase drives how long each tier renews; the report uses 100m
	// but the default is kept short for quick local runs.
	if mode == "lease" {
		explicitFlags := map[string]bool{}
		flag.Visit(func(f *flag.Flag) { explicitFlags[f.Name] = true })
		if !explicitFlags["duration"] {
			cfg.SteadyDuration = 2 * time.Minute
		}
	}

	if mode == "slowwatch" {
		if err := validateSlowWatchConfig(cfg); err != nil {
			fmt.Fprintf(os.Stderr, "invalid slowwatch configuration: %v\n", err)
			os.Exit(2)
		}
	}

	// Compute KeysPerNS from total keys
	if cfg.Namespaces > 0 {
		cfg.KeysPerNS = totalKeys / cfg.Namespaces
	}

	// Validate dataset-shape flags before opening any client connections.
	if err := validateEntropy(cfg.ValueEntropy); err != nil {
		fmt.Fprintf(os.Stderr, "invalid flag: %v\n", err)
		os.Exit(2)
	}
	if _, err := parseResourceMix(cfg.Resources); err != nil {
		fmt.Fprintf(os.Stderr, "invalid --resources: %v\n", err)
		os.Exit(2)
	}
	if err := validateKeyLength(cfg, resourceBatches(cfg, totalKeys)); err != nil {
		fmt.Fprintf(os.Stderr, "invalid --key-length: %v\n", err)
		os.Exit(2)
	}

	// Create multiple client connections to distribute load
	fmt.Printf("Connecting to %v...\n", cfg.Endpoints)
	clients, err := createClients(cfg, numClients)
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to create etcd clients: %v\n", err)
		os.Exit(1)
	}
	defer func() {
		for _, c := range clients {
			c.Close()
		}
	}()
	fmt.Printf("Created %d write client connections\n", numClients)

	// Create separate client pool for watches to avoid starving write operations.
	// Watch streams are long-lived and can saturate gRPC connections.
	watchCfg := cfg
	if watchEndpoints != "" {
		watchCfg.Endpoints = strings.Split(watchEndpoints, ",")
		fmt.Printf("Watch clients connect to %v\n", watchCfg.Endpoints)
	}
	watchClients, err := createClients(watchCfg, numClients)
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to create watch clients: %v\n", err)
		os.Exit(1)
	}
	defer func() {
		for _, c := range watchClients {
			c.Close()
		}
	}()
	fmt.Printf("Created %d watch client connections\n", numClients)

	// Create separate client pool for readers to isolate range/list traffic from
	// write and watch traffic. This avoids benchmark-induced queueing artifacts.
	readerClients, err := createClients(cfg, 10)
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to create reader clients: %v\n", err)
		os.Exit(1)
	}
	defer func() {
		for _, c := range readerClients {
			c.Close()
		}
	}()
	fmt.Printf("Created %d reader client connections\n", 10)

	// Setup context with signal handling
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigCh
		fmt.Println("\nReceived interrupt, shutting down gracefully...")
		cancel()
	}()

	// Run the benchmark
	reporter := NewReporter()
	switch mode {
	case "delete":
		bench := NewDeleteBench(clients, watchClients, cfg, reporter)
		if err := bench.Run(ctx); err != nil && err != context.Canceled {
			fmt.Fprintf(os.Stderr, "benchmark failed: %v\n", err)
			os.Exit(1)
		}
	case "full":
		runner := NewRunner(clients, watchClients, readerClients, cfg, reporter)
		if err := runner.Run(ctx); err != nil && err != context.Canceled {
			fmt.Fprintf(os.Stderr, "benchmark failed: %v\n", err)
			os.Exit(1)
		}
	case "load":
		if err := runLoad(ctx, clients, cfg, reporter); err != nil && err != context.Canceled {
			fmt.Fprintf(os.Stderr, "benchmark failed: %v\n", err)
			os.Exit(1)
		}
	case "liststorm":
		if err := runListStorm(ctx, clients, cfg, totalKeys, reporter); err != nil && err != context.Canceled {
			fmt.Fprintf(os.Stderr, "benchmark failed: %v\n", err)
			os.Exit(1)
		}
	case "lease":
		explicitLeases := false
		flag.Visit(func(f *flag.Flag) {
			if f.Name == "leases" {
				explicitLeases = true
			}
		})
		if err := runLease(ctx, clients, cfg, explicitLeases); err != nil && err != context.Canceled {
			fmt.Fprintf(os.Stderr, "benchmark failed: %v\n", err)
			os.Exit(1)
		}
	case "slowwatch":
		if err := runSlowWatch(ctx, clients, watchClients, cfg, reporter); err != nil && err != context.Canceled {
			fmt.Fprintf(os.Stderr, "benchmark failed: %v\n", err)
			os.Exit(1)
		}
	case "micro":
		if err := runMicro(ctx, clients, watchClients, micro); err != nil && err != context.Canceled {
			fmt.Fprintf(os.Stderr, "benchmark failed: %v\n", err)
			os.Exit(1)
		}
	case "watchgap":
		if err := runWatchGap(ctx, clients, watchClients, gap); err != nil {
			fmt.Fprintf(os.Stderr, "watchgap failed: %v\n", err)
			os.Exit(1)
		}
	case "crash-write":
		if err := runCrashWrite(ctx, clients, crash); err != nil {
			fmt.Fprintf(os.Stderr, "crash-write failed: %v\n", err)
			os.Exit(1)
		}
	case "crash-verify":
		if err := runCrashVerify(ctx, clients, crash); err != nil {
			fmt.Fprintf(os.Stderr, "crash-verify failed: %v\n", err)
			os.Exit(1)
		}
	default:
		fmt.Fprintf(os.Stderr, "unknown mode: %s (valid: full, delete, load, liststorm, lease, slowwatch, micro)\n", mode)
		os.Exit(1)
	}
}

func createClients(cfg Config, count int) ([]*clientv3.Client, error) {
	if count <= 0 {
		return nil, errors.New("client count must be positive")
	}
	tlsCfg, err := buildTLSConfig(cfg.TLS)
	if err != nil {
		return nil, fmt.Errorf("failed to build TLS config: %w", err)
	}

	clients := make([]*clientv3.Client, 0, count)
	for i := range count {
		clientCfg := clientv3.Config{
			Endpoints:   cfg.Endpoints,
			DialTimeout: 10 * time.Second,
			TLS:         tlsCfg,
		}

		cli, err := clientv3.New(clientCfg)
		if err != nil {
			// Close already-created clients
			for _, c := range clients {
				c.Close()
			}
			return nil, fmt.Errorf("failed to create client %d: %w", i, err)
		}
		clients = append(clients, cli)
	}

	fmt.Printf("  Connected %d clients to %v\n", count, cfg.Endpoints)
	return clients, nil
}

func buildTLSConfig(cfg TLSConfig) (*tls.Config, error) {
	if cfg.CertFile == "" && cfg.KeyFile == "" && cfg.CAFile == "" {
		if cfg.SkipVerify {
			return &tls.Config{InsecureSkipVerify: true}, nil
		}
		return nil, nil // No TLS
	}

	// Reject partial client-cert config explicitly. Previously this branch
	// silently dropped the client cert when only one of --cert/--key was
	// provided, producing TLS connections with no client certificate — the
	// dovetail server then rejected every RPC with codes.Unauthenticated
	// while the bench loop swallowed the per-call error and appeared to hang.
	if (cfg.CertFile == "") != (cfg.KeyFile == "") {
		return nil, fmt.Errorf("--cert and --key must be provided together (got cert=%q key=%q)", cfg.CertFile, cfg.KeyFile)
	}

	tlsCfg := &tls.Config{
		InsecureSkipVerify: cfg.SkipVerify,
	}

	if cfg.CertFile != "" && cfg.KeyFile != "" {
		cert, err := tls.LoadX509KeyPair(cfg.CertFile, cfg.KeyFile)
		if err != nil {
			return nil, fmt.Errorf("failed to load client cert/key: %w", err)
		}
		tlsCfg.Certificates = []tls.Certificate{cert}
	}

	if cfg.CAFile != "" {
		caCert, err := os.ReadFile(cfg.CAFile)
		if err != nil {
			return nil, fmt.Errorf("failed to read CA file: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(caCert) {
			return nil, errors.New("failed to parse CA certificate")
		}
		tlsCfg.RootCAs = pool
	}

	return tlsCfg, nil
}
