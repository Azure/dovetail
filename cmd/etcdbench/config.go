// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package main

import (
	"errors"
	"fmt"
	"time"
)

// Config holds all benchmark workload parameters.
type Config struct {
	// Connection
	Endpoints []string
	TLS       TLSConfig

	// Workload sizing (mirrors CL2 parameters)
	Namespaces  int // Number of namespace prefixes (default 100)
	KeysPerNS   int // Keys per namespace (default 1500 → 150K total)
	ValueSize   int // Average value size in bytes (default 2048)
	WatchCount  int // Number of logical watch subscriptions (default 10000)
	Concurrency int // Number of writer goroutines (default 500)
	QPS         int // Target operations per second (default 5000)
	LeaseCount  int // Number of leases to maintain (default 5000)
	LeaseTTL    int // Lease TTL in seconds (default 10)

	WatchStreamMode     string        // multiplexed (one Watcher per client) or physical (one per subscription)
	WatchScope          string        // namespace (one resource/namespace prefix) or cluster (one resource prefix)
	WatchStartupTimeout time.Duration // Deadline for all creation acknowledgements, not watch lifetime
	WatchStaleAfter     time.Duration // Observational response-age threshold; never cancels a watch

	// Lease-update mode (--mode=lease): S5 Scenario E "lease update throughput".
	// One goroutine per Lease object optimistically renews spec.renewTime on a
	// jittered interval (mirrors kubelet lease renew), sweeping across lease counts.
	LeaseSizes         string        // CSV of lease-count tiers to sweep (default "5000,15000,50000,80000")
	LeaseRenewInterval time.Duration // Per-lease renew interval (default 10s)
	LeaseRenewJitter   float64       // Jitter factor applied to the renew interval (default 0.04)
	LeaseRetries       int           // Immediate optimistic-update attempts per renew (default 5)
	LeaseStagger       time.Duration // Window over which per-lease goroutines start (default 60s)
	ChurnRatio         int           // Update-to-create ratio (default 4, meaning 4 updates per create)
	RangeQPS           int           // Range/list queries per second (default 500)
	RangePrefixN       int           // Number of prefixes to list (default 10)
	ReaderConcurrency  int           // Max concurrent reader goroutines (default 10)

	// Dataset shape controls (additive; defaults preserve legacy behavior).
	KeyLength    int    // If >0, pad keys to this byte length. 0 = natural length.
	ValueEntropy string // "random" (default), "prng", or "compressible".
	Resources    string // CSV "pods:60,events:15,..." weights; empty = default K8s mix.

	// List-storm mode (--mode=liststorm): many independent clients each performing
	// a full-namespace LIST, each on its own fresh connection (and a fresh
	// connection per retry), simulating a thundering herd of listers (e.g. Cilium
	// agents) hitting the API server simultaneously.
	ListStormPods           int           // Number of "lister pods" (default 500)
	ListStormReqsPerPod     int           // Concurrent LIST goroutines per pod (default 10)
	ListStormMaxRetries     int           // Max attempts per LIST (default 100)
	ListStormBackoffStep    time.Duration // Linear backoff step: sleep = attempt*step (default 100ms)
	ListStormPrefix         string        // Key prefix listed (default configmaps namespace)
	ListStormPageLimit      int           // Page size for alternate chunked LIST; 0 = canonical single unbounded Get
	ListStormInflight       int           // Global cap on concurrent in-flight LISTs; 0 = unbounded (default 0)
	ListStormAttemptTimeout time.Duration // Timeout for each LIST attempt (default 5m)
	ListStormTotalTimeout   time.Duration // Timeout for the complete storm (default 30m)
	ListStormSkipPopulate   bool          // If true, do not populate the dataset (reuse existing keys)
	ListStormCountOnly      bool          // If true, issue count-only LISTs (minimal bytes; isolates server from network)
	ListStormKeysOnly       bool          // If true, issue keys-only LISTs (no values; ~10x less network)

	// Slow-watch mode (--mode=slowwatch): fixed-rate and paused consumers sharing
	// one watched prefix with a fast control watcher.
	SlowWatchPrefix        string        // Benchmark-owned watched key prefix
	SlowWatchKeys          int           // Number of keys updated in a ring
	SlowWatchFastWatchers  int           // Number of unrestricted control watchers
	SlowWatchSlowWatchers  int           // Number of throttled/paused watchers
	SlowWatchConsumeQPS    int           // Events consumed per second by each slow watcher; 0 = unrestricted
	SlowWatchPauseAfter    time.Duration // Delay before the first complete pause; 0 = no pauses
	SlowWatchPauseDuration time.Duration // Duration of each complete pause
	SlowWatchPauseInterval time.Duration // Interval between pause starts; 0 = one-shot pause
	SlowWatchDrainTimeout  time.Duration // Time allowed for watchers to catch up after writes stop

	// Duration
	WarmupDuration   time.Duration // Duration of warm-up phase
	SteadyDuration   time.Duration // Duration of steady-state phase
	CooldownDuration time.Duration // Duration of cooldown/delete phase
	ProgressInterval time.Duration // How often to print progress
}

// TLSConfig holds TLS connection parameters.
type TLSConfig struct {
	CertFile   string
	KeyFile    string
	CAFile     string
	SkipVerify bool
}

// DefaultConfig returns a configuration matching a 5000-node CL2 benchmark pattern.
func DefaultConfig() Config {
	return Config{
		Endpoints:               []string{"localhost:2379"},
		Namespaces:              100,
		KeysPerNS:               1500,
		ValueSize:               2048,
		WatchCount:              10000,
		WatchStreamMode:         "multiplexed",
		WatchScope:              "namespace",
		WatchStartupTimeout:     60 * time.Second,
		WatchStaleAfter:         30 * time.Second,
		Concurrency:             500,
		QPS:                     5000,
		LeaseCount:              5000,
		LeaseTTL:                10,
		LeaseSizes:              "5000,15000,50000,80000",
		LeaseRenewInterval:      10 * time.Second,
		LeaseRenewJitter:        0.04,
		LeaseRetries:            5,
		LeaseStagger:            60 * time.Second,
		ChurnRatio:              4,
		RangeQPS:                500,
		RangePrefixN:            10,
		ReaderConcurrency:       10,
		KeyLength:               0,
		ValueEntropy:            entropyRandom,
		Resources:               "",
		ListStormPods:           500,
		ListStormReqsPerPod:     10,
		ListStormMaxRetries:     100,
		ListStormBackoffStep:    100 * time.Millisecond,
		ListStormPrefix:         "/registry/configmaps/dovetail-bench-list/",
		ListStormPageLimit:      0,
		ListStormInflight:       0,
		ListStormAttemptTimeout: 5 * time.Minute,
		ListStormTotalTimeout:   30 * time.Minute,
		SlowWatchPrefix:         "/registry/slowwatch/dovetail-bench/",
		SlowWatchKeys:           10000,
		SlowWatchFastWatchers:   1,
		SlowWatchSlowWatchers:   1,
		SlowWatchConsumeQPS:     2000,
		SlowWatchPauseAfter:     0,
		SlowWatchPauseDuration:  5 * time.Second,
		SlowWatchPauseInterval:  0,
		SlowWatchDrainTimeout:   2 * time.Minute,
		WarmupDuration:          2 * time.Minute,
		SteadyDuration:          10 * time.Minute,
		CooldownDuration:        2 * time.Minute,
		ProgressInterval:        10 * time.Second,
	}
}

func validateWatchConfig(cfg Config) error {
	if cfg.WatchCount < 0 {
		return errors.New("--watches must be non-negative")
	}
	if cfg.WatchStreamMode != "multiplexed" && cfg.WatchStreamMode != "physical" {
		return fmt.Errorf("--watch-stream-mode must be multiplexed or physical (got %q)", cfg.WatchStreamMode)
	}
	if cfg.WatchScope != "namespace" && cfg.WatchScope != "cluster" {
		return fmt.Errorf("--watch-scope must be namespace or cluster (got %q)", cfg.WatchScope)
	}
	if cfg.WatchScope == "namespace" && cfg.Namespaces <= 0 {
		return errors.New("--namespaces must be positive for --watch-scope=namespace")
	}
	if cfg.WatchStartupTimeout <= 0 {
		return errors.New("--watch-startup-timeout must be positive")
	}
	if cfg.WatchStaleAfter <= 0 {
		return errors.New("--watch-stale-after must be positive")
	}
	return nil
}
