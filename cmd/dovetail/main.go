// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package main

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	_ "net/http/pprof"
	"os"
	"os/signal"
	"runtime"
	"runtime/debug"
	"strings"
	"time"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"

	"github.com/Azure/dovetail/backend"
	postgresbackend "github.com/Azure/dovetail/backend/postgres"
	"github.com/Azure/dovetail/pkg/logger"
	"github.com/Azure/dovetail/server"
	"github.com/Azure/dovetail/server/admin"
)

const (
	// defaultMaxRequestBytes is the default maximum size of any gRPC request
	// body (1.5 MiB). Matches etcd's default for compatibility.
	defaultMaxRequestBytes = 1572864

	// defaultMaxRestoreBytes is the default cap on the total size of an
	// uploaded snapshot during a Restore RPC. 100 GiB is two orders of
	// magnitude larger than any realistic snapshot but small enough to
	// prevent a misbehaving or malicious client from exhausting the host's
	// temporary storage.
	defaultMaxRestoreBytes = 100 * 1024 * 1024 * 1024

	// defaultMaxDeleteRange is the default cap on the number of keys a single
	// DeleteRange operation may remove. Prevents accidental mass-deletion.
	// 0 = unlimited.
	defaultMaxDeleteRange = 100000

	// defaultMaxWatchBatchSize is the maximum number of watch events grouped
	// into a single WatchResponse message. Capping this bounds the size of each
	// assembled response buffer (the dominant allocation under heavy watch load),
	// which directly limits the heap/RSS spike when many streams fan out at once.
	// Raise it via --max-watch-batch-size for higher per-message throughput.
	defaultMaxWatchBatchSize = 100

	// defaultWatcherEventBufferSize is the shipped capacity of each watcher's
	// event channel. It is intentionally lower than the in-code fallback
	// (server.watcherEventChannelBufferSize = 2048) to cut per-watcher memory:
	// at ~80 B/slot, 512 costs ~40 KB/watcher (~0.39 GB at 10k watchers) versus
	// ~160 KB/watcher at 2048. A full channel re-fetches on the next poll rather
	// than dropping events, so a smaller buffer is safe. Raise it for very
	// bursty hot prefixes via --watcher-event-buffer-size.
	defaultWatcherEventBufferSize = 512

	// defaultBlockProfileRate is the nanosecond threshold for block profiling;
	// 0 disables it. Recording unwinds the blocked goroutine's stack, which
	// under heavy write load (100k+ in-flight requests) cost about 3% of CPU
	// even at a 1ms threshold, so it is off unless enabled for debugging.
	defaultBlockProfileRate = 0

	// defaultMutexProfileFraction is the 1-in-N sampling rate for mutex
	// contention profiling; 0 disables it. Off by default for the same reason
	// as block profiling: about 3% of CPU at 1-in-100 under heavy write load.
	defaultMutexProfileFraction = 0

	// defaultGCPercent is the target GC percentage (GOGC): the GC triggers
	// when newly allocated memory reaches this percentage of the live heap
	// after the previous collection (Go's default is 100). Under heavy write
	// load most of Dovetail's GC work is scanning the stacks of in-flight
	// request goroutines, so collecting less often is the largest CPU saving
	// available; the auto-derived --mem-limit bounds the heap that costs.
	defaultGCPercent = 800
)

// Version information set by goreleaser ldflags
var (
	version = "dev"
	commit  = "unknown"
	date    = "unknown"
)

var (
	port                     string
	pprofPort                string
	pprofAddress             string
	certFile                 string
	keyFile                  string
	clientCertAuth           bool
	clientCertExpectedURISAN string
	trustedCAFile            string
	trustedCAKeyFile         string
	// Backend configuration
	backendType            string
	postgresDSN            string
	postgresDSNFile        string
	postgresMaxConnections int32
	// Logging configuration
	jsonLogs bool
	// Request limits
	maxRequestBytes                     int64
	maxDeleteRange                      int64
	maxRestoreBytes                     int64
	maxRangeResponseBytes               int64
	latestDirectRangeMaxInflight        int
	latestDirectRangeEncodedBudgetBytes int64
	canonicalPrefixShadowEnabled        bool
	canonicalPrefixShadowPageSize       int
	canonicalPrefixShadowVerifyInterval string
	// Connection pool tuning
	writePoolMaxConns int32
	writePoolMinConns int32
	readPoolMaxConns  int32
	readPoolMinConns  int32
	readPoolShards    int
	leasePoolMaxConns int32
	leasePoolMinConns int32
	// Batching configuration
	writeBatchSize      int
	writeBatchWaitMs    int
	writeTimerFlushMode bool
	// Leader election configuration
	leaderHeartbeatInterval string
	leaderLeaseTimeout      string
	grpcAddress             string
	// Admin UI configuration
	adminEnabled         bool
	adminMetricsDir      string
	adminMetricsMaxDisk  int64
	pgHealthEnabled      bool
	pgHostMetricsEnabled bool
	// Worker tuning (promoted from env-only)
	writeExecutors        int
	rangeMaxInflight      int
	rangeCountMaxInflight int
	progressInterval      string
	syncCommit            string
	logLevel              string
	// gRPC server tuning (C1)
	slowOperationThresholdFlag      string
	grpcInitialWindowSize           int32
	grpcInitialConnWindowSize       int32
	grpcStreamWorkers               uint32
	grpcMaxConcurrentStreams        uint32
	grpcKeepaliveTime               string
	grpcKeepaliveTimeout            string
	grpcKeepaliveEnforcementMinTime string
	grpcMaxConnectionAge            string
	grpcMaxConnectionAgeGrace       string
	// Command queue tuning (C2)
	writeMaxRetries         int
	writeMaxInflightBatches int
	writeBatchTimeout       string
	writeCommitSkewWindow   int64
	writeCommitSkewMaxWait  string
	// Watch system tuning (C3)
	watcherEventBufferSize       int
	watchSendWorkers             int
	watcherPollInterval          string
	watcherHistoricalTimeout     string
	watcherReplayDeliveryTimeout string
	watchFlushInterval           string
	maxWatchBatchSize            int
	maxReplayConcurrency         int
	watchPoolMaxConns            int
	watchPoolMinConns            int
	watchIndexScanLimit          int
	// Compaction acknowledgement tuning (C4)
	registryHeartbeatInterval string
	registryCleanupInterval   string
	registryTTL               string
	// Revision sequencer tuning (C5)
	sequenceBumpSize        int64
	sequenceBumpThreshold   int64
	watermarkSyncInterval   string
	stuckWatermarkThreshold int64
	stuckWatermarkTimeout   string
	// Compaction tuning (C6)
	compactionInterval string
	compactionGap      int64
	// Notification mode (Postgres LISTEN/NOTIFY)
	notifyMode                   string
	notifyProbeTimeout           string
	notifyPollLeaderInterval     string
	notifyPollWatermarkInterval  string
	notifyPollPatternInterval    string
	notifyPollAckInterval        string
	notifyPollCompactionInterval string
	// Lease management (C7)
	maxLeaseTTL              int64
	maxExpiredLeasesPerCycle int
	// RPC timeouts (C8)
	putTimeout             string
	txnTimeout             string
	rangeRequestTimeout    string
	rangeRequestMaxTimeout string
	// Profiling and logging (C16/C17)
	blockProfileRate     int
	mutexProfileFraction int
	slowRequestLogRate   int
	// GC tuning (C19)
	gcPercent int
	memLimit  int64
	// Connection pool lifetime/health (C9)
	poolMaxConnLifetime       string
	poolMaxConnLifetimeJitter string
	poolMaxConnIdleTime       string
	poolHealthCheckPeriod     string
	writePoolStatementCache   int
	readPoolStatementCache    int
	// Range multiplexer tuning (C10)
	// Key lookup batcher tuning (C11)
	// Event fetch batcher tuning (C14)
	// Pool acquire timeout (defense-in-depth)
	poolAcquireTimeout string
	// Sequencer tuning (C12)
	sequencerBatchSize uint64
	// Maintenance tuning (C14)
	dbSizeQuota       int64
	snapshotChunkSize int
	// PostgreSQL maintenance (C20)
	pgMaintenanceEnabled      bool
	pgMaintenanceInterval     string
	pgVacuumCooldown          string
	pgAnalyzeCooldown         string
	pgReindexCooldown         string
	pgDeadTupleThreshold      int64
	pgDeadTupleRatio          float64
	pgIndexBloatThreshold     float64
	pgVacuumParallelWorkers   int
	pgMaintenanceTimeBudget   string
	pgMaintenanceWindow       string
	pgMaintenanceLogRetention string
	// Compaction tuning (C15)
	revisionBlockSize   int64
	compactionBatchSize int
	compactionWorkMem   string

	compactionStatementTimeout string
	compactionLockTimeout      string
)

// envVarBindings defines the mapping from CLI flag names to environment variables.
// Flags not listed here are handled specially (e.g., postgres-dsn, postgres-dsn-file).
var envVarBindings = []envVarBinding{
	// Network
	{flag: "port", envVar: "DOVETAIL_PORT"},
	{flag: "pprof-port", envVar: "DOVETAIL_PPROF_PORT"},
	{flag: "pprof-address", envVar: "DOVETAIL_PPROF_ADDRESS"},

	// TLS
	{flag: "cert-file", envVar: "DOVETAIL_CERT_FILE"},
	{flag: "key-file", envVar: "DOVETAIL_KEY_FILE"},
	{flag: "client-cert-auth", envVar: "DOVETAIL_CLIENT_CERT_AUTH"},
	{flag: "client-cert-expected-uri-san", envVar: "DOVETAIL_CLIENT_CERT_EXPECTED_URI_SAN"},
	{flag: "trusted-ca-file", envVar: "DOVETAIL_TRUSTED_CA_FILE"},
	{flag: "trusted-ca-key", envVar: "DOVETAIL_TRUSTED_CA_KEY"},

	// Backend
	{flag: "backend", envVar: "DOVETAIL_BACKEND"},

	// Logging
	{flag: "json-logs", envVar: "DOVETAIL_JSON_LOGS"},

	// Request limits
	{flag: "max-request-bytes", envVar: "DOVETAIL_MAX_REQUEST_BYTES"},
	{flag: "max-delete-range", envVar: "DOVETAIL_MAX_DELETE_RANGE"},
	{flag: "max-restore-bytes", envVar: "DOVETAIL_MAX_RESTORE_BYTES"},
	{flag: "max-range-response-bytes", envVar: "DOVETAIL_MAX_RANGE_RESPONSE_BYTES"},
	{flag: "latest-direct-range-max-inflight", envVar: "DOVETAIL_LATEST_DIRECT_RANGE_MAX_INFLIGHT"},
	{flag: "latest-direct-range-encoded-budget-bytes", envVar: "DOVETAIL_LATEST_DIRECT_RANGE_ENCODED_BUDGET_BYTES"},
	{flag: "canonical-prefix-shadow", envVar: "DOVETAIL_CANONICAL_PREFIX_SHADOW"},
	{flag: "canonical-prefix-shadow-page-size", envVar: "DOVETAIL_CANONICAL_PREFIX_SHADOW_PAGE_SIZE"},
	{flag: "canonical-prefix-shadow-verify-interval", envVar: "DOVETAIL_CANONICAL_PREFIX_SHADOW_VERIFY_INTERVAL"},

	// Connection pools
	{flag: "postgres-max-connections", envVar: "DOVETAIL_POSTGRES_MAX_CONNECTIONS"},
	{flag: "write-pool-max-conns", envVar: "DOVETAIL_WRITE_POOL_MAX_CONNS"},
	{flag: "write-pool-min-conns", envVar: "DOVETAIL_WRITE_POOL_MIN_CONNS"},
	{flag: "read-pool-max-conns", envVar: "DOVETAIL_READ_POOL_MAX_CONNS"},
	{flag: "read-pool-min-conns", envVar: "DOVETAIL_READ_POOL_MIN_CONNS"},
	{flag: "read-pool-shards", envVar: "DOVETAIL_READ_POOL_SHARDS"},
	{flag: "lease-pool-max-conns", envVar: "DOVETAIL_LEASE_POOL_MAX_CONNS"},
	{flag: "lease-pool-min-conns", envVar: "DOVETAIL_LEASE_POOL_MIN_CONNS"},

	// Batching
	{flag: "write-batch-size", envVar: "DOVETAIL_WRITE_BATCH_SIZE"},
	{flag: "write-batch-wait-ms", envVar: "DOVETAIL_WRITE_BATCH_WAIT_MS"},
	{flag: "write-flush-mode-timer", envVar: "DOVETAIL_WRITE_FLUSH_MODE_TIMER"},

	// Leader election
	{flag: "leader-heartbeat-interval", envVar: "DOVETAIL_LEADER_HEARTBEAT_INTERVAL"},
	{flag: "leader-lease-timeout", envVar: "DOVETAIL_LEADER_LEASE_TIMEOUT"},
	{flag: "grpc-address", envVar: "DOVETAIL_GRPC_ADDRESS"},

	// Admin UI
	{flag: "admin-ui", envVar: "DOVETAIL_ADMIN_UI"},
	{flag: "admin-metrics-dir", envVar: "DOVETAIL_ADMIN_METRICS_DIR"},
	{flag: "admin-metrics-max-disk", envVar: "DOVETAIL_ADMIN_METRICS_MAX_DISK"},
	{flag: "pg-health-enabled", envVar: "DOVETAIL_PG_HEALTH_ENABLED"},
	{flag: "pg-host-metrics-enabled", envVar: "DOVETAIL_PG_HOST_METRICS_ENABLED"},

	// Worker tuning
	{flag: "write-executors", envVar: "DOVETAIL_WRITE_EXECUTORS"},
	{flag: "range-max-inflight", envVar: "DOVETAIL_RANGE_MAX_INFLIGHT"},
	{flag: "range-count-max-inflight", envVar: "DOVETAIL_RANGE_COUNT_MAX_INFLIGHT"},
	{flag: "progress-interval", envVar: "DOVETAIL_PROGRESS_INTERVAL"},
	{flag: "sync-commit", envVar: "DOVETAIL_SYNC_COMMIT"},
	{flag: "log-level", envVar: "DOVETAIL_LOG_LEVEL"},

	// gRPC server tuning (C1)
	{flag: "slow-operation-threshold", envVar: "DOVETAIL_SLOW_OPERATION_THRESHOLD"},
	{flag: "grpc-initial-window-size", envVar: "DOVETAIL_GRPC_INITIAL_WINDOW_SIZE"},
	{flag: "grpc-initial-conn-window-size", envVar: "DOVETAIL_GRPC_INITIAL_CONN_WINDOW_SIZE"},
	{flag: "grpc-stream-workers", envVar: "DOVETAIL_GRPC_STREAM_WORKERS"},
	{flag: "grpc-max-concurrent-streams", envVar: "DOVETAIL_GRPC_MAX_CONCURRENT_STREAMS"},
	{flag: "grpc-keepalive-time", envVar: "DOVETAIL_GRPC_KEEPALIVE_TIME"},
	{flag: "grpc-keepalive-timeout", envVar: "DOVETAIL_GRPC_KEEPALIVE_TIMEOUT"},
	{flag: "grpc-keepalive-enforcement-min-time", envVar: "DOVETAIL_GRPC_KEEPALIVE_ENFORCEMENT_MIN_TIME"},
	{flag: "grpc-max-connection-age", envVar: "DOVETAIL_GRPC_MAX_CONNECTION_AGE"},
	{flag: "grpc-max-connection-age-grace", envVar: "DOVETAIL_GRPC_MAX_CONNECTION_AGE_GRACE"},

	// Command queue tuning (C2)
	{flag: "write-max-retries", envVar: "DOVETAIL_WRITE_MAX_RETRIES"},
	{flag: "write-max-inflight-batches", envVar: "DOVETAIL_WRITE_MAX_INFLIGHT_BATCHES"},
	{flag: "write-batch-timeout", envVar: "DOVETAIL_WRITE_BATCH_TIMEOUT"},
	{flag: "write-commit-skew-window", envVar: "DOVETAIL_WRITE_COMMIT_SKEW_WINDOW"},
	{flag: "write-commit-skew-max-wait", envVar: "DOVETAIL_WRITE_COMMIT_SKEW_MAX_WAIT"},

	// Watch system tuning (C3)
	{flag: "watcher-event-buffer-size", envVar: "DOVETAIL_WATCHER_EVENT_BUFFER_SIZE"},
	{flag: "watch-send-workers", envVar: "DOVETAIL_WATCH_SEND_WORKERS"},
	{flag: "watcher-poll-interval", envVar: "DOVETAIL_WATCHER_POLL_INTERVAL"},
	{flag: "watcher-historical-timeout", envVar: "DOVETAIL_WATCHER_HISTORICAL_TIMEOUT"},
	{flag: "watcher-replay-delivery-timeout", envVar: "DOVETAIL_WATCHER_REPLAY_DELIVERY_TIMEOUT"},
	{flag: "watch-flush-interval", envVar: "DOVETAIL_WATCH_FLUSH_INTERVAL"},
	{flag: "max-watch-batch-size", envVar: "DOVETAIL_MAX_WATCH_BATCH_SIZE"},
	{flag: "max-replay-concurrency", envVar: "DOVETAIL_MAX_REPLAY_CONCURRENCY"},
	{flag: "watch-pool-max-conns", envVar: "DOVETAIL_WATCH_POOL_MAX_CONNS"},
	{flag: "watch-pool-min-conns", envVar: "DOVETAIL_WATCH_POOL_MIN_CONNS"},
	{flag: "watch-index-scan-limit", envVar: "DOVETAIL_WATCH_INDEX_SCAN_LIMIT"},
	{flag: "watch-index-polling", envVar: "DOVETAIL_WATCH_INDEX_POLLING"}, // deprecated no-op

	// Compaction acknowledgement tuning (C4)
	{flag: "registry-heartbeat-interval", envVar: "DOVETAIL_REGISTRY_HEARTBEAT_INTERVAL"},
	{flag: "registry-cleanup-interval", envVar: "DOVETAIL_REGISTRY_CLEANUP_INTERVAL"},
	{flag: "registry-ttl", envVar: "DOVETAIL_REGISTRY_TTL"},
	{flag: "watch-sync-timeout", envVar: "DOVETAIL_WATCH_SYNC_TIMEOUT"}, // deprecated no-op

	// Revision sequencer tuning (C5)
	{flag: "sequence-bump-size", envVar: "DOVETAIL_SEQUENCE_BUMP_SIZE"},
	{flag: "sequence-bump-threshold", envVar: "DOVETAIL_SEQUENCE_BUMP_THRESHOLD"},
	{flag: "watermark-sync-interval", envVar: "DOVETAIL_WATERMARK_SYNC_INTERVAL"},
	{flag: "stuck-watermark-threshold", envVar: "DOVETAIL_STUCK_WATERMARK_THRESHOLD"},
	{flag: "stuck-watermark-timeout", envVar: "DOVETAIL_STUCK_WATERMARK_TIMEOUT"},

	// Compaction tuning (C6)
	{flag: "compaction-interval", envVar: "DOVETAIL_COMPACTION_INTERVAL"},
	{flag: "compaction-gap", envVar: "DOVETAIL_COMPACTION_GAP"},
	// Postgres notification mode
	{flag: "notify-mode", envVar: "DOVETAIL_NOTIFY_MODE"},
	{flag: "notify-probe-timeout", envVar: "DOVETAIL_NOTIFY_PROBE_TIMEOUT"},
	{flag: "notify-poll-leader-interval", envVar: "DOVETAIL_NOTIFY_POLL_LEADER_INTERVAL"},
	{flag: "notify-poll-watermark-interval", envVar: "DOVETAIL_NOTIFY_POLL_WATERMARK_INTERVAL"},
	{flag: "notify-poll-pattern-interval", envVar: "DOVETAIL_NOTIFY_POLL_PATTERN_INTERVAL"},
	{flag: "notify-poll-ack-interval", envVar: "DOVETAIL_NOTIFY_POLL_ACK_INTERVAL"},
	{flag: "notify-poll-compaction-interval", envVar: "DOVETAIL_NOTIFY_POLL_COMPACTION_INTERVAL"},

	// Lease management (C7)
	{flag: "max-lease-ttl", envVar: "DOVETAIL_MAX_LEASE_TTL"},
	{flag: "max-expired-leases-per-cycle", envVar: "DOVETAIL_MAX_EXPIRED_LEASES_PER_CYCLE"},

	// RPC timeouts (C8)
	{flag: "put-timeout", envVar: "DOVETAIL_PUT_TIMEOUT"},
	{flag: "txn-timeout", envVar: "DOVETAIL_TXN_TIMEOUT"},
	{flag: "range-request-timeout", envVar: "DOVETAIL_RANGE_REQUEST_TIMEOUT"},
	{flag: "range-request-max-timeout", envVar: "DOVETAIL_RANGE_REQUEST_MAX_TIMEOUT"},

	// Profiling and logging (C16/C17)
	{flag: "block-profile-rate", envVar: "DOVETAIL_BLOCK_PROFILE_RATE"},
	{flag: "mutex-profile-fraction", envVar: "DOVETAIL_MUTEX_PROFILE_FRACTION"},
	{flag: "slow-request-log-rate", envVar: "DOVETAIL_SLOW_REQUEST_LOG_RATE"},

	// GC tuning (C19)
	{flag: "gc-percent", envVar: "DOVETAIL_GC_PERCENT"},
	{flag: "mem-limit", envVar: "DOVETAIL_MEM_LIMIT"},

	// Connection pool lifetime/health (C9)
	{flag: "pool-max-conn-lifetime", envVar: "DOVETAIL_POOL_MAX_CONN_LIFETIME"},
	{flag: "pool-max-conn-lifetime-jitter", envVar: "DOVETAIL_POOL_MAX_CONN_LIFETIME_JITTER"},
	{flag: "pool-max-conn-idle-time", envVar: "DOVETAIL_POOL_MAX_CONN_IDLE_TIME"},
	{flag: "pool-health-check-period", envVar: "DOVETAIL_POOL_HEALTH_CHECK_PERIOD"},
	{flag: "write-pool-statement-cache", envVar: "DOVETAIL_WRITE_POOL_STATEMENT_CACHE"},
	{flag: "read-pool-statement-cache", envVar: "DOVETAIL_READ_POOL_STATEMENT_CACHE"},

	// Range multiplexer tuning (C10)

	// Key lookup batcher tuning (C11)

	// Event fetch batcher tuning (C14)

	// Pool acquire timeout (defense-in-depth)
	{flag: "pool-acquire-timeout", envVar: "DOVETAIL_POOL_ACQUIRE_TIMEOUT"},

	// Sequencer tuning (C12)
	{flag: "sequencer-batch-size", envVar: "DOVETAIL_SEQUENCER_BATCH_SIZE"},

	// Maintenance tuning (C14)
	{flag: "db-size-quota", envVar: "DOVETAIL_DB_SIZE_QUOTA"},
	{flag: "snapshot-chunk-size", envVar: "DOVETAIL_SNAPSHOT_CHUNK_SIZE"},

	// PostgreSQL maintenance (C20)
	{flag: "pg-maintenance-enabled", envVar: "DOVETAIL_PG_MAINTENANCE_ENABLED"},
	{flag: "pg-maintenance-interval", envVar: "DOVETAIL_PG_MAINTENANCE_INTERVAL"},
	{flag: "pg-vacuum-cooldown", envVar: "DOVETAIL_PG_VACUUM_COOLDOWN"},
	{flag: "pg-analyze-cooldown", envVar: "DOVETAIL_PG_ANALYZE_COOLDOWN"},
	{flag: "pg-reindex-cooldown", envVar: "DOVETAIL_PG_REINDEX_COOLDOWN"},
	{flag: "pg-dead-tuple-threshold", envVar: "DOVETAIL_PG_DEAD_TUPLE_THRESHOLD"},
	{flag: "pg-dead-tuple-ratio", envVar: "DOVETAIL_PG_DEAD_TUPLE_RATIO"},
	{flag: "pg-index-bloat-threshold", envVar: "DOVETAIL_PG_INDEX_BLOAT_THRESHOLD"},
	{flag: "pg-vacuum-parallel-workers", envVar: "DOVETAIL_PG_VACUUM_PARALLEL_WORKERS"},
	{flag: "pg-maintenance-time-budget", envVar: "DOVETAIL_PG_MAINTENANCE_TIME_BUDGET"},
	{flag: "pg-maintenance-window", envVar: "DOVETAIL_PG_MAINTENANCE_WINDOW"},
	{flag: "pg-maintenance-log-retention", envVar: "DOVETAIL_PG_MAINTENANCE_LOG_RETENTION"},

	// Compaction tuning (C15)
	{flag: "revision-block-size", envVar: "DOVETAIL_REVISION_BLOCK_SIZE"},
	{flag: "compaction-batch-size", envVar: "DOVETAIL_COMPACTION_BATCH_SIZE"},
	{flag: "compaction-work-mem", envVar: "DOVETAIL_COMPACTION_WORK_MEM"},
	{flag: "compaction-statement-timeout", envVar: "DOVETAIL_COMPACTION_STATEMENT_TIMEOUT"},
	{flag: "compaction-lock-timeout", envVar: "DOVETAIL_COMPACTION_LOCK_TIMEOUT"},
}

// envVarBinding maps a cobra flag name to its corresponding environment variable.
type envVarBinding struct {
	flag   string
	envVar string
}

// lookupFlag finds a flag by name, checking both the local and persistent flag
// sets. During Execute(), cobra merges persistent flags into Flags(), but direct
// callers (e.g., tests) may not trigger that merge.
func lookupFlag(cmd *cobra.Command, name string) *pflag.Flag {
	if f := cmd.Flags().Lookup(name); f != nil {
		return f
	}
	return cmd.PersistentFlags().Lookup(name)
}

// ignoredFlagValue is a flag value that accepts and discards any input.
type ignoredFlagValue struct{ value string }

func (v *ignoredFlagValue) String() string     { return v.value }
func (v *ignoredFlagValue) Set(s string) error { v.value = s; return nil }
func (v *ignoredFlagValue) Type() string       { return "string" }

// registerRemovedWatchFlags keeps the flags of the removed watch-index
// polling path (--watch-index-polling, --watch-sync-timeout) registered as
// hidden, deprecated no-ops, so existing command lines and environment
// variables still start the server. Any value is accepted and ignored;
// --watch-index-polling may be given without a value like the former bool.
func registerRemovedWatchFlags(fs *pflag.FlagSet) {
	removed := []struct{ name, noOptDefVal string }{
		{name: "watch-index-polling", noOptDefVal: "true"},
		{name: "watch-sync-timeout"},
	}
	for _, r := range removed {
		f := fs.VarPF(&ignoredFlagValue{}, r.name, "", "Removed; accepted and ignored")
		f.NoOptDefVal = r.noOptDefVal
		// Errors are impossible here: the flag was just registered.
		_ = fs.MarkDeprecated(r.name, "live watches always read kv_events; this flag is ignored")
		_ = fs.MarkHidden(r.name)
	}
}

// resolveEnvVars populates cobra flags from environment variables for any flag
// that was not explicitly set on the command line.
// Precedence: explicit CLI flag > environment variable > compiled default.
func resolveEnvVars(cmd *cobra.Command) error {
	for _, b := range envVarBindings {
		f := lookupFlag(cmd, b.flag)
		if f == nil {
			return fmt.Errorf("bug: flag %q referenced in envVarBindings but not registered", b.flag)
		}
		if f.Changed {
			continue // Explicit CLI flag takes precedence
		}
		v := os.Getenv(b.envVar)
		if v == "" {
			continue // Env var not set, use compiled default
		}
		if err := f.Value.Set(v); err != nil {
			return fmt.Errorf("invalid value %q for environment variable %s: %w", v, b.envVar, err)
		}
		if f.Deprecated != "" {
			fmt.Fprintf(os.Stderr, "Environment variable %s (flag --%s) has been deprecated, %s\n", b.envVar, b.flag, f.Deprecated)
		}
	}
	return nil
}

func configuredFlagSource(cmd *cobra.Command, flagName, envVar string) (bool, string) {
	if f := lookupFlag(cmd, flagName); f != nil && f.Changed {
		return true, "flag"
	}
	if os.Getenv(envVar) != "" {
		return true, "environment"
	}
	return false, "default"
}

func buildPoolSizingOverrides(cmd *cobra.Command) postgresbackend.PoolSizingOverrides {
	writeMaxSet, _ := configuredFlagSource(cmd, "write-pool-max-conns", "DOVETAIL_WRITE_POOL_MAX_CONNS")
	writeMinSet, _ := configuredFlagSource(cmd, "write-pool-min-conns", "DOVETAIL_WRITE_POOL_MIN_CONNS")
	readMaxSet, _ := configuredFlagSource(cmd, "read-pool-max-conns", "DOVETAIL_READ_POOL_MAX_CONNS")
	readMinSet, _ := configuredFlagSource(cmd, "read-pool-min-conns", "DOVETAIL_READ_POOL_MIN_CONNS")
	leaseMaxSet, _ := configuredFlagSource(cmd, "lease-pool-max-conns", "DOVETAIL_LEASE_POOL_MAX_CONNS")
	leaseMinSet, _ := configuredFlagSource(cmd, "lease-pool-min-conns", "DOVETAIL_LEASE_POOL_MIN_CONNS")
	watchMaxSet, _ := configuredFlagSource(cmd, "watch-pool-max-conns", "DOVETAIL_WATCH_POOL_MAX_CONNS")
	watchMinSet, _ := configuredFlagSource(cmd, "watch-pool-min-conns", "DOVETAIL_WATCH_POOL_MIN_CONNS")
	replaySet, _ := configuredFlagSource(cmd, "max-replay-concurrency", "DOVETAIL_MAX_REPLAY_CONCURRENCY")

	return postgresbackend.PoolSizingOverrides{
		WriteMax: postgresbackend.PoolSizeOverride{Value: writePoolMaxConns, Set: writeMaxSet},
		WriteMin: postgresbackend.PoolSizeOverride{Value: writePoolMinConns, Set: writeMinSet},
		ReadMax:  postgresbackend.PoolSizeOverride{Value: readPoolMaxConns, Set: readMaxSet},
		ReadMin:  postgresbackend.PoolSizeOverride{Value: readPoolMinConns, Set: readMinSet},
		LeaseMax: postgresbackend.PoolSizeOverride{Value: leasePoolMaxConns, Set: leaseMaxSet},
		LeaseMin: postgresbackend.PoolSizeOverride{Value: leasePoolMinConns, Set: leaseMinSet},
		WatchMax: postgresbackend.PoolIntOverride{Value: watchPoolMaxConns, Set: watchMaxSet},
		WatchMin: postgresbackend.PoolIntOverride{Value: watchPoolMinConns, Set: watchMinSet},
		Replay:   postgresbackend.PoolIntOverride{Value: maxReplayConcurrency, Set: replaySet},
	}
}

// resolvePostgresDSN resolves the PostgreSQL connection string from all possible
// sources with conflict detection.
//
// Each source is resolved independently via flag > env > default:
//   - DSN string: --postgres-dsn flag > DOVETAIL_POSTGRES_DSN env
//   - DSN file:   --postgres-dsn-file flag > DOVETAIL_POSTGRES_DSN_FILE env
//
// If both a DSN string and DSN file are effectively set, a configuration error
// is returned. Exactly one must be provided.
func resolvePostgresDSN(cmd *cobra.Command) (dsn string, source string, err error) {
	// Resolve effective DSN string: flag > env > empty
	effectiveDSN := postgresDSN
	dsnSource := "flag"
	if effectiveDSN == "" {
		if envDSN := os.Getenv("DOVETAIL_POSTGRES_DSN"); envDSN != "" {
			effectiveDSN = envDSN
			dsnSource = "environment"
		}
	}

	// Resolve effective DSN file: flag > env > empty
	effectiveDSNFile := postgresDSNFile
	dsnFileSource := "flag"
	if effectiveDSNFile == "" {
		if envFile := os.Getenv("DOVETAIL_POSTGRES_DSN_FILE"); envFile != "" {
			effectiveDSNFile = envFile
			dsnFileSource = "environment"
		}
	}

	// Conflict detection: both sources set is an error
	if effectiveDSN != "" && effectiveDSNFile != "" {
		return "", "", fmt.Errorf("conflicting configuration: both postgres DSN (%s) and postgres DSN file (%s) are set; specify exactly one",
			dsnSource, dsnFileSource)
	}

	// Return DSN string if set
	if effectiveDSN != "" {
		return effectiveDSN, dsnSource, nil
	}

	// Read DSN from file if set
	if effectiveDSNFile != "" {
		data, err := os.ReadFile(effectiveDSNFile)
		if err != nil {
			return "", "", fmt.Errorf("failed to read postgres DSN file %q: %w", effectiveDSNFile, err)
		}
		fileDSN := strings.TrimSpace(string(data))
		if fileDSN == "" {
			return "", "", fmt.Errorf("postgres DSN file %q is empty", effectiveDSNFile)
		}
		return fileDSN, "file (" + dsnFileSource + ")", nil
	}

	return "", "", errors.New("postgres DSN required: use --postgres-dsn, --postgres-dsn-file, DOVETAIL_POSTGRES_DSN, or DOVETAIL_POSTGRES_DSN_FILE")
}

func main() {
	rootCmd := &cobra.Command{
		Use:     "dovetail",
		Short:   "Dovetail etcd-compatible server",
		Long:    "Dovetail is an etcd-compatible server backed by PostgreSQL for distributed key-value storage",
		Version: fmt.Sprintf("%s (commit: %s, built: %s)", version, commit, date),
		PersistentPreRunE: func(cmd *cobra.Command, args []string) error {
			// Resolve environment variables into flags before any processing.
			// Precedence: explicit CLI flag > env var > compiled default.
			if err := resolveEnvVars(cmd); err != nil {
				return err
			}

			// Configure logger with request-id as a priority key
			// This runs after flags are parsed so jsonLogs is available
			loggerConfig := &logger.Config{
				Level:        logger.ParseLevel(logLevel),
				Output:       os.Stdout,
				AddSource:    false,
				TimeFormat:   "2006-01-02T15:04:05.000000Z",
				NoColor:      false,                             // Allow colors in terminal
				PriorityKeys: []string{logger.RequestIDKeyName}, // Make requestId appear first in log output
				JSONFormat:   jsonLogs,
			}

			// Create and set the custom logger as default
			customLogger := logger.New(loggerConfig)
			logger.SetDefault(customLogger)

			// Setup signal handler for runtime log level changes
			_ = logger.SetupSignalHandler()

			return nil
		},
		RunE: runServer,
	}

	// Add flags
	rootCmd.Flags().StringVar(&port, "port", "3379", "Port to listen on")
	rootCmd.Flags().StringVar(&pprofPort, "pprof-port", "6060", "Port for pprof server (default: 6060)")
	rootCmd.Flags().StringVar(&pprofAddress, "pprof-address", "localhost", "Address for pprof/admin server to bind to (default: localhost)")
	rootCmd.Flags().StringVar(&certFile, "cert-file", "", "TLS certificate file")
	rootCmd.Flags().StringVar(&keyFile, "key-file", "", "TLS key file")
	rootCmd.Flags().BoolVar(&clientCertAuth, "client-cert-auth", false, "Enable client certificate authentication")
	rootCmd.Flags().StringVar(&clientCertExpectedURISAN, "client-cert-expected-uri-san", "", "Required URI SAN in verified client certificates (requires client certificate authentication)")
	rootCmd.Flags().StringVar(&trustedCAFile, "trusted-ca-file", "", "Trusted CA file for client certificates")
	rootCmd.Flags().StringVar(&trustedCAKeyFile, "trusted-ca-key", "", "Trusted CA private key file (PEM, PKCS8) used to issue intra-cluster peer certificates")

	// Backend flags
	rootCmd.Flags().StringVar(&backendType, "backend", "postgres", "Backend type: postgres")
	rootCmd.Flags().StringVar(&postgresDSN, "postgres-dsn", "", "PostgreSQL connection string (insecure: visible in ps)")
	rootCmd.Flags().StringVar(&postgresDSNFile, "postgres-dsn-file", "", "Path to file containing PostgreSQL connection string")
	rootCmd.Flags().Int32Var(&postgresMaxConnections, "postgres-max-connections", 0, "Total PostgreSQL connections available to this Dovetail instance (0 = detect, then fall back to compiled defaults)")

	// Logging flags
	rootCmd.PersistentFlags().BoolVar(&jsonLogs, "json-logs", false, "Output logs as JSON instead of human-readable format")

	// Request limit flags
	rootCmd.Flags().Int64Var(&maxRequestBytes, "max-request-bytes", defaultMaxRequestBytes, "Maximum size of any request in bytes (default: 1.5 MiB)")
	rootCmd.Flags().Int64Var(&maxDeleteRange, "max-delete-range", defaultMaxDeleteRange, "Maximum keys to delete in a single DeleteRange (0 = unlimited)")
	rootCmd.Flags().Int64Var(&maxRestoreBytes, "max-restore-bytes", defaultMaxRestoreBytes, "Maximum total size in bytes of an uploaded snapshot during a Restore RPC (default: 100 GiB)")
	rootCmd.Flags().Int64Var(&maxRangeResponseBytes, "max-range-response-bytes", 0, "Maximum serialized size in bytes of a unary Range response (0 = unlimited)")

	// Connection pool tuning flags (defaults from postgresbackend.DefaultPoolConfig())
	defaultPool := postgresbackend.DefaultPoolConfig()
	rootCmd.Flags().Int32Var(&writePoolMaxConns, "write-pool-max-conns", defaultPool.WriteMaxConns, "Maximum connections in write pool")
	rootCmd.Flags().Int32Var(&writePoolMinConns, "write-pool-min-conns", defaultPool.WriteMinConns, "Minimum connections in write pool")
	rootCmd.Flags().Int32Var(&readPoolMaxConns, "read-pool-max-conns", defaultPool.ReadMaxConns, "Maximum connections in read pool")
	rootCmd.Flags().Int32Var(&readPoolMinConns, "read-pool-min-conns", defaultPool.ReadMinConns, "Minimum connections in read pool")
	rootCmd.Flags().IntVar(&readPoolShards, "read-pool-shards", 0, "Independent pools the read pool's connections are split across (0 = auto: about one per 32 connections, at least 8 connections each)")
	rootCmd.Flags().Int32Var(&leasePoolMaxConns, "lease-pool-max-conns", postgresbackend.DefaultLeasePoolMaxConns, "Maximum connections in dedicated lease pool (0 = use write pool)")
	rootCmd.Flags().Int32Var(&leasePoolMinConns, "lease-pool-min-conns", postgresbackend.DefaultLeasePoolMinConns, "Minimum connections in dedicated lease pool")

	// Batching configuration flags
	rootCmd.Flags().IntVar(&writeBatchSize, "write-batch-size", 1000, "Maximum commands per write batch")
	rootCmd.Flags().IntVar(&writeBatchWaitMs, "write-batch-wait-ms", 10, "Maximum wait time (ms) before flushing write batch")
	rootCmd.Flags().BoolVar(&writeTimerFlushMode, "write-flush-mode-timer", false, "Intentionally accumulate writes until the batch wait expires")

	// Leader election flags
	rootCmd.Flags().StringVar(&leaderHeartbeatInterval, "leader-heartbeat-interval", "5s", "Interval between leader heartbeats (default: 5s)")
	rootCmd.Flags().StringVar(&leaderLeaseTimeout, "leader-lease-timeout", "15s", "Timeout before leader lease expires (default: 15s)")
	rootCmd.Flags().StringVar(&grpcAddress, "grpc-address", "127.0.0.1:50051", "Address for the internal revision-service gRPC listener (defaults to loopback; override for multi-instance deployments)")

	// Admin UI flags
	rootCmd.Flags().BoolVar(&adminEnabled, "admin-ui", true, "Enable the embedded admin dashboard on the pprof port")
	rootCmd.Flags().StringVar(&adminMetricsDir, "admin-metrics-dir", "/tmp/dovetail-admin-metrics", "Directory for admin metrics storage")
	rootCmd.Flags().Int64Var(&adminMetricsMaxDisk, "admin-metrics-max-disk", 64*1024*1024, "Maximum disk usage for admin metrics store in bytes (default: 64MB)")
	rootCmd.Flags().BoolVar(&pgHealthEnabled, "pg-health-enabled", true, "Enable the PostgreSQL health collector that powers the admin Database tab")
	rootCmd.Flags().BoolVar(&pgHostMetricsEnabled, "pg-host-metrics-enabled", true, "Enable host-level metrics (CPU, memory, disk, network) via the Postgres system_stats extension; ignored when --pg-health-enabled=false")

	// Worker tuning flags (promoted from env-only variables)
	rootCmd.Flags().IntVar(&writeExecutors, "write-executors", 8, "Number of parallel write executors (default: 8)")
	rootCmd.Flags().IntVar(&rangeMaxInflight, "range-max-inflight", -1, "Max concurrent prefix-range (LIST) responses materialized (-1 = conservative auto-size, 0 = unbounded)")
	rootCmd.Flags().IntVar(&rangeCountMaxInflight, "range-count-max-inflight", -1, "Max concurrent count-only ranges (-1 = auto from read pool, 0 = unbounded)")
	rootCmd.Flags().IntVar(&latestDirectRangeMaxInflight, "latest-direct-range-max-inflight", 0, "Max latest direct Range responses across materialization and encoding (0 = disabled)")
	rootCmd.Flags().Int64Var(&latestDirectRangeEncodedBudgetBytes, "latest-direct-range-encoded-budget-bytes", 0, "Max encoded protobuf payload bytes retained by latest direct Range responses (0 = disabled)")
	rootCmd.Flags().BoolVar(&canonicalPrefixShadowEnabled, "canonical-prefix-shadow", false, "Serve eligible canonical Kubernetes prefix counts from an in-memory mutation-fed shadow (single-instance leader; asynchronously SQL-audited)")
	rootCmd.Flags().IntVar(&canonicalPrefixShadowPageSize, "canonical-prefix-shadow-page-size", 10000, "Maximum events per canonical prefix shadow catch-up page")
	rootCmd.Flags().StringVar(&canonicalPrefixShadowVerifyInterval, "canonical-prefix-shadow-verify-interval", "30s", "SQL verification interval for canonical prefix shadow snapshots")
	rootCmd.Flags().StringVar(&progressInterval, "progress-interval", "5s", "Interval for sending watch progress notifications (default: 5s)")
	rootCmd.Flags().StringVar(&syncCommit, "sync-commit", "", "PostgreSQL synchronous_commit setting for writes (on/off/local)")
	rootCmd.PersistentFlags().StringVar(&logLevel, "log-level", "INFO", "Log level: DEBUG, INFO, WARN, ERROR (default: INFO)")

	// gRPC server tuning flags (C1)
	rootCmd.Flags().StringVar(&slowOperationThresholdFlag, "slow-operation-threshold", "250ms", "Threshold for logging slow gRPC operations (default: 250ms)")
	rootCmd.Flags().Int32Var(&grpcInitialWindowSize, "grpc-initial-window-size", 256*1024, "Per-stream gRPC flow control window size in bytes (default: 262144)")
	rootCmd.Flags().Int32Var(&grpcInitialConnWindowSize, "grpc-initial-conn-window-size", 2*1024*1024, "Per-connection gRPC flow control window size in bytes (default: 2097152)")
	rootCmd.Flags().Uint32Var(&grpcStreamWorkers, "grpc-stream-workers", 0, "Number of goroutines for processing gRPC streams (0 = auto: runtime.NumCPU)")
	rootCmd.Flags().Uint32Var(&grpcMaxConcurrentStreams, "grpc-max-concurrent-streams", 256, "Max concurrent gRPC streams per connection (default: 256, 0 = unlimited)")
	rootCmd.Flags().StringVar(&grpcKeepaliveTime, "grpc-keepalive-time", "30s", "Interval between server keepalive pings (default: 30s)")
	rootCmd.Flags().StringVar(&grpcKeepaliveTimeout, "grpc-keepalive-timeout", "5s", "Timeout waiting for keepalive ping ack (default: 5s)")
	rootCmd.Flags().StringVar(&grpcKeepaliveEnforcementMinTime, "grpc-keepalive-enforcement-min-time", "5s", "Min interval between client pings (default: 5s)")
	rootCmd.Flags().StringVar(&grpcMaxConnectionAge, "grpc-max-connection-age", "1h", "Max age of a gRPC connection before graceful close (default: 1h, 0 = disabled)")
	rootCmd.Flags().StringVar(&grpcMaxConnectionAgeGrace, "grpc-max-connection-age-grace", "5m", "Grace period after MaxConnectionAge before forceful close (default: 5m)")

	// Command queue tuning flags (C2)
	rootCmd.Flags().IntVar(&writeMaxRetries, "write-max-retries", 10, "Max retries for write conflicts (default: 10)")
	rootCmd.Flags().IntVar(&writeMaxInflightBatches, "write-max-inflight-batches", 10, "Max concurrent in-flight batches per executor (default: 10)")
	rootCmd.Flags().StringVar(&writeBatchTimeout, "write-batch-timeout", "30s", "Context timeout for executing a single batch group (default: 30s)")
	rootCmd.Flags().Int64Var(&writeCommitSkewWindow, "write-commit-skew-window", 128, "Max revision lead allowed before completion briefly waits (default: 128)")
	rootCmd.Flags().StringVar(&writeCommitSkewMaxWait, "write-commit-skew-max-wait", "2ms", "Max delay before publishing a far-ahead completion (default: 2ms)")

	// Watch system tuning flags (C3)
	rootCmd.Flags().IntVar(&watcherEventBufferSize, "watcher-event-buffer-size", defaultWatcherEventBufferSize, "Capacity of each watcher's event channel (default: 512)")
	rootCmd.Flags().IntVar(&watchSendWorkers, "watch-send-workers", 0, "Watch delivery send-worker pool size: 0 = auto-size from GOMAXPROCS (default), <0 = disabled (one goroutine per watch), N = explicit worker count")
	rootCmd.Flags().StringVar(&watcherPollInterval, "watcher-poll-interval", "100ms", "How often a watcher polls for new events (default: 100ms)")
	rootCmd.Flags().StringVar(&watcherHistoricalTimeout, "watcher-historical-timeout", "5s", "Timeout for historical event snapshot acquisition (default: 5s)")
	rootCmd.Flags().StringVar(&watcherReplayDeliveryTimeout, "watcher-replay-delivery-timeout", "30s", "Per-event delivery timeout during historical replay (default: 30s)")
	rootCmd.Flags().StringVar(&watchFlushInterval, "watch-flush-interval", "100ms", "How often watch responses flush accumulated events (default: 100ms)")
	rootCmd.Flags().IntVar(&maxWatchBatchSize, "max-watch-batch-size", defaultMaxWatchBatchSize, "Maximum events per watch response message (default: 100)")
	rootCmd.Flags().IntVar(&maxReplayConcurrency, "max-replay-concurrency", 0, "Max concurrent replay goroutines holding read-pool connections (0 = auto-size from read pool)")
	rootCmd.Flags().IntVar(&watchPoolMaxConns, "watch-pool-max-conns", 0, "Max connections in dedicated watch pool (0 = auto-size from read pool)")
	rootCmd.Flags().IntVar(&watchPoolMinConns, "watch-pool-min-conns", 0, "Min connections kept warm in dedicated watch pool (0 = half the watch pool max)")
	rootCmd.Flags().IntVar(&watchIndexScanLimit, "watch-index-scan-limit", 0, "Max events per live watch tailer page and historical replay page (0 = default 5000)")

	// Compaction acknowledgement tuning flags (C4)
	rootCmd.Flags().StringVar(&registryHeartbeatInterval, "registry-heartbeat-interval", "10s", "How often each instance refreshes its liveness heartbeat used for compaction acknowledgement (default: 10s)")
	rootCmd.Flags().StringVar(&registryCleanupInterval, "registry-cleanup-interval", "30s", "How often stale compaction acknowledgement rows of stopped instances are removed (default: 30s)")
	rootCmd.Flags().StringVar(&registryTTL, "registry-ttl", "1h", "How long an instance counts as a live peer for compaction acknowledgement after its last heartbeat (default: 1h)")
	registerRemovedWatchFlags(rootCmd.Flags())

	// Revision sequencer tuning flags (C5)
	rootCmd.Flags().Int64Var(&sequenceBumpSize, "sequence-bump-size", 100000, "How much to increment the sequence when bumping (default: 100000)")
	rootCmd.Flags().Int64Var(&sequenceBumpThreshold, "sequence-bump-threshold", 50000, "How close to upperBound before triggering a bump (default: 50000)")
	rootCmd.Flags().StringVar(&watermarkSyncInterval, "watermark-sync-interval", "20ms", "Durable revision discovery poll interval (default: 20ms)")
	rootCmd.Flags().Int64Var(&stuckWatermarkThreshold, "stuck-watermark-threshold", 100, "Pending heap size above which we check for stuck watermark (default: 100)")
	rootCmd.Flags().StringVar(&stuckWatermarkTimeout, "stuck-watermark-timeout", "5s", "How long the watermark must be stuck before recovery (default: 5s)")

	// Compaction tuning flags (C6)
	rootCmd.Flags().StringVar(&compactionInterval, "compaction-interval", "1s", "How often the background compaction worker runs (default: 1s)")
	rootCmd.Flags().Int64Var(&compactionGap, "compaction-gap", 100000, "Revisions behind current at which compacted revision is auto-advanced (default: 100000)")
	// Postgres notification mode
	rootCmd.Flags().StringVar(&notifyMode, "notify-mode", "auto", "How cross-instance wake-up signals are propagated: 'auto' (probe at startup), 'notify' (force LISTEN/NOTIFY), or 'poll' (force polling for backends like CockroachDB/YugabyteDB).")
	rootCmd.Flags().StringVar(&notifyProbeTimeout, "notify-probe-timeout", "500ms", "Timeout for the startup LISTEN/NOTIFY probe used by --notify-mode=auto.")
	rootCmd.Flags().StringVar(&notifyPollLeaderInterval, "notify-poll-leader-interval", "1s", "Poll cadence for leader changes when notify mode is poll.")
	rootCmd.Flags().StringVar(&notifyPollWatermarkInterval, "notify-poll-watermark-interval", "250ms", "Poll cadence for watermark advances when notify mode is poll.")
	rootCmd.Flags().StringVar(&notifyPollPatternInterval, "notify-poll-pattern-interval", "1s", "Poll cadence for watch pattern changes when notify mode is poll.")
	rootCmd.Flags().StringVar(&notifyPollAckInterval, "notify-poll-ack-interval", "500ms", "Poll cadence for peer compaction acknowledgements when notify mode is poll.")
	rootCmd.Flags().StringVar(&notifyPollCompactionInterval, "notify-poll-compaction-interval", "2s", "Poll cadence for compaction advances when notify mode is poll.")

	// Lease management flags (C7)
	rootCmd.Flags().Int64Var(&maxLeaseTTL, "max-lease-ttl", 9000000000, "Maximum lease TTL in seconds (default: 9000000000)")
	rootCmd.Flags().IntVar(&maxExpiredLeasesPerCycle, "max-expired-leases-per-cycle", 200, "Max expired leases processed per expiry cycle (default: 200)")

	// RPC timeout flags (C8)
	rootCmd.Flags().StringVar(&putTimeout, "put-timeout", "10s", "Context timeout for Put RPC (default: 10s)")
	rootCmd.Flags().StringVar(&txnTimeout, "txn-timeout", "10s", "Context timeout for Txn RPC (default: 10s)")
	rootCmd.Flags().StringVar(&rangeRequestTimeout, "range-request-timeout", server.DefaultRangeRequestTimeout.String(), "Fallback timeout for unary Range RPCs without a client deadline (0 = default 30s)")
	rootCmd.Flags().StringVar(&rangeRequestMaxTimeout, "range-request-max-timeout", "0", "Maximum timeout for unary Range RPCs, including client deadlines (0 = disabled)")

	// Profiling and logging flags (C16/C17)
	rootCmd.Flags().IntVar(&blockProfileRate, "block-profile-rate", defaultBlockProfileRate, "Nanosecond threshold for block profiling; events shorter than this are not recorded; 0 disables (default: 0)")
	rootCmd.Flags().IntVar(&mutexProfileFraction, "mutex-profile-fraction", defaultMutexProfileFraction, "1-in-N sampling rate for mutex contention profiling; 0 disables (default: 0)")
	rootCmd.Flags().IntVar(&slowRequestLogRate, "slow-request-log-rate", 100, "Log every Nth slow request to reduce log volume (default: 100)")

	// GC tuning flags (C19)
	rootCmd.Flags().IntVar(&gcPercent, "gc-percent", defaultGCPercent, "Target GC percentage (GOGC). Higher values reduce GC frequency at the cost of more memory; --mem-limit bounds the heap. Go's default is 100. (default: 800)")
	rootCmd.Flags().Int64Var(&memLimit, "mem-limit", memLimitAuto, "Soft memory limit in bytes (GOMEMLIMIT). -1 = auto-derive (tiered 70/75/80% of min(host RAM, cgroup limit), floor 6 GiB, cap 64 GiB), which also honors the GOMEMLIMIT env var; 0 = disabled; >0 = explicit. Set it explicitly when the host's memory is shared, for example with PostgreSQL. (default: -1 = auto)")

	// Connection pool lifetime/health flags (C9)
	rootCmd.Flags().StringVar(&poolMaxConnLifetime, "pool-max-conn-lifetime", "30m", "Max lifetime of a connection before replacement (default: 30m)")
	rootCmd.Flags().StringVar(&poolMaxConnLifetimeJitter, "pool-max-conn-lifetime-jitter", "5m", "Randomness added to conn lifetimes to prevent thundering herd (default: 5m)")
	rootCmd.Flags().StringVar(&poolMaxConnIdleTime, "pool-max-conn-idle-time", "10m", "Max idle time before a connection is closed (default: 10m)")
	rootCmd.Flags().StringVar(&poolHealthCheckPeriod, "pool-health-check-period", "30s", "Interval between health checks on idle connections (default: 30s)")
	rootCmd.Flags().IntVar(&writePoolStatementCache, "write-pool-statement-cache", 256, "Prepared statements cached per write connection (default: 256)")
	rootCmd.Flags().IntVar(&readPoolStatementCache, "read-pool-statement-cache", 512, "Prepared statements cached per read connection (default: 512)")

	// Range multiplexer tuning flags (C10)

	// Key lookup batcher tuning flags (C11)

	// Event fetch batcher tuning flags (C14)

	// Pool acquire timeout flag (defense-in-depth)
	rootCmd.Flags().StringVar(&poolAcquireTimeout, "pool-acquire-timeout", "30s", "Max time to wait for a pool connection when caller has no deadline (default: 30s)")

	// Sequencer tuning flags (C12)
	rootCmd.Flags().Uint64Var(&sequencerBatchSize, "sequencer-batch-size", 10000, "Sequence IDs allocated per batch from PostgreSQL (default: 10000)")

	// Maintenance tuning flags (C14)
	rootCmd.Flags().Int64Var(&dbSizeQuota, "db-size-quota", 8589934592, "Database size quota reported in Status RPC in bytes (default: 8 GB)")
	rootCmd.Flags().IntVar(&snapshotChunkSize, "snapshot-chunk-size", 65536, "Size of each chunk when streaming snapshots in bytes (default: 64 KB)")

	// PostgreSQL maintenance flags (C20)
	rootCmd.Flags().BoolVar(&pgMaintenanceEnabled, "pg-maintenance-enabled", true, "Enable automatic PostgreSQL maintenance (VACUUM, ANALYZE, REINDEX, pg_repack)")
	rootCmd.Flags().StringVar(&pgMaintenanceInterval, "pg-maintenance-interval", "5m", "How often to evaluate maintenance actions")
	rootCmd.Flags().StringVar(&pgVacuumCooldown, "pg-vacuum-cooldown", "30m", "Minimum time between VACUUM on the same table")
	rootCmd.Flags().StringVar(&pgAnalyzeCooldown, "pg-analyze-cooldown", "1h", "Minimum time between ANALYZE on the same table")
	rootCmd.Flags().StringVar(&pgReindexCooldown, "pg-reindex-cooldown", "24h", "Minimum time between REINDEX on the same index")
	rootCmd.Flags().Int64Var(&pgDeadTupleThreshold, "pg-dead-tuple-threshold", 10000, "Dead tuples before VACUUM is considered")
	rootCmd.Flags().Float64Var(&pgDeadTupleRatio, "pg-dead-tuple-ratio", 0.05, "Dead/live tuple ratio above which VACUUM fires")
	rootCmd.Flags().Float64Var(&pgIndexBloatThreshold, "pg-index-bloat-threshold", 0.3, "Estimated index bloat ratio above which REINDEX fires")
	rootCmd.Flags().IntVar(&pgVacuumParallelWorkers, "pg-vacuum-parallel-workers", 0, "VACUUM parallel workers (0 = omit PARALLEL clause, use PG default)")
	rootCmd.Flags().StringVar(&pgMaintenanceTimeBudget, "pg-maintenance-time-budget", "60s", "Maximum time per maintenance cycle for executing actions")
	rootCmd.Flags().StringVar(&pgMaintenanceWindow, "pg-maintenance-window", "", "Maintenance window in UTC (HH:MM-HH:MM, empty = always)")
	rootCmd.Flags().StringVar(&pgMaintenanceLogRetention, "pg-maintenance-log-retention", "24h", "How long maintenance log entries are kept")

	// Compaction tuning flags (C15)
	rootCmd.Flags().Int64Var(&revisionBlockSize, "revision-block-size", 10000, "Number of revisions allocated per sequence block (default: 10000, minimum: 100)")
	rootCmd.Flags().IntVar(&compactionBatchSize, "compaction-batch-size", 10000, "Rows deleted per batch during background compaction (default: 10000, minimum: 100)")
	rootCmd.Flags().StringVar(&compactionWorkMem, "compaction-work-mem", "256MB", "SET LOCAL work_mem for Phase 2 compaction anti-join query (default: 256MB)")
	rootCmd.Flags().StringVar(&compactionStatementTimeout, "compaction-statement-timeout", "60s", "Max duration for a single compaction DELETE statement (0 = disabled)")
	rootCmd.Flags().StringVar(&compactionLockTimeout, "compaction-lock-timeout", "5s", "Max time a compaction statement waits for a lock before aborting (0 = disabled)")

	if err := rootCmd.Execute(); err != nil {
		logger.Error("command execution failed", "error", err)
		os.Exit(1)
	}
}

func resolveRangeInflightLimits(effectiveReadPool, materializing, countOnly int) (int, int) {
	if materializing < 0 {
		// Large LISTs commonly retain multiple copies of their response while
		// scanning and encoding. Keep the automatic default deliberately small.
		materializing = min(max(effectiveReadPool/8, 1), 8)
	}
	if countOnly < 0 {
		// Counts are cheap in Go memory but can be expensive database scans. Give
		// them more concurrency than materializing ranges while preserving pool
		// capacity for point reads, watches, and range materialization.
		countOnly = min(max(effectiveReadPool/4, 1), 16)
	}
	return materializing, countOnly
}

// parseDuration is a helper that parses a Go duration string with a descriptive flag name for errors.
func parseDuration(flagName, value string) (time.Duration, error) {
	d, err := time.ParseDuration(value)
	if err != nil {
		return 0, fmt.Errorf("invalid %s %q: %w", flagName, value, err)
	}
	return d, nil
}

func parseNonNegativeDuration(flagName, value string) (time.Duration, error) {
	d, err := parseDuration(flagName, value)
	if err != nil {
		return 0, err
	}
	if d < 0 {
		return 0, fmt.Errorf("--%s (%s) must not be negative", flagName, d)
	}
	return d, nil
}

func runServer(cmd *cobra.Command, args []string) error {
	// Configure runtime profiling for pprof data collection.
	// Block profiling: records goroutines blocked on synchronization primitives.
	// The rate is a nanosecond threshold — only events >= this duration are recorded.
	runtime.SetBlockProfileRate(blockProfileRate)

	// Mutex profiling: records mutex contention.
	// The fraction is 1-in-N sampling — e.g. 100 means ~1% of events are recorded.
	runtime.SetMutexProfileFraction(mutexProfileFraction)

	// Force garbage collection to ensure all goroutines are properly tracked
	runtime.GC()

	// Do NOT force GOMAXPROCS. Honor an operator-set GOMAXPROCS env var and Go's
	// cgroup-aware default (Go 1.25+); overriding it here would defeat both and
	// mis-size the write-path auto-sizing (which derives from GOMAXPROCS) in
	// CPU-limited containers. Precedence: GOMAXPROCS env / cgroup quota > host cores.
	gomaxprocsSource := "auto (Go default: cgroup quota / host cores)"
	if _, ok := os.LookupEnv("GOMAXPROCS"); ok {
		gomaxprocsSource = "env"
	}
	logger.Info("GOMAXPROCS configured", "gomaxprocs", runtime.GOMAXPROCS(0), "source", gomaxprocsSource)

	// NOTE: CPU profiling rate is intentionally NOT set here. The HTTP
	// pprof handler (/debug/pprof/profile) calls runtime.SetCPUProfileRate
	// internally via pprof.StartCPUProfile, and the runtime forbids changing
	// the rate while a profile is active. Setting it at startup poisons every
	// HTTP CPU profile with lostProfileEvent samples, making them unusable.

	// GC tuning: adjust garbage collection aggressiveness and memory limit.
	// Precedence for both knobs is: explicit flag (--gc-percent / --mem-limit,
	// including their DOVETAIL_* env bindings, which PreRunE marks as Changed)
	// > Go-native env var (GOGC / GOMEMLIMIT) > auto/default. resolveEnvVars has
	// already merged DOVETAIL_* values into the flags, so f.Changed here means
	// "operator set this explicitly via flag or DOVETAIL_* env".
	gcPercent, gcSource := resolveGCPercent(gcPercent, lookupFlag(cmd, "gc-percent").Changed)
	prevGC := debug.SetGCPercent(gcPercent)
	logger.Info("GC tuning configured", "gc-percent", gcPercent, "source", gcSource, "previous", prevGC)

	// Resolve memory auto-sizing before applying GOMEMLIMIT and before the
	// resolved block-cache size feeds into server.Options below. This mutates
	// both flag variables in place: an auto (-1) mem-limit becomes a derived
	// value; a 0 cache size becomes a derived value. Explicit operator values
	// (mem-limit 0/>0, cache size >0) pass through unchanged.
	memLimit = resolveMemoryDefaults(memLimit, lookupFlag(cmd, "mem-limit").Changed)

	if memLimit > 0 {
		prevLimit := debug.SetMemoryLimit(memLimit)
		logger.Info("GC memory limit configured", "mem-limit", memLimit, "previous", prevLimit)
	}

	var backendImpl backend.Backend

	// Parse all duration-typed flags before constructing backend or server options.
	// This ensures all duration values are validated up front and available for
	// both PoolConfig (backend) and server.Options construction.
	progressIntervalDuration, err := parseDuration("progress-interval", progressInterval)
	if err != nil {
		return err
	}
	slowOpThreshold, err := parseDuration("slow-operation-threshold", slowOperationThresholdFlag)
	if err != nil {
		return err
	}
	grpcKATime, err := parseDuration("grpc-keepalive-time", grpcKeepaliveTime)
	if err != nil {
		return err
	}
	grpcKATimeout, err := parseDuration("grpc-keepalive-timeout", grpcKeepaliveTimeout)
	if err != nil {
		return err
	}
	grpcKAEnforcementMinTime, err := parseDuration("grpc-keepalive-enforcement-min-time", grpcKeepaliveEnforcementMinTime)
	if err != nil {
		return err
	}
	grpcMaxConnAge, err := parseDuration("grpc-max-connection-age", grpcMaxConnectionAge)
	if err != nil {
		return err
	}
	grpcMaxConnAgeGrace, err := parseDuration("grpc-max-connection-age-grace", grpcMaxConnectionAgeGrace)
	if err != nil {
		return err
	}
	writeBatchTimeoutDuration, err := parseDuration("write-batch-timeout", writeBatchTimeout)
	if err != nil {
		return err
	}
	writeCommitSkewMaxWaitDuration, err := parseDuration("write-commit-skew-max-wait", writeCommitSkewMaxWait)
	if err != nil {
		return err
	}
	watcherPollDuration, err := parseDuration("watcher-poll-interval", watcherPollInterval)
	if err != nil {
		return err
	}
	watcherHistTimeoutDuration, err := parseDuration("watcher-historical-timeout", watcherHistoricalTimeout)
	if err != nil {
		return err
	}
	replayDeliveryTimeoutDuration, err := parseDuration("watcher-replay-delivery-timeout", watcherReplayDeliveryTimeout)
	if err != nil {
		return err
	}
	watchFlushDuration, err := parseDuration("watch-flush-interval", watchFlushInterval)
	if err != nil {
		return err
	}
	canonicalShadowVerifyDuration, err := parseDuration("canonical-prefix-shadow-verify-interval", canonicalPrefixShadowVerifyInterval)
	if err != nil {
		return err
	}
	if canonicalShadowVerifyDuration <= 0 {
		return errors.New("canonical-prefix-shadow-verify-interval must be positive")
	}
	if canonicalPrefixShadowPageSize <= 0 {
		return errors.New("canonical-prefix-shadow-page-size must be positive")
	}
	regHeartbeatDuration, err := parseDuration("registry-heartbeat-interval", registryHeartbeatInterval)
	if err != nil {
		return err
	}
	regCleanupDuration, err := parseDuration("registry-cleanup-interval", registryCleanupInterval)
	if err != nil {
		return err
	}
	regTTLDuration, err := parseDuration("registry-ttl", registryTTL)
	if err != nil {
		return err
	}
	wmSyncDuration, err := parseDuration("watermark-sync-interval", watermarkSyncInterval)
	if err != nil {
		return err
	}
	stuckWmTimeoutDuration, err := parseDuration("stuck-watermark-timeout", stuckWatermarkTimeout)
	if err != nil {
		return err
	}
	compactionIntervalDuration, err := parseDuration("compaction-interval", compactionInterval)
	if err != nil {
		return err
	}
	compactionStatementTimeoutDuration, err := parseDuration("compaction-statement-timeout", compactionStatementTimeout)
	if err != nil {
		return err
	}
	compactionLockTimeoutDuration, err := parseDuration("compaction-lock-timeout", compactionLockTimeout)
	if err != nil {
		return err
	}
	notifyProbeTimeoutDuration, err := parseDuration("notify-probe-timeout", notifyProbeTimeout)
	if err != nil {
		return err
	}
	notifyPollLeaderIntervalDuration, err := parseDuration("notify-poll-leader-interval", notifyPollLeaderInterval)
	if err != nil {
		return err
	}
	notifyPollWatermarkIntervalDuration, err := parseDuration("notify-poll-watermark-interval", notifyPollWatermarkInterval)
	if err != nil {
		return err
	}
	notifyPollPatternIntervalDuration, err := parseDuration("notify-poll-pattern-interval", notifyPollPatternInterval)
	if err != nil {
		return err
	}
	notifyPollAckIntervalDuration, err := parseDuration("notify-poll-ack-interval", notifyPollAckInterval)
	if err != nil {
		return err
	}
	notifyPollCompactionIntervalDuration, err := parseDuration("notify-poll-compaction-interval", notifyPollCompactionInterval)
	if err != nil {
		return err
	}
	pgMaintenanceIntervalDuration, err := parseDuration("pg-maintenance-interval", pgMaintenanceInterval)
	if err != nil {
		return err
	}
	pgVacuumCooldownDuration, err := parseDuration("pg-vacuum-cooldown", pgVacuumCooldown)
	if err != nil {
		return err
	}
	pgAnalyzeCooldownDuration, err := parseDuration("pg-analyze-cooldown", pgAnalyzeCooldown)
	if err != nil {
		return err
	}
	pgReindexCooldownDuration, err := parseDuration("pg-reindex-cooldown", pgReindexCooldown)
	if err != nil {
		return err
	}
	pgMaintenanceTimeBudgetDuration, err := parseDuration("pg-maintenance-time-budget", pgMaintenanceTimeBudget)
	if err != nil {
		return err
	}
	pgMaintenanceLogRetentionDuration, err := parseDuration("pg-maintenance-log-retention", pgMaintenanceLogRetention)
	if err != nil {
		return err
	}
	putTimeoutDuration, err := parseDuration("put-timeout", putTimeout)
	if err != nil {
		return err
	}
	txnTimeoutDuration, err := parseDuration("txn-timeout", txnTimeout)
	if err != nil {
		return err
	}
	rangeRequestTimeoutDuration, err := parseNonNegativeDuration("range-request-timeout", rangeRequestTimeout)
	if err != nil {
		return err
	}
	rangeRequestMaxTimeoutDuration, err := parseNonNegativeDuration("range-request-max-timeout", rangeRequestMaxTimeout)
	if err != nil {
		return err
	}
	poolMaxConnLifetimeDuration, err := parseDuration("pool-max-conn-lifetime", poolMaxConnLifetime)
	if err != nil {
		return err
	}
	poolMaxConnLifetimeJitterDuration, err := parseDuration("pool-max-conn-lifetime-jitter", poolMaxConnLifetimeJitter)
	if err != nil {
		return err
	}
	poolMaxConnIdleTimeDuration, err := parseDuration("pool-max-conn-idle-time", poolMaxConnIdleTime)
	if err != nil {
		return err
	}
	poolHealthCheckPeriodDuration, err := parseDuration("pool-health-check-period", poolHealthCheckPeriod)
	if err != nil {
		return err
	}
	poolAcquireTimeoutDuration, err := parseDuration("pool-acquire-timeout", poolAcquireTimeout)
	if err != nil {
		return err
	}

	// Cross-field validations
	if sequenceBumpThreshold >= sequenceBumpSize {
		return fmt.Errorf("--sequence-bump-threshold (%d) must be less than --sequence-bump-size (%d)", sequenceBumpThreshold, sequenceBumpSize)
	}
	if regTTLDuration <= regHeartbeatDuration {
		return fmt.Errorf("--registry-ttl (%s) must be greater than --registry-heartbeat-interval (%s)", regTTLDuration, regHeartbeatDuration)
	}
	if revisionBlockSize < 100 {
		return fmt.Errorf("--revision-block-size (%d) must be at least 100", revisionBlockSize)
	}
	if compactionBatchSize < 100 {
		return fmt.Errorf("--compaction-batch-size (%d) must be at least 100", compactionBatchSize)
	}
	if compactionStatementTimeoutDuration < 0 {
		return fmt.Errorf("--compaction-statement-timeout (%s) must not be negative (0 = disabled)", compactionStatementTimeoutDuration)
	}
	if compactionLockTimeoutDuration < 0 {
		return fmt.Errorf("--compaction-lock-timeout (%s) must not be negative (0 = disabled)", compactionLockTimeoutDuration)
	}
	if readPoolShards < 0 {
		return fmt.Errorf("--read-pool-shards (%d) must not be negative (0 = auto)", readPoolShards)
	}

	switch backendType {
	case "postgres":
		// Resolve DSN with conflict detection
		dsn, dsnSource, err := resolvePostgresDSN(cmd)
		if err != nil {
			return err
		}

		configuredTotal, configuredTotalSource := configuredFlagSource(cmd, "postgres-max-connections", "DOVETAIL_POSTGRES_MAX_CONNECTIONS")
		connectionLimit, connectionLimitSource, detectionErr := postgresbackend.ResolveConnectionLimit(
			postgresMaxConnections,
			configuredTotal,
			func() (int32, error) {
				detectCtx, cancel := context.WithTimeout(cmd.Context(), 5*time.Second)
				defer cancel()
				return postgresbackend.DetectConnectionLimit(detectCtx, dsn)
			},
		)
		if connectionLimitSource == postgresbackend.ConnectionLimitExplicit {
			connectionLimitSource = postgresbackend.ConnectionLimitSource(configuredTotalSource)
		}
		if detectionErr != nil && connectionLimitSource == "" {
			return fmt.Errorf("resolve PostgreSQL connection limit: %w", detectionErr)
		}
		if detectionErr != nil {
			logger.Warn("PostgreSQL connection limit detection failed; using compiled fallback",
				"error", detectionErr,
				"postgres_max_connections", connectionLimit,
				"source", connectionLimitSource)
		}

		poolSizing, err := postgresbackend.ResolvePoolSizing(connectionLimit, buildPoolSizingOverrides(cmd))
		if err != nil {
			return fmt.Errorf("connection pool sizing failed: %w", err)
		}
		writePoolMaxConns = poolSizing.WriteMax
		writePoolMinConns = poolSizing.WriteMin
		readPoolMaxConns = poolSizing.ReadMax
		readPoolMinConns = poolSizing.ReadMin
		watchPoolMaxConns = poolSizing.WatchMax
		watchPoolMinConns = poolSizing.WatchMin
		leasePoolMaxConns = poolSizing.LeaseMax
		leasePoolMinConns = poolSizing.LeaseMin
		maxReplayConcurrency = poolSizing.ReplayConcurrency

		logger.Info("PostgreSQL connection pools resolved",
			"postgres_max_connections", poolSizing.Total,
			"source", connectionLimitSource,
			"allocated", poolSizing.Allocated,
			"unused", poolSizing.Unused,
			"write_pool", poolSizing.WriteMax,
			"read_envelope", poolSizing.ReadEnvelopeMax,
			"read_pool", poolSizing.ReadMax,
			"watch_pool", poolSizing.WatchMax,
			"lease_pool", poolSizing.LeaseMax,
			"replay", poolSizing.ReplayConcurrency)
		if requiredWriteConnections := writeExecutors * writeMaxInflightBatches; int(poolSizing.WriteMax) < requiredWriteConnections {
			logger.Warn("Write pool is smaller than configured in-flight write capacity",
				"write_pool", poolSizing.WriteMax,
				"write_executors", writeExecutors,
				"write_max_inflight_batches", writeMaxInflightBatches,
				"configured_inflight_capacity", requiredWriteConnections)
		}

		rangeMaxInflight, rangeCountMaxInflight = resolveRangeInflightLimits(
			int(poolSizing.ReadMax), rangeMaxInflight, rangeCountMaxInflight,
		)
		logger.Info("Range inflight guards resolved",
			"range_max_inflight", rangeMaxInflight,
			"range_count_max_inflight", rangeCountMaxInflight,
		)
		if err := validateLatestDirectRangeEncodingConfig(); err != nil {
			return err
		}
		if latestDirectRangeMaxInflight > 0 {
			logger.Info("Latest direct Range encoding limits enabled",
				"lifecycle_max_inflight", latestDirectRangeMaxInflight,
				"encoded_budget_bytes", latestDirectRangeEncodedBudgetBytes,
				"max_response_bytes", maxRangeResponseBytes,
			)
		}

		poolCfg := postgresbackend.PoolConfig{
			ControlMaxConns:         poolSizing.ControlMax,
			WriteMaxConns:           poolSizing.WriteMax,
			WriteMinConns:           poolSizing.WriteMin,
			ReadMaxConns:            poolSizing.ReadMax,
			ReadMinConns:            poolSizing.ReadMin,
			ReadPoolShards:          readPoolShards,
			WatchPoolMaxConns:       int32(poolSizing.WatchMax),
			WatchPoolMinConns:       int32(poolSizing.WatchMin),
			LeasePoolMaxConns:       poolSizing.LeaseMax,
			LeasePoolMinConns:       poolSizing.LeaseMin,
			SyncCommit:              syncCommit,
			MaxConnLifetime:         poolMaxConnLifetimeDuration,
			MaxConnLifetimeJitter:   poolMaxConnLifetimeJitterDuration,
			MaxConnIdleTime:         poolMaxConnIdleTimeDuration,
			HealthCheckPeriod:       poolHealthCheckPeriodDuration,
			WriteStatementCacheSize: writePoolStatementCache,
			ReadStatementCacheSize:  readPoolStatementCache,
			AcquireTimeout:          poolAcquireTimeoutDuration,
			SequencerBatchSize:      sequencerBatchSize,
			RevisionBlockSize:       revisionBlockSize,
		}

		pgBackend, err := postgresbackend.NewBackend(dsn, poolCfg)
		if err != nil {
			return fmt.Errorf("failed to create postgres backend: %w", err)
		}
		backendImpl = pgBackend
		logger.Info("Using PostgreSQL backend", "dsn_source", dsnSource,
			"controlPoolMaxConns", poolCfg.ControlMaxConns,
			"writePoolMaxConns", poolCfg.WriteMaxConns,
			"writePoolMinConns", poolCfg.WriteMinConns,
			"readPoolMaxConns", poolCfg.ReadMaxConns,
			"readPoolMinConns", poolCfg.ReadMinConns,
			"readPoolShards", poolCfg.ReadPoolShards,
			"watchPoolMaxConns", poolCfg.WatchPoolMaxConns,
			"watchPoolMinConns", poolCfg.WatchPoolMinConns,
			"leasePoolMaxConns", poolCfg.LeasePoolMaxConns,
			"leasePoolMinConns", poolCfg.LeasePoolMinConns)

	default:
		return fmt.Errorf("unsupported backend type: %s (supported: postgres)", backendType)
	}

	opts := &server.Options{
		Port:              port,
		Backend:           backendImpl,
		MaxWatchBatchSize: maxWatchBatchSize,
		// TLS configuration
		CertFile:                 certFile,
		KeyFile:                  keyFile,
		ClientCertAuth:           clientCertAuth,
		ClientCertExpectedURISAN: clientCertExpectedURISAN,
		TrustedCAFile:            trustedCAFile,
		TrustedCAKeyFile:         trustedCAKeyFile,
		// Batching configuration (resolved by PreRunE hook)
		WriteBatchSize:      writeBatchSize,
		WriteBatchWaitMs:    writeBatchWaitMs,
		WriteTimerFlushMode: writeTimerFlushMode,
		// Request limits
		MaxRequestBytes:       maxRequestBytes,
		MaxDeleteRange:        maxDeleteRange,
		MaxRestoreBytes:       maxRestoreBytes,
		MaxRangeResponseBytes: maxRangeResponseBytes,
		// Admin UI configuration
		AdminEnabled:         adminEnabled,
		AdminMetricsDir:      adminMetricsDir,
		AdminMetricsMaxDisk:  adminMetricsMaxDisk,
		PGHealthEnabled:      pgHealthEnabled,
		PGHostMetricsEnabled: pgHostMetricsEnabled,
		// Worker tuning
		WriteExecutors:   writeExecutors,
		ProgressInterval: progressIntervalDuration,
		SyncCommit:       syncCommit,
		// gRPC server tuning (C1)
		SlowOperationThreshold:          slowOpThreshold,
		GRPCInitialWindowSize:           grpcInitialWindowSize,
		GRPCInitialConnWindowSize:       grpcInitialConnWindowSize,
		GRPCStreamWorkers:               grpcStreamWorkers,
		GRPCMaxConcurrentStreams:        grpcMaxConcurrentStreams,
		GRPCKeepaliveTime:               grpcKATime,
		GRPCKeepaliveTimeout:            grpcKATimeout,
		GRPCKeepaliveEnforcementMinTime: grpcKAEnforcementMinTime,
		GRPCMaxConnectionAge:            grpcMaxConnAge,
		GRPCMaxConnectionAgeGrace:       grpcMaxConnAgeGrace,
		// Command queue tuning (C2)
		WriteMaxRetries:         writeMaxRetries,
		WriteMaxInflightBatches: writeMaxInflightBatches,
		WriteBatchTimeout:       writeBatchTimeoutDuration,
		WriteCommitSkewWindow:   writeCommitSkewWindow,
		WriteCommitSkewMaxWait:  writeCommitSkewMaxWaitDuration,
		// Watch system tuning (C3)
		WatcherEventBufferSize:              watcherEventBufferSize,
		WatchSendWorkers:                    watchSendWorkers,
		WatcherPollInterval:                 watcherPollDuration,
		RangeMaxInflight:                    rangeMaxInflight,
		RangeCountMaxInflight:               rangeCountMaxInflight,
		LatestDirectRangeMaxInflight:        latestDirectRangeMaxInflight,
		LatestDirectRangeEncodedBudgetBytes: latestDirectRangeEncodedBudgetBytes,
		CanonicalPrefixShadowEnabled:        canonicalPrefixShadowEnabled,
		CanonicalPrefixShadowPageSize:       canonicalPrefixShadowPageSize,
		CanonicalPrefixShadowVerifyInterval: canonicalShadowVerifyDuration,
		WatcherHistoricalTimeout:            watcherHistTimeoutDuration,
		WatcherReplayDeliveryTimeout:        replayDeliveryTimeoutDuration,
		MaxReplayConcurrency:                maxReplayConcurrency,
		WatchPoolMaxConns:                   watchPoolMaxConns,
		WatchIndexScanLimit:                 watchIndexScanLimit,
		WatchFlushInterval:                  watchFlushDuration,
		// Compaction acknowledgement tuning (C4)
		RegistryHeartbeatInterval: regHeartbeatDuration,
		RegistryCleanupInterval:   regCleanupDuration,
		RegistryTTL:               regTTLDuration,
		// Revision sequencer tuning (C5)
		SequenceBumpSize:        sequenceBumpSize,
		SequenceBumpThreshold:   sequenceBumpThreshold,
		WatermarkSyncInterval:   wmSyncDuration,
		StuckWatermarkThreshold: stuckWatermarkThreshold,
		StuckWatermarkTimeout:   stuckWmTimeoutDuration,
		// Compaction tuning (C6)
		CompactionInterval: compactionIntervalDuration,
		CompactionGap:      compactionGap,
		// Notification mode (Postgres LISTEN/NOTIFY)
		NotifyMode:                   notifyMode,
		NotifyProbeTimeout:           notifyProbeTimeoutDuration,
		NotifyPollLeaderInterval:     notifyPollLeaderIntervalDuration,
		NotifyPollWatermarkInterval:  notifyPollWatermarkIntervalDuration,
		NotifyPollPatternInterval:    notifyPollPatternIntervalDuration,
		NotifyPollAckInterval:        notifyPollAckIntervalDuration,
		NotifyPollCompactionInterval: notifyPollCompactionIntervalDuration,
		// Lease management (C7)
		MaxLeaseTTL:              maxLeaseTTL,
		MaxExpiredLeasesPerCycle: maxExpiredLeasesPerCycle,
		// RPC timeouts (C8)
		PutTimeout:             putTimeoutDuration,
		TxnTimeout:             txnTimeoutDuration,
		RangeRequestTimeout:    rangeRequestTimeoutDuration,
		RangeRequestMaxTimeout: rangeRequestMaxTimeoutDuration,
		// Profiling and logging (C16/C17)
		SlowRequestLogRate: slowRequestLogRate,
		// Connection pool lifetime/health (C9)
		PoolMaxConnLifetime:       poolMaxConnLifetimeDuration,
		PoolMaxConnLifetimeJitter: poolMaxConnLifetimeJitterDuration,
		PoolMaxConnIdleTime:       poolMaxConnIdleTimeDuration,
		PoolHealthCheckPeriod:     poolHealthCheckPeriodDuration,
		WritePoolStatementCache:   writePoolStatementCache,
		ReadPoolStatementCache:    readPoolStatementCache,
		// Pool acquire timeout (defense-in-depth)
		PoolAcquireTimeout: poolAcquireTimeoutDuration,
		// Sequencer tuning (C12)
		SequencerBatchSize: sequencerBatchSize,
		// Maintenance tuning (C14)
		DbSizeQuota:       dbSizeQuota,
		SnapshotChunkSize: snapshotChunkSize,
		// PostgreSQL maintenance (C20)
		PGMaintenance: server.PGMaintenanceConfig{
			Enabled:               pgMaintenanceEnabled,
			Interval:              pgMaintenanceIntervalDuration,
			VacuumCooldown:        pgVacuumCooldownDuration,
			AnalyzeCooldown:       pgAnalyzeCooldownDuration,
			ReindexCooldown:       pgReindexCooldownDuration,
			DeadTupleThreshold:    pgDeadTupleThreshold,
			DeadTupleRatio:        pgDeadTupleRatio,
			IndexBloatThreshold:   pgIndexBloatThreshold,
			VacuumParallelWorkers: pgVacuumParallelWorkers,
			TimeBudget:            pgMaintenanceTimeBudgetDuration,
			MaintenanceWindow:     pgMaintenanceWindow,
			LogRetention:          pgMaintenanceLogRetentionDuration,
		},
		// Compaction tuning (C15)
		RevisionBlockSize:   revisionBlockSize,
		CompactionBatchSize: compactionBatchSize,
		CompactionWorkMem:   compactionWorkMem,

		CompactionStatementTimeout: compactionStatementTimeoutDuration,
		CompactionLockTimeout:      compactionLockTimeoutDuration,
	}

	// Build leader election configuration from flags (always-on).
	// Leader election is enabled for all instances; a single instance
	// simply elects itself immediately.
	leConfig := &server.LeaderElectionConfig{
		GRPCAddress: grpcAddress,
	}
	if d, err := time.ParseDuration(leaderHeartbeatInterval); err == nil {
		leConfig.HeartbeatInterval = d
	} else {
		return fmt.Errorf("invalid leader-heartbeat-interval %q: %w", leaderHeartbeatInterval, err)
	}
	if d, err := time.ParseDuration(leaderLeaseTimeout); err == nil {
		leConfig.LeaseTimeout = d
	} else {
		return fmt.Errorf("invalid leader-lease-timeout %q: %w", leaderLeaseTimeout, err)
	}
	opts.LeaderElection = leConfig

	server, err := server.NewServer(opts)
	if err != nil {
		return fmt.Errorf("failed to create server: %w", err)
	}

	if err := server.Open(context.Background()); err != nil {
		return fmt.Errorf("failed to open server: %w", err)
	}
	logger.Info("Server listening", "port", port)

	// Start pprof + admin dashboard server.
	// Must happen after server.Open() so the admin store is initialized.
	// Flag values already include env-var overrides from PersistentPreRunE.
	var pprofServer *http.Server
	if pprofPort != "" {
		mux := http.NewServeMux()

		// Register pprof handlers (normally on DefaultServeMux via net/http/pprof init)
		mux.HandleFunc("/debug/pprof/", http.DefaultServeMux.ServeHTTP)

		// Register admin dashboard handler if enabled
		if opts.AdminEnabled {
			adminHandler := admin.NewHandler(server.GetAdminStore())
			adminHandler.SetMaintenanceStatusFunc(server.GetMaintenanceStatus)
			adminHandler.SetPendingCompactionCountFunc(func(ctx context.Context) (any, error) {
				return server.CountPendingCompactionRows(ctx)
			})
			mux.Handle("/admin/", adminHandler)
			// Redirect root to admin dashboard for convenience
			mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/" {
					http.Redirect(w, r, "/admin/", http.StatusFound)
					return
				}
				http.NotFound(w, r)
			})
			logger.Info("Admin dashboard enabled", "url", fmt.Sprintf("http://%s:%s/admin/", pprofAddress, pprofPort))
		}

		// Warn if pprof/admin is bound to a non-loopback address.
		if pprofAddress != "localhost" && pprofAddress != "127.0.0.1" && pprofAddress != "::1" {
			logger.Warn("pprof/admin server is bound to a non-loopback address; this exposes debug endpoints to the network",
				"address", pprofAddress)
		}

		pprofServer = &http.Server{
			Addr:    fmt.Sprintf("%s:%s", pprofAddress, pprofPort),
			Handler: mux,
		}
		go func() {
			logger.Info("Starting pprof server", "addr", pprofServer.Addr)
			if err := pprofServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
				logger.Error("pprof server error", "error", err)
			}
		}()
	}

	// Wait for control-c to be pressed
	c := make(chan os.Signal, 1)
	signal.Notify(c, os.Interrupt)
	<-c

	logger.Info("Interrupt received, shutting down")

	// Shutdown pprof server gracefully
	if pprofServer != nil {
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 2*time.Second)
		if err := pprofServer.Shutdown(shutdownCtx); err != nil {
			logger.Error("error shutting down pprof server", "error", err)
		}
		shutdownCancel()
	}

	if err := server.Close(); err != nil {
		logger.Error("error during server shutdown", "error", err)
	}
	logger.Info("Server shutdown complete")
	return nil
}

func validateLatestDirectRangeEncodingConfig() error {
	lifecycleEnabled := latestDirectRangeMaxInflight > 0
	budgetEnabled := latestDirectRangeEncodedBudgetBytes > 0
	if latestDirectRangeMaxInflight < 0 || latestDirectRangeEncodedBudgetBytes < 0 {
		return errors.New("latest direct Range lifecycle and encoded-byte limits cannot be negative")
	}
	if lifecycleEnabled != budgetEnabled {
		return errors.New("--latest-direct-range-max-inflight and --latest-direct-range-encoded-budget-bytes must be enabled together")
	}
	if !lifecycleEnabled {
		return nil
	}
	if maxRangeResponseBytes <= 0 {
		return errors.New("--max-range-response-bytes must be positive when latest direct Range encoding limits are enabled")
	}
	if maxRangeResponseBytes > math.MaxInt32 {
		return fmt.Errorf("--max-range-response-bytes must be at most %d when latest direct Range encoding limits are enabled", math.MaxInt32)
	}
	if rangeMaxInflight <= 0 {
		return errors.New("--range-max-inflight must resolve to a positive value when latest direct Range encoding limits are enabled")
	}
	if latestDirectRangeMaxInflight < rangeMaxInflight {
		return fmt.Errorf("--latest-direct-range-max-inflight (%d) must be at least --range-max-inflight (%d)", latestDirectRangeMaxInflight, rangeMaxInflight)
	}
	roundedReservation := int64(4 << 10)
	if maxRangeResponseBytes > roundedReservation {
		const chunk = int64(1 << 20)
		roundedReservation += ((maxRangeResponseBytes - roundedReservation + chunk - 1) / chunk) * chunk
	}
	if latestDirectRangeEncodedBudgetBytes < roundedReservation {
		return fmt.Errorf("--latest-direct-range-encoded-budget-bytes (%d) must be at least rounded response reservation (%d)", latestDirectRangeEncodedBudgetBytes, roundedReservation)
	}
	return nil
}
