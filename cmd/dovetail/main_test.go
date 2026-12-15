// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package main

import (
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/server"
)

// newTestCmd creates a cobra command with all dovetail flags registered,
// suitable for testing resolveEnvVars and resolvePostgresDSN.
func newTestCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:  "test",
		RunE: func(cmd *cobra.Command, args []string) error { return nil },
	}

	cmd.Flags().StringVar(&port, "port", "3379", "")
	cmd.Flags().StringVar(&pprofPort, "pprof-port", "6060", "")
	cmd.Flags().StringVar(&certFile, "cert-file", "", "")
	cmd.Flags().StringVar(&keyFile, "key-file", "", "")
	cmd.Flags().BoolVar(&clientCertAuth, "client-cert-auth", false, "")
	cmd.Flags().StringVar(&clientCertExpectedURISAN, "client-cert-expected-uri-san", "", "")
	cmd.Flags().StringVar(&trustedCAFile, "trusted-ca-file", "", "")
	cmd.Flags().StringVar(&trustedCAKeyFile, "trusted-ca-key", "", "")
	cmd.Flags().StringVar(&backendType, "backend", "postgres", "")
	cmd.Flags().StringVar(&postgresDSN, "postgres-dsn", "", "")
	cmd.Flags().StringVar(&postgresDSNFile, "postgres-dsn-file", "", "")
	cmd.Flags().Int32Var(&postgresMaxConnections, "postgres-max-connections", 0, "")
	cmd.PersistentFlags().BoolVar(&jsonLogs, "json-logs", false, "")
	cmd.Flags().Int64Var(&maxRequestBytes, "max-request-bytes", defaultMaxRequestBytes, "")
	cmd.Flags().Int64Var(&maxDeleteRange, "max-delete-range", defaultMaxDeleteRange, "")
	cmd.Flags().Int64Var(&maxRestoreBytes, "max-restore-bytes", defaultMaxRestoreBytes, "")
	cmd.Flags().Int64Var(&maxRangeResponseBytes, "max-range-response-bytes", 0, "")
	cmd.Flags().IntVar(&latestDirectRangeMaxInflight, "latest-direct-range-max-inflight", 0, "")
	cmd.Flags().Int64Var(&latestDirectRangeEncodedBudgetBytes, "latest-direct-range-encoded-budget-bytes", 0, "")
	cmd.Flags().BoolVar(&canonicalPrefixShadowEnabled, "canonical-prefix-shadow", false, "")
	cmd.Flags().IntVar(&canonicalPrefixShadowPageSize, "canonical-prefix-shadow-page-size", 10000, "")
	cmd.Flags().StringVar(&canonicalPrefixShadowVerifyInterval, "canonical-prefix-shadow-verify-interval", "30s", "")
	cmd.Flags().Int32Var(&writePoolMaxConns, "write-pool-max-conns", 30, "")
	cmd.Flags().Int32Var(&writePoolMinConns, "write-pool-min-conns", 10, "")
	cmd.Flags().Int32Var(&readPoolMaxConns, "read-pool-max-conns", 30, "")
	cmd.Flags().Int32Var(&readPoolMinConns, "read-pool-min-conns", 10, "")
	cmd.Flags().IntVar(&readPoolShards, "read-pool-shards", 0, "")
	cmd.Flags().IntVar(&rangeMaxInflight, "range-max-inflight", -1, "")
	cmd.Flags().IntVar(&rangeCountMaxInflight, "range-count-max-inflight", -1, "")
	cmd.Flags().Int32Var(&leasePoolMaxConns, "lease-pool-max-conns", 20, "")
	cmd.Flags().Int32Var(&leasePoolMinConns, "lease-pool-min-conns", 5, "")
	cmd.Flags().IntVar(&writeBatchSize, "write-batch-size", 1000, "")
	cmd.Flags().IntVar(&writeBatchWaitMs, "write-batch-wait-ms", 10, "")
	cmd.Flags().BoolVar(&writeTimerFlushMode, "write-flush-mode-timer", false, "")
	cmd.Flags().StringVar(&leaderHeartbeatInterval, "leader-heartbeat-interval", "1s", "")
	cmd.Flags().StringVar(&leaderLeaseTimeout, "leader-lease-timeout", "5s", "")
	cmd.Flags().StringVar(&grpcAddress, "grpc-address", "127.0.0.1:50051", "")
	cmd.Flags().StringVar(&pprofAddress, "pprof-address", "localhost", "")
	cmd.Flags().BoolVar(&adminEnabled, "admin-ui", true, "")
	cmd.Flags().StringVar(&adminMetricsDir, "admin-metrics-dir", "/tmp/dovetail-admin-metrics", "")
	cmd.Flags().Int64Var(&adminMetricsMaxDisk, "admin-metrics-max-disk", 64*1024*1024, "")
	cmd.Flags().BoolVar(&pgHealthEnabled, "pg-health-enabled", true, "")
	cmd.Flags().BoolVar(&pgHostMetricsEnabled, "pg-host-metrics-enabled", true, "")
	cmd.Flags().IntVar(&writeExecutors, "write-executors", 4, "")
	cmd.Flags().StringVar(&progressInterval, "progress-interval", "5s", "")
	cmd.Flags().StringVar(&syncCommit, "sync-commit", "", "")
	cmd.PersistentFlags().StringVar(&logLevel, "log-level", "INFO", "")

	// gRPC server tuning (C1)
	cmd.Flags().StringVar(&slowOperationThresholdFlag, "slow-operation-threshold", "250ms", "")
	cmd.Flags().Int32Var(&grpcInitialWindowSize, "grpc-initial-window-size", 64*1024, "")
	cmd.Flags().Int32Var(&grpcInitialConnWindowSize, "grpc-initial-conn-window-size", 512*1024, "")
	cmd.Flags().Uint32Var(&grpcStreamWorkers, "grpc-stream-workers", 0, "")
	cmd.Flags().Uint32Var(&grpcMaxConcurrentStreams, "grpc-max-concurrent-streams", 256, "")
	cmd.Flags().StringVar(&grpcKeepaliveTime, "grpc-keepalive-time", "30s", "")
	cmd.Flags().StringVar(&grpcKeepaliveTimeout, "grpc-keepalive-timeout", "5s", "")
	cmd.Flags().StringVar(&grpcKeepaliveEnforcementMinTime, "grpc-keepalive-enforcement-min-time", "5s", "")
	cmd.Flags().StringVar(&grpcMaxConnectionAge, "grpc-max-connection-age", "1h", "")
	cmd.Flags().StringVar(&grpcMaxConnectionAgeGrace, "grpc-max-connection-age-grace", "5m", "")

	// Command queue tuning (C2)
	cmd.Flags().IntVar(&writeMaxRetries, "write-max-retries", 10, "")
	cmd.Flags().IntVar(&writeMaxInflightBatches, "write-max-inflight-batches", 5, "")
	cmd.Flags().StringVar(&writeBatchTimeout, "write-batch-timeout", "30s", "")

	// Watch system tuning (C3)
	cmd.Flags().IntVar(&watcherEventBufferSize, "watcher-event-buffer-size", 10*1024, "")
	cmd.Flags().IntVar(&watchSendWorkers, "watch-send-workers", 0, "")
	cmd.Flags().StringVar(&watcherPollInterval, "watcher-poll-interval", "100ms", "")
	cmd.Flags().StringVar(&watcherHistoricalTimeout, "watcher-historical-timeout", "5s", "")
	cmd.Flags().StringVar(&watcherReplayDeliveryTimeout, "watcher-replay-delivery-timeout", "30s", "")
	cmd.Flags().StringVar(&watchFlushInterval, "watch-flush-interval", "250ms", "")
	cmd.Flags().IntVar(&maxWatchBatchSize, "max-watch-batch-size", defaultMaxWatchBatchSize, "")
	cmd.Flags().IntVar(&maxReplayConcurrency, "max-replay-concurrency", 10, "")
	cmd.Flags().IntVar(&watchPoolMaxConns, "watch-pool-max-conns", 10, "")
	cmd.Flags().IntVar(&watchPoolMinConns, "watch-pool-min-conns", 0, "")
	cmd.Flags().IntVar(&watchIndexScanLimit, "watch-index-scan-limit", 0, "")

	// Compaction acknowledgement tuning (C4)
	cmd.Flags().StringVar(&registryHeartbeatInterval, "registry-heartbeat-interval", "10s", "")
	cmd.Flags().StringVar(&registryCleanupInterval, "registry-cleanup-interval", "30s", "")
	cmd.Flags().StringVar(&registryTTL, "registry-ttl", "1h", "")
	registerRemovedFlags(cmd.Flags())

	// Revision sequencer tuning (C5)
	cmd.Flags().Int64Var(&sequenceBumpSize, "sequence-bump-size", 100000, "")
	cmd.Flags().Int64Var(&sequenceBumpThreshold, "sequence-bump-threshold", 50000, "")
	cmd.Flags().StringVar(&watermarkSyncInterval, "watermark-sync-interval", "100ms", "")
	cmd.Flags().StringVar(&stuckWatermarkTimeout, "stuck-watermark-timeout", "5s", "")

	// Compaction tuning (C6)
	cmd.Flags().StringVar(&compactionInterval, "compaction-interval", "3s", "")
	cmd.Flags().Int64Var(&compactionGap, "compaction-gap", 100000, "")
	cmd.Flags().StringVar(&notifyMode, "notify-mode", "auto", "")
	cmd.Flags().StringVar(&notifyProbeTimeout, "notify-probe-timeout", "500ms", "")
	cmd.Flags().StringVar(&notifyPollLeaderInterval, "notify-poll-leader-interval", "1s", "")
	cmd.Flags().StringVar(&notifyPollWatermarkInterval, "notify-poll-watermark-interval", "250ms", "")
	cmd.Flags().StringVar(&notifyPollPatternInterval, "notify-poll-pattern-interval", "1s", "")
	cmd.Flags().StringVar(&notifyPollAckInterval, "notify-poll-ack-interval", "500ms", "")
	cmd.Flags().StringVar(&notifyPollCompactionInterval, "notify-poll-compaction-interval", "2s", "")

	// Lease management (C7)
	cmd.Flags().Int64Var(&maxLeaseTTL, "max-lease-ttl", 9000000000, "")
	cmd.Flags().IntVar(&maxExpiredLeasesPerCycle, "max-expired-leases-per-cycle", 200, "")

	// RPC timeouts (C8)
	cmd.Flags().StringVar(&putTimeout, "put-timeout", "10s", "")
	cmd.Flags().StringVar(&txnTimeout, "txn-timeout", "10s", "")
	cmd.Flags().StringVar(&rangeRequestTimeout, "range-request-timeout", server.DefaultRangeRequestTimeout.String(), "")
	cmd.Flags().StringVar(&rangeRequestMaxTimeout, "range-request-max-timeout", "0", "")

	// Profiling and logging (C16/C17)
	cmd.Flags().IntVar(&blockProfileRate, "block-profile-rate", defaultBlockProfileRate, "")
	cmd.Flags().IntVar(&mutexProfileFraction, "mutex-profile-fraction", defaultMutexProfileFraction, "")
	cmd.Flags().IntVar(&slowRequestLogRate, "slow-request-log-rate", 100, "")

	// GC tuning (C19)
	cmd.Flags().IntVar(&gcPercent, "gc-percent", defaultGCPercent, "")
	cmd.Flags().Int64Var(&memLimit, "mem-limit", 0, "")

	// Connection pool lifetime/health (C9)
	cmd.Flags().StringVar(&poolMaxConnLifetime, "pool-max-conn-lifetime", "30m", "")
	cmd.Flags().StringVar(&poolMaxConnLifetimeJitter, "pool-max-conn-lifetime-jitter", "5m", "")
	cmd.Flags().StringVar(&poolMaxConnIdleTime, "pool-max-conn-idle-time", "10m", "")
	cmd.Flags().StringVar(&poolHealthCheckPeriod, "pool-health-check-period", "30s", "")
	cmd.Flags().IntVar(&writePoolStatementCache, "write-pool-statement-cache", 256, "")
	cmd.Flags().IntVar(&readPoolStatementCache, "read-pool-statement-cache", 512, "")

	// Range multiplexer tuning (C10)

	// Key lookup batcher tuning (C11)

	// Event fetch batcher tuning (C14)

	// Pool acquire timeout (defense-in-depth)
	cmd.Flags().StringVar(&poolAcquireTimeout, "pool-acquire-timeout", "30s", "")

	// Sequencer tuning (C12)
	cmd.Flags().Uint64Var(&sequencerBatchSize, "sequencer-batch-size", 10000, "")

	// Cache tuning (C13)

	// Cache toggle + Pebble disk cache tuning (C18)

	// Maintenance tuning (C14)
	cmd.Flags().Int64Var(&dbSizeQuota, "db-size-quota", 8589934592, "")
	cmd.Flags().IntVar(&snapshotChunkSize, "snapshot-chunk-size", 65536, "")

	// PostgreSQL maintenance (C20)
	cmd.Flags().BoolVar(&pgMaintenanceEnabled, "pg-maintenance-enabled", true, "")
	cmd.Flags().StringVar(&pgMaintenanceInterval, "pg-maintenance-interval", "5m", "")
	cmd.Flags().StringVar(&pgVacuumCooldown, "pg-vacuum-cooldown", "30m", "")
	cmd.Flags().StringVar(&pgAnalyzeCooldown, "pg-analyze-cooldown", "1h", "")
	cmd.Flags().StringVar(&pgReindexCooldown, "pg-reindex-cooldown", "24h", "")
	cmd.Flags().Int64Var(&pgDeadTupleThreshold, "pg-dead-tuple-threshold", 10000, "")
	cmd.Flags().Float64Var(&pgDeadTupleRatio, "pg-dead-tuple-ratio", 0.05, "")
	cmd.Flags().Float64Var(&pgIndexBloatThreshold, "pg-index-bloat-threshold", 0.3, "")
	cmd.Flags().IntVar(&pgVacuumParallelWorkers, "pg-vacuum-parallel-workers", 0, "")
	cmd.Flags().StringVar(&pgMaintenanceTimeBudget, "pg-maintenance-time-budget", "60s", "")
	cmd.Flags().StringVar(&pgMaintenanceWindow, "pg-maintenance-window", "", "")
	cmd.Flags().StringVar(&pgMaintenanceLogRetention, "pg-maintenance-log-retention", "24h", "")

	// Compaction tuning (C15)
	cmd.Flags().Int64Var(&revisionBlockSize, "revision-block-size", 10000, "")
	cmd.Flags().IntVar(&compactionBatchSize, "compaction-batch-size", 10000, "")
	cmd.Flags().StringVar(&compactionWorkMem, "compaction-work-mem", "256MB", "")
	cmd.Flags().StringVar(&compactionStatementTimeout, "compaction-statement-timeout", "60s", "")
	cmd.Flags().StringVar(&compactionLockTimeout, "compaction-lock-timeout", "5s", "")

	return cmd
}

func TestResolveRangeInflightLimits(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name              string
		effectiveReadPool int
		materializing     int
		countOnly         int
		wantMaterializing int
		wantCountOnly     int
	}{
		{name: "small pool", effectiveReadPool: 4, materializing: -1, countOnly: -1, wantMaterializing: 1, wantCountOnly: 1},
		{name: "typical pool", effectiveReadPool: 50, materializing: -1, countOnly: -1, wantMaterializing: 6, wantCountOnly: 12},
		{name: "large pool capped", effectiveReadPool: 350, materializing: -1, countOnly: -1, wantMaterializing: 8, wantCountOnly: 16},
		{name: "explicit limits", effectiveReadPool: 50, materializing: 3, countOnly: 7, wantMaterializing: 3, wantCountOnly: 7},
		{name: "explicit unbounded", effectiveReadPool: 50, materializing: 0, countOnly: 0, wantMaterializing: 0, wantCountOnly: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			materializing, countOnly := resolveRangeInflightLimits(tt.effectiveReadPool, tt.materializing, tt.countOnly)
			assert.Equal(t, tt.wantMaterializing, materializing)
			assert.Equal(t, tt.wantCountOnly, countOnly)
		})
	}
}

// resetFlags resets all global flag variables to their zero values.
func resetFlags() {
	port = ""
	pprofPort = ""
	certFile = ""
	keyFile = ""
	clientCertAuth = false
	clientCertExpectedURISAN = ""
	trustedCAFile = ""
	trustedCAKeyFile = ""
	backendType = ""
	postgresDSN = ""
	postgresDSNFile = ""
	postgresMaxConnections = 0
	jsonLogs = false
	maxRequestBytes = 0
	maxDeleteRange = 0
	maxRestoreBytes = 0
	maxRangeResponseBytes = 0
	latestDirectRangeMaxInflight = 0
	latestDirectRangeEncodedBudgetBytes = 0
	canonicalPrefixShadowEnabled = false
	canonicalPrefixShadowPageSize = 0
	canonicalPrefixShadowVerifyInterval = ""
	writePoolMaxConns = 0
	writePoolMinConns = 0
	readPoolMaxConns = 0
	readPoolMinConns = 0
	readPoolShards = 0
	writeBatchSize = 0
	writeBatchWaitMs = 0
	writeTimerFlushMode = false
	leaderHeartbeatInterval = ""
	leaderLeaseTimeout = ""
	grpcAddress = ""
	pprofAddress = ""
	adminEnabled = false
	adminMetricsDir = ""
	adminMetricsMaxDisk = 0
	writeExecutors = 0
	progressInterval = ""
	syncCommit = ""
	logLevel = ""
	// gRPC server tuning (C1)
	slowOperationThresholdFlag = ""
	grpcInitialWindowSize = 0
	grpcInitialConnWindowSize = 0
	grpcStreamWorkers = 0
	grpcMaxConcurrentStreams = 0
	grpcKeepaliveTime = ""
	grpcKeepaliveTimeout = ""
	grpcKeepaliveEnforcementMinTime = ""
	grpcMaxConnectionAge = ""
	grpcMaxConnectionAgeGrace = ""
	// Command queue tuning (C2)
	writeMaxRetries = 0
	writeMaxInflightBatches = 0
	writeBatchTimeout = ""
	// Watch system tuning (C3)
	watcherEventBufferSize = 0
	watcherPollInterval = ""
	watcherHistoricalTimeout = ""
	watcherReplayDeliveryTimeout = ""
	watchFlushInterval = ""
	maxWatchBatchSize = 0
	maxReplayConcurrency = 0
	watchPoolMaxConns = 0
	// Compaction acknowledgement tuning (C4)
	registryHeartbeatInterval = ""
	registryCleanupInterval = ""
	registryTTL = ""
	// Revision sequencer tuning (C5)
	sequenceBumpSize = 0
	sequenceBumpThreshold = 0
	watermarkSyncInterval = ""
	stuckWatermarkTimeout = ""
	// Compaction tuning (C6)
	compactionInterval = ""
	compactionGap = 0
	notifyMode = ""
	notifyProbeTimeout = ""
	notifyPollLeaderInterval = ""
	notifyPollWatermarkInterval = ""
	notifyPollPatternInterval = ""
	notifyPollAckInterval = ""
	notifyPollCompactionInterval = ""
	// Lease management (C7)
	maxLeaseTTL = 0
	maxExpiredLeasesPerCycle = 0
	// RPC timeouts (C8)
	putTimeout = ""
	txnTimeout = ""
	// Profiling and logging (C16/C17)
	blockProfileRate = 0
	mutexProfileFraction = 0
	slowRequestLogRate = 0
	// GC tuning (C19)
	gcPercent = 0
	memLimit = 0
	// Connection pool lifetime/health (C9)
	poolMaxConnLifetime = ""
	poolMaxConnLifetimeJitter = ""
	poolMaxConnIdleTime = ""
	poolHealthCheckPeriod = ""
	writePoolStatementCache = 0
	readPoolStatementCache = 0
	// Range multiplexer tuning (C10)
	// Key lookup batcher tuning (C11)
	// Event fetch batcher tuning (C14)
	// Pool acquire timeout (defense-in-depth)
	poolAcquireTimeout = ""
	// Sequencer tuning (C12)
	sequencerBatchSize = 0
	// Cache tuning (C13)
	// Cache toggle + Pebble disk cache tuning (C18)
	// Maintenance tuning (C14)
	dbSizeQuota = 0
	snapshotChunkSize = 0
	// Compaction tuning (C15)
	revisionBlockSize = 0
	compactionBatchSize = 0
	compactionStatementTimeout = ""
	compactionLockTimeout = ""
}

func TestValidateLatestDirectRangeEncodingConfig(t *testing.T) {
	tests := []struct {
		name         string
		lifecycle    int
		budget       int64
		responseMax  int64
		materialized int
		wantErr      string
	}{
		{name: "disabled"},
		{name: "enabled", lifecycle: 16, budget: 1 << 30, responseMax: 256 << 20, materialized: 16},
		{name: "negative lifecycle", lifecycle: -1, wantErr: "cannot be negative"},
		{name: "one setting", lifecycle: 1, wantErr: "enabled together"},
		{name: "response limit disabled", lifecycle: 1, budget: 1, materialized: 1, wantErr: "max-range-response-bytes"},
		{name: "response limit above grpc maximum", lifecycle: 1, budget: math.MaxInt32 + 1, responseMax: math.MaxInt32 + 1, materialized: 1, wantErr: "at most"},
		{name: "materialization unbounded", lifecycle: 1, budget: 1, responseMax: 1, wantErr: "range-max-inflight"},
		{name: "lifecycle too low", lifecycle: 1, budget: 1, responseMax: 1, materialized: 2, wantErr: "must be at least"},
		{name: "budget too low", lifecycle: 1, budget: 1, responseMax: 2, materialized: 1, wantErr: "must be at least"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			latestDirectRangeMaxInflight = tt.lifecycle
			latestDirectRangeEncodedBudgetBytes = tt.budget
			maxRangeResponseBytes = tt.responseMax
			rangeMaxInflight = tt.materialized
			err := validateLatestDirectRangeEncodingConfig()
			if tt.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tt.wantErr)
		})
	}
	resetFlags()
}

// Note: Tests that use t.Setenv cannot use t.Parallel() — this is a Go testing
// framework restriction. Only tests that don't modify the environment use t.Parallel().

func TestRangeRequestTimeoutConfig(t *testing.T) {
	// Flag bindings and environment variables are process-global, so keep these serial.
	tests := []struct {
		name    string
		flag    string
		env     string
		value   string
		cli     string
		want    time.Duration
		wantErr bool
	}{
		{name: "fallback default", flag: "range-request-timeout", want: 30 * time.Second},
		{name: "maximum default", flag: "range-request-max-timeout"},
		{name: "fallback env", flag: "range-request-timeout", env: "DOVETAIL_RANGE_REQUEST_TIMEOUT", value: "45s", want: 45 * time.Second},
		{name: "maximum env", flag: "range-request-max-timeout", env: "DOVETAIL_RANGE_REQUEST_MAX_TIMEOUT", value: "2m", want: 2 * time.Minute},
		{name: "fallback cli wins", flag: "range-request-timeout", env: "DOVETAIL_RANGE_REQUEST_TIMEOUT", value: "45s", cli: "5s", want: 5 * time.Second},
		{name: "maximum cli wins", flag: "range-request-max-timeout", env: "DOVETAIL_RANGE_REQUEST_MAX_TIMEOUT", value: "2m", cli: "0"},
		{name: "zero fallback accepted", flag: "range-request-timeout", cli: "0"},
		{name: "invalid fallback env", flag: "range-request-timeout", env: "DOVETAIL_RANGE_REQUEST_TIMEOUT", value: "invalid", wantErr: true},
		{name: "invalid maximum cli", flag: "range-request-max-timeout", cli: "invalid", wantErr: true},
		{name: "negative fallback cli", flag: "range-request-timeout", cli: "-1s", wantErr: true},
		{name: "negative maximum env", flag: "range-request-max-timeout", env: "DOVETAIL_RANGE_REQUEST_MAX_TIMEOUT", value: "-1s", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			resetFlags()
			cmd := newTestCmd()
			t.Setenv("DOVETAIL_RANGE_REQUEST_TIMEOUT", "")
			t.Setenv("DOVETAIL_RANGE_REQUEST_MAX_TIMEOUT", "")
			if tt.env != "" {
				t.Setenv(tt.env, tt.value)
			}
			if tt.cli != "" {
				require.NoError(t, cmd.ParseFlags([]string{"--" + tt.flag + "=" + tt.cli}))
			}
			require.NoError(t, resolveEnvVars(cmd))
			value := rangeRequestTimeout
			if tt.flag == "range-request-max-timeout" {
				value = rangeRequestMaxTimeout
			}
			got, err := parseNonNegativeDuration(tt.flag, value)
			if tt.wantErr {
				require.ErrorContains(t, err, tt.flag)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestParseNonNegativeDuration(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		value   string
		want    time.Duration
		wantErr bool
	}{
		{name: "zero", value: "0"},
		{name: "positive", value: "1m30s", want: 90 * time.Second},
		{name: "sub-millisecond", value: "1us", want: time.Microsecond},
		{name: "negative", value: "-1ns", wantErr: true},
		{name: "malformed", value: "invalid", wantErr: true},
		{name: "overflow", value: "999999999999999h", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := parseNonNegativeDuration("range-request-timeout", tt.value)
			if tt.wantErr {
				require.ErrorContains(t, err, "range-request-timeout")
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestResolveEnvVars(t *testing.T) {
	tests := []struct {
		name      string
		envVars   map[string]string
		cliArgs   []string
		checkFlag string
		want      string
	}{
		{
			name:      "env var used when flag not set",
			envVars:   map[string]string{"DOVETAIL_PORT": "2379"},
			cliArgs:   nil,
			checkFlag: "port",
			want:      "2379",
		},
		{
			name:      "explicit flag overrides env var",
			envVars:   map[string]string{"DOVETAIL_PORT": "2379"},
			cliArgs:   []string{"--port=9999"},
			checkFlag: "port",
			want:      "9999",
		},
		{
			name:      "default used when neither flag nor env var set",
			checkFlag: "port",
			want:      "3379",
		},
		{
			name:      "bool env var true",
			envVars:   map[string]string{"DOVETAIL_CLIENT_CERT_AUTH": "true"},
			checkFlag: "client-cert-auth",
			want:      "true",
		},
		{
			name:      "bool env var false",
			envVars:   map[string]string{"DOVETAIL_CLIENT_CERT_AUTH": "false"},
			checkFlag: "client-cert-auth",
			want:      "false",
		},
		{
			name:      "expected client URI SAN env var",
			envVars:   map[string]string{"DOVETAIL_CLIENT_CERT_EXPECTED_URI_SAN": "spiffe://example.org/ns/default/sa/dovetail"},
			checkFlag: "client-cert-expected-uri-san",
			want:      "spiffe://example.org/ns/default/sa/dovetail",
		},
		{
			name:      "expected client URI SAN CLI overrides env var",
			envVars:   map[string]string{"DOVETAIL_CLIENT_CERT_EXPECTED_URI_SAN": "spiffe://example.org/env"},
			cliArgs:   []string{"--client-cert-expected-uri-san=spiffe://example.org/cli"},
			checkFlag: "client-cert-expected-uri-san",
			want:      "spiffe://example.org/cli",
		},
		{
			name:      "int64 env var for max-request-bytes",
			envVars:   map[string]string{"DOVETAIL_MAX_REQUEST_BYTES": "4194304"},
			checkFlag: "max-request-bytes",
			want:      "4194304",
		},
		{
			name:      "int64 env var for max-range-response-bytes",
			envVars:   map[string]string{"DOVETAIL_MAX_RANGE_RESPONSE_BYTES": "67108864"},
			checkFlag: "max-range-response-bytes",
			want:      "67108864",
		},
		{
			name:      "int32 env var for write-pool-max-conns",
			envVars:   map[string]string{"DOVETAIL_WRITE_POOL_MAX_CONNS": "50"},
			checkFlag: "write-pool-max-conns",
			want:      "50",
		},
		{
			name:      "int env var for write-batch-size",
			envVars:   map[string]string{"DOVETAIL_WRITE_BATCH_SIZE": "2000"},
			checkFlag: "write-batch-size",
			want:      "2000",
		},
		{
			name:      "timer flush mode env var",
			envVars:   map[string]string{"DOVETAIL_WRITE_FLUSH_MODE_TIMER": "true"},
			checkFlag: "write-flush-mode-timer",
			want:      "true",
		},
		{
			name:      "timer flush CLI overrides env var",
			envVars:   map[string]string{"DOVETAIL_WRITE_FLUSH_MODE_TIMER": "true"},
			cliArgs:   []string{"--write-flush-mode-timer=false"},
			checkFlag: "write-flush-mode-timer",
			want:      "false",
		},
		{
			name:      "grpc-address env var",
			envVars:   map[string]string{"DOVETAIL_GRPC_ADDRESS": "0.0.0.0:50051"},
			checkFlag: "grpc-address",
			want:      "0.0.0.0:50051",
		},
		{
			name:      "json-logs env var",
			envVars:   map[string]string{"DOVETAIL_JSON_LOGS": "true"},
			checkFlag: "json-logs",
			want:      "true",
		},
		{
			name:      "leader-heartbeat-interval env var",
			envVars:   map[string]string{"DOVETAIL_LEADER_HEARTBEAT_INTERVAL": "2s"},
			checkFlag: "leader-heartbeat-interval",
			want:      "2s",
		},
		{
			name:      "pprof-port env var",
			envVars:   map[string]string{"DOVETAIL_PPROF_PORT": "7070"},
			checkFlag: "pprof-port",
			want:      "7070",
		},
		{
			name:      "cert-file env var",
			envVars:   map[string]string{"DOVETAIL_CERT_FILE": "/etc/dovetail/server.crt"},
			checkFlag: "cert-file",
			want:      "/etc/dovetail/server.crt",
		},
		{
			name:      "backend env var",
			envVars:   map[string]string{"DOVETAIL_BACKEND": "postgres"},
			checkFlag: "backend",
			want:      "postgres",
		},
		{
			name:      "max-delete-range env var",
			envVars:   map[string]string{"DOVETAIL_MAX_DELETE_RANGE": "50000"},
			checkFlag: "max-delete-range",
			want:      "50000",
		},
		{
			name:      "postgres max connections env var",
			envVars:   map[string]string{"DOVETAIL_POSTGRES_MAX_CONNECTIONS": "120"},
			checkFlag: "postgres-max-connections",
			want:      "120",
		},
		{
			name:      "read-pool-max-conns env var",
			envVars:   map[string]string{"DOVETAIL_READ_POOL_MAX_CONNS": "60"},
			checkFlag: "read-pool-max-conns",
			want:      "60",
		},
		{
			name:      "leader-lease-timeout env var",
			envVars:   map[string]string{"DOVETAIL_LEADER_LEASE_TIMEOUT": "10s"},
			checkFlag: "leader-lease-timeout",
			want:      "10s",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			resetFlags()
			cmd := newTestCmd()

			// Set env vars
			for k, v := range tt.envVars {
				t.Setenv(k, v)
			}

			// Parse CLI args (simulates command-line usage)
			if len(tt.cliArgs) > 0 {
				require.NoError(t, cmd.ParseFlags(tt.cliArgs))
			}

			// Run the resolver
			err := resolveEnvVars(cmd)
			require.NoError(t, err)

			// Look up the flag value, checking both Flags() and PersistentFlags()
			f := lookupFlag(cmd, tt.checkFlag)
			require.NotNil(t, f, "flag %q not found", tt.checkFlag)
			assert.Equal(t, tt.want, f.Value.String())
		})
	}
}

func TestResolveEnvVars_InvalidValues(t *testing.T) {
	tests := []struct {
		name    string
		envVars map[string]string
		wantErr string
	}{
		{
			name:    "invalid bool env var",
			envVars: map[string]string{"DOVETAIL_CLIENT_CERT_AUTH": "notabool"},
			wantErr: "DOVETAIL_CLIENT_CERT_AUTH",
		},
		{
			name:    "invalid int64 env var",
			envVars: map[string]string{"DOVETAIL_MAX_REQUEST_BYTES": "notanumber"},
			wantErr: "DOVETAIL_MAX_REQUEST_BYTES",
		},
		{
			name:    "invalid int32 env var",
			envVars: map[string]string{"DOVETAIL_WRITE_POOL_MAX_CONNS": "abc"},
			wantErr: "DOVETAIL_WRITE_POOL_MAX_CONNS",
		},
		{
			name:    "invalid int env var",
			envVars: map[string]string{"DOVETAIL_WRITE_BATCH_SIZE": "xyz"},
			wantErr: "DOVETAIL_WRITE_BATCH_SIZE",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			resetFlags()
			cmd := newTestCmd()

			for k, v := range tt.envVars {
				t.Setenv(k, v)
			}

			err := resolveEnvVars(cmd)
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.wantErr)
		})
	}
}

// TestRemovedFlags verifies that removed flags are still accepted (with any
// value, from the command line or the environment), ignored, hidden, and
// marked deprecated.
func TestRemovedFlags(t *testing.T) {
	tests := []struct {
		name    string
		args    []string
		envVars map[string]string
	}{
		{name: "bare bool form", args: []string{"--watch-index-polling"}},
		{name: "explicit true", args: []string{"--watch-index-polling=true"}},
		{name: "explicit false", args: []string{"--watch-index-polling=false"}},
		{name: "non-bool value", args: []string{"--watch-index-polling=legacy"}},
		{name: "sync timeout duration", args: []string{"--watch-sync-timeout=5s"}},
		{name: "sync timeout garbage", args: []string{"--watch-sync-timeout", "not-a-duration"}},
		{name: "commit skew", args: []string{"--write-commit-skew-window=128", "--write-commit-skew-max-wait=2ms"}},
		{name: "commit skew garbage", args: []string{"--write-commit-skew-max-wait", "not-a-duration"}},
		{name: "stuck watermark threshold", args: []string{"--stuck-watermark-threshold=100"}},
		{name: "environment", envVars: map[string]string{
			"DOVETAIL_WATCH_INDEX_POLLING":        "true",
			"DOVETAIL_WATCH_SYNC_TIMEOUT":         "garbage",
			"DOVETAIL_WRITE_COMMIT_SKEW_WINDOW":   "128",
			"DOVETAIL_WRITE_COMMIT_SKEW_MAX_WAIT": "garbage",
			"DOVETAIL_STUCK_WATERMARK_THRESHOLD":  "100",
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			resetFlags()
			cmd := newTestCmd()
			for k, v := range tt.envVars {
				t.Setenv(k, v)
			}
			require.NoError(t, cmd.ParseFlags(tt.args))
			require.NoError(t, resolveEnvVars(cmd))
			require.Empty(t, cmd.Flags().Args())
		})
	}

	resetFlags()
	cmd := newTestCmd()
	for _, name := range []string{"watch-index-polling", "watch-sync-timeout", "write-commit-skew-window", "write-commit-skew-max-wait", "stuck-watermark-threshold"} {
		f := cmd.Flags().Lookup(name)
		require.NotNil(t, f, name)
		assert.True(t, f.Hidden, name)
		assert.NotEmpty(t, f.Deprecated, name)
	}
}

func TestResolveEnvVars_AllBindings(t *testing.T) {
	t.Parallel()

	// Verify that every entry in envVarBindings corresponds to a registered flag
	resetFlags()
	cmd := newTestCmd()
	for _, b := range envVarBindings {
		t.Run(b.flag, func(t *testing.T) {
			t.Parallel()
			f := cmd.Flags().Lookup(b.flag)
			if f == nil {
				f = cmd.PersistentFlags().Lookup(b.flag)
			}
			require.NotNil(t, f, "flag %q referenced in envVarBindings but not registered on command", b.flag)
		})
	}
}

func TestConfiguredFlagSource(t *testing.T) {
	tests := []struct {
		name       string
		envValue   string
		cliArgs    []string
		wantSet    bool
		wantSource string
	}{
		{name: "default", wantSource: "default"},
		{name: "environment", envValue: "50", wantSet: true, wantSource: "environment"},
		{name: "flag", cliArgs: []string{"--lease-pool-max-conns=0"}, wantSet: true, wantSource: "flag"},
		{name: "flag wins", envValue: "50", cliArgs: []string{"--lease-pool-max-conns=0"}, wantSet: true, wantSource: "flag"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			resetFlags()
			cmd := newTestCmd()
			if tt.envValue != "" {
				t.Setenv("DOVETAIL_LEASE_POOL_MAX_CONNS", tt.envValue)
			}
			if len(tt.cliArgs) > 0 {
				require.NoError(t, cmd.ParseFlags(tt.cliArgs))
			}
			require.NoError(t, resolveEnvVars(cmd))
			set, source := configuredFlagSource(cmd, "lease-pool-max-conns", "DOVETAIL_LEASE_POOL_MAX_CONNS")
			assert.Equal(t, tt.wantSet, set)
			assert.Equal(t, tt.wantSource, source)
		})
	}
}

func TestBuildPoolSizingOverridesPreservesExplicitValues(t *testing.T) {
	t.Run("explicit zero flag", func(t *testing.T) {
		resetFlags()
		cmd := newTestCmd()
		require.NoError(t, cmd.ParseFlags([]string{"--lease-pool-max-conns=0", "--write-pool-min-conns=4"}))
		require.NoError(t, resolveEnvVars(cmd))

		overrides := buildPoolSizingOverrides(cmd)
		assert.True(t, overrides.LeaseMax.Set)
		assert.Zero(t, overrides.LeaseMax.Value)
		assert.True(t, overrides.WriteMin.Set)
		assert.Equal(t, int32(4), overrides.WriteMin.Value)
		assert.False(t, overrides.ReadMax.Set)
	})

	t.Run("environment override", func(t *testing.T) {
		resetFlags()
		cmd := newTestCmd()
		t.Setenv("DOVETAIL_READ_POOL_MAX_CONNS", "60")
		require.NoError(t, resolveEnvVars(cmd))

		overrides := buildPoolSizingOverrides(cmd)
		assert.True(t, overrides.ReadMax.Set)
		assert.Equal(t, int32(60), overrides.ReadMax.Value)
		assert.False(t, overrides.WriteMax.Set)
	})
}

func TestResolvePostgresDSN(t *testing.T) {
	tests := []struct {
		name       string
		cliArgs    []string
		envVars    map[string]string
		setupFiles func(t *testing.T, tmpDir string) // optional setup for file-based tests
		wantDSN    string
		wantSource string
		wantErr    string
	}{
		{
			name:       "DSN from flag",
			cliArgs:    []string{"--postgres-dsn=postgres://flag@localhost/db"},
			wantDSN:    "postgres://flag@localhost/db",
			wantSource: "flag",
		},
		{
			name:       "DSN from env var",
			envVars:    map[string]string{"DOVETAIL_POSTGRES_DSN": "postgres://env@localhost/db"},
			wantDSN:    "postgres://env@localhost/db",
			wantSource: "environment",
		},
		{
			name:       "DSN flag overrides DSN env var",
			cliArgs:    []string{"--postgres-dsn=postgres://flag@localhost/db"},
			envVars:    map[string]string{"DOVETAIL_POSTGRES_DSN": "postgres://env@localhost/db"},
			wantDSN:    "postgres://flag@localhost/db",
			wantSource: "flag",
		},
		{
			name:    "neither DSN nor DSN file set",
			wantErr: "postgres DSN required",
		},
		{
			name:    "DSN file does not exist",
			cliArgs: []string{"--postgres-dsn-file=/nonexistent/path/dsn"},
			wantErr: "failed to read postgres DSN file",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			resetFlags()
			cmd := newTestCmd()

			for k, v := range tt.envVars {
				t.Setenv(k, v)
			}

			if len(tt.cliArgs) > 0 {
				require.NoError(t, cmd.ParseFlags(tt.cliArgs))
			}

			dsn, source, err := resolvePostgresDSN(cmd)

			if tt.wantErr != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantErr)
				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.wantDSN, dsn)
			assert.Equal(t, tt.wantSource, source)
		})
	}
}

func TestResolvePostgresDSN_FileFlag(t *testing.T) {
	resetFlags()
	cmd := newTestCmd()

	tmpDir := t.TempDir()
	dsnFile := filepath.Join(tmpDir, "postgres-dsn")
	require.NoError(t, os.WriteFile(dsnFile, []byte("postgres://file@localhost/db\n"), 0640))

	require.NoError(t, cmd.ParseFlags([]string{"--postgres-dsn-file=" + dsnFile}))

	dsn, source, err := resolvePostgresDSN(cmd)
	require.NoError(t, err)
	assert.Equal(t, "postgres://file@localhost/db", dsn)
	assert.Contains(t, source, "file")
}

func TestResolvePostgresDSN_FileEnvVar(t *testing.T) {
	resetFlags()
	cmd := newTestCmd()

	tmpDir := t.TempDir()
	dsnFile := filepath.Join(tmpDir, "postgres-dsn")
	require.NoError(t, os.WriteFile(dsnFile, []byte("postgres://envfile@localhost/db\n"), 0640))

	t.Setenv("DOVETAIL_POSTGRES_DSN_FILE", dsnFile)

	dsn, source, err := resolvePostgresDSN(cmd)
	require.NoError(t, err)
	assert.Equal(t, "postgres://envfile@localhost/db", dsn)
	assert.Contains(t, source, "file")
}

func TestResolvePostgresDSN_EmptyFile(t *testing.T) {
	resetFlags()
	cmd := newTestCmd()

	tmpDir := t.TempDir()
	dsnFile := filepath.Join(tmpDir, "postgres-dsn-empty")
	require.NoError(t, os.WriteFile(dsnFile, []byte("  \n  "), 0640))

	require.NoError(t, cmd.ParseFlags([]string{"--postgres-dsn-file=" + dsnFile}))

	_, _, err := resolvePostgresDSN(cmd)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "is empty")
}

func TestResolvePostgresDSN_ConflictDSNFlagAndFileEnv(t *testing.T) {
	resetFlags()
	cmd := newTestCmd()

	tmpDir := t.TempDir()
	dsnFile := filepath.Join(tmpDir, "postgres-dsn")
	require.NoError(t, os.WriteFile(dsnFile, []byte("postgres://file@localhost/db"), 0640))

	require.NoError(t, cmd.ParseFlags([]string{"--postgres-dsn=postgres://flag@localhost/db"}))
	t.Setenv("DOVETAIL_POSTGRES_DSN_FILE", dsnFile)

	_, _, err := resolvePostgresDSN(cmd)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "conflicting configuration")
}

func TestResolvePostgresDSN_ConflictBothEnvVars(t *testing.T) {
	resetFlags()
	cmd := newTestCmd()

	tmpDir := t.TempDir()
	dsnFile := filepath.Join(tmpDir, "postgres-dsn")
	require.NoError(t, os.WriteFile(dsnFile, []byte("postgres://file@localhost/db"), 0640))

	t.Setenv("DOVETAIL_POSTGRES_DSN", "postgres://env@localhost/db")
	t.Setenv("DOVETAIL_POSTGRES_DSN_FILE", dsnFile)

	_, _, err := resolvePostgresDSN(cmd)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "conflicting configuration")
}

func TestResolvePostgresDSN_ConflictDSNEnvAndFileFlag(t *testing.T) {
	resetFlags()
	cmd := newTestCmd()

	tmpDir := t.TempDir()
	dsnFile := filepath.Join(tmpDir, "postgres-dsn")
	require.NoError(t, os.WriteFile(dsnFile, []byte("postgres://file@localhost/db"), 0640))

	require.NoError(t, cmd.ParseFlags([]string{"--postgres-dsn-file=" + dsnFile}))
	t.Setenv("DOVETAIL_POSTGRES_DSN", "postgres://env@localhost/db")

	_, _, err := resolvePostgresDSN(cmd)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "conflicting configuration")
}

// TestDefaultWatcherEventBufferSize_Is512 pins the shipped per-watcher event
// channel capacity default. The newTestCmd helper registers this flag with a
// 10*1024 sentinel default, so nothing else asserts the production value; this
// test locks it so a future edit cannot silently revert the memory win.
//
// Intentionally not t.Parallel: the sibling tests in this package mutate
// process-global flags/env serially, so running serially keeps their ordering
// undisturbed.
func TestDefaultWatcherEventBufferSize_Is512(t *testing.T) {
	require.Equal(t, 512, defaultWatcherEventBufferSize)
}

func TestAdminMetricsRoute(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name    string
		enabled bool
		path    string
		want    int
	}{
		{"disabled", false, "/metrics", http.StatusNotFound},
		{"store unavailable", true, "/metrics", http.StatusServiceUnavailable},
		{"exact path", true, "/metrics/", http.StatusNotFound},
		{"existing JSON endpoint", true, "/admin/api/metrics", http.StatusOK},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			w := httptest.NewRecorder()
			newAdminMux(&server.Server{}, tt.enabled).ServeHTTP(w, httptest.NewRequest(http.MethodGet, tt.path, nil))
			require.Equal(t, tt.want, w.Code)
		})
	}
}
