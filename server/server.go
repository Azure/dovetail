// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/soheilhy/cmux"
	"golang.org/x/sync/semaphore"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/status"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/backend/postgres"
	"github.com/Azure/dovetail/pkg/adminstore"
	"github.com/Azure/dovetail/pkg/logger"
	pb "github.com/Azure/dovetail/proto"
	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
)

const (
	slowOperationThreshold = 250 * time.Millisecond

	// httpShutdownTimeout is the maximum time allowed for in-flight HTTP requests
	// to complete during server shutdown.
	httpShutdownTimeout = 2 * time.Second
)

// slowRequestLogCounter is used to sample slow request warnings (1 in 100)
var slowRequestLogCounter atomic.Uint64

var NewBroadcasterFn func(store Storer) Broadcaster

// grpcStreamWorkerCount returns the number of gRPC stream workers to use.
// When configured as 0, it defaults to runtime.NumCPU().
func grpcStreamWorkerCount(configured uint32) uint32 {
	if configured > 0 {
		return configured
	}
	n := max(runtime.NumCPU(), 4)
	return uint32(n)
}

type Options struct {
	Port string
	// ListenAddress overrides the public bind address (host:port). Empty uses :Port.
	ListenAddress string
	Backend       backend.Backend

	MaxWatchBatchSize int

	// TLS configuration
	CertFile                 string // Path to server TLS certificate
	KeyFile                  string // Path to server TLS private key
	ClientCertAuth           bool   // Enable client certificate authentication
	ClientCertExpectedURISAN string // Required URI SAN in verified client certificates (empty disables the restriction)
	TrustedCAFile            string // Path to trusted CA certificate for client cert verification
	TrustedCAKeyFile         string // Path to trusted CA private key (used to issue intra-cluster peer certs)

	// Batching configuration
	WriteBatchSize      int  // Maximum commands per write batch
	WriteBatchWaitMs    int  // Maximum wait time (ms) before flushing write batch
	WriteTimerFlushMode bool // Intentionally accumulate commands until the batch wait expires

	// Test configuration
	SkipInitialDiscovery bool // Skip initial WatchRegistry discovery for faster test startup

	// Request limits
	MaxRequestBytes       int64 // Maximum size of any request in bytes (default 1.5 MiB)
	MaxDeleteRange        int64 // Maximum keys per DeleteRange operation (0 = unlimited)
	MaxRestoreBytes       int64 // Maximum total upload size of a Restore RPC in bytes (0 = unlimited)
	MaxRangeResponseBytes int64 // Maximum serialized unary Range response size (0 = unlimited)

	// Admin UI configuration
	AdminEnabled         bool   // Enable the embedded admin dashboard (default true)
	AdminMetricsDir      string // Directory for admin metrics PebbleDB store
	AdminMetricsMaxDisk  int64  // Max disk usage for admin metrics store in bytes (0 = default 64 MB)
	PGHealthEnabled      bool   // Enable the PostgreSQL health collector (default true when AdminEnabled)
	PGHostMetricsEnabled bool   // Enable Layer-2 system_stats host metrics (default true when PGHealthEnabled)

	// Worker tuning
	WriteExecutors   int           // Number of parallel write executors (default 8)
	ProgressInterval time.Duration // Interval for watch progress notifications (default 5s)
	SyncCommit       string        // PostgreSQL synchronous_commit setting ("on"/"off"/"local")

	// gRPC server tuning (C1)
	SlowOperationThreshold          time.Duration // Threshold for logging slow gRPC operations (default 250ms)
	GRPCInitialWindowSize           int32         // Per-stream flow control window size (default 256 KiB)
	GRPCInitialConnWindowSize       int32         // Per-connection flow control window size (default 2 MiB)
	GRPCStreamWorkers               uint32        // Number of goroutines for processing gRPC streams (default 64)
	GRPCMaxConcurrentStreams        uint32        // Max concurrent streams per gRPC connection (default 256, 0 = unlimited)
	GRPCKeepaliveTime               time.Duration // Interval between server keepalive pings (default 5s)
	GRPCKeepaliveTimeout            time.Duration // Timeout waiting for keepalive ping ack (default 1s)
	GRPCKeepaliveEnforcementMinTime time.Duration // Min interval between client pings (default 5s)
	GRPCMaxConnectionAge            time.Duration // Max age of a gRPC connection before graceful close (0 = disabled)
	GRPCMaxConnectionAgeGrace       time.Duration // Grace period after MaxConnectionAge before forceful close

	// Command queue tuning (C2)
	WriteMaxRetries         int           // Max retries for write conflicts (default 10)
	WriteMaxInflightBatches int           // Max concurrent in-flight batches per executor (default 10)
	WriteBatchTimeout       time.Duration // Context timeout for executing a single batch group (default 30s)
	WriteCommitSkewWindow   int64         // Max revision lead allowed before completion briefly waits (default 128)
	WriteCommitSkewMaxWait  time.Duration // Max delay before publishing a far-ahead completion (default 2ms)

	// Watch system tuning (C3)
	WatcherEventBufferSize              int           // Capacity of each watcher's event channel (default 2048)
	WatcherPollInterval                 time.Duration // How often a watcher polls for new events (default 100ms)
	RangeMaxInflight                    int           // Max concurrent prefix-range (LIST) responses materialized; 0 = unbounded
	RangeCountMaxInflight               int           // Max concurrent count-only ranges; 0 = unbounded
	LatestDirectRangeMaxInflight        int           // Max latest direct Range responses across materialization and encoding; 0 = disabled
	LatestDirectRangeEncodedBudgetBytes int64         // Max protobuf payload bytes retained by latest direct Range responses; 0 = disabled
	BinaryLoggingEnabled                bool          // Disable direct Range encoding when programmatic gRPC binary logging is active
	CanonicalPrefixShadowEnabled        bool          // Build and verify a non-serving canonical Kubernetes prefix count shadow
	CanonicalPrefixShadowPageSize       int           // Deprecated; retained for configuration compatibility
	CanonicalPrefixShadowVerifyInterval time.Duration // SQL verification cadence for published shadow snapshots
	WatcherHistoricalTimeout            time.Duration // Timeout for historical event snapshot acquisition (default 5s)
	WatchFlushInterval                  time.Duration // How often watch responses flush accumulated events (default 250ms)
	WatcherReplayDeliveryTimeout        time.Duration // Per-event delivery timeout during historical replay (default 30s)
	MaxReplayConcurrency                int           // Max admitted replay pages through publication (default 4)
	WatchPoolMaxConns                   int           // Max connections in dedicated watch pool (0 = auto-size from read pool)
	WatchIndexScanLimit                 int           // Max entries per watch index scan / historical replay page (default 5000)
	WatchIndexPolling                   bool          // Poll the per-pattern watch index for live events instead of tailing kv_events (legacy)

	// WatchSendWorkers controls the shared watch send-worker pool: a fixed pool
	// of goroutines drains watchers' event channels and delivers to gRPC, instead
	// of one send goroutine per watch. Watchers are statically sharded to workers
	// by watch ID, bounding watch-delivery scheduler wakeups to the worker count
	// rather than the watcher count; slow clients are isolated onto dedicated
	// goroutines (spillover) so they can't stall shard-mates. 0 (default)
	// auto-sizes the pool from GOMAXPROCS; a negative value disables it (legacy
	// per-watch delivery goroutine); a positive value sets an explicit count.
	WatchSendWorkers int

	// Watch registry tuning (C4)
	RegistryHeartbeatInterval time.Duration // How often each instance heartbeats watch patterns (default 10s)
	RegistryCleanupInterval   time.Duration // How often the registry scans for stale patterns (default 30s)
	RegistryTTL               time.Duration // How long a pattern registration remains valid (default 1h)
	WatchSyncTimeout          time.Duration // Max time to wait for peers to ack a new watch pattern (default 2s)

	// Revision sequencer tuning (C5)
	SequenceBumpSize        int64         // How much to increment the sequence when bumping (default 100000)
	SequenceBumpThreshold   int64         // How close to upperBound before triggering a bump (default 50000)
	WatermarkSyncInterval   time.Duration // How often the watermark is synced to the database (default 100ms)
	StuckWatermarkThreshold int64         // Pending heap size above which we check for stuck watermark (default 100)
	StuckWatermarkTimeout   time.Duration // How long the watermark must be stuck before recovery (default 5s)

	// Compaction tuning (C6)
	CompactionInterval time.Duration // How often the background compaction worker runs (default 3s)
	CompactionGap      int64         // Revisions behind current at which compacted revision is auto-advanced (default 100000)

	// Notification mode (Postgres LISTEN/NOTIFY)
	NotifyMode                   string        // "auto" (default), "notify" (force), or "poll" (force)
	NotifyProbeTimeout           time.Duration // Timeout for the startup LISTEN/NOTIFY probe (default 500ms)
	NotifyPollLeaderInterval     time.Duration // Poll cadence for leader changes (default 1s)
	NotifyPollWatermarkInterval  time.Duration // Poll cadence for watermark advances (default 250ms)
	NotifyPollPatternInterval    time.Duration // Poll cadence for watch pattern changes (default 1s)
	NotifyPollAckInterval        time.Duration // Poll cadence for watch_registry_ack advances (default 500ms)
	NotifyPollCompactionInterval time.Duration // Poll cadence for compaction advances (default 2s)

	// Lease management (C7)
	MaxLeaseTTL              int64 // Maximum lease TTL in seconds (default 9000000000)
	MaxExpiredLeasesPerCycle int   // Max expired leases processed per expiry cycle (default 1000)

	// RPC timeouts (C8)
	PutTimeout             time.Duration // Context timeout for Put RPC (default 10s)
	TxnTimeout             time.Duration // Context timeout for Txn RPC (default 10s)
	RangeRequestTimeout    time.Duration // Unary Range fallback when no client deadline (0 = default 30s)
	RangeRequestMaxTimeout time.Duration // Optional maximum unary Range duration, including client deadlines (0 = disabled)

	// Logging (C17)
	SlowRequestLogRate int // Log every Nth slow request to reduce log volume (default 100)

	// Connection pool tuning (C9)
	PoolMaxConnLifetime       time.Duration // Max lifetime of a connection before replacement (default 30m)
	PoolMaxConnLifetimeJitter time.Duration // Randomness added to conn lifetimes (default 5m)
	PoolMaxConnIdleTime       time.Duration // Max idle time before connection is closed (default 10m)
	PoolHealthCheckPeriod     time.Duration // Interval between health checks on idle connections (default 30s)
	WritePoolStatementCache   int           // Prepared statements cached per write connection (default 256)
	ReadPoolStatementCache    int           // Prepared statements cached per read connection (default 512)

	// Pool acquire timeout (defense-in-depth)
	PoolAcquireTimeout time.Duration // Max time to wait for a pool connection when caller has no deadline (default 30s)

	// Sequencer tuning (C12)
	SequencerBatchSize uint64 // Sequence IDs allocated per batch from PostgreSQL (default 1000)

	// PostgreSQL maintenance (C20)
	PGMaintenance PGMaintenanceConfig

	// Maintenance tuning (C14)
	DbSizeQuota       int64 // Database size quota reported in Status RPC in bytes (default 8 GB)
	SnapshotChunkSize int   // Size of each chunk when streaming snapshots in bytes (default 64 KB)

	// Compaction tuning (C15)
	RevisionBlockSize   int64  // Revisions allocated per sequence block (default 10000)
	CompactionBatchSize int    // Rows deleted per batch during background compaction (CLI default 10000; 0 falls back to the Store default of 1000)
	CompactionWorkMem   string // SET LOCAL work_mem for Phase 3 compaction anti-join (default "256MB")

	// CompactionStatementTimeout bounds a single compaction DELETE statement
	// (SET LOCAL statement_timeout) so a runaway DELETE cannot hold kv_events
	// locks indefinitely. 0 = disabled (no timeout GUC applied); NewServer/the
	// Store applies no default. The 60s default is applied by the CLI flag
	// `--compaction-statement-timeout`.
	CompactionStatementTimeout time.Duration
	// CompactionLockTimeout bounds how long a compaction statement waits for a
	// lock before aborting (SET LOCAL lock_timeout). 0 = disabled (no timeout
	// GUC applied); NewServer/the Store applies no default. The 5s default is
	// applied by the CLI flag `--compaction-lock-timeout`.
	CompactionLockTimeout time.Duration

	// Leader election configuration (always-on)
	LeaderElection *LeaderElectionConfig
}

type clusterInfo struct {
	clusterID uint64
	memberID  uint64
	raftTerm  uint64
}

type Server struct {
	etcdserverpb.UnimplementedKVServer
	etcdserverpb.UnimplementedWatchServer
	etcdserverpb.UnimplementedLeaseServer

	opts                 *Options
	cancelFn             context.CancelFunc
	mux                  cmux.CMux
	server               *grpc.Server
	httpServer           *http.Server
	ownedPublicListener  net.Listener
	boundRevisionAddress string

	clusterInfo clusterInfo

	store       Storer
	broadcaster Broadcaster
	instanceID  string // Instance ID for multi-instance lease expiration tracking

	commandQueue *CommandQueue
	leaseBatcher *leaseBatcher

	// rangeInflightSem bounds the number of prefix-range (LIST) responses being
	// materialized concurrently. A LIST storm (thousands of uncoordinated
	// full-namespace LISTs) otherwise materializes thousands of large result sets
	// at once, exploding the live heap and making the server GC-bound. nil =
	// unbounded (default). Set via Options.RangeMaxInflight.
	rangeInflightSem chan struct{}
	// rangeCountInflightSem separately bounds count-only ranges. They use little
	// Go heap but can still saturate PostgreSQL CPU and I/O under a request storm.
	rangeCountInflightSem chan struct{}
	// rangeLifecycleSem bounds latest direct responses from before materialization
	// until their encoded payload is handed to grpc-go.
	rangeLifecycleSem chan struct{}
	// rangeEncodedSem accounts exact protobuf payload bytes until grpc-go releases
	// its final buffer reference or abandons the send.
	rangeEncodedSem           *semaphore.Weighted
	rangeEncodingMetrics      rangeEncodingMetrics
	rangeBinaryLoggingEnabled bool
	// rangeSetIdentityCompressor is overridden only by focused interceptor tests.
	rangeSetIdentityCompressor func(context.Context) error

	maintenanceHandler etcdserverpb.MaintenanceServer
	clusterHandler     etcdserverpb.ClusterServer

	// watchSendShards holds one work queue per send worker when the shared watch
	// send-worker pool is active (see resolveWatchSendWorkers; on by default). A
	// watcher with pending events is enqueued (deduped via WatcherInfo.sendQueued)
	// onto shard watchID % len(shards); the owning worker drains its channel and
	// delivers to gRPC. This bounds watch-delivery wakeups to the worker count
	// instead of the watcher count. Nil when the pool is disabled (legacy
	// per-watch stream() delivery).
	watchSendShards []*watchSendShard

	// metricsRecorder tracks per-RPC latency and error data for the admin dashboard.
	// Nil when the admin UI is disabled.
	metricsRecorder *MetricsRecorder

	// adminStore is the PebbleDB-backed metrics store for the admin dashboard.
	// Nil when the admin UI is disabled.
	adminStore *adminstore.Store

	// adminCollector gathers metrics and writes them to adminStore.
	// Nil when the admin UI is disabled.
	adminCollector *AdminCollector

	// pgHealthCollector gathers PostgreSQL cluster-health snapshots.
	// Nil when the admin UI is disabled or the backend is not postgres.
	pgHealthCollector *PGHealthCollector

	// grpcConnStats tracks active gRPC connections via stats.Handler.
	grpcConnStats *grpcConnStats

	// activeWatchStreams counts the number of active Watch() gRPC streams.
	activeWatchStreams atomic.Int64

	// Lifetime counters incremented only by the winning streamSender.fail call.
	watchStreamDeliveryStalls atomic.Int64
	watchStreamSendTimeouts   atomic.Int64
	watchStreamSendErrors     atomic.Int64

	// leaderElection manages leader election for multi-instance support.
	// Always initialized when LeaderElectionConfig is provided in Options.
	leaderElection         *LeaderElection
	revisionController     *RevisionController
	fencedServer           *grpc.Server
	revisionWorkerRequests chan struct{}
	revisionWorkersDone    chan struct{}
	closed                 atomic.Bool
	requestMu              sync.Mutex
	requestWG              sync.WaitGroup
	completionsClosed      bool // Protected by requestMu; closes before requestWG.Wait.
	closeOnce              sync.Once
	closeErr               error
	revisionWorkersCancel  context.CancelFunc

	// revisionService exposes RevisionSequencer over gRPC for follower instances.
	// Started when this instance becomes leader, stopped when leadership is lost.
	revisionService *RevisionService

	// leaderForwarder forwards mutating RPCs (and canonical count reads) to the
	// current leader when this instance is a follower. Nil in single-instance
	// mode. Active on followers so all writes converge on the single leader.
	leaderForwarder *leaderForwarder

	// intraClusterIssuer issues short-lived peer certificates for intra-cluster
	// gRPC (RevisionService listener and remote revision client). Initialized
	// in Open() when ClientCertAuth is enabled and a TrustedCAKeyFile is set.
	intraClusterIssuer *intraClusterCertIssuer

	// trustedCAPool is the parsed --trusted-ca-file pool, retained for reuse
	// by intra-cluster TLS configuration after configureTLS().
	trustedCAPool *x509.CertPool

	// leaseExpirationCtx/Cancel control the lease expiration worker lifecycle.
	// When leader election is active, the worker only runs on the leader.
	leaseExpirationCtx    context.Context
	leaseExpirationCancel context.CancelFunc
	leaseExpirationMu     sync.Mutex

	wg sync.WaitGroup
}

func NewServer(opts *Options) (*Server, error) {
	if opts.RangeRequestTimeout < 0 {
		return nil, errors.New("range-request-timeout must not be negative")
	}
	if opts.RangeRequestMaxTimeout < 0 {
		return nil, errors.New("range-request-max-timeout must not be negative")
	}
	if err := validateRangeEncodingOptions(opts); err != nil {
		return nil, err
	}
	info := clusterInfo{
		clusterID: opts.Backend.GetClusterID(),
		memberID:  rand.Uint64(),
		raftTerm:  1,
	}

	store := NewStore(opts.Backend)

	// Wire configurable tuning parameters to the concrete Store before Open() is called.
	if concreteStore, ok := store.(*Store); ok {
		concreteStore.compactionInterval = opts.CompactionInterval
		concreteStore.compactionGap = opts.CompactionGap
		concreteStore.sequenceBumpSize = opts.SequenceBumpSize
		concreteStore.sequenceBumpThreshold = opts.SequenceBumpThreshold
		concreteStore.watermarkSyncInterval = opts.WatermarkSyncInterval
		concreteStore.stuckWatermarkThreshold = opts.StuckWatermarkThreshold
		concreteStore.stuckWatermarkTimeout = opts.StuckWatermarkTimeout
		concreteStore.sequencerBatchSize = opts.SequencerBatchSize
		concreteStore.compactionBatchSize = opts.CompactionBatchSize
		concreteStore.compactionWorkMem = opts.CompactionWorkMem
		concreteStore.compactionStatementTimeout = opts.CompactionStatementTimeout
		concreteStore.compactionLockTimeout = opts.CompactionLockTimeout
		concreteStore.pgMaintenanceConfig = opts.PGMaintenance
		concreteStore.canonicalPrefixShadowEnabled = opts.CanonicalPrefixShadowEnabled
		concreteStore.canonicalPrefixShadowPageSize = opts.CanonicalPrefixShadowPageSize
		concreteStore.canonicalPrefixShadowVerifyInterval = opts.CanonicalPrefixShadowVerifyInterval
	}

	// Generate instance ID for multi-instance lease expiration tracking
	hostname, _ := os.Hostname()
	instanceID := fmt.Sprintf("%s-%d-%d", hostname, os.Getpid(), time.Now().UnixNano())

	s := &Server{
		opts:                      opts,
		clusterInfo:               info,
		store:                     store,
		instanceID:                instanceID,
		rangeBinaryLoggingEnabled: binaryLoggingConfigured(opts),

		maintenanceHandler: &maintenanceHandler{
			clusterInfo:    info,
			store:          store,
			snapshotChSize: opts.SnapshotChunkSize,
			dbSizeQuota:    opts.DbSizeQuota,
		},
		clusterHandler: &clusterHandler{
			clusterInfo: info,
			opts:        opts,
			store:       store,
		},
	}

	if err := s.configureRevisionRuntime(); err != nil {
		_ = store.(*Store).sequenceManager.Close()
		return nil, err
	}

	// Initialize command queue for batching operations
	s.commandQueue = NewCommandQueue(s, opts.WriteBatchSize, opts.WriteBatchWaitMs)

	// Bound concurrent LIST materialization if configured (0 = unbounded).
	if opts.RangeMaxInflight > 0 {
		s.rangeInflightSem = make(chan struct{}, opts.RangeMaxInflight)
	}
	if opts.RangeCountMaxInflight > 0 {
		s.rangeCountInflightSem = make(chan struct{}, opts.RangeCountMaxInflight)
	}
	if opts.LatestDirectRangeMaxInflight > 0 {
		s.rangeLifecycleSem = make(chan struct{}, opts.LatestDirectRangeMaxInflight)
		s.rangeEncodedSem = semaphore.NewWeighted(opts.LatestDirectRangeEncodedBudgetBytes)
	}

	// Initialize lease batcher to coalesce concurrent lease ops onto few connections
	s.leaseBatcher = newLeaseBatcher(s)

	// Initialize metrics recorder when admin UI is enabled
	if opts.AdminEnabled {
		s.metricsRecorder = NewMetricsRecorder()
	}

	// Resolve the Notifier transport (LISTEN/NOTIFY vs polling) and install it
	// on the Store, WatchRegistry, RevisionSequencer (later, in Store.Open),
	// and LeaderElection so all four cross-instance wake-up channels use the
	// same transport. This must happen after store + leaderElection are
	// constructed but before Open is called so initial listeners pick it up.
	if pgBackend, ok := opts.Backend.(*postgres.Backend); ok {
		notifier := resolveNotifier(opts, pgBackend)
		if concreteStore, ok := store.(*Store); ok {
			concreteStore.SetNotifier(notifier)
			if wr := concreteStore.GetWatchRegistry(); wr != nil {
				wr.SetNotifier(notifier)
				if opts.NotifyPollAckInterval > 0 {
					wr.pollAckInterval = opts.NotifyPollAckInterval
				}
			}
		}
		if s.leaderElection != nil {
			s.leaderElection.SetNotifier(notifier)
		}
	}

	return s, nil
}

// resolveNotifier picks a Notifier implementation according to opts.NotifyMode.
// In "auto" mode it probes the backend; otherwise it honours the operator's
// explicit choice. The chosen transport is logged once at INFO.
func resolveNotifier(opts *Options, pgBackend *postgres.Backend) Notifier {
	mode := strings.ToLower(strings.TrimSpace(opts.NotifyMode))
	if mode == "" {
		mode = "auto"
	}

	pollInterval := opts.NotifyPollWatermarkInterval
	if pollInterval <= 0 {
		pollInterval = 250 * time.Millisecond
	}

	switch mode {
	case "notify":
		logger.Info("Notify transport selected: LISTEN/NOTIFY (forced by config)", "notify_mode", "notify", "source", "config")
		return NewPGNotifier(pgBackend.GetPool())
	case "poll":
		logger.Info("Notify transport selected: polling (forced by config)", "notify_mode", "poll", "source", "config")
		return NewPollNotifier(pollInterval)
	default: // auto
		probeTimeout := opts.NotifyProbeTimeout
		if probeTimeout <= 0 {
			probeTimeout = 500 * time.Millisecond
		}
		ctx, cancel := context.WithTimeout(context.Background(), probeTimeout+time.Second)
		defer cancel()
		result := pgBackend.ProbeNotify(ctx, probeTimeout)
		if result.Supported {
			logger.Info("Notify transport selected: LISTEN/NOTIFY (backend probe succeeded)", "notify_mode", "notify", "source", "auto")
			return NewPGNotifier(pgBackend.GetPool())
		}
		logger.Info("Notify transport selected: polling (backend does not support LISTEN/NOTIFY)",
			"notify_mode", "poll",
			"source", "auto",
			"probe_result", result.Reason)
		return NewPollNotifier(pollInterval)
	}
}

// configureTLS creates a TLS configuration based on the server options.
func (s *Server) configureTLS() (*tls.Config, error) {
	if err := validateExpectedClientCertURISANOptions(s.opts); err != nil {
		return nil, err
	}
	if s.opts.CertFile == "" || s.opts.KeyFile == "" {
		return nil, nil // No TLS configuration
	}

	// Load server certificate and key
	cert, err := tls.LoadX509KeyPair(s.opts.CertFile, s.opts.KeyFile)
	if err != nil {
		return nil, fmt.Errorf("failed to load server certificate: %w", err)
	}

	tlsConfig := &tls.Config{
		Certificates: []tls.Certificate{cert},
		NextProtos:   []string{"h2", "http/1.1"}, // Add ALPN support
		MinVersion:   tls.VersionTLS12,
	}

	// Configure client certificate authentication if enabled
	if s.opts.ClientCertAuth {
		if s.opts.TrustedCAFile == "" {
			return nil, errors.New("client cert auth enabled but no trusted CA file specified")
		}

		// Load CA certificate for client verification
		caCert, err := os.ReadFile(s.opts.TrustedCAFile)
		if err != nil {
			return nil, fmt.Errorf("failed to read trusted CA file: %w", err)
		}

		caCertPool := x509.NewCertPool()
		if !caCertPool.AppendCertsFromPEM(caCert) {
			return nil, errors.New("failed to parse trusted CA certificate")
		}

		tlsConfig.ClientAuth = tls.RequireAndVerifyClientCert
		tlsConfig.ClientCAs = caCertPool
		s.trustedCAPool = caCertPool
	}
	if s.opts.ClientCertExpectedURISAN != "" {
		expected := s.opts.ClientCertExpectedURISAN
		tlsConfig.VerifyConnection = func(state tls.ConnectionState) error {
			return requireExpectedClientCertURISAN(state, expected)
		}
	}

	return tlsConfig, nil
}

// intraClusterServerTLSConfig returns a *tls.Config for an intra-cluster
// gRPC listener (currently the RevisionService) when client-cert auth is
// enabled and an intra-cluster issuer has been initialized. It requires
// verified peer certs signed by the trusted CA. Returns nil when intra-
// cluster mTLS is not configured, in which case the listener falls back
// to plaintext (legacy behavior, logged as a warning at startup).
func (s *Server) intraClusterServerTLSConfig() *tls.Config {
	if s.intraClusterIssuer == nil || s.trustedCAPool == nil {
		return nil
	}
	return &tls.Config{
		MinVersion:     tls.VersionTLS12,
		GetCertificate: s.intraClusterIssuer.GetCertificate,
		ClientAuth:     tls.RequireAndVerifyClientCert,
		ClientCAs:      s.trustedCAPool,
	}
}

// intraClusterClientTLSConfig returns a *tls.Config for dialing an intra-
// cluster gRPC peer (currently the leader's RevisionService) when client-
// cert auth is enabled and an intra-cluster issuer has been initialized.
// Returns nil when intra-cluster mTLS is not configured, in which case
// the caller falls back to plaintext (legacy behavior). The returned
// config presents this instance's short-lived peer cert via the issuer
// and verifies the server's cert against the trusted CA pool.
func (s *Server) intraClusterClientTLSConfig() *tls.Config {
	if s.intraClusterIssuer == nil || s.trustedCAPool == nil {
		return nil
	}
	return &tls.Config{
		MinVersion:           tls.VersionTLS12,
		GetClientCertificate: s.intraClusterIssuer.GetClientCertificate,
		RootCAs:              s.trustedCAPool,
	}
}

// buildIntraClusterSANs derives the SAN entries to embed in this instance's
// intra-cluster peer certificate from the configured gRPC address. The host
// portion may be empty (e.g. ":50051"), in which case we still include
// "localhost" and 127.0.0.1 so loopback handshakes succeed; otherwise the
// host is added as either an IP SAN or a DNS SAN depending on its form.
func buildIntraClusterSANs(le *LeaderElectionConfig) (intraClusterSANs, error) {
	sans := intraClusterSANs{
		CommonName: "dovetail-intracluster",
		DNSNames:   []string{"localhost"},
		IPs:        []net.IP{net.ParseIP("127.0.0.1"), net.ParseIP("::1")},
	}
	if le == nil || le.GRPCAddress == "" {
		return sans, nil
	}
	host, _, err := net.SplitHostPort(le.GRPCAddress)
	if err != nil {
		// Treat the entire string as a hostname when no port is present.
		host = le.GRPCAddress
	}
	if host == "" || host == "localhost" || host == "127.0.0.1" || host == "::1" {
		return sans, nil
	}
	if ip := net.ParseIP(host); ip != nil {
		sans.IPs = append(sans.IPs, ip)
		return sans, nil
	}
	sans.DNSNames = append(sans.DNSNames, host)
	return sans, nil
}

func (s *Server) Open(ctx context.Context) (openErr error) {
	if store, ok := s.store.(*Store); ok {
		store.serverOwner = s
	}
	defer func() {
		if openErr != nil {
			_ = s.Close()
		}
	}()
	serverOpenStart := time.Now()
	ctx, s.cancelFn = context.WithCancel(ctx)

	// Configure TLS if specified
	tlsStart := time.Now()
	tlsConfig, err := s.configureTLS()
	if err != nil {
		return fmt.Errorf("failed to configure TLS: %w", err)
	}
	logger.InfoContext(ctx, "Server opened", "section", "tls_config", "duration", time.Since(tlsStart))

	if !s.opts.ClientCertAuth {
		logger.WarnContext(ctx, "client-cert-auth is not enabled; KV API accepts unauthenticated connections — enable --client-cert-auth for production deployments")
	}

	// Initialize the intra-cluster cert issuer when client-cert auth is enabled
	// and a CA key has been provided. This issues short-lived peer certs used
	// by the RevisionService listener and the remote revision client so that
	// intra-cluster gRPC can require mutual TLS without operators having to
	// pre-issue per-node peer certs.
	if s.opts.ClientCertAuth && s.opts.TrustedCAKeyFile != "" {
		sans, err := buildIntraClusterSANs(s.opts.LeaderElection)
		if err != nil {
			return fmt.Errorf("failed to derive intra-cluster cert SANs: %w", err)
		}
		issuer, err := newIntraClusterCertIssuer(s.opts.TrustedCAFile, s.opts.TrustedCAKeyFile, sans)
		if err != nil {
			return fmt.Errorf("failed to initialize intra-cluster cert issuer: %w", err)
		}
		s.intraClusterIssuer = issuer
		issuer.Start(ctx, &s.wg)
	}

	// Create listener
	listenerStart := time.Now()
	address := s.opts.ListenAddress
	if address == "" {
		address = ":" + s.opts.Port
	}
	lis, err := net.Listen("tcp", address)
	if err != nil {
		return fmt.Errorf("failed to listen on %s: %w", address, err)
	}
	s.ownedPublicListener = lis
	if s.opts.Port == "0" || s.opts.ListenAddress != "" {
		_, s.opts.Port, _ = net.SplitHostPort(lis.Addr().String())
	}

	// Wrap listener with TLS if configured
	if tlsConfig != nil {
		lis = tls.NewListener(lis, tlsConfig)
		logger.Info("TLS enabled", "client_cert_auth", s.opts.ClientCertAuth)
	}

	// Create connection multiplexer
	mux := cmux.New(lis)

	// Match gRPC connections first (they have specific headers)
	grpcL := mux.MatchWithWriters(cmux.HTTP2MatchHeaderFieldSendSettings("content-type", "application/grpc"))

	// Match HTTP connections (everything else)
	httpL := mux.Match(cmux.HTTP1Fast())
	s.mux = mux
	logger.InfoContext(ctx, "Server opened", "section", "listener", "duration", time.Since(listenerStart))

	// Initialize gRPC connection stats handler for observability.
	s.grpcConnStats = &grpcConnStats{}

	// When TLS is enabled we terminate TLS on `lis` (before cmux) so cmux can
	// match HTTP/2 vs HTTP/1 on decrypted bytes. That layering means gRPC has
	// no TransportCredentials and peer.AuthInfo is always nil, so the peer-
	// cert interceptor cannot use credentials.TLSInfo. We instead wrap the
	// gRPC listener so each accepted connection's *tls.ConnectionState is
	// captured into a registry keyed by RemoteAddr, and the stats handler
	// injects it into per-connection contexts where interceptors can read it.
	if tlsConfig != nil {
		registry := newTLSConnRegistry()
		grpcL = newTLSTrackingListener(grpcL, registry)
		s.grpcConnStats.tlsRegistry = registry
	}

	grpcStart := time.Now()
	grpc.EnableTracing = false
	// Create gRPC server with error logging interceptors and keepalive options
	grpcOpts := []grpc.ServerOption{
		grpc.ForceServerCodecV2(&passthroughCodecV2{}),
		grpc.StatsHandler(s.grpcConnStats),
		grpc.InitialWindowSize(s.opts.GRPCInitialWindowSize),
		grpc.InitialConnWindowSize(s.opts.GRPCInitialConnWindowSize),
		grpc.NumStreamWorkers(grpcStreamWorkerCount(s.opts.GRPCStreamWorkers)),
		grpc.KeepaliveParams(keepalive.ServerParameters{
			Time:                  s.opts.GRPCKeepaliveTime,
			Timeout:               s.opts.GRPCKeepaliveTimeout,
			MaxConnectionAge:      s.opts.GRPCMaxConnectionAge,
			MaxConnectionAgeGrace: s.opts.GRPCMaxConnectionAgeGrace,
		}),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
			MinTime:             s.opts.GRPCKeepaliveEnforcementMinTime,
			PermitWithoutStream: true, // Allow pings even when no active streams
		}),
	}

	// Build interceptor chains. When client-cert-auth is enabled, prepend
	// a defense-in-depth interceptor that rejects unauthenticated peers.
	// The Range deadline bounds forwarding and encoding after auth/error-logging.
	// The leader-forward interceptor runs after the deadline policy so a
	// follower forwards mutating RPCs to the leader; it is a no-op on the
	// leader/single-instance.
	unaryInterceptors := []grpc.UnaryServerInterceptor{s.errorLoggingUnaryInterceptor, s.rangeRequestTimeoutUnaryInterceptor, s.leaderForwardUnaryInterceptor, s.rangeEncodingUnaryInterceptor}
	streamInterceptors := []grpc.StreamServerInterceptor{s.errorLoggingStreamInterceptor}
	if s.opts.ClientCertAuth {
		unaryInterceptors = append([]grpc.UnaryServerInterceptor{peerCertUnaryInterceptor}, unaryInterceptors...)
		streamInterceptors = append([]grpc.StreamServerInterceptor{peerCertStreamInterceptor}, streamInterceptors...)
	}

	// When TLS is terminated at the listener level (tls.NewListener + cmux),
	// gRPC doesn't know about the TLS state. Add passthrough credentials so
	// peer.AuthInfo is populated with TLS info for the auth interceptors.
	if tlsConfig != nil {
		grpcOpts = append(grpcOpts, grpc.Creds(newTLSPassthroughCreds()))
	}
	grpcOpts = append(grpcOpts,
		grpc.ChainUnaryInterceptor(unaryInterceptors...),
		grpc.ChainStreamInterceptor(streamInterceptors...),
	)
	if s.opts.GRPCMaxConcurrentStreams > 0 {
		grpcOpts = append(grpcOpts, grpc.MaxConcurrentStreams(s.opts.GRPCMaxConcurrentStreams))
	}
	grpcServer := grpc.NewServer(grpcOpts...)
	etcdserverpb.RegisterKVServer(grpcServer, s)
	etcdserverpb.RegisterLeaseServer(grpcServer, s)
	etcdserverpb.RegisterWatchServer(grpcServer, s)
	etcdserverpb.RegisterMaintenanceServer(grpcServer, s.maintenanceHandler)
	etcdserverpb.RegisterClusterServer(grpcServer, s.clusterHandler)
	if concreteStore, ok := s.store.(*Store); ok && concreteStore.pool != nil {
		// Stage restore uploads under the cache directory rather than the
		// world-writable /tmp. The directory is created lazily by the
		// handler so a missing cache root surfaces as a clear error on
		// the failing RPC rather than as a startup crash.
		// The restore handler creates its temp file under the OS temp dir
		// (os.CreateTemp with an empty dir), created lazily so a failure
		// surfaces on the failing RPC rather than as a startup crash.
		pb.RegisterRestoreServiceServer(grpcServer, &restoreHandler{
			store:    concreteStore,
			pool:     concreteStore.pool,
			maxBytes: s.opts.MaxRestoreBytes,
			tempDir:  "",
		})
	}

	s.server = grpcServer

	// Create HTTP server with version endpoint
	httpServer := s.createHTTPServer()
	s.httpServer = httpServer
	logger.InfoContext(ctx, "Server opened", "section", "grpc_server", "duration", time.Since(grpcStart))

	storeStart := time.Now()
	if err := s.store.Open(ctx); err != nil {
		return err
	}
	logger.InfoContext(ctx, "Server opened", "section", "store", "duration", time.Since(storeStart))

	// Initialize admin metrics store and collector when admin UI is enabled
	if s.opts.AdminEnabled && s.opts.AdminMetricsDir != "" {
		adminStart := time.Now()
		store, err := adminstore.Open(s.opts.AdminMetricsDir, s.opts.AdminMetricsMaxDisk)
		if err != nil {
			logger.WarnContext(ctx, "Failed to open admin metrics store, admin UI metrics disabled", "error", err)
		} else {
			s.adminStore = store
			// Seed RPC counters from the most recent persisted snapshot so
			// per-method Count / ErrorCount / ErrorsByCode survive a dovetail
			// restart. Without this, the chart's delta(count) math produces
			// a large negative spike at the restart boundary. Must run before
			// AdminCollector.Start so the first collected snapshot already
			// reflects the seeded values.
			if data, rerr := store.ReadLatest("rpc"); rerr != nil {
				logger.WarnContext(ctx, "Failed to read stored RPC snapshot for seeding", "error", rerr)
			} else if len(data) == 0 {
				logger.InfoContext(ctx, "No prior RPC snapshot found in adminstore; recorder starts empty")
			} else {
				var wrapper struct {
					Methods []MethodSnapshot `json:"methods"`
				}
				if uerr := json.Unmarshal(data, &wrapper); uerr != nil {
					logger.WarnContext(ctx, "Failed to parse stored RPC snapshot", "error", uerr)
				} else if len(wrapper.Methods) == 0 {
					logger.InfoContext(ctx, "Stored RPC snapshot has no methods; recorder starts empty")
				} else {
					s.metricsRecorder.Seed(wrapper.Methods)
					logger.InfoContext(ctx, "Restored RPC metrics from adminstore",
						"methods", len(wrapper.Methods))
				}
			}
			s.adminCollector = NewAdminCollector(store, s, s.metricsRecorder)
			s.adminCollector.Start(ctx)
			// Start PG health collector when the backend is postgres and the
			// operator has not explicitly disabled it.
			if s.opts.PGHealthEnabled {
				if concreteStore, ok := s.store.(*Store); ok {
					if pgBackend, ok := concreteStore.backend.(*postgres.Backend); ok {
						s.pgHealthCollector = NewPGHealthCollector(store, pgBackend)
						s.pgHealthCollector.SetHostMetricsEnabled(s.opts.PGHostMetricsEnabled)
						s.pgHealthCollector.Start(ctx)
					}
				}
			}
			logger.InfoContext(ctx, "Server opened", "section", "admin_metrics", "duration", time.Since(adminStart))
		}
	}

	// Note: loadLeases() removed for multi-instance support.
	// Leases are now queried directly from PostgreSQL, allowing all instances
	// to see the same lease state without in-memory synchronization.

	broadcasterStart := time.Now()
	broadcaster := NewBroadcasterFn(s.store)
	// Configure broadcaster settings from opts if specified
	if db, ok := broadcaster.(*DefaultBroadcaster); ok {
		if s.opts.ProgressInterval > 0 {
			db.progressInterval = s.opts.ProgressInterval
		}
		if s.opts.WatcherEventBufferSize > 0 {
			db.watcherEventBufSize = s.opts.WatcherEventBufferSize
		}
		if s.opts.WatcherPollInterval > 0 {
			db.watcherPollDuration = s.opts.WatcherPollInterval
		}
		if s.opts.WatcherHistoricalTimeout > 0 {
			db.historicalEventsTimeoutDuration = s.opts.WatcherHistoricalTimeout
		}
		if s.opts.WatcherReplayDeliveryTimeout > 0 {
			db.replayDeliveryTimeoutDuration = s.opts.WatcherReplayDeliveryTimeout
		}
		if s.opts.MaxReplayConcurrency > 0 {
			db.replayAdmission = newReplayAdmission(s.opts.MaxReplayConcurrency)
		}
		if s.opts.WatchIndexScanLimit > 0 {
			db.watchIndexScanLimit = s.opts.WatchIndexScanLimit
		}
		if !s.opts.WatchIndexPolling {
			db.useWatchTailer()
		}
	}
	s.broadcaster = broadcaster

	// Start the shared watch send-worker pool (on by default; disable with
	// WatchSendWorkers < 0), and wire it as the broadcaster's send-ready hook so
	// fan-out/replay/progress enqueue watchers onto workers instead of relying on
	// a per-watch send goroutine. Workers run under the server-lifetime ctx
	// (cancelled in Close before wg.Wait).
	if workers := resolveWatchSendWorkers(s.opts.WatchSendWorkers); workers > 0 {
		s.startWatchSendPool(ctx, workers)
		if db, ok := broadcaster.(*DefaultBroadcaster); ok {
			db.sendReadyHook = s.enqueueWatchSend
		}
	}

	// Optional capabilities keep custom stores/broadcasters compatible without
	// expanding Storer or Broadcaster. Prefer inclusive local delivery bounds.
	if store, ok := s.store.(interface{ SetMinActiveCompactionBoundFn(func() (int64, bool)) }); ok {
		if provider, ok := broadcaster.(interface{ MinActiveCompactionBound() (int64, bool) }); ok {
			store.SetMinActiveCompactionBoundFn(provider.MinActiveCompactionBound)
		}
	}
	if store, ok := s.store.(interface{ SetMinActiveRevisionFn(func() int64) }); ok {
		if provider, ok := broadcaster.(interface{ MinActiveRevision() int64 }); ok {
			store.SetMinActiveRevisionFn(provider.MinActiveRevision)
		}
	}

	// The intra-cluster listener can admit forwarded writes as soon as the
	// controller publishes readiness, so open the broadcaster first.
	if err := s.broadcaster.Open(ctx); err != nil {
		return err
	}

	// Configure watch registry and start cluster coordination
	if err := s.startRevisionRuntime(ctx); err != nil {
		return err
	}

	if store, ok := s.store.(*Store); ok {
		// Configure skipInitialDiscovery for faster test startup
		if s.opts.SkipInitialDiscovery {
			store.watchRegistry.SetSkipInitialDiscovery(true)
		}

		// Wire watch registry intervals from opts
		if s.opts.RegistryHeartbeatInterval > 0 {
			store.watchRegistry.registryHeartbeatInterval = s.opts.RegistryHeartbeatInterval
		}
		if s.opts.RegistryCleanupInterval > 0 {
			store.watchRegistry.registryCleanupInterval = s.opts.RegistryCleanupInterval
		}
		if s.opts.RegistryTTL > 0 {
			store.watchRegistry.registryTTL = s.opts.RegistryTTL
		}

		// Start watch registry cluster coordination
		if err := store.watchRegistry.Start(ctx); err != nil {
			return err
		}
	}

	logger.InfoContext(ctx, "Server opened", "section", "broadcaster", "duration", time.Since(broadcasterStart))

	logger.InfoContext(ctx, "Server startup complete", "duration", time.Since(serverOpenStart))

	s.wg.Go(func() {
		if err := s.server.Serve(grpcL); err != nil {
			// Only log fatal if the context hasn't been cancelled
			select {
			case <-ctx.Done():
				// Context was cancelled, this is expected during shutdown
				return
			default:
				// Ignore "use of closed network connection" and "server closed" errors during shutdown
				if strings.Contains(err.Error(), "closed") {
					return
				}
				logger.Error("failed to serve gRPC", "error", err)
			}
		}
	})

	// Open HTTP server
	s.wg.Go(func() {
		if err := httpServer.Serve(httpL); err != nil {
			// Only log fatal if the context hasn't been cancelled
			select {
			case <-ctx.Done():
				// Context was cancelled, this is expected during shutdown
				return
			default:
				// Ignore "use of closed network connection" and "server closed" errors during shutdown
				if strings.Contains(err.Error(), "closed") {
					return
				}
				logger.Error("failed to serve HTTP", "error", err)
			}
		}
	})

	// Open the multiplexer
	s.wg.Go(func() {
		if err := mux.Serve(); err != nil {
			// Only log fatal if the context hasn't been cancelled
			select {
			case <-ctx.Done():
				// Context was cancelled, this is expected during shutdown
				return
			default:
				// Ignore "use of closed network connection" and "server closed" errors during shutdown
				if strings.Contains(err.Error(), "closed") {
					return
				}
				logger.Error("failed to serve cmux", "error", err)
			}
		}
	})

	return nil
}

// ListenAddress returns the actual public bind address after Open has bound it.
// Call after Open returns; lifecycle operations must not run concurrently.
func (s *Server) ListenAddress() string {
	if s.ownedPublicListener == nil {
		return ""
	}
	return s.ownedPublicListener.Addr().String()
}

// RevisionAddress returns the actual intra-cluster bind address after startup.
// Like ListenAddress, call only after Open returns.
func (s *Server) RevisionAddress() string {
	return s.boundRevisionAddress
}

func (s *Server) Close() error {
	s.closeOnce.Do(func() { s.closeErr = s.closeDrained() })
	return s.closeErr
}

func (s *Server) closeDrained() error {
	s.requestMu.Lock()
	s.closed.Store(true)
	if store, ok := s.store.(*Store); ok {
		store.stopRevisionOperations()
	}
	s.requestMu.Unlock()
	var closeErr error
	// cmux closes its child listeners, not the root socket. Own the bind even
	// when Open fails before either protocol server starts serving.
	if s.ownedPublicListener != nil {
		if err := s.ownedPublicListener.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			closeErr = errors.Join(closeErr, fmt.Errorf("close public listener: %w", err))
		}
	}
	if store, ok := s.store.(*Store); ok {
		logger.Info("shutdown draining guarded operations", "phase", "operation_drain", "instance", store.instanceID, "grace", revisionDrainGrace)
		drainCtx, drainCancel := context.WithTimeout(context.Background(), revisionDrainGrace)
		firstErr := waitRevisionDrain(drainCtx, store.stopRevisionOperations())
		remaining := s.sealRevisionCompletionAdmission()
		if firstErr == nil {
			firstErr = waitRevisionDrain(drainCtx, remaining)
		}
		drainCancel()
		if err := firstErr; err != nil {
			closeErr = errors.Join(closeErr, err)
			store.cancelRevisionOperations()
			if s.commandQueue != nil {
				s.commandQueue.cancel()
			}
			if s.leaseBatcher != nil {
				s.leaseBatcher.cancel()
			}
		}
	}
	s.requestMu.Lock()
	s.completionsClosed = true
	if s.revisionWorkersCancel != nil {
		s.revisionWorkersCancel()
	}
	s.requestMu.Unlock()
	if s.fencedServer != nil {
		s.fencedServer.Stop()
	}
	if s.server != nil {
		s.server.Stop()
	}
	if s.revisionWorkersDone != nil {
		<-s.revisionWorkersDone
	}
	// Stop releases idle Watch/KeepAlive Recv calls; no request can Add now.
	s.requestWG.Wait()
	// All admitted producers have exited before queue channels are closed.
	if s.commandQueue != nil {
		s.commandQueue.Close()
	}
	if s.leaseBatcher != nil {
		s.leaseBatcher.Close()
	}
	if store, ok := s.store.(*Store); ok {
		<-store.stopRevisionOperations()
	}
	// Registry cleanup still needs the controller's live token and pools.
	if store, ok := s.store.(*Store); ok && store.watchRegistry != nil {
		closeErr = errors.Join(closeErr, store.watchRegistry.Stop())
	}

	// Gracefully shutdown HTTP server with a timeout
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), httpShutdownTimeout)
	defer shutdownCancel()
	if s.httpServer != nil {
		closeErr = errors.Join(closeErr, s.httpServer.Shutdown(shutdownCtx))
	}

	// Close the broadcaster before closing the store to ensure all goroutines
	// using snapshots are finished
	if s.broadcaster != nil {
		s.broadcaster.Close()
	}

	// Now close the multiplexer after servers have stopped
	if s.mux != nil {
		s.mux.Close()
	}
	if s.adminCollector != nil {
		s.adminCollector.Stop()
	}
	if s.pgHealthCollector != nil {
		s.pgHealthCollector.Stop()
	}
	if s.revisionController != nil {
		closeErr = errors.Join(closeErr, s.revisionController.Close())
	}

	// Cancel the context first to signal all goroutines to stop
	if s.cancelFn != nil {
		s.cancelFn()
	}

	// Mark store as shutting down BEFORE stopping leader election.
	// When leaderElection.Stop() fires OnLoseLeadership callbacks, the store's
	// stopCompactionWorker checks closed.Load() to skip starting follower listeners.
	if concreteStore, ok := s.store.(*Store); ok {
		concreteStore.closed.Store(true)
	}

	// Stop leader election before closing store (releases leadership, stops heartbeats)
	if s.leaderElection != nil {
		if err := s.leaderElection.Stop(); err != nil {
			logger.Error("failed to stop leader election", "error", err)
		}
	}

	// Stop lease expiration worker
	s.stopLeaseExpirationWorker()

	// Stop revision service (gRPC server for follower->leader communication)
	if s.revisionService != nil {
		s.revisionService.Stop()
	}
	if s.leaderForwarder != nil {
		s.leaderForwarder.Stop()
	}

	// Admission and all server workers are stopped before their pools close.
	s.wg.Wait()
	if store, ok := s.store.(*Store); ok {
		closeErr = errors.Join(closeErr, store.closeAfterDrain())
	} else if s.store != nil {
		closeErr = errors.Join(closeErr, s.store.Close())
	}

	// Collectors were joined before their backend pools were closed.
	if s.adminStore != nil {
		if err := s.adminStore.Close(); err != nil {
			logger.Error("failed to close admin metrics store", "error", err)
		}
	}

	return closeErr
}

// GetAdminStore returns the admin metrics store, or nil if admin UI is disabled.
// Used by the admin HTTP handler to serve dashboard API endpoints.
func (s *Server) GetAdminStore() *adminstore.Store {
	return s.adminStore
}

// GetMaintenanceStatus returns the current PG maintenance status as JSON, or nil.
func (s *Server) GetMaintenanceStatus() json.RawMessage {
	if concreteStore, ok := s.store.(*Store); ok {
		if concreteStore.pgMaintenance != nil {
			data, err := json.Marshal(concreteStore.pgMaintenance.Status())
			if err == nil {
				return data
			}
		}
	}
	return nil
}

// PendingCompactionCount is an on-demand exact count of compacted event rows.
type PendingCompactionCount struct {
	Timestamp         time.Time `json:"ts"`
	CompactedRevision int64     `json:"compacted_revision"`
	Count             int64     `json:"count"`
	Available         bool      `json:"available"`
	Exact             bool      `json:"exact"`
}

// CountPendingCompactionRows runs the expensive exact count only when requested.
func (s *Server) CountPendingCompactionRows(ctx context.Context) (PendingCompactionCount, error) {
	result := PendingCompactionCount{Timestamp: time.Now(), Exact: true}
	store, ok := s.store.(*Store)
	if !ok {
		return result, errors.New("pending compaction count is unavailable for this backend")
	}
	pgBackend, ok := store.backend.(*postgres.Backend)
	if !ok {
		return result, errors.New("pending compaction count is unavailable for this backend")
	}
	result.CompactedRevision = store.CompactedRevision()
	queryCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := pgBackend.GetReadPool().QueryRow(queryCtx,
		`/* dovetail:pg_health */ SELECT count(*) FROM kv_events WHERE revision < $1`,
		result.CompactedRevision,
	).Scan(&result.Count); err != nil {
		return result, fmt.Errorf("failed to count pending compaction rows: %w", err)
	}
	result.Available = true
	return result, nil
}

// GetStore returns the server's Storer instance.
// Used by integration tests to inspect watch registry state on specific server instances.
func (s *Server) GetStore() Storer {
	return s.store
}

// isFollower returns true when this instance is running in multi-instance mode
// and is NOT the current leader.  Single-instance deployments (no leader
// election) are treated as "leader" so that SafeRevision capping applies.
func (s *Server) isFollower() bool {
	if s.revisionController != nil {
		return !s.revisionController.IsLeader()
	}
	return s.leaderElection != nil && !s.leaderElection.IsLeader()
}

// ForwardedRPCCount returns the total number of RPCs this instance has forwarded
// to the leader. Used by tests to prove single-writer behavior (a follower
// forwards mutations rather than authoring them locally).
func (s *Server) ForwardedRPCCount() uint64 {
	if s.leaderForwarder == nil {
		return 0
	}
	return s.leaderForwarder.forwardedTotal.Load()
}

// IsLeader reports whether this instance is currently the elected leader.
// Single-instance deployments (no leader election) are always considered
// leader. Primarily used by integration tests.
func (s *Server) IsLeader() bool {
	if s.revisionController != nil {
		return s.revisionController.IsLeader()
	}
	return s.leaderElection == nil || s.leaderElection.IsLeader()
}

// ReleaseLeadership relinquishes leadership if this instance currently holds it,
// allowing another instance to take over. It is a no-op for single-instance
// deployments. Primarily used by integration tests to drive a deterministic
// leadership transition.
func (s *Server) ReleaseLeadership(ctx context.Context) error {
	if s.revisionController != nil {
		return s.revisionController.Relinquish(ctx)
	}
	if s.leaderElection == nil {
		return nil
	}
	return s.leaderElection.Release(ctx)
}

// gRPC interceptors for error logging

// errorLoggingUnaryInterceptor logs all errors returned from unary RPC handlers
func (s *Server) errorLoggingUnaryInterceptor(
	ctx context.Context,
	req any,
	info *grpc.UnaryServerInfo,
	handler grpc.UnaryHandler,
) (resp any, err error) {
	ctx, release, admitted := s.admitUnaryRequest(ctx, info.FullMethod)
	if !admitted {
		return nil, status.Error(codes.Unavailable, "server is draining")
	}
	defer s.requestWG.Done()
	defer release()
	start := time.Now()

	// Call the actual handler
	resp, err = handler(ctx, req)

	// Log errors and slow requests
	duration := time.Since(start)

	if err != nil {
		grpcStatus := status.Convert(err)
		// Don't log context cancellation errors - they're expected during shutdown or client disconnects
		// Check both the gRPC status code and the error message content since some libraries
		// (like some DB clients) wrap context.Canceled in other error types
		if grpcStatus.Code() != codes.Canceled &&
			!errors.Is(err, context.Canceled) &&
			!strings.Contains(err.Error(), "context canceled") {
			// Only extract client info when we're going to log
			clientAddr, userAgent, _ := getCallerInfo(ctx)
			// Expected client-caused codes are normal RPC outcomes, not server
			// faults — log at debug to avoid polluting error metrics.
			logFn := logger.ErrorContext
			if isExpectedClientCode(grpcStatus.Code()) {
				logFn = logger.DebugContext
			}
			logFn(ctx, "gRPC unary error",
				"method", info.FullMethod,
				"client", clientAddr,
				"user-agent", userAgent,
				"duration", duration,
				"error", err,
				"grpc_code", grpcStatus.Code(),
				"grpc_message", grpcStatus.Message(),
			)
		}
	} else if logger.IsDebug() {
		// Only extract client info when we're going to log
		clientAddr, userAgent, _ := getCallerInfo(ctx)
		// Log successful requests in debug mode
		logger.DebugContext(ctx, "gRPC unary success",
			"method", info.FullMethod,
			"client", clientAddr,
			"user-agent", userAgent,
			"duration", duration,
		)
	}

	// Record metrics for admin dashboard
	if s.metricsRecorder != nil {
		s.metricsRecorder.Record(info.FullMethod, duration, err)
	}

	return resp, err
}

// isExpectedClientCode reports whether a gRPC status code represents a normal,
// client-caused outcome (e.g. keepalive on an expired lease -> NotFound) rather
// than a server fault. These are surfaced to the client as the RPC status and
// should be logged at debug level, not error, to avoid polluting error metrics.
func isExpectedClientCode(code codes.Code) bool {
	switch code {
	case codes.NotFound,
		codes.AlreadyExists,
		codes.InvalidArgument,
		codes.FailedPrecondition,
		codes.OutOfRange,
		codes.Unauthenticated,
		codes.PermissionDenied:
		return true
	default:
		return false
	}
}

// errorLoggingStreamInterceptor logs all errors returned from streaming RPC handlers
func (s *Server) errorLoggingStreamInterceptor(
	srv any,
	ss grpc.ServerStream,
	info *grpc.StreamServerInfo,
	handler grpc.StreamHandler,
) error {
	if !s.admitRequest() {
		return status.Error(codes.Unavailable, "server is draining")
	}
	defer s.requestWG.Done()
	start := time.Now()
	ctx := ss.Context()

	// Call the actual handler
	err := handler(srv, ss)

	// Log errors and duration
	duration := time.Since(start)

	if err != nil {
		grpcStatus, ok := status.FromError(err)
		if !ok && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
			grpcStatus = status.FromContextError(err)
			err = grpcStatus.Err()
		}
		if grpcStatus.Code() == codes.Canceled {
			// Suppress logging for context canceled errors
			return err
		}
		// Only extract client info when we're going to log
		clientAddr, userAgent, _ := getCallerInfo(ctx)
		// Expected client-caused codes (e.g. keepalive on an expired lease) are
		// normal RPC outcomes, not server faults — log at debug to avoid noise.
		logFn := logger.ErrorContext
		if isExpectedClientCode(grpcStatus.Code()) {
			logFn = logger.DebugContext
		}
		logFn(ctx, "gRPC stream error",
			"method", info.FullMethod,
			"client", clientAddr,
			"user-agent", userAgent,
			"duration", duration,
			"error", err,
			"grpc_code", grpcStatus.Code(),
			"grpc_message", grpcStatus.Message(),
			"is_client_stream", info.IsClientStream,
			"is_server_stream", info.IsServerStream,
		)
	} else if duration > s.slowOperationThresholdValue() {
		if info.FullMethod == "/etcdserverpb.Watch/Watch" {
			return nil
		}
		// Only extract client info when we're going to log
		clientAddr, userAgent, _ := getCallerInfo(ctx)
		// Log slow successful streams for performance monitoring
		logger.WarnContext(ctx, "gRPC slow stream request",
			"method", info.FullMethod,
			"client", clientAddr,
			"user-agent", userAgent,
			"duration", duration,
			"is_client_stream", info.IsClientStream,
			"is_server_stream", info.IsServerStream,
		)
	} else if logger.IsDebug() {
		// Only extract client info when we're going to log
		clientAddr, userAgent, _ := getCallerInfo(ctx)
		// Log successful streams in debug mode
		logger.DebugContext(ctx, "gRPC stream success",
			"method", info.FullMethod,
			"client", clientAddr,
			"user-agent", userAgent,
			"duration", duration,
			"is_client_stream", info.IsClientStream,
			"is_server_stream", info.IsServerStream,
		)
	}

	// Record metrics for admin dashboard
	if s.metricsRecorder != nil {
		s.metricsRecorder.Record(info.FullMethod, duration, err)
	}

	return err
}

func (s *Server) admitRequest(method ...string) bool {
	s.requestMu.Lock()
	defer s.requestMu.Unlock()
	completion := false
	if len(method) > 0 {
		switch method[0] {
		case pb.FencedRevisionService_Complete_FullMethodName, pb.FencedRevisionService_GetState_FullMethodName, pb.FencedRevisionService_RequestRecovery_FullMethodName:
			completion = true
		}
	}
	if s.completionsClosed || (s.closed.Load() && !completion) {
		return false
	}
	s.requestWG.Add(1)
	return true
}

func (s *Server) admitUnaryRequest(ctx context.Context, method string) (context.Context, func(), bool) {
	s.requestMu.Lock()
	defer s.requestMu.Unlock()
	revisionRPC, completion := false, false
	switch method {
	case pb.FencedRevisionService_Allocate_FullMethodName:
		revisionRPC = true
	case pb.FencedRevisionService_Complete_FullMethodName, pb.FencedRevisionService_GetState_FullMethodName, pb.FencedRevisionService_RequestRecovery_FullMethodName:
		revisionRPC, completion = true, true
	}
	if s.completionsClosed || (s.closed.Load() && !completion) {
		return ctx, nil, false
	}
	release := func() {}
	if revisionRPC {
		store, ok := s.store.(*Store)
		if !ok {
			return ctx, nil, false
		}
		var err error
		ctx, release, err = store.beginRevisionRPCOperation(ctx, completion)
		if err != nil {
			return ctx, nil, false
		}
	}
	s.requestWG.Add(1)
	return ctx, release, true
}

func (s *Server) setCommonHeaders(hdr *etcdserverpb.ResponseHeader) {
	hdr.RaftTerm = s.clusterInfo.raftTerm
	hdr.ClusterId = s.clusterInfo.clusterID
	hdr.MemberId = s.clusterInfo.memberID
}

// slowOperationThresholdValue returns the configured slow operation threshold,
// falling back to the package constant if not set.
func (s *Server) slowOperationThresholdValue() time.Duration {
	if s.opts.SlowOperationThreshold > 0 {
		return s.opts.SlowOperationThreshold
	}
	return slowOperationThreshold
}

// startLeaseExpirationWorker starts the background lease expiration worker.
// Called when this instance becomes the leader, or unconditionally when no leader election.
func (s *Server) startLeaseExpirationWorker(ctx context.Context) {
	s.leaseExpirationMu.Lock()
	defer s.leaseExpirationMu.Unlock()

	// Already running?
	if s.leaseExpirationCancel != nil {
		return
	}

	s.leaseExpirationCtx, s.leaseExpirationCancel = context.WithCancel(ctx)
	leaseCtx := s.leaseExpirationCtx
	s.wg.Go(func() {
		s.leaseExpirationWorker(leaseCtx)
	})

	logger.Info("Lease expiration worker started (leader)")
}

// stopLeaseExpirationWorker stops the background lease expiration worker.
// Called when this instance loses leadership or during shutdown.
func (s *Server) stopLeaseExpirationWorker() {
	s.leaseExpirationMu.Lock()
	defer s.leaseExpirationMu.Unlock()

	if s.leaseExpirationCancel != nil {
		s.leaseExpirationCancel()
		s.leaseExpirationCancel = nil
		s.leaseExpirationCtx = nil
		logger.Info("Lease expiration worker stopped")
	}
}

// leaseExpirationWorker is the background worker that manages lease expiration
func (s *Server) leaseExpirationWorker(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			for {
				select {
				case <-ctx.Done():
					return
				default:
				}
				more, err := s.expireLeases(ctx)
				if err != nil {
					logger.InfoContext(ctx, "lease expiration worker failed", "err", err)
					break
				}
				if !more {
					break
				}
				// Yield between back-to-back cycles so queued RPCs
				// (LeaseGrant, LeaseKeepAlive, etc.) can acquire
				// write-pool connections during burst lease expiry.
				select {
				case <-ctx.Done():
					return
				case <-time.After(leaseExpiryCycleDelay):
				}
			}
		}
	}
}
