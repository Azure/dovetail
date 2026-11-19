// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/pkg/logger"
)

// Revision block allocation constants.
const (
	// defaultRevisionBlockSize is the default number of revisions allocated per
	// sequence block via nextval().
	defaultRevisionBlockSize int64 = 10_000
)

// Connection pool and backend configuration constants.
const (
	DefaultControlMaxConns int32 = 2

	// defaultCleanupChannelBufferSize is the buffer capacity for the async
	// snapshot cleanup channel. Sized large (16K) to prevent Rollback() calls
	// from blocking the critical transaction path under high read throughput.
	defaultCleanupChannelBufferSize = 16384

	// defaultCleanupWorkers is the number of goroutines that process async
	// snapshot cleanup. Sized to handle high read throughput without backpressure.
	defaultCleanupWorkers = 8

	// defaultCloseTimeout is the maximum time to wait for connection pools to
	// close during graceful shutdown before abandoning the close.
	defaultCloseTimeout = 5 * time.Second

	// cleanupRollbackTimeout bounds how long a Rollback() call may block during
	// async snapshot cleanup. If the server-side Rollback exceeds this timeout,
	// pgx destroys the connection (safe — the pool creates a replacement).
	cleanupRollbackTimeout = 5 * time.Second

	// defaultMaxConnLifetime is the maximum lifetime of a connection before it
	// is closed and replaced. Prevents stale connections from accumulating.
	defaultMaxConnLifetime = 30 * time.Minute

	// defaultMaxConnLifetimeJitter adds randomness to connection lifetimes to
	// prevent all connections from expiring simultaneously.
	defaultMaxConnLifetimeJitter = 5 * time.Minute

	// defaultMaxConnIdleTime is how long a connection can remain idle before
	// being closed, freeing resources on the PostgreSQL server.
	defaultMaxConnIdleTime = 10 * time.Minute

	// defaultHealthCheckPeriod is the interval between health checks on idle
	// connections in the pool.
	defaultHealthCheckPeriod = 30 * time.Second

	// defaultAcquireTimeout is the maximum time to wait for a connection from
	// the pool before returning an error. Acts as a safety net when callers
	// don't set a context deadline — prevents indefinite blocking when all
	// connections are in use.
	defaultAcquireTimeout = 30 * time.Second

	// writePoolStatementCacheSize is the number of prepared statements cached
	// per write pool connection. Sized for the write workload's statement diversity.
	writePoolStatementCacheSize = 256

	// readPoolStatementCacheSize is the number of prepared statements cached
	// per read pool connection. Larger than write pool because read queries
	// have more variety (range queries, key lookups, snapshots).
	readPoolStatementCacheSize = 512

	// DefaultWriteMaxConns is the default maximum number of connections in
	// the write pool. Sized for the default 8 write executors x 10 in-flight
	// batches = 80 concurrent batches, with headroom. This exceeds PostgreSQL's
	// stock max_connections=100 when combined with the read and lease pools;
	// see the connection-budget note below. Tune via --write-pool-max-conns.
	DefaultWriteMaxConns int32 = 100

	// DefaultWriteMinConns is the default minimum number of connections kept
	// warm in the write pool to avoid cold-start latency spikes.
	DefaultWriteMinConns int32 = 10

	// DefaultReadMaxConns is the default maximum number of connections in the
	// read pool. The read pool budget is dynamically sized by ComputePoolBudget()
	// to carve out the dedicated watch pool and the replay semaphore; direct range
	// and point-get queries share the remaining headroom.
	//
	// NOTE: Total connections (150 read + 100 write + 128 lease = 378) exceed
	// PostgreSQL's default max_connections=100. Production deployments must
	// increase PostgreSQL max_connections to at least
	// ReadMaxConns + WriteMaxConns + LeasePoolMaxConns.
	DefaultReadMaxConns int32 = 150

	// DefaultReadMinConns is the default minimum number of connections kept
	// warm in the read pool.
	DefaultReadMinConns int32 = 10

	// DefaultLeasePoolMaxConns is the default maximum connections for the
	// dedicated lease pool. Each keepalive holds a connection across a read
	// (GetLease), an UPDATE (KeepaliveLeaseNew), and a commit, so real hold
	// times are well above 1ms and the prior default of 20 saturated under
	// high lease fan-out: at ~10K keepalives/sec the pool ran fully acquired
	// and acquires routinely exceeded the 100ms "slow lease pool acquire"
	// warn threshold. 128 connections clear that backlog with headroom;
	// validated on a 100-client load test where 20 produced a steady warning
	// flood and 128 eliminated it. Deployments can still tune this via
	// --lease-pool-max-conns (0 = use the shared write pool).
	DefaultLeasePoolMaxConns int32 = 128

	// DefaultLeasePoolMinConns is the default minimum connections kept warm
	// in the lease pool.
	DefaultLeasePoolMinConns int32 = 5
)

// rollbackWithTimeout issues a Rollback with a bounded timeout so a slow
// or unreachable server cannot block the caller indefinitely. If the
// Rollback exceeds cleanupRollbackTimeout, pgx destroys the connection
// (safe — the pool creates a replacement).
func rollbackWithTimeout(tx pgx.Tx) {
	ctx, cancel := context.WithTimeout(context.Background(), cleanupRollbackTimeout)
	_ = tx.Rollback(ctx)
	cancel()
}

// PoolConfig holds connection pool configuration for the PostgreSQL backend
type PoolConfig struct {
	queryTracer     pgx.QueryTracer // package-local SQL tracing for constructor tests
	ControlMaxConns int32           // 0 uses the required two-connection control pool
	WriteMaxConns   int32
	WriteMinConns   int32
	ReadMaxConns    int32
	ReadMinConns    int32
	// ReadPoolShards splits the read pool's connections across this many
	// independent pools (0 = automatic, about one shard per 32 connections).
	ReadPoolShards int

	// SyncCommit controls PostgreSQL synchronous_commit for the write pool.
	// Valid values: "on" (default), "off", "local". Empty string means no override.
	SyncCommit string

	// LeaseSyncCommit controls PostgreSQL synchronous_commit for the lease pool.
	// Defaults to "off" (relaxed durability) because lease writes are self-healing
	// and the WAL fsync dominates keepalive latency. Set to "on"/"local" to override.
	LeaseSyncCommit string

	// Connection pool lifetime/health tuning (0 = use compiled default)
	MaxConnLifetime       time.Duration // Max lifetime of a connection before replacement (default: 30m)
	MaxConnLifetimeJitter time.Duration // Randomness added to conn lifetimes to prevent thundering herd (default: 5m)
	MaxConnIdleTime       time.Duration // Max idle time before a connection is closed (default: 10m)
	HealthCheckPeriod     time.Duration // Interval between health checks on idle connections (default: 30s)

	// Statement cache sizes (0 = use compiled default)
	WriteStatementCacheSize int // Prepared statements cached per write connection (default: 256)
	ReadStatementCacheSize  int // Prepared statements cached per read connection (default: 512)

	// Pool acquire timeout (0 = use context timeout only, no pool-level deadline)
	AcquireTimeout time.Duration // Max time to wait for a connection from the pool (default: 30s)

	// Sequencer batch size (0 = use compiled default)
	SequencerBatchSize uint64 // Sequence IDs allocated per batch from PostgreSQL (default: 1000)

	// Revision block allocation (0 = use compiled default)
	RevisionBlockSize int64 // Revisions allocated per sequence block (default: 10000)

	// WatchPoolMaxConns is the max connections for the dedicated watch pool.
	// When > 0, a separate pgxpool is created for watch snapshot queries,
	// eliminating contention between watch and other read operations.
	// The read pool's MaxConns is reduced by this amount.
	WatchPoolMaxConns int32
	WatchPoolMinConns int32

	// LeasePoolMaxConns is the max connections for the dedicated lease pool.
	// When > 0, a separate pgxpool is created for lease write operations
	// (keepalive, grant, revoke, expiry), eliminating contention between
	// high-frequency lease operations and KV writes on the main write pool.
	// At 100K+ nodes renewing every ~10s, lease keepalives generate ~10K txns/sec
	// that can starve the write pool and cause KV/Txn timeouts.
	LeasePoolMaxConns int32
	LeasePoolMinConns int32
}

// DefaultPoolConfig returns explicit data-pool maxima. NewBackend also owns the
// required two-connection control pool. CLI totals use ResolvePoolSizing instead.
func DefaultPoolConfig() PoolConfig {
	return PoolConfig{
		WriteMaxConns:   DefaultWriteMaxConns,
		WriteMinConns:   DefaultWriteMinConns,
		ReadMaxConns:    DefaultReadMaxConns,
		ReadMinConns:    DefaultReadMinConns,
		ControlMaxConns: DefaultControlMaxConns,
	}
}

// eventPool provides reusable Event objects to reduce allocation overhead
// during streaming operations. Events are only valid during callbacks.
var eventPool = sync.Pool{
	New: func() any {
		return &backend.Event{}
	},
}

// byteaArray wraps [][]byte to avoid reflection when encoding to PostgreSQL bytea[].
// Implements pgtype.ArrayGetter for type-safe encoding without reflection overhead.
type byteaArray [][]byte

func (a byteaArray) Dimensions() []pgtype.ArrayDimension {
	return []pgtype.ArrayDimension{{Length: int32(len(a)), LowerBound: 1}}
}

func (a byteaArray) Index(i int) any {
	return a[i]
}

func (a byteaArray) IndexType() any {
	return []byte(nil)
}

func (a byteaArray) ScanIndex(i int) any {
	return &a[i]
}

func (a byteaArray) ScanIndexType() any {
	return new([]byte)
}

// getPooledEvent returns an Event from the pool.
func getPooledEvent() *Event {
	return eventPool.Get().(*backend.Event)
}

// returnPooledEvent clears and returns an Event to the pool.
func returnPooledEvent(e *Event) {
	if e == nil {
		return
	}
	// Clear all fields to allow GC of referenced data
	e.EventID = 0
	e.PrevEventID = 0
	e.Revision = 0
	e.Key = nil
	e.Value = nil
	e.EventType = 0
	e.LeaseID = 0
	e.CreateRevision = 0
	e.ModRevision = 0
	e.Version = 0
	e.PrevKvValue = nil
	e.PrevKvCreateRevision = 0
	e.PrevKvModRevision = 0
	e.PrevKvVersion = 0
	e.PrevKvLease = 0
	eventPool.Put(e)
}

// prewarmPool synchronously establishes MinConns connections in the pool.
// This ensures connections are ready before accepting requests.
func prewarmPool(ctx context.Context, pool *pgxpool.Pool, count int32) error {
	conns := make([]*pgxpool.Conn, 0, count)
	defer func() {
		for _, conn := range conns {
			conn.Release()
		}
	}()

	for i := range count {
		conn, err := pool.Acquire(ctx)
		if err != nil {
			return fmt.Errorf("prewarm connection %d: %w", i, err)
		}
		conns = append(conns, conn)
	}
	return nil
}

// Backend implements the backend.Backend interface for PostgreSQL
type Backend struct {
	rangeStatementTimeouts bool // Vanilla PostgreSQL and Citus support SET LOCAL statement_timeout.
	// noDescriptionCache is set when the DSN disables pgx's description
	// cache (description_cache_capacity=0) for the read and watch pools,
	// which parse the same DSN.
	noDescriptionCache bool
	kvEventsLayout     kvEventsLayout
	// partitionPool serves ExtendKVEventsHorizon (range layout only).
	partitionPool *pgxpool.Pool
	// partitionHook, set by tests, runs at stages of ExtendKVEventsHorizon.
	partitionHook func(stage string)
	// retireHook, set by tests, runs after steps of RetireKVEventsPartition;
	// an error stops the retirement there.
	retireHook func(step string) error
	// moveCheckTimeout, set by tests, replaces KVEventsMoveStatementTimeout
	// for the move check's statements, and moveCheckHook runs before each of
	// them with its chunk size.
	moveCheckTimeout time.Duration
	moveCheckHook    func(limit int)

	pool               *pgxpool.Pool // Write pool - for transactions and writes
	readPool           *pgxpool.Pool // Read pool - dedicated for snapshots/reads (higher concurrency); shard 0 of readShards
	watchPool          *pgxpool.Pool // Watch pool - dedicated for watch snapshot queries (nil if not configured)
	leasePool          *pgxpool.Pool // Lease pool - dedicated for lease write operations (nil if not configured)
	controlPool        *pgxpool.Pool
	revisionManager    *RevisionCoordinator
	revisionSchema     revisionSchemaCache
	clusterID          uint64
	ctx                context.Context    // Backend-level context for cancellation
	cancel             context.CancelFunc // Cancel function to stop pending operations
	cleanupCh          chan *cleanupItem  // Channel for async snapshot cleanup
	cleanupMu          sync.RWMutex       // Sends on cleanupCh hold it for reading; Close holds it to close cleanupCh
	cleanupWg          sync.WaitGroup     // WaitGroup for graceful shutdown of cleanup workers
	closed             atomic.Bool        // Flag to track if backend is closed
	cleanupFallbacks   atomic.Int64       // Count of synchronous fallbacks when channel full
	revisionBlockSize  int64              // Configurable revision block size for sequence allocation
	sequencerBatchSize uint64             // Configurable sequencer batch size (0 = use default)
	acquireTimeout     time.Duration      // Safety net timeout for pool.Acquire when caller lacks deadline

	// rangeKeyArenaHint carries a running (approximate, lock-free) estimate of
	// recent LIST page key bytes, used to pre-size the contiguous key arena.
	rangeKeyArenaHint atomic.Int64

	// readShards holds every read pool shard (readShards[0] == readPool);
	// request-path reads pick one with readShard, advancing readShardNext.
	readShards    []*pgxpool.Pool
	readShardNext atomic.Uint64

	rangeCountMetrics [2]rangeCountMetrics

	// notifySupport caches the result of ProbeNotify. supportsNotifyKnown=false
	// indicates the backend has not been probed yet.
	notifyMu            sync.Mutex
	supportsNotifyKnown bool
	supportsNotify      bool
	notifySupportReason string
}

// cleanupItem holds the resources to be cleaned up asynchronously
type cleanupItem struct {
	tx   pgx.Tx
	conn *pgxpool.Conn
}

// Ensure Backend implements backend.PipelinedBackend
var _ backend.PipelinedBackend = (*Backend)(nil)
var _ backend.WatchSnapshotBackend = (*Backend)(nil)
var _ backend.LeasePoolBackend = (*Backend)(nil)

// acquireCtx returns ctx with a deadline if it doesn't already have one.
// This is a defense-in-depth safety net: if the caller's context has no
// deadline, pool.Acquire() could block indefinitely when all connections
// are in use. The timeout is a fallback — callers should still use proper
// context deadlines.
func (b *Backend) acquireCtx(ctx context.Context) (context.Context, context.CancelFunc) {
	if _, ok := ctx.Deadline(); ok {
		return ctx, func() {} // caller already has a deadline
	}
	return context.WithTimeout(ctx, b.acquireTimeout)
}

// disableAcquirePing turns off pgx's acquire-time connection health check.
//
// pgx/v5 v5.10.0 added a default ShouldPing that pings any connection idle for
// more than 1s when it is acquired from the pool. That ping is a full database
// round-trip; against a remote (Azure) PostgreSQL with sslmode=require it costs
// ~400ms. Our pools are intentionally over-provisioned (e.g. the lease pool has
// 128 conns with ~100 idle under load), so individual connections routinely sit
// idle >1s between reuse and nearly every acquire would pay that round-trip,
// producing the "slow lease pool acquire" warnings.
//
// We disable the acquire-time ping and rely on the background HealthCheckPeriod
// (30s) plus MaxConnLifetime/MaxConnIdleTime to prune stale connections. The
// trade-off is that a rare stale/half-open connection is detected on first use
// rather than on acquire, surfacing as an error that the caller retries — which
// matches pgxpool's behavior before v5.10.0.
func disableAcquirePing(cfg *pgxpool.Config) {
	cfg.ShouldPing = func(context.Context, pgxpool.ShouldPingParams) bool { return false }
}

// NewBackend creates a new PostgreSQL backend
func NewBackend(dsn string, cfg PoolConfig) (*Backend, error) {
	// Create a cancellable context for operations. This is separate from
	// the pool's lifecycle - the pool uses context.Background() so it's
	// not automatically closed when we cancel operations.
	opCtx, cancel := context.WithCancel(context.Background())

	// ============================================================
	// Write Pool Configuration
	// ============================================================
	// Sized for write operations: transactions, command queue executors.
	// Lower connection count since writes are batched through CommandQueue.
	writeConfig, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		cancel()
		return nil, fmt.Errorf("failed to parse config: %w", err)
	}
	writeConfig.ConnConfig.Tracer = cfg.queryTracer

	// One resolver for every pool so a burst of new connections across all
	// pools shares a single cached, coalesced host lookup (see hostResolver).
	resolver := newHostResolver(writeConfig.ConnConfig.LookupFunc)
	writeConfig.ConnConfig.LookupFunc = resolver.LookupHost

	// Resolve pool lifetime/health settings with zero-value fallback to compiled defaults
	maxConnLifetime := cfg.MaxConnLifetime
	if maxConnLifetime == 0 {
		maxConnLifetime = defaultMaxConnLifetime
	}
	maxConnLifetimeJitter := cfg.MaxConnLifetimeJitter
	if maxConnLifetimeJitter == 0 {
		maxConnLifetimeJitter = defaultMaxConnLifetimeJitter
	}
	maxConnIdleTime := cfg.MaxConnIdleTime
	if maxConnIdleTime == 0 {
		maxConnIdleTime = defaultMaxConnIdleTime
	}
	healthCheckPeriod := cfg.HealthCheckPeriod
	if healthCheckPeriod == 0 {
		healthCheckPeriod = defaultHealthCheckPeriod
	}
	writeStmtCacheSize := cfg.WriteStatementCacheSize
	if writeStmtCacheSize == 0 {
		writeStmtCacheSize = writePoolStatementCacheSize
	}
	readStmtCacheSize := cfg.ReadStatementCacheSize
	if readStmtCacheSize == 0 {
		readStmtCacheSize = readPoolStatementCacheSize
	}
	acquireTimeout := cfg.AcquireTimeout
	if acquireTimeout == 0 {
		acquireTimeout = defaultAcquireTimeout
	}

	writeConfig.MaxConns = cfg.WriteMaxConns
	writeConfig.MinConns = cfg.WriteMinConns
	writeConfig.MaxConnLifetime = maxConnLifetime
	writeConfig.MaxConnLifetimeJitter = maxConnLifetimeJitter // Prevent thundering herd on connection expiration
	writeConfig.MaxConnIdleTime = maxConnIdleTime
	writeConfig.HealthCheckPeriod = healthCheckPeriod // Detect dead connections after postgres restart

	// Enable statement caching for reduced query parsing overhead
	writeConfig.ConnConfig.DefaultQueryExecMode = pgx.QueryExecModeCacheStatement
	writeConfig.ConnConfig.StatementCacheCapacity = writeStmtCacheSize

	if writeConfig.ConnConfig.RuntimeParams == nil {
		writeConfig.ConnConfig.RuntimeParams = make(map[string]string)
	}
	writeConfig.ConnConfig.RuntimeParams["application_name"] = "dovetail-write"

	// SyncCommit controls PostgreSQL synchronous_commit setting.
	// "off" = don't wait for WAL flush (faster, risk of losing last few ms of data on crash)
	// "on" = wait for WAL flush (default, safe)
	// "local" = wait for local WAL flush only (no replica wait)
	if cfg.SyncCommit != "" {
		writeConfig.ConnConfig.RuntimeParams["synchronous_commit"] = cfg.SyncCommit
		logger.Info("PostgreSQL synchronous_commit override", "value", cfg.SyncCommit)
	}
	disableAcquirePing(writeConfig)
	writePool, err := pgxpool.NewWithConfig(context.Background(), writeConfig)
	if err != nil {
		cancel()
		return nil, fmt.Errorf("failed to create write pool: %w", err)
	}

	// Synchronously pre-warm write pool connections
	if err := prewarmPool(context.Background(), writePool, writeConfig.MinConns); err != nil {
		writePool.Close()
		cancel()
		return nil, fmt.Errorf("failed to prewarm write pool: %w", err)
	}

	// ============================================================
	// Read Pool Configuration
	// ============================================================
	// Dedicated pool for read operations: snapshots, Range queries.
	// Higher connection count for parallel read concurrency.
	// Separating reads from writes eliminates connection contention.
	// Total (write + read) should stay under PostgreSQL max_connections (default 100).
	readConfig, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		writePool.Close()
		cancel()
		return nil, fmt.Errorf("failed to parse read config: %w", err)
	}
	readConfig.ConnConfig.Tracer = cfg.queryTracer
	readConfig.ConnConfig.LookupFunc = resolver.LookupHost

	readConfig.MaxConns = cfg.ReadMaxConns
	readConfig.MinConns = cfg.ReadMinConns
	readConfig.MaxConnLifetime = maxConnLifetime
	readConfig.MaxConnLifetimeJitter = maxConnLifetimeJitter // Prevent thundering herd on connection expiration
	readConfig.MaxConnIdleTime = maxConnIdleTime
	readConfig.HealthCheckPeriod = healthCheckPeriod // Detect dead connections after postgres restart

	// Enable statement caching for reduced query parsing overhead
	readConfig.ConnConfig.DefaultQueryExecMode = pgx.QueryExecModeCacheStatement
	readConfig.ConnConfig.StatementCacheCapacity = readStmtCacheSize // Higher for read-heavy workloads

	if readConfig.ConnConfig.RuntimeParams == nil {
		readConfig.ConnConfig.RuntimeParams = make(map[string]string)
	}
	readConfig.ConnConfig.RuntimeParams["application_name"] = "dovetail-read"

	disableAcquirePing(readConfig)

	// Request-path reads spread over independent pgxpool shards, each with
	// its own mutex, so Acquire and Release do not serialize every read RPC
	// on one lock. Shard 0 also serves diagnostics and feature detection.
	shardCount := resolveReadPoolShards(cfg.ReadPoolShards, readConfig.MaxConns)
	shardMax := splitConns(readConfig.MaxConns, shardCount)
	shardMin := splitConns(readConfig.MinConns, shardCount)
	readShards := make([]*pgxpool.Pool, 0, shardCount)
	closeRead := func() {
		for _, pool := range readShards {
			pool.Close()
		}
	}
	for i := range shardCount {
		shardConfig := readConfig
		if shardCount > 1 {
			shardConfig = readConfig.Copy()
			shardConfig.MaxConns, shardConfig.MinConns = shardMax[i], shardMin[i]
		}
		pool, err := pgxpool.NewWithConfig(context.Background(), shardConfig)
		if err != nil {
			writePool.Close()
			closeRead()
			cancel()
			return nil, fmt.Errorf("failed to create read pool shard %d: %w", i, err)
		}
		readShards = append(readShards, pool)

		// Synchronously pre-warm read pool connections
		if err := prewarmPool(context.Background(), pool, shardConfig.MinConns); err != nil {
			writePool.Close()
			closeRead()
			cancel()
			return nil, fmt.Errorf("failed to prewarm read pool shard %d: %w", i, err)
		}
	}
	readPool := readShards[0]
	if shardCount > 1 {
		logger.Info("PostgreSQL read pool sharded", "shards", shardCount,
			"maxConns", readConfig.MaxConns, "minConns", readConfig.MinConns)
	}

	// ============================================================
	// Live-Poll Pool Configuration (optional)
	// ============================================================
	// Dedicated pool for watch snapshot queries, eliminating contention
	// between watch consumers and other read operations (replay, range, KLB).
	// The pool's MaxConns acts as a natural concurrency limiter, replacing the
	// previous semaphore-based approach.
	var watchPool *pgxpool.Pool
	if cfg.WatchPoolMaxConns > 0 {
		watchPoolConfig, err := pgxpool.ParseConfig(dsn)
		if err != nil {
			writePool.Close()
			closeRead()
			cancel()
			return nil, fmt.Errorf("failed to parse watch config: %w", err)
		}

		watchPoolConfig.ConnConfig.LookupFunc = resolver.LookupHost
		watchPoolConfig.MaxConns = cfg.WatchPoolMaxConns
		watchPoolConfig.MinConns = cfg.WatchPoolMinConns
		watchPoolConfig.MaxConnLifetime = maxConnLifetime
		watchPoolConfig.MaxConnLifetimeJitter = maxConnLifetimeJitter
		watchPoolConfig.MaxConnIdleTime = maxConnIdleTime
		watchPoolConfig.HealthCheckPeriod = healthCheckPeriod

		watchPoolConfig.ConnConfig.DefaultQueryExecMode = pgx.QueryExecModeCacheStatement
		watchPoolConfig.ConnConfig.StatementCacheCapacity = readStmtCacheSize

		if watchPoolConfig.ConnConfig.RuntimeParams == nil {
			watchPoolConfig.ConnConfig.RuntimeParams = make(map[string]string)
		}
		watchPoolConfig.ConnConfig.RuntimeParams["application_name"] = "dovetail-watch"

		disableAcquirePing(watchPoolConfig)
		watchPool, err = pgxpool.NewWithConfig(context.Background(), watchPoolConfig)
		if err != nil {
			writePool.Close()
			closeRead()
			cancel()
			return nil, fmt.Errorf("failed to create watch pool: %w", err)
		}

		if err := prewarmPool(context.Background(), watchPool, watchPoolConfig.MinConns); err != nil {
			writePool.Close()
			closeRead()
			watchPool.Close()
			cancel()
			return nil, fmt.Errorf("failed to prewarm watch pool: %w", err)
		}
	}

	// ============================================================
	// Lease Pool Configuration (optional)
	// ============================================================
	// Dedicated pool for lease write operations (keepalive, grant, revoke, expiry),
	// eliminating contention between high-frequency lease operations and KV writes
	// on the main write pool. At 100K+ nodes renewing every ~10s, lease keepalives
	// generate ~10K txns/sec that can starve the shared write pool.
	var leasePool *pgxpool.Pool
	if cfg.LeasePoolMaxConns > 0 {
		leasePoolConfig, err := pgxpool.ParseConfig(dsn)
		if err != nil {
			writePool.Close()
			closeRead()
			if watchPool != nil {
				watchPool.Close()
			}
			cancel()
			return nil, fmt.Errorf("failed to parse lease pool config: %w", err)
		}

		leasePoolConfig.ConnConfig.LookupFunc = resolver.LookupHost
		leasePoolConfig.MaxConns = cfg.LeasePoolMaxConns
		leasePoolConfig.MinConns = cfg.LeasePoolMinConns
		leasePoolConfig.MaxConnLifetime = maxConnLifetime
		leasePoolConfig.MaxConnLifetimeJitter = maxConnLifetimeJitter
		leasePoolConfig.MaxConnIdleTime = maxConnIdleTime
		leasePoolConfig.HealthCheckPeriod = healthCheckPeriod

		leasePoolConfig.ConnConfig.DefaultQueryExecMode = pgx.QueryExecModeCacheStatement
		leasePoolConfig.ConnConfig.StatementCacheCapacity = writeStmtCacheSize

		if leasePoolConfig.ConnConfig.RuntimeParams == nil {
			leasePoolConfig.ConnConfig.RuntimeParams = make(map[string]string)
		}
		leasePoolConfig.ConnConfig.RuntimeParams["application_name"] = "dovetail-lease"

		// Lease operations (grant/keepalive/revoke/expiry) use asynchronous commit.
		// The dominant cost of a durable lease commit is the WAL fsync (~5ms), which
		// serializes keepalives under load and can starve renewals below the TTL
		// refresh rate, triggering lease-expiration herds. Lease state is
		// self-healing and safe to relax: a keepalive lost in a crash (within
		// wal_writer_delay) just reverts expires_at and is re-extended by the
		// client's next renewal; a lost grant surfaces as NotFound and the client
		// re-grants. This trades at-most-~200ms of lease-write durability for a
		// ~180x reduction in per-commit cost. Overridable via Config.LeaseSyncCommit.
		leaseSync := "off"
		if cfg.LeaseSyncCommit != "" {
			leaseSync = cfg.LeaseSyncCommit
		}
		leasePoolConfig.ConnConfig.RuntimeParams["synchronous_commit"] = leaseSync
		logger.Info("PostgreSQL lease pool synchronous_commit", "value", leaseSync)

		disableAcquirePing(leasePoolConfig)
		leasePool, err = pgxpool.NewWithConfig(context.Background(), leasePoolConfig)
		if err != nil {
			writePool.Close()
			closeRead()
			if watchPool != nil {
				watchPool.Close()
			}
			cancel()
			return nil, fmt.Errorf("failed to create lease pool: %w", err)
		}

		if err := prewarmPool(context.Background(), leasePool, leasePoolConfig.MinConns); err != nil {
			writePool.Close()
			closeRead()
			if watchPool != nil {
				watchPool.Close()
			}
			leasePool.Close()
			cancel()
			return nil, fmt.Errorf("failed to prewarm lease pool: %w", err)
		}
	}

	// Test connections on both pools
	if err := writePool.Ping(context.Background()); err != nil {
		writePool.Close()
		closeRead()
		if watchPool != nil {
			watchPool.Close()
		}
		if leasePool != nil {
			leasePool.Close()
		}
		cancel()
		return nil, fmt.Errorf("failed to ping postgres (write pool): %w", err)
	}

	if err := readPool.Ping(context.Background()); err != nil {
		writePool.Close()
		closeRead()
		if watchPool != nil {
			watchPool.Close()
		}
		if leasePool != nil {
			leasePool.Close()
		}
		cancel()
		return nil, fmt.Errorf("failed to ping postgres (read pool): %w", err)
	}

	flavor, serverVersion := detectPGFlavor(context.Background(), writePool)
	rangeStatementTimeouts := flavor == PGFlavorVanilla || flavor == PGFlavorCitus
	if !rangeStatementTimeouts {
		logger.Info("Range database statement timeouts unavailable; using context-only cancellation", "flavor", flavor)
	}
	layoutCtx, layoutCancel := context.WithTimeout(context.Background(), pgHealthFastQueryTimeout)
	kvEventsLayout, err := chooseKVEventsLayout(layoutCtx, writePool, flavor)
	layoutCancel()
	if err != nil {
		writePool.Close()
		closeRead()
		if watchPool != nil {
			watchPool.Close()
		}
		if leasePool != nil {
			leasePool.Close()
		}
		cancel()
		return nil, fmt.Errorf("failed to choose kv_events layout: %w", err)
	}
	logger.Info("PostgreSQL backend detected",
		"flavor", flavor,
		"version", serverVersion,
		"kv_events_layout", kvEventsLayout)

	// Resolve revision block size with zero-value fallback
	resolvedRevisionBlockSize := cfg.RevisionBlockSize
	if resolvedRevisionBlockSize == 0 {
		resolvedRevisionBlockSize = defaultRevisionBlockSize
	}

	// Create schema using write pool
	if err := createSchema(writePool, resolvedRevisionBlockSize, kvEventsLayout); err != nil {
		writePool.Close()
		closeRead()
		if watchPool != nil {
			watchPool.Close()
		}
		if leasePool != nil {
			leasePool.Close()
		}
		cancel()
		return nil, fmt.Errorf("failed to create schema: %w", err)
	}

	// Get or create cluster ID
	clusterID, err := getOrCreateClusterID(writePool)
	if err != nil {
		writePool.Close()
		closeRead()
		if watchPool != nil {
			watchPool.Close()
		}
		if leasePool != nil {
			leasePool.Close()
		}
		cancel()
		return nil, fmt.Errorf("failed to get cluster ID: %w", err)
	}

	b := &Backend{
		rangeStatementTimeouts: rangeStatementTimeouts,
		noDescriptionCache:     readConfig.ConnConfig.DescriptionCacheCapacity <= 0,
		kvEventsLayout:         kvEventsLayout,

		pool:               writePool,
		readPool:           readPool,
		readShards:         readShards,
		watchPool:          watchPool,
		leasePool:          leasePool,
		clusterID:          clusterID,
		ctx:                opCtx,
		cancel:             cancel,
		cleanupCh:          make(chan *cleanupItem, defaultCleanupChannelBufferSize), // Large buffer to prevent blocking on Rollback
		revisionBlockSize:  resolvedRevisionBlockSize,
		sequencerBatchSize: cfg.SequencerBatchSize,
		acquireTimeout:     acquireTimeout,
	}

	if kvEventsLayout == kvEventsLayoutRangePartitioned {
		// The partition maintainer extends the horizon on its own small pool:
		// writers waiting for partitions must not starve the session that
		// creates them.
		partitionConfig := writeConfig.Copy()
		partitionConfig.MaxConns, partitionConfig.MinConns = 2, 0
		partitionConfig.ConnConfig.RuntimeParams["application_name"] = "dovetail-partitions"
		if b.partitionPool, err = pgxpool.NewWithConfig(context.Background(), partitionConfig); err != nil {
			_ = b.Close()
			return nil, fmt.Errorf("create kv_events partition pool: %w", err)
		}
	}

	controlConfig := writeConfig.Copy()
	controlConfig.MaxConns = cfg.ControlMaxConns
	if controlConfig.MaxConns == 0 {
		controlConfig.MaxConns = DefaultControlMaxConns
	}
	controlConfig.MinConns = 0
	controlConfig.ConnConfig.LookupFunc = resolver.LookupHost
	controlConfig.ConnConfig.RuntimeParams["application_name"] = "dovetail-control"
	controlConfig.ConnConfig.RuntimeParams["synchronous_commit"] = "on"
	if controlConfig.MaxConns != DefaultControlMaxConns {
		_ = b.Close()
		return nil, fmt.Errorf("revision control pool maximum must be %d", DefaultControlMaxConns)
	}
	b.controlPool, err = pgxpool.NewWithConfig(context.Background(), controlConfig)
	if err != nil {
		_ = b.Close()
		return nil, fmt.Errorf("create revision control pool: %w", err)
	}
	controlCtx, controlCancel := context.WithTimeout(opCtx, 5*time.Second)
	b.revisionManager, err = NewRevisionCoordinator(controlCtx, b.controlPool, backend.RevisionExecutionLimits{
		MaxStatements: 16, StatementTimeout: 30 * time.Second, IdleTimeout: 30 * time.Second,
	})
	controlCancel()
	if err != nil {
		_ = b.Close()
		return nil, fmt.Errorf("create revision coordinator: %w", err)
	}

	// Start cleanup workers to handle async snapshot cleanup.
	for range defaultCleanupWorkers {
		b.cleanupWg.Go(b.cleanupWorker)
	}

	return b, nil
}

func (b *Backend) RevisionManager() backend.RevisionManager { return b.revisionManager }

// KVEventsRangePartitioned reports whether kv_events uses the range-partitioned
// layout.
func (b *Backend) KVEventsRangePartitioned() bool {
	return b.kvEventsLayout == kvEventsLayoutRangePartitioned
}
func (b *Backend) GetControlPool() *pgxpool.Pool { return b.controlPool }

// cleanupWorker processes snapshot cleanup items asynchronously.
// This removes the blocking Rollback() call from the critical path. It runs
// until Close closes cleanupCh, processing every item queued before then.
func (b *Backend) cleanupWorker() {
	for item := range b.cleanupCh {
		if item == nil {
			continue
		}
		if item.tx != nil {
			rollbackWithTimeout(item.tx)
		}
		if item.conn != nil {
			item.conn.Release()
		}
	}
}

type cleanupOutcome uint8

const (
	cleanupQueued cleanupOutcome = iota
	cleanupQueueFull
	cleanupBackendClosed
)

// enqueueCleanup hands item to the cleanup workers without blocking. The read
// lock orders it before Close's close(cleanupCh): a send never meets a closed
// channel, and every queued item is drained by a worker. On any outcome but
// cleanupQueued the caller keeps ownership of item.
func (b *Backend) enqueueCleanup(item *cleanupItem) cleanupOutcome {
	b.cleanupMu.RLock()
	defer b.cleanupMu.RUnlock()
	if b.closed.Load() {
		return cleanupBackendClosed
	}
	select {
	case b.cleanupCh <- item:
		return cleanupQueued
	default:
		return cleanupQueueFull
	}
}

// Begin creates a new read-write transaction
func (b *Backend) Begin(ctx context.Context) (backend.Txn, error) {
	// Check if backend context is already cancelled (backend is closing)
	select {
	case <-b.ctx.Done():
		return nil, fmt.Errorf("backend is closing: %w", b.ctx.Err())
	default:
	}

	// Check if caller's context is already cancelled
	select {
	case <-ctx.Done():
		return nil, fmt.Errorf("context cancelled: %w", ctx.Err())
	default:
	}

	// acquireCtx adds a safety-net deadline if the caller's context has none,
	// preventing indefinite blocking when the write pool is exhausted.
	// pgxpool.BeginTx internally calls Acquire(ctx) then conn.BeginTx(ctx).
	// Per pgx docs, the context "only affects the begin command" — there is no
	// auto-rollback on context cancellation, so cancelling acquireCtx after
	// BeginTx returns has no effect on the returned transaction.
	// The original ctx is stored in Transaction for ongoing operations.
	acquireCtx, acquireCancel := b.acquireCtx(ctx)
	defer acquireCancel()

	conn, err := b.pool.Acquire(acquireCtx)
	if err != nil {
		return nil, fmt.Errorf("failed to acquire transaction connection: %w", err)
	}
	if err := rejectUnfencedRevision(acquireCtx, conn); err != nil {
		conn.Release()
		return nil, err
	}
	tx, err := conn.BeginTx(acquireCtx, pgx.TxOptions{
		IsoLevel: pgx.ReadCommitted,
	})
	if err != nil {
		conn.Release()
		return nil, fmt.Errorf("failed to begin transaction: %w", err)
	}

	return &Transaction{
		ownedConn:   conn,
		tx:          tx,
		ctx:         ctx, // Use caller's context for timeout propagation
		committed:   false,
		rangeLayout: b.KVEventsRangePartitioned(),
	}, nil
}

// BeginPipelined returns a connection for pipelined transaction execution.
// The caller is responsible for including BEGIN/COMMIT in the batch.
// This reduces round-trips from 3 (BEGIN + batch + COMMIT) to 1.
func (b *Backend) BeginPipelined(ctx context.Context) (backend.PipelinedTxn, error) {
	// Check if backend context is already cancelled (backend is closing)
	select {
	case <-b.ctx.Done():
		return nil, fmt.Errorf("backend is closing: %w", b.ctx.Err())
	default:
	}

	// Check if caller's context is already cancelled
	select {
	case <-ctx.Done():
		return nil, fmt.Errorf("context cancelled: %w", ctx.Err())
	default:
	}

	// acquireCtx adds a safety-net deadline if the caller's context has none,
	// preventing indefinite blocking when the write pool is exhausted.
	// The original ctx is stored in PipelinedTxn for ongoing operations.
	acquireCtx, acquireCancel := b.acquireCtx(ctx)
	defer acquireCancel()

	conn, err := b.pool.Acquire(acquireCtx)
	if err != nil {
		return nil, fmt.Errorf("failed to acquire connection: %w", err)
	}
	if err := rejectUnfencedRevision(acquireCtx, conn); err != nil {
		conn.Release()
		return nil, err
	}

	return &PipelinedTxn{
		conn:        conn,
		ctx:         ctx, // Use caller's context for timeout propagation
		rangeLayout: b.KVEventsRangePartitioned(),
	}, nil
}

// BeginLease returns a pipelined connection from the dedicated lease pool.
// This isolates lease operations (keepalive, grant, revoke, expiry) from
// KV write operations, preventing write pool starvation under high lease load.
// Falls back to BeginPipelined (shared write pool) if no lease pool is configured.
func (b *Backend) BeginLease(ctx context.Context) (backend.PipelinedTxn, error) {
	// If no dedicated lease pool, fall back to shared write pool
	if b.leasePool == nil {
		return b.BeginPipelined(ctx)
	}

	// Check if backend context is already cancelled (backend is closing)
	select {
	case <-b.ctx.Done():
		return nil, fmt.Errorf("backend is closing: %w", b.ctx.Err())
	default:
	}

	// Check if caller's context is already cancelled
	select {
	case <-ctx.Done():
		return nil, fmt.Errorf("context cancelled: %w", ctx.Err())
	default:
	}

	acquireCtx, acquireCancel := b.acquireCtx(ctx)
	defer acquireCancel()

	start := time.Now()
	conn, err := b.leasePool.Acquire(acquireCtx)
	if err != nil {
		return nil, fmt.Errorf("failed to acquire lease pool connection: %w", err)
	}
	if err := rejectUnfencedRevision(acquireCtx, conn); err != nil {
		conn.Release()
		return nil, err
	}

	// Warn on slow lease pool acquisition — indicates pool is under-provisioned
	if elapsed := time.Since(start); elapsed > 100*time.Millisecond {
		stat := b.leasePool.Stat()
		logger.Warn("slow lease pool acquire",
			"elapsed", elapsed,
			"totalConns", stat.TotalConns(),
			"idleConns", stat.IdleConns(),
			"acquiredConns", stat.AcquiredConns(),
			"newConns", stat.NewConnsCount(),
			"lifetimeDestroys", stat.MaxLifetimeDestroyCount(),
			"idleDestroys", stat.MaxIdleDestroyCount(),
			"emptyAcquires", stat.EmptyAcquireCount(),
		)
	}

	return &PipelinedTxn{
		conn:        conn,
		ctx:         ctx, // Use caller's context for timeout propagation
		rangeLayout: b.KVEventsRangePartitioned(),
	}, nil
}

// GetSnapshot creates a read-only snapshot with true snapshot isolation.
//
// This implementation acquires a dedicated database connection and starts a
// REPEATABLE READ transaction, ensuring all operations within the snapshot see
// a consistent view of the data.
//
// IMPORTANT: Callers MUST call Close() when done to release the connection back
// to the pool. Failing to close snapshots will exhaust the connection pool.
func (b *Backend) GetSnapshot(ctx context.Context) (backend.Snapshot, error) {
	return b.getSnapshotFromPool(ctx, b.readShard(), "snapshot")
}

// GetWatchSnapshot creates a read-only snapshot from the dedicated watch pool.
//
// This is identical to GetSnapshot but acquires from watchPool instead of readPool,
// eliminating contention between watch consumers and other read operations.
// The pool's MaxConns acts as a natural concurrency limiter.
//
// Falls back to GetSnapshot if no watch pool is configured.
func (b *Backend) GetWatchSnapshot(ctx context.Context) (backend.Snapshot, error) {
	if b.watchPool == nil {
		return b.GetSnapshot(ctx)
	}
	return b.getSnapshotFromPool(ctx, b.watchPool, "watch snapshot")
}

// getSnapshotFromPool acquires a connection from pool, starts a REPEATABLE READ
// read-only transaction, and returns a Snapshot. The label is used in error messages.
func (b *Backend) getSnapshotFromPool(ctx context.Context, pool *pgxpool.Pool, label string) (backend.Snapshot, error) {
	// Check if backend context is already cancelled
	select {
	case <-b.ctx.Done():
		return nil, fmt.Errorf("backend is closing: %w", b.ctx.Err())
	default:
	}

	// Check if caller's context is already cancelled
	select {
	case <-ctx.Done():
		return nil, fmt.Errorf("context cancelled: %w", ctx.Err())
	default:
	}

	// Acquire a dedicated connection using the caller's context.
	// acquireCtx adds a safety-net deadline if the caller's context has none,
	// preventing indefinite blocking when the pool is exhausted.
	acquireCtx, acquireCancel := b.acquireCtx(ctx)
	defer acquireCancel()
	conn, err := pool.Acquire(acquireCtx)
	if err != nil {
		return nil, fmt.Errorf("failed to acquire connection for %s: %w", label, err)
	}

	// Start a REPEATABLE READ read-only transaction for snapshot isolation
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{
		IsoLevel:   pgx.RepeatableRead,
		AccessMode: pgx.ReadOnly,
	})
	if err != nil {
		conn.Release()
		return nil, fmt.Errorf("failed to begin %s transaction: %w", label, err)
	}

	if b.rangeStatementTimeouts && backend.IsRangeRequest(ctx) {
		tx = &rangeTimeoutTx{Tx: tx}
	}
	return &Snapshot{
		syncCleanup:        backend.IsRangeRequest(ctx),
		rangeLayout:        b.KVEventsRangePartitioned(),
		backend:            b,
		conn:               conn,
		tx:                 tx,
		ctx:                b.ctx, // Use backend context for ongoing operations
		noDescriptionCache: b.noDescriptionCache,
	}, nil
}

// GetClusterID returns the cluster ID
func (b *Backend) GetClusterID() uint64 {
	return b.clusterID
}

// GetPool returns the connection pool for creating native sequencers
func (b *Backend) GetPool() *pgxpool.Pool {
	return b.pool
}

// ProbeNotify runs ProbeNotifySupport against the write pool and caches the
// result. Subsequent calls return the cached result without re-probing. A
// non-positive timeout is replaced with the package default (500ms).
//
// ProbeNotify is safe to call concurrently; only the first probe performs I/O.
func (b *Backend) ProbeNotify(ctx context.Context, timeout time.Duration) NotifyProbeResult {
	b.notifyMu.Lock()
	if b.supportsNotifyKnown {
		res := NotifyProbeResult{Supported: b.supportsNotify, Reason: b.notifySupportReason}
		b.notifyMu.Unlock()
		return res
	}
	b.notifyMu.Unlock()

	res := ProbeNotifySupport(ctx, b.pool, timeout)

	b.notifyMu.Lock()
	b.supportsNotifyKnown = true
	b.supportsNotify = res.Supported
	b.notifySupportReason = res.Reason
	b.notifyMu.Unlock()
	return res
}

// SupportsNotify reports whether the backend has been probed and supports
// LISTEN/NOTIFY. The boolean ok is false if ProbeNotify has not been invoked
// yet.
func (b *Backend) SupportsNotify() (supported bool, reason string, ok bool) {
	b.notifyMu.Lock()
	defer b.notifyMu.Unlock()
	if !b.supportsNotifyKnown {
		return false, "", false
	}
	return b.supportsNotify, b.notifySupportReason, true
}

// DatabaseSize returns the total size of the current database in bytes.
func (b *Backend) DatabaseSize(ctx context.Context) (int64, error) {
	var size int64
	err := b.readPool.QueryRow(ctx, "SELECT pg_database_size(current_database())").Scan(&size)
	if err != nil {
		return 0, fmt.Errorf("failed to get database size: %w", err)
	}
	return size, nil
}

// GetReadPool returns the first read pool shard, for diagnostics and other
// reads off the request path.
func (b *Backend) GetReadPool() *pgxpool.Pool {
	return b.readPool
}

// PoolStats returns connection pool statistics for both write and read pools,
// summing the read pool over its shards. Useful for monitoring connection pool
// health and identifying bottlenecks.
func (b *Backend) PoolStats() (write *pgxpool.Stat, read PoolStat) {
	return b.pool.Stat(), sumPoolStats(b.readPools())
}

// WatchPoolStats returns connection pool statistics for the dedicated watch pool.
// Returns nil if no watch pool is configured.
func (b *Backend) WatchPoolStats() *pgxpool.Stat {
	if b.watchPool == nil {
		return nil
	}
	return b.watchPool.Stat()
}

// LeasePoolStats returns connection pool statistics for the dedicated lease pool.
// Returns nil if no lease pool is configured.
func (b *Backend) LeasePoolStats() *pgxpool.Stat {
	if b.leasePool == nil {
		return nil
	}
	return b.leasePool.Stat()
}

// PoolMinConns returns the configured minimum connections for each pool.
// Pools that are not configured return 0.
func (b *Backend) PoolMinConns() (write, read, watchPool, lease int32) {
	write = b.pool.Config().MinConns
	for _, pool := range b.readPools() {
		read += pool.Config().MinConns
	}
	if b.watchPool != nil {
		watchPool = b.watchPool.Config().MinConns
	}
	if b.leasePool != nil {
		lease = b.leasePool.Config().MinConns
	}
	return
}

// GetLatestEventDirect fetches the latest event for a key with a single pool
// query against kv_latest for metadata, INNER JOINed to kv_events on event_id
// for the value (the source of truth). It does not use the key-lookup batcher or
// any event cache — one round-trip returns full serving data, with the value read
// from kv_events (kv_latest is metadata-only).
func (b *Backend) GetLatestEventDirect(ctx context.Context, key []byte) (*backend.Event, bool, error) {
	// Metadata comes from kv_latest (PK lookup); the value is fetched by INNER
	// JOIN to kv_events on event_id: through the event_id index, or on the
	// range layout, which has none, through the (revision, event_id) primary
	// key with kv_latest's revision (rangeLookupSQL). It is safe because
	// compaction never deletes a kv_events row referenced by a live
	// kv_latest.event_id.
	var event backend.Event
	err := b.queryRangeRow(ctx, rangeLookupSQL(b.KVEventsRangePartitioned(), `
		SELECT l.event_id, l.revision, l.key, e.value, l.event_type,
		       COALESCE(l.lease_id, 0), l.create_revision, l.mod_revision, l.version, COALESCE(l.prev_event_id, 0)
		FROM kv_latest l
		JOIN kv_events e ON l.event_id = e.event_id
		WHERE l.key = $1
	`), key).Scan(&event.EventID, &event.Revision, &event.Key, &event.Value,
		&event.EventType, &event.LeaseID, &event.CreateRevision, &event.ModRevision, &event.Version, &event.PrevEventID)

	if errors.Is(err, pgx.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("failed to get latest event direct: %w", err)
	}

	// Preserve tombstones so callers can reconstruct the version at their
	// captured visible revision before interpreting the deletion.
	return &event, true, nil
}

// GetEventAtRevisionDirect fetches the most recent event for a key at or before the
// given revision, using a direct pool query against kv_events. This is the fallback
// when kv_latest has been updated beyond the requested revision by a concurrent batch.
// Returns (event, error). Returns (nil, nil) if no event found at or before the revision.
func (b *Backend) GetEventAtRevisionDirect(ctx context.Context, key []byte, revision int64) (*backend.Event, error) {
	var event backend.Event
	query := `
		SELECT event_id, revision, key, value, event_type,
		       COALESCE(lease_id, 0), create_revision, mod_revision, version, COALESCE(prev_event_id, 0)
		FROM kv_events
		WHERE key = $1 AND revision <= $2
		ORDER BY revision DESC, event_id DESC
		LIMIT 1
	`
	if b.KVEventsRangePartitioned() {
		// Split by tier (see rangeLatestAtSQL).
		query = rangeLatestAtSQLCache.get(`
		SELECT l.event_id, l.revision, l.key, l.value, l.event_type,
		       COALESCE(l.lease_id, 0), l.create_revision, l.mod_revision, l.version, COALESCE(l.prev_event_id, 0)
		FROM (SELECT e.event_id, e.revision, e.key, e.value, e.event_type, e.lease_id, e.create_revision, e.mod_revision, e.version, e.prev_event_id
			FROM kv_events e
			WHERE e.key = $1 AND e.revision <= $2
			ORDER BY e.revision DESC, e.event_id DESC
			LIMIT 1) l`)
	}
	err := b.queryRangeRow(ctx, query, key, revision).Scan(&event.EventID, &event.Revision, &event.Key, &event.Value,
		&event.EventType, &event.LeaseID, &event.CreateRevision, &event.ModRevision, &event.Version, &event.PrevEventID)

	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("failed to get event at revision direct: %w", err)
	}

	return &event, nil
}

// Close releases all resources
func (b *Backend) Close() error {
	if !b.closed.CompareAndSwap(false, true) {
		return nil
	}
	b.cancel() // Cancel all pending operations

	// closed is already set, so no enqueueCleanup sends after it holds the
	// read lock; taking the write lock waits out sends that started earlier.
	// Workers then drain every queued item and exit when the channel is empty.
	b.cleanupMu.Lock()
	close(b.cleanupCh)
	b.cleanupMu.Unlock()
	b.cleanupWg.Wait()

	// Close both pools with a timeout to prevent blocking indefinitely
	// when connections aren't properly returned. pgxpool.Close() blocks
	// until all acquired connections are returned, which may never happen
	// if transactions are left open.
	done := make(chan struct{})
	go func() {
		if b.controlPool != nil {
			b.controlPool.Close()
		}
		if b.partitionPool != nil {
			b.partitionPool.Close()
		}
		b.pool.Close() // Close write pool
		for _, pool := range b.readPools() {
			pool.Close() // Close read pool shards
		}
		if b.watchPool != nil {
			b.watchPool.Close() // Close watch pool
		}
		if b.leasePool != nil {
			b.leasePool.Close() // Close lease pool
		}
		close(done)
	}()

	select {
	case <-done:
		// Pools closed cleanly
	case <-time.After(defaultCloseTimeout):
		// Pools didn't close in time, but we've already cancelled
		// the context so operations will fail. Just continue.
	}
	return nil
}

// Type aliases to backend types for backward compatibility.
// This allows existing code that references postgres.Event to continue working
// while the underlying type is defined in the backend package.
type (
	EventType   = backend.EventType
	Event       = backend.Event
	LatestEntry = backend.LatestEntry
)

// Event type constants
const (
	EventTypePut    = backend.EventTypePut
	EventTypeDelete = backend.EventTypeDelete
)

// LeaseEntry is an alias for backend.LeaseEntry
type LeaseEntry = backend.LeaseEntry
