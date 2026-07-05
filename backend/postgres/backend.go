// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/pkg/logger"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Revision block allocation constants.
const (
	// defaultRevisionBlockSize is the default number of revisions allocated per
	// sequence block via nextval().
	defaultRevisionBlockSize int64 = 10_000
)

// Connection pool and backend configuration constants.
const (
	// defaultRangeMultiplexerWorkers is the number of dedicated goroutines that
	// process range queries. Each worker holds a long-lived connection to reduce
	// acquisition overhead. Configurable via DOVETAIL_RANGE_MULTIPLEXER_WORKERS.
	defaultRangeMultiplexerWorkers = 4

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
	// the write pool. Sized to work with PostgreSQL's default max_connections=100.
	// Production deployments should tune this higher via --write-pool-max-conns.
	DefaultWriteMaxConns int32 = 30

	// DefaultWriteMinConns is the default minimum number of connections kept
	// warm in the write pool to avoid cold-start latency spikes.
	DefaultWriteMinConns int32 = 10

	// DefaultReadMaxConns is the default maximum number of connections in the
	// read pool. The read pool budget is dynamically sized by ComputePoolBudget()
	// in pool_sizing.go, which allocates connections to permanent workers
	// (RangeQueryMultiplexer, KeyLookupBatcher, EventFetchBatcher), transient
	// semaphore-gated consumers (watch, replay), and dynamic headroom.
	//
	// At pool=150: range_mux=4, klb=40, efb=8, watch=37, replay=10, headroom=51.
	//
	// NOTE: Total connections (150 read + 30 write + 128 lease = 308) exceed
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
	WriteMaxConns int32
	WriteMinConns int32
	ReadMaxConns  int32
	ReadMinConns  int32

	// SyncCommit controls PostgreSQL synchronous_commit for the write pool.
	// Valid values: "on" (default), "off", "local". Empty string means no override.
	SyncCommit string

	// RangeMuxWorkers is the number of range query multiplexer workers.
	// 0 means use the compiled default (4).
	RangeMuxWorkers int

	// Connection pool lifetime/health tuning (0 = use compiled default)
	MaxConnLifetime       time.Duration // Max lifetime of a connection before replacement (default: 30m)
	MaxConnLifetimeJitter time.Duration // Randomness added to conn lifetimes to prevent thundering herd (default: 5m)
	MaxConnIdleTime       time.Duration // Max idle time before a connection is closed (default: 10m)
	HealthCheckPeriod     time.Duration // Interval between health checks on idle connections (default: 30s)

	// Statement cache sizes (0 = use compiled default)
	WriteStatementCacheSize int // Prepared statements cached per write connection (default: 256)
	ReadStatementCacheSize  int // Prepared statements cached per read connection (default: 512)

	// Range multiplexer config (0 = use compiled default)
	RangeMuxBatchSize   int           // Max queries per batch before flush (default: 500)
	RangeMuxBatchWait   time.Duration // Max time to wait before flush (default: 2ms)
	RangeMuxInputBuffer int           // Input channel buffer size per worker (default: 1000)

	// Key lookup batcher config (0 = use compiled default)
	KeyLookupWorkers     int           // Number of dedicated key lookup workers (default: 8)
	KeyLookupBatchSize   int           // Max keys per batch before flush (default: 500)
	KeyLookupBatchWait   time.Duration // Max time to wait before flush (default: 2ms)
	KeyLookupInputBuffer int           // Input channel buffer size per worker (default: 10000)

	// Event fetch batcher config (0 = use compiled default)
	EventFetchWorkers     int           // Number of dedicated event fetch workers (default: 8)
	EventFetchBatchSize   int           // Max event IDs per batch before flush (default: 2000)
	EventFetchBatchWait   time.Duration // Max time to wait before flush (default: 2ms)
	EventFetchInputBuffer int           // Input channel buffer size per worker (default: 10000)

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

// DefaultPoolConfig returns the default pool configuration
func DefaultPoolConfig() PoolConfig {
	return PoolConfig{
		WriteMaxConns: DefaultWriteMaxConns,
		WriteMinConns: DefaultWriteMinConns,
		ReadMaxConns:  DefaultReadMaxConns,
		ReadMinConns:  DefaultReadMinConns,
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
	e.EventKey = nil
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

	for i := int32(0); i < count; i++ {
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
	pool               *pgxpool.Pool          // Write pool - for transactions and writes
	readPool           *pgxpool.Pool          // Read pool - dedicated for snapshots/reads (higher concurrency)
	watchPool          *pgxpool.Pool          // Watch pool - dedicated for watch snapshot queries (nil if not configured)
	leasePool          *pgxpool.Pool          // Lease pool - dedicated for lease write operations (nil if not configured)
	rangeMultiplexer   *RangeQueryMultiplexer // Multiplexer for range queries (reduces connection overhead)
	keyLookupBatcher   *KeyLookupBatcher      // Batcher for single-key lookups (reduces connection overhead)
	eventFetchBatcher  *EventFetchBatcher     // Batcher for event-by-ID lookups (reduces connection overhead)
	clusterID          uint64
	ctx                context.Context    // Backend-level context for cancellation
	cancel             context.CancelFunc // Cancel function to stop pending operations
	cleanupCh          chan *cleanupItem  // Channel for async snapshot cleanup
	cleanupWg          sync.WaitGroup     // WaitGroup for graceful shutdown of cleanup workers
	closed             atomic.Bool        // Flag to track if backend is closed
	cleanupFallbacks   atomic.Int64       // Count of synchronous fallbacks when channel full
	revisionBlockSize  int64              // Configurable revision block size for sequence allocation
	sequencerBatchSize uint64             // Configurable sequencer batch size (0 = use default)
	acquireTimeout     time.Duration      // Safety net timeout for pool.Acquire when caller lacks deadline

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

// Ensure Backend implements backend.PipelinedBackend and backend.StatelessSnapshotBackend
var _ backend.PipelinedBackend = (*Backend)(nil)
var _ backend.StatelessSnapshotBackend = (*Backend)(nil)
var _ backend.EventBatchBackend = (*Backend)(nil)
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
	readPool, err := pgxpool.NewWithConfig(context.Background(), readConfig)
	if err != nil {
		writePool.Close()
		cancel()
		return nil, fmt.Errorf("failed to create read pool: %w", err)
	}

	// Synchronously pre-warm read pool connections
	if err := prewarmPool(context.Background(), readPool, readConfig.MinConns); err != nil {
		writePool.Close()
		readPool.Close()
		cancel()
		return nil, fmt.Errorf("failed to prewarm read pool: %w", err)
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
			readPool.Close()
			cancel()
			return nil, fmt.Errorf("failed to parse watch config: %w", err)
		}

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
			readPool.Close()
			cancel()
			return nil, fmt.Errorf("failed to create watch pool: %w", err)
		}

		if err := prewarmPool(context.Background(), watchPool, watchPoolConfig.MinConns); err != nil {
			writePool.Close()
			readPool.Close()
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
			readPool.Close()
			if watchPool != nil {
				watchPool.Close()
			}
			cancel()
			return nil, fmt.Errorf("failed to parse lease pool config: %w", err)
		}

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

		// Use same sync_commit setting as write pool
		if cfg.SyncCommit != "" {
			leasePoolConfig.ConnConfig.RuntimeParams["synchronous_commit"] = cfg.SyncCommit
		}

		disableAcquirePing(leasePoolConfig)
		leasePool, err = pgxpool.NewWithConfig(context.Background(), leasePoolConfig)
		if err != nil {
			writePool.Close()
			readPool.Close()
			if watchPool != nil {
				watchPool.Close()
			}
			cancel()
			return nil, fmt.Errorf("failed to create lease pool: %w", err)
		}

		if err := prewarmPool(context.Background(), leasePool, leasePoolConfig.MinConns); err != nil {
			writePool.Close()
			readPool.Close()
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
		readPool.Close()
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
		readPool.Close()
		if watchPool != nil {
			watchPool.Close()
		}
		if leasePool != nil {
			leasePool.Close()
		}
		cancel()
		return nil, fmt.Errorf("failed to ping postgres (read pool): %w", err)
	}

	// Resolve revision block size with zero-value fallback
	resolvedRevisionBlockSize := cfg.RevisionBlockSize
	if resolvedRevisionBlockSize == 0 {
		resolvedRevisionBlockSize = defaultRevisionBlockSize
	}

	// Create schema using write pool
	if err := createSchema(writePool, resolvedRevisionBlockSize); err != nil {
		writePool.Close()
		readPool.Close()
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
		readPool.Close()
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
		pool:               writePool,
		readPool:           readPool,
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

	// Initialize the range query multiplexer with dedicated connections.
	// This reduces connection acquisition overhead and improves statement cache hits.
	numMultiplexerWorkers := cfg.RangeMuxWorkers
	if numMultiplexerWorkers <= 0 {
		numMultiplexerWorkers = defaultRangeMultiplexerWorkers
	}
	rmConfig := DefaultRangeMultiplexerConfig()
	rmConfig.NumWorkers = numMultiplexerWorkers
	if cfg.RangeMuxBatchSize > 0 {
		rmConfig.MaxBatchSize = cfg.RangeMuxBatchSize
	}
	if cfg.RangeMuxBatchWait > 0 {
		rmConfig.MaxBatchWait = cfg.RangeMuxBatchWait
	}
	if cfg.RangeMuxInputBuffer > 0 {
		rmConfig.InputBufferSize = cfg.RangeMuxInputBuffer
	}
	b.rangeMultiplexer = NewRangeQueryMultiplexer(readPool, rmConfig)

	logger.Info("RangeMultiplexer initialized",
		"workers", rmConfig.NumWorkers,
		"maxBatchSize", rmConfig.MaxBatchSize,
		"maxBatchWaitMs", rmConfig.MaxBatchWait.Milliseconds())

	// Initialize the key lookup batcher for single-key Get operations.
	// Batches multiple single-key lookups into single WHERE key = ANY($1) queries.
	klbConfig := DefaultKeyLookupBatcherConfig()
	if cfg.KeyLookupWorkers > 0 {
		klbConfig.NumWorkers = cfg.KeyLookupWorkers
	}
	if cfg.KeyLookupBatchSize > 0 {
		klbConfig.MaxBatchSize = cfg.KeyLookupBatchSize
	}
	if cfg.KeyLookupBatchWait > 0 {
		klbConfig.MaxBatchWait = cfg.KeyLookupBatchWait
	}
	if cfg.KeyLookupInputBuffer > 0 {
		klbConfig.InputBufferSize = cfg.KeyLookupInputBuffer
	}
	b.keyLookupBatcher = NewKeyLookupBatcher(readPool, klbConfig)

	logger.Info("KeyLookupBatcher initialized",
		"workers", klbConfig.NumWorkers,
		"maxBatchSize", klbConfig.MaxBatchSize,
		"maxBatchWaitMs", klbConfig.MaxBatchWait.Milliseconds())

	// Initialize the event fetch batcher for Range RPC event-by-ID lookups.
	// Batches multiple event fetch requests into single WHERE event_id = ANY($1) queries.
	efbConfig := DefaultEventFetchBatcherConfig()
	if cfg.EventFetchWorkers > 0 {
		efbConfig.NumWorkers = cfg.EventFetchWorkers
	}
	if cfg.EventFetchBatchSize > 0 {
		efbConfig.MaxBatchSize = cfg.EventFetchBatchSize
	}
	if cfg.EventFetchBatchWait > 0 {
		efbConfig.MaxBatchWait = cfg.EventFetchBatchWait
	}
	if cfg.EventFetchInputBuffer > 0 {
		efbConfig.InputBufferSize = cfg.EventFetchInputBuffer
	}
	b.eventFetchBatcher = NewEventFetchBatcher(readPool, efbConfig)

	logger.Info("EventFetchBatcher initialized",
		"workers", efbConfig.NumWorkers,
		"maxBatchSize", efbConfig.MaxBatchSize,
		"maxBatchWaitMs", efbConfig.MaxBatchWait.Milliseconds())

	// Start cleanup workers to handle async snapshot cleanup.
	for i := 0; i < defaultCleanupWorkers; i++ {
		b.cleanupWg.Add(1)
		go b.cleanupWorker()
	}

	return b, nil
}

// cleanupWorker processes snapshot cleanup items asynchronously.
// This removes the blocking Rollback() call from the critical path.
func (b *Backend) cleanupWorker() {
	defer b.cleanupWg.Done()
	for {
		select {
		case <-b.ctx.Done():
			// Drain remaining items on shutdown
			for {
				select {
				case item, ok := <-b.cleanupCh:
					if !ok {
						return // Channel closed
					}
					if item != nil && item.tx != nil {
						rollbackWithTimeout(item.tx)
					}
					if item != nil && item.conn != nil {
						item.conn.Release()
					}
				default:
					return
				}
			}
		case item, ok := <-b.cleanupCh:
			if !ok {
				return // Channel closed
			}
			if item != nil && item.tx != nil {
				rollbackWithTimeout(item.tx)
			}
			if item != nil && item.conn != nil {
				item.conn.Release()
			}
		}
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

	tx, err := b.pool.BeginTx(acquireCtx, pgx.TxOptions{
		IsoLevel: pgx.ReadCommitted,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to begin transaction: %w", err)
	}

	return &Transaction{
		tx:        tx,
		ctx:       ctx, // Use caller's context for timeout propagation
		committed: false,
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

	return &PipelinedTxn{
		conn: conn,
		ctx:  ctx, // Use caller's context for timeout propagation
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
		conn: conn,
		ctx:  ctx, // Use caller's context for timeout propagation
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
	return b.getSnapshotFromPool(ctx, b.readPool, "snapshot")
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

	return &Snapshot{
		backend: b,
		conn:    conn,
		tx:      tx,
		ctx:     b.ctx, // Use backend context for ongoing operations
	}, nil
}

// GetStatelessSnapshot creates a read-only snapshot WITHOUT transaction overhead.
//
// Unlike GetSnapshot which starts a REPEATABLE READ transaction (adding 1-2ms overhead),
// this acquires only a connection and runs queries directly. This is ideal for:
// - Simple Range queries that don't need multi-statement consistency
// - Single-key Gets
// - Count queries
// - Any read that completes in a single query
//
// TRADEOFFS:
// - No transaction isolation: reads may see changes from concurrent commits
// - Faster: eliminates BEGIN/COMMIT round-trips
// - Higher throughput: no transaction state on the server
//
// IMPORTANT: Callers MUST call Close() when done to release the connection.
func (b *Backend) GetStatelessSnapshot(ctx context.Context) (backend.StatelessSnapshot, error) {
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

	// Acquire a dedicated connection from the READ pool.
	// acquireCtx adds a safety-net deadline if the caller's context has none.
	acquireCtx, acquireCancel := b.acquireCtx(ctx)
	defer acquireCancel()
	conn, err := b.readPool.Acquire(acquireCtx)
	if err != nil {
		return nil, fmt.Errorf("failed to acquire connection for stateless snapshot: %w", err)
	}

	return &StatelessSnapshot{
		backend: b,
		conn:    conn,
		ctx:     b.ctx,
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

// GetReadPool returns the read connection pool for read-heavy operations
func (b *Backend) GetReadPool() *pgxpool.Pool {
	return b.readPool
}

// PoolStats returns connection pool statistics for both write and read pools.
// Useful for monitoring connection pool health and identifying bottlenecks.
func (b *Backend) PoolStats() (write, read *pgxpool.Stat) {
	return b.pool.Stat(), b.readPool.Stat()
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
	read = b.readPool.Config().MinConns
	if b.watchPool != nil {
		watchPool = b.watchPool.Config().MinConns
	}
	if b.leasePool != nil {
		lease = b.leasePool.Config().MinConns
	}
	return
}

// GetRangeMultiplexer returns the range query multiplexer for efficient batched reads
func (b *Backend) GetRangeMultiplexer() *RangeQueryMultiplexer {
	return b.rangeMultiplexer
}

// RangeMultiplexerStats returns a snapshot of performance counters for the range
// query multiplexer. Returns zero-value stats if the multiplexer is not initialized.
func (b *Backend) RangeMultiplexerStats() RangeMultiplexerStats {
	if b.rangeMultiplexer == nil {
		return RangeMultiplexerStats{}
	}
	return b.rangeMultiplexer.Stats()
}

// KeyLookupBatcherStats returns a snapshot of performance counters for the key
// lookup batcher. Returns zero-value stats if the batcher is not initialized.
func (b *Backend) KeyLookupBatcherStats() KeyLookupBatcherStats {
	if b.keyLookupBatcher == nil {
		return KeyLookupBatcherStats{}
	}
	return b.keyLookupBatcher.Stats()
}

// EventFetchBatcherStats returns a snapshot of performance counters for the event
// fetch batcher. Returns zero-value stats if the batcher is not initialized.
func (b *Backend) EventFetchBatcherStats() EventFetchBatcherStats {
	if b.eventFetchBatcher == nil {
		return EventFetchBatcherStats{}
	}
	return b.eventFetchBatcher.Stats()
}

// BatchGetEventsByIDsDirect fetches events by their IDs using the event fetch batcher.
// This avoids acquiring a dedicated connection per Range RPC, reducing pool contention.
func (b *Backend) BatchGetEventsByIDsDirect(ctx context.Context, eventIDs []int64) (map[int64]*backend.Event, error) {
	if b.eventFetchBatcher != nil {
		return b.eventFetchBatcher.Lookup(ctx, eventIDs)
	}

	// Fallback to direct query if batcher not available
	snap, err := b.GetStatelessSnapshot(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get stateless snapshot for event fetch: %w", err)
	}
	defer snap.Close()
	return snap.BatchGetEventsByIDs(ctx, eventIDs)
}

// GetLatestEventDirect fetches the latest event for a key using a direct pool query.
// This avoids acquiring a dedicated connection, reducing pool contention under high load.
// The query joins kv_latest to kv_events because kv_latest is metadata-only and
// does not denormalize value bytes.
func (b *Backend) GetLatestEventDirect(ctx context.Context, key []byte) (*backend.Event, bool, error) {
	// Use the key lookup batcher - batches multiple concurrent lookups into single query
	if b.keyLookupBatcher != nil {
		return b.keyLookupBatcher.Lookup(ctx, key)
	}

	// Fallback to direct query if batcher not available
	var event backend.Event
	err := b.readPool.QueryRow(ctx, `
		SELECT e.event_id, e.revision, e.key, e.value, e.event_type,
		       COALESCE(e.lease_id, 0), e.create_revision, e.mod_revision, e.version, COALESCE(e.prev_event_id, 0)
		FROM kv_latest l
		JOIN kv_events e ON l.event_id = e.event_id
		WHERE l.key = $1
	`, key).Scan(&event.EventID, &event.Revision, &event.Key, &event.Value,
		&event.EventType, &event.LeaseID, &event.CreateRevision, &event.ModRevision, &event.Version, &event.PrevEventID)

	if err == pgx.ErrNoRows {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("failed to get latest event direct: %w", err)
	}

	// Filter tombstones
	if event.EventType == EventTypeDelete {
		return nil, false, nil
	}

	return &event, true, nil
}

// GetEventAtRevisionDirect fetches the most recent event for a key at or before the
// given revision, using a direct pool query against kv_events. This is the fallback
// when kv_latest has been updated beyond the requested revision by a concurrent batch.
// Returns (event, error). Returns (nil, nil) if no event found at or before the revision.
func (b *Backend) GetEventAtRevisionDirect(ctx context.Context, key []byte, revision int64) (*backend.Event, error) {
	var event backend.Event
	err := b.readPool.QueryRow(ctx, `
		SELECT event_id, revision, key, value, event_type,
		       COALESCE(lease_id, 0), create_revision, mod_revision, version, COALESCE(prev_event_id, 0)
		FROM kv_events
		WHERE key = $1 AND revision <= $2
		ORDER BY revision DESC, event_id DESC
		LIMIT 1
	`, key, revision).Scan(&event.EventID, &event.Revision, &event.Key, &event.Value,
		&event.EventType, &event.LeaseID, &event.CreateRevision, &event.ModRevision, &event.Version, &event.PrevEventID)

	if err == pgx.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("failed to get event at revision direct: %w", err)
	}

	return &event, nil
}

// Close releases all resources
func (b *Backend) Close() error {
	b.cancel() // Cancel all pending operations, signals cleanup workers to drain

	// Mark backend as closed before closing channel to prevent sends from panicking
	b.closed.Store(true)

	// Close the range multiplexer first - this releases its dedicated connections
	// back to the pool before we close the pools
	if b.rangeMultiplexer != nil {
		b.rangeMultiplexer.Close()
	}

	// Close the key lookup batcher
	if b.keyLookupBatcher != nil {
		b.keyLookupBatcher.Close()
	}

	// Close the event fetch batcher
	if b.eventFetchBatcher != nil {
		b.eventFetchBatcher.Close()
	}

	// Close cleanup channel and wait for workers to finish draining.
	// Workers will process remaining items when they see ctx.Done().
	close(b.cleanupCh)
	b.cleanupWg.Wait()

	// Close both pools with a timeout to prevent blocking indefinitely
	// when connections aren't properly returned. pgxpool.Close() blocks
	// until all acquired connections are returned, which may never happen
	// if transactions are left open.
	done := make(chan struct{})
	go func() {
		b.pool.Close()     // Close write pool
		b.readPool.Close() // Close read pool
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
