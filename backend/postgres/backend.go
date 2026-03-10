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

// Partition configuration constants
const (
	// PartitionSize is the number of revisions per partition (1M).
	// With typical batch sizes of 50-100 events per revision, this
	// provides capacity for ~50-100M events per partition.
	PartitionSize = 1_000_000

	// PartitionHeadroom is the target buffer of revisions to maintain ahead of current position.
	// With 10 partitions of 1M revisions each, this provides 10M revisions of headroom.
	PartitionHeadroom = 10_000_000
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
	// read pool. The read pool must accommodate dedicated connections held by
	// infrastructure workers (RangeQueryMultiplexer, KeyLookupBatcher) plus
	// dynamic connections for user requests and background tasks.
	// Production deployments should tune PostgreSQL max_connections accordingly.
	DefaultReadMaxConns int32 = 50

	// DefaultReadMinConns is the default minimum number of connections kept
	// warm in the read pool.
	DefaultReadMinConns int32 = 10
)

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
	KeyLookupWorkers     int           // Number of dedicated key lookup workers (default: 4)
	KeyLookupBatchSize   int           // Max keys per batch before flush (default: 100)
	KeyLookupBatchWait   time.Duration // Max time to wait before flush (default: 1ms)
	KeyLookupInputBuffer int           // Input channel buffer size per worker (default: 5000)

	// Sequencer batch size (0 = use compiled default)
	SequencerBatchSize uint64 // Sequence IDs allocated per batch from PostgreSQL (default: 1000)

	// Partition configuration (0 = use compiled default)
	PartitionSize     int64 // Number of revisions per partition (default: 1000000)
	PartitionHeadroom int64 // Target buffer of revisions ahead of current position (default: 10000000)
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
	rangeMultiplexer   *RangeQueryMultiplexer // Multiplexer for range queries (reduces connection overhead)
	keyLookupBatcher   *KeyLookupBatcher      // Batcher for single-key lookups (reduces connection overhead)
	clusterID          uint64
	ctx                context.Context    // Backend-level context for cancellation
	cancel             context.CancelFunc // Cancel function to stop pending operations
	cleanupCh          chan *cleanupItem  // Channel for async snapshot cleanup
	cleanupWg          sync.WaitGroup     // WaitGroup for graceful shutdown of cleanup workers
	closed             atomic.Bool        // Flag to track if backend is closed
	cleanupFallbacks   atomic.Int64       // Count of synchronous fallbacks when channel full
	partitionSize      int64              // Configurable partition size (revisions per partition)
	partitionHeadroom  int64              // Configurable partition headroom (target buffer ahead)
	sequencerBatchSize uint64             // Configurable sequencer batch size (0 = use default)
}

// cleanupItem holds the resources to be cleaned up asynchronously
type cleanupItem struct {
	tx   pgx.Tx
	conn *pgxpool.Conn
}

// Ensure Backend implements backend.PipelinedBackend and backend.StatelessSnapshotBackend
var _ backend.PipelinedBackend = (*Backend)(nil)
var _ backend.StatelessSnapshotBackend = (*Backend)(nil)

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

	writeConfig.MaxConns = cfg.WriteMaxConns
	writeConfig.MinConns = cfg.WriteMinConns
	writeConfig.MaxConnLifetime = maxConnLifetime
	writeConfig.MaxConnLifetimeJitter = maxConnLifetimeJitter // Prevent thundering herd on connection expiration
	writeConfig.MaxConnIdleTime = maxConnIdleTime
	writeConfig.HealthCheckPeriod = healthCheckPeriod // Detect dead connections after postgres restart

	// Safety net: if caller doesn't provide context timeout, connection acquisition
	// won't block indefinitely. This prevents deadlocks when all connections are in use.
	// Note: Callers should still use proper context timeouts; this is a fallback.
	// Disabled by default (0 means use context timeout only) since callers now pass ctx.
	// writeConfig.AcquireTimeout = 30 * time.Second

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
	// Total (write + read) should stay under PostgreSQL max_connections.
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

	// Test connections on both pools
	if err := writePool.Ping(context.Background()); err != nil {
		writePool.Close()
		readPool.Close()
		cancel()
		return nil, fmt.Errorf("failed to ping postgres (write pool): %w", err)
	}

	if err := readPool.Ping(context.Background()); err != nil {
		writePool.Close()
		readPool.Close()
		cancel()
		return nil, fmt.Errorf("failed to ping postgres (read pool): %w", err)
	}

	// Resolve partition configuration with zero-value fallback
	resolvedPartitionSize := cfg.PartitionSize
	if resolvedPartitionSize == 0 {
		resolvedPartitionSize = PartitionSize
	}
	resolvedPartitionHeadroom := cfg.PartitionHeadroom
	if resolvedPartitionHeadroom == 0 {
		resolvedPartitionHeadroom = PartitionHeadroom
	}

	// Create schema using write pool
	if err := createSchema(writePool, resolvedPartitionSize); err != nil {
		writePool.Close()
		readPool.Close()
		cancel()
		return nil, fmt.Errorf("failed to create schema: %w", err)
	}

	// Get or create cluster ID
	clusterID, err := getOrCreateClusterID(writePool)
	if err != nil {
		writePool.Close()
		readPool.Close()
		cancel()
		return nil, fmt.Errorf("failed to get cluster ID: %w", err)
	}

	b := &Backend{
		pool:               writePool,
		readPool:           readPool,
		clusterID:          clusterID,
		ctx:                opCtx,
		cancel:             cancel,
		cleanupCh:          make(chan *cleanupItem, defaultCleanupChannelBufferSize), // Large buffer to prevent blocking on Rollback
		partitionSize:      resolvedPartitionSize,
		partitionHeadroom:  resolvedPartitionHeadroom,
		sequencerBatchSize: cfg.SequencerBatchSize,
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
						_ = item.tx.Rollback(context.Background())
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
				_ = item.tx.Rollback(context.Background())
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

	tx, err := b.pool.BeginTx(ctx, pgx.TxOptions{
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

	conn, err := b.pool.Acquire(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to acquire connection: %w", err)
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

	// Acquire a dedicated connection from the READ pool using the caller's context
	// This separates read traffic from write traffic for better concurrency.
	// The read pool has higher max connections specifically for parallel Range queries.
	conn, err := b.readPool.Acquire(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to acquire connection for snapshot: %w", err)
	}

	// Start a REPEATABLE READ read-only transaction for snapshot isolation
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{
		IsoLevel:   pgx.RepeatableRead,
		AccessMode: pgx.ReadOnly,
	})
	if err != nil {
		conn.Release()
		return nil, fmt.Errorf("failed to begin snapshot transaction: %w", err)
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

	// Acquire a dedicated connection from the READ pool
	conn, err := b.readPool.Acquire(ctx)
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

// GetRangeMultiplexer returns the range query multiplexer for efficient batched reads
func (b *Backend) GetRangeMultiplexer() *RangeQueryMultiplexer {
	return b.rangeMultiplexer
}

// GetLatestEventDirect fetches the latest event for a key using a direct pool query.
// This avoids acquiring a dedicated connection, reducing pool contention under high load.
// The pool internally manages connection checkout/return for the single query.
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

// GetEventByIDDirect fetches an event by ID using a direct pool query.
// This avoids acquiring a dedicated connection, reducing pool contention.
func (b *Backend) GetEventByIDDirect(ctx context.Context, eventID int64) (*backend.Event, error) {
	var event backend.Event
	err := b.readPool.QueryRow(ctx, `
		SELECT event_id, revision, key, value, event_type,
		       COALESCE(lease_id, 0), create_revision, mod_revision, version, COALESCE(prev_event_id, 0)
		FROM kv_events
		WHERE event_id = $1
	`, eventID).Scan(&event.EventID, &event.Revision, &event.Key, &event.Value,
		&event.EventType, &event.LeaseID, &event.CreateRevision, &event.ModRevision, &event.Version, &event.PrevEventID)

	if err == pgx.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("failed to get event by ID direct: %w", err)
	}

	return &event, nil
}

// SyncPartitionMetadata ensures kv_partitions metadata matches actual postgres partitions.
// Should be called at startup to recover from any metadata desync caused by partial failures
// in CreatePartition or DropPartition operations.
func (b *Backend) SyncPartitionMetadata(ctx context.Context) error {
	// Get actual partition boundaries from PostgreSQL system catalog
	actualPartitions, err := b.GetActualPartitionBoundaries(ctx)
	if err != nil {
		return fmt.Errorf("failed to get actual partition boundaries: %w", err)
	}

	// Build map of actual partitions by name
	actualByName := make(map[string]PartitionBoundary)
	for _, p := range actualPartitions {
		actualByName[p.Name] = p
	}

	// Get metadata partitions
	metadataPartitions, err := b.GetPartitions(ctx)
	if err != nil {
		return fmt.Errorf("failed to get metadata partitions: %w", err)
	}

	// Check metadata against actual partitions
	for _, mp := range metadataPartitions {
		actual, exists := actualByName[mp.Name]
		if !exists {
			// Partition in metadata but not in PostgreSQL - remove stale metadata
			logger.WarnContext(ctx, "Removing stale partition metadata",
				"name", mp.Name)
			_, err := b.pool.Exec(ctx, `DELETE FROM kv_partitions WHERE partition_name = $1`, mp.Name)
			if err != nil {
				logger.WarnContext(ctx, "Failed to remove stale partition metadata",
					"name", mp.Name, "error", err)
			}
		} else if mp.MinRevision != actual.MinRevision || mp.MaxRevision != actual.MaxRevision {
			// Metadata has wrong boundaries - update to match actual
			logger.WarnContext(ctx, "Fixing partition metadata boundaries",
				"name", mp.Name,
				"old_min", mp.MinRevision, "old_max", mp.MaxRevision,
				"new_min", actual.MinRevision, "new_max", actual.MaxRevision)
			_, err := b.pool.Exec(ctx, `
				UPDATE kv_partitions SET min_revision = $2, max_revision = $3 WHERE partition_name = $1
			`, mp.Name, actual.MinRevision, actual.MaxRevision)
			if err != nil {
				logger.WarnContext(ctx, "Failed to fix partition metadata boundaries",
					"name", mp.Name, "error", err)
			}
		}
		delete(actualByName, mp.Name)
	}

	// Add missing metadata (in PostgreSQL but not in metadata)
	for name, actual := range actualByName {
		logger.WarnContext(ctx, "Adding missing partition metadata",
			"name", name,
			"min_revision", actual.MinRevision,
			"max_revision", actual.MaxRevision)

		_, err := b.pool.Exec(ctx, `
			INSERT INTO kv_partitions (partition_name, min_revision, max_revision)
			VALUES ($1, $2, $3)
			ON CONFLICT (partition_name) DO NOTHING
		`, name, actual.MinRevision, actual.MaxRevision)
		if err != nil {
			logger.WarnContext(ctx, "Failed to add missing partition metadata",
				"name", name, "error", err)
		}
	}

	return nil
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

// GetVersion returns the version number stored in metadata, or 0 if not set
func (b *Backend) GetVersion(ctx context.Context) (uint64, error) {
	var version uint64
	err := b.pool.QueryRow(ctx, "SELECT COALESCE((SELECT version FROM metadata WHERE id = 1), 0)").Scan(&version)
	if err != nil {
		return 0, err
	}
	return version, nil
}

// PartitionSizeValue returns the configured partition size (revisions per partition).
func (b *Backend) PartitionSizeValue() int64 {
	return b.partitionSize
}

// PartitionHeadroomValue returns the configured partition headroom.
func (b *Backend) PartitionHeadroomValue() int64 {
	return b.partitionHeadroom
}

// SequencerBatchSize returns the configured sequencer batch size (0 = use default).
func (b *Backend) SequencerBatchSize() uint64 {
	return b.sequencerBatchSize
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
