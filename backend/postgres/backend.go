package postgres

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/pkg/logger"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"golang.org/x/sync/errgroup"
)

// Partition configuration constants
const (
	// PartitionSize is the number of events per partition (10M)
	PartitionSize = 10_000_000

	// PartitionHeadroom is the target buffer of events to maintain ahead of current position.
	// With 10 partitions (100M events), this provides ~16 minutes of buffer at 100K events/sec.
	PartitionHeadroom = 100_000_000
)

// Connection pool configuration defaults.
const (
	// writePoolMaxConns is the max connections for parallel batch commits across executors.
	writePoolMaxConns = 300
	// writePoolMinConns pre-warms connections for instant availability.
	writePoolMinConns = 150
	// writePoolStmtCacheCapacity is the statement cache size for the write pool.
	writePoolStmtCacheCapacity = 256

	// readPoolMaxConns is the max connections for parallel read concurrency (total ~550 with write).
	readPoolMaxConns = 250
	// readPoolMinConns pre-warms read connections for instant availability.
	readPoolMinConns = 100
	// readPoolStmtCacheCapacity is higher for read-heavy workloads.
	readPoolStmtCacheCapacity = 512

	// poolMaxConnLifetime controls how long connections live before being recycled.
	poolMaxConnLifetime = 30 * time.Minute
	// poolMaxConnLifetimeJitter prevents thundering herd on connection expiration.
	poolMaxConnLifetimeJitter = 5 * time.Minute
	// poolMaxConnIdleTime is the max idle time before a connection is closed.
	poolMaxConnIdleTime = 10 * time.Minute
	// poolHealthCheckPeriod detects dead connections after postgres restart.
	poolHealthCheckPeriod = 30 * time.Second
)

// Cleanup and multiplexer configuration defaults.
const (
	// cleanupChannelSize is the buffer size for async snapshot cleanup items.
	cleanupChannelSize = 16384
	// cleanupWorkerCount is the number of goroutines that process snapshot cleanup.
	cleanupWorkerCount = 8

	// rangeMultiplexerDefaultWorkers is the default number of range multiplexer workers.
	rangeMultiplexerDefaultWorkers = 4
	// rangeMultiplexerMaxBatchSize matches the ReadBatcher batch size.
	rangeMultiplexerMaxBatchSize = 500
	// rangeMultiplexerMaxBatchWait is the max wait before flushing a partial batch.
	rangeMultiplexerMaxBatchWait = 2 * time.Millisecond
	// rangeMultiplexerInputBufferSize is the input channel buffer size per worker.
	rangeMultiplexerInputBufferSize = 1000

	// closePoolTimeout is how long to wait for pools to close during shutdown.
	closePoolTimeout = 5 * time.Second
	// dropLegacyTableTimeout is the timeout for DROP statements during startup.
	dropLegacyTableTimeout = 5 * time.Second

	// latestEntriesPreallocSize is the initial capacity hint for latest-entry range queries.
	latestEntriesPreallocSize = 1000
)

// eventPool provides reusable Event objects to reduce allocation overhead
// during streaming operations. Events are only valid during callbacks.
var eventPool = sync.Pool{
	New: func() any {
		return &backend.Event{}
	},
}

// ByteaArray wraps [][]byte to avoid reflection when encoding to PostgreSQL bytea[].
// Implements pgtype.ArrayGetter for type-safe encoding without reflection overhead.
type ByteaArray [][]byte

func (a ByteaArray) Dimensions() []pgtype.ArrayDimension {
	return []pgtype.ArrayDimension{{Length: int32(len(a)), LowerBound: 1}}
}

func (a ByteaArray) Index(i int) any {
	return a[i]
}

func (a ByteaArray) IndexType() any {
	return []byte(nil)
}

func (a ByteaArray) ScanIndex(i int) any {
	return &a[i]
}

func (a ByteaArray) ScanIndexType() any {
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

// getRangeMultiplexerNumWorkers returns the number of range multiplexer workers.
// Configurable via DOVETAIL_RANGE_MULTIPLEXER_WORKERS environment variable.
// Default is 4. Set to 1 to serialize range queries for debugging.
func getRangeMultiplexerNumWorkers() int {
	if v := os.Getenv("DOVETAIL_RANGE_MULTIPLEXER_WORKERS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n >= 1 {
			return n
		}
	}
	return rangeMultiplexerDefaultWorkers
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
	pool             *pgxpool.Pool          // Write pool - for transactions and writes
	readPool         *pgxpool.Pool          // Read pool - dedicated for snapshots/reads (higher concurrency)
	rangeMultiplexer *RangeQueryMultiplexer // Multiplexer for range queries (reduces connection overhead)
	clusterID        uint64
	ctx              context.Context    // Backend-level context for cancellation
	cancel           context.CancelFunc // Cancel function to stop pending operations
	cleanupCh        chan *cleanupItem  // Channel for async snapshot cleanup
	cleanupWg        sync.WaitGroup     // WaitGroup for graceful shutdown of cleanup workers
	closed           atomic.Bool        // Flag to track if backend is closed
}

// cleanupItem holds the resources to be cleaned up asynchronously
type cleanupItem struct {
	tx   pgx.Tx
	conn *pgxpool.Conn
}

// NewBackend creates a new PostgreSQL backend
func NewBackend(dsn string) (*Backend, error) {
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

	writeConfig.MaxConns = writePoolMaxConns
	writeConfig.MinConns = writePoolMinConns
	writeConfig.MaxConnLifetime = poolMaxConnLifetime
	writeConfig.MaxConnLifetimeJitter = poolMaxConnLifetimeJitter
	writeConfig.MaxConnIdleTime = poolMaxConnIdleTime
	writeConfig.HealthCheckPeriod = poolHealthCheckPeriod

	// Safety net: if caller doesn't provide context timeout, connection acquisition
	// won't block indefinitely. This prevents deadlocks when all connections are in use.
	// Note: Callers should still use proper context timeouts; this is a fallback.
	// Disabled by default (0 means use context timeout only) since callers now pass ctx.
	// writeConfig.AcquireTimeout = 30 * time.Second

	// Enable statement caching for reduced query parsing overhead
	writeConfig.ConnConfig.DefaultQueryExecMode = pgx.QueryExecModeCacheStatement
	writeConfig.ConnConfig.StatementCacheCapacity = writePoolStmtCacheCapacity

	if writeConfig.ConnConfig.RuntimeParams == nil {
		writeConfig.ConnConfig.RuntimeParams = make(map[string]string)
	}
	writeConfig.ConnConfig.RuntimeParams["application_name"] = "dovetail-write"

	// DOVETAIL_SYNC_COMMIT controls PostgreSQL synchronous_commit setting.
	// "off" = don't wait for WAL flush (faster, risk of losing last few ms of data on crash)
	// "on" = wait for WAL flush (default, safe)
	// "local" = wait for local WAL flush only (no replica wait)
	if syncCommit := os.Getenv("DOVETAIL_SYNC_COMMIT"); syncCommit != "" {
		writeConfig.ConnConfig.RuntimeParams["synchronous_commit"] = syncCommit
		logger.Info("PostgreSQL synchronous_commit override", "value", syncCommit)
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

	readConfig.MaxConns = readPoolMaxConns
	readConfig.MinConns = readPoolMinConns
	readConfig.MaxConnLifetime = poolMaxConnLifetime
	readConfig.MaxConnLifetimeJitter = poolMaxConnLifetimeJitter
	readConfig.MaxConnIdleTime = poolMaxConnIdleTime
	readConfig.HealthCheckPeriod = poolHealthCheckPeriod

	// Enable statement caching for reduced query parsing overhead
	readConfig.ConnConfig.DefaultQueryExecMode = pgx.QueryExecModeCacheStatement
	readConfig.ConnConfig.StatementCacheCapacity = readPoolStmtCacheCapacity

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

	// Create schema using write pool
	if err := createSchema(writePool); err != nil {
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
		pool:      writePool,
		readPool:  readPool,
		clusterID: clusterID,
		ctx:       opCtx,
		cancel:    cancel,
		cleanupCh: make(chan *cleanupItem, cleanupChannelSize),
	}

	// Initialize the range query multiplexer with dedicated connections.
	// This reduces connection acquisition overhead and improves statement cache hits.
	numMultiplexerWorkers := getRangeMultiplexerNumWorkers()
	b.rangeMultiplexer = NewRangeQueryMultiplexer(readPool, RangeMultiplexerConfig{
		NumWorkers:      numMultiplexerWorkers,
		MaxBatchSize:    rangeMultiplexerMaxBatchSize,
		MaxBatchWait:    rangeMultiplexerMaxBatchWait,
		InputBufferSize: rangeMultiplexerInputBufferSize,
	})

	logger.Info("RangeMultiplexer initialized",
		"workers", numMultiplexerWorkers,
		"maxBatchSize", rangeMultiplexerMaxBatchSize,
		"maxBatchWaitMs", rangeMultiplexerMaxBatchWait.Milliseconds())

	// Start cleanup workers to handle async snapshot cleanup.
	for i := 0; i < cleanupWorkerCount; i++ {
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

func createSchema(pool *pgxpool.Pool) error {
	start := time.Now()
	ctx := context.Background()

	// ============================================================
	// Drop legacy tables
	// ============================================================
	// Use a short timeout for DROP statements to avoid blocking startup if
	// another connection holds a lock on these tables.
	dropCtx, dropCancel := context.WithTimeout(ctx, dropLegacyTableTimeout)
	defer dropCancel()

	// The kv table is no longer used. All data is now stored in the dedicated
	// kv_events and kv_latest tables. Drop it if it exists.
	_, _ = pool.Exec(dropCtx, `DROP TABLE IF EXISTS kv`)

	// revision_counter and revision_ranges were deprecated Feb 2026.
	// Range tracking is now done in-memory by RevisionSequencer using a min-heap.
	_, _ = pool.Exec(dropCtx, `DROP TABLE IF EXISTS revision_counter`)
	_, _ = pool.Exec(dropCtx, `DROP TABLE IF EXISTS revision_ranges`)
	logger.Debug("Schema: dropped legacy tables", "duration", time.Since(start))

	// ============================================================
	// Phase 1: Create kv_events table (append-only event log)
	// ============================================================
	// Partitioned table for append-only event history.
	// Events are never updated, only appended. Old partitions can be dropped for compaction.

	// Check if kv_events exists and is partitioned
	var isPartitioned bool
	err := pool.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM pg_partitioned_table pt
			JOIN pg_class c ON pt.partrelid = c.oid
			WHERE c.relname = 'kv_events'
		)
	`).Scan(&isPartitioned)
	if err != nil {
		// Table might not exist, which is fine
		isPartitioned = false
	}

	// Check if kv_events exists at all
	var tableExists bool
	err = pool.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM information_schema.tables
			WHERE table_name = 'kv_events'
		)
	`).Scan(&tableExists)
	if err != nil {
		tableExists = false
	}

	// If table exists but is not partitioned, drop it and recreate
	if tableExists && !isPartitioned {
		_, _ = pool.Exec(ctx, `DROP TABLE IF EXISTS kv_events CASCADE`)
	}

	_, err = pool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS kv_events (
			event_id BIGINT GENERATED ALWAYS AS IDENTITY,
			revision BIGINT NOT NULL,
			key BYTEA NOT NULL,
			value BYTEA,
			event_type SMALLINT NOT NULL,  -- 0=put, 1=delete
			lease_id BIGINT,
			create_revision BIGINT NOT NULL DEFAULT 0,
			mod_revision BIGINT NOT NULL DEFAULT 0,
			version BIGINT NOT NULL DEFAULT 1,
			prev_event_id BIGINT NOT NULL DEFAULT 0,
			created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
			PRIMARY KEY (event_id)
		) PARTITION BY RANGE (event_id)
	`)
	if err != nil {
		return fmt.Errorf("failed to create kv_events table: %w", err)
	}

	// Create initial partition (0 to 10,000,000)
	// Check if partition already exists first, since CREATE TABLE IF NOT EXISTS
	// doesn't work correctly with PARTITION OF when the table already exists.
	var partitionExists bool
	_ = pool.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM pg_inherits i
			JOIN pg_class c ON i.inhrelid = c.oid
			WHERE c.relname = 'kv_events_0001'
		)
	`).Scan(&partitionExists)

	if !partitionExists {
		_, err = pool.Exec(ctx, `
			CREATE TABLE IF NOT EXISTS kv_events_0001
			PARTITION OF kv_events
			FOR VALUES FROM (1) TO (10000001)
		`)
		if err != nil {
			return fmt.Errorf("failed to create kv_events_0001 partition: %w", err)
		}
	}

	// Create revision index for watchers/replay
	_, err = pool.Exec(ctx, `
		CREATE INDEX IF NOT EXISTS kv_events_revision_idx ON kv_events (revision)
	`)
	if err != nil {
		return fmt.Errorf("failed to create kv_events_revision_idx: %w", err)
	}

	// Create key index for efficient key lookups
	_, err = pool.Exec(ctx, `
		CREATE INDEX IF NOT EXISTS kv_events_key_idx ON kv_events (key)
	`)
	if err != nil {
		return fmt.Errorf("failed to create kv_events_key_idx: %w", err)
	}

	// Migration: Add prev_event_id column if it doesn't exist (for existing databases)
	_, _ = pool.Exec(ctx, `
		ALTER TABLE kv_events ADD COLUMN IF NOT EXISTS prev_event_id BIGINT NOT NULL DEFAULT 0
	`)
	logger.Debug("Schema: created kv_events", "duration", time.Since(start))

	// ============================================================
	// Phase 1.2: Create kv_latest table (materialized index)
	// ============================================================
	// One row per key, pointing to the latest event.
	// Configured with fillfactor for updates. Has event_id index for partition cleanup queries.
	_, err = pool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS kv_latest (
			key BYTEA PRIMARY KEY,
			event_id BIGINT NOT NULL,
			revision BIGINT NOT NULL
		) WITH (fillfactor = 70)
	`)
	if err != nil {
		return fmt.Errorf("failed to create kv_latest table: %w", err)
	}
	logger.Debug("Schema: created kv_latest", "duration", time.Since(start))

	// Create event_id index for efficient partition reference checks in IsPartitionUnreferenced().
	// This disables HOT updates but is necessary to avoid sequential scans during partition cleanup.
	start = time.Now()
	_, err = pool.Exec(ctx, `
		CREATE INDEX IF NOT EXISTS kv_latest_event_id_idx ON kv_latest (event_id)
	`)
	if err != nil {
		return fmt.Errorf("failed to create kv_latest_event_id_idx: %w", err)
	}
	logger.Debug("Schema: created kv_latest_event_id_idx", "duration", time.Since(start))

	// ============================================================
	// Phase 1.3: Create kv_leases table (lease tracking)
	// ============================================================
	_, err = pool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS kv_leases (
			lease_id BIGINT PRIMARY KEY,
			ttl_seconds INTEGER NOT NULL,
			expires_at TIMESTAMPTZ NOT NULL,
			created_at TIMESTAMPTZ NOT NULL DEFAULT now()
		)
	`)
	if err != nil {
		return fmt.Errorf("failed to create kv_leases table: %w", err)
	}

	// Create expiration index for efficient cleanup
	_, err = pool.Exec(ctx, `
		CREATE INDEX IF NOT EXISTS kv_leases_expires_at_idx ON kv_leases (expires_at)
	`)
	if err != nil {
		return fmt.Errorf("failed to create kv_leases_expires_at_idx: %w", err)
	}

	// Tune autovacuum for high update frequency
	_, _ = pool.Exec(ctx, `
		ALTER TABLE kv_leases SET (
			autovacuum_vacuum_scale_factor = 0.01,
			autovacuum_analyze_scale_factor = 0.01
		)
	`)

	// ============================================================
	// Phase 1.4: Create kv_key_leases table (key-lease mapping)
	// ============================================================
	_, err = pool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS kv_key_leases (
			lease_id BIGINT NOT NULL,
			key BYTEA NOT NULL,
			PRIMARY KEY (lease_id, key)
		)
	`)
	if err != nil {
		return fmt.Errorf("failed to create kv_key_leases table: %w", err)
	}

	// Create key lookup index for efficient key-to-lease lookups
	_, err = pool.Exec(ctx, `
		CREATE INDEX IF NOT EXISTS kv_key_leases_key_idx ON kv_key_leases (key)
	`)
	if err != nil {
		return fmt.Errorf("failed to create kv_key_leases_key_idx: %w", err)
	}
	logger.Debug("Schema: created lease tables", "duration", time.Since(start))

	// Create kv_watch_registry table for cluster-wide watch pattern tracking
	_, err = pool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS kv_watch_registry (
			pattern_type SMALLINT NOT NULL,
			pattern_key BYTEA NOT NULL,
			instance_id TEXT NOT NULL,
			heartbeat_at TIMESTAMPTZ NOT NULL DEFAULT now(),
			PRIMARY KEY (pattern_type, pattern_key, instance_id)
		)
	`)
	if err != nil {
		return fmt.Errorf("failed to create kv_watch_registry table: %w", err)
	}

	// Create heartbeat index for efficient stale pattern cleanup
	_, err = pool.Exec(ctx, `
		CREATE INDEX IF NOT EXISTS kv_watch_registry_heartbeat_idx
			ON kv_watch_registry (heartbeat_at)
	`)
	if err != nil {
		return fmt.Errorf("failed to create kv_watch_registry_heartbeat_idx: %w", err)
	}
	logger.Debug("Schema: created watch registry", "duration", time.Since(start))

	// ============================================================
	// Phase 1.5: Create watch index tables
	// ============================================================
	// kv_watch_index stores denormalized event data for efficient watch delivery.
	// Events are indexed by pattern (type + key) and ordered by revision + sequence.
	_, err = pool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS kv_watch_index (
			id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
			pattern_type SMALLINT NOT NULL,
			pattern_key BYTEA NOT NULL,
			revision BIGINT NOT NULL,
			sequence BIGINT NOT NULL,
			event_key BYTEA NOT NULL,
			event_type SMALLINT NOT NULL,
			event_value BYTEA,
			create_revision BIGINT NOT NULL,
			mod_revision BIGINT NOT NULL,
			version BIGINT NOT NULL,
			lease_id BIGINT,
			event_id BIGINT NOT NULL,
			prev_event_id BIGINT
		)
	`)
	if err != nil {
		return fmt.Errorf("failed to create kv_watch_index table: %w", err)
	}

	// Primary scan index: pattern + revision + sequence ordering
	_, err = pool.Exec(ctx, `
		CREATE INDEX IF NOT EXISTS kv_watch_index_scan_idx
			ON kv_watch_index (pattern_type, pattern_key, revision, sequence)
	`)
	if err != nil {
		return fmt.Errorf("failed to create kv_watch_index_scan_idx: %w", err)
	}

	// Compaction index: efficient cleanup by revision
	_, err = pool.Exec(ctx, `
		CREATE INDEX IF NOT EXISTS kv_watch_index_revision_idx
			ON kv_watch_index (revision)
	`)
	if err != nil {
		return fmt.Errorf("failed to create kv_watch_index_revision_idx: %w", err)
	}

	// kv_watch_sequences tracks the next sequence number per pattern.
	// Sequence numbers ensure strict ordering within each pattern.
	_, err = pool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS kv_watch_sequences (
			pattern_type SMALLINT NOT NULL,
			pattern_key BYTEA NOT NULL,
			next_sequence BIGINT NOT NULL DEFAULT 1,
			PRIMARY KEY (pattern_type, pattern_key)
		)
	`)
	if err != nil {
		return fmt.Errorf("failed to create kv_watch_sequences table: %w", err)
	}
	logger.Debug("Schema: created watch index", "duration", time.Since(start))

	// ============================================================
	// Phase 1.5: Create metadata tables
	// ============================================================
	// Create the cluster_metadata table
	_, err = pool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS cluster_metadata (
			id INTEGER PRIMARY KEY DEFAULT 1 CHECK (id = 1),
			cluster_id BIGINT NOT NULL
		)
	`)
	if err != nil {
		return fmt.Errorf("failed to create cluster_metadata table: %w", err)
	}

	// Create compaction metadata table
	_, err = pool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS kv_compaction (
			id INTEGER PRIMARY KEY DEFAULT 1 CHECK (id = 1),
			compacted_revision BIGINT NOT NULL DEFAULT 0,
			compacted_event_id BIGINT NOT NULL DEFAULT 0,
			updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
		)
	`)
	if err != nil {
		return fmt.Errorf("failed to create kv_compaction table: %w", err)
	}

	// Insert default compaction row if not exists
	_, _ = pool.Exec(ctx, `
		INSERT INTO kv_compaction (id, compacted_revision, compacted_event_id)
		VALUES (1, 0, 0)
		ON CONFLICT (id) DO NOTHING
	`)

	// Create partition metadata table to track partitions
	_, err = pool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS kv_partitions (
			partition_name TEXT PRIMARY KEY,
			min_event_id BIGINT NOT NULL,
			max_event_id BIGINT NOT NULL,
			created_at TIMESTAMPTZ NOT NULL DEFAULT now()
		)
	`)
	if err != nil {
		return fmt.Errorf("failed to create kv_partitions table: %w", err)
	}

	// Insert initial partition metadata
	_, _ = pool.Exec(ctx, `
		INSERT INTO kv_partitions (partition_name, min_event_id, max_event_id)
		VALUES ('kv_events_0001', 1, 10000000)
		ON CONFLICT (partition_name) DO NOTHING
	`)
	logger.Debug("Schema: created metadata tables", "duration", time.Since(start))

	// ============================================================
	// Phase 1.6: Create revision watermark table and sequence
	// ============================================================
	// Range tracking is done in-memory by RevisionSequencer using a min-heap.
	// Only the watermark table and revision sequence remain.

	// Single-row watermark for visibility gating.
	// Events with revision <= visible_revision are safe to deliver.
	_, err = pool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS revision_watermark (
			id BOOLEAN PRIMARY KEY DEFAULT true CHECK (id = true),
			visible_revision BIGINT NOT NULL DEFAULT 0,
			updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
		)
	`)
	if err != nil {
		return fmt.Errorf("failed to create revision_watermark table: %w", err)
	}

	// Insert default watermark row if not exists
	_, _ = pool.Exec(ctx, `
		INSERT INTO revision_watermark (id, visible_revision)
		VALUES (true, 0)
		ON CONFLICT (id) DO NOTHING
	`)

	// Create revision sequence for block allocation.
	// Uses INCREMENT BY blockSize for efficient block allocation via nextval().
	// Sequences provide better performance than single-row table patterns for this use case.
	_, err = pool.Exec(ctx, `
		CREATE SEQUENCE IF NOT EXISTS revision_seq
			INCREMENT BY 100000
			START WITH 0
			MINVALUE 0
			NO CYCLE
	`)
	if err != nil {
		return fmt.Errorf("failed to create revision_seq sequence: %w", err)
	}

	logger.Info("Schema initialized", "duration", time.Since(start))
	return nil
}

func getOrCreateClusterID(pool *pgxpool.Pool) (uint64, error) {
	ctx := context.Background()
	var clusterID uint64

	// Try to get existing cluster ID
	err := pool.QueryRow(ctx, "SELECT cluster_id FROM cluster_metadata WHERE id = 1").Scan(&clusterID)
	if err == nil {
		return clusterID, nil
	}

	if !errors.Is(err, pgx.ErrNoRows) {
		return 0, fmt.Errorf("failed to query cluster ID: %w", err)
	}

	// Generate a new cluster ID based on current time
	clusterID = uint64(time.Now().UnixNano())

	// Insert the new cluster ID
	_, err = pool.Exec(ctx, "INSERT INTO cluster_metadata (id, cluster_id) VALUES (1, $1) ON CONFLICT (id) DO NOTHING", clusterID)
	if err != nil {
		return 0, fmt.Errorf("failed to insert cluster ID: %w", err)
	}

	// Re-read to handle race condition
	err = pool.QueryRow(ctx, "SELECT cluster_id FROM cluster_metadata WHERE id = 1").Scan(&clusterID)
	if err != nil {
		return 0, fmt.Errorf("failed to re-read cluster ID: %w", err)
	}

	return clusterID, nil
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

// PipelinedTxn wraps a connection for pipelined transaction execution.
// Unlike Transaction, it does not start a transaction - the caller must
// include BEGIN/COMMIT in the batch for atomicity.
type PipelinedTxn struct {
	conn      *pgxpool.Conn
	ctx       context.Context
	mu        sync.RWMutex
	committed bool
}

// Commit is a no-op for PipelinedTxn - the caller handles COMMIT in the batch.
// This satisfies the backend.Txn interface.
func (t *PipelinedTxn) Commit(ctx context.Context) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.committed = true
	return nil
}

// Rollback releases the connection without committing.
func (t *PipelinedTxn) Rollback() error {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.committed {
		return nil
	}

	t.conn.Release()
	return nil
}

// Release returns the connection to the pool.
func (t *PipelinedTxn) Release() {
	t.conn.Release()
}

// SendBatch sends a batch of queries to the database in a single round-trip.
func (t *PipelinedTxn) SendBatch(ctx context.Context, batch *pgx.Batch) pgx.BatchResults {
	return t.conn.SendBatch(ctx, batch)
}

// GetLatestEvent retrieves the latest event for a key.
func (t *PipelinedTxn) GetLatestEvent(ctx context.Context, key []byte) (*Event, error) {
	var event Event
	err := t.conn.QueryRow(ctx, `
		SELECT e.event_id, e.revision, e.key, e.value, e.event_type,
		       COALESCE(e.lease_id, 0), e.create_revision, e.mod_revision, e.version, COALESCE(e.prev_event_id, 0)
		FROM kv_latest l
		JOIN kv_events e ON l.event_id = e.event_id
		WHERE l.key = $1
	`, key).Scan(&event.EventID, &event.Revision, &event.Key, &event.Value,
		&event.EventType, &event.LeaseID, &event.CreateRevision, &event.ModRevision, &event.Version, &event.PrevEventID)

	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("failed to get latest event: %w", err)
	}

	if event.EventType == EventTypeDelete {
		return nil, nil
	}

	return &event, nil
}

// BatchGetLatestEvents retrieves the latest events for multiple keys.
func (t *PipelinedTxn) BatchGetLatestEvents(ctx context.Context, keys [][]byte) (map[string]*Event, error) {
	if len(keys) == 0 {
		return make(map[string]*Event), nil
	}

	rows, err := t.conn.Query(ctx, `
		SELECT e.event_id, e.revision, e.key, e.value, e.event_type,
		       COALESCE(e.lease_id, 0), e.create_revision, e.mod_revision, e.version, COALESCE(e.prev_event_id, 0)
		FROM kv_latest l
		JOIN kv_events e ON l.event_id = e.event_id
		WHERE l.key = ANY($1::bytea[])
	`, ByteaArray(keys))
	if err != nil {
		return nil, fmt.Errorf("failed to batch get latest events: %w", err)
	}
	defer rows.Close()

	result := make(map[string]*Event, len(keys))
	for rows.Next() {
		event := &Event{}
		err := rows.Scan(&event.EventID, &event.Revision, &event.Key, &event.Value,
			&event.EventType, &event.LeaseID, &event.CreateRevision, &event.ModRevision, &event.Version, &event.PrevEventID)
		if err != nil {
			return nil, fmt.Errorf("failed to scan event row: %w", err)
		}
		if event.EventType != EventTypeDelete {
			result[string(event.Key)] = event
		}
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("batch get latest events row iteration error: %w", err)
	}

	return result, nil
}

// BatchGetLatestEventIDs returns event_ids for keys from kv_latest only.
func (t *PipelinedTxn) BatchGetLatestEventIDs(ctx context.Context, keys [][]byte) (map[string]int64, error) {
	if len(keys) == 0 {
		return make(map[string]int64), nil
	}

	rows, err := t.conn.Query(ctx, `
		SELECT key, event_id FROM kv_latest WHERE key = ANY($1::bytea[])
	`, ByteaArray(keys))
	if err != nil {
		return nil, fmt.Errorf("failed to batch get latest event IDs: %w", err)
	}
	defer rows.Close()

	result := make(map[string]int64, len(keys))
	for rows.Next() {
		var key []byte
		var eventID int64
		if err := rows.Scan(&key, &eventID); err != nil {
			return nil, fmt.Errorf("failed to scan latest event ID row: %w", err)
		}
		result[string(key)] = eventID
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("batch get latest event IDs row iteration error: %w", err)
	}

	return result, nil
}

// BatchGetEventsByIDs fetches events by their event_ids from kv_events.
func (t *PipelinedTxn) BatchGetEventsByIDs(ctx context.Context, eventIDs []int64) (map[int64]*Event, error) {
	if len(eventIDs) == 0 {
		return make(map[int64]*Event), nil
	}

	rows, err := t.conn.Query(ctx, `
		SELECT event_id, revision, key, value, event_type,
		       COALESCE(lease_id, 0), create_revision, mod_revision, version, COALESCE(prev_event_id, 0)
		FROM kv_events WHERE event_id = ANY($1::bigint[])
	`, eventIDs)
	if err != nil {
		return nil, fmt.Errorf("failed to batch get events by IDs: %w", err)
	}
	defer rows.Close()

	result := make(map[int64]*Event, len(eventIDs))
	for rows.Next() {
		event := &Event{}
		err := rows.Scan(&event.EventID, &event.Revision, &event.Key, &event.Value,
			&event.EventType, &event.LeaseID, &event.CreateRevision, &event.ModRevision, &event.Version, &event.PrevEventID)
		if err != nil {
			return nil, fmt.Errorf("failed to scan event row: %w", err)
		}
		result[event.EventID] = event
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("batch get events by IDs row iteration error: %w", err)
	}

	return result, nil
}

// BatchGetLatestMetadata retrieves metadata (without values) for multiple keys
// using a single join query. This is the fast path for prefetch when PrevKv is
// not needed, avoiding the overhead of transferring large values.
func (t *PipelinedTxn) BatchGetLatestMetadata(ctx context.Context, keys [][]byte) (map[string]*backend.EventMetadata, error) {
	if len(keys) == 0 {
		return make(map[string]*backend.EventMetadata), nil
	}

	rows, err := t.conn.Query(ctx, `
		SELECT l.key, e.event_id, e.create_revision, e.mod_revision, e.version,
		       COALESCE(e.lease_id, 0), e.event_type
		FROM kv_latest l
		JOIN kv_events e ON l.event_id = e.event_id
		WHERE l.key = ANY($1::bytea[])
	`, ByteaArray(keys))
	if err != nil {
		return nil, fmt.Errorf("failed to batch get latest metadata: %w", err)
	}
	defer rows.Close()

	result := make(map[string]*backend.EventMetadata, len(keys))
	for rows.Next() {
		var key []byte
		meta := &backend.EventMetadata{}
		if err := rows.Scan(&key, &meta.EventID, &meta.CreateRevision, &meta.ModRevision,
			&meta.Version, &meta.LeaseID, &meta.EventType); err != nil {
			return nil, fmt.Errorf("failed to scan latest metadata row: %w", err)
		}
		result[string(key)] = meta
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("batch get latest metadata row iteration error: %w", err)
	}

	return result, nil
}

// GetLatestEventID returns the event_id for a key from kv_latest only (no JOIN).
// Returns event_id, found, error.
func (t *PipelinedTxn) GetLatestEventID(ctx context.Context, key []byte) (int64, bool, error) {
	var eventID int64
	err := t.conn.QueryRow(ctx, `
		SELECT event_id FROM kv_latest WHERE key = $1
	`, key).Scan(&eventID)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf("failed to get latest event ID: %w", err)
	}
	return eventID, true, nil
}

// RangeLatestEventIDs returns key/event_id pairs from kv_latest for the given range (no JOIN).
// Returns entries in key order.
func (t *PipelinedTxn) RangeLatestEventIDs(ctx context.Context, startKey, endKey []byte, limit int) ([]LatestEntry, error) {
	var rows pgx.Rows
	var err error

	if len(endKey) == 0 {
		if limit > 0 {
			rows, err = t.conn.Query(ctx, `
				SELECT key, event_id FROM kv_latest
				WHERE key >= $1
				ORDER BY key
				LIMIT $2
			`, startKey, limit)
		} else {
			rows, err = t.conn.Query(ctx, `
				SELECT key, event_id FROM kv_latest
				WHERE key >= $1
				ORDER BY key
			`, startKey)
		}
	} else {
		if limit > 0 {
			rows, err = t.conn.Query(ctx, `
				SELECT key, event_id FROM kv_latest
				WHERE key >= $1 AND key < $2
				ORDER BY key
				LIMIT $3
			`, startKey, endKey, limit)
		} else {
			rows, err = t.conn.Query(ctx, `
				SELECT key, event_id FROM kv_latest
				WHERE key >= $1 AND key < $2
				ORDER BY key
			`, startKey, endKey)
		}
	}

	if err != nil {
		return nil, fmt.Errorf("failed to range latest event IDs: %w", err)
	}
	defer rows.Close()

	var entries []LatestEntry
	for rows.Next() {
		var entry LatestEntry
		if err := rows.Scan(&entry.Key, &entry.EventID); err != nil {
			return nil, fmt.Errorf("failed to scan latest entry: %w", err)
		}
		entries = append(entries, entry)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("range latest event IDs row iteration error: %w", err)
	}

	return entries, nil
}

// PutEvent inserts a put event into kv_events and updates kv_latest.
// For PipelinedTxn, this should not be called - use batch queries instead.
func (t *PipelinedTxn) PutEvent(ctx context.Context, revision int64, key, value []byte,
	leaseID int64, createRevision, modRevision, version int64) (int64, error) {
	// Insert event into kv_events
	var eventID int64
	err := t.conn.QueryRow(ctx, `
		INSERT INTO kv_events (revision, key, value, event_type, lease_id, create_revision, mod_revision, version, prev_event_id)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 0)
		RETURNING event_id
	`, revision, key, value, EventTypePut, leaseID, createRevision, modRevision, version).Scan(&eventID)
	if err != nil {
		return 0, fmt.Errorf("failed to insert put event: %w", err)
	}

	// Upsert into kv_latest
	_, err = t.conn.Exec(ctx, `
		INSERT INTO kv_latest (key, event_id, revision)
		VALUES ($1, $2, $3)
		ON CONFLICT (key)
		DO UPDATE SET event_id = EXCLUDED.event_id, revision = EXCLUDED.revision
	`, key, eventID, revision)
	if err != nil {
		return 0, fmt.Errorf("failed to upsert kv_latest: %w", err)
	}

	// If lease attached, insert into kv_key_leases
	if leaseID != 0 {
		_, err = t.conn.Exec(ctx, `
			INSERT INTO kv_key_leases (lease_id, key)
			VALUES ($1, $2)
			ON CONFLICT DO NOTHING
		`, leaseID, key)
		if err != nil {
			return 0, fmt.Errorf("failed to insert kv_key_leases: %w", err)
		}
	}

	return eventID, nil
}

// DeleteEvent inserts a delete event into kv_events and updates kv_latest.
// For PipelinedTxn, this should not be called - use batch queries instead.
func (t *PipelinedTxn) DeleteEvent(ctx context.Context, revision int64, key []byte,
	createRevision, modRevision, version int64, leaseID int64) (int64, error) {
	// Insert delete event into kv_events (tombstone)
	var eventID int64
	err := t.conn.QueryRow(ctx, `
		INSERT INTO kv_events (revision, key, value, event_type, lease_id, create_revision, mod_revision, version, prev_event_id)
		VALUES ($1, $2, NULL, $3, $4, $5, $6, $7, 0)
		RETURNING event_id
	`, revision, key, EventTypeDelete, leaseID, createRevision, modRevision, version).Scan(&eventID)
	if err != nil {
		return 0, fmt.Errorf("failed to insert delete event: %w", err)
	}

	// Update kv_latest to point at delete event
	_, err = t.conn.Exec(ctx, `
		INSERT INTO kv_latest (key, event_id, revision)
		VALUES ($1, $2, $3)
		ON CONFLICT (key)
		DO UPDATE SET event_id = EXCLUDED.event_id, revision = EXCLUDED.revision
	`, key, eventID, revision)
	if err != nil {
		return 0, fmt.Errorf("failed to update kv_latest for delete: %w", err)
	}

	// Remove from kv_key_leases if lease was attached
	if leaseID != 0 {
		_, err = t.conn.Exec(ctx, `
			DELETE FROM kv_key_leases WHERE lease_id = $1 AND key = $2
		`, leaseID, key)
		if err != nil {
			return 0, fmt.Errorf("failed to delete from kv_key_leases: %w", err)
		}
	}

	return eventID, nil
}

// GetLeaseNew retrieves lease information from kv_leases table.
func (t *PipelinedTxn) GetLeaseNew(ctx context.Context, leaseID int64) (*LeaseEntry, error) {
	var lease LeaseEntry
	err := t.conn.QueryRow(ctx, `
		SELECT lease_id, ttl_seconds, expires_at
		FROM kv_leases
		WHERE lease_id = $1
	`, leaseID).Scan(&lease.LeaseID, &lease.TTLSeconds, &lease.ExpiresAt)

	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("failed to get lease: %w", err)
	}

	return &lease, nil
}

// GrantLease creates a new lease in kv_leases.
func (t *PipelinedTxn) GrantLease(ctx context.Context, leaseID int64, ttlSeconds int32) error {
	expiresAt := time.Now().Add(time.Duration(ttlSeconds) * time.Second)

	_, err := t.conn.Exec(ctx, `
		INSERT INTO kv_leases (lease_id, ttl_seconds, expires_at)
		VALUES ($1, $2, $3)
	`, leaseID, ttlSeconds, expiresAt)
	if err != nil {
		return fmt.Errorf("failed to grant lease: %w", err)
	}

	return nil
}

// KeepaliveLeaseNew extends a lease by updating its expires_at.
func (t *PipelinedTxn) KeepaliveLeaseNew(ctx context.Context, leaseID int64) error {
	result, err := t.conn.Exec(ctx, `
		UPDATE kv_leases
		SET expires_at = now() + interval '1 second' * ttl_seconds
		WHERE lease_id = $1
	`, leaseID)
	if err != nil {
		return fmt.Errorf("failed to keepalive lease: %w", err)
	}

	if result.RowsAffected() == 0 {
		return fmt.Errorf("lease not found: %d", leaseID)
	}

	return nil
}

// DeleteLease deletes a lease from kv_leases.
func (t *PipelinedTxn) DeleteLease(ctx context.Context, leaseID int64) error {
	_, err := t.conn.Exec(ctx, `DELETE FROM kv_leases WHERE lease_id = $1`, leaseID)
	if err != nil {
		return fmt.Errorf("failed to delete lease: %w", err)
	}
	return nil
}

// GetKeysForLease returns all keys attached to a lease.
func (t *PipelinedTxn) GetKeysForLease(ctx context.Context, leaseID int64) ([][]byte, error) {
	rows, err := t.conn.Query(ctx, `SELECT key FROM kv_key_leases WHERE lease_id = $1`, leaseID)
	if err != nil {
		return nil, fmt.Errorf("failed to query keys for lease: %w", err)
	}
	defer rows.Close()

	var keys [][]byte
	for rows.Next() {
		var key []byte
		if err := rows.Scan(&key); err != nil {
			return nil, fmt.Errorf("failed to scan key: %w", err)
		}
		keys = append(keys, key)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("keys for lease iteration error: %w", err)
	}

	return keys, nil
}

// InsertWatchIndex inserts a watch index entry for event delivery.
func (t *PipelinedTxn) InsertWatchIndex(ctx context.Context, entry *backend.WatchIndexEntry) error {
	_, err := t.conn.Exec(ctx, `
		INSERT INTO kv_watch_index
			(pattern_type, pattern_key, revision, sequence, event_key, event_type,
			 event_value, create_revision, mod_revision, version, lease_id, event_id, prev_event_id)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
	`, entry.PatternType, entry.PatternKey, entry.Revision, entry.Sequence,
		entry.EventKey, entry.EventType, entry.EventValue, entry.CreateRevision,
		entry.ModRevision, entry.Version, entry.LeaseID, entry.EventID, entry.PrevEventID)
	if err != nil {
		return fmt.Errorf("failed to insert watch index entry: %w", err)
	}
	return nil
}

// GetNextWatchSequence returns the next sequence number for a pattern and atomically increments it.
func (t *PipelinedTxn) GetNextWatchSequence(ctx context.Context, patternType backend.WatchPatternType, patternKey []byte) (int64, error) {
	var seq int64
	err := t.conn.QueryRow(ctx, `
		INSERT INTO kv_watch_sequences (pattern_type, pattern_key, next_sequence)
		VALUES ($1, $2, 1)
		ON CONFLICT (pattern_type, pattern_key)
		DO UPDATE SET next_sequence = kv_watch_sequences.next_sequence + 1
		RETURNING next_sequence
	`, patternType, patternKey).Scan(&seq)
	if err != nil {
		return 0, fmt.Errorf("failed to get next watch sequence: %w", err)
	}
	return seq, nil
}

// RegisterWatchPattern registers a watch pattern for cluster visibility.
func (t *PipelinedTxn) RegisterWatchPattern(ctx context.Context, patternType backend.WatchPatternType, patternKey []byte, instanceID string) error {
	_, err := t.conn.Exec(ctx, `
		INSERT INTO kv_watch_registry (pattern_type, pattern_key, instance_id, heartbeat_at)
		VALUES ($1, $2, $3, now())
		ON CONFLICT (pattern_type, pattern_key, instance_id)
		DO UPDATE SET heartbeat_at = now()
	`, patternType, patternKey, instanceID)
	if err != nil {
		return fmt.Errorf("failed to register watch pattern: %w", err)
	}
	return nil
}

// UnregisterWatchPattern removes a watch pattern registration.
func (t *PipelinedTxn) UnregisterWatchPattern(ctx context.Context, patternType backend.WatchPatternType, patternKey []byte, instanceID string) error {
	_, err := t.conn.Exec(ctx, `
		DELETE FROM kv_watch_registry
		WHERE pattern_type = $1 AND pattern_key = $2 AND instance_id = $3
	`, patternType, patternKey, instanceID)
	if err != nil {
		return fmt.Errorf("failed to unregister watch pattern: %w", err)
	}
	return nil
}

// CleanupStaleWatchPatterns removes patterns with heartbeat older than the given time.
// Returns the number of patterns removed.
func (t *PipelinedTxn) CleanupStaleWatchPatterns(ctx context.Context, olderThan time.Time) (int64, error) {
	result, err := t.conn.Exec(ctx, `
		DELETE FROM kv_watch_registry WHERE heartbeat_at < $1
	`, olderThan)
	if err != nil {
		return 0, fmt.Errorf("failed to cleanup stale watch patterns: %w", err)
	}
	return result.RowsAffected(), nil
}

// DeleteWatchIndexByRevision deletes all watch index entries with revision < maxRevision.
func (t *PipelinedTxn) DeleteWatchIndexByRevision(ctx context.Context, maxRevision int64) (int64, error) {
	result, err := t.conn.Exec(ctx, `
		DELETE FROM kv_watch_index WHERE revision < $1
	`, maxRevision)
	if err != nil {
		return 0, fmt.Errorf("failed to delete watch index entries: %w", err)
	}
	return result.RowsAffected(), nil
}

// GetCompactedRevision retrieves the compacted revision from storage.
func (t *PipelinedTxn) GetCompactedRevision(ctx context.Context) (int64, error) {
	var revision int64
	err := t.conn.QueryRow(ctx, `
		SELECT compacted_revision FROM kv_compaction WHERE id = 1
	`).Scan(&revision)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("failed to get compacted revision: %w", err)
	}
	return revision, nil
}

// SetCompactedRevision updates the compacted revision in storage.
func (t *PipelinedTxn) SetCompactedRevision(ctx context.Context, revision int64) error {
	_, err := t.conn.Exec(ctx, `
		INSERT INTO kv_compaction (id, compacted_revision, updated_at)
		VALUES (1, $1, now())
		ON CONFLICT (id) DO UPDATE SET compacted_revision = $1, updated_at = now()
	`, revision)
	if err != nil {
		return fmt.Errorf("failed to set compacted revision: %w", err)
	}
	return nil
}

// CommitBatch atomically commits a batch of events, watch indexes, and lease operations.
// For PipelinedTxn, this includes BEGIN/COMMIT in the batch for single round-trip.
// The partitionRecoveryFn is called if a partition error is detected, allowing the caller
// to create missing partitions before retrying.
func (t *PipelinedTxn) CommitBatch(ctx context.Context, req *backend.CommitBatchRequest) (*backend.CommitBatchResult, error) {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.committed {
		return nil, fmt.Errorf("transaction already committed")
	}

	if req == nil || req.IsEmpty() {
		// Nothing to do, just mark as committed and release
		t.committed = true
		return &backend.CommitBatchResult{}, nil
	}

	batch := &pgx.Batch{}
	var maxRevision int64

	// Add BEGIN to batch - reduces 3 round-trips to 1
	batch.Queue("BEGIN")

	// Add event inserts (puts and deletes)
	for _, ev := range req.Events {
		if ev.Revision > maxRevision {
			maxRevision = ev.Revision
		}

		var eventType backend.EventType
		if ev.IsDelete {
			eventType = backend.EventTypeDelete
		} else {
			eventType = backend.EventTypePut
		}

		// CTE to insert into kv_events and update kv_latest atomically
		batch.Queue(`
			WITH inserted AS (
				INSERT INTO kv_events (revision, key, value, event_type, lease_id, create_revision, mod_revision, version, prev_event_id)
				VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
				RETURNING event_id
			)
			INSERT INTO kv_latest (key, event_id, revision)
			SELECT $2, event_id, $1 FROM inserted
			ON CONFLICT (key) DO UPDATE SET event_id = EXCLUDED.event_id, revision = EXCLUDED.revision
			RETURNING event_id
		`, ev.Revision, ev.Key, ev.Value, eventType,
			ev.LeaseID, ev.CreateRevision, ev.ModRevision, ev.Version, ev.PrevEventID)

		// If lease attached, insert into kv_key_leases
		if ev.LeaseID != 0 {
			batch.Queue(`INSERT INTO kv_key_leases (lease_id, key) VALUES ($1, $2) ON CONFLICT DO NOTHING`,
				ev.LeaseID, ev.Key)
		}
	}

	// Add watch index writes
	for _, w := range req.WatchIndexes {
		batch.Queue(`
			INSERT INTO kv_watch_index
				(pattern_type, pattern_key, revision, sequence, event_key, event_type,
				 event_value, create_revision, mod_revision, version, lease_id, event_id, prev_event_id)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
		`, w.PatternType, w.PatternKey, w.Revision, w.Sequence, w.EventKey, w.EventType,
			w.EventValue, w.CreateRevision, w.ModRevision, w.Version, w.LeaseID, w.EventID, w.PrevEventID)
	}

	// Add lease grants
	for _, grant := range req.LeaseGrants {
		expiresAt := time.Now().Add(time.Duration(grant.TTLSeconds) * time.Second)
		batch.Queue(`INSERT INTO kv_leases (lease_id, ttl_seconds, expires_at) VALUES ($1, $2, $3)`,
			grant.LeaseID, grant.TTLSeconds, expiresAt)
	}

	// Add lease keepalives
	for _, leaseID := range req.LeaseKeepalives {
		batch.Queue(`UPDATE kv_leases SET expires_at = now() + interval '1 second' * ttl_seconds WHERE lease_id = $1`, leaseID)
	}

	// Add lease deletes
	for _, leaseID := range req.LeaseDeletes {
		batch.Queue(`DELETE FROM kv_leases WHERE lease_id = $1`, leaseID)
	}

	// Add COMMIT to batch - completes the transaction in same round-trip
	batch.Queue("COMMIT")

	// Send the batch
	results := t.conn.SendBatch(ctx, batch)

	// Process BEGIN result
	if _, err := results.Exec(); err != nil {
		results.Close()
		return nil, fmt.Errorf("BEGIN failed: %w", err)
	}

	// Process results and collect event IDs
	eventIDs := make([]int64, 0, len(req.Events))

	for _, ev := range req.Events {
		rows, err := results.Query()
		if err != nil {
			results.Close()
			// Return the error - caller can check backend.IsPartitionError and handle recovery
			return nil, fmt.Errorf("failed to execute batched event: %w", err)
		}
		if rows.Next() {
			var eventID int64
			if err := rows.Scan(&eventID); err != nil {
				rows.Close()
				results.Close()
				return nil, fmt.Errorf("failed to scan event_id: %w", err)
			}
			eventIDs = append(eventIDs, eventID)
		}
		rows.Close()

		// Process lease mapping insert result if lease was attached
		if ev.LeaseID != 0 {
			if _, err := results.Exec(); err != nil {
				results.Close()
				return nil, fmt.Errorf("failed to insert lease mapping: %w", err)
			}
		}
	}

	// Process watch index write results
	for range req.WatchIndexes {
		if _, err := results.Exec(); err != nil {
			results.Close()
			return nil, fmt.Errorf("watch index write failed: %w", err)
		}
	}

	// Process lease operation results
	for range req.LeaseGrants {
		if _, err := results.Exec(); err != nil {
			results.Close()
			return nil, fmt.Errorf("lease grant failed: %w", err)
		}
	}
	for range req.LeaseKeepalives {
		if _, err := results.Exec(); err != nil {
			results.Close()
			return nil, fmt.Errorf("lease keepalive failed: %w", err)
		}
	}
	for range req.LeaseDeletes {
		if _, err := results.Exec(); err != nil {
			results.Close()
			return nil, fmt.Errorf("lease delete failed: %w", err)
		}
	}

	// Process COMMIT result
	if _, err := results.Exec(); err != nil {
		results.Close()
		return nil, fmt.Errorf("COMMIT failed: %w", err)
	}

	results.Close()
	t.committed = true

	return &backend.CommitBatchResult{
		EventIDs:    eventIDs,
		MaxRevision: maxRevision,
	}, nil
}

// Ensure PipelinedTxn implements PostgresTxn and backend.PipelinedTxn
var _ PostgresTxn = (*PipelinedTxn)(nil)
var _ backend.PipelinedTxn = (*PipelinedTxn)(nil)

// Ensure Backend implements backend.PipelinedBackend and backend.StatelessSnapshotBackend
var _ backend.PipelinedBackend = (*Backend)(nil)
var _ backend.StatelessSnapshotBackend = (*Backend)(nil)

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

// SyncEventIDSequence resets the kv_events_event_id_seq sequence to match
// the current MAX(event_id) in the table. This should be called at startup
// to handle cases where the sequence state doesn't match the data (e.g.,
// after compaction, restore, or crash recovery).
func (b *Backend) SyncEventIDSequence(ctx context.Context) error {
	// Use GREATEST to ensure minimum value of 1 (PostgreSQL sequences don't allow 0).
	// Use setval(seq, val, is_called) where is_called=false when table is empty
	// so the next nextval() returns 1 (not 2).
	_, err := b.pool.Exec(ctx, `
		SELECT setval('kv_events_event_id_seq',
			GREATEST(COALESCE(MAX(event_id), 0), 1),
			COALESCE(MAX(event_id), 0) > 0)
		FROM kv_events
	`)
	return err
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
		} else if mp.MinEventID != actual.MinEventID || mp.MaxEventID != actual.MaxEventID {
			// Metadata has wrong boundaries - update to match actual
			logger.WarnContext(ctx, "Fixing partition metadata boundaries",
				"name", mp.Name,
				"old_min", mp.MinEventID, "old_max", mp.MaxEventID,
				"new_min", actual.MinEventID, "new_max", actual.MaxEventID)
			_, err := b.pool.Exec(ctx, `
				UPDATE kv_partitions SET min_event_id = $2, max_event_id = $3 WHERE partition_name = $1
			`, mp.Name, actual.MinEventID, actual.MaxEventID)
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
			"min_event_id", actual.MinEventID,
			"max_event_id", actual.MaxEventID)

		_, err := b.pool.Exec(ctx, `
			INSERT INTO kv_partitions (partition_name, min_event_id, max_event_id)
			VALUES ($1, $2, $3)
			ON CONFLICT (partition_name) DO NOTHING
		`, name, actual.MinEventID, actual.MaxEventID)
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
	case <-time.After(closePoolTimeout):
		// Pools didn't close in time, but we've already cancelled
		// the context so operations will fail. Just continue.
	}
	return nil
}

// PostgresTxn extends backend.Txn with postgres-specific optimizations for the
// kv_events/kv_latest tables. Server layer can type-assert to this interface
// to use postgres-native operations that bypass the legacy kv table.
type PostgresTxn interface {
	backend.Txn

	// Write path - inserts into kv_events and updates kv_latest
	PutEvent(ctx context.Context, revision int64, key, value []byte,
		leaseID int64, createRev, modRev, version int64) (int64, error)
	DeleteEvent(ctx context.Context, revision int64, key []byte,
		createRev, modRev, version int64, leaseID int64) (int64, error)

	// Read path - joins kv_latest with kv_events
	GetLatestEvent(ctx context.Context, key []byte) (*Event, error)
	BatchGetLatestEvents(ctx context.Context, keys [][]byte) (map[string]*Event, error)

	// Split read path for caching - separate queries on kv_latest and kv_events
	GetLatestEventID(ctx context.Context, key []byte) (int64, bool, error)
	RangeLatestEventIDs(ctx context.Context, startKey, endKey []byte, limit int) ([]LatestEntry, error)
	BatchGetLatestEventIDs(ctx context.Context, keys [][]byte) (map[string]int64, error)
	BatchGetEventsByIDs(ctx context.Context, eventIDs []int64) (map[int64]*Event, error)

	// Batch operations - sends multiple queries in a single round-trip
	SendBatch(ctx context.Context, batch *pgx.Batch) pgx.BatchResults
}

// Ensure Transaction implements PostgresTxn
var _ PostgresTxn = (*Transaction)(nil)
var _ backend.Txn = (*Transaction)(nil)

// Transaction implements the backend.Txn interface
type Transaction struct {
	tx        pgx.Tx
	ctx       context.Context // Context for cancellation
	mu        sync.RWMutex
	committed bool
}

// Commit commits the transaction.
func (t *Transaction) Commit(ctx context.Context) error {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.committed {
		return fmt.Errorf("transaction already committed")
	}

	if err := t.tx.Commit(ctx); err != nil {
		return fmt.Errorf("failed to commit transaction: %w", err)
	}

	t.committed = true
	return nil
}

// Rollback discards all buffered writes
func (t *Transaction) Rollback() error {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.committed {
		return nil // Already committed, nothing to rollback
	}

	return t.tx.Rollback(t.ctx)
}

// SendBatch sends a batch of queries to the database in a single round-trip.
// This is used for high-throughput scenarios where many events need to be written.
func (t *Transaction) SendBatch(ctx context.Context, batch *pgx.Batch) pgx.BatchResults {
	return t.tx.SendBatch(ctx, batch)
}

// GetLatestEvent retrieves the latest event for a key by joining kv_latest with kv_events.
// Returns nil if the key doesn't exist or is a tombstone (deleted).
// This is a postgres-native operation that bypasses the legacy kv table.
func (t *Transaction) GetLatestEvent(ctx context.Context, key []byte) (*Event, error) {
	var event Event
	err := t.tx.QueryRow(ctx, `
		SELECT e.event_id, e.revision, e.key, e.value, e.event_type,
		       COALESCE(e.lease_id, 0), e.create_revision, e.mod_revision, e.version, COALESCE(e.prev_event_id, 0)
		FROM kv_latest l
		JOIN kv_events e ON l.event_id = e.event_id
		WHERE l.key = $1
	`, key).Scan(&event.EventID, &event.Revision, &event.Key, &event.Value,
		&event.EventType, &event.LeaseID, &event.CreateRevision, &event.ModRevision, &event.Version, &event.PrevEventID)

	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil // Key doesn't exist
	}
	if err != nil {
		return nil, fmt.Errorf("failed to get latest event: %w", err)
	}

	// Return nil if it's a tombstone (delete event)
	if event.EventType == EventTypeDelete {
		return nil, nil
	}

	return &event, nil
}

// BatchGetLatestEvents retrieves the latest events for multiple keys in a single query.
// Returns a map of key strings to events. Keys that don't exist or are tombstones
// are not included in the result map.
// This is a postgres-native operation that bypasses the legacy kv table.
func (t *Transaction) BatchGetLatestEvents(ctx context.Context, keys [][]byte) (map[string]*Event, error) {
	if len(keys) == 0 {
		return make(map[string]*Event), nil
	}

	rows, err := t.tx.Query(ctx, `
		SELECT e.event_id, e.revision, e.key, e.value, e.event_type,
		       COALESCE(e.lease_id, 0), e.create_revision, e.mod_revision, e.version, COALESCE(e.prev_event_id, 0)
		FROM kv_latest l
		JOIN kv_events e ON l.event_id = e.event_id
		WHERE l.key = ANY($1::bytea[])
	`, ByteaArray(keys))
	if err != nil {
		return nil, fmt.Errorf("failed to batch get latest events: %w", err)
	}
	defer rows.Close()

	result := make(map[string]*Event, len(keys))
	for rows.Next() {
		event := &Event{}
		err := rows.Scan(&event.EventID, &event.Revision, &event.Key, &event.Value,
			&event.EventType, &event.LeaseID, &event.CreateRevision, &event.ModRevision, &event.Version, &event.PrevEventID)
		if err != nil {
			return nil, fmt.Errorf("failed to scan event row: %w", err)
		}
		// Skip tombstones (deleted keys)
		if event.EventType != EventTypeDelete {
			result[string(event.Key)] = event
		}
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("batch get latest events row iteration error: %w", err)
	}

	return result, nil
}

// BatchGetLatestEventIDs returns event_ids for keys from kv_latest only (no JOIN).
// This is used for the split query approach where events can be cached by event_id.
func (t *Transaction) BatchGetLatestEventIDs(ctx context.Context, keys [][]byte) (map[string]int64, error) {
	if len(keys) == 0 {
		return make(map[string]int64), nil
	}

	rows, err := t.tx.Query(ctx, `
		SELECT key, event_id FROM kv_latest WHERE key = ANY($1::bytea[])
	`, ByteaArray(keys))
	if err != nil {
		return nil, fmt.Errorf("failed to batch get latest event IDs: %w", err)
	}
	defer rows.Close()

	result := make(map[string]int64, len(keys))
	for rows.Next() {
		var key []byte
		var eventID int64
		if err := rows.Scan(&key, &eventID); err != nil {
			return nil, fmt.Errorf("failed to scan latest event ID row: %w", err)
		}
		result[string(key)] = eventID
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("batch get latest event IDs row iteration error: %w", err)
	}

	return result, nil
}

// BatchGetEventsByIDs fetches events by their event_ids from kv_events.
// This is used for the split query approach where events can be cached by event_id.
func (t *Transaction) BatchGetEventsByIDs(ctx context.Context, eventIDs []int64) (map[int64]*Event, error) {
	if len(eventIDs) == 0 {
		return make(map[int64]*Event), nil
	}

	rows, err := t.tx.Query(ctx, `
		SELECT event_id, revision, key, value, event_type,
		       COALESCE(lease_id, 0), create_revision, mod_revision, version, COALESCE(prev_event_id, 0)
		FROM kv_events WHERE event_id = ANY($1::bigint[])
	`, eventIDs)
	if err != nil {
		return nil, fmt.Errorf("failed to batch get events by IDs: %w", err)
	}
	defer rows.Close()

	result := make(map[int64]*Event, len(eventIDs))
	for rows.Next() {
		event := &Event{}
		err := rows.Scan(&event.EventID, &event.Revision, &event.Key, &event.Value,
			&event.EventType, &event.LeaseID, &event.CreateRevision, &event.ModRevision, &event.Version, &event.PrevEventID)
		if err != nil {
			return nil, fmt.Errorf("failed to scan event row: %w", err)
		}
		result[event.EventID] = event
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("batch get events by IDs row iteration error: %w", err)
	}

	return result, nil
}

// BatchGetLatestMetadata retrieves metadata (without values) for multiple keys
// using a single join query. This is the fast path for prefetch when PrevKv is
// not needed, avoiding the overhead of transferring large values.
func (t *Transaction) BatchGetLatestMetadata(ctx context.Context, keys [][]byte) (map[string]*backend.EventMetadata, error) {
	if len(keys) == 0 {
		return make(map[string]*backend.EventMetadata), nil
	}

	rows, err := t.tx.Query(ctx, `
		SELECT l.key, e.event_id, e.create_revision, e.mod_revision, e.version,
		       COALESCE(e.lease_id, 0), e.event_type
		FROM kv_latest l
		JOIN kv_events e ON l.event_id = e.event_id
		WHERE l.key = ANY($1::bytea[])
	`, ByteaArray(keys))
	if err != nil {
		return nil, fmt.Errorf("failed to batch get latest metadata: %w", err)
	}
	defer rows.Close()

	result := make(map[string]*backend.EventMetadata, len(keys))
	for rows.Next() {
		var key []byte
		meta := &backend.EventMetadata{}
		if err := rows.Scan(&key, &meta.EventID, &meta.CreateRevision, &meta.ModRevision,
			&meta.Version, &meta.LeaseID, &meta.EventType); err != nil {
			return nil, fmt.Errorf("failed to scan latest metadata row: %w", err)
		}
		result[string(key)] = meta
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("batch get latest metadata row iteration error: %w", err)
	}

	return result, nil
}

// GetLatestEventID returns the event_id for a key from kv_latest only (no JOIN).
// Returns event_id, found, error.
func (t *Transaction) GetLatestEventID(ctx context.Context, key []byte) (int64, bool, error) {
	var eventID int64
	err := t.tx.QueryRow(ctx, `
		SELECT event_id FROM kv_latest WHERE key = $1
	`, key).Scan(&eventID)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf("failed to get latest event ID: %w", err)
	}
	return eventID, true, nil
}

// RangeLatestEventIDs returns key/event_id pairs from kv_latest for the given range (no JOIN).
// Returns entries in key order.
func (t *Transaction) RangeLatestEventIDs(ctx context.Context, startKey, endKey []byte, limit int) ([]LatestEntry, error) {
	var rows pgx.Rows
	var err error

	if len(endKey) == 0 {
		if limit > 0 {
			rows, err = t.tx.Query(ctx, `
				SELECT key, event_id FROM kv_latest
				WHERE key >= $1
				ORDER BY key
				LIMIT $2
			`, startKey, limit)
		} else {
			rows, err = t.tx.Query(ctx, `
				SELECT key, event_id FROM kv_latest
				WHERE key >= $1
				ORDER BY key
			`, startKey)
		}
	} else {
		if limit > 0 {
			rows, err = t.tx.Query(ctx, `
				SELECT key, event_id FROM kv_latest
				WHERE key >= $1 AND key < $2
				ORDER BY key
				LIMIT $3
			`, startKey, endKey, limit)
		} else {
			rows, err = t.tx.Query(ctx, `
				SELECT key, event_id FROM kv_latest
				WHERE key >= $1 AND key < $2
				ORDER BY key
			`, startKey, endKey)
		}
	}

	if err != nil {
		return nil, fmt.Errorf("failed to range latest event IDs: %w", err)
	}
	defer rows.Close()

	var entries []LatestEntry
	for rows.Next() {
		var entry LatestEntry
		if err := rows.Scan(&entry.Key, &entry.EventID); err != nil {
			return nil, fmt.Errorf("failed to scan latest entry: %w", err)
		}
		entries = append(entries, entry)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("range latest event IDs row iteration error: %w", err)
	}

	return entries, nil
}

// InsertWatchIndex inserts a watch index entry for event delivery.
func (t *Transaction) InsertWatchIndex(ctx context.Context, entry *backend.WatchIndexEntry) error {
	_, err := t.tx.Exec(ctx, `
		INSERT INTO kv_watch_index
			(pattern_type, pattern_key, revision, sequence, event_key, event_type,
			 event_value, create_revision, mod_revision, version, lease_id, event_id, prev_event_id)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
	`, entry.PatternType, entry.PatternKey, entry.Revision, entry.Sequence,
		entry.EventKey, entry.EventType, entry.EventValue, entry.CreateRevision,
		entry.ModRevision, entry.Version, entry.LeaseID, entry.EventID, entry.PrevEventID)
	if err != nil {
		return fmt.Errorf("failed to insert watch index entry: %w", err)
	}
	return nil
}

// GetNextWatchSequence returns the next sequence number for a pattern and atomically increments it.
func (t *Transaction) GetNextWatchSequence(ctx context.Context, patternType backend.WatchPatternType, patternKey []byte) (int64, error) {
	var seq int64
	err := t.tx.QueryRow(ctx, `
		INSERT INTO kv_watch_sequences (pattern_type, pattern_key, next_sequence)
		VALUES ($1, $2, 1)
		ON CONFLICT (pattern_type, pattern_key)
		DO UPDATE SET next_sequence = kv_watch_sequences.next_sequence + 1
		RETURNING next_sequence
	`, patternType, patternKey).Scan(&seq)
	if err != nil {
		return 0, fmt.Errorf("failed to get next watch sequence: %w", err)
	}
	return seq, nil
}

// RegisterWatchPattern registers a watch pattern for cluster visibility.
func (t *Transaction) RegisterWatchPattern(ctx context.Context, patternType backend.WatchPatternType, patternKey []byte, instanceID string) error {
	_, err := t.tx.Exec(ctx, `
		INSERT INTO kv_watch_registry (pattern_type, pattern_key, instance_id, heartbeat_at)
		VALUES ($1, $2, $3, now())
		ON CONFLICT (pattern_type, pattern_key, instance_id)
		DO UPDATE SET heartbeat_at = now()
	`, patternType, patternKey, instanceID)
	if err != nil {
		return fmt.Errorf("failed to register watch pattern: %w", err)
	}
	return nil
}

// UnregisterWatchPattern removes a watch pattern registration.
func (t *Transaction) UnregisterWatchPattern(ctx context.Context, patternType backend.WatchPatternType, patternKey []byte, instanceID string) error {
	_, err := t.tx.Exec(ctx, `
		DELETE FROM kv_watch_registry
		WHERE pattern_type = $1 AND pattern_key = $2 AND instance_id = $3
	`, patternType, patternKey, instanceID)
	if err != nil {
		return fmt.Errorf("failed to unregister watch pattern: %w", err)
	}
	return nil
}

// CleanupStaleWatchPatterns removes patterns with heartbeat older than the given time.
// Returns the number of patterns removed.
func (t *Transaction) CleanupStaleWatchPatterns(ctx context.Context, olderThan time.Time) (int64, error) {
	result, err := t.tx.Exec(ctx, `
		DELETE FROM kv_watch_registry WHERE heartbeat_at < $1
	`, olderThan)
	if err != nil {
		return 0, fmt.Errorf("failed to cleanup stale watch patterns: %w", err)
	}
	return result.RowsAffected(), nil
}

// DeleteWatchIndexByRevision deletes all watch index entries with revision < maxRevision.
func (t *Transaction) DeleteWatchIndexByRevision(ctx context.Context, maxRevision int64) (int64, error) {
	result, err := t.tx.Exec(ctx, `
		DELETE FROM kv_watch_index WHERE revision < $1
	`, maxRevision)
	if err != nil {
		return 0, fmt.Errorf("failed to delete watch index entries: %w", err)
	}
	return result.RowsAffected(), nil
}

// GetCompactedRevision retrieves the compacted revision from storage.
func (t *Transaction) GetCompactedRevision(ctx context.Context) (int64, error) {
	var revision int64
	err := t.tx.QueryRow(ctx, `
		SELECT compacted_revision FROM kv_compaction WHERE id = 1
	`).Scan(&revision)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("failed to get compacted revision: %w", err)
	}
	return revision, nil
}

// SetCompactedRevision updates the compacted revision in storage.
func (t *Transaction) SetCompactedRevision(ctx context.Context, revision int64) error {
	_, err := t.tx.Exec(ctx, `
		INSERT INTO kv_compaction (id, compacted_revision, updated_at)
		VALUES (1, $1, now())
		ON CONFLICT (id) DO UPDATE SET compacted_revision = $1, updated_at = now()
	`, revision)
	if err != nil {
		return fmt.Errorf("failed to set compacted revision: %w", err)
	}
	return nil
}

// PostgresSnapshot extends backend.Snapshot with postgres-specific optimizations for the
// kv_events/kv_latest tables. Server layer can type-assert to this interface
// to use postgres-native operations that bypass the legacy kv table.
type PostgresSnapshot interface {
	backend.Snapshot

	// Read path - joins kv_latest with kv_events
	GetLatestEvent(ctx context.Context, key []byte) (*Event, error)
	BatchGetLatestEvents(ctx context.Context, keys [][]byte) (map[string]*Event, error)
	RangeLatestEvents(ctx context.Context, startKey, endKey []byte, limit int) ([]*Event, error)

	// Historical revision queries
	RangeEventsAtRevision(ctx context.Context, startKey, endKey []byte, revision int64, limit int) ([]*Event, error)
	GetEventsByRevisionRange(ctx context.Context, minRevision, maxRevision int64) ([]*Event, error)

	// Split read path for caching - separate queries on kv_latest and kv_events
	GetLatestEventID(ctx context.Context, key []byte) (int64, bool, error)
	RangeLatestEventIDs(ctx context.Context, startKey, endKey []byte, limit int) ([]LatestEntry, error)
	BatchGetLatestEventIDs(ctx context.Context, keys [][]byte) (map[string]int64, error)
	BatchGetEventsByIDs(ctx context.Context, eventIDs []int64) (map[int64]*Event, error)
}

// Ensure Snapshot implements PostgresSnapshot
var _ PostgresSnapshot = (*Snapshot)(nil)
var _ backend.Snapshot = (*Snapshot)(nil)

// Snapshot implements the backend.Snapshot interface with true snapshot isolation.
// It holds a dedicated connection and REPEATABLE READ transaction to ensure
// consistent reads across multiple operations.
type Snapshot struct {
	backend *Backend      // Reference to parent backend for async cleanup
	conn    *pgxpool.Conn // Dedicated connection from the pool
	tx      pgx.Tx        // REPEATABLE READ read-only transaction
	ctx     context.Context
	closed  bool // Tracks whether Close() has been called
}

// Close releases the snapshot's database connection back to the pool.
// This uses async cleanup to avoid blocking the caller on the Rollback() network RTT.
func (s *Snapshot) Close() error {
	if s.closed {
		return nil
	}
	s.closed = true

	// If backend is closed, the cleanup channel is closed - do synchronous cleanup.
	// Check this before trying to send to avoid panic on closed channel.
	if s.backend.closed.Load() {
		_ = s.tx.Rollback(context.Background())
		s.conn.Release()
		return nil
	}

	// Non-blocking: send to cleanup worker for async rollback and release.
	// This removes the 1-2ms blocking Rollback() call from the critical path.
	select {
	case s.backend.cleanupCh <- &cleanupItem{tx: s.tx, conn: s.conn}:
		// Successfully queued for async cleanup
	default:
		// Channel full - do synchronous cleanup as fallback
		_ = s.tx.Rollback(context.Background())
		s.conn.Release()
	}
	return nil
}

// GetMaxRevision retrieves the maximum revision from kv_events using an efficient aggregate query.
// This is O(log n) with the B-tree index, avoiding a full table scan.
// Returns 0 if the table is empty.
func (s *Snapshot) GetMaxRevision(ctx context.Context) (int64, error) {
	if s.closed {
		return 0, fmt.Errorf("snapshot is closed")
	}

	var maxRev *int64
	err := s.tx.QueryRow(ctx, "SELECT MAX(revision) FROM kv_events").Scan(&maxRev)
	if err != nil {
		return 0, fmt.Errorf("failed to get max revision: %w", err)
	}
	if maxRev == nil {
		return 0, nil // Empty database
	}
	return *maxRev, nil
}

// GetMinRevision retrieves the minimum revision from kv_events using an efficient aggregate query.
// This is O(log n) with the B-tree index, avoiding a full table scan.
// Returns 0 if the table is empty.
func (s *Snapshot) GetMinRevision(ctx context.Context) (int64, error) {
	if s.closed {
		return 0, fmt.Errorf("snapshot is closed")
	}

	var minRev *int64
	err := s.tx.QueryRow(ctx, "SELECT MIN(revision) FROM kv_events").Scan(&minRev)
	if err != nil {
		return 0, fmt.Errorf("failed to get min revision: %w", err)
	}
	if minRev == nil {
		return 0, nil // Empty database
	}
	return *minRev, nil
}

// GetLatestEvent retrieves the latest event for a key by joining kv_latest with kv_events.
// Returns nil if the key doesn't exist or is a tombstone (deleted).
// This is a postgres-native operation that bypasses the legacy kv table.
func (s *Snapshot) GetLatestEvent(ctx context.Context, key []byte) (*Event, error) {
	if s.closed {
		return nil, fmt.Errorf("snapshot is closed")
	}

	var event Event
	err := s.tx.QueryRow(ctx, `
		SELECT e.event_id, e.revision, e.key, e.value, e.event_type,
		       COALESCE(e.lease_id, 0), e.create_revision, e.mod_revision, e.version, COALESCE(e.prev_event_id, 0)
		FROM kv_latest l
		JOIN kv_events e ON l.event_id = e.event_id
		WHERE l.key = $1
	`, key).Scan(&event.EventID, &event.Revision, &event.Key, &event.Value,
		&event.EventType, &event.LeaseID, &event.CreateRevision, &event.ModRevision, &event.Version, &event.PrevEventID)

	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil // Key doesn't exist
	}
	if err != nil {
		return nil, fmt.Errorf("failed to get latest event: %w", err)
	}

	// Return nil if it's a tombstone (delete event)
	if event.EventType == EventTypeDelete {
		return nil, nil
	}

	return &event, nil
}

// BatchGetLatestEvents retrieves the latest events for multiple keys in a single query.
// Returns a map of key strings to events. Keys that don't exist or are tombstones
// are not included in the result map.
// This is a postgres-native operation that bypasses the legacy kv table.
func (s *Snapshot) BatchGetLatestEvents(ctx context.Context, keys [][]byte) (map[string]*Event, error) {
	if s.closed {
		return nil, fmt.Errorf("snapshot is closed")
	}

	if len(keys) == 0 {
		return make(map[string]*Event), nil
	}

	rows, err := s.tx.Query(ctx, `
		SELECT e.event_id, e.revision, e.key, e.value, e.event_type,
		       COALESCE(e.lease_id, 0), e.create_revision, e.mod_revision, e.version, COALESCE(e.prev_event_id, 0)
		FROM kv_latest l
		JOIN kv_events e ON l.event_id = e.event_id
		WHERE l.key = ANY($1::bytea[])
	`, ByteaArray(keys))
	if err != nil {
		return nil, fmt.Errorf("failed to batch get latest events: %w", err)
	}
	defer rows.Close()

	result := make(map[string]*Event, len(keys))
	for rows.Next() {
		event := &Event{}
		err := rows.Scan(&event.EventID, &event.Revision, &event.Key, &event.Value,
			&event.EventType, &event.LeaseID, &event.CreateRevision, &event.ModRevision, &event.Version, &event.PrevEventID)
		if err != nil {
			return nil, fmt.Errorf("failed to scan event row: %w", err)
		}
		// Skip tombstones (deleted keys)
		if event.EventType != EventTypeDelete {
			result[string(event.Key)] = event
		}
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("batch get latest events row iteration error: %w", err)
	}

	return result, nil
}

// BatchGetLatestEventIDs returns event_ids for keys from kv_latest only (no JOIN).
// This is used for the split query approach where events can be cached by event_id.
func (s *Snapshot) BatchGetLatestEventIDs(ctx context.Context, keys [][]byte) (map[string]int64, error) {
	if s.closed {
		return nil, fmt.Errorf("snapshot is closed")
	}

	if len(keys) == 0 {
		return make(map[string]int64), nil
	}

	rows, err := s.tx.Query(ctx, `
		SELECT key, event_id FROM kv_latest WHERE key = ANY($1::bytea[])
	`, ByteaArray(keys))
	if err != nil {
		return nil, fmt.Errorf("failed to batch get latest event IDs: %w", err)
	}
	defer rows.Close()

	result := make(map[string]int64, len(keys))
	for rows.Next() {
		var key []byte
		var eventID int64
		if err := rows.Scan(&key, &eventID); err != nil {
			return nil, fmt.Errorf("failed to scan latest event ID row: %w", err)
		}
		result[string(key)] = eventID
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("batch get latest event IDs row iteration error: %w", err)
	}

	return result, nil
}

// BatchGetEventsByIDs fetches events by their event_ids from kv_events.
// This is used for the split query approach where events can be cached by event_id.
func (s *Snapshot) BatchGetEventsByIDs(ctx context.Context, eventIDs []int64) (map[int64]*Event, error) {
	if s.closed {
		return nil, fmt.Errorf("snapshot is closed")
	}

	if len(eventIDs) == 0 {
		return make(map[int64]*Event), nil
	}

	rows, err := s.tx.Query(ctx, `
		SELECT event_id, revision, key, value, event_type,
		       COALESCE(lease_id, 0), create_revision, mod_revision, version, COALESCE(prev_event_id, 0)
		FROM kv_events WHERE event_id = ANY($1::bigint[])
	`, eventIDs)
	if err != nil {
		return nil, fmt.Errorf("failed to batch get events by IDs: %w", err)
	}
	defer rows.Close()

	result := make(map[int64]*Event, len(eventIDs))
	for rows.Next() {
		event := &Event{}
		err := rows.Scan(&event.EventID, &event.Revision, &event.Key, &event.Value,
			&event.EventType, &event.LeaseID, &event.CreateRevision, &event.ModRevision, &event.Version, &event.PrevEventID)
		if err != nil {
			return nil, fmt.Errorf("failed to scan event row: %w", err)
		}
		result[event.EventID] = event
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("batch get events by IDs row iteration error: %w", err)
	}

	return result, nil
}

// BatchGetLatestMetadata retrieves metadata (without values) for multiple keys
// using a single join query. This is the fast path for prefetch when PrevKv is
// not needed, avoiding the overhead of transferring large values.
func (s *Snapshot) BatchGetLatestMetadata(ctx context.Context, keys [][]byte) (map[string]*backend.EventMetadata, error) {
	if s.closed {
		return nil, fmt.Errorf("snapshot is closed")
	}

	if len(keys) == 0 {
		return make(map[string]*backend.EventMetadata), nil
	}

	rows, err := s.tx.Query(ctx, `
		SELECT l.key, e.event_id, e.create_revision, e.mod_revision, e.version,
		       COALESCE(e.lease_id, 0), e.event_type
		FROM kv_latest l
		JOIN kv_events e ON l.event_id = e.event_id
		WHERE l.key = ANY($1::bytea[])
	`, ByteaArray(keys))
	if err != nil {
		return nil, fmt.Errorf("failed to batch get latest metadata: %w", err)
	}
	defer rows.Close()

	result := make(map[string]*backend.EventMetadata, len(keys))
	for rows.Next() {
		var key []byte
		meta := &backend.EventMetadata{}
		if err := rows.Scan(&key, &meta.EventID, &meta.CreateRevision, &meta.ModRevision,
			&meta.Version, &meta.LeaseID, &meta.EventType); err != nil {
			return nil, fmt.Errorf("failed to scan latest metadata row: %w", err)
		}
		result[string(key)] = meta
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("batch get latest metadata row iteration error: %w", err)
	}

	return result, nil
}

// GetLatestEventID returns the event_id for a key from kv_latest only (no JOIN).
// Returns event_id, found, error.
func (s *Snapshot) GetLatestEventID(ctx context.Context, key []byte) (int64, bool, error) {
	if s.closed {
		return 0, false, fmt.Errorf("snapshot is closed")
	}

	var eventID int64
	err := s.tx.QueryRow(ctx, `
		SELECT event_id FROM kv_latest WHERE key = $1
	`, key).Scan(&eventID)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf("failed to get latest event ID: %w", err)
	}
	return eventID, true, nil
}

// RangeLatestEventIDs returns key/event_id pairs from kv_latest for the given range (no JOIN).
// Returns entries in key order.
func (s *Snapshot) RangeLatestEventIDs(ctx context.Context, startKey, endKey []byte, limit int) ([]LatestEntry, error) {
	if s.closed {
		return nil, fmt.Errorf("snapshot is closed")
	}

	var rows pgx.Rows
	var err error

	if len(endKey) == 0 {
		if limit > 0 {
			rows, err = s.tx.Query(ctx, `
				SELECT key, event_id FROM kv_latest
				WHERE key >= $1
				ORDER BY key
				LIMIT $2
			`, startKey, limit)
		} else {
			rows, err = s.tx.Query(ctx, `
				SELECT key, event_id FROM kv_latest
				WHERE key >= $1
				ORDER BY key
			`, startKey)
		}
	} else {
		if limit > 0 {
			rows, err = s.tx.Query(ctx, `
				SELECT key, event_id FROM kv_latest
				WHERE key >= $1 AND key < $2
				ORDER BY key
				LIMIT $3
			`, startKey, endKey, limit)
		} else {
			rows, err = s.tx.Query(ctx, `
				SELECT key, event_id FROM kv_latest
				WHERE key >= $1 AND key < $2
				ORDER BY key
			`, startKey, endKey)
		}
	}

	if err != nil {
		return nil, fmt.Errorf("failed to range latest event IDs: %w", err)
	}
	defer rows.Close()

	// Pre-allocate for typical result size to reduce allocations
	entries := make([]LatestEntry, 0, latestEntriesPreallocSize)
	for rows.Next() {
		var entry LatestEntry
		if err := rows.Scan(&entry.Key, &entry.EventID); err != nil {
			return nil, fmt.Errorf("failed to scan latest entry: %w", err)
		}
		entries = append(entries, entry)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("range latest event IDs row iteration error: %w", err)
	}

	return entries, nil
}

// RangeLatestEventIDsIter returns a streaming iterator over LatestEntry results.
// This is more memory-efficient than RangeLatestEventIDs for large result sets
// as it doesn't buffer all results in memory.
// Caller must call Close() when done.
func (s *Snapshot) RangeLatestEventIDsIter(ctx context.Context, startKey, endKey []byte) (backend.LatestEntryIterator, error) {
	if s.closed {
		return nil, fmt.Errorf("snapshot is closed")
	}

	var rows pgx.Rows
	var err error

	if len(endKey) == 0 {
		rows, err = s.tx.Query(ctx, `
			SELECT key, event_id FROM kv_latest
			WHERE key >= $1
			ORDER BY key
		`, startKey)
	} else {
		rows, err = s.tx.Query(ctx, `
			SELECT key, event_id FROM kv_latest
			WHERE key >= $1 AND key < $2
			ORDER BY key
		`, startKey, endKey)
	}

	if err != nil {
		return nil, fmt.Errorf("failed to create latest entry iterator: %w", err)
	}

	iter := &StreamingLatestEntryIterator{
		rows: rows,
		ctx:  ctx,
	}
	iter.advance() // Prime first entry

	return iter, nil
}

// RangeLatestEvents retrieves all latest events for keys in the given range.
// Returns events in key order. Keys with tombstones (deleted) are not included.
// This is a postgres-native operation that bypasses the legacy kv table.
func (s *Snapshot) RangeLatestEvents(ctx context.Context, startKey, endKey []byte, limit int) ([]*Event, error) {
	if s.closed {
		return nil, fmt.Errorf("snapshot is closed")
	}

	var rows pgx.Rows
	var err error

	if len(endKey) == 0 {
		if limit > 0 {
			rows, err = s.tx.Query(ctx, `
				SELECT e.event_id, e.revision, e.key, e.value, e.event_type,
				       COALESCE(e.lease_id, 0), e.create_revision, e.mod_revision, e.version, COALESCE(e.prev_event_id, 0)
				FROM kv_latest l
				JOIN kv_events e ON l.event_id = e.event_id
				WHERE l.key >= $1 AND e.event_type != $2
				ORDER BY l.key
				LIMIT $3
			`, startKey, EventTypeDelete, limit)
		} else {
			rows, err = s.tx.Query(ctx, `
				SELECT e.event_id, e.revision, e.key, e.value, e.event_type,
				       COALESCE(e.lease_id, 0), e.create_revision, e.mod_revision, e.version, COALESCE(e.prev_event_id, 0)
				FROM kv_latest l
				JOIN kv_events e ON l.event_id = e.event_id
				WHERE l.key >= $1 AND e.event_type != $2
				ORDER BY l.key
			`, startKey, EventTypeDelete)
		}
	} else {
		if limit > 0 {
			rows, err = s.tx.Query(ctx, `
				SELECT e.event_id, e.revision, e.key, e.value, e.event_type,
				       COALESCE(e.lease_id, 0), e.create_revision, e.mod_revision, e.version, COALESCE(e.prev_event_id, 0)
				FROM kv_latest l
				JOIN kv_events e ON l.event_id = e.event_id
				WHERE l.key >= $1 AND l.key < $2 AND e.event_type != $3
				ORDER BY l.key
				LIMIT $4
			`, startKey, endKey, EventTypeDelete, limit)
		} else {
			rows, err = s.tx.Query(ctx, `
				SELECT e.event_id, e.revision, e.key, e.value, e.event_type,
				       COALESCE(e.lease_id, 0), e.create_revision, e.mod_revision, e.version, COALESCE(e.prev_event_id, 0)
				FROM kv_latest l
				JOIN kv_events e ON l.event_id = e.event_id
				WHERE l.key >= $1 AND l.key < $2 AND e.event_type != $3
				ORDER BY l.key
			`, startKey, endKey, EventTypeDelete)
		}
	}

	if err != nil {
		return nil, fmt.Errorf("failed to range get latest events: %w", err)
	}
	defer rows.Close()

	var events []*Event
	for rows.Next() {
		event := &Event{}
		err := rows.Scan(&event.EventID, &event.Revision, &event.Key, &event.Value,
			&event.EventType, &event.LeaseID, &event.CreateRevision, &event.ModRevision, &event.Version, &event.PrevEventID)
		if err != nil {
			return nil, fmt.Errorf("failed to scan event row: %w", err)
		}
		events = append(events, event)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("range get latest events row iteration error: %w", err)
	}

	return events, nil
}

// keyValuePair holds a key-value pair for iteration
type keyValuePair struct {
	key   []byte
	value []byte
}

// Iterator implements the backend.Iterator interface
type Iterator struct {
	pairs []keyValuePair
	index int
}

// Valid returns true if the iterator is positioned at a valid key-value pair
func (i *Iterator) Valid() bool {
	return i.index >= 0 && i.index < len(i.pairs)
}

// Next advances the iterator to the next key-value pair
func (i *Iterator) Next() error {
	i.index++
	return nil
}

// Key returns the current key
func (i *Iterator) Key() []byte {
	if !i.Valid() {
		return nil
	}
	return i.pairs[i.index].key
}

// Value returns the current value
func (i *Iterator) Value() []byte {
	if !i.Valid() {
		return nil
	}
	return i.pairs[i.index].value
}

// Close releases resources associated with the iterator
func (i *Iterator) Close() {
	// Nothing to close for in-memory iterator
}

// StreamingIterator streams rows from pgx.Rows on-demand without buffering.
// This is used by Snapshot.Iter() to avoid loading all rows into memory.
type StreamingIterator struct {
	rows       pgx.Rows
	ctx        context.Context
	currentKey []byte
	currentVal []byte
	valid      bool
	err        error
	closed     bool
}

// Compile-time check that StreamingIterator implements backend.Iterator
var _ backend.Iterator = (*StreamingIterator)(nil)

func (i *StreamingIterator) advance() {
	if i.closed || i.err != nil {
		i.valid = false
		return
	}

	// Check context cancellation
	select {
	case <-i.ctx.Done():
		i.err = i.ctx.Err()
		i.valid = false
		return
	default:
	}

	if i.rows.Next() {
		var key, value []byte
		if err := i.rows.Scan(&key, &value); err != nil {
			i.err = err
			i.valid = false
			return
		}
		i.currentKey = key
		i.currentVal = value
		i.valid = true
	} else {
		if err := i.rows.Err(); err != nil {
			i.err = err
		}
		i.valid = false
	}
}

// Valid returns true if the iterator is positioned at a valid key-value pair
func (i *StreamingIterator) Valid() bool {
	return i.valid
}

// Next advances the iterator to the next key-value pair
func (i *StreamingIterator) Next() error {
	if i.closed {
		return fmt.Errorf("iterator is closed")
	}
	if i.err != nil {
		return i.err
	}
	i.advance()
	return i.err
}

// Key returns the current key
func (i *StreamingIterator) Key() []byte {
	if !i.valid {
		return nil
	}
	return i.currentKey
}

// Value returns the current value
func (i *StreamingIterator) Value() []byte {
	if !i.valid {
		return nil
	}
	return i.currentVal
}

// Close releases resources associated with the iterator
func (i *StreamingIterator) Close() {
	if i.closed {
		return
	}
	i.closed = true
	i.valid = false
	if i.rows != nil {
		i.rows.Close()
	}
}

// StreamingLatestEntryIterator streams LatestEntry rows from pgx.Rows on-demand without buffering.
// This is used for memory-efficient range queries that process entries in batches.
type StreamingLatestEntryIterator struct {
	rows         pgx.Rows
	ctx          context.Context
	currentEntry backend.LatestEntry
	valid        bool
	err          error
	closed       bool
}

// Compile-time check that StreamingLatestEntryIterator implements backend.LatestEntryIterator
var _ backend.LatestEntryIterator = (*StreamingLatestEntryIterator)(nil)

func (i *StreamingLatestEntryIterator) advance() {
	if i.closed || i.err != nil {
		i.valid = false
		return
	}

	// Check context cancellation
	select {
	case <-i.ctx.Done():
		i.err = i.ctx.Err()
		i.valid = false
		return
	default:
	}

	if i.rows.Next() {
		if err := i.rows.Scan(&i.currentEntry.Key, &i.currentEntry.EventID); err != nil {
			i.err = err
			i.valid = false
			return
		}
		i.valid = true
	} else {
		if err := i.rows.Err(); err != nil {
			i.err = err
		}
		i.valid = false
	}
}

// Valid returns true if the iterator is positioned at a valid entry
func (i *StreamingLatestEntryIterator) Valid() bool {
	return i.valid
}

// Next advances the iterator to the next entry
func (i *StreamingLatestEntryIterator) Next() error {
	if i.closed {
		return fmt.Errorf("iterator is closed")
	}
	if i.err != nil {
		return i.err
	}
	i.advance()
	return i.err
}

// Entry returns the current LatestEntry
func (i *StreamingLatestEntryIterator) Entry() backend.LatestEntry {
	return i.currentEntry
}

// Close releases resources associated with the iterator
func (i *StreamingLatestEntryIterator) Close() {
	if i.closed {
		return
	}
	i.closed = true
	i.valid = false
	if i.rows != nil {
		i.rows.Close()
	}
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

// encodeUint64 encodes a uint64 to a byte slice (big-endian)
func encodeUint64(v uint64) []byte {
	buf := make([]byte, 8)
	binary.BigEndian.PutUint64(buf, v)
	return buf
}

// ============================================================
// etcd-like Storage Model Types and Methods
// ============================================================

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

// ============================================================
// Phase 2: Write Path Implementation
// ============================================================

// PutEvent inserts a new put event into kv_events and updates kv_latest.
// Returns the event_id of the inserted event.
func (t *Transaction) PutEvent(ctx context.Context, revision int64, key, value []byte, leaseID int64,
	createRevision, modRevision, version int64) (int64, error) {
	// Insert event into kv_events
	var eventID int64
	err := t.tx.QueryRow(ctx, `
		INSERT INTO kv_events (revision, key, value, event_type, lease_id, create_revision, mod_revision, version, prev_event_id)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 0)
		RETURNING event_id
	`, revision, key, value, EventTypePut, leaseID, createRevision, modRevision, version).Scan(&eventID)
	if err != nil {
		return 0, fmt.Errorf("failed to insert put event: %w", err)
	}

	// Upsert into kv_latest
	_, err = t.tx.Exec(ctx, `
		INSERT INTO kv_latest (key, event_id, revision)
		VALUES ($1, $2, $3)
		ON CONFLICT (key)
		DO UPDATE SET event_id = EXCLUDED.event_id, revision = EXCLUDED.revision
	`, key, eventID, revision)
	if err != nil {
		return 0, fmt.Errorf("failed to upsert kv_latest: %w", err)
	}

	// If lease attached, insert into kv_key_leases
	if leaseID != 0 {
		_, err = t.tx.Exec(ctx, `
			INSERT INTO kv_key_leases (lease_id, key)
			VALUES ($1, $2)
			ON CONFLICT DO NOTHING
		`, leaseID, key)
		if err != nil {
			return 0, fmt.Errorf("failed to insert kv_key_leases: %w", err)
		}
	}

	return eventID, nil
}

// DeleteEvent inserts a delete tombstone event into kv_events and updates kv_latest.
// Returns the event_id of the inserted event.
func (t *Transaction) DeleteEvent(ctx context.Context, revision int64, key []byte,
	createRevision, modRevision, version int64, leaseID int64) (int64, error) {
	// Insert delete event into kv_events (tombstone)
	var eventID int64
	err := t.tx.QueryRow(ctx, `
		INSERT INTO kv_events (revision, key, value, event_type, lease_id, create_revision, mod_revision, version, prev_event_id)
		VALUES ($1, $2, NULL, $3, $4, $5, $6, $7, 0)
		RETURNING event_id
	`, revision, key, EventTypeDelete, leaseID, createRevision, modRevision, version).Scan(&eventID)
	if err != nil {
		return 0, fmt.Errorf("failed to insert delete event: %w", err)
	}

	// Update kv_latest to point at delete event
	_, err = t.tx.Exec(ctx, `
		INSERT INTO kv_latest (key, event_id, revision)
		VALUES ($1, $2, $3)
		ON CONFLICT (key)
		DO UPDATE SET event_id = EXCLUDED.event_id, revision = EXCLUDED.revision
	`, key, eventID, revision)
	if err != nil {
		return 0, fmt.Errorf("failed to update kv_latest for delete: %w", err)
	}

	// Remove from kv_key_leases if lease was attached
	if leaseID != 0 {
		_, err = t.tx.Exec(ctx, `
			DELETE FROM kv_key_leases WHERE lease_id = $1 AND key = $2
		`, leaseID, key)
		if err != nil {
			return 0, fmt.Errorf("failed to delete from kv_key_leases: %w", err)
		}
	}

	return eventID, nil
}

// CommitBatch atomically commits a batch of events, watch indexes, and lease operations.
// For regular Transaction (already in a transaction), this sends a batch and commits.
func (t *Transaction) CommitBatch(ctx context.Context, req *backend.CommitBatchRequest) (*backend.CommitBatchResult, error) {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.committed {
		return nil, fmt.Errorf("transaction already committed")
	}

	if req == nil || req.IsEmpty() {
		// Nothing to do, just commit the empty transaction
		if err := t.tx.Commit(ctx); err != nil {
			return nil, fmt.Errorf("failed to commit transaction: %w", err)
		}
		t.committed = true
		return &backend.CommitBatchResult{}, nil
	}

	batch := &pgx.Batch{}
	var maxRevision int64

	// Add event inserts (puts and deletes)
	for _, ev := range req.Events {
		if ev.Revision > maxRevision {
			maxRevision = ev.Revision
		}

		var eventType backend.EventType
		if ev.IsDelete {
			eventType = backend.EventTypeDelete
		} else {
			eventType = backend.EventTypePut
		}

		// CTE to insert into kv_events and update kv_latest atomically
		batch.Queue(`
			WITH inserted AS (
				INSERT INTO kv_events (revision, key, value, event_type, lease_id, create_revision, mod_revision, version, prev_event_id)
				VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
				RETURNING event_id
			)
			INSERT INTO kv_latest (key, event_id, revision)
			SELECT $2, event_id, $1 FROM inserted
			ON CONFLICT (key) DO UPDATE SET event_id = EXCLUDED.event_id, revision = EXCLUDED.revision
			RETURNING event_id
		`, ev.Revision, ev.Key, ev.Value, eventType,
			ev.LeaseID, ev.CreateRevision, ev.ModRevision, ev.Version, ev.PrevEventID)

		// If lease attached, insert into kv_key_leases
		if ev.LeaseID != 0 {
			batch.Queue(`INSERT INTO kv_key_leases (lease_id, key) VALUES ($1, $2) ON CONFLICT DO NOTHING`,
				ev.LeaseID, ev.Key)
		}
	}

	// Add watch index writes
	for _, w := range req.WatchIndexes {
		batch.Queue(`
			INSERT INTO kv_watch_index
				(pattern_type, pattern_key, revision, sequence, event_key, event_type,
				 event_value, create_revision, mod_revision, version, lease_id, event_id, prev_event_id)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
		`, w.PatternType, w.PatternKey, w.Revision, w.Sequence, w.EventKey, w.EventType,
			w.EventValue, w.CreateRevision, w.ModRevision, w.Version, w.LeaseID, w.EventID, w.PrevEventID)
	}

	// Add lease grants
	for _, grant := range req.LeaseGrants {
		expiresAt := time.Now().Add(time.Duration(grant.TTLSeconds) * time.Second)
		batch.Queue(`INSERT INTO kv_leases (lease_id, ttl_seconds, expires_at) VALUES ($1, $2, $3)`,
			grant.LeaseID, grant.TTLSeconds, expiresAt)
	}

	// Add lease keepalives
	for _, leaseID := range req.LeaseKeepalives {
		batch.Queue(`UPDATE kv_leases SET expires_at = now() + interval '1 second' * ttl_seconds WHERE lease_id = $1`, leaseID)
	}

	// Add lease deletes
	for _, leaseID := range req.LeaseDeletes {
		batch.Queue(`DELETE FROM kv_leases WHERE lease_id = $1`, leaseID)
	}

	// Send the batch
	results := t.tx.SendBatch(ctx, batch)

	// Process results and collect event IDs
	eventIDs := make([]int64, 0, len(req.Events))

	for _, ev := range req.Events {
		rows, err := results.Query()
		if err != nil {
			results.Close()
			return nil, fmt.Errorf("failed to execute batched event: %w", err)
		}
		if rows.Next() {
			var eventID int64
			if err := rows.Scan(&eventID); err != nil {
				rows.Close()
				results.Close()
				return nil, fmt.Errorf("failed to scan event_id: %w", err)
			}
			eventIDs = append(eventIDs, eventID)
		}
		rows.Close()

		// Process lease mapping insert result if lease was attached
		if ev.LeaseID != 0 {
			if _, err := results.Exec(); err != nil {
				results.Close()
				return nil, fmt.Errorf("failed to insert lease mapping: %w", err)
			}
		}
	}

	// Process watch index write results
	for range req.WatchIndexes {
		if _, err := results.Exec(); err != nil {
			results.Close()
			return nil, fmt.Errorf("watch index write failed: %w", err)
		}
	}

	// Process lease operation results
	for range req.LeaseGrants {
		if _, err := results.Exec(); err != nil {
			results.Close()
			return nil, fmt.Errorf("lease grant failed: %w", err)
		}
	}
	for range req.LeaseKeepalives {
		if _, err := results.Exec(); err != nil {
			results.Close()
			return nil, fmt.Errorf("lease keepalive failed: %w", err)
		}
	}
	for range req.LeaseDeletes {
		if _, err := results.Exec(); err != nil {
			results.Close()
			return nil, fmt.Errorf("lease delete failed: %w", err)
		}
	}

	results.Close()

	// Commit the transaction
	if err := t.tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("failed to commit transaction: %w", err)
	}

	t.committed = true

	return &backend.CommitBatchResult{
		EventIDs:    eventIDs,
		MaxRevision: maxRevision,
	}, nil
}

// ============================================================
// Phase 3: Read Path Implementation
// ============================================================

// GetEvent retrieves the latest value for a key by joining kv_latest with kv_events.
// Returns nil if the key doesn't exist or is a tombstone (deleted).
func (s *Snapshot) GetEvent(ctx context.Context, key []byte) (*Event, error) {
	if s.closed {
		return nil, fmt.Errorf("snapshot is closed")
	}

	var event Event
	err := s.tx.QueryRow(ctx, `
		SELECT e.event_id, e.revision, e.key, e.value, e.event_type,
		       COALESCE(e.lease_id, 0), e.create_revision, e.mod_revision, e.version, COALESCE(e.prev_event_id, 0)
		FROM kv_latest l
		JOIN kv_events e ON l.event_id = e.event_id
		WHERE l.key = $1
	`, key).Scan(&event.EventID, &event.Revision, &event.Key, &event.Value,
		&event.EventType, &event.LeaseID, &event.CreateRevision, &event.ModRevision, &event.Version, &event.PrevEventID)

	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil // Key doesn't exist
	}
	if err != nil {
		return nil, fmt.Errorf("failed to get event: %w", err)
	}

	// Return nil if it's a tombstone (delete event)
	if event.EventType == EventTypeDelete {
		return nil, nil
	}

	return &event, nil
}

// RangeEvents retrieves events for a key range by joining kv_latest with kv_events.
// Filters out tombstones (deleted keys).
func (s *Snapshot) RangeEvents(ctx context.Context, startKey, endKey []byte, limit int) ([]*Event, error) {
	if s.closed {
		return nil, fmt.Errorf("snapshot is closed")
	}

	var query string
	var args []interface{}

	if len(endKey) == 0 {
		if limit > 0 {
			query = `
				SELECT e.event_id, e.revision, e.key, e.value, e.event_type,
				       COALESCE(e.lease_id, 0), e.create_revision, e.mod_revision, e.version, COALESCE(e.prev_event_id, 0)
				FROM kv_latest l
				JOIN kv_events e ON l.event_id = e.event_id
				WHERE l.key >= $1 AND e.event_type = 0
				ORDER BY l.key
				LIMIT $2
			`
			args = []interface{}{startKey, limit}
		} else {
			query = `
				SELECT e.event_id, e.revision, e.key, e.value, e.event_type,
				       COALESCE(e.lease_id, 0), e.create_revision, e.mod_revision, e.version, COALESCE(e.prev_event_id, 0)
				FROM kv_latest l
				JOIN kv_events e ON l.event_id = e.event_id
				WHERE l.key >= $1 AND e.event_type = 0
				ORDER BY l.key
			`
			args = []interface{}{startKey}
		}
	} else {
		if limit > 0 {
			query = `
				SELECT e.event_id, e.revision, e.key, e.value, e.event_type,
				       COALESCE(e.lease_id, 0), e.create_revision, e.mod_revision, e.version, COALESCE(e.prev_event_id, 0)
				FROM kv_latest l
				JOIN kv_events e ON l.event_id = e.event_id
				WHERE l.key >= $1 AND l.key < $2 AND e.event_type = 0
				ORDER BY l.key
				LIMIT $3
			`
			args = []interface{}{startKey, endKey, limit}
		} else {
			query = `
				SELECT e.event_id, e.revision, e.key, e.value, e.event_type,
				       COALESCE(e.lease_id, 0), e.create_revision, e.mod_revision, e.version, COALESCE(e.prev_event_id, 0)
				FROM kv_latest l
				JOIN kv_events e ON l.event_id = e.event_id
				WHERE l.key >= $1 AND l.key < $2 AND e.event_type = 0
				ORDER BY l.key
			`
			args = []interface{}{startKey, endKey}
		}
	}

	rows, err := s.tx.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("failed to query range events: %w", err)
	}
	defer rows.Close()

	var events []*Event
	for rows.Next() {
		event := &Event{}
		err := rows.Scan(&event.EventID, &event.Revision, &event.Key, &event.Value,
			&event.EventType, &event.LeaseID, &event.CreateRevision, &event.ModRevision, &event.Version, &event.PrevEventID)
		if err != nil {
			return nil, fmt.Errorf("failed to scan event row: %w", err)
		}
		events = append(events, event)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("range events row iteration error: %w", err)
	}

	return events, nil
}

// GetEventAtRevision retrieves the event for a key at a specific revision.
// Queries kv_events directly for revision <= requested.
func (s *Snapshot) GetEventAtRevision(ctx context.Context, key []byte, revision int64) (*Event, error) {
	if s.closed {
		return nil, fmt.Errorf("snapshot is closed")
	}

	var event Event
	err := s.tx.QueryRow(ctx, `
		SELECT event_id, revision, key, value, event_type,
		       COALESCE(lease_id, 0), create_revision, mod_revision, version, COALESCE(prev_event_id, 0)
		FROM kv_events
		WHERE key = $1 AND revision <= $2
		ORDER BY revision DESC, event_id DESC
		LIMIT 1
	`, key, revision).Scan(&event.EventID, &event.Revision, &event.Key, &event.Value,
		&event.EventType, &event.LeaseID, &event.CreateRevision, &event.ModRevision, &event.Version, &event.PrevEventID)

	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil // No event at or before this revision
	}
	if err != nil {
		return nil, fmt.Errorf("failed to get event at revision: %w", err)
	}

	return &event, nil
}

// GetEventsByRevisionRange retrieves all events in a revision range.
// Used for watch streaming and compaction.
// NOTE: This method loads all events into memory. For large ranges, prefer ForEachEventInRevisionRange.
func (s *Snapshot) GetEventsByRevisionRange(ctx context.Context, startRevision, endRevision int64) ([]*Event, error) {
	if s.closed {
		return nil, fmt.Errorf("snapshot is closed")
	}

	rows, err := s.tx.Query(ctx, `
		SELECT event_id, revision, key, value, event_type,
		       COALESCE(lease_id, 0), create_revision, mod_revision, version, COALESCE(prev_event_id, 0)
		FROM kv_events
		WHERE revision >= $1 AND revision <= $2
		ORDER BY revision, event_id
	`, startRevision, endRevision)
	if err != nil {
		return nil, fmt.Errorf("failed to query events by revision range: %w", err)
	}
	defer rows.Close()

	var events []*Event
	for rows.Next() {
		event := &Event{}
		err := rows.Scan(&event.EventID, &event.Revision, &event.Key, &event.Value,
			&event.EventType, &event.LeaseID, &event.CreateRevision, &event.ModRevision, &event.Version, &event.PrevEventID)
		if err != nil {
			return nil, fmt.Errorf("failed to scan event row: %w", err)
		}
		events = append(events, event)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("events by revision range row iteration error: %w", err)
	}

	return events, nil
}

// ForEachEventInRevisionRange iterates over events in a revision range without buffering in memory.
// The callback receives each event one at a time. Return false from the callback to stop iteration.
// This is more memory-efficient than GetEventsByRevisionRange for large ranges.
// The query includes a LEFT JOIN to include previous event data for PrevKv support.
func (s *Snapshot) ForEachEventInRevisionRange(ctx context.Context, minRevision, maxRevision int64, fn func(*Event) bool) error {
	if s.closed {
		return fmt.Errorf("snapshot is closed")
	}

	// Use a LEFT JOIN to include previous event data, avoiding the need for
	// separate GetEventByID calls which would fail with "conn busy" during streaming.
	rows, err := s.tx.Query(ctx, `
		SELECT e.event_id, e.revision, e.key, e.value, e.event_type,
		       COALESCE(e.lease_id, 0), e.create_revision, e.mod_revision, e.version, COALESCE(e.prev_event_id, 0),
		       p.value, COALESCE(p.create_revision, 0), COALESCE(p.mod_revision, 0), COALESCE(p.version, 0), COALESCE(p.lease_id, 0)
		FROM kv_events e
		LEFT JOIN kv_events p ON e.prev_event_id = p.event_id
		WHERE e.revision >= $1 AND e.revision <= $2
		ORDER BY e.revision, e.event_id
	`, minRevision, maxRevision)
	if err != nil {
		return fmt.Errorf("failed to query events: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		event := getPooledEvent()
		if err := rows.Scan(&event.EventID, &event.Revision, &event.Key, &event.Value,
			&event.EventType, &event.LeaseID, &event.CreateRevision, &event.ModRevision, &event.Version, &event.PrevEventID,
			&event.PrevKvValue, &event.PrevKvCreateRevision, &event.PrevKvModRevision, &event.PrevKvVersion, &event.PrevKvLease); err != nil {
			returnPooledEvent(event)
			return fmt.Errorf("failed to scan event: %w", err)
		}
		if !fn(event) {
			returnPooledEvent(event)
			return nil // Stop iteration
		}
		returnPooledEvent(event)
	}

	return rows.Err()
}

// ============================================================
// Phase 4: Lease Management
// ============================================================

// GrantLease creates a new lease in kv_leases.
func (t *Transaction) GrantLease(ctx context.Context, leaseID int64, ttlSeconds int32) error {
	expiresAt := time.Now().Add(time.Duration(ttlSeconds) * time.Second)

	_, err := t.tx.Exec(ctx, `
		INSERT INTO kv_leases (lease_id, ttl_seconds, expires_at)
		VALUES ($1, $2, $3)
	`, leaseID, ttlSeconds, expiresAt)
	if err != nil {
		return fmt.Errorf("failed to grant lease: %w", err)
	}

	return nil
}

// GetKeysForLease returns all keys attached to a lease.
func (t *Transaction) GetKeysForLease(ctx context.Context, leaseID int64) ([][]byte, error) {
	rows, err := t.tx.Query(ctx, `SELECT key FROM kv_key_leases WHERE lease_id = $1`, leaseID)
	if err != nil {
		return nil, fmt.Errorf("failed to query keys for lease: %w", err)
	}
	defer rows.Close()

	var keys [][]byte
	for rows.Next() {
		var key []byte
		if err := rows.Scan(&key); err != nil {
			return nil, fmt.Errorf("failed to scan key: %w", err)
		}
		keys = append(keys, key)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("keys for lease iteration error: %w", err)
	}

	return keys, nil
}

// GetLeaseNew retrieves lease information from kv_leases table.
func (t *Transaction) GetLeaseNew(ctx context.Context, leaseID int64) (*LeaseEntry, error) {
	var lease LeaseEntry
	err := t.tx.QueryRow(ctx, `
		SELECT lease_id, ttl_seconds, expires_at
		FROM kv_leases
		WHERE lease_id = $1
	`, leaseID).Scan(&lease.LeaseID, &lease.TTLSeconds, &lease.ExpiresAt)

	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("failed to get lease: %w", err)
	}

	return &lease, nil
}

// KeepaliveLeaseNew extends a lease by updating its expires_at.
func (t *Transaction) KeepaliveLeaseNew(ctx context.Context, leaseID int64) error {
	result, err := t.tx.Exec(ctx, `
		UPDATE kv_leases
		SET expires_at = now() + interval '1 second' * ttl_seconds
		WHERE lease_id = $1
	`, leaseID)
	if err != nil {
		return fmt.Errorf("failed to keepalive lease: %w", err)
	}

	if result.RowsAffected() == 0 {
		return fmt.Errorf("lease not found: %d", leaseID)
	}

	return nil
}

// DeleteLease deletes a lease from kv_leases.
func (t *Transaction) DeleteLease(ctx context.Context, leaseID int64) error {
	_, err := t.tx.Exec(ctx, `DELETE FROM kv_leases WHERE lease_id = $1`, leaseID)
	if err != nil {
		return fmt.Errorf("failed to delete lease: %w", err)
	}
	return nil
}

// GetLeaseNew retrieves lease information.
func (s *Snapshot) GetLeaseNew(ctx context.Context, leaseID int64) (*LeaseEntry, error) {
	if s.closed {
		return nil, fmt.Errorf("snapshot is closed")
	}

	var lease LeaseEntry
	err := s.tx.QueryRow(ctx, `
		SELECT lease_id, ttl_seconds, expires_at
		FROM kv_leases
		WHERE lease_id = $1
	`, leaseID).Scan(&lease.LeaseID, &lease.TTLSeconds, &lease.ExpiresAt)

	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("failed to get lease: %w", err)
	}

	return &lease, nil
}

// GetExpiredLeases returns all leases that have expired.
func (s *Snapshot) GetExpiredLeases(ctx context.Context) ([]*LeaseEntry, error) {
	if s.closed {
		return nil, fmt.Errorf("snapshot is closed")
	}

	rows, err := s.tx.Query(ctx, `
		SELECT lease_id, ttl_seconds, expires_at
		FROM kv_leases
		WHERE expires_at < now()
	`)
	if err != nil {
		return nil, fmt.Errorf("failed to query expired leases: %w", err)
	}
	defer rows.Close()

	var leases []*LeaseEntry
	for rows.Next() {
		lease := &LeaseEntry{}
		if err := rows.Scan(&lease.LeaseID, &lease.TTLSeconds, &lease.ExpiresAt); err != nil {
			return nil, fmt.Errorf("failed to scan lease: %w", err)
		}
		leases = append(leases, lease)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("expired leases iteration error: %w", err)
	}

	return leases, nil
}

// GetKeysForLease returns all keys attached to a lease.
func (s *Snapshot) GetKeysForLease(ctx context.Context, leaseID int64) ([][]byte, error) {
	if s.closed {
		return nil, fmt.Errorf("snapshot is closed")
	}

	rows, err := s.tx.Query(ctx, `
		SELECT key FROM kv_key_leases WHERE lease_id = $1
	`, leaseID)
	if err != nil {
		return nil, fmt.Errorf("failed to query keys for lease: %w", err)
	}
	defer rows.Close()

	var keys [][]byte
	for rows.Next() {
		var key []byte
		if err := rows.Scan(&key); err != nil {
			return nil, fmt.Errorf("failed to scan key: %w", err)
		}
		keys = append(keys, key)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("keys for lease iteration error: %w", err)
	}

	return keys, nil
}

// ============================================================
// Phase 5: Compaction Support
// ============================================================

// GetCompactedRevision returns the current compacted revision.
func (b *Backend) GetCompactedRevision(ctx context.Context) (int64, int64, error) {
	var revision, eventID int64
	err := b.pool.QueryRow(ctx, `
		SELECT compacted_revision, compacted_event_id FROM kv_compaction WHERE id = 1
	`).Scan(&revision, &eventID)
	if err != nil {
		return 0, 0, fmt.Errorf("failed to get compacted revision: %w", err)
	}
	return revision, eventID, nil
}

// GetPartitions returns all partitions and their boundaries.
func (b *Backend) GetPartitions(ctx context.Context) ([]struct {
	Name       string
	MinEventID int64
	MaxEventID int64
}, error) {
	rows, err := b.pool.Query(ctx, `
		SELECT partition_name, min_event_id, max_event_id
		FROM kv_partitions
		ORDER BY min_event_id
	`)
	if err != nil {
		return nil, fmt.Errorf("failed to query partitions: %w", err)
	}
	defer rows.Close()

	var partitions []struct {
		Name       string
		MinEventID int64
		MaxEventID int64
	}
	for rows.Next() {
		var p struct {
			Name       string
			MinEventID int64
			MaxEventID int64
		}
		if err := rows.Scan(&p.Name, &p.MinEventID, &p.MaxEventID); err != nil {
			return nil, fmt.Errorf("failed to scan partition: %w", err)
		}
		partitions = append(partitions, p)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("partitions iteration error: %w", err)
	}

	return partitions, nil
}

// PartitionBoundary represents a partition with its actual PostgreSQL boundaries.
type PartitionBoundary struct {
	Name       string
	MinEventID int64
	MaxEventID int64
}

// GetActualPartitionBoundaries queries PostgreSQL system catalog for actual partition boundaries.
// This is more reliable than kv_partitions metadata which can become stale or incorrect.
func (b *Backend) GetActualPartitionBoundaries(ctx context.Context) ([]PartitionBoundary, error) {
	rows, err := b.pool.Query(ctx, `
		SELECT
			c.relname as partition_name,
			(regexp_matches(pg_get_expr(c.relpartbound, c.oid, true),
				'FOR VALUES FROM \(''?(\d+)''?\) TO \(''?(\d+)''?\)'))[1]::bigint as min_event_id,
			(regexp_matches(pg_get_expr(c.relpartbound, c.oid, true),
				'FOR VALUES FROM \(''?(\d+)''?\) TO \(''?(\d+)''?\)'))[2]::bigint - 1 as max_event_id
		FROM pg_inherits i
		JOIN pg_class c ON c.oid = i.inhrelid
		WHERE i.inhparent = 'kv_events'::regclass
		ORDER BY min_event_id
	`)
	if err != nil {
		return nil, fmt.Errorf("failed to query partition boundaries: %w", err)
	}
	defer rows.Close()

	var partitions []PartitionBoundary
	for rows.Next() {
		var p PartitionBoundary
		if err := rows.Scan(&p.Name, &p.MinEventID, &p.MaxEventID); err != nil {
			return nil, fmt.Errorf("failed to scan partition boundary: %w", err)
		}
		partitions = append(partitions, p)
	}
	return partitions, rows.Err()
}

// CreatePartition creates a new partition for the event table.
// Uses a transaction to ensure partition creation and metadata recording are atomic.
func (b *Backend) CreatePartition(ctx context.Context, name string, minEventID, maxEventID int64) error {
	tx, err := b.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("failed to begin transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	// Create the partition
	_, err = tx.Exec(ctx, fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s
		PARTITION OF kv_events
		FOR VALUES FROM (%d) TO (%d)
	`, name, minEventID, maxEventID+1))
	if err != nil {
		return fmt.Errorf("failed to create partition %s: %w", name, err)
	}

	// Record partition metadata
	_, err = tx.Exec(ctx, `
		INSERT INTO kv_partitions (partition_name, min_event_id, max_event_id)
		VALUES ($1, $2, $3)
		ON CONFLICT (partition_name) DO NOTHING
	`, name, minEventID, maxEventID)
	if err != nil {
		return fmt.Errorf("failed to record partition metadata: %w", err)
	}

	return tx.Commit(ctx)
}

// IsPartitionUnreferenced returns true if no kv_latest rows reference events in this partition.
// A partition is safe to drop only when no rows in kv_latest reference any event_id within its range.
func (b *Backend) IsPartitionUnreferenced(ctx context.Context, minEventID, maxEventID int64) (bool, error) {
	var exists bool
	err := b.pool.QueryRow(ctx, `
		SELECT EXISTS(
			SELECT 1 FROM kv_latest
			WHERE event_id >= $1 AND event_id <= $2
		)
	`, minEventID, maxEventID).Scan(&exists)
	if err != nil {
		return false, fmt.Errorf("failed to check partition references: %w", err)
	}
	return !exists, nil // Safe if NOT exists
}

// DropPartition drops an old partition and removes its metadata.
// Uses a transaction to ensure partition drop and metadata removal are atomic.
func (b *Backend) DropPartition(ctx context.Context, name string) error {
	tx, err := b.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("failed to begin transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	// Drop the partition
	_, err = tx.Exec(ctx, fmt.Sprintf(`DROP TABLE IF EXISTS %s`, name))
	if err != nil {
		return fmt.Errorf("failed to drop partition %s: %w", name, err)
	}

	// Remove partition metadata
	_, err = tx.Exec(ctx, `
		DELETE FROM kv_partitions WHERE partition_name = $1
	`, name)
	if err != nil {
		return fmt.Errorf("failed to delete partition metadata: %w", err)
	}

	return tx.Commit(ctx)
}

// GetMaxEventID returns the current maximum event_id in kv_events.
func (b *Backend) GetMaxEventID(ctx context.Context) (int64, error) {
	var maxID int64
	err := b.pool.QueryRow(ctx, `
		SELECT COALESCE(MAX(event_id), 0) FROM kv_events
	`).Scan(&maxID)
	if err != nil {
		return 0, fmt.Errorf("failed to get max event_id: %w", err)
	}
	return maxID, nil
}

// GetMaxRevision returns the current maximum revision in kv_events.
func (b *Backend) GetMaxRevision(ctx context.Context) (int64, error) {
	var maxRev int64
	err := b.pool.QueryRow(ctx, `
		SELECT COALESCE(MAX(revision), 0) FROM kv_events
	`).Scan(&maxRev)
	if err != nil {
		return 0, fmt.Errorf("failed to get max revision: %w", err)
	}
	return maxRev, nil
}

// GetSequencePosition returns the next event_id that will be allocated by the sequence.
// This is more accurate than GetMaxEventID for partition planning because it reflects
// the sequence position even if recent events were rolled back.
func (b *Backend) GetSequencePosition(ctx context.Context) (int64, error) {
	var lastValue int64
	var isCalled bool
	err := b.pool.QueryRow(ctx, `
		SELECT last_value, is_called FROM kv_events_event_id_seq
	`).Scan(&lastValue, &isCalled)
	if err != nil {
		return 0, fmt.Errorf("failed to read event_id sequence: %w", err)
	}
	// If is_called is true, the sequence has been used and last_value is the last returned value.
	// The next call to nextval() will return last_value + 1.
	// If is_called is false, the sequence has not been used yet and last_value is the initial value.
	if isCalled {
		return lastValue + 1, nil
	}
	return lastValue, nil
}

// partitionSpec describes a partition to be created.
type partitionSpec struct {
	name       string
	minEventID int64
	maxEventID int64
}

// EnsurePartitionCoverage creates partitions to cover from the current sequence position
// up to targetEventID. This detects and fills gaps in partition coverage by checking
// actual partition boundaries (not names), avoiding overlap with existing partitions.
// Partitions are created in parallel to minimize startup time.
// Returns the number of partitions created.
func (b *Backend) EnsurePartitionCoverage(ctx context.Context, targetEventID int64) (int, error) {
	currentEventID, err := b.GetSequencePosition(ctx)
	if err != nil {
		return 0, fmt.Errorf("failed to get sequence position: %w", err)
	}

	// Use actual PostgreSQL boundaries, not potentially-stale metadata
	partitions, err := b.GetActualPartitionBoundaries(ctx)
	if err != nil {
		return 0, fmt.Errorf("failed to get partition boundaries: %w", err)
	}

	// Log actual partition state for visibility
	var highestActualBoundary int64
	for _, p := range partitions {
		if p.MaxEventID > highestActualBoundary {
			highestActualBoundary = p.MaxEventID
		}
	}

	// Build map of existing names and sorted list of covered ranges
	existingNames := make(map[string]struct{ min, max int64 })
	type boundaryRange struct{ min, max int64 }
	var covered []boundaryRange
	for _, p := range partitions {
		existingNames[p.Name] = struct{ min, max int64 }{p.MinEventID, p.MaxEventID}
		covered = append(covered, boundaryRange{p.MinEventID, p.MaxEventID})
	}
	sort.Slice(covered, func(i, j int) bool {
		return covered[i].min < covered[j].min
	})

	// Detect gaps in partition coverage (log for monitoring, but don't fill historical gaps)
	for i := 1; i < len(covered); i++ {
		expectedMin := covered[i-1].max + 1
		if covered[i].min != expectedMin {
			gapStart := expectedMin
			gapEnd := covered[i].min - 1
			// Calculate partition numbers for logging
			gapStartPartNum := int((gapStart - 1) / PartitionSize)
			gapEndPartNum := int((gapEnd - 1) / PartitionSize)
			currentPartNum := int((currentEventID - 1) / PartitionSize)

			// Only log if gap includes current or future partitions - historical gaps are expected
			// and unfillable since the sequence has moved past them
			if gapEndPartNum >= currentPartNum {
				// Gap includes current or future partitions - this needs investigation
				logger.ErrorContext(ctx, "Active gap in partition coverage detected",
					"gap_start", gapStart,
					"gap_end", gapEnd,
					"gap_partitions", fmt.Sprintf("%d-%d", gapStartPartNum, gapEndPartNum),
					"current_partition", currentPartNum)
			}
		}
	}

	var toCreate []partitionSpec

	// Only check forward coverage from currentEventID to targetEventID
	startPartNum := int((currentEventID - 1) / PartitionSize)
	endPartNum := int((targetEventID - 1) / PartitionSize)

	for partNum := startPartNum; partNum <= endPartNum; partNum++ {
		minNeeded := int64(partNum)*PartitionSize + 1
		maxNeeded := int64(partNum+1) * PartitionSize

		// Check if exact partition boundaries exist (not just any covering range)
		// This prevents the bug where a partition with misaligned boundaries
		// incorrectly appears to "cover" multiple logical partition ranges
		exactMatch := false
		for _, c := range covered {
			if c.min == minNeeded && c.max == maxNeeded {
				exactMatch = true
				break
			}
		}
		if exactMatch {
			continue
		}

		// Check for overlap - if overlap exists, we have a data corruption issue
		wouldOverlap := false
		for _, c := range covered {
			if !(maxNeeded < c.min || minNeeded > c.max) {
				wouldOverlap = true
				logger.ErrorContext(ctx, "Partition boundary corruption detected - manual intervention required",
					"needed_min", minNeeded, "needed_max", maxNeeded,
					"existing_min", c.min, "existing_max", c.max)
				break
			}
		}
		if wouldOverlap {
			continue
		}

		// Generate partition name, handling collisions
		name := fmt.Sprintf("kv_events_%04d", partNum)
		if existing, exists := existingNames[name]; exists {
			// Name exists with different boundaries - generate unique name
			name = fmt.Sprintf("kv_events_%04d_%d", partNum, time.Now().UnixNano())
			logger.WarnContext(ctx, "Partition name collision, using unique name",
				"original_name", fmt.Sprintf("kv_events_%04d", partNum),
				"new_name", name,
				"existing_min", existing.min, "existing_max", existing.max,
				"needed_min", minNeeded, "needed_max", maxNeeded)
		}

		toCreate = append(toCreate, partitionSpec{
			name:       name,
			minEventID: minNeeded,
			maxEventID: maxNeeded,
		})
	}

	if len(toCreate) == 0 {
		logger.DebugContext(ctx, "EnsurePartitionCoverage found no gaps",
			"checked_range_start", startPartNum,
			"checked_range_end", endPartNum,
			"all_covered", true)
		return 0, nil
	}

	logger.InfoContext(ctx, "EnsurePartitionCoverage creating partitions",
		"count", len(toCreate))

	// Create partitions in parallel
	g, ctx := errgroup.WithContext(ctx)
	for _, p := range toCreate {
		p := p
		g.Go(func() error {
			if err := b.CreatePartition(ctx, p.name, p.minEventID, p.maxEventID); err != nil {
				return fmt.Errorf("failed to create partition %s: %w", p.name, err)
			}
			logger.InfoContext(ctx, "Created partition for coverage",
				"name", p.name, "min_event_id", p.minEventID, "max_event_id", p.maxEventID)
			return nil
		})
	}

	return len(toCreate), g.Wait()
}

// ============================================================
// Phase 6: Watch Support
// ============================================================

// RangeEventsAtRevision retrieves events for a key range at a specific revision.
// This queries kv_events directly to find the latest event for each key at or before the revision.
func (s *Snapshot) RangeEventsAtRevision(ctx context.Context, startKey, endKey []byte, revision int64, limit int) ([]*Event, error) {
	if s.closed {
		return nil, fmt.Errorf("snapshot is closed")
	}

	var query string
	var args []interface{}

	if len(endKey) == 0 {
		if limit > 0 {
			query = `
				SELECT DISTINCT ON (e.key)
				       e.event_id, e.revision, e.key, e.value, e.event_type,
				       COALESCE(e.lease_id, 0), e.create_revision, e.mod_revision, e.version, COALESCE(e.prev_event_id, 0)
				FROM kv_events e
				WHERE e.key >= $1 AND e.revision <= $2
				ORDER BY e.key, e.revision DESC, e.event_id DESC
				LIMIT $3
			`
			args = []interface{}{startKey, revision, limit}
		} else {
			query = `
				SELECT DISTINCT ON (e.key)
				       e.event_id, e.revision, e.key, e.value, e.event_type,
				       COALESCE(e.lease_id, 0), e.create_revision, e.mod_revision, e.version, COALESCE(e.prev_event_id, 0)
				FROM kv_events e
				WHERE e.key >= $1 AND e.revision <= $2
				ORDER BY e.key, e.revision DESC, e.event_id DESC
			`
			args = []interface{}{startKey, revision}
		}
	} else {
		if limit > 0 {
			query = `
				SELECT DISTINCT ON (e.key)
				       e.event_id, e.revision, e.key, e.value, e.event_type,
				       COALESCE(e.lease_id, 0), e.create_revision, e.mod_revision, e.version, COALESCE(e.prev_event_id, 0)
				FROM kv_events e
				WHERE e.key >= $1 AND e.key < $2 AND e.revision <= $3
				ORDER BY e.key, e.revision DESC, e.event_id DESC
				LIMIT $4
			`
			args = []interface{}{startKey, endKey, revision, limit}
		} else {
			query = `
				SELECT DISTINCT ON (e.key)
				       e.event_id, e.revision, e.key, e.value, e.event_type,
				       COALESCE(e.lease_id, 0), e.create_revision, e.mod_revision, e.version, COALESCE(e.prev_event_id, 0)
				FROM kv_events e
				WHERE e.key >= $1 AND e.key < $2 AND e.revision <= $3
				ORDER BY e.key, e.revision DESC, e.event_id DESC
			`
			args = []interface{}{startKey, endKey, revision}
		}
	}

	rows, err := s.tx.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("failed to query range events at revision: %w", err)
	}
	defer rows.Close()

	var events []*Event
	for rows.Next() {
		event := &Event{}
		err := rows.Scan(&event.EventID, &event.Revision, &event.Key, &event.Value,
			&event.EventType, &event.LeaseID, &event.CreateRevision, &event.ModRevision, &event.Version, &event.PrevEventID)
		if err != nil {
			return nil, fmt.Errorf("failed to scan event row: %w", err)
		}
		// Filter out tombstones
		if event.EventType != EventTypeDelete {
			events = append(events, event)
		}
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("range events at revision row iteration error: %w", err)
	}

	return events, nil
}

// ListAllLeases returns all active leases.
func (s *Snapshot) ListAllLeases(ctx context.Context) ([]*LeaseEntry, error) {
	if s.closed {
		return nil, fmt.Errorf("snapshot is closed")
	}

	rows, err := s.tx.Query(ctx, `
		SELECT lease_id, ttl_seconds, expires_at
		FROM kv_leases
		ORDER BY lease_id
	`)
	if err != nil {
		return nil, fmt.Errorf("failed to query all leases: %w", err)
	}
	defer rows.Close()

	var leases []*LeaseEntry
	for rows.Next() {
		lease := &LeaseEntry{}
		if err := rows.Scan(&lease.LeaseID, &lease.TTLSeconds, &lease.ExpiresAt); err != nil {
			return nil, fmt.Errorf("failed to scan lease: %w", err)
		}
		leases = append(leases, lease)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("all leases iteration error: %w", err)
	}

	return leases, nil
}

// GetEventByID retrieves a single event by its event_id.
func (s *Snapshot) GetEventByID(ctx context.Context, eventID int64) (*Event, error) {
	if s.closed {
		return nil, fmt.Errorf("snapshot is closed")
	}

	var event Event
	err := s.tx.QueryRow(ctx, `
		SELECT event_id, revision, key, value, event_type,
		       COALESCE(lease_id, 0), create_revision, mod_revision, version, COALESCE(prev_event_id, 0)
		FROM kv_events
		WHERE event_id = $1
	`, eventID).Scan(&event.EventID, &event.Revision, &event.Key, &event.Value,
		&event.EventType, &event.LeaseID, &event.CreateRevision, &event.ModRevision, &event.Version, &event.PrevEventID)

	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("failed to get event by ID: %w", err)
	}

	return &event, nil
}

// ScanWatchIndex returns an iterator over watch index entries for a pattern.
// Entries are ordered by (revision, sequence) and filtered to the given revision range.
func (s *Snapshot) ScanWatchIndex(ctx context.Context, patternType backend.WatchPatternType, patternKey []byte, minRevision, maxRevision int64) (backend.WatchIndexIterator, error) {
	if s.closed {
		return nil, fmt.Errorf("snapshot is closed")
	}

	rows, err := s.tx.Query(ctx, `
		SELECT pattern_type, pattern_key, revision, sequence, event_key, event_type,
		       event_value, create_revision, mod_revision, version, COALESCE(lease_id, 0), event_id, COALESCE(prev_event_id, 0)
		FROM kv_watch_index
		WHERE pattern_type = $1
		  AND pattern_key = $2
		  AND revision >= $3
		  AND revision <= $4
		ORDER BY revision, sequence
	`, patternType, patternKey, minRevision, maxRevision)
	if err != nil {
		return nil, fmt.Errorf("failed to scan watch index: %w", err)
	}

	return &WatchIndexIteratorImpl{
		rows:  rows,
		valid: false,
	}, nil
}

// DeleteWatchIndexByRevision deletes all watch index entries with revision < maxRevision.
func (s *Snapshot) DeleteWatchIndexByRevision(ctx context.Context, maxRevision int64) (int64, error) {
	if s.closed {
		return 0, fmt.Errorf("snapshot is closed")
	}

	result, err := s.tx.Exec(ctx, `
		DELETE FROM kv_watch_index WHERE revision < $1
	`, maxRevision)
	if err != nil {
		return 0, fmt.Errorf("failed to delete watch index entries: %w", err)
	}

	return result.RowsAffected(), nil
}

// ListWatchPatterns returns all registered watch patterns in the cluster.
func (s *Snapshot) ListWatchPatterns(ctx context.Context) ([]*backend.WatchPatternRegistration, error) {
	if s.closed {
		return nil, fmt.Errorf("snapshot is closed")
	}

	rows, err := s.tx.Query(ctx, `
		SELECT pattern_type, pattern_key, instance_id, EXTRACT(EPOCH FROM heartbeat_at) * 1000000000
		FROM kv_watch_registry
	`)
	if err != nil {
		return nil, fmt.Errorf("failed to list watch patterns: %w", err)
	}
	defer rows.Close()

	var patterns []*backend.WatchPatternRegistration
	for rows.Next() {
		pattern := &backend.WatchPatternRegistration{}
		var heartbeatNanos float64
		if err := rows.Scan(&pattern.PatternType, &pattern.PatternKey, &pattern.InstanceID, &heartbeatNanos); err != nil {
			return nil, fmt.Errorf("failed to scan watch pattern: %w", err)
		}
		pattern.HeartbeatAt = int64(heartbeatNanos)
		patterns = append(patterns, pattern)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("watch patterns iteration error: %w", err)
	}

	return patterns, nil
}

// CleanupStaleWatchPatterns removes patterns with heartbeat older than the given time.
// Returns the number of patterns removed.
func (s *Snapshot) CleanupStaleWatchPatterns(ctx context.Context, olderThan time.Time) (int64, error) {
	if s.closed {
		return 0, fmt.Errorf("snapshot is closed")
	}

	result, err := s.tx.Exec(ctx, `
		DELETE FROM kv_watch_registry WHERE heartbeat_at < $1
	`, olderThan)
	if err != nil {
		return 0, fmt.Errorf("failed to cleanup stale watch patterns: %w", err)
	}

	return result.RowsAffected(), nil
}

// GetCompactedRevision retrieves the compacted revision from storage.
func (s *Snapshot) GetCompactedRevision(ctx context.Context) (int64, error) {
	if s.closed {
		return 0, fmt.Errorf("snapshot is closed")
	}

	var revision int64
	err := s.tx.QueryRow(ctx, `
		SELECT compacted_revision FROM kv_compaction WHERE id = 1
	`).Scan(&revision)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("failed to get compacted revision: %w", err)
	}
	return revision, nil
}

// WatchIndexIteratorImpl implements backend.WatchIndexIterator
type WatchIndexIteratorImpl struct {
	rows    pgx.Rows
	current *backend.WatchIndexEntry
	valid   bool
	err     error
}

// Valid returns true if the iterator is positioned at a valid entry.
func (it *WatchIndexIteratorImpl) Valid() bool {
	return it.valid
}

// Next advances to the next entry.
func (it *WatchIndexIteratorImpl) Next() error {
	if it.rows == nil {
		return nil
	}

	if !it.rows.Next() {
		it.valid = false
		if err := it.rows.Err(); err != nil {
			it.err = err
			return err
		}
		return nil
	}

	entry := &backend.WatchIndexEntry{}
	err := it.rows.Scan(
		&entry.PatternType, &entry.PatternKey, &entry.Revision, &entry.Sequence,
		&entry.EventKey, &entry.EventType, &entry.EventValue, &entry.CreateRevision,
		&entry.ModRevision, &entry.Version, &entry.LeaseID, &entry.EventID, &entry.PrevEventID,
	)
	if err != nil {
		it.err = err
		it.valid = false
		return fmt.Errorf("failed to scan watch index entry: %w", err)
	}

	it.current = entry
	it.valid = true
	return nil
}

// Entry returns the current WatchIndexEntry.
func (it *WatchIndexIteratorImpl) Entry() *backend.WatchIndexEntry {
	return it.current
}

// Close releases resources associated with the iterator.
func (it *WatchIndexIteratorImpl) Close() {
	if it.rows != nil {
		it.rows.Close()
	}
}

// ============================================================
// StatelessSnapshot - Transaction-free reads for higher throughput
// ============================================================

// StatelessSnapshot provides read access WITHOUT transaction overhead.
// It runs queries directly on a connection without BEGIN/COMMIT.
// Use for simple queries where transaction isolation isn't needed.
type StatelessSnapshot struct {
	backend *Backend
	conn    *pgxpool.Conn
	ctx     context.Context
	closed  bool
}

// Ensure StatelessSnapshot implements backend.StatelessSnapshot
var _ backend.StatelessSnapshot = (*StatelessSnapshot)(nil)

// Close releases the connection back to the pool.
// Unlike Snapshot, there's no transaction to rollback.
func (s *StatelessSnapshot) Close() error {
	if s.closed {
		return nil
	}
	s.closed = true
	s.conn.Release()
	return nil
}

// RangeLatestEventIDs returns key/event_id pairs from kv_latest for the given range.
// This is the core method for Range queries - it doesn't join with kv_events.
func (s *StatelessSnapshot) RangeLatestEventIDs(ctx context.Context, startKey, endKey []byte, limit int) ([]LatestEntry, error) {
	if s.closed {
		return nil, fmt.Errorf("snapshot is closed")
	}

	var rows pgx.Rows
	var err error

	// Pre-allocate for typical result size
	entries := make([]LatestEntry, 0, latestEntriesPreallocSize)

	if len(endKey) == 0 {
		if limit > 0 {
			rows, err = s.conn.Query(ctx, `
				SELECT key, event_id FROM kv_latest
				WHERE key >= $1
				ORDER BY key
				LIMIT $2
			`, startKey, limit)
		} else {
			rows, err = s.conn.Query(ctx, `
				SELECT key, event_id FROM kv_latest
				WHERE key >= $1
				ORDER BY key
			`, startKey)
		}
	} else {
		if limit > 0 {
			rows, err = s.conn.Query(ctx, `
				SELECT key, event_id FROM kv_latest
				WHERE key >= $1 AND key < $2
				ORDER BY key
				LIMIT $3
			`, startKey, endKey, limit)
		} else {
			rows, err = s.conn.Query(ctx, `
				SELECT key, event_id FROM kv_latest
				WHERE key >= $1 AND key < $2
				ORDER BY key
			`, startKey, endKey)
		}
	}

	if err != nil {
		return nil, fmt.Errorf("failed to range latest event IDs: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var entry LatestEntry
		if err := rows.Scan(&entry.Key, &entry.EventID); err != nil {
			return nil, fmt.Errorf("failed to scan latest entry: %w", err)
		}
		entries = append(entries, entry)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("range latest event IDs row iteration error: %w", err)
	}

	return entries, nil
}

// RangeLatestEventIDsIter returns a streaming iterator over LatestEntry results.
// This is more memory-efficient than RangeLatestEventIDs for large result sets.
// Caller must call Close() when done.
func (s *StatelessSnapshot) RangeLatestEventIDsIter(ctx context.Context, startKey, endKey []byte) (backend.LatestEntryIterator, error) {
	if s.closed {
		return nil, fmt.Errorf("snapshot is closed")
	}

	var rows pgx.Rows
	var err error

	if len(endKey) == 0 {
		rows, err = s.conn.Query(ctx, `
			SELECT key, event_id FROM kv_latest
			WHERE key >= $1
			ORDER BY key
		`, startKey)
	} else {
		rows, err = s.conn.Query(ctx, `
			SELECT key, event_id FROM kv_latest
			WHERE key >= $1 AND key < $2
			ORDER BY key
		`, startKey, endKey)
	}

	if err != nil {
		return nil, fmt.Errorf("failed to create latest entry iterator: %w", err)
	}

	iter := &StreamingLatestEntryIterator{
		rows: rows,
		ctx:  ctx,
	}
	iter.advance() // Prime first entry

	return iter, nil
}

// BatchGetEventsByIDs fetches events by their event_ids from kv_events.
func (s *StatelessSnapshot) BatchGetEventsByIDs(ctx context.Context, eventIDs []int64) (map[int64]*Event, error) {
	if s.closed {
		return nil, fmt.Errorf("snapshot is closed")
	}

	if len(eventIDs) == 0 {
		return make(map[int64]*Event), nil
	}

	rows, err := s.conn.Query(ctx, `
		SELECT event_id, revision, key, value, event_type,
		       COALESCE(lease_id, 0), create_revision, mod_revision, version, COALESCE(prev_event_id, 0)
		FROM kv_events WHERE event_id = ANY($1::bigint[])
	`, eventIDs)
	if err != nil {
		return nil, fmt.Errorf("failed to batch get events by IDs: %w", err)
	}
	defer rows.Close()

	result := make(map[int64]*Event, len(eventIDs))
	for rows.Next() {
		event := &Event{}
		err := rows.Scan(&event.EventID, &event.Revision, &event.Key, &event.Value,
			&event.EventType, &event.LeaseID, &event.CreateRevision, &event.ModRevision, &event.Version, &event.PrevEventID)
		if err != nil {
			return nil, fmt.Errorf("failed to scan event row: %w", err)
		}
		result[event.EventID] = event
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("batch get events by IDs row iteration error: %w", err)
	}

	return result, nil
}

// GetLatestEventID returns the event_id for a key from kv_latest only.
func (s *StatelessSnapshot) GetLatestEventID(ctx context.Context, key []byte) (int64, bool, error) {
	if s.closed {
		return 0, false, fmt.Errorf("snapshot is closed")
	}

	var eventID int64
	err := s.conn.QueryRow(ctx, `
		SELECT event_id FROM kv_latest WHERE key = $1
	`, key).Scan(&eventID)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf("failed to get latest event ID: %w", err)
	}
	return eventID, true, nil
}

// GetEventByID retrieves a single event by its event_id.
func (s *StatelessSnapshot) GetEventByID(ctx context.Context, eventID int64) (*Event, error) {
	if s.closed {
		return nil, fmt.Errorf("snapshot is closed")
	}

	var event Event
	err := s.conn.QueryRow(ctx, `
		SELECT event_id, revision, key, value, event_type,
		       COALESCE(lease_id, 0), create_revision, mod_revision, version, COALESCE(prev_event_id, 0)
		FROM kv_events
		WHERE event_id = $1
	`, eventID).Scan(&event.EventID, &event.Revision, &event.Key, &event.Value,
		&event.EventType, &event.LeaseID, &event.CreateRevision, &event.ModRevision, &event.Version, &event.PrevEventID)

	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("failed to get event by ID: %w", err)
	}

	return &event, nil
}

// GetLatestEvent retrieves the latest event for a key (single query with JOIN).
func (s *StatelessSnapshot) GetLatestEvent(ctx context.Context, key []byte) (*Event, error) {
	if s.closed {
		return nil, fmt.Errorf("snapshot is closed")
	}

	var event Event
	err := s.conn.QueryRow(ctx, `
		SELECT e.event_id, e.revision, e.key, e.value, e.event_type,
		       COALESCE(e.lease_id, 0), e.create_revision, e.mod_revision, e.version, COALESCE(e.prev_event_id, 0)
		FROM kv_latest l
		JOIN kv_events e ON l.event_id = e.event_id
		WHERE l.key = $1
	`, key).Scan(&event.EventID, &event.Revision, &event.Key, &event.Value,
		&event.EventType, &event.LeaseID, &event.CreateRevision, &event.ModRevision, &event.Version, &event.PrevEventID)

	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("failed to get latest event: %w", err)
	}

	if event.EventType == EventTypeDelete {
		return nil, nil
	}

	return &event, nil
}

// RangeLatestEvents returns events for a key range using a single JOIN query.
func (s *StatelessSnapshot) RangeLatestEvents(ctx context.Context, startKey, endKey []byte, limit int) ([]*Event, error) {
	if s.closed {
		return nil, fmt.Errorf("snapshot is closed")
	}

	var rows pgx.Rows
	var err error

	if len(endKey) == 0 {
		if limit > 0 {
			rows, err = s.conn.Query(ctx, `
				SELECT e.event_id, e.revision, e.key, e.value, e.event_type,
				       COALESCE(e.lease_id, 0), e.create_revision, e.mod_revision, e.version, COALESCE(e.prev_event_id, 0)
				FROM kv_latest l
				JOIN kv_events e ON l.event_id = e.event_id
				WHERE l.key >= $1
				ORDER BY l.key
				LIMIT $2
			`, startKey, limit)
		} else {
			rows, err = s.conn.Query(ctx, `
				SELECT e.event_id, e.revision, e.key, e.value, e.event_type,
				       COALESCE(e.lease_id, 0), e.create_revision, e.mod_revision, e.version, COALESCE(e.prev_event_id, 0)
				FROM kv_latest l
				JOIN kv_events e ON l.event_id = e.event_id
				WHERE l.key >= $1
				ORDER BY l.key
			`, startKey)
		}
	} else {
		if limit > 0 {
			rows, err = s.conn.Query(ctx, `
				SELECT e.event_id, e.revision, e.key, e.value, e.event_type,
				       COALESCE(e.lease_id, 0), e.create_revision, e.mod_revision, e.version, COALESCE(e.prev_event_id, 0)
				FROM kv_latest l
				JOIN kv_events e ON l.event_id = e.event_id
				WHERE l.key >= $1 AND l.key < $2
				ORDER BY l.key
				LIMIT $3
			`, startKey, endKey, limit)
		} else {
			rows, err = s.conn.Query(ctx, `
				SELECT e.event_id, e.revision, e.key, e.value, e.event_type,
				       COALESCE(e.lease_id, 0), e.create_revision, e.mod_revision, e.version, COALESCE(e.prev_event_id, 0)
				FROM kv_latest l
				JOIN kv_events e ON l.event_id = e.event_id
				WHERE l.key >= $1 AND l.key < $2
				ORDER BY l.key
			`, startKey, endKey)
		}
	}

	if err != nil {
		return nil, fmt.Errorf("failed to range latest events: %w", err)
	}
	defer rows.Close()

	events := make([]*Event, 0, 100)
	for rows.Next() {
		event := &Event{}
		err := rows.Scan(&event.EventID, &event.Revision, &event.Key, &event.Value,
			&event.EventType, &event.LeaseID, &event.CreateRevision, &event.ModRevision, &event.Version, &event.PrevEventID)
		if err != nil {
			return nil, fmt.Errorf("failed to scan event row: %w", err)
		}
		events = append(events, event)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("range latest events row iteration error: %w", err)
	}

	return events, nil
}
