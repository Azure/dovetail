package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/Azure/dovetail/pkg/logger"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Schema configuration constants.
const (
	// dropTimeout is the maximum time allowed for DROP TABLE statements during
	// schema migration. Short to avoid blocking startup if another connection
	// holds a lock on legacy tables.
	dropTimeout = 5 * time.Second

	// defaultFillFactor is the PostgreSQL fillfactor for the kv_latest table.
	// Set to 70% to leave room for HOT (Heap Only Tuple) updates, since
	// kv_latest rows are frequently updated in place.
	defaultFillFactor = 70

	// autovacuumScaleFactor is the autovacuum_vacuum_scale_factor and
	// autovacuum_analyze_scale_factor for high-churn tables (kv_leases).
	// Set to 1% instead of the default 20% to keep dead tuple counts low
	// and prevent table bloat under frequent lease renewals.
	autovacuumScaleFactor = "0.01"

	// initialPartitionCount is the number of kv_events partitions created at
	// schema initialization. Provides headroom for new deployments before
	// the partition manager needs to create additional partitions.
	initialPartitionCount = 6
)

func createSchema(pool *pgxpool.Pool, partitionSize int64) error {
	start := time.Now()
	ctx := context.Background()

	// ============================================================
	// Drop legacy tables
	// ============================================================
	// Use a short timeout for DROP statements to avoid blocking startup if
	// another connection holds a lock on these tables.
	dropCtx, dropCancel := context.WithTimeout(ctx, dropTimeout)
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
			PRIMARY KEY (revision, event_id)
		) PARTITION BY RANGE (revision)
	`)
	if err != nil {
		return fmt.Errorf("failed to create kv_events table: %w", err)
	}

	// Check if any partitions already exist on kv_events. If so, skip initial
	// partition creation entirely. This handles upgrades from older schemas that
	// used 1-indexed naming (r0001) — the existing partitions are functional
	// regardless of naming since PostgreSQL routes by range boundaries, not names.
	var hasPartitions bool
	_ = pool.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM pg_inherits
			WHERE inhparent = 'kv_events'::regclass
		)
	`).Scan(&hasPartitions)

	// Create initial partitions (PartitionSize revisions each).
	// Uses 0-indexed naming: kv_events_r{NNNN} where NNNN = partition number.
	// Partition 0 covers [1, PartitionSize], partition 1 covers [PartitionSize+1, 2*PartitionSize], etc.
	// Partition boundaries use exclusive upper bound (PostgreSQL RANGE semantics).
	if !hasPartitions {
		for i := int64(0); i < initialPartitionCount; i++ {
			pName := fmt.Sprintf("kv_events_r%04d", i)
			pMin := i*partitionSize + 1
			pMax := (i+1)*partitionSize + 1 // exclusive upper bound

			var partitionExists bool
			_ = pool.QueryRow(ctx, `
				SELECT EXISTS (
					SELECT 1 FROM pg_inherits i
					JOIN pg_class c ON i.inhrelid = c.oid
					WHERE c.relname = $1
				)
			`, pName).Scan(&partitionExists)

			if !partitionExists {
				_, err = pool.Exec(ctx, fmt.Sprintf(`
					CREATE TABLE IF NOT EXISTS %s
					PARTITION OF kv_events
					FOR VALUES FROM (%d) TO (%d)
				`, pName, pMin, pMax))
				if err != nil {
					return fmt.Errorf("failed to create %s partition: %w", pName, err)
				}
			}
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

	// Create event_id index for efficient joins from kv_latest.
	// Required because PRIMARY KEY is (revision, event_id), so event_id-only lookups
	// need a separate index. Without this, joins like "ON l.event_id = e.event_id"
	// require sequential scans.
	_, err = pool.Exec(ctx, `
		CREATE INDEX IF NOT EXISTS kv_events_event_id_idx ON kv_events (event_id)
	`)
	if err != nil {
		return fmt.Errorf("failed to create kv_events_event_id_idx: %w", err)
	}

	// Migration: Add prev_event_id column if it doesn't exist (for existing databases)
	_, _ = pool.Exec(ctx, `
		ALTER TABLE kv_events ADD COLUMN IF NOT EXISTS prev_event_id BIGINT NOT NULL DEFAULT 0
	`)

	// Migration: Drop unused indexes on kv_events. These indexes were only used for
	// range query sorting, which now uses denormalized columns in kv_latest.
	_, _ = pool.Exec(ctx, `DROP INDEX IF EXISTS kv_events_create_revision_idx`)
	_, _ = pool.Exec(ctx, `DROP INDEX IF EXISTS kv_events_mod_revision_idx`)
	_, _ = pool.Exec(ctx, `DROP INDEX IF EXISTS kv_events_version_idx`)
	logger.Debug("Schema: created kv_events", "duration", time.Since(start))

	// ============================================================
	// Phase 1.2: Create kv_latest table (materialized index)
	// ============================================================
	// One row per key, pointing to the latest event.
	// Configured with fillfactor for updates. Has event_id index for partition cleanup queries.
	_, err = pool.Exec(ctx, fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS kv_latest (
			key BYTEA PRIMARY KEY,
			event_id BIGINT NOT NULL,
			revision BIGINT NOT NULL
		) WITH (fillfactor = %d)
	`, defaultFillFactor))
	if err != nil {
		return fmt.Errorf("failed to create kv_latest table: %w", err)
	}

	// Migration: Add denormalized columns to kv_latest for range query optimization.
	// These columns eliminate the need to JOIN kv_events for filtering and sorting.
	_, _ = pool.Exec(ctx, `ALTER TABLE kv_latest ADD COLUMN IF NOT EXISTS mod_revision BIGINT`)
	_, _ = pool.Exec(ctx, `ALTER TABLE kv_latest ADD COLUMN IF NOT EXISTS create_revision BIGINT`)
	_, _ = pool.Exec(ctx, `ALTER TABLE kv_latest ADD COLUMN IF NOT EXISTS lease_id BIGINT DEFAULT 0`)
	_, _ = pool.Exec(ctx, `ALTER TABLE kv_latest ADD COLUMN IF NOT EXISTS version BIGINT`)
	_, _ = pool.Exec(ctx, `ALTER TABLE kv_latest ADD COLUMN IF NOT EXISTS event_type SMALLINT DEFAULT 0`)

	// Backfill migration: populate new columns from kv_events for existing data.
	// Only updates rows where mod_revision IS NULL (not yet backfilled).
	_, _ = pool.Exec(ctx, `
		UPDATE kv_latest l
		SET mod_revision = e.mod_revision,
		    create_revision = e.create_revision,
		    lease_id = COALESCE(e.lease_id, 0),
		    version = e.version,
		    event_type = e.event_type
		FROM kv_events e
		WHERE l.event_id = e.event_id
		  AND l.mod_revision IS NULL
	`)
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

	// Create indexes on denormalized columns for range query sorting/filtering.
	_, err = pool.Exec(ctx, `
		CREATE INDEX IF NOT EXISTS kv_latest_create_revision_idx ON kv_latest (create_revision)
	`)
	if err != nil {
		return fmt.Errorf("failed to create kv_latest_create_revision_idx: %w", err)
	}

	_, err = pool.Exec(ctx, `
		CREATE INDEX IF NOT EXISTS kv_latest_mod_revision_idx ON kv_latest (mod_revision)
	`)
	if err != nil {
		return fmt.Errorf("failed to create kv_latest_mod_revision_idx: %w", err)
	}

	_, err = pool.Exec(ctx, `
		CREATE INDEX IF NOT EXISTS kv_latest_version_idx ON kv_latest (version)
	`)
	if err != nil {
		return fmt.Errorf("failed to create kv_latest_version_idx: %w", err)
	}
	logger.Debug("Schema: created kv_latest indexes", "duration", time.Since(start))

	// ============================================================
	// Phase 1.3: Create kv_leases table (lease tracking)
	// ============================================================
	_, err = pool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS kv_leases (
			lease_id BIGINT PRIMARY KEY,
			ttl_seconds INTEGER NOT NULL,
			expires_at TIMESTAMPTZ NOT NULL,
			created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
			expired BOOLEAN NOT NULL DEFAULT false,
			expired_by TEXT,
			expired_at TIMESTAMPTZ
		)
	`)
	if err != nil {
		return fmt.Errorf("failed to create kv_leases table: %w", err)
	}

	// Add columns for multi-instance lease expiration tracking (for existing tables)
	_, _ = pool.Exec(ctx, `ALTER TABLE kv_leases ADD COLUMN IF NOT EXISTS expired BOOLEAN NOT NULL DEFAULT false`)
	_, _ = pool.Exec(ctx, `ALTER TABLE kv_leases ADD COLUMN IF NOT EXISTS expired_by TEXT`)
	_, _ = pool.Exec(ctx, `ALTER TABLE kv_leases ADD COLUMN IF NOT EXISTS expired_at TIMESTAMPTZ`)

	// Create expiration index for efficient cleanup (only non-expired leases)
	_, err = pool.Exec(ctx, `
		CREATE INDEX IF NOT EXISTS kv_leases_expires_at_idx ON kv_leases (expires_at) WHERE NOT expired
	`)
	if err != nil {
		return fmt.Errorf("failed to create kv_leases_expires_at_idx: %w", err)
	}

	// Tune autovacuum for high update frequency
	_, _ = pool.Exec(ctx, fmt.Sprintf(`
		ALTER TABLE kv_leases SET (
			autovacuum_vacuum_scale_factor = %s,
			autovacuum_analyze_scale_factor = %s
		)
	`, autovacuumScaleFactor, autovacuumScaleFactor))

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
			updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
		)
	`)
	if err != nil {
		return fmt.Errorf("failed to create kv_compaction table: %w", err)
	}

	// Insert default compaction row if not exists
	_, _ = pool.Exec(ctx, `
		INSERT INTO kv_compaction (id, compacted_revision)
		VALUES (1, 0)
		ON CONFLICT (id) DO NOTHING
	`)

	// Create partition metadata table to track partitions (revision-based)
	_, err = pool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS kv_partitions (
			partition_name TEXT PRIMARY KEY,
			min_revision BIGINT NOT NULL,
			max_revision BIGINT NOT NULL,
			created_at TIMESTAMPTZ NOT NULL DEFAULT now()
		)
	`)
	if err != nil {
		return fmt.Errorf("failed to create kv_partitions table: %w", err)
	}

	// Insert initial partition metadata (revision-based, partitionSize per partition).
	// Metadata boundaries use inclusive upper bound (unlike DDL which uses exclusive).
	// Guarded by hasPartitions: skip on existing databases to avoid duplicate metadata
	// when upgrading from 1-indexed to 0-indexed naming.
	if !hasPartitions {
		for i := int64(0); i < initialPartitionCount; i++ {
			pName := fmt.Sprintf("kv_events_r%04d", i)
			pMin := i*partitionSize + 1
			pMax := (i + 1) * partitionSize // inclusive upper bound

			_, _ = pool.Exec(ctx, `
				INSERT INTO kv_partitions (partition_name, min_revision, max_revision)
				VALUES ($1, $2, $3)
				ON CONFLICT (partition_name) DO NOTHING
			`, pName, pMin, pMax)
		}
	}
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
	// Uses INCREMENT BY partitionSize for efficient block allocation via nextval().
	// Sequences provide better performance than single-row table patterns for this use case.
	_, err = pool.Exec(ctx, fmt.Sprintf(`
		CREATE SEQUENCE IF NOT EXISTS revision_seq
			INCREMENT BY %d
			START WITH 0
			MINVALUE 0
			NO CYCLE
	`, partitionSize))
	if err != nil {
		return fmt.Errorf("failed to create revision_seq sequence: %w", err)
	}

	// ============================================================
	// Phase 1.7: Create cluster_leader table for leader election
	// ============================================================
	// Single-row table for leader election. Only one instance can be leader at a time.
	// Leader maintains leadership by heartbeating; if heartbeat lapses, another can claim.
	_, err = pool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS cluster_leader (
			id BOOLEAN PRIMARY KEY DEFAULT true CHECK (id = true),
			instance_id TEXT NOT NULL,
			grpc_address TEXT NOT NULL,
			acquired_at TIMESTAMPTZ NOT NULL DEFAULT now(),
			heartbeat_at TIMESTAMPTZ NOT NULL DEFAULT now()
		)
	`)
	if err != nil {
		return fmt.Errorf("failed to create cluster_leader table: %w", err)
	}
	logger.Debug("Schema: created cluster_leader table", "duration", time.Since(start))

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
