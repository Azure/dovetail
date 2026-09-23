// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"errors"
	"fmt"
	"strings"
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

	// kvEventsPartitions is the number of HASH partitions for kv_events.
	// kv_events is append-only and every write inserts a row, so under high
	// write concurrency all backends serialise on the single relation-extension
	// lock (only one backend can add a page to a table's file at a time),
	// producing multi-second commit-latency tails. Hash-partitioning by event_id
	// spreads concurrent inserts across N independent physical files, each with
	// its own extension lock, so contention drops ~N-fold. event_id is the
	// partition key because it is part of the PRIMARY KEY (revision, event_id),
	// hash-distributes uniformly (it is a shared IDENTITY sequence), and keeps
	// partition pruning for the hot point-lookup path (kv_latest JOIN ON event_id
	// and BatchGetEventsByIDs).
	kvEventsPartitions = 32

	// ddlTimeout is the maximum time allowed for DDL statements during schema
	// migration. Only applies when a migration is actually needed (schemaIsComplete
	// returned false). Prevents hanging indefinitely on lock contention.
	// Set to 5 minutes to accommodate busy production databases where cumulative
	// lock contention on CREATE TABLE/INDEX IF NOT EXISTS can be significant.
	ddlTimeout = 5 * time.Minute

	// expectedTableCount is the number of tables createSchema creates.
	// Update this whenever a new CREATE TABLE is added to createSchema.
	expectedTableCount = 13

	// expectedIndexCount is the number of indexes createSchema creates.
	// IMPORTANT: update this when adding or removing indexes.
	expectedIndexCount = 10

	// expectedSequenceCount is the number of sequences createSchema creates.
	// Update this whenever a new CREATE SEQUENCE is added to createSchema.
	expectedSequenceCount = 1

	// expectedMigrationColumnCount is the minimum number of matching attname
	// occurrences across kv_events, kv_latest, kv_leases used to detect a fully
	// migrated schema. The check uses `columns >= expectedMigrationColumnCount`.
	// Update this whenever a new migration column is added to createSchema.
	//
	// Breakdown (attname occurrences across kv_events, kv_latest, kv_leases):
	//   kv_events:  prev_event_id, mod_revision, create_revision, lease_id, version, event_type, value = 7
	//   kv_latest:  prev_event_id, mod_revision, create_revision, lease_id, version, event_type        = 6
	//   kv_leases:  lease_id, expired, expired_by, expired_at                                          = 4
	//   Total = 17
	//
	// Note: 'value' is an original column of kv_events only; kv_latest is
	// metadata-only and reads the value by joining kv_events on event_id.
	expectedMigrationColumnCount = 17
)

type kvEventsLayout string

const (
	kvEventsLayoutUnpartitioned   kvEventsLayout = "unpartitioned"
	kvEventsLayoutHashPartitioned kvEventsLayout = "hash-partitioned"
)

func kvEventsLayoutForFlavor(flavor PGFlavor) kvEventsLayout {
	switch flavor {
	case PGFlavorVanilla, PGFlavorCitus:
		return kvEventsLayoutHashPartitioned
	default:
		// CockroachDB does not support PostgreSQL's PARTITION BY HASH syntax,
		// while Yugabyte turns 32 child partitions into expensive distributed
		// DDL without benefiting from PostgreSQL heap extension-lock mitigation.
		// Unknown forks take the conservative, portable layout as well.
		return kvEventsLayoutUnpartitioned
	}
}

func kvEventsStorageReloptionStatements(partitioned bool) []string {
	const reloptions = ` SET (
			autovacuum_vacuum_scale_factor = 0.01,
			autovacuum_analyze_scale_factor = 0.01,
			toast_tuple_target = 8160
		)`
	if !partitioned {
		return []string{"ALTER TABLE kv_events" + reloptions}
	}
	statements := make([]string, kvEventsPartitions)
	for i := range kvEventsPartitions {
		statements[i] = fmt.Sprintf("ALTER TABLE kv_events_p%02d%s", i, reloptions)
	}
	return statements
}

// missingNewTablesOnly checks whether the database has the original 11-table
// schema and only the 2 new watch-registry tables are missing. This is a
// one-time migration bridge: when upgrading from 11 tables to 13 tables, we
// can skip the ~50+ DDL statements for existing objects and jump directly to
// creating the new tables. This avoids cumulative lock contention on busy
// production databases that caused the shared ddlTimeout to be exceeded.
//
// Returns (true, nil) when the database has exactly 11 tables, 9 indexes,
// 1 sequence, and ≥15 migration columns — i.e. fully migrated except for
// the 2 new tables.
func missingNewTablesOnly(ctx context.Context, pool *pgxpool.Pool) (bool, error) {
	row := pool.QueryRow(ctx, `
		SELECT
			(SELECT COUNT(*)::int FROM pg_tables
			 WHERE schemaname = 'public'
			   AND tablename IN (
			     'kv_events','kv_latest','kv_leases','kv_key_leases',
			     'kv_watch_registry','kv_watch_index','kv_watch_sequences',
			     'cluster_metadata','kv_compaction','revision_watermark','cluster_leader'
			   )
			) AS existing_tables,
			(SELECT COUNT(*)::int FROM pg_tables
			 WHERE schemaname = 'public'
			   AND tablename IN ('watch_registry_version','watch_registry_ack')
			) AS new_tables
	`)

	var existingTables, newTables int
	if err := row.Scan(&existingTables, &newTables); err != nil {
		return false, fmt.Errorf("failed to query migration state: %w", err)
	}

	// All 11 original tables exist but neither new table has been created yet.
	return existingTables == 11 && newTables == 0, nil
}

// schemaIsComplete queries PostgreSQL system catalogs to determine whether all
// schema objects created by createSchema already exist. Returns (true, nil) when
// the schema is fully current so createSchema can skip all DDL.
//
// Catalog queries only acquire ACCESS SHARE on pg_catalog tables — they never
// touch user tables and therefore cannot block on or be blocked by concurrent
// DML against kv_events, kv_latest, etc.
//
// IMPORTANT: This function must be updated whenever createSchema gains new
// tables, indexes, sequences, or migration columns. The expected counts are
// defined as constants above.
func schemaIsComplete(ctx context.Context, pool *pgxpool.Pool, layout kvEventsLayout) (bool, error) {
	row := pool.QueryRow(ctx, `
		SELECT
			(SELECT COUNT(*)::int FROM pg_tables
			 WHERE schemaname = 'public'
			   AND tablename IN (
			     'kv_events','kv_latest','kv_leases','kv_key_leases',
			     'kv_watch_registry','kv_watch_index','kv_watch_sequences',
			     'cluster_metadata','kv_compaction','revision_watermark','cluster_leader',
			     'watch_registry_version','watch_registry_ack'
			   )
			) AS tables,
			(SELECT COUNT(*)::int FROM pg_indexes
			 WHERE schemaname = 'public'
			   AND indexname IN (
			     'kv_events_revision_idx','kv_events_key_idx','kv_events_event_id_idx',
			     'kv_events_key_revision_idx',
			     'kv_leases_expires_at_idx','kv_key_leases_key_idx',
			     'kv_watch_registry_heartbeat_idx',
			     'kv_watch_index_scan_idx','kv_watch_index_revision_idx',
			     'kv_watch_index_prev_event_id_idx'
			   )
			) AS indexes,
			(SELECT COUNT(*)::int FROM pg_sequences
			 WHERE schemaname = 'public'
			   AND sequencename = 'revision_seq'
			) AS sequences,
			(SELECT COUNT(*)::int
			 FROM pg_attribute a
			 JOIN pg_class c ON a.attrelid = c.oid
			 WHERE c.relnamespace = (SELECT oid FROM pg_namespace WHERE nspname = 'public')
			   AND c.relname IN ('kv_events','kv_latest','kv_leases')
			   AND a.attname IN (
			     'prev_event_id',
			     'mod_revision','create_revision','lease_id','version','event_type',
			     'value',
			     'expired','expired_by','expired_at'
			   )
			   AND a.attnum > 0
			   AND NOT a.attisdropped
			) AS columns
	`)

	var tables, indexes, sequences, columns int
	if err := row.Scan(&tables, &indexes, &sequences, &columns); err != nil {
		return false, fmt.Errorf("failed to query schema completeness: %w", err)
	}

	complete := tables == expectedTableCount &&
		indexes == expectedIndexCount &&
		sequences == expectedSequenceCount &&
		columns >= expectedMigrationColumnCount
	if !complete || layout != kvEventsLayoutHashPartitioned {
		return complete, nil
	}

	// Existing ordinary kv_events tables are a supported legacy layout and are
	// intentionally not rewritten at startup. For a partitioned parent, however,
	// require all children so an incomplete topology is repaired on the slow path.
	kind, err := kvEventsRelationKind(ctx, pool)
	if err != nil || kind != "p" {
		return complete, err
	}
	return kvEventsPartitionTopologyComplete(ctx, pool)
}

func kvEventsRelationKind(ctx context.Context, pool *pgxpool.Pool) (string, error) {
	var kind string
	err := pool.QueryRow(ctx, `
		SELECT c.relkind::text
		FROM pg_class c
		JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = 'public' AND c.relname = 'kv_events'
	`).Scan(&kind)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("failed to inspect kv_events relation kind: %w", err)
	}
	return kind, nil
}

func kvEventsPartitionTopologyComplete(ctx context.Context, pool *pgxpool.Pool) (bool, error) {
	rows, err := pool.Query(ctx, `
		SELECT child.relname, pg_get_expr(child.relpartbound, child.oid)
		FROM pg_inherits i
		JOIN pg_class parent ON parent.oid = i.inhparent
		JOIN pg_class child ON child.oid = i.inhrelid
		JOIN pg_namespace n ON n.oid = parent.relnamespace
		WHERE n.nspname = 'public' AND parent.relname = 'kv_events'
	`)
	if err != nil {
		return false, fmt.Errorf("failed to inspect kv_events partitions: %w", err)
	}
	defer rows.Close()

	seen := make(map[string]string, kvEventsPartitions)
	for rows.Next() {
		var name, bound string
		if err := rows.Scan(&name, &bound); err != nil {
			return false, fmt.Errorf("failed to scan kv_events partition: %w", err)
		}
		seen[name] = strings.Join(strings.Fields(strings.ToLower(bound)), "")
	}
	if err := rows.Err(); err != nil {
		return false, fmt.Errorf("failed to iterate kv_events partitions: %w", err)
	}
	if len(seen) != kvEventsPartitions {
		return false, nil
	}
	for i := range kvEventsPartitions {
		name := fmt.Sprintf("kv_events_p%02d", i)
		want := fmt.Sprintf("forvalueswith(modulus%d,remainder%d)", kvEventsPartitions, i)
		if seen[name] != want {
			return false, nil
		}
	}
	return true, nil
}

// ensureKVEvents creates kv_events using the selected backend-compatible
// layout. It never rewrites an existing ordinary table: converting live data
// to partitions requires a separately coordinated migration. If the existing
// relation is partitioned, all expected child partitions are ensured.
func ensureKVEvents(ctx context.Context, pool *pgxpool.Pool, layout kvEventsLayout) error {
	kind, err := kvEventsRelationKind(ctx, pool)
	if err != nil {
		return err
	}

	if kind == "" {
		partitionClause := ""
		if layout == kvEventsLayoutHashPartitioned {
			partitionClause = " PARTITION BY HASH (event_id)"
		}
		_, err = pool.Exec(ctx, fmt.Sprintf(`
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
			)%s
		`, partitionClause))
		if err != nil {
			return fmt.Errorf("failed to create kv_events table (%s): %w", layout, err)
		}
		kind, err = kvEventsRelationKind(ctx, pool)
		if err != nil {
			return err
		}
	}

	if kind != "p" {
		if layout == kvEventsLayoutHashPartitioned {
			logger.Info("Schema: preserving existing unpartitioned kv_events table")
		}
		return nil
	}

	for i := range kvEventsPartitions {
		partSQL := fmt.Sprintf(
			`CREATE TABLE IF NOT EXISTS kv_events_p%02d PARTITION OF kv_events FOR VALUES WITH (MODULUS %d, REMAINDER %d)`,
			i, kvEventsPartitions, i)
		if _, err := pool.Exec(ctx, partSQL); err != nil {
			return fmt.Errorf("failed to create kv_events partition %d: %w", i, err)
		}
	}

	complete, err := kvEventsPartitionTopologyComplete(ctx, pool)
	if err != nil {
		return err
	}
	if !complete {
		return errors.New("kv_events partition topology is incomplete or has invalid bounds")
	}
	return nil
}

func createSchema(pool *pgxpool.Pool, revisionBlockSize int64, layout kvEventsLayout) error {
	start := time.Now()
	ctx := context.Background()

	// Fast path: if all schema objects already exist, skip DDL entirely.
	// Catalog queries only touch pg_catalog — no locks on user tables.
	// This prevents indefinite blocking on CREATE INDEX / ALTER TABLE lock
	// acquisition when restarting against an established database.
	if complete, err := schemaIsComplete(ctx, pool, layout); err == nil && complete {
		logger.Info("Schema already current, skipping DDL", "duration", time.Since(start))
		return nil
	}

	// Targeted upgrade path: if the database has the original 11 tables and
	// only the 2 new watch-registry tables are missing, skip all existing DDL
	// and create just the new tables. This avoids ~50+ DDL statements that
	// acquire locks on existing objects — which on busy production databases
	// caused cumulative lock contention to exceed the ddlTimeout.
	if onlyNew, err := missingNewTablesOnly(ctx, pool); err == nil && onlyNew {
		logger.Info("Schema upgrade: adding watch registry version tables", "duration", time.Since(start))
		upgradeCtx, upgradeCancel := context.WithTimeout(ctx, ddlTimeout)
		defer upgradeCancel()
		if err := createWatchRegistryVersionTables(upgradeCtx, pool); err != nil {
			return err
		}
		if err := ensureKVEvents(upgradeCtx, pool, layout); err != nil {
			return err
		}
		logger.Info("Schema upgrade complete", "duration", time.Since(start))
		return nil
	}

	// Slow path: schema is incomplete (fresh database or pending migration).
	// Use a bounded context so DDL never hangs indefinitely on lock contention.
	ddlCtx, ddlCancel := context.WithTimeout(ctx, ddlTimeout)
	defer ddlCancel()

	// ============================================================
	// Drop legacy tables
	// ============================================================
	// Use a short timeout for DROP statements to avoid blocking startup if
	// another connection holds a lock on these tables.
	dropCtx, dropCancel := context.WithTimeout(ddlCtx, dropTimeout)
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
	if err := ensureKVEvents(ddlCtx, pool, layout); err != nil {
		return err
	}

	// Create revision index for watchers/replay
	_, err := pool.Exec(ddlCtx, `
		CREATE INDEX IF NOT EXISTS kv_events_revision_idx ON kv_events (revision)
	`)
	if err != nil {
		return fmt.Errorf("failed to create kv_events_revision_idx: %w", err)
	}

	// Create key index for efficient key lookups
	_, err = pool.Exec(ddlCtx, `
		CREATE INDEX IF NOT EXISTS kv_events_key_idx ON kv_events (key)
	`)
	if err != nil {
		return fmt.Errorf("failed to create kv_events_key_idx: %w", err)
	}

	// Create composite key+revision index for efficient key-filtered revision range scans.
	// Used by ForEachEventInRevisionRangeFiltered during historical replay to avoid scanning
	// all events in a revision range when only events for a specific key/prefix are needed.
	_, err = pool.Exec(ddlCtx, `
		CREATE INDEX IF NOT EXISTS kv_events_key_revision_idx ON kv_events (key, revision)
	`)
	if err != nil {
		return fmt.Errorf("failed to create kv_events_key_revision_idx: %w", err)
	}

	// Create event_id index for efficient joins from kv_latest.
	// Required because PRIMARY KEY is (revision, event_id), so event_id-only lookups
	// need a separate index. Without this, joins like "ON l.event_id = e.event_id"
	// require sequential scans.
	_, err = pool.Exec(ddlCtx, `
		CREATE INDEX IF NOT EXISTS kv_events_event_id_idx ON kv_events (event_id)
	`)
	if err != nil {
		return fmt.Errorf("failed to create kv_events_event_id_idx: %w", err)
	}

	// Migration: Add prev_event_id column if it doesn't exist (for existing databases)
	_, _ = pool.Exec(ddlCtx, `
		ALTER TABLE kv_events ADD COLUMN IF NOT EXISTS prev_event_id BIGINT NOT NULL DEFAULT 0
	`)

	// Migration: Drop unused indexes on kv_events. These indexes were only used for
	// range query sorting, which now uses denormalized columns in kv_latest.
	_, _ = pool.Exec(ddlCtx, `DROP INDEX IF EXISTS kv_events_create_revision_idx`)
	_, _ = pool.Exec(ddlCtx, `DROP INDEX IF EXISTS kv_events_mod_revision_idx`)
	_, _ = pool.Exec(ddlCtx, `DROP INDEX IF EXISTS kv_events_version_idx`)

	// Migration: Drop all secondary indexes on kv_latest to enable HOT (Heap Only Tuple)
	// updates. Any indexed column that changes on every UPSERT blocks HOT; with only the
	// primary key (key BYTEA) left, Postgres can update kv_latest rows in-place when a
	// free slot exists on the same heap page (fillfactor=70 reserves that space).
	//
	// Query impact:
	//   - kv_latest_event_id_idx / kv_latest_prev_event_id_idx: compaction Phase 3 anti-join
	//     is rewritten to join on l.key = e.key (PK scan) — valid because prev_event_id in
	//     kv_latest always references the same key's prior event.
	//   - kv_latest_version_idx: was ORDER BY only (SortByVersion); K8s never uses this sort.
	//   - kv_latest_create_revision_idx: WithMinCreateRev/WithMaxCreateRev + SortByCreate;
	//     K8s never uses these filters, so PK-range-scan + post-filter is acceptable.
	//   - kv_latest_mod_revision_idx: WithMinModRev/WithMaxModRev watch resumption (warm path);
	//     K8s always pairs with a key prefix so PK-range + post-filter is acceptable.
	_, _ = pool.Exec(ddlCtx, `DROP INDEX IF EXISTS kv_latest_event_id_idx`)
	_, _ = pool.Exec(ddlCtx, `DROP INDEX IF EXISTS kv_latest_create_revision_idx`)
	_, _ = pool.Exec(ddlCtx, `DROP INDEX IF EXISTS kv_latest_mod_revision_idx`)
	_, _ = pool.Exec(ddlCtx, `DROP INDEX IF EXISTS kv_latest_version_idx`)
	_, _ = pool.Exec(ddlCtx, `DROP INDEX IF EXISTS kv_latest_prev_event_id_idx`)

	// Tune autovacuum for kv_events: highest churn from bulk DELETEs during compaction.
	// toast_tuple_target = 8160 prevents PG from moving columns out-of-line unless the
	// row physically cannot fit on a page (>8 KB). Combined with SET STORAGE MAIN below,
	// this eliminates TOAST overhead for the vast majority of etcd values (≤8 KB).
	kind, kindErr := kvEventsRelationKind(ddlCtx, pool)
	if kindErr != nil {
		logger.Warn("Schema: failed to inspect kv_events before setting storage parameters", "error", kindErr)
	} else {
		for _, statement := range kvEventsStorageReloptionStatements(kind == "p") {
			if _, err := pool.Exec(ddlCtx, statement); err != nil {
				logger.Warn("Schema: failed to set kv_events storage parameters", "error", err)
			}
		}
	}

	// Migration: store key and value inline in the heap row to avoid TOAST overhead.
	// kv_events values are ≤2 KB (protobuf-encoded K8s objects) and keys are ~32-42 bytes;
	// TOAST adds a separate table write+read per row for negligible compression benefit.
	// MAIN tells PG to keep data inline unless the row truly cannot fit on a page (>8 KB).
	// Only affects new rows; existing TOASTed values remain until rewritten (VACUUM FULL).
	_, _ = pool.Exec(ddlCtx, `ALTER TABLE kv_events ALTER COLUMN value SET STORAGE MAIN`)
	_, _ = pool.Exec(ddlCtx, `ALTER TABLE kv_events ALTER COLUMN key SET STORAGE MAIN`)

	logger.Debug("Schema: created kv_events", "duration", time.Since(start))

	// ============================================================
	// Phase 1.2: Create kv_latest table (materialized index)
	// ============================================================
	// One row per key, pointing to the latest event.
	// Configured with fillfactor=70 to enable HOT (Heap Only Tuple) updates.
	// No secondary indexes — the PK (key BYTEA) is the only index, so every
	// column can change on UPSERT without blocking HOT. The compaction anti-join
	// and all range queries use PK scans with post-filtering instead.
	_, err = pool.Exec(ddlCtx, fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS kv_latest (
			key BYTEA PRIMARY KEY,
			event_id BIGINT NOT NULL,
			revision BIGINT NOT NULL
		) WITH (fillfactor = %d)
	`, defaultFillFactor))
	if err != nil {
		return fmt.Errorf("failed to create kv_latest table: %w", err)
	}

	// kv_latest stores denormalized metadata columns to keep range filtering/sorting
	// efficient. It is metadata-only: the current value lives in kv_events (source
	// of truth) and latest range/get reads fetch it by INNER JOIN on event_id.
	_, _ = pool.Exec(ddlCtx, `ALTER TABLE kv_latest ADD COLUMN IF NOT EXISTS mod_revision BIGINT`)
	_, _ = pool.Exec(ddlCtx, `ALTER TABLE kv_latest ADD COLUMN IF NOT EXISTS create_revision BIGINT`)
	_, _ = pool.Exec(ddlCtx, `ALTER TABLE kv_latest ADD COLUMN IF NOT EXISTS lease_id BIGINT DEFAULT 0`)
	_, _ = pool.Exec(ddlCtx, `ALTER TABLE kv_latest ADD COLUMN IF NOT EXISTS version BIGINT`)
	_, _ = pool.Exec(ddlCtx, `ALTER TABLE kv_latest ADD COLUMN IF NOT EXISTS event_type SMALLINT DEFAULT 0`)

	// Migration: Add prev_event_id to kv_latest so the compaction query can avoid
	// deleting kv_events rows still referenced as the previous version of a live key.
	// DEFAULT 0 means "no predecessor" — the same sentinel used in kv_events.
	_, _ = pool.Exec(ddlCtx, `ALTER TABLE kv_latest ADD COLUMN IF NOT EXISTS prev_event_id BIGINT DEFAULT 0`)

	// Backfill migration: populate new columns from kv_events for existing data.
	// NOTE: This branch assumes fresh schema creation for benchmarking and tests,
	// so these legacy backfills are retained only for defensive no-op compatibility.
	// They can be removed entirely in a future schema cleanup once old layouts are
	// no longer supported.
	_, _ = pool.Exec(ddlCtx, `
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

	// Backfill migration: populate prev_event_id from kv_events for existing rows.
	// Only updates rows where kv_events has a non-zero prev_event_id (i.e. the key
	// had a predecessor at the time of the last write). First-version keys have
	// prev_event_id = 0 in kv_events, so the condition avoids unnecessary writes.
	_, _ = pool.Exec(ddlCtx, `
		UPDATE kv_latest l
		SET prev_event_id = e.prev_event_id
		FROM kv_events e
		WHERE l.event_id = e.event_id
		  AND l.prev_event_id = 0
		  AND e.prev_event_id > 0
	`)

	logger.Debug("Schema: created kv_latest", "duration", time.Since(start))

	// Tune autovacuum for kv_latest: constant UPSERTs + tombstone DELETEs during compaction
	_, _ = pool.Exec(ddlCtx, `
		ALTER TABLE kv_latest SET (
			autovacuum_vacuum_scale_factor = 0.01,
			autovacuum_analyze_scale_factor = 0.005
		)
	`)
	logger.Debug("Schema: created kv_latest indexes", "duration", time.Since(start))

	// ============================================================
	// Phase 1.3: Create kv_leases table (lease tracking)
	// ============================================================
	_, err = pool.Exec(ddlCtx, `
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
	_, _ = pool.Exec(ddlCtx, `ALTER TABLE kv_leases ADD COLUMN IF NOT EXISTS expired BOOLEAN NOT NULL DEFAULT false`)
	_, _ = pool.Exec(ddlCtx, `ALTER TABLE kv_leases ADD COLUMN IF NOT EXISTS expired_by TEXT`)
	_, _ = pool.Exec(ddlCtx, `ALTER TABLE kv_leases ADD COLUMN IF NOT EXISTS expired_at TIMESTAMPTZ`)

	// Create expiration index for efficient cleanup.
	// Drop the old partial index (WHERE NOT expired) that doesn't match the query predicate.
	// The 'expired' column is unused — leases are deleted when expired, not marked expired=true.
	_, _ = pool.Exec(ddlCtx, `DROP INDEX IF EXISTS kv_leases_expires_at_idx`)
	_, err = pool.Exec(ddlCtx, `
		CREATE INDEX IF NOT EXISTS kv_leases_expires_at_idx ON kv_leases (expires_at)
	`)
	if err != nil {
		return fmt.Errorf("failed to create kv_leases_expires_at_idx: %w", err)
	}

	// Tune autovacuum for high update frequency
	_, _ = pool.Exec(ddlCtx, `
		ALTER TABLE kv_leases SET (
			autovacuum_vacuum_scale_factor = 0.01,
			autovacuum_analyze_scale_factor = 0.01
		)
	`)

	// ============================================================
	// Phase 1.4: Create kv_key_leases table (key-lease mapping)
	// ============================================================
	_, err = pool.Exec(ddlCtx, `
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
	_, err = pool.Exec(ddlCtx, `
		CREATE INDEX IF NOT EXISTS kv_key_leases_key_idx ON kv_key_leases (key)
	`)
	if err != nil {
		return fmt.Errorf("failed to create kv_key_leases_key_idx: %w", err)
	}
	logger.Debug("Schema: created lease tables", "duration", time.Since(start))

	// Create kv_watch_registry table for cluster-wide watch pattern tracking
	_, err = pool.Exec(ddlCtx, `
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
	_, err = pool.Exec(ddlCtx, `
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
	_, err = pool.Exec(ddlCtx, `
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
	_, err = pool.Exec(ddlCtx, `
		CREATE INDEX IF NOT EXISTS kv_watch_index_scan_idx
			ON kv_watch_index (pattern_type, pattern_key, revision, sequence)
	`)
	if err != nil {
		return fmt.Errorf("failed to create kv_watch_index_scan_idx: %w", err)
	}

	// Compaction index: efficient cleanup by revision
	_, err = pool.Exec(ddlCtx, `
		CREATE INDEX IF NOT EXISTS kv_watch_index_revision_idx
			ON kv_watch_index (revision)
	`)
	if err != nil {
		return fmt.Errorf("failed to create kv_watch_index_revision_idx: %w", err)
	}

	// Compaction Phase 3: anti-join index for prev_event_id lookups.
	// Without this index, Phase 3 seq-scans the entire kv_watch_index table
	// and builds a hash to check NOT EXISTS (prev_event_id = e.event_id).
	// With this index, Postgres uses an Index Only Scan per candidate row.
	_, err = pool.Exec(ddlCtx, `
		CREATE INDEX IF NOT EXISTS kv_watch_index_prev_event_id_idx
			ON kv_watch_index (prev_event_id)
	`)
	if err != nil {
		return fmt.Errorf("failed to create kv_watch_index_prev_event_id_idx: %w", err)
	}

	// Tune autovacuum for kv_watch_index: bulk DELETEs during compaction
	_, _ = pool.Exec(ddlCtx, `
		ALTER TABLE kv_watch_index SET (
			autovacuum_vacuum_scale_factor = 0.02,
			autovacuum_analyze_scale_factor = 0.02
		)
	`)

	// kv_watch_sequences tracks the next sequence number per pattern.
	// Sequence numbers ensure strict ordering within each pattern.
	_, err = pool.Exec(ddlCtx, `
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
	_, err = pool.Exec(ddlCtx, `
		CREATE TABLE IF NOT EXISTS cluster_metadata (
			id INTEGER PRIMARY KEY DEFAULT 1 CHECK (id = 1),
			cluster_id BIGINT NOT NULL
		)
	`)
	if err != nil {
		return fmt.Errorf("failed to create cluster_metadata table: %w", err)
	}

	// Create compaction metadata table
	_, err = pool.Exec(ddlCtx, `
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
	_, _ = pool.Exec(ddlCtx, `
		INSERT INTO kv_compaction (id, compacted_revision)
		VALUES (1, 0)
		ON CONFLICT (id) DO NOTHING
	`)
	logger.Debug("Schema: created metadata tables", "duration", time.Since(start))

	// ============================================================
	// Phase 1.6: Create revision watermark table and sequence
	// ============================================================
	// Range tracking is done in-memory by RevisionSequencer using a min-heap.
	// Only the watermark table and revision sequence remain.

	// Single-row watermark for visibility gating.
	// Events with revision <= visible_revision are safe to deliver.
	_, err = pool.Exec(ddlCtx, `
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
	_, _ = pool.Exec(ddlCtx, `
		INSERT INTO revision_watermark (id, visible_revision)
		VALUES (true, 0)
		ON CONFLICT (id) DO NOTHING
	`)

	// Create revision sequence for block allocation.
	// Uses INCREMENT BY revisionBlockSize for efficient block allocation via nextval().
	// Sequences provide better performance than single-row table patterns for this use case.
	_, err = pool.Exec(ddlCtx, fmt.Sprintf(`
		CREATE SEQUENCE IF NOT EXISTS revision_seq
			INCREMENT BY %d
			START WITH 0
			MINVALUE 0
			NO CYCLE
	`, revisionBlockSize))
	if err != nil {
		return fmt.Errorf("failed to create revision_seq sequence: %w", err)
	}

	// Migration: ensure existing sequences use the configured block size.
	// CREATE SEQUENCE IF NOT EXISTS does not alter an existing sequence's INCREMENT.
	_, _ = pool.Exec(ddlCtx, fmt.Sprintf(`
		ALTER SEQUENCE revision_seq INCREMENT BY %d
	`, revisionBlockSize))

	// ============================================================
	// Phase 1.7: Create cluster_leader table for leader election
	// ============================================================
	// Single-row table for leader election. Only one instance can be leader at a time.
	// Leader maintains leadership by heartbeating; if heartbeat lapses, another can claim.
	_, err = pool.Exec(ddlCtx, `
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

	// ============================================================
	// Phase 1.8: Create watch registry version tracking tables
	// ============================================================
	if err := createWatchRegistryVersionTables(ddlCtx, pool); err != nil {
		return err
	}
	logger.Debug("Schema: created watch registry version tables", "duration", time.Since(start))

	logger.Info("Schema initialized", "duration", time.Since(start))
	return nil
}

// createWatchRegistryVersionTables creates the watch_registry_version and
// watch_registry_ack tables. Extracted as a standalone function so the targeted
// upgrade path can call it directly without running the full DDL.
func createWatchRegistryVersionTables(ctx context.Context, pool *pgxpool.Pool) error {
	// Single-row table tracking the global watch registry version.
	// Incremented each time a new watch pattern is registered.
	_, err := pool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS watch_registry_version (
			id BOOLEAN PRIMARY KEY DEFAULT true CHECK (id = true),
			version BIGINT NOT NULL DEFAULT 0
		)
	`)
	if err != nil {
		return fmt.Errorf("failed to create watch_registry_version table: %w", err)
	}

	// Seed the version row so INCREMENT can always UPDATE.
	_, err = pool.Exec(ctx, `
		INSERT INTO watch_registry_version (id, version) VALUES (true, 0) ON CONFLICT DO NOTHING
	`)
	if err != nil {
		return fmt.Errorf("failed to seed watch_registry_version: %w", err)
	}

	// Per-instance ack table: each instance records the latest version it has loaded
	// and the compacted revision it has applied. The compacted_revision column is used
	// by SetCompactedRevision to wait for all peers to acknowledge the new compaction
	// before returning, ensuring no peer serves pre-compaction data after Compact returns.
	_, err = pool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS watch_registry_ack (
			instance_id TEXT PRIMARY KEY,
			acked_version BIGINT NOT NULL DEFAULT 0,
			startup_epoch BIGINT NOT NULL DEFAULT 0,
			heartbeat_at TIMESTAMPTZ NOT NULL DEFAULT now(),
			compacted_revision BIGINT NOT NULL DEFAULT 0
		)
	`)
	if err != nil {
		return fmt.Errorf("failed to create watch_registry_ack table: %w", err)
	}

	// Migration: add compacted_revision column to existing watch_registry_ack tables.
	// ALTER TABLE IF EXISTS ... ADD COLUMN IF NOT EXISTS is idempotent — safe to run
	// on fresh databases (where the CREATE TABLE above already includes the column)
	// and on existing databases that pre-date this column.
	_, err = pool.Exec(ctx, `
		ALTER TABLE watch_registry_ack
		ADD COLUMN IF NOT EXISTS compacted_revision BIGINT NOT NULL DEFAULT 0
	`)
	if err != nil {
		return fmt.Errorf("failed to add compacted_revision to watch_registry_ack: %w", err)
	}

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
