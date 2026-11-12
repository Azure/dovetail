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

	// kvEventsPartitions is the number of HASH partitions a new kv_events gets.
	// kv_events is append-only and every write inserts a row; hash-partitioning
	// by event_id spreads concurrent inserts across independent physical files,
	// each with its own relation-extension lock. event_id is the partition key
	// because it is part of the PRIMARY KEY (revision, event_id) and
	// hash-distributes uniformly (it is a shared IDENTITY sequence).
	//
	// The count is kept small because a lookup by event_id that is not a
	// constant at plan time (kv_latest JOIN kv_events ON event_id) cannot prune
	// partitions: its plan includes, and locks, every partition and its
	// indexes. With 32 partitions a point read took 201 relation locks, more
	// than the 64 fast-path lock slots of a default max_locks_per_transaction,
	// so every read went through the shared lock manager and reads stalled on
	// LWLock:LockManager under load. 8 partitions keep a read at about 50 locks.
	// Existing databases keep whatever complete hash layout they were created
	// with; see kvEventsPartitionCount.
	kvEventsPartitions = 8

	// ddlTimeout is the maximum time allowed for DDL statements during schema
	// migration. Only applies when a migration is actually needed (schemaIsComplete
	// returned false). Prevents hanging indefinitely on lock contention.
	// Set to 5 minutes to accommodate busy production databases where cumulative
	// lock contention on CREATE TABLE/INDEX IF NOT EXISTS can be significant.
	ddlTimeout = 5 * time.Minute

	// expectedTableCount is the number of tables createSchema creates, not
	// counting the range layout's rangeSchemaTables.
	// Update this whenever a new CREATE TABLE is added to createSchema.
	expectedTableCount = 9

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

// kvEventsStorageReloptionStatements returns the storage parameter statements
// for kv_events with the given number of hash partitions (0: an ordinary table).
func kvEventsStorageReloptionStatements(partitions int) []string {
	const reloptions = ` SET (
			autovacuum_vacuum_scale_factor = 0.01,
			autovacuum_analyze_scale_factor = 0.01,
			toast_tuple_target = 8160
		)`
	if partitions <= 0 {
		return []string{"ALTER TABLE kv_events" + reloptions}
	}
	statements := make([]string, partitions)
	for i := range partitions {
		statements[i] = fmt.Sprintf("ALTER TABLE kv_events_p%02d%s", i, reloptions)
	}
	return statements
}

// schemaIndexes returns the indexes createSchema creates for layout.
// IMPORTANT: update this when adding or removing indexes.
func schemaIndexes(layout kvEventsLayout) []string {
	if layout == kvEventsLayoutRangePartitioned {
		// The primary key (revision, event_id, tier) covers lookups by
		// revision and by (revision, event_id), and (key, revision) covers
		// lookups by key. Lookups by event_id carry the event's revision,
		// so there is no index on event_id alone (see the layout comment
		// in events_partitions.go).
		return []string{"kv_events_key_revision_idx", "kv_leases_expires_at_idx", "kv_key_leases_key_idx"}
	}
	return []string{
		"kv_events_revision_idx", "kv_events_key_idx", "kv_events_event_id_idx",
		"kv_events_key_revision_idx", "kv_leases_expires_at_idx", "kv_key_leases_key_idx",
	}
}

// legacyWatchTables are the tables of the removed watch-index delivery path
// (per-pattern watch index, its sequences, the pattern registry and its
// version). createSchema drops them; their presence makes the schema
// incomplete so that an upgraded database takes a DDL path that removes them.
var legacyWatchTables = []string{"kv_watch_index", "kv_watch_sequences", "kv_watch_registry", "watch_registry_version"}

// coreSchemaTables are the tables createSchema creates, except
// watch_registry_ack, which the targeted upgrade path may still have to add.
var coreSchemaTables = []string{
	"kv_events", "kv_latest", "kv_leases", "kv_key_leases",
	"cluster_metadata", "kv_compaction", "revision_watermark", "cluster_leader",
}

// dropLegacyWatchTables removes the legacy watch-index tables. Like the other
// legacy drops it is best-effort and bounded by dropTimeout, so a lock held
// elsewhere (for example by a still-running older instance) cannot block
// startup; a failed drop leaves the schema incomplete, so the next start
// retries it.
func dropLegacyWatchTables(ctx context.Context, pool *pgxpool.Pool) {
	dropCtx, dropCancel := context.WithTimeout(ctx, dropTimeout)
	defer dropCancel()
	for _, table := range legacyWatchTables {
		if _, err := pool.Exec(dropCtx, "DROP TABLE IF EXISTS "+table); err != nil {
			logger.Warn("Schema: failed to drop legacy watch table", "table", table, "error", err)
		}
	}
}

// onlyWatchTablesOutdated checks whether the database differs from the
// current schema only in its watch tables: the legacy watch-index tables are
// still present and/or watch_registry_ack is missing, while every other table
// exists. This is a migration bridge for databases created by older versions
// (with or without watch_registry_ack): it skips the ~50+ DDL statements for
// existing objects and only drops the legacy tables and creates the ack table.
// This avoids cumulative lock contention on busy production databases that
// caused the shared ddlTimeout to be exceeded.
//
// Indexes, the revision sequence and migration columns must already be
// current; anything else takes the full DDL path.
func onlyWatchTablesOutdated(ctx context.Context, pool *pgxpool.Pool, layout kvEventsLayout) (bool, error) {
	state, err := querySchemaState(ctx, pool, layout)
	if err != nil {
		return false, err
	}
	return state.coreTables == len(coreSchemaTables) &&
		state.rangeTables == state.wantRangeTables &&
		(state.ackTables == 0 || state.legacyTables > 0) &&
		state.indexes == state.wantIndexes &&
		state.sequences == expectedSequenceCount &&
		state.columns >= expectedMigrationColumnCount, nil
}

// schemaState counts the schema objects createSchema manages.
type schemaState struct {
	coreTables   int // present coreSchemaTables
	ackTables    int // 1 when watch_registry_ack exists
	legacyTables int // present legacyWatchTables
	rangeTables  int // present rangeSchemaTables
	indexes      int // present schemaIndexes of the layout
	sequences    int
	columns      int

	wantRangeTables int // rangeSchemaTables the layout needs
	wantIndexes     int // schemaIndexes of the layout
}

func (st schemaState) complete() bool {
	return st.coreTables+st.ackTables == expectedTableCount &&
		st.legacyTables == 0 &&
		st.rangeTables == st.wantRangeTables &&
		st.indexes == st.wantIndexes &&
		st.sequences == expectedSequenceCount &&
		st.columns >= expectedMigrationColumnCount
}

// querySchemaState reads the schema object counts of layout from the system
// catalogs.
func querySchemaState(ctx context.Context, pool *pgxpool.Pool, layout kvEventsLayout) (schemaState, error) {
	var rangeTables []string
	if layout == kvEventsLayoutRangePartitioned {
		rangeTables = rangeSchemaTables
	}
	indexes := schemaIndexes(layout)
	row := pool.QueryRow(ctx, `
		SELECT
			(SELECT COUNT(*)::int FROM pg_tables
			 WHERE schemaname = 'public' AND tablename = ANY($1::text[])
			) AS core_tables,
			(SELECT COUNT(*)::int FROM pg_tables
			 WHERE schemaname = 'public' AND tablename = 'watch_registry_ack'
			) AS ack_tables,
			(SELECT COUNT(*)::int FROM pg_tables
			 WHERE schemaname = 'public' AND tablename = ANY($2::text[])
			) AS legacy_tables,
			(SELECT COUNT(*)::int FROM pg_tables
			 WHERE schemaname = 'public' AND tablename = ANY($3::text[])
			) AS range_tables,
			(SELECT COUNT(*)::int FROM pg_indexes
			 WHERE schemaname = 'public' AND indexname = ANY($4::text[])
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
	`, coreSchemaTables, legacyWatchTables, rangeTables, indexes)

	st := schemaState{wantRangeTables: len(rangeTables), wantIndexes: len(indexes)}
	if err := row.Scan(&st.coreTables, &st.ackTables, &st.legacyTables, &st.rangeTables, &st.indexes, &st.sequences, &st.columns); err != nil {
		return schemaState{}, fmt.Errorf("failed to query schema completeness: %w", err)
	}
	return st, nil
}

// schemaIsComplete queries PostgreSQL system catalogs to determine whether all
// schema objects created by createSchema already exist. Returns (true, nil) when
// the schema is fully current so createSchema can skip all DDL.
//
// Catalog queries only acquire ACCESS SHARE on pg_catalog tables — they never
// touch user tables and therefore cannot block on or be blocked by concurrent
// DML against kv_events, kv_latest, etc.
//
// A database that still has any of the legacy watch-index tables is not
// complete, so that createSchema drops them.
//
// IMPORTANT: querySchemaState must be updated whenever createSchema gains new
// tables, indexes, sequences, or migration columns. The expected counts are
// defined as constants above.
func schemaIsComplete(ctx context.Context, pool *pgxpool.Pool, layout kvEventsLayout) (bool, error) {
	state, err := querySchemaState(ctx, pool, layout)
	if err != nil {
		return false, err
	}
	complete := state.complete()
	if complete && layout == kvEventsLayoutRangePartitioned {
		// Require the retained partition and contiguous tier-0 partitions up
		// to the horizon, so an incomplete layout takes the slow path.
		if err := checkKVEventsRangeTopology(ctx, pool); err != nil {
			logger.Info("Schema: kv_events range layout incomplete", "reason", err)
			return false, nil
		}
		return true, nil
	}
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
	bounds, err := kvEventsPartitionBounds(ctx, pool)
	if err != nil {
		return false, err
	}
	return kvEventsTopologyComplete(bounds), nil
}

// kvEventsPartitionBounds returns kv_events' child partitions by name, each
// with its bound expression lowercased and without whitespace.
func kvEventsPartitionBounds(ctx context.Context, pool *pgxpool.Pool) (map[string]string, error) {
	rows, err := pool.Query(ctx, `
		SELECT child.relname, pg_get_expr(child.relpartbound, child.oid)
		FROM pg_inherits i
		JOIN pg_class parent ON parent.oid = i.inhparent
		JOIN pg_class child ON child.oid = i.inhrelid
		JOIN pg_namespace n ON n.oid = parent.relnamespace
		WHERE n.nspname = 'public' AND parent.relname = 'kv_events'
	`)
	if err != nil {
		return nil, fmt.Errorf("failed to inspect kv_events partitions: %w", err)
	}
	defer rows.Close()

	bounds := make(map[string]string)
	for rows.Next() {
		var name, bound string
		if err := rows.Scan(&name, &bound); err != nil {
			return nil, fmt.Errorf("failed to scan kv_events partition: %w", err)
		}
		bounds[name] = strings.Join(strings.Fields(strings.ToLower(bound)), "")
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to iterate kv_events partitions: %w", err)
	}
	return bounds, nil
}

// KVEventsPartitions returns the partitions of the kv_events table that
// the search_path resolves, as identifiers qualified with each partition's
// own schema, in name order; nil when kv_events is not partitioned.
func (b *Backend) KVEventsPartitions(ctx context.Context) ([]string, error) {
	return listKVEventsPartitions(ctx, b.pool)
}

func listKVEventsPartitions(ctx context.Context, q interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
}) ([]string, error) {
	rows, err := q.Query(ctx, `
		SELECT n.nspname, c.relname
		FROM pg_inherits i
		JOIN pg_class c ON c.oid = i.inhrelid
		JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE i.inhparent = to_regclass('kv_events')
		ORDER BY c.relname`)
	if err != nil {
		return nil, fmt.Errorf("failed to list kv_events partitions: %w", err)
	}
	names, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (string, error) {
		var schema, name string
		err := row.Scan(&schema, &name)
		return pgx.Identifier{schema, name}.Sanitize(), err
	})
	if err != nil {
		return nil, fmt.Errorf("failed to list kv_events partitions: %w", err)
	}
	return names, nil
}

// kvEventsPartitionCount returns the hash modulus shared by the existing
// partitions in bounds: 0 when there are none, -1 when a bound is not a hash
// bound or the partitions disagree.
func kvEventsPartitionCount(bounds map[string]string) int {
	modulus := 0
	for _, bound := range bounds {
		var m, r int
		if n, err := fmt.Sscanf(bound, "forvalueswith(modulus%d,remainder%d)", &m, &r); err != nil || n != 2 || m <= 0 {
			return -1
		}
		if modulus != 0 && m != modulus {
			return -1
		}
		modulus = m
	}
	return modulus
}

// kvEventsTopologyComplete reports whether bounds is a complete hash layout:
// kv_events_p00..p<M-1> with remainders 0..M-1 of one modulus M. Any modulus is
// accepted, so a database created with an earlier partition count keeps it.
func kvEventsTopologyComplete(bounds map[string]string) bool {
	m := kvEventsPartitionCount(bounds)
	if m <= 0 || len(bounds) != m {
		return false
	}
	for i := range m {
		want := fmt.Sprintf("forvalueswith(modulus%d,remainder%d)", m, i)
		if bounds[fmt.Sprintf("kv_events_p%02d", i)] != want {
			return false
		}
	}
	return true
}

// ensureKVEvents creates kv_events using the selected backend-compatible
// layout. It never rewrites an existing ordinary table: converting live data
// to partitions requires a separately coordinated migration. If the existing
// relation is partitioned, the child partitions of its existing modulus (or
// kvEventsPartitions for a new parent) are ensured.
func ensureKVEvents(ctx context.Context, pool *pgxpool.Pool, layout kvEventsLayout) error {
	kind, err := kvEventsRelationKind(ctx, pool)
	if err != nil {
		return err
	}

	if kind == "" {
		partitionClause, tierColumn, primaryKey := "", "", "revision, event_id"
		switch layout {
		case kvEventsLayoutHashPartitioned:
			partitionClause = " PARTITION BY HASH (event_id)"
		case kvEventsLayoutRangePartitioned:
			// The primary key must contain both levels' partition keys.
			partitionClause = " PARTITION BY LIST (tier)"
			tierColumn = "\n\t\t\t\tprev_revision BIGINT NOT NULL DEFAULT 0,\n\t\t\t\ttier SMALLINT NOT NULL DEFAULT 0,"
			primaryKey = "revision, event_id, tier"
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
				created_at TIMESTAMPTZ NOT NULL DEFAULT now(),%s
				PRIMARY KEY (%s)
			)%s
		`, tierColumn, primaryKey, partitionClause))
		if err != nil {
			return fmt.Errorf("failed to create kv_events table (%s): %w", layout, err)
		}
		kind, err = kvEventsRelationKind(ctx, pool)
		if err != nil {
			return err
		}
	}

	if kind != "p" {
		if layout != kvEventsLayoutUnpartitioned {
			logger.Info("Schema: preserving existing unpartitioned kv_events table")
		}
		return nil
	}
	if layout == kvEventsLayoutRangePartitioned {
		return ensureKVEventsRange(ctx, pool)
	}

	bounds, err := kvEventsPartitionBounds(ctx, pool)
	if err != nil {
		return err
	}
	partitions := kvEventsPartitions
	if m := kvEventsPartitionCount(bounds); m > 0 {
		partitions = m
	}
	for i := range partitions {
		partSQL := fmt.Sprintf(
			`CREATE TABLE IF NOT EXISTS kv_events_p%02d PARTITION OF kv_events FOR VALUES WITH (MODULUS %d, REMAINDER %d)`,
			i, partitions, i)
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

	// Targeted upgrade path: if only the watch tables are outdated (legacy
	// watch-index tables present and/or watch_registry_ack missing), skip all
	// existing DDL and only drop and create those tables. This avoids ~50+ DDL
	// statements that acquire locks on existing objects — which on busy
	// production databases caused cumulative lock contention to exceed the
	// ddlTimeout.
	if onlyWatch, err := onlyWatchTablesOutdated(ctx, pool, layout); err == nil && onlyWatch {
		logger.Info("Schema upgrade: updating watch tables", "duration", time.Since(start))
		upgradeCtx, upgradeCancel := context.WithTimeout(ctx, ddlTimeout)
		defer upgradeCancel()
		dropLegacyWatchTables(upgradeCtx, pool)
		if err := createWatchRegistryAckTable(upgradeCtx, pool); err != nil {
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

	// The legacy watch-index delivery path (kv_watch_index, kv_watch_sequences,
	// kv_watch_registry, watch_registry_version) was removed; live watches
	// read kv_events directly. Remove its tables.
	dropLegacyWatchTables(ddlCtx, pool)

	logger.Debug("Schema: dropped legacy tables", "duration", time.Since(start))

	// ============================================================
	// Phase 1: Create kv_events table (append-only event log)
	// ============================================================
	if err := ensureKVEvents(ddlCtx, pool, layout); err != nil {
		return err
	}

	var err error
	if layout != kvEventsLayoutRangePartitioned {
		// Create revision index for watchers/replay
		_, err = pool.Exec(ddlCtx, `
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
	// require sequential scans. The range layout has none: its lookups by
	// event_id carry the revision (rangeLookupSQL) and use the primary key,
	// and every insert would otherwise maintain a second B-tree whose
	// rightmost leaf, like the primary key's, all concurrent writers share.
	if layout != kvEventsLayoutRangePartitioned {
		_, err = pool.Exec(ddlCtx, `
			CREATE INDEX IF NOT EXISTS kv_events_event_id_idx ON kv_events (event_id)
		`)
		if err != nil {
			return fmt.Errorf("failed to create kv_events_event_id_idx: %w", err)
		}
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
	//   - kv_latest_event_id_idx / kv_latest_prev_event_id_idx: compaction Phase 2 anti-join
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
	partitions := 0
	kind, kindErr := kvEventsRelationKind(ddlCtx, pool)
	if kindErr == nil && kind == "p" {
		var bounds map[string]string
		if bounds, kindErr = kvEventsPartitionBounds(ddlCtx, pool); kindErr == nil {
			partitions = max(kvEventsPartitionCount(bounds), 0)
		}
	}
	if kindErr != nil {
		logger.Warn("Schema: failed to inspect kv_events before setting storage parameters", "error", kindErr)
	} else if kind != "p" || partitions > 0 {
		for _, statement := range kvEventsStorageReloptionStatements(partitions) {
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
	// no longer supported. The range layout postdates these columns, so every
	// kv_latest row it has was written with them; it has no index on event_id
	// alone to join by either, so it skips them.
	if layout != kvEventsLayoutRangePartitioned {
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
	}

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
	// Phase 1.8: Create the compaction acknowledgement table
	// ============================================================
	if err := createWatchRegistryAckTable(ddlCtx, pool); err != nil {
		return err
	}
	logger.Debug("Schema: created watch_registry_ack table", "duration", time.Since(start))

	logger.Info("Schema initialized", "duration", time.Since(start))
	return nil
}

// createWatchRegistryAckTable creates the watch_registry_ack table. Extracted
// as a standalone function so the targeted upgrade path can call it directly
// without running the full DDL.
func createWatchRegistryAckTable(ctx context.Context, pool *pgxpool.Pool) error {
	// Per-instance ack table: each instance heartbeats its row (heartbeat_at,
	// which defines peer liveness) and records the compacted revision it has
	// applied. The compacted_revision column is used by SetCompactedRevision to
	// wait for all live peers to acknowledge the new compaction before
	// returning, ensuring no peer serves pre-compaction data after Compact
	// returns. acked_version is a legacy column of the removed watch registry;
	// it is kept so the table stays compatible.
	_, err := pool.Exec(ctx, `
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
