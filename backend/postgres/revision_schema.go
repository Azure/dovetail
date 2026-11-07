// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/Azure/dovetail/backend"
)

// revisionSchemaCache resolves the revision schema until fencing is observed
// active, then reuses that answer. Fencing is activated and deactivated only
// with every process offline, and a role's search_path or the schema layout
// changes only with Dovetail restarted, so a running process need not
// re-resolve per transaction. While fencing is inactive every call resolves,
// so activation is still observed.
type revisionSchemaCache struct {
	expected string
	active   atomic.Pointer[string]
}

func (c *revisionSchemaCache) resolve(ctx context.Context, q interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
}) (string, bool, error) {
	if schema := c.active.Load(); schema != nil {
		return *schema, true, nil
	}
	schema, active, err := resolveRevisionSchema(ctx, q, c.expected)
	if err == nil && active {
		c.active.Store(&schema)
	}
	return schema, active, err
}

// Validate actual search_path resolution, not current_schema(): an empty prefix
// must not hide fencing on the schema where unqualified data writes will land.
// Missing optional tables are allowed for partial legacy schemas, but every
// existing protected relation must resolve into the same namespace.
func resolveRevisionSchema(ctx context.Context, q interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
}, expected string) (string, bool, error) {
	names := []string{"kv_events", "kv_latest", "kv_leases", "kv_key_leases",
		"kv_watch_index", "kv_watch_sequences", "kv_watch_registry",
		"watch_registry_version", "watch_registry_ack", "kv_compaction",
		"cluster_metadata", "revision_seq", "revision_epoch", "revision_admission",
		"revision_allocator", "revision_watermark", "cluster_leader"}
	// Resolve each name in search-path order without repeated to_regclass catalog lookups.
	rows, err := q.Query(ctx, `WITH relation_names AS (SELECT name FROM unnest($1::text[]) AS names(name)),
		visible AS (
			SELECT c.relname, n.nspname, c.relkind,
				row_number() OVER (PARTITION BY c.relname ORDER BY paths.path_order) AS priority
			FROM unnest(current_schemas(true)) WITH ORDINALITY AS paths(schema_name,path_order)
			JOIN pg_catalog.pg_namespace n ON n.nspname=paths.schema_name
			JOIN pg_catalog.pg_class c ON c.relnamespace=n.oid
			JOIN relation_names names ON names.name=c.relname
		)
		SELECT names.name, COALESCE(v.nspname,''), COALESCE(v.relkind::text,'')
		FROM relation_names names LEFT JOIN visible v ON v.relname=names.name AND v.priority=1`, names)
	if err != nil {
		return "", false, fmt.Errorf("resolve revision relations: %w", err)
	}
	defer rows.Close()
	resolved := make(map[string]string, len(names))
	for rows.Next() {
		var name, schema, kind string
		if err := rows.Scan(&name, &schema, &kind); err != nil {
			return "", false, err
		}
		if schema != "" && kind != "r" && kind != "p" && kind != "S" {
			return "", false, fmt.Errorf("%w: unsupported relation %s", backend.ErrSchemaIncomplete, name)
		}
		resolved[name] = schema
	}
	if err := rows.Err(); err != nil {
		return "", false, err
	}
	schema := resolved["kv_events"]
	if schema == "" || (expected != "" && schema != expected) {
		return "", false, fmt.Errorf("%w: data namespace mismatch", backend.ErrSchemaIncomplete)
	}
	for name, actual := range resolved {
		if actual != "" && actual != schema {
			return "", false, fmt.Errorf("%w: relation %s resolves outside data namespace", backend.ErrSchemaIncomplete, name)
		}
	}
	active := resolved["revision_epoch"] != ""
	if active {
		for _, name := range []string{"kv_latest", "revision_admission", "revision_allocator", "revision_watermark", "cluster_leader", "kv_compaction"} {
			if resolved[name] != schema {
				return "", false, fmt.Errorf("%w: missing relation %s", backend.ErrSchemaIncomplete, name)
			}
		}
	} else if resolved["revision_admission"] != "" || resolved["revision_allocator"] != "" {
		return "", false, fmt.Errorf("%w: partial fencing metadata", backend.ErrSchemaIncomplete)
	}
	return schema, active, nil
}

func revisionSingleton(tag pgconn.CommandTag, err error) error {
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return backend.ErrSchemaIncomplete
	}
	return nil
}

// BootstrapRevisionFencing is deliberately NOT called by schema startup. The
// confirmation attests that ALL legacy instances and maintenance writers are
// stopped. A transaction atomically installs the protocol and its high-water cap.
// The caller must prevent concurrent users of the control pool and refresh all
// backend/other-instance pools before resuming leadership or traffic. A failed
// or ambiguous bootstrap is not retried and does not refresh connections.
func (c *RevisionCoordinator) BootstrapRevisionFencing(ctx context.Context, offlineConfirmed bool) (backend.RevisionState, error) {
	if !offlineConfirmed {
		return backend.RevisionState{}, backend.ErrRevisionOfflineRequired
	}
	tx, err := c.begin(ctx, 13)
	if err != nil {
		return backend.RevisionState{}, err
	}
	defer rollbackWithTimeout(tx)
	var present bool
	if err := tx.QueryRow(ctx, `SELECT to_regclass($1) IS NOT NULL`, c.table("revision_epoch")).Scan(&present); err != nil {
		return backend.RevisionState{}, err
	}
	if present {
		return backend.RevisionState{}, errors.New("revision fencing already initialized")
	}
	var watermarkRows, compactionRows int
	if err := tx.QueryRow(ctx, `SELECT (SELECT count(*) FROM `+c.table("revision_watermark")+` WHERE id),(SELECT count(*) FROM `+c.table("kv_compaction")+` WHERE id=1)`).Scan(&watermarkRows, &compactionRows); err != nil {
		return backend.RevisionState{}, err
	}
	if watermarkRows != 1 || compactionRows != 1 {
		return backend.RevisionState{}, fmt.Errorf("%w: missing legacy revision metadata singleton", backend.ErrSchemaIncomplete)
	}
	ddl := []string{
		`CREATE TABLE ` + c.table("revision_epoch") + ` (id BOOLEAN PRIMARY KEY CHECK(id), epoch BIGINT NOT NULL CHECK(epoch >= 0), owner TEXT NOT NULL, counter BIGINT NOT NULL CHECK(counter >= 0))`,
		`CREATE TABLE ` + c.table("revision_admission") + ` (id BOOLEAN PRIMARY KEY CHECK(id), epoch BIGINT NOT NULL CHECK(epoch >= 0), owner TEXT NOT NULL, open BOOLEAN NOT NULL, claim_id BIGINT NOT NULL CHECK(claim_id >= 0), claim_owner TEXT NOT NULL)`,
		`CREATE TABLE ` + c.table("revision_allocator") + ` (epoch BIGINT PRIMARY KEY CHECK(epoch >= 0), owner TEXT NOT NULL, floor BIGINT NOT NULL CHECK(floor >= 0), reserved_through BIGINT NOT NULL CHECK(reserved_through >= floor AND reserved_through < 9223372036854775807))`,
		`ALTER TABLE ` + c.table("cluster_leader") + ` ADD COLUMN claim_id BIGINT NOT NULL DEFAULT 0 CHECK(claim_id >= 0), ADD COLUMN ready BOOLEAN NOT NULL DEFAULT false, ADD COLUMN epoch BIGINT NOT NULL DEFAULT 0 CHECK(epoch >= 0)`,
		`ALTER TABLE ` + c.table("revision_watermark") + ` ADD COLUMN epoch BIGINT NOT NULL DEFAULT 0 CHECK(epoch >= 0), ADD COLUMN owner TEXT NOT NULL DEFAULT ''`,
	}
	for _, sql := range ddl {
		if _, err := tx.Exec(ctx, sql); err != nil {
			return backend.RevisionState{}, fmt.Errorf("create revision metadata: %w", err)
		}
	}
	var high int64
	err = tx.QueryRow(ctx, `SELECT GREATEST(1,
		(SELECT COALESCE(MAX(GREATEST(revision,mod_revision,create_revision)),0) FROM `+c.table("kv_events")+`),
		(SELECT COALESCE(MAX(GREATEST(revision,mod_revision,create_revision)),0) FROM `+c.table("kv_latest")+`),
		(SELECT visible_revision FROM `+c.table("revision_watermark")+` WHERE id),
		(SELECT compacted_revision FROM `+c.table("kv_compaction")+` WHERE id=1),
		(SELECT last_value FROM `+c.table("revision_seq")+`))`).Scan(&high)
	if err != nil {
		return backend.RevisionState{}, fmt.Errorf("read bootstrap cap: %w", err)
	}
	if high >= 9223372036854775806 {
		return backend.RevisionState{}, backend.ErrRevisionOverflow
	}
	for _, sql := range []string{
		`INSERT INTO ` + c.table("revision_epoch") + ` VALUES(true,0,'',0)`,
		`INSERT INTO ` + c.table("revision_admission") + ` VALUES(true,0,'',false,0,'')`,
		`INSERT INTO ` + c.table("cluster_leader") + ` (id,instance_id,grpc_address,heartbeat_at) VALUES(true,'','',now()) ON CONFLICT(id) DO UPDATE SET instance_id='',grpc_address='',claim_id=0,ready=false,epoch=0`,
	} {
		if err := revisionSingleton(tx.Exec(ctx, sql)); err != nil {
			return backend.RevisionState{}, err
		}
	}
	if err := revisionSingleton(tx.Exec(ctx, `INSERT INTO `+c.table("revision_allocator")+` VALUES(0,'',$1,$1)`, high)); err != nil {
		return backend.RevisionState{}, err
	}
	if err := revisionSingleton(tx.Exec(ctx, `UPDATE `+c.table("revision_watermark")+` SET visible_revision=$1,epoch=0,owner='',updated_at=now() WHERE id`, high)); err != nil {
		return backend.RevisionState{}, err
	}
	if err := commitRevisionControl(ctx, tx); err != nil {
		return backend.RevisionState{}, err
	}
	// Commit has already released its connection. Retire physical sessions with
	// pre-ALTER catalog caches, without closing the caller-owned pool itself.
	c.pool.Reset()
	return c.LoadRevisionState(ctx)
}

func (c *RevisionCoordinator) table(name string) string {
	return pgx.Identifier{c.schema, name}.Sanitize()
}
