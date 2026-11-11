// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// Retiring a tier-0 leaf P = [lo, hi) whose upper bound is at or below the
// compacted revision C:
//
//  1. Its survivors move to kv_events_retained with a cross-partition
//     UPDATE ... SET tier = 1 (KVEventsSurvivorMoveSQL), under the shared
//     epoch guard, in key-range chunks, until a full pass moves nothing.
//     The update keeps event_id and revision, so every reference stays valid,
//     and each statement sees a row either in P or in the retained partition,
//     never both or neither.
//  2. The move check (KVEventsMoveCheckSQL): no survivor is still in P.
//  3. DETACH PARTITION ... CONCURRENTLY, outside any transaction and the
//     guard, then DROP TABLE, on a dedicated connection holding the
//     partition advisory lock (RetireKVEventsPartition).
//
// Leaves retire strictly lowest first, so the retained partition only holds
// revisions below the lowest tier-0 leaf. Retirement is correct whichever
// term runs it: it depends only on the durable compacted revision, that
// order and the move check, and each stays true once true.
//
// kv_events_partition_log records each leaf's state: attached, moving,
// moved, detaching, detached, dropped. ReconcileKVEventsPartitions, run when
// a maintainer starts, finalizes a detach left pending and drops leaves
// detached but not dropped.

// Partition log states.
const (
	KVEventsPartitionAttached  = "attached"
	KVEventsPartitionMoving    = "moving"
	KVEventsPartitionMoved     = "moved"
	KVEventsPartitionDetaching = "detaching"
	KVEventsPartitionDetached  = "detached"
	KVEventsPartitionDropped   = "dropped"
)

// kvEventsPartitionLockKey is the session advisory lock that serializes
// partition DDL outside the epoch guard (detach, finalize, drop) across
// processes.
const kvEventsPartitionLockKey = `SELECT pg_try_advisory_lock(hashtextextended('dovetail:kv_events_partitions', 0))`

// ErrKVEventsPartitionBusy reports that another process holds the partition
// advisory lock.
var ErrKVEventsPartitionBusy = errors.New("kv_events partition DDL is running elsewhere")

// KVEventsPartition is one tier-0 leaf.
type KVEventsPartition struct {
	Name   string
	Lo, Hi int64 // [Lo, Hi); Lo is 0 for MINVALUE
	State  string
	// Pending is whether a DETACH CONCURRENTLY of it is pending.
	Pending bool
	// Rows estimates its rows: pg_class.reltuples, or -1 when never analyzed.
	Rows float64
}

// KVEventsTierZeroPartitions lists the tier-0 leaves, lowest first.
func (b *Backend) KVEventsTierZeroPartitions(ctx context.Context) ([]KVEventsPartition, error) {
	rows, err := b.pool.Query(ctx, `
		SELECT c.relname, pg_get_expr(c.relpartbound, c.oid), i.inhdetachpending, c.reltuples,
			COALESCE((SELECT state FROM `+kvEventsPartitionLog+` WHERE name = c.relname), '')
		FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid
		WHERE i.inhparent = to_regclass($1)`, kvEventsLivePartition)
	if err != nil {
		return nil, fmt.Errorf("failed to list kv_events partitions: %w", err)
	}
	partitions, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (KVEventsPartition, error) {
		var p KVEventsPartition
		var bound string
		var tuples float32
		if err := row.Scan(&p.Name, &bound, &p.Pending, &tuples, &p.State); err != nil {
			return p, err
		}
		p.Rows = float64(tuples)
		var ok bool
		normalized := strings.ReplaceAll(strings.Join(strings.Fields(strings.ToLower(bound)), ""), "'", "")
		if p.Lo, p.Hi, ok = kvEventsRangeBounds(normalized); !ok {
			return p, fmt.Errorf("kv_events partition %s has unexpected bound %q", p.Name, bound)
		}
		return p, nil
	})
	if err != nil {
		return nil, fmt.Errorf("failed to list kv_events partitions: %w", err)
	}
	slices.SortFunc(partitions, func(a, b KVEventsPartition) int { return cmp.Compare(a.Lo, b.Lo) })
	return partitions, nil
}

// KVEventsSurvivorMoveSQL moves to kv_events_retained the survivors of
// tier-0 leaf [$1, $2) below compacted revision $3 among keys in [$4, $5)
// (NULL: unbounded), and returns how many it moved. Run it with
// pgx.QueryExecModeSimpleProtocol, so every bound is a literal and the
// planner prunes to P, the leaves in [hi, C) and the retained partition.
//
// The survivors are a key's last event below C when it lies in P (no event
// of the key in [hi, C)), and any event in P that kv_latest.prev_event_id
// names. That is a superset of what row compaction keeps: kv_latest's event
// is its key's last event, and the previous value of a key's first event at
// or after C is the key's last event below C. Per key it keeps the newest
// event below C, so a key's tombstone is never dropped while an older put of
// it is kept. The set does not depend on a snapshot: events below C never
// change, and once kv_latest stops naming an event it never names it again.
// A key's last event in P is taken over both tiers, so that a row an earlier
// attempt already moved still counts and a repeated move finds nothing more
// to move.
//
// The same statement deletes the retained rows (survivors of earlier
// retirements, all below P) of every key with an event in P, unless kv_latest
// names them: the key's events in P are newer, so no read at or after C
// needs them, and once P is dropped they would be an older put kept while a
// newer tombstone of the key went with P. kv_latest's previous value is the
// event right before the key's latest, so it is kept only when nothing in P
// lies between them. The delete touches tier-1 rows below P, the update
// tier-0 rows in P, so they never touch the same row.
const KVEventsSurvivorMoveSQL = `WITH last_in_p AS MATERIALIZED (
		SELECT DISTINCT ON (e.key) e.key, e.revision, e.event_id FROM kv_events e
		WHERE e.revision >= $1 AND e.revision < $2
		  AND ($4::bytea IS NULL OR e.key >= $4::bytea) AND ($5::bytea IS NULL OR e.key < $5::bytea)
		ORDER BY e.key, e.revision DESC, e.event_id DESC
	), keep AS MATERIALIZED (
		SELECT p.revision, p.event_id FROM last_in_p p
		WHERE NOT EXISTS (SELECT 1 FROM kv_events n WHERE n.tier = 0 AND n.key = p.key
			AND n.revision >= $2 AND n.revision < $3)
		UNION
		SELECT e.revision, e.event_id FROM kv_latest l
		JOIN kv_events e ON e.tier = 0 AND e.event_id = l.prev_event_id AND e.revision >= $1 AND e.revision < $2
		WHERE ($4::bytea IS NULL OR l.key >= $4::bytea) AND ($5::bytea IS NULL OR l.key < $5::bytea)
	), superseded AS (
		DELETE FROM kv_events r USING last_in_p p
		WHERE r.tier = 1 AND r.key = p.key AND r.revision < $1
		  AND NOT EXISTS (SELECT 1 FROM kv_latest l WHERE l.key = r.key AND (l.event_id = r.event_id OR l.prev_event_id = r.event_id))
		RETURNING 1
	)
	UPDATE kv_events e SET tier = 1 FROM keep k
	WHERE e.tier = 0 AND e.revision >= $1 AND e.revision < $2 AND e.revision = k.revision AND e.event_id = k.event_id`

// KVEventsMoveCheckSQL counts the survivors of tier-0 leaf [$1, $2) below
// compacted revision $3 still in the leaf; retirement requires zero. It is
// the survivor rule of KVEventsSurvivorMoveSQL itself: a key's last event
// below C when it lies in the leaf (no event of the key in [hi, C), and no
// newer one of the leaf in either tier), and any event of the leaf that
// kv_latest names. Checking only kv_latest would miss a key's last event
// below C that two later writes have pushed out of kv_latest. The rule only
// grows with C, so a leaf moved below an earlier C passes the check at a
// later one. Run it with pgx.QueryExecModeSimpleProtocol.
const KVEventsMoveCheckSQL = `SELECT count(*) FROM (
		SELECT e.revision, e.event_id FROM kv_events e
		WHERE e.tier = 0 AND e.revision >= $1 AND e.revision < $2
		  AND NOT EXISTS (SELECT 1 FROM kv_events m WHERE m.key = e.key AND m.revision >= $1 AND m.revision < $2
			AND (m.revision, m.event_id) > (e.revision, e.event_id))
		  AND NOT EXISTS (SELECT 1 FROM kv_events n WHERE n.tier = 0 AND n.key = e.key AND n.revision >= $2 AND n.revision < $3)
		UNION
		SELECT e.revision, e.event_id FROM kv_latest l JOIN kv_events e
		ON e.tier = 0 AND (e.event_id = l.event_id OR e.event_id = l.prev_event_id) AND e.revision >= $1 AND e.revision < $2
	) s`

// KVEventsSurvivorEstimate counts the kv_latest rows whose revision lies in
// p: a lower bound of its survivors, from one scan of kv_latest.
func (b *Backend) KVEventsSurvivorEstimate(ctx context.Context, p KVEventsPartition) (int64, error) {
	var n int64
	if err := b.pool.QueryRow(ctx, `SELECT count(*) FROM kv_latest WHERE revision >= $1 AND revision < $2`, p.Lo, p.Hi).Scan(&n); err != nil {
		return 0, fmt.Errorf("failed to estimate the survivors of %s: %w", p.Name, err)
	}
	return n, nil
}

// KVEventsPartitionRows counts the rows of a tier-0 leaf exactly, for a
// leaf whose statistics are missing.
func (b *Backend) KVEventsPartitionRows(ctx context.Context, p KVEventsPartition) (int64, error) {
	var n int64
	err := b.pool.QueryRow(ctx, `SELECT count(*) FROM kv_events WHERE tier = 0 AND revision >= $1 AND revision < $2`,
		pgx.QueryExecModeSimpleProtocol, p.Lo, p.Hi).Scan(&n)
	if err != nil {
		return 0, fmt.Errorf("failed to count kv_events partition %s: %w", p.Name, err)
	}
	return n, nil
}

// KVEventsChunkBounds returns key boundaries that split kv_latest into chunks
// of about keys keys each: chunk i is [bounds[i-1], bounds[i]), the first
// and last unbounded. Keys without a kv_latest row fall into the chunk that
// spans them, so the chunks cover every key. It reads all of kv_latest's
// keys (an index-only scan, when the visibility map allows) and runs once
// per move pass: a leaf's retirement costs a few such scans, against the
// leaf's rows moved or dropped.
func (b *Backend) KVEventsChunkBounds(ctx context.Context, keys int) ([][]byte, error) {
	if keys <= 0 {
		return nil, fmt.Errorf("invalid chunk size %d", keys)
	}
	rows, err := b.pool.Query(ctx, `SELECT key FROM (SELECT key, row_number() OVER (ORDER BY key) AS n FROM kv_latest) k
		WHERE n % $1 = 0 ORDER BY key`, keys)
	if err != nil {
		return nil, fmt.Errorf("failed to split kv_latest into chunks: %w", err)
	}
	bounds, err := pgx.CollectRows(rows, pgx.RowTo[[]byte])
	if err != nil {
		return nil, fmt.Errorf("failed to split kv_latest into chunks: %w", err)
	}
	return bounds, nil
}

// SetKVEventsPartitionState records a leaf's state in the log.
func (b *Backend) SetKVEventsPartitionState(ctx context.Context, name, state string) error {
	if _, err := b.pool.Exec(ctx, `UPDATE `+kvEventsPartitionLog+` SET state = $2, updated_at = now() WHERE name = $1`, name, state); err != nil {
		return fmt.Errorf("failed to record kv_events partition %s as %s: %w", name, state, err)
	}
	return nil
}

// kvEventsPartitionConn opens a dedicated connection that holds the
// partition advisory lock, for DDL that cannot run in a transaction block.
// The lock is a session lock: it is released with the connection, also on a
// crash.
func (b *Backend) kvEventsPartitionConn(ctx context.Context) (*pgx.Conn, error) {
	conn, err := pgx.ConnectConfig(ctx, b.pool.Config().ConnConfig.Copy())
	if err != nil {
		return nil, fmt.Errorf("failed to connect for kv_events partition DDL: %w", err)
	}
	var locked bool
	if err := conn.QueryRow(ctx, kvEventsPartitionLockKey).Scan(&locked); err != nil || !locked {
		_ = conn.Close(context.Background())
		if err != nil {
			return nil, fmt.Errorf("failed to take the kv_events partition lock: %w", err)
		}
		return nil, ErrKVEventsPartitionBusy
	}
	return conn, nil
}

// KVEventsDetachOptions bounds a detach. Zero values take defaults.
//
// There is no lock_timeout: it would also cut short the second phase, which
// waits for every transaction that holds a lock on kv_events, and leave the
// detach pending behind any long reader. The first phase's SHARE UPDATE
// EXCLUSIVE request on kv_events conflicts only with DDL, VACUUM and ANALYZE,
// so while it waits it blocks no read or write.
type KVEventsDetachOptions struct {
	// Timeout bounds the whole detach (default 5 minutes). A detach cut
	// short in its second phase is left pending, for
	// ReconcileKVEventsPartitions.
	Timeout time.Duration
	// hook, set by tests, runs after the named step.
	hook func(step string) error
}

// RetireKVEventsPartition detaches the moved tier-0 partition p with DETACH
// PARTITION CONCURRENTLY and drops it, on a dedicated connection holding the
// partition advisory lock, and returns how long the detach took. The caller
// has moved p's survivors and passed the move check; p must be the lowest
// tier-0 partition.
func (b *Backend) RetireKVEventsPartition(ctx context.Context, p KVEventsPartition, opts KVEventsDetachOptions) (time.Duration, error) {
	if opts.Timeout <= 0 {
		opts.Timeout = 5 * time.Minute
	}
	hook := func(step string) error {
		if opts.hook != nil {
			return opts.hook(step)
		}
		if b.retireHook != nil {
			return b.retireHook(step)
		}
		return nil
	}
	conn, err := b.kvEventsPartitionConn(ctx)
	if err != nil {
		return 0, err
	}
	defer func() { _ = conn.Close(context.Background()) }()
	if err := b.SetKVEventsPartitionState(ctx, p.Name, KVEventsPartitionDetaching); err != nil {
		return 0, err
	}
	if _, err := conn.Exec(ctx, fmt.Sprintf(`SET statement_timeout = '%dms'`, opts.Timeout.Milliseconds())); err != nil {
		return 0, fmt.Errorf("failed to bound the detach: %w", err)
	}
	if err := hook("detach"); err != nil {
		return 0, err
	}
	started := time.Now()
	if _, err := conn.Exec(ctx, `ALTER TABLE `+kvEventsLivePartition+` DETACH PARTITION `+pgx.Identifier{p.Name}.Sanitize()+` CONCURRENTLY`); err != nil {
		return time.Since(started), fmt.Errorf("failed to detach kv_events partition %s: %w", p.Name, err)
	}
	waited := time.Since(started)
	if err := b.SetKVEventsPartitionState(ctx, p.Name, KVEventsPartitionDetached); err != nil {
		return waited, err
	}
	if err := hook("detached"); err != nil {
		return waited, err
	}
	if err := dropDetachedKVEventsPartition(ctx, conn, p.Name); err != nil {
		return waited, err
	}
	return waited, b.SetKVEventsPartitionState(ctx, p.Name, KVEventsPartitionDropped)
}

// dropDetachedKVEventsPartition drops a detached partition. It refuses a
// table that is still a partition of kv_events.
func dropDetachedKVEventsPartition(ctx context.Context, conn *pgx.Conn, name string) error {
	var attached bool
	if err := conn.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_inherits WHERE inhrelid = to_regclass($1) AND inhparent = to_regclass($2))`, name, kvEventsLivePartition).Scan(&attached); err != nil {
		return fmt.Errorf("failed to inspect kv_events partition %s: %w", name, err)
	}
	if attached {
		return fmt.Errorf("kv_events partition %s is still attached", name)
	}
	if _, err := conn.Exec(ctx, `DROP TABLE IF EXISTS `+pgx.Identifier{name}.Sanitize()); err != nil {
		return fmt.Errorf("failed to drop detached kv_events partition %s: %w", name, err)
	}
	return nil
}

// KVEventsReconciliation reports what ReconcileKVEventsPartitions did.
type KVEventsReconciliation struct {
	Finalized, Dropped []string
}

// ReconcileKVEventsPartitions finishes retirements a crash or cancellation
// interrupted: it finalizes a detach left pending (ALTER TABLE ... DETACH
// PARTITION ... FINALIZE) and drops every partition the log records as
// detaching or detached that is no longer attached. A partition whose detach
// never started stays attached, and retirement simply runs again.
func (b *Backend) ReconcileKVEventsPartitions(ctx context.Context) (KVEventsReconciliation, error) {
	var done KVEventsReconciliation
	conn, err := b.kvEventsPartitionConn(ctx)
	if err != nil {
		return done, err
	}
	defer func() { _ = conn.Close(context.Background()) }()
	// FINALIZE waits like a detach's second phase.
	if _, err := conn.Exec(ctx, `SET statement_timeout = '300000ms'`); err != nil {
		return done, fmt.Errorf("failed to bound the reconciliation: %w", err)
	}
	rows, err := conn.Query(ctx, `SELECT c.relname FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid
		WHERE i.inhparent = to_regclass($1) AND i.inhdetachpending`, kvEventsLivePartition)
	if err != nil {
		return done, fmt.Errorf("failed to list pending kv_events detaches: %w", err)
	}
	pending, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return done, fmt.Errorf("failed to list pending kv_events detaches: %w", err)
	}
	for _, name := range pending {
		if _, err := conn.Exec(ctx, `ALTER TABLE `+kvEventsLivePartition+` DETACH PARTITION `+pgx.Identifier{name}.Sanitize()+` FINALIZE`); err != nil {
			return done, fmt.Errorf("failed to finalize the detach of kv_events partition %s: %w", name, err)
		}
		if err := b.SetKVEventsPartitionState(ctx, name, KVEventsPartitionDetached); err != nil {
			return done, err
		}
		done.Finalized = append(done.Finalized, name)
	}
	rows, err = conn.Query(ctx, `SELECT l.name FROM `+kvEventsPartitionLog+` l
		WHERE l.state IN ($1, $2)
		  AND NOT EXISTS (SELECT 1 FROM pg_inherits i WHERE i.inhrelid = to_regclass(l.name) AND i.inhparent = to_regclass($3))
		ORDER BY l.lo`, KVEventsPartitionDetaching, KVEventsPartitionDetached, kvEventsLivePartition)
	if err != nil {
		return done, fmt.Errorf("failed to list detached kv_events partitions: %w", err)
	}
	detached, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return done, fmt.Errorf("failed to list detached kv_events partitions: %w", err)
	}
	for _, name := range detached {
		if err := dropDetachedKVEventsPartition(ctx, conn, name); err != nil {
			return done, err
		}
		if err := b.SetKVEventsPartitionState(ctx, name, KVEventsPartitionDropped); err != nil {
			return done, err
		}
		done.Dropped = append(done.Dropped, name)
	}
	return done, nil
}

// IsKVEventsMoveConflict reports whether err is the serialization failure a
// move hits when another session moved the same row first.
func IsKVEventsMoveConflict(err error) bool {
	pgErr, ok := errors.AsType[*pgconn.PgError](err)
	return ok && pgErr.Code == "40001"
}
