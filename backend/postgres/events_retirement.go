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

	"github.com/Azure/dovetail/backend"
)

// Retiring a tier-0 leaf P = [lo, hi) whose upper bound is at or below the
// compacted revision C:
//
//  1. Its survivors move to kv_events_retained with a cross-partition
//     UPDATE ... SET tier = 1 (KVEventsSurvivorMoveSQL), under the shared
//     epoch guard, in chunks of the leaf's keys.
//     The update keeps event_id and revision, so every reference stays valid,
//     and each statement sees a row either in P or in the retained partition,
//     never both or neither.
//  2. The move check (KVEventsMoveCheck): no survivor is still in P.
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

// kvEventsLeaf stands for the leaf's own table in the statements below;
// KVEventsMoveChunk replaces it with the quoted name of the leaf.
const kvEventsLeaf = "<leaf>"

// The statements below are written so that every scan follows a key, and
// none depends on the leaf's statistics. A leaf below the compacted revision
// has often never been analyzed, and the planner then estimates its revision
// range and tier = 0 at the defaults of a fraction of a percent each: a few
// rows for a leaf of a hundred million. Through kv_events, with those
// quals, it would then read the whole leaf by its primary key and sort it to
// find each next key, or join the chunk's kv_latest rows to the whole leaf
// with a nested loop over a materialized scan of it, at a cost proportional
// to the leaf's rows for every chunk however few keys it covers. So:
//
//   - The scans of the leaf alone name its table (kvEventsLeaf), without
//     the revision and tier quals, so the planner sizes it from its pages
//     and walks its (key, revision) index in order.
//   - Every join that probes a partition is a LATERAL subquery with LIMIT
//     or OFFSET 0, which the planner cannot flatten into a hash or merge
//     join over the whole partition: it runs once per key, with an equality
//     on the key as its index condition.
//
// Scans that span both tiers, or update rows into the retained partition, go
// through kv_events with literal bounds (pgx.QueryExecModeSimpleProtocol),
// so the planner prunes them to the leaf and the retained partition.

// kvEventsLeafKeysCTE enumerates the keys of tier-0 leaf [$1, $2) after key
// $4 (NULL: from the first), at most $5 of them, in key order, and finds each
// one's last event in [$1, $2) over both tiers (last_in_p). keys is a loose
// index scan: one descent of the leaf's (key, revision) index per key, so its
// cost follows the leaf's keys, not its rows; last_in_p is one backward probe
// of that index per key in the leaf and in the retained partition.
//
// The keys come from the leaf itself, not from kv_latest, so they include
// keys kv_latest no longer has: a key deleted in the leaf whose kv_latest
// tombstone compaction removed still has its tombstone there. A key with no
// tier-0 row left in the leaf is not enumerated: nothing of it is left to
// move, and the statement that moved its last event in the leaf also deleted
// its superseded retained rows. One that kv_latest named then and has
// stopped naming since is only an older put below a kept newer event of the
// key, which row compaction of the retained partition deletes.
const kvEventsLeafKeysCTE = `RECURSIVE keys(key, n) AS (
		(SELECT e.key, 1 FROM ` + kvEventsLeaf + ` e WHERE $4::bytea IS NULL OR e.key > $4::bytea ORDER BY e.key LIMIT 1)
		UNION ALL
		SELECT (SELECT e.key FROM ` + kvEventsLeaf + ` e WHERE e.key > k.key ORDER BY e.key LIMIT 1), k.n + 1
		FROM keys k WHERE k.key IS NOT NULL AND k.n < $5
	), last_in_p AS MATERIALIZED (
		SELECT k.key, x.revision, x.event_id, x.tier FROM keys k CROSS JOIN LATERAL (
			SELECT e.revision, e.event_id, e.tier FROM kv_events e
			WHERE e.key = k.key AND e.revision >= $1 AND e.revision < $2
			ORDER BY e.revision DESC, e.event_id DESC LIMIT 1) x
	)`

// kvEventsLastBelowC selects a key's last event below C when it lies in
// tier-0 leaf [$1, $2): its last event in the leaf over both tiers
// (last_in_p), still in tier 0, with no event of the key in [$2, $3).
const kvEventsLastBelowC = `SELECT p.revision, p.event_id FROM last_in_p p
		LEFT JOIN LATERAL (SELECT 1 AS hit FROM kv_events n WHERE n.tier = 0 AND n.key = p.key
			AND n.revision >= $2 AND n.revision < $3 LIMIT 1) n ON true
		WHERE p.tier = 0 AND n.hit IS NULL`

// kvEventsLatestInLeaf pairs each key's kv_latest row l with the key's last
// two events still in tier-0 leaf [$1, $2) (x), for a filter on x.event_id.
// Whichever of the events kv_latest names are still in the leaf are among
// them: l.event_id is the key's last event, and l.prev_event_id the one
// right before it.
const kvEventsLatestInLeaf = `SELECT x.revision, x.event_id FROM keys k JOIN kv_latest l ON l.key = k.key
		CROSS JOIN LATERAL (SELECT e.revision, e.event_id FROM ` + kvEventsLeaf + ` e WHERE e.key = l.key
			ORDER BY e.revision DESC LIMIT 2) x`

// KVEventsSurvivorMoveSQL moves to kv_events_retained the survivors of
// tier-0 leaf [$1, $2) below compacted revision $3 among the next $5 keys of
// the leaf after key $4 (see kvEventsLeafKeysCTE), and returns how many rows
// it moved, how many keys it covered and the last of them: the next chunk
// starts after it, and a chunk covering fewer than $5 keys was the last. Run
// it with KVEventsMoveChunk. Its cost follows the chunk's keys: a few index
// probes per key, however many versions of it the leaf holds, whatever the
// leaf's statistics.
//
// The survivors are a key's last event below C when it lies in P (no event
// of the key in [hi, C)), and any event in P that kv_latest.prev_event_id
// names. That is a superset of what row compaction keeps: kv_latest's event
// is its key's last event, and the previous value of a key's first event at
// or after C is the key's last event below C. Per key it keeps the newest
// event below C, so a key's tombstone is never dropped while an older put of
// it is kept. The set does not depend on a snapshot: events below C never
// change, and once kv_latest stops naming an event it never names it again.
// So chunks can run in any order and be retried. A key's last event in P is
// taken over both tiers, so that a row an earlier attempt already moved still
// counts and a repeated move finds nothing more to move. kv_latest's previous
// value is the same key's event, so a key that has one in P is among the
// leaf's keys.
//
// The same statement deletes the retained rows (survivors of earlier
// retirements, all below P) of every key with an event in P, unless kv_latest
// names them: the key's events in P are newer, so no read at or after C
// needs them, and once P is dropped they would be an older put kept while a
// newer tombstone of the key went with P. kv_latest's previous value is the
// event right before the key's latest, so it is kept only when nothing in P
// lies between them. The delete touches tier-1 rows below P, the update
// tier-0 rows in P, so they never touch the same row.
const KVEventsSurvivorMoveSQL = `WITH ` + kvEventsLeafKeysCTE + `, keep AS MATERIALIZED (
		` + kvEventsLastBelowC + `
		UNION
		` + kvEventsLatestInLeaf + ` WHERE x.event_id = l.prev_event_id
	), stale AS MATERIALIZED (
		SELECT x.revision, x.event_id FROM last_in_p p CROSS JOIN LATERAL (
			SELECT r.revision, r.event_id FROM kv_events r WHERE r.tier = 1 AND r.key = p.key AND r.revision < $1 OFFSET 0) x
		WHERE NOT EXISTS (SELECT 1 FROM kv_latest l WHERE l.key = p.key AND (l.event_id = x.event_id OR l.prev_event_id = x.event_id))
	), superseded AS (
		DELETE FROM kv_events r USING stale s
		WHERE r.tier = 1 AND r.revision < $1 AND r.revision = s.revision AND r.event_id = s.event_id
		RETURNING 1
	), moved AS (
		UPDATE kv_events e SET tier = 1 FROM keep k
		WHERE e.tier = 0 AND e.revision >= $1 AND e.revision < $2 AND e.revision = k.revision AND e.event_id = k.event_id
		RETURNING 1
	)
	SELECT (SELECT count(*) FROM moved), (SELECT count(key) FROM keys),
		(SELECT k.key FROM keys k WHERE k.key IS NOT NULL ORDER BY k.n DESC LIMIT 1)`

// KVEventsMoveCheckSQL counts the survivors of tier-0 leaf [$1, $2) below
// compacted revision $3 still in the leaf, among the next $5 keys of the
// leaf after key $4, and returns that count, the keys covered and the last
// of them, as KVEventsSurvivorMoveSQL does; retirement requires zero over
// every chunk (KVEventsMoveCheck). It is the survivor rule of
// KVEventsSurvivorMoveSQL itself: a key's last event below C when it lies in
// the leaf (no event of the key in [hi, C), and no newer one of the leaf in
// either tier), and any event of the leaf that kv_latest names. Checking
// only kv_latest would miss a key's last event below C that two later writes
// have pushed out of kv_latest. A key with no tier-0 row left has nothing
// left to count. Run it with KVEventsMoveChunk.
//
// The survivors only shrink as C grows: a key's last event below a later C
// is the same one or lies at or after the earlier C, outside the leaf. So a
// leaf moved below an earlier C passes the check at a later one, but not
// the other way round once row compaction of the retained partition has run
// at a later C than the check's: it deletes a moved survivor that a newer
// event of its key, below its C, made unnecessary, and the key's last event
// in the leaf over both tiers is then an older tier-0 row with no event of
// the key in [hi, the check's C), which counts. A move check at that older C
// finds the row, the move moves it, compaction deletes it, and so on: the
// move never converges. So check at a C at least as new as any compaction
// whose deletes the check's snapshot sees (KVEventsMoveCheck).
const KVEventsMoveCheckSQL = `WITH ` + kvEventsLeafKeysCTE + `
	SELECT (SELECT count(*) FROM (
		` + kvEventsLastBelowC + `
		UNION
		` + kvEventsLatestInLeaf + ` WHERE x.event_id IN (l.event_id, l.prev_event_id)
	) s), (SELECT count(key) FROM keys),
		(SELECT k.key FROM keys k WHERE k.key IS NOT NULL ORDER BY k.n DESC LIMIT 1)`

// KVEventsMoveChunkResult is what one chunk of KVEventsSurvivorMoveSQL or
// KVEventsMoveCheckSQL reports.
type KVEventsMoveChunkResult struct {
	// Rows is the rows moved, or the survivors counted.
	Rows int64
	// Keys is the leaf's keys the chunk covered, Last the last of them.
	Keys int
	Last []byte
}

// Done reports whether the chunk, asked for limit keys, was the leaf's last.
func (r KVEventsMoveChunkResult) Done(limit int) bool { return r.Keys < limit }

// KVEventsMoveStatementTimeout bounds one statement of the survivor move or
// the move check on the server (statement_timeout). The move runs within
// backend.RevisionOperationTimeout, a client deadline: when it expires, the
// client gives up on the connection, but PostgreSQL keeps running the
// statement until it next writes to the client, which a statement that only
// reads may not do for minutes, holding back the xmin horizon all along.
// The server-side bound fires first, so the statement stops on the server
// and its transaction rolls back on a live connection. Either surfaces as
// IsKVEventsMoveTimeout, which splits the chunk.
const KVEventsMoveStatementTimeout = backend.RevisionOperationTimeout - time.Second

// KVEventsMoveChunk runs sql, KVEventsSurvivorMoveSQL or
// KVEventsMoveCheckSQL, over the next limit keys of p after key after (nil:
// from the first) below compacted revision c. A positive timeout bounds the
// statement with statement_timeout, set for it alone; q must then be a
// transaction, as a local setting outside one has no effect.
func KVEventsMoveChunk(ctx context.Context, q interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}, sql string, p KVEventsPartition, c int64, after []byte, limit int, timeout time.Duration) (KVEventsMoveChunkResult, error) {
	var res KVEventsMoveChunkResult
	if limit <= 0 {
		return res, fmt.Errorf("invalid chunk size %d", limit)
	}
	var restore string
	if timeout > 0 {
		if err := q.QueryRow(ctx, `SELECT current_setting('statement_timeout')`).Scan(&restore); err != nil {
			return res, fmt.Errorf("failed to read statement_timeout: %w", err)
		}
		if err := setLocalStatementTimeout(ctx, q, fmt.Sprintf("%dms", max(timeout.Milliseconds(), 1))); err != nil {
			return res, err
		}
	}
	sql = strings.ReplaceAll(sql, kvEventsLeaf, pgx.Identifier{p.Name}.Sanitize())
	var keys int64
	if err := q.QueryRow(ctx, sql, pgx.QueryExecModeSimpleProtocol, p.Lo, p.Hi, c, after, limit).Scan(&res.Rows, &keys, &res.Last); err != nil {
		return res, err
	}
	res.Keys = int(keys)
	if timeout > 0 {
		// The transaction's later statements, its COMMIT among them, keep
		// the bound they had.
		if err := setLocalStatementTimeout(ctx, q, restore); err != nil {
			return res, err
		}
	}
	return res, nil
}

func setLocalStatementTimeout(ctx context.Context, q interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}, value string) error {
	var set string
	if err := q.QueryRow(ctx, `SELECT set_config('statement_timeout', $1, true)`, value).Scan(&set); err != nil {
		return fmt.Errorf("failed to set statement_timeout: %w", err)
	}
	return nil
}

// kvEventsMoveCheckChunkKeys is how many of a leaf's keys one statement of
// KVEventsMoveCheck covers at most: a read-only statement, a few index
// probes per key, kept short so it does not hold back the xmin horizon. A
// statement cut short by its timeout runs again over a quarter of its keys,
// down to kvEventsMoveCheckMinChunkKeys, as the move's chunks do; each
// chunk that completes doubles the size again.
const (
	kvEventsMoveCheckChunkKeys    = 10000
	kvEventsMoveCheckMinChunkKeys = 16
)

// KVEventsMoveCheck counts the survivors of tier-0 leaf p still in it
// (KVEventsMoveCheckSQL), one chunk of its keys per statement; retirement
// requires zero. Each chunk checks below the durable compacted revision as
// its own snapshot sees it, or c if that is higher (kvEventsMoveCheckChunk).
// Each statement is bounded like a move chunk.
func (b *Backend) KVEventsMoveCheck(ctx context.Context, p KVEventsPartition, c int64) (int64, error) {
	var total int64
	var after []byte
	limit := kvEventsMoveCheckChunkKeys
	for {
		res, err := b.kvEventsMoveCheckChunk(ctx, p, c, after, limit)
		if err != nil {
			if ctx.Err() == nil && IsKVEventsMoveTimeout(err) && limit > kvEventsMoveCheckMinChunkKeys {
				limit = max(limit/4, kvEventsMoveCheckMinChunkKeys)
				continue
			}
			return total, fmt.Errorf("failed to check the survivor move of %s, %d keys after key %q: %w", p.Name, limit, after, err)
		}
		total += res.Rows
		if res.Done(limit) {
			return total, nil
		}
		after = res.Last
		limit = min(2*limit, kvEventsMoveCheckChunkKeys)
	}
}

// kvEventsMoveCheckChunk runs one chunk of the move check in a read-only
// transaction, under KVEventsMoveStatementTimeout on the server and
// backend.RevisionOperationTimeout on the client, the move's bounds.
//
// The transaction is REPEATABLE READ and first reads the durable compacted
// revision, so that the check runs on the same snapshot as that read, below
// it (or below c, if higher). Row compaction deletes only at a compacted
// revision already committed, so every delete of a moved survivor the check
// sees was made at a revision no newer than the one it checks at (see
// KVEventsMoveCheckSQL). A revision read before the transaction could be
// overtaken by a compaction that commits in between. Checking at a newer
// revision than the caller's is safe: the compacted revision only grows,
// reads below it are refused, and the leaf lies below the caller's.
func (b *Backend) kvEventsMoveCheckChunk(ctx context.Context, p KVEventsPartition, c int64, after []byte, limit int) (KVEventsMoveChunkResult, error) {
	if b.moveCheckHook != nil {
		b.moveCheckHook(limit)
	}
	timeout := KVEventsMoveStatementTimeout
	if b.moveCheckTimeout > 0 {
		timeout = b.moveCheckTimeout
	}
	ctx, cancel := context.WithTimeout(ctx, backend.RevisionOperationTimeout)
	defer cancel()
	tx, err := b.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return KVEventsMoveChunkResult{}, err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	var compacted int64
	if err := tx.QueryRow(ctx, `SELECT COALESCE((SELECT compacted_revision FROM kv_compaction WHERE id = 1), 0)`).Scan(&compacted); err != nil {
		return KVEventsMoveChunkResult{}, fmt.Errorf("failed to read the compacted revision: %w", err)
	}
	return KVEventsMoveChunk(ctx, tx, KVEventsMoveCheckSQL, p, max(c, compacted), after, limit, timeout)
}

// kvEventsAnalyzeTimeout bounds AnalyzeKVEventsPartition. ANALYZE reads a
// fixed-size sample of the leaf (300 times default_statistics_target rows),
// so it takes seconds however large the leaf is.
const (
	kvEventsAnalyzeTimeout     = 30 * time.Second
	kvEventsAnalyzeLockTimeout = 5 * time.Second
)

// AnalyzeKVEventsPartition runs ANALYZE on tier-0 leaf p and returns its row
// estimate (pg_class.reltuples) afterwards. Retirement runs it on a leaf
// that has never been analyzed or vacuumed: its row estimate is then
// missing, and counting its rows instead would read all of them.
func (b *Backend) AnalyzeKVEventsPartition(ctx context.Context, p KVEventsPartition) (float64, error) {
	tx, err := b.pool.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("failed to analyze kv_events partition %s: %w", p.Name, err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	for _, sql := range []string{
		fmt.Sprintf(`SET LOCAL statement_timeout = '%dms'`, kvEventsAnalyzeTimeout.Milliseconds()),
		fmt.Sprintf(`SET LOCAL lock_timeout = '%dms'`, kvEventsAnalyzeLockTimeout.Milliseconds()),
		`ANALYZE ` + pgx.Identifier{p.Name}.Sanitize(),
	} {
		if _, err := tx.Exec(ctx, sql); err != nil {
			return 0, fmt.Errorf("failed to analyze kv_events partition %s: %w", p.Name, err)
		}
	}
	var rows float32
	if err := tx.QueryRow(ctx, `SELECT reltuples FROM pg_class WHERE oid = to_regclass($1)`, pgx.Identifier{p.Name}.Sanitize()).Scan(&rows); err != nil {
		return 0, fmt.Errorf("failed to read the row estimate of kv_events partition %s: %w", p.Name, err)
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("failed to analyze kv_events partition %s: %w", p.Name, err)
	}
	return float64(rows), nil
}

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

// IsKVEventsMoveTimeout reports whether err is a move statement cut short by
// its deadline or statement timeout, rather than failing on its own.
func IsKVEventsMoveTimeout(err error) bool {
	if pgconn.Timeout(err) || errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	pgErr, ok := errors.AsType[*pgconn.PgError](err)
	return ok && pgErr.Code == "57014"
}

// IsKVEventsMoveConflict reports whether err is the serialization failure a
// move hits when another session moved the same row first.
func IsKVEventsMoveConflict(err error) bool {
	pgErr, ok := errors.AsType[*pgconn.PgError](err)
	return ok && pgErr.Code == "40001"
}
