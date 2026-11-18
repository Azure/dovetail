// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

// retirementFixture is a range-layout database written directly: each write
// inserts the event and updates kv_latest as the write path does.
type retirementFixture struct {
	t    *testing.T
	pool *pgxpool.Pool
	b    *Backend
}

func newRetirementFixture(t *testing.T) *retirementFixture {
	t.Helper()
	pool := schemaTestDatabase(t)
	require.NoError(t, createSchema(pool, 1000, kvEventsLayoutRangePartitioned))
	return &retirementFixture{t: t, pool: pool, b: &Backend{pool: pool, kvEventsLayout: kvEventsLayoutRangePartitioned}}
}

// write records a put (del false) or delete of key at rev.
func (f *retirementFixture) write(key string, rev int64, del bool) {
	f.t.Helper()
	ctx := f.t.Context()
	var latestID, latestType int64 = 0, -1
	_ = f.pool.QueryRow(ctx, `SELECT event_id, event_type FROM kv_latest WHERE key = $1`, []byte(key)).Scan(&latestID, &latestType)
	prev := int64(0)
	if latestType == 0 || del {
		prev = latestID // a put after a put, or a delete, names the latest event
	}
	if del && latestType != 0 {
		return // deleting an absent key writes nothing
	}
	eventType := 0
	if del {
		eventType = 1
	}
	var id int64
	require.NoError(f.t, f.pool.QueryRow(ctx, `INSERT INTO kv_events (revision, key, value, event_type, mod_revision, create_revision, prev_event_id)
		VALUES ($1, $2, $3, $4, $1, $1, $5) RETURNING event_id`, rev, []byte(key), fmt.Appendf(nil, "%s@%d", key, rev), eventType, prev).Scan(&id))
	_, err := f.pool.Exec(ctx, `INSERT INTO kv_latest (key, event_id, revision, mod_revision, create_revision, event_type, prev_event_id)
		VALUES ($1, $2, $3, $3, $3, $4, $5) ON CONFLICT (key) DO UPDATE SET event_id = EXCLUDED.event_id, revision = EXCLUDED.revision,
		mod_revision = EXCLUDED.mod_revision, event_type = EXCLUDED.event_type, prev_event_id = EXCLUDED.prev_event_id`,
		[]byte(key), id, rev, eventType, prev)
	require.NoError(f.t, err)
}

// history returns every key's last event at or before each revision in
// [from, to]: "key@rev" for a put, "-" for a tombstone, absent for none.
func (f *retirementFixture) history(q interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
}, from, to int64) map[int64]map[string]string {
	f.t.Helper()
	out := map[int64]map[string]string{}
	for r := from; r <= to; r++ {
		rows, err := q.Query(f.t.Context(), `SELECT DISTINCT ON (key) key, event_type, value FROM kv_events WHERE revision <= $1 ORDER BY key, revision DESC, event_id DESC`, r)
		require.NoError(f.t, err)
		state := map[string]string{}
		for rows.Next() {
			var key, value []byte
			var eventType int16
			require.NoError(f.t, rows.Scan(&key, &eventType, &value))
			if eventType == 1 {
				state[string(key)] = "-"
			} else {
				state[string(key)] = string(value)
			}
		}
		require.NoError(f.t, rows.Err())
		out[r] = state
	}
	return out
}

// move runs the survivor move of p below c over the whole leaf.
func (f *retirementFixture) move(p KVEventsPartition, c int64) int64 {
	f.t.Helper()
	return f.moveChunked(p, c, 1000)
}

// moveChunked runs the survivor move of p below c over the whole leaf, limit
// keys per statement.
func (f *retirementFixture) moveChunked(p KVEventsPartition, c int64, limit int) int64 {
	f.t.Helper()
	var moved int64
	var after []byte
	for {
		res, err := KVEventsMoveChunk(f.t.Context(), f.pool, KVEventsSurvivorMoveSQL, p, c, after, limit, 0)
		require.NoError(f.t, err)
		moved += res.Rows
		if res.Done(limit) {
			return moved
		}
		after = res.Last
	}
}

// check runs the move check of p below c.
func (f *retirementFixture) check(p KVEventsPartition, c int64) int64 {
	f.t.Helper()
	n, err := f.b.KVEventsMoveCheck(f.t.Context(), p, c)
	require.NoError(f.t, err)
	return n
}

// drop detaches and drops leaf p, as retirement will once its survivors
// have moved.
func (f *retirementFixture) drop(p KVEventsPartition) {
	f.t.Helper()
	_, err := f.pool.Exec(f.t.Context(), `ALTER TABLE kv_events_live DETACH PARTITION `+pgx.Identifier{p.Name}.Sanitize()+`; DROP TABLE `+pgx.Identifier{p.Name}.Sanitize())
	require.NoError(f.t, err)
}

func (f *retirementFixture) lowest() KVEventsPartition {
	f.t.Helper()
	partitions, err := f.b.KVEventsTierZeroPartitions(f.t.Context())
	require.NoError(f.t, err)
	require.NotEmpty(f.t, partitions)
	return partitions[0]
}

const w = kvEventsRangeMinWidth

// survivorFixture writes keys with 0, 1 and 2+ events at or after c, tombstones,
// delete-then-recreate, and a previous value across partitions, with
// partition [MINVALUE, w) to retire and c = w + 50.
func survivorFixture(f *retirementFixture) (c int64) {
	// Only in P, untouched after: its last event is kv_latest's.
	f.write("a-only", 1, false)
	f.write("a-only", 2, false)
	// Deleted in P, never written again: the tombstone is its last below c.
	f.write("b-deleted", 3, false)
	f.write("b-deleted", 4, true)
	// Deleted in P and recreated after c.
	f.write("c-recreated", 5, false)
	f.write("c-recreated", 6, true)
	// Updated in P, once and twice after c.
	f.write("d-one-after", 7, false)
	f.write("d-two-after", 8, false)
	f.write("d-two-after", 9, false)
	// Updated in P and between P and c: nothing of P survives.
	f.write("e-superseded", 10, false)
	f.write("e-superseded", w+10, false)
	// Put in P, deleted between P and c.
	f.write("f-deleted-later", 11, false)
	f.write("f-deleted-later", w+11, true)
	// Put in P, updated after c: the previous value of its first event at c.
	f.write("g-prev", 12, false)
	c = w + 50
	f.write("c-recreated", c+1, false)
	f.write("d-one-after", c+2, false)
	f.write("d-two-after", c+3, false)
	f.write("d-two-after", c+4, false)
	f.write("g-prev", c, false)
	return c
}

// TestKVEventsSurvivorMoveKeepsHistory retires the lowest partition and
// checks every historical read at or after c, the move check, and that the
// move is idempotent.
func TestKVEventsSurvivorMoveKeepsHistory(t *testing.T) {
	t.Parallel()
	f := newRetirementFixture(t)
	ctx := t.Context()
	c := survivorFixture(f)
	head := c + 4
	before := f.history(f.pool, c, head)
	p := f.lowest()
	require.Equal(t, int64(0), p.Lo)

	moved := f.move(p, c)
	// Last events below c: a-only@2, b-deleted@4, c-recreated@6,
	// d-one-after@7, d-two-after@9 and g-prev@12. kv_latest's previous
	// values in P: a-only@1, b-deleted@3, e-superseded@10 and
	// f-deleted-later@11.
	require.Equal(t, int64(10), moved)
	require.Zero(t, f.move(p, c), "a second move finds nothing")
	require.Zero(t, f.check(p, c))
	require.Equal(t, before, f.history(f.pool, c, head), "the move changes no read")

	f.drop(p)
	require.Equal(t, before, f.history(f.pool, c, head), "dropping the partition changes no read at or after c")
	require.NoError(t, checkKVEventsRangeTopologyAfterRetirement(ctx, f.pool))
	// A restart after a retirement finds the layout complete.
	require.NoError(t, checkKVEventsRangeTopology(ctx, f.pool))
	complete, err := schemaIsComplete(ctx, f.pool, kvEventsLayoutRangePartitioned)
	require.NoError(t, err)
	require.True(t, complete)
	require.NoError(t, createSchema(f.pool, 1000, kvEventsLayoutRangePartitioned))
}

// TestKVEventsMoveCheckIsTheSurvivorRule checks that the move check counts
// every survivor still in the leaf, including a key's last event below c
// that kv_latest no longer names (d-two-after@9: two writes after c pushed
// it out), and the tombstone of a key recreated after c (c-recreated@6).
func TestKVEventsMoveCheckIsTheSurvivorRule(t *testing.T) {
	t.Parallel()
	f := newRetirementFixture(t)
	ctx := t.Context()
	c := survivorFixture(f)
	p := f.lowest()
	check := func() int64 { return f.check(p, c) }
	require.Equal(t, int64(10), check(), "before the move, every survivor counts")

	// A move that only kept what kv_latest names would leave two survivors.
	_, err := f.pool.Exec(ctx, `UPDATE kv_events e SET tier = 1 FROM kv_latest l
		WHERE e.tier = 0 AND e.revision < $1 AND (e.event_id = l.event_id OR e.event_id = l.prev_event_id)`, p.Hi)
	require.NoError(t, err)
	require.Equal(t, int64(2), check(), "d-two-after@9 and c-recreated@6 are still in the leaf")
	var left []string
	rows, err := f.pool.Query(ctx, `SELECT key FROM kv_events WHERE tier = 0 AND revision < $1 AND revision IN (6, 9) ORDER BY key`, p.Hi)
	require.NoError(t, err)
	left, err = pgx.CollectRows(rows, func(r pgx.CollectableRow) (string, error) {
		var k []byte
		err := r.Scan(&k)
		return string(k), err
	})
	require.NoError(t, err)
	require.Equal(t, []string{"c-recreated", "d-two-after"}, left)

	f.move(p, c)
	require.Zero(t, check(), "after the move, nothing is left")
	// The survivors only shrink as c grows: a later compacted revision still
	// passes.
	require.Zero(t, f.check(p, c+100))
}

// TestKVEventsMoveCheckAtCompactionsRevision moves a leaf's survivors at c,
// then lets compaction advance to c2 past two newer writes of a key and
// delete that key's moved survivor from the retained partition, as row
// compaction at c2 does. Checked at c, the key's last event in the leaf is
// then its next older tier-0 row, which counts: a move and check pinned to
// c would move it, lose it to compaction and find the next one, forever.
// The check reads the durable compacted revision in its own snapshot, so
// at c it finds nothing left.
func TestKVEventsMoveCheckAtCompactionsRevision(t *testing.T) {
	t.Parallel()
	f := newRetirementFixture(t)
	ctx := t.Context()
	for rev := int64(1); rev <= 5; rev++ {
		f.write("k", rev, false)
	}
	p := f.lowest()
	c := w + 50
	_, err := f.pool.Exec(ctx, `UPDATE kv_compaction SET compacted_revision = $1 WHERE id = 1`, c)
	require.NoError(t, err)
	require.Equal(t, int64(2), f.move(p, c), "k@5, k's last event below c, and k@4, kv_latest's previous value")
	require.Zero(t, f.check(p, c))

	f.write("k", c+1, false)
	f.write("k", c+2, false)
	c2 := c + 10
	_, err = f.pool.Exec(ctx, `UPDATE kv_compaction SET compacted_revision = $1 WHERE id = 1`, c2)
	require.NoError(t, err)
	// Row compaction of the retained partition at c2: kv_latest names k@c+2
	// and k@c+1, and k has no event at or after c2, so k@5 and k@4 go.
	tag, err := f.pool.Exec(ctx, `DELETE FROM kv_events_retained r WHERE r.key = 'k' AND r.revision < $1
		AND NOT EXISTS (SELECT 1 FROM kv_latest l WHERE l.key = r.key AND (l.event_id = r.event_id OR l.prev_event_id = r.event_id))
		AND NOT EXISTS (SELECT 1 FROM kv_events n WHERE n.key = r.key AND n.revision >= $1)`, c2)
	require.NoError(t, err)
	require.Equal(t, int64(2), tag.RowsAffected())

	stale, err := KVEventsMoveChunk(ctx, f.pool, KVEventsMoveCheckSQL, p, c, nil, 1000, 0)
	require.NoError(t, err)
	require.Equal(t, int64(1), stale.Rows, "at c, k@3 has no event of k in [hi, c) and counts")
	require.Zero(t, f.check(p, c), "the check runs at the durable compacted revision, c2")
	require.Zero(t, f.check(p, c2+5), "and at the caller's revision when that is newer")
	require.Zero(t, f.move(p, c2), "at c2 nothing is left to move")
}

// checkKVEventsRangeTopologyAfterRetirement checks that the remaining
// tier-0 partitions are contiguous up to the horizon.
func checkKVEventsRangeTopologyAfterRetirement(ctx context.Context, pool *pgxpool.Pool) error {
	b := &Backend{pool: pool}
	partitions, err := b.KVEventsTierZeroPartitions(ctx)
	if err != nil {
		return err
	}
	horizon, err := readKVEventsHorizon(ctx, pool, unqualifiedRelation)
	if err != nil {
		return err
	}
	for i := 1; i < len(partitions); i++ {
		if partitions[i].Lo != partitions[i-1].Hi {
			return fmt.Errorf("gap between %v and %v", partitions[i-1], partitions[i])
		}
	}
	if partitions[len(partitions)-1].Hi != horizon {
		return errors.New("partitions do not end at the horizon")
	}
	return nil
}

// TestKVEventsSurvivorsCoverRowCompaction is the differential check: the
// survivors of a partition include every event of it that row compaction
// keeps (kv_latest's event and previous value, and the previous value of
// each key's first event at or after c).
func TestKVEventsSurvivorsCoverRowCompaction(t *testing.T) {
	t.Parallel()
	f := newRetirementFixture(t)
	ctx := t.Context()
	c := survivorFixture(f)
	p := f.lowest()
	protected := `SELECT e.event_id FROM kv_events e WHERE e.revision >= $1 AND e.revision < $2 AND (
		EXISTS (SELECT 1 FROM kv_latest l WHERE l.key = e.key AND (l.event_id = e.event_id OR l.prev_event_id = e.event_id))
		OR e.event_id IN (SELECT DISTINCT ON (n.key) n.prev_event_id FROM kv_events n WHERE n.revision >= $3 ORDER BY n.key, n.revision))`
	rows, err := f.pool.Query(ctx, protected, p.Lo, p.Hi, c)
	require.NoError(t, err)
	kept, err := pgx.CollectRows(rows, pgx.RowTo[int64])
	require.NoError(t, err)
	require.NotEmpty(t, kept)
	f.move(p, c)
	var missing int
	require.NoError(t, f.pool.QueryRow(ctx, `SELECT count(*) FROM unnest($1::bigint[]) k(id) WHERE NOT EXISTS (SELECT 1 FROM kv_events_retained r WHERE r.event_id = k.id)`, kept).Scan(&missing))
	require.Zero(t, missing, "every event row compaction keeps survives the move")
}

// TestKVEventsSurvivorMoveDropsSupersededRetainedRows checks that a move
// deletes the retained rows its partition supersedes, so dropping the
// partition never leaves an older put kept with a newer tombstone gone.
func TestKVEventsSurvivorMoveDropsSupersededRetainedRows(t *testing.T) {
	t.Parallel()
	f := newRetirementFixture(t)
	ctx := t.Context()
	f.write("k", 1, false)      // P0: survives the first retirement
	f.write("k", w+1, true)     // P1: tombstone
	f.write("k", 2*w+1, false)  // P2: recreated
	f.write("held", 2, false)   // P0
	f.write("held", w+2, false) // P1: latest; its previous value is in P0
	f.write("other", 3*w-1, false)
	p0 := f.lowest()
	require.Equal(t, int64(2), f.move(p0, w+1)) // k@1 (last below c) and held@2
	f.drop(p0)

	// Second retirement at c above P1: k's last event below c is k@2w+1, so
	// k@w+1 goes with P1 and k@1 must go too. held@2 stays: kv_latest names
	// it as held@w+2's previous value.
	p1 := f.lowest()
	require.Equal(t, w, p1.Lo)
	f.move(p1, 2*w+5)
	f.drop(p1)
	rows, err := f.pool.Query(ctx, `SELECT convert_from(key, 'UTF8') || '@' || revision FROM kv_events WHERE revision < $1 ORDER BY key, revision`, 2*w+5)
	require.NoError(t, err)
	got, err := pgx.CollectRows(rows, pgx.RowTo[string])
	require.NoError(t, err)
	require.Equal(t, []string{"held@2", fmt.Sprintf("held@%d", w+2), fmt.Sprintf("k@%d", 2*w+1)}, got)
}

// TestKVEventsConcurrentMovesConflict runs the same move from two sessions
// at once: the second finds the rows moved by the first and fails with a
// serialization failure, and a retry moves nothing.
func TestKVEventsConcurrentMovesConflict(t *testing.T) {
	t.Parallel()
	f := newRetirementFixture(t)
	ctx := t.Context()
	c := survivorFixture(f)
	p := f.lowest()
	first, err := f.pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = first.Rollback(context.Background()) }()
	res, err := KVEventsMoveChunk(ctx, first, KVEventsSurvivorMoveSQL, p, c, nil, 1000, 0)
	require.NoError(t, err)
	require.Positive(t, res.Rows)
	second := make(chan error, 1)
	go func() {
		_, err := KVEventsMoveChunk(ctx, f.pool, KVEventsSurvivorMoveSQL, p, c, nil, 1000, 0)
		second <- err
	}()
	time.Sleep(200 * time.Millisecond) // the second waits for the first's row locks
	require.NoError(t, first.Commit(ctx))
	err = <-second
	require.True(t, IsKVEventsMoveConflict(err), "want a serialization failure, got %v", err)
	require.Zero(t, f.move(p, c), "a retry moves nothing")
}

// TestKVEventsMoveUnderRepeatableRead checks that a transaction whose
// snapshot predates a move keeps reading the partition's rows unmoved, and
// sees no row twice, while new statements see the moved rows.
func TestKVEventsMoveUnderRepeatableRead(t *testing.T) {
	t.Parallel()
	f := newRetirementFixture(t)
	ctx := t.Context()
	c := survivorFixture(f)
	p := f.lowest()
	reader, err := f.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
	require.NoError(t, err)
	defer func() { _ = reader.Rollback(context.Background()) }()
	before := f.history(reader, c, c+4)
	var rowsBefore int
	require.NoError(t, reader.QueryRow(ctx, `SELECT count(*) FROM kv_events`).Scan(&rowsBefore))

	require.Positive(t, f.move(p, c))
	require.Equal(t, before, f.history(reader, c, c+4))
	var rowsAfter, retained int
	require.NoError(t, reader.QueryRow(ctx, `SELECT count(*), count(*) FILTER (WHERE tier = 1) FROM kv_events`).Scan(&rowsAfter, &retained))
	require.Equal(t, rowsBefore, rowsAfter, "the old snapshot sees each row once")
	require.Zero(t, retained, "the old snapshot sees no moved row")
	require.Equal(t, before, f.history(f.pool, c, c+4), "new statements read the same history")
	require.NoError(t, reader.Commit(ctx))
}

// TestKVEventsCrashBetweenDetachAndDrop stops a retirement after the detach
// (as a crash would) and checks that reconciliation drops the detached
// partition.
func TestKVEventsCrashBetweenDetachAndDrop(t *testing.T) {
	t.Parallel()
	f := newRetirementFixture(t)
	ctx := t.Context()
	p := f.lowest()
	_, err := f.b.RetireKVEventsPartition(ctx, p, KVEventsDetachOptions{hook: func(step string) error {
		if step == "detached" {
			return errors.New("crashed")
		}
		return nil
	}})
	require.ErrorContains(t, err, "crashed")
	var exists, attached bool
	var state string
	require.NoError(t, f.pool.QueryRow(ctx, `SELECT to_regclass($1) IS NOT NULL, EXISTS (SELECT 1 FROM pg_inherits WHERE inhrelid = to_regclass($1)),
		(SELECT state FROM kv_events_partition_log WHERE name = $1)`, p.Name).Scan(&exists, &attached, &state))
	require.True(t, exists)
	require.False(t, attached)
	require.Equal(t, KVEventsPartitionDetached, state)

	done, err := f.b.ReconcileKVEventsPartitions(ctx)
	require.NoError(t, err)
	require.Equal(t, []string{p.Name}, done.Dropped)
	require.NoError(t, f.pool.QueryRow(ctx, `SELECT to_regclass($1) IS NOT NULL, (SELECT state FROM kv_events_partition_log WHERE name = $1)`, p.Name).Scan(&exists, &state))
	require.False(t, exists)
	require.Equal(t, KVEventsPartitionDropped, state)
	done, err = f.b.ReconcileKVEventsPartitions(ctx)
	require.NoError(t, err)
	require.Empty(t, done.Dropped, "reconciliation is idempotent")
}

// TestKVEventsCancelledDetachIsFinalized cancels a detach while its second
// phase waits for an older transaction, leaving the partition pending, and
// checks that reconciliation finalizes and drops it.
func TestKVEventsCancelledDetachIsFinalized(t *testing.T) {
	t.Parallel()
	f := newRetirementFixture(t)
	ctx := t.Context()
	p := f.lowest()
	holder, err := f.pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = holder.Rollback(context.Background()) }()
	_, err = holder.Exec(ctx, `SELECT count(*) FROM kv_events`)
	require.NoError(t, err)

	detachCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	detached := make(chan error, 1)
	go func() {
		_, err := f.b.RetireKVEventsPartition(detachCtx, p, KVEventsDetachOptions{})
		detached <- err
	}()
	// Wait for the detach to reach its second phase: the partition is pending.
	require.Eventually(t, func() bool {
		var pending bool
		_ = f.pool.QueryRow(ctx, `SELECT inhdetachpending FROM pg_inherits WHERE inhrelid = to_regclass($1)`, p.Name).Scan(&pending)
		return pending
	}, 10*time.Second, 20*time.Millisecond)
	// Cancel it, as pg_cancel_backend or a statement timeout would. Only in
	// this database: pg_stat_activity spans the server, where parallel tests
	// detach partitions in their own databases.
	var cancelled int
	require.NoError(t, f.pool.QueryRow(ctx, `SELECT count(*) FILTER (WHERE pg_cancel_backend(pid)) FROM pg_stat_activity
		WHERE datname = current_database() AND query LIKE '%DETACH PARTITION%CONCURRENTLY%' AND pid <> pg_backend_pid()`).Scan(&cancelled))
	require.Equal(t, 1, cancelled, "exactly this test's detach is cancelled")
	require.Error(t, <-detached)
	partitions, err := f.b.KVEventsTierZeroPartitions(ctx)
	require.NoError(t, err)
	require.True(t, partitions[0].Pending, "the cancelled detach is left pending")
	require.NoError(t, holder.Commit(ctx))

	// What a restarted maintainer runs first.
	done, err := f.b.ReconcileKVEventsPartitions(ctx)
	require.NoError(t, err)
	require.Equal(t, []string{p.Name}, done.Finalized)
	require.Equal(t, []string{p.Name}, done.Dropped)
	var exists bool
	require.NoError(t, f.pool.QueryRow(ctx, `SELECT to_regclass($1) IS NOT NULL`, p.Name).Scan(&exists))
	require.False(t, exists)
}

// TestKVEventsPartitionLockSerializesDDL checks that partition DDL outside
// the guard runs in one session at a time.
func TestKVEventsPartitionLockSerializesDDL(t *testing.T) {
	t.Parallel()
	f := newRetirementFixture(t)
	ctx := t.Context()
	conn, err := f.b.kvEventsPartitionConn(ctx)
	require.NoError(t, err)
	_, err = f.b.ReconcileKVEventsPartitions(ctx)
	require.ErrorIs(t, err, ErrKVEventsPartitionBusy)
	_, err = f.b.RetireKVEventsPartition(ctx, f.lowest(), KVEventsDetachOptions{})
	require.ErrorIs(t, err, ErrKVEventsPartitionBusy)
	require.NoError(t, conn.Close(ctx))
	_, err = f.b.ReconcileKVEventsPartitions(ctx)
	require.NoError(t, err)
}

// TestKVEventsRetirePartition retires the lowest leaf through the real
// detach and drop, and checks the reads at or after c and the log.
func TestKVEventsRetirePartition(t *testing.T) {
	t.Parallel()
	f := newRetirementFixture(t)
	ctx := t.Context()
	c := survivorFixture(f)
	head := c + 4
	before := f.history(f.pool, c, head)
	p := f.lowest()
	require.Positive(t, f.move(p, c))
	_, err := f.b.RetireKVEventsPartition(ctx, p, KVEventsDetachOptions{})
	require.NoError(t, err)
	require.Equal(t, before, f.history(f.pool, c, head))
	var state string
	require.NoError(t, f.pool.QueryRow(ctx, `SELECT state FROM kv_events_partition_log WHERE name = $1`, p.Name).Scan(&state))
	require.Equal(t, KVEventsPartitionDropped, state)
	var exists bool
	require.NoError(t, f.pool.QueryRow(ctx, `SELECT to_regclass($1) IS NOT NULL`, p.Name).Scan(&exists))
	require.False(t, exists)
	require.NoError(t, checkKVEventsRangeTopology(ctx, f.pool))
}

// TestKVEventsSurvivorMoveChunksAgree moves the survivors a few keys per
// statement and checks the result is that of a single statement. Chunks of
// two and three keys run the key enumeration's recursive step.
func TestKVEventsSurvivorMoveChunksAgree(t *testing.T) {
	t.Parallel()
	for _, limit := range []int{1, 2, 3} {
		t.Run(fmt.Sprintf("%d keys", limit), func(t *testing.T) {
			t.Parallel()
			f := newRetirementFixture(t)
			c := survivorFixture(f)
			head := c + 4
			before := f.history(f.pool, c, head)
			p := f.lowest()
			require.Equal(t, int64(10), f.check(p, c))
			require.Equal(t, int64(10), f.moveChunked(p, c, limit), "the survivors of TestKVEventsSurvivorMoveKeepsHistory")
			require.Zero(t, f.moveChunked(p, c, limit))
			require.Zero(t, f.check(p, c))
			require.Equal(t, before, f.history(f.pool, c, head))
		})
	}
}

// TestKVEventsSurvivorMoveCoversKeysWithoutLatest retires a leaf holding
// the tombstone of a key that kv_latest no longer has (compaction deleted
// its kv_latest tombstone): the move must still find the key, keep the
// tombstone and delete the key's older retained put, or dropping the leaf
// would bring the deleted key back in reads at or after c.
func TestKVEventsSurvivorMoveCoversKeysWithoutLatest(t *testing.T) {
	t.Parallel()
	f := newRetirementFixture(t)
	ctx := t.Context()
	f.write("k", 1, false)   // P0: survives the first retirement
	f.write("k", w+1, true)  // P1: tombstone
	f.write("z", w+2, false) // P1: a key after it, so k is not the last
	f.write("z", 3*w-1, false)
	p0 := f.lowest()
	require.Equal(t, int64(1), f.move(p0, w+1)) // k@1; z has nothing in P0
	f.drop(p0)
	// Compaction past the tombstone deletes k's kv_latest row.
	_, err := f.pool.Exec(ctx, `DELETE FROM kv_latest WHERE key = 'k'`)
	require.NoError(t, err)
	c := 2*w + 5
	before := f.history(f.pool, c, c)
	require.Equal(t, "-", before[c]["k"], "k reads as deleted")

	p1 := f.lowest()
	require.Equal(t, w, p1.Lo)
	require.Equal(t, int64(2), f.check(p1, c), "the tombstone and z's previous value are survivors")
	f.move(p1, c)
	require.Zero(t, f.check(p1, c))
	f.drop(p1)
	rows, err := f.pool.Query(ctx, `SELECT convert_from(key, 'UTF8') || '@' || revision || ':' || event_type FROM kv_events WHERE key = 'k' ORDER BY revision`)
	require.NoError(t, err)
	got, err := pgx.CollectRows(rows, pgx.RowTo[string])
	require.NoError(t, err)
	require.Equal(t, []string{fmt.Sprintf("k@%d:1", w+1)}, got, "the tombstone is kept and the older put deleted")
	require.Equal(t, before, f.history(f.pool, c, c), "the deleted key stays deleted")
}

// deepLeafKeys and deepLeafVersions shape the deep leaf of
// TestKVEventsSurvivorMoveCostFollowsKeys: every key rewritten many times
// within one leaf, as under a constant-rewrite workload.
const (
	deepLeafKeys     = 200
	deepLeafVersions = 500
	deepLeafDeleted  = 20
)

// writeDeepLeaf fills leaf [MINVALUE, w) with deepLeafVersions puts of each
// of deepLeafKeys keys, plus deepLeafDeleted keys put and deleted in it whose
// kv_latest rows compaction removed, rewrites every other key once in the
// next leaf below c, and builds kv_latest as the write path would. It
// returns c.
func writeDeepLeaf(t *testing.T, f *retirementFixture) int64 {
	t.Helper()
	ctx := t.Context()
	c := w + 1000
	for _, sql := range []string{
		fmt.Sprintf(`INSERT INTO kv_events (revision, key, value, event_type, create_revision, mod_revision)
			SELECT r, convert_to('deep/' || lpad((r %% %d)::text, 4, '0'), 'UTF8'), convert_to(repeat('v', 64), 'UTF8'), 0, 1, r
			FROM generate_series(1, %d) r ORDER BY r`, deepLeafKeys, deepLeafKeys*deepLeafVersions),
		fmt.Sprintf(`INSERT INTO kv_events (revision, key, value, event_type, create_revision, mod_revision)
			SELECT %d + d*2 + s, convert_to('dead/' || lpad(d::text, 4, '0'), 'UTF8'), CASE WHEN s = 0 THEN 'v'::bytea END, s, 1, %d + d*2 + s
			FROM generate_series(0, %d) d, generate_series(0, 1) s ORDER BY 1`, deepLeafKeys*deepLeafVersions+1, deepLeafKeys*deepLeafVersions+1, deepLeafDeleted-1),
		fmt.Sprintf(`INSERT INTO kv_events (revision, key, value, event_type, create_revision, mod_revision)
			SELECT %d + k, convert_to('deep/' || lpad(k::text, 4, '0'), 'UTF8'), 'after'::bytea, 0, 1, %d + k
			FROM generate_series(0, %d, 2) k`, w, w, deepLeafKeys-1),
		`INSERT INTO kv_latest (key, event_id, revision, mod_revision, create_revision, version, event_type, prev_event_id)
			SELECT key, event_id, revision, revision, 1, 1, 0, prev FROM (
				SELECT key, event_id, revision, lag(event_id, 1, 0::bigint) OVER (PARTITION BY key ORDER BY revision, event_id) AS prev,
					row_number() OVER (PARTITION BY key ORDER BY revision DESC, event_id DESC) AS rn
				FROM kv_events WHERE key >= 'deep/' AND key < 'deep0') s
			WHERE rn = 1`,
		`ANALYZE kv_events`,
		`ANALYZE kv_latest`,
	} {
		_, err := f.pool.Exec(ctx, sql)
		require.NoError(t, err, sql)
	}
	return c
}

// leafRowsRead runs sql under EXPLAIN ANALYZE in a transaction it rolls
// back and returns how many rows its scans of relation read (returned or
// filtered out), with the statement's duration.
func leafRowsRead(t *testing.T, pool *pgxpool.Pool, relation, sql string) (float64, time.Duration) {
	t.Helper()
	read, elapsed, err := leafRowsReadWithin(t, pool, relation, sql, time.Minute)
	require.NoError(t, err)
	return read, elapsed
}

// leafRowsReadWithin is leafRowsRead under a statement timeout, and returns
// the statement's error.
func leafRowsReadWithin(t *testing.T, pool *pgxpool.Pool, relation, sql string, timeout time.Duration) (float64, time.Duration, error) {
	t.Helper()
	ctx := t.Context()
	tx, err := pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(context.Background()) }()
	_, err = tx.Exec(ctx, fmt.Sprintf(`SET LOCAL statement_timeout = '%dms'`, timeout.Milliseconds()))
	require.NoError(t, err)
	var plan []map[string]any
	started := time.Now()
	err = tx.QueryRow(ctx, `EXPLAIN (ANALYZE, FORMAT JSON) `+sql, pgx.QueryExecModeSimpleProtocol).Scan(&plan)
	elapsed := time.Since(started)
	if err != nil {
		return 0, elapsed, err
	}
	var read float64
	var walk func(node map[string]any)
	walk = func(node map[string]any) {
		if node["Relation Name"] == relation {
			loops, _ := node["Actual Loops"].(float64)
			for _, field := range []string{"Actual Rows", "Rows Removed by Filter", "Rows Removed by Index Recheck"} {
				n, _ := node[field].(float64)
				read += n * loops
			}
		}
		children, _ := node["Plans"].([]any)
		for _, child := range children {
			walk(child.(map[string]any))
		}
	}
	require.Len(t, plan, 1)
	walk(plan[0]["Plan"].(map[string]any))
	return read, elapsed, nil
}

// legacyLastInLeafSQL is the first step of the survivor move this one
// replaced: the last event of every key of a leaf, by DISTINCT ON over all
// of the leaf's rows. Kept here to measure against.
const legacyLastInLeafSQL = `SELECT DISTINCT ON (e.key) e.key, e.revision, e.event_id FROM kv_events e
	WHERE e.revision >= %d AND e.revision < %d ORDER BY e.key, e.revision DESC, e.event_id DESC`

// TestKVEventsSurvivorMoveCostFollowsKeys builds a deep leaf (500 versions
// of each key) and checks that the survivor move and the move check read a
// few rows of the leaf per key, where finding each key's last event by
// DISTINCT ON reads every row, and that the leaf then retires with the
// survivors the rule names.
func TestKVEventsSurvivorMoveCostFollowsKeys(t *testing.T) {
	t.Parallel()
	f := newRetirementFixture(t)
	ctx := t.Context()
	c := writeDeepLeaf(t, f)
	p := f.lowest()
	require.Equal(t, int64(0), p.Lo)
	var leafRows int64
	require.NoError(t, f.pool.QueryRow(ctx, `SELECT count(*) FROM `+pgx.Identifier{p.Name}.Sanitize()).Scan(&leafRows))
	keys := float64(deepLeafKeys + deepLeafDeleted)
	require.Equal(t, int64(deepLeafKeys*deepLeafVersions+2*deepLeafDeleted), leafRows)

	render := func(sql string) string {
		// What pgx.QueryExecModeSimpleProtocol sends: the bounds as literals.
		r := strings.NewReplacer("$1", strconv.FormatInt(p.Lo, 10), "$2", strconv.FormatInt(p.Hi, 10), "$3", strconv.FormatInt(c, 10), "$4", "NULL", "$5", "100000",
			kvEventsLeaf, pgx.Identifier{p.Name}.Sanitize())
		return r.Replace(sql)
	}
	legacyRead, legacyTook := leafRowsRead(t, f.pool, p.Name, fmt.Sprintf(legacyLastInLeafSQL, p.Lo, p.Hi))
	moveRead, moveTook := leafRowsRead(t, f.pool, p.Name, render(KVEventsSurvivorMoveSQL))
	checkRead, checkTook := leafRowsRead(t, f.pool, p.Name, render(KVEventsMoveCheckSQL))
	t.Logf("leaf of %d rows, %.0f keys: DISTINCT ON read %.0f rows in %s; the move read %.0f in %s, the check %.0f in %s",
		leafRows, keys, legacyRead, legacyTook, moveRead, moveTook, checkRead, checkTook)
	require.GreaterOrEqual(t, legacyRead, float64(leafRows), "DISTINCT ON reads the whole leaf")
	require.LessOrEqual(t, moveRead, 10*keys, "the move reads a few rows per key")
	require.LessOrEqual(t, checkRead, 10*keys, "the check reads a few rows per key")

	// The survivors by their definition: each key's last event below c in
	// the leaf, and whatever kv_latest names in it.
	rows, err := f.pool.Query(ctx, `SELECT e.event_id FROM kv_events e WHERE e.revision < $1 AND (
			NOT EXISTS (SELECT 1 FROM kv_events n WHERE n.key = e.key AND n.revision > e.revision AND n.revision < $2)
			OR e.event_id IN (SELECT event_id FROM kv_latest UNION SELECT prev_event_id FROM kv_latest))
		ORDER BY e.event_id`, p.Hi, c)
	require.NoError(t, err)
	want, err := pgx.CollectRows(rows, pgx.RowTo[int64])
	require.NoError(t, err)
	// Odd keys: their last put and kv_latest's previous value; even keys:
	// the previous value of their rewrite; deleted keys: their tombstone.
	require.Len(t, want, deepLeafKeys/2*2+deepLeafKeys/2+deepLeafDeleted)
	require.Equal(t, int64(len(want)), f.check(p, c))

	require.Equal(t, int64(len(want)), f.moveChunked(p, c, 7))
	require.Zero(t, f.check(p, c))
	_, err = f.b.RetireKVEventsPartition(ctx, p, KVEventsDetachOptions{})
	require.NoError(t, err)
	rows, err = f.pool.Query(ctx, `SELECT event_id FROM kv_events WHERE revision < $1 ORDER BY event_id`, p.Hi)
	require.NoError(t, err)
	got, err := pgx.CollectRows(rows, pgx.RowTo[int64])
	require.NoError(t, err)
	require.Equal(t, want, got, "exactly the survivors outlive the leaf")
}

// renderMoveSQL renders a move statement as KVEventsMoveChunk sends it with
// pgx.QueryExecModeSimpleProtocol: the bounds as literals, the leaf's name in
// place of kvEventsLeaf.
func renderMoveSQL(sql string, p KVEventsPartition, c int64, limit int) string {
	return strings.NewReplacer("$1", strconv.FormatInt(p.Lo, 10), "$2", strconv.FormatInt(p.Hi, 10), "$3", strconv.FormatInt(c, 10),
		"$4", "NULL", "$5", strconv.Itoa(limit), kvEventsLeaf, pgx.Identifier{p.Name}.Sanitize()).Replace(sql)
}

const (
	freshLeafKeys     = 10000
	freshLeafVersions = 30
)

// writeFreshLeaf fills leaf [MINVALUE, w) with freshLeafVersions puts of
// each of freshLeafKeys keys and never analyzes it, as a leaf that filled
// faster than autovacuum got to it: autovacuum is off for it, so its
// reltuples stays -1 and its columns have no statistics. The next leaf,
// also never analyzed, holds as many rows of other keys below c, and every
// other key of the first is rewritten after c, so kv_latest's previous
// value of those lies in the leaf. kv_latest is analyzed, as a busy table
// is. It returns the leaf and c.
func writeFreshLeaf(t *testing.T, f *retirementFixture) (KVEventsPartition, int64) {
	t.Helper()
	ctx := t.Context()
	partitions, err := f.b.KVEventsTierZeroPartitions(ctx)
	require.NoError(t, err)
	require.GreaterOrEqual(t, len(partitions), 2)
	p, next := partitions[0], partitions[1]
	require.Equal(t, int64(0), p.Lo)
	c := w + freshLeafKeys*freshLeafVersions + 1000
	for _, sql := range []string{
		`ALTER TABLE ` + pgx.Identifier{p.Name}.Sanitize() + ` SET (autovacuum_enabled = false)`,
		`ALTER TABLE ` + pgx.Identifier{next.Name}.Sanitize() + ` SET (autovacuum_enabled = false)`,
		fmt.Sprintf(`INSERT INTO kv_events (revision, key, value, event_type, create_revision, mod_revision)
			SELECT r, convert_to('fresh/' || lpad((r %% %d)::text, 6, '0'), 'UTF8'), 'v'::bytea, 0, 1, r
			FROM generate_series(1, %d) r ORDER BY r`, freshLeafKeys, freshLeafKeys*freshLeafVersions),
		fmt.Sprintf(`INSERT INTO kv_events (revision, key, value, event_type, create_revision, mod_revision)
			SELECT %d + r, convert_to('other/' || lpad((r %% %d)::text, 6, '0'), 'UTF8'), 'v'::bytea, 0, 1, %d + r
			FROM generate_series(0, %d) r ORDER BY r`, w, freshLeafKeys, w, freshLeafKeys*freshLeafVersions-1),
		fmt.Sprintf(`INSERT INTO kv_events (revision, key, value, event_type, create_revision, mod_revision)
			SELECT %d + k, convert_to('fresh/' || lpad(k::text, 6, '0'), 'UTF8'), 'after'::bytea, 0, 1, %d + k
			FROM generate_series(0, %d, 2) k`, c, c, freshLeafKeys-1),
		`INSERT INTO kv_latest (key, event_id, revision, mod_revision, create_revision, version, event_type, prev_event_id)
			SELECT key, event_id, revision, revision, 1, 1, 0, prev FROM (
				SELECT key, event_id, revision, lag(event_id, 1, 0::bigint) OVER (PARTITION BY key ORDER BY revision, event_id) AS prev,
					row_number() OVER (PARTITION BY key ORDER BY revision DESC, event_id DESC) AS rn
				FROM kv_events) s
			WHERE rn = 1`,
		`ANALYZE kv_latest`,
	} {
		_, err := f.pool.Exec(ctx, sql)
		require.NoError(t, err, sql)
	}
	partitions, err = f.b.KVEventsTierZeroPartitions(ctx)
	require.NoError(t, err)
	p = partitions[0]
	require.Negative(t, p.Rows, "the leaf has never been analyzed")
	var stats int
	require.NoError(t, f.pool.QueryRow(ctx, `SELECT count(*) FROM pg_stats WHERE tablename = $1`, p.Name).Scan(&stats))
	require.Zero(t, stats, "the leaf has no column statistics")
	return p, c
}

// TestKVEventsMoveWithoutLeafStatistics runs the survivor move and the move
// check over a never-analyzed leaf of 300,000 rows and 10,000 keys, one
// chunk of all its keys each, and checks that each reads a few of the
// leaf's rows per key and finishes in seconds. Through kv_events, with the
// leaf's revision range and tier = 0 estimated at a few rows, the planner
// found each next key by reading and sorting the whole leaf, and joined
// kv_latest to the whole leaf: either statement then ran for minutes. Then
// ANALYZE gives the leaf a row estimate.
func TestKVEventsMoveWithoutLeafStatistics(t *testing.T) {
	t.Parallel()
	f := newRetirementFixture(t)
	ctx := t.Context()
	p, c := writeFreshLeaf(t, f)
	const leafRows = freshLeafKeys * freshLeafVersions
	const budget = 10 * time.Second // the fixed statements take well under a second

	for _, tc := range []struct {
		name string
		sql  string
	}{
		{"check", KVEventsMoveCheckSQL},
		{"move", KVEventsSurvivorMoveSQL},
	} {
		read, took, err := leafRowsReadWithin(t, f.pool, p.Name, renderMoveSQL(tc.sql, p, c, freshLeafKeys), budget)
		require.NoError(t, err, "the %s over one chunk of every key of an unanalyzed leaf finishes within %s", tc.name, budget)
		t.Logf("%s: read %.0f of the leaf's %d rows for %d keys in %s", tc.name, read, leafRows, freshLeafKeys, took)
		require.LessOrEqual(t, read, float64(10*freshLeafKeys), "the %s reads a few rows of the leaf per key", tc.name)
	}

	// Survivors: each key's last put, and kv_latest's previous value: that
	// same put for the keys rewritten after c, the put before it for the
	// others.
	const survivors = freshLeafKeys + freshLeafKeys/2
	require.Equal(t, int64(survivors), f.check(p, c))
	require.Equal(t, int64(survivors), f.moveChunked(p, c, freshLeafKeys))
	require.Zero(t, f.check(p, c))

	rows, err := f.b.AnalyzeKVEventsPartition(ctx, p)
	require.NoError(t, err)
	require.InDelta(t, float64(leafRows-survivors), rows, float64(leafRows)/10, "ANALYZE estimates the leaf's rows")
	partitions, err := f.b.KVEventsTierZeroPartitions(ctx)
	require.NoError(t, err)
	require.Equal(t, rows, partitions[0].Rows)
}

// lockLeaf holds an ACCESS EXCLUSIVE lock on leaf p from another session
// until the returned function releases it, so that every statement on the
// leaf waits for it (within its statement timeout).
func lockLeaf(t *testing.T, pool *pgxpool.Pool, p KVEventsPartition) (release func()) {
	t.Helper()
	tx, err := pool.Begin(t.Context())
	require.NoError(t, err)
	_, err = tx.Exec(t.Context(), `LOCK TABLE `+pgx.Identifier{p.Name}.Sanitize()+` IN ACCESS EXCLUSIVE MODE`)
	require.NoError(t, err)
	var once sync.Once
	release = func() { once.Do(func() { _ = tx.Rollback(context.Background()) }) }
	t.Cleanup(release)
	return release
}

// TestKVEventsMoveChunkStatementTimeout runs a move chunk that waits past
// its statement timeout and checks that the server cuts it short with
// SQLSTATE 57014, which IsKVEventsMoveTimeout reports (so the caller splits
// the chunk), and that a chunk that completes restores the transaction's
// own statement timeout.
func TestKVEventsMoveChunkStatementTimeout(t *testing.T) {
	t.Parallel()
	f := newRetirementFixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	c := survivorFixture(f)
	p := f.lowest()

	release := lockLeaf(t, f.pool, p)
	tx, err := f.pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(context.Background()) }()
	started := time.Now()
	_, err = KVEventsMoveChunk(ctx, tx, KVEventsSurvivorMoveSQL, p, c, nil, 1000, 200*time.Millisecond)
	require.Error(t, err)
	require.Less(t, time.Since(started), 5*time.Second)
	pgErr, ok := errors.AsType[*pgconn.PgError](err)
	require.True(t, ok, "the server cut the statement short: %v", err)
	require.Equal(t, "57014", pgErr.Code)
	require.True(t, IsKVEventsMoveTimeout(err))
	require.NoError(t, tx.Rollback(ctx))
	release()

	tx, err = f.pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(context.Background()) }()
	_, err = tx.Exec(ctx, `SET LOCAL statement_timeout = '30s'`)
	require.NoError(t, err)
	res, err := KVEventsMoveChunk(ctx, tx, KVEventsSurvivorMoveSQL, p, c, nil, 1000, 200*time.Millisecond)
	require.NoError(t, err)
	require.Equal(t, int64(10), res.Rows)
	var timeout string
	require.NoError(t, tx.QueryRow(ctx, `SHOW statement_timeout`).Scan(&timeout))
	require.Equal(t, "30s", timeout, "the chunk restores the transaction's statement timeout")
	require.NoError(t, tx.Commit(ctx))
	require.Zero(t, f.check(p, c))
}

// TestKVEventsMoveCheckSplitsTimedOutChunks makes the move check's
// statements wait past their statement timeout until the chunk is small,
// and checks that each one cut short runs again over a quarter of its keys,
// that the check then counts what it would have counted, and that one cut
// short at the smallest size fails the check as a move timeout.
func TestKVEventsMoveCheckSplitsTimedOutChunks(t *testing.T) {
	t.Parallel()
	f := newRetirementFixture(t)
	ctx := t.Context()
	c := survivorFixture(f)
	p := f.lowest()
	want := f.check(p, c)
	require.Positive(t, want)

	f.b.moveCheckTimeout = 100 * time.Millisecond
	var limits []int
	release := lockLeaf(t, f.pool, p)
	f.b.moveCheckHook = func(limit int) {
		limits = append(limits, limit)
		if limit <= kvEventsMoveCheckMinChunkKeys {
			release()
		}
	}
	got, err := f.b.KVEventsMoveCheck(ctx, p, c)
	require.NoError(t, err)
	require.Equal(t, want, got)
	require.Equal(t, []int{10000, 2500, 625, 156, 39, 16}, limits, "each timed-out chunk is split, not retried whole")

	limits = nil
	lockLeaf(t, f.pool, p)
	f.b.moveCheckHook = func(limit int) { limits = append(limits, limit) }
	started := time.Now()
	_, err = f.b.KVEventsMoveCheck(ctx, p, c)
	require.Error(t, err)
	require.True(t, IsKVEventsMoveTimeout(err), "a check that times out at the smallest chunk fails as a move timeout: %v", err)
	pgErr, ok := errors.AsType[*pgconn.PgError](err)
	require.True(t, ok, "the server cut the statement short: %v", err)
	require.Equal(t, "57014", pgErr.Code)
	require.Equal(t, []int{10000, 2500, 625, 156, 39, 16}, limits)
	require.Less(t, time.Since(started), 5*time.Second)
}
