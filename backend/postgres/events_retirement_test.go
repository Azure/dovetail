// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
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

// move runs the survivor move of p below c over the whole key space.
func (f *retirementFixture) move(p KVEventsPartition, c int64) int64 {
	f.t.Helper()
	tag, err := f.pool.Exec(f.t.Context(), KVEventsSurvivorMoveSQL, pgx.QueryExecModeSimpleProtocol, p.Lo, p.Hi, c, nil, nil)
	require.NoError(f.t, err)
	return tag.RowsAffected()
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
	var refs int64
	require.NoError(t, f.pool.QueryRow(ctx, KVEventsMoveCheckSQL, pgx.QueryExecModeSimpleProtocol, p.Lo, p.Hi, c).Scan(&refs))
	require.Zero(t, refs)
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
	check := func() int64 {
		var n int64
		require.NoError(t, f.pool.QueryRow(ctx, KVEventsMoveCheckSQL, pgx.QueryExecModeSimpleProtocol, p.Lo, p.Hi, c).Scan(&n))
		return n
	}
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
	// The rule only grows with c: a later compacted revision still passes.
	require.Zero(t, func() int64 {
		var n int64
		require.NoError(t, f.pool.QueryRow(ctx, KVEventsMoveCheckSQL, pgx.QueryExecModeSimpleProtocol, p.Lo, p.Hi, c+100).Scan(&n))
		return n
	}())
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
	tag, err := first.Exec(ctx, KVEventsSurvivorMoveSQL, pgx.QueryExecModeSimpleProtocol, p.Lo, p.Hi, c, nil, nil)
	require.NoError(t, err)
	require.Positive(t, tag.RowsAffected())
	second := make(chan error, 1)
	go func() {
		_, err := f.pool.Exec(ctx, KVEventsSurvivorMoveSQL, pgx.QueryExecModeSimpleProtocol, p.Lo, p.Hi, c, nil, nil)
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
	// Cancel it, as pg_cancel_backend or a statement timeout would.
	var cancelled bool
	require.NoError(t, f.pool.QueryRow(ctx, `SELECT pg_cancel_backend(pid) FROM pg_stat_activity WHERE query LIKE '%DETACH PARTITION%CONCURRENTLY%' AND pid <> pg_backend_pid()`).Scan(&cancelled))
	require.True(t, cancelled)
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
