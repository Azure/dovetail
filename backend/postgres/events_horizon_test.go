// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"
)

// rangeTestBackend opens a Backend on a new database with the range layout
// and fencing bootstrapped, after prepare (if not nil) has run on the new
// schema. It skips where the range layout is not the default.
func rangeTestBackend(t *testing.T, prepare func(*pgxpool.Pool)) (*Backend, *pgxpool.Pool) {
	t.Helper()
	pool := schemaTestDatabase(t)
	if serverVersionNum(t, pool) < kvEventsRangeMinServerVersion || envKVEventsLayout() == "hash" {
		t.Skip("the range layout is the default only on PostgreSQL 16 or later")
	}
	ctx := t.Context()
	b, err := NewBackend(pool.Config().ConnString(), PoolConfig{WriteMaxConns: 4, ReadMaxConns: 2, LeasePoolMaxConns: 1})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, b.Close()) })
	require.True(t, b.KVEventsRangePartitioned())
	if prepare != nil {
		prepare(pool)
	}
	// Bootstrap needs a larger statement budget than the backend's own
	// coordinator has, as in the integration tests.
	c, err := NewRevisionCoordinator(ctx, b.controlPool, backend.RevisionExecutionLimits{MaxStatements: 21, StatementTimeout: 30 * time.Second, IdleTimeout: 30 * time.Second})
	require.NoError(t, err)
	_, err = c.BootstrapRevisionFencing(ctx, true)
	require.NoError(t, err)
	require.NoError(t, b.RefreshRevisionFencingConnections(true))
	// The coordinators detected the layout.
	require.True(t, c.rangeLayout)
	require.True(t, b.revisionManager.rangeLayout)
	return b, pool
}

// readyTerm claims leadership for owner, activates an epoch reserving block
// revisions and publishes readiness.
func readyTerm(t *testing.T, c *RevisionCoordinator, owner string, block int64) backend.RevisionReservation {
	t.Helper()
	ctx := t.Context()
	claim, err := c.ClaimRevisionLeadership(ctx, owner, "address", time.Minute)
	require.NoError(t, err)
	r, err := c.ActivateRevisionEpoch(ctx, claim, block)
	require.NoError(t, err)
	require.NoError(t, c.PublishReady(ctx, claim, r.Token))
	return r
}

func requireHorizon(t *testing.T, pool *pgxpool.Pool) int64 {
	t.Helper()
	horizon, err := readKVEventsHorizon(t.Context(), pool, unqualifiedRelation)
	require.NoError(t, err)
	require.NoError(t, checkKVEventsRangeTopology(t.Context(), pool))
	return horizon
}

// TestReserveRevisionsStopsAtHorizon checks that a reservation reaching the
// horizon is refused with ErrRevisionHorizon and changes nothing, and that it
// succeeds once the horizon has advanced.
func TestReserveRevisionsStopsAtHorizon(t *testing.T) {
	t.Parallel()
	b, pool := rangeTestBackend(t, nil)
	ctx := t.Context()
	c := b.revisionManager
	horizon := requireHorizon(t, pool)
	r := readyTerm(t, c, "reserve-horizon", 100)

	state, err := c.LoadRevisionState(ctx)
	require.NoError(t, err)
	// Up to horizon-1 fits; one more does not.
	room := horizon - 1 - state.ReservedThrough
	_, err = c.ReserveRevisions(ctx, r.Token, room+1)
	require.ErrorIs(t, err, backend.ErrRevisionHorizon)
	after, err := c.LoadRevisionState(ctx)
	require.NoError(t, err)
	require.Equal(t, state, after, "a refused reservation changes nothing")

	got, err := c.ReserveRevisions(ctx, r.Token, room)
	require.NoError(t, err)
	require.Equal(t, horizon, got.EndExclusive)
	_, err = c.ReserveRevisions(ctx, r.Token, 1)
	require.ErrorIs(t, err, backend.ErrRevisionHorizon)

	next, err := b.ExtendKVEventsHorizon(ctx, r.Token, kvEventsRangeMinWidth)
	require.NoError(t, err)
	require.Equal(t, horizon+kvEventsRangeMinWidth, next)
	require.Equal(t, next, requireHorizon(t, pool))
	got, err = c.ReserveRevisions(ctx, r.Token, 10)
	require.NoError(t, err)
	require.Equal(t, horizon+10, got.EndExclusive)

	// An insert at the last reservable revision lands in the new partition.
	var table string
	require.NoError(t, pool.QueryRow(ctx, `INSERT INTO kv_events (revision, key, value, event_type) VALUES ($1, 'k', 'v', 0) RETURNING tableoid::regclass::text`, next-1).Scan(&table))
	require.Equal(t, kvEventsRangePartitionName(horizon), table)
}

// TestActivationExtendsHorizon checks that activating a term whose first
// reservation would reach past the horizon creates the partition it needs.
func TestActivationExtendsHorizon(t *testing.T) {
	t.Parallel()
	var horizon int64
	b, pool := rangeTestBackend(t, func(pool *pgxpool.Pool) {
		// Bootstrap takes the revision floor from revision_seq.
		horizon = requireHorizon(t, pool)
		_, err := pool.Exec(t.Context(), `SELECT setval('revision_seq', $1)`, horizon-10)
		require.NoError(t, err)
	})
	r := readyTerm(t, b.revisionManager, "activate-horizon", 100)
	require.Equal(t, horizon-9, r.Start)
	require.Greater(t, requireHorizon(t, pool), r.EndExclusive-1)
}

// TestExtendKVEventsHorizonRejectsStaleTerm checks that a term superseded
// after its extension began cannot attach a partition: its shared epoch
// guard matches no epoch row.
func TestExtendKVEventsHorizonRejectsStaleTerm(t *testing.T) {
	t.Parallel()
	b, pool := rangeTestBackend(t, nil)
	ctx := t.Context()
	c := b.revisionManager
	old := readyTerm(t, c, "stale-A", 100)
	before := requireHorizon(t, pool)

	b.partitionHook = func(stage string) {
		if stage == "begun" {
			// Admitted, not yet guarded: a recovery activates a new epoch.
			readyTerm(t, c, "stale-A", 100)
		}
	}
	_, err := b.ExtendKVEventsHorizon(ctx, old.Token, kvEventsRangeMinWidth)
	b.partitionHook = nil
	require.ErrorIs(t, err, backend.ErrRevisionAdmissionClosed)
	require.Equal(t, before, requireHorizon(t, pool), "a stale term must not move the horizon")
	var exists bool
	require.NoError(t, pool.QueryRow(ctx, `SELECT to_regclass($1) IS NOT NULL`, kvEventsRangePartitionName(before)).Scan(&exists))
	require.False(t, exists, "a stale term must not create a partition")

	// Admission rejects it from the start too.
	_, err = b.ExtendKVEventsHorizon(ctx, old.Token, kvEventsRangeMinWidth)
	require.ErrorIs(t, err, backend.ErrRevisionAdmissionClosed)
}

// TestKVEventsPartitionCreationIsAtomic kills the creating session after
// each step of a partition's creation and checks that nothing of it remains.
func TestKVEventsPartitionCreationIsAtomic(t *testing.T) {
	t.Parallel()
	pool := schemaTestDatabase(t)
	require.NoError(t, createSchema(pool, 1000, kvEventsLayoutRangePartitioned))
	for _, step := range []string{"create", "attach", "log", "horizon"} {
		t.Run(step, func(t *testing.T) {
			ctx := t.Context()
			horizon := requireHorizon(t, pool)
			conn, err := pool.Acquire(ctx)
			require.NoError(t, err)
			pid := conn.Conn().PgConn().PID()
			// The session dies, as on a crash, mid-transaction.
			hook := func(ctx context.Context, at string) error {
				if at == step {
					_, err := pool.Exec(ctx, `SELECT pg_terminate_backend($1)`, pid)
					require.NoError(t, err)
					return errors.New("crashed after " + at)
				}
				return nil
			}
			err = pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error {
				hookCtx := context.WithValue(ctx, kvEventsPartitionHookKey{}, hook)
				if err := createKVEventsRangePartition(hookCtx, tx, unqualifiedRelation, horizon, horizon+kvEventsRangeMinWidth); err != nil {
					return err
				}
				return nil
			})
			require.Error(t, err)
			conn.Release()

			require.Equal(t, horizon, requireHorizon(t, pool))
			var exists bool
			var logged int
			require.NoError(t, pool.QueryRow(ctx, `SELECT to_regclass($1) IS NOT NULL, (SELECT count(*) FROM kv_events_partition_log WHERE name = $1)`,
				kvEventsRangePartitionName(horizon)).Scan(&exists, &logged))
			require.False(t, exists, "no half-created partition")
			require.Zero(t, logged, "no log row")
		})
	}
	// The next creation succeeds.
	horizon := requireHorizon(t, pool)
	require.NoError(t, pgx.BeginFunc(t.Context(), pool, func(tx pgx.Tx) error {
		return createKVEventsRangePartition(t.Context(), tx, unqualifiedRelation, horizon, horizon+kvEventsRangeMinWidth)
	}))
	require.Equal(t, horizon+kvEventsRangeMinWidth, requireHorizon(t, pool))
}

// TestEnsureKVEventsCoverage checks the coverage offline imports rely on:
// partitions no wider than kvEventsRangeMaxWidth for the imported range,
// and one empty partition below it when it lies far above the horizon.
func TestEnsureKVEventsCoverage(t *testing.T) {
	t.Parallel()
	pool := schemaTestDatabase(t)
	ctx := t.Context()
	require.NoError(t, createSchema(pool, 1000, kvEventsLayoutRangePartitioned))
	horizon := requireHorizon(t, pool)
	cover := func(from, through int64) {
		t.Helper()
		require.NoError(t, pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error { return EnsureKVEventsCoverage(ctx, tx, from, through) }))
	}
	cover(1, horizon-1)
	require.Equal(t, horizon, requireHorizon(t, pool), "nothing to do below the horizon")
	cover(horizon-5, horizon+10)
	near := requireHorizon(t, pool)
	require.Greater(t, near, horizon+10)
	require.LessOrEqual(t, near-horizon, kvEventsRangeMinWidth, "one minimum-width partition")

	// A snapshot far above the horizon, spanning more than one maximum width.
	const from, through = int64(50_000_000_000), int64(50_000_000_000) + 3*kvEventsRangeMaxWidth
	cover(from, through)
	top := requireHorizon(t, pool)
	require.Greater(t, top, through)
	leaves, err := kvEventsLeaves(ctx, pool)
	require.NoError(t, err)
	var gap, data int
	for lo, hi := range leaves {
		name := kvEventsRangePartitionName(lo)
		if lo == near && hi == from {
			gap++
			continue
		}
		require.LessOrEqual(t, hi-lo, kvEventsRangeMaxWidth, "partition %s", name)
		if lo >= from {
			data++
		}
	}
	require.Equal(t, 1, gap, "one empty partition below the snapshot")
	require.LessOrEqual(t, data, 9)
	for _, rev := range []int64{from, from + kvEventsRangeMaxWidth + 7, through} {
		_, err := pool.Exec(ctx, `INSERT INTO kv_events (revision, key, value, event_type) VALUES ($1, 'k', 'v', 0)`, rev)
		require.NoError(t, err, "revision %d has a partition", rev)
	}

	// Other layouts are left alone.
	hash := schemaTestDatabase(t)
	require.NoError(t, createSchema(hash, 1000, kvEventsLayoutHashPartitioned))
	require.NoError(t, pgx.BeginFunc(ctx, hash, func(tx pgx.Tx) error { return EnsureKVEventsCoverage(ctx, tx, 1, 1<<40) }))
}

// TestKVEventsPartitionStatusCountsFilled checks the partition status the
// maintainer plans from: empty partitions ahead of the reservations count as
// live but not as filled, so they never make new partitions wider, and filled
// partitions wholly below the compacted revision count as backlog.
func TestKVEventsPartitionStatusCountsFilled(t *testing.T) {
	t.Parallel()
	b, pool := rangeTestBackend(t, nil)
	ctx := t.Context()
	r := readyTerm(t, b.revisionManager, "status-filled", 100)
	horizon := requireHorizon(t, pool)
	for range 3 {
		var err error
		horizon, err = b.ExtendKVEventsHorizon(ctx, r.Token, kvEventsRangeMinWidth)
		require.NoError(t, err)
	}
	st, err := b.KVEventsPartitionStatus(ctx)
	require.NoError(t, err)
	require.Equal(t, horizon, st.Horizon)
	require.Equal(t, r.EndExclusive-1, st.ReservedThrough)
	require.Equal(t, kvEventsRangeInitialPartitions+3, st.LivePartitions)
	require.Equal(t, 1, st.FilledPartitions, "only the partition holding the reservations is filled")

	// Reserving into the next partitions fills them.
	_, err = b.revisionManager.ReserveRevisions(ctx, r.Token, 2*kvEventsRangeMinWidth)
	require.NoError(t, err)
	st, err = b.KVEventsPartitionStatus(ctx)
	require.NoError(t, err)
	require.Equal(t, 3, st.FilledPartitions)
	require.Equal(t, kvEventsRangeInitialPartitions+3, st.LivePartitions)
	require.Zero(t, st.BacklogPartitions, "nothing is compacted")

	// Compaction past the first two partitions makes them retirement's
	// backlog; the one holding the compacted revision is not.
	_, err = pool.Exec(ctx, `INSERT INTO kv_compaction (id, compacted_revision) VALUES (1, $1)
		ON CONFLICT (id) DO UPDATE SET compacted_revision = EXCLUDED.compacted_revision`, 2*kvEventsRangeMinWidth+1)
	require.NoError(t, err)
	st, err = b.KVEventsPartitionStatus(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(2*kvEventsRangeMinWidth+1), st.CompactedRevision)
	require.Equal(t, 3, st.FilledPartitions)
	require.Equal(t, 2, st.BacklogPartitions)
}
