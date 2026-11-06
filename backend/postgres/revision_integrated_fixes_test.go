// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"
)

func TestRevisionCoreEventBaselineOrdering(t *testing.T) {
	b, c, pool, prefix := newRevisionCoreFixture(t)
	_, r := coreTestActivate(t, c, "ordering")
	ctx := coreTestContext(t)
	for _, prepared := range []bool{false, true} {
		t.Run(strconv.FormatBool(prepared), func(t *testing.T) {
			key := []byte(prefix + strconv.FormatBool(prepared))
			newer, err := b.BeginRevisionPreparation(ctx, r.Token, backend.RevisionPreparationLimits{StatementTimeout: time.Second, IdleTimeout: time.Second})
			require.NoError(t, err)
			_, err = newer.CommitBatch(ctx, &backend.CommitBatchRequest{RevisionToken: r.Token, Events: []backend.EventWrite{{Key: key, Value: []byte("newer"), Revision: r.Start + 1, ModRevision: r.Start + 1, CreateRevision: r.Start + 1, Version: 1}}})
			require.NoError(t, err)
			var tx backend.PreparedRevisionTxn
			if prepared {
				tx, err = b.BeginRevisionPreparation(ctx, r.Token, backend.RevisionPreparationLimits{MaxReadStatements: 1, StatementTimeout: time.Second, IdleTimeout: time.Second})
			} else {
				var fixed backend.Txn
				fixed, err = b.BeginFenced(ctx, r.Token, coreTestLimits())
				tx = fixed.(*Transaction)
			}
			require.NoError(t, err)
			defer tx.Rollback()
			// The preread already sees R+1; replaying it unchanged is insufficient.
			observed, err := tx.GetLatestEvent(ctx, key)
			require.NoError(t, err)
			require.Equal(t, r.Start+1, observed.ModRevision)
			_, err = tx.CommitBatch(ctx, &backend.CommitBatchRequest{RevisionToken: r.Token, Events: []backend.EventWrite{{Key: key, Value: []byte("old"), Revision: r.Start, ModRevision: r.Start, CreateRevision: observed.CreateRevision, Version: 2}}})
			require.ErrorIs(t, err, backend.ErrRevisionPreparationChanged)
			require.Equal(t, backend.RevisionOutcomeAborted, tx.TransactionOutcome())
			var count int
			require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM kv_events WHERE key=$1`, key).Scan(&count))
			require.Equal(t, 1, count)
			valid, err := b.BeginRevisionPreparation(ctx, r.Token, backend.RevisionPreparationLimits{StatementTimeout: time.Second, IdleTimeout: time.Second})
			require.NoError(t, err)
			_, err = valid.CommitBatch(ctx, &backend.CommitBatchRequest{RevisionToken: r.Token, Events: []backend.EventWrite{
				{Key: key, Revision: r.Start + 2, ModRevision: r.Start + 2, CreateRevision: r.Start + 1, Version: 2},
				{Key: key, Revision: r.Start + 3, ModRevision: r.Start + 3, CreateRevision: r.Start + 1, Version: 3},
			}})
			require.NoError(t, err, "multiple events compare only the initial baseline")
		})
	}
}

func TestRevisionCoreExpiryAllOrNothing(t *testing.T) {
	for _, prepared := range []bool{false, true} {
		for _, mode := range []string{"future", "missing", "duplicate", "renewed_in_batch", "expired", "transaction_time"} {
			t.Run(fmt.Sprintf("prepared=%t/%s", prepared, mode), func(t *testing.T) {
				b, c, pool, prefix := newRevisionCoreFixture(t)
				_, r := coreTestActivate(t, c, "expiry")
				ctx := coreTestContext(t)
				if mode != "missing" {
					offset := -time.Hour
					if mode == "future" {
						offset = time.Hour
					}
					_, err := pool.Exec(ctx, `INSERT INTO kv_leases VALUES(123,60,$1)`, time.Now().Add(offset))
					require.NoError(t, err)
				}
				var tx backend.PreparedRevisionTxn
				var err error
				if prepared {
					tx, err = b.BeginRevisionPreparation(ctx, r.Token, backend.RevisionPreparationLimits{StatementTimeout: time.Second, IdleTimeout: time.Second})
				} else {
					var fixed backend.Txn
					fixed, err = b.BeginFenced(ctx, r.Token, coreTestLimits())
					tx = fixed.(*Transaction)
				}
				require.NoError(t, err)
				defer tx.Rollback()
				if mode == "transaction_time" {
					// PostgreSQL now() is the transaction start, not wall clock at
					// commit. A Go expiry decision made later cannot override it.
					_, err = pool.Exec(ctx, `UPDATE kv_leases SET expires_at=clock_timestamp() WHERE lease_id=123`)
					require.NoError(t, err)
				}
				req := &backend.CommitBatchRequest{RevisionToken: r.Token, Events: []backend.EventWrite{{Key: []byte(prefix + "key"), Revision: r.Start, ModRevision: r.Start, IsDelete: true, LeaseID: 123}}, LeaseExpiryDeletes: []int64{123}}
				req.WatchIndexes = []*backend.WatchIndexEntry{{PatternType: backend.WatchPatternExact, PatternKey: []byte(prefix + "key"), EventKey: []byte(prefix + "key"), Revision: r.Start, Sequence: 1, EventType: backend.EventTypeDelete}}
				if mode == "duplicate" {
					req.LeaseExpiryDeletes = append(req.LeaseExpiryDeletes, 123)
				}
				if mode == "renewed_in_batch" {
					req.LeaseKeepalives = []int64{123}
				}
				_, err = tx.CommitBatch(ctx, req)
				if mode == "expired" {
					require.NoError(t, err)
					return
				}
				require.ErrorIs(t, err, backend.ErrRevisionPreparationChanged)
				require.Equal(t, backend.RevisionOutcomeAborted, tx.TransactionOutcome())
				var count int
				require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM kv_events`).Scan(&count))
				require.Zero(t, count)
				require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM kv_key_leases`).Scan(&count))
				require.Zero(t, count)
				require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM kv_watch_index`).Scan(&count))
				require.Zero(t, count)
				if mode == "renewed_in_batch" {
					var expired bool
					require.NoError(t, pool.QueryRow(ctx, `SELECT expires_at <= now() FROM kv_leases WHERE lease_id=123`).Scan(&expired))
					require.True(t, expired, "the renewal itself must roll back")
				}
			})
		}
	}
}

func TestRevisionCoreOfflineMaintenanceDurability(t *testing.T) {
	_, c, _, _ := newRevisionCoreFixture(t)
	ctx := coreTestContext(t)
	// Use one retained pool session to prove SET LOCAL does not change its
	// session default. The coordinator's raw import transaction uses this pool.
	config := c.pool.Config().Copy()
	config.ConnConfig.RuntimeParams["synchronous_commit"] = "off"
	control, err := pgxpool.NewWithConfig(ctx, config)
	require.NoError(t, err)
	defer control.Close()
	manager, err := NewRevisionCoordinator(ctx, control, coreTestLimits())
	require.NoError(t, err)
	require.NoError(t, manager.RunOfflineRevisionMaintenance(ctx, true, func(tx pgx.Tx) (int64, error) {
		var setting string
		require.NoError(t, tx.QueryRow(ctx, `SHOW synchronous_commit`).Scan(&setting))
		require.Equal(t, "on", setting)
		return 0, nil
	}))
	var setting string
	require.NoError(t, control.QueryRow(ctx, `SHOW synchronous_commit`).Scan(&setting))
	require.Equal(t, "off", setting)
}

func TestRevisionCoreRangePreparationPhantoms(t *testing.T) {
	b, c, pool, prefix := newRevisionCoreFixture(t)
	_, r := coreTestActivate(t, c, "range")
	ctx := coreTestContext(t)
	tx, err := b.BeginRevisionPreparation(ctx, r.Token, backend.RevisionPreparationLimits{MaxReadStatements: 2, StatementTimeout: time.Second, IdleTimeout: time.Second})
	require.NoError(t, err)
	defer tx.Rollback()
	_, err = tx.GetCompactedRevision(ctx)
	require.NoError(t, err)
	events, err := tx.RangeRevisionEvents(ctx, []byte(prefix), []byte(prefix+"z"), 0)
	require.NoError(t, err)
	require.Empty(t, events)
	other, err := b.BeginRevisionPreparation(ctx, r.Token, backend.RevisionPreparationLimits{StatementTimeout: time.Second, IdleTimeout: time.Second})
	require.NoError(t, err)
	_, err = other.CommitBatch(ctx, &backend.CommitBatchRequest{RevisionToken: r.Token, Events: []backend.EventWrite{{Key: []byte(prefix + "a"), Value: []byte("phantom"), Revision: r.Start + 1, ModRevision: r.Start + 1, CreateRevision: r.Start + 1, Version: 1}}})
	require.NoError(t, err)
	result, err := tx.CommitBatch(ctx, &backend.CommitBatchRequest{RevisionToken: r.Token, LeaseGrants: []backend.LeaseGrant{{LeaseID: 99, TTLSeconds: 60}}})
	requirePreparationAbort(t, result, err, tx, true)
	var sentinelCount int
	require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM kv_leases WHERE lease_id=99`).Scan(&sentinelCount))
	require.Zero(t, sentinelCount)
	require.Equal(t, 15, tx.(*Transaction).fenced.limits.MaxStatements) // setup 7 + reads 2 + guard 2 + validations 2 + grant 1 + commit 1
	fresh, err := b.BeginRevisionPreparation(ctx, r.Token, backend.RevisionPreparationLimits{MaxReadStatements: 1, StatementTimeout: time.Second, IdleTimeout: time.Second})
	require.NoError(t, err)
	defer fresh.Rollback()
	events, err = fresh.RangeRevisionEvents(ctx, []byte(prefix), []byte{0}, r.Start+1)
	require.NoError(t, err)
	require.Len(t, events, 1)
	_, err = fresh.CommitBatch(ctx, nil)
	require.NoError(t, err)
	require.Equal(t, 12, fresh.(*Transaction).fenced.used)
}

func TestRevisionPlanPrerequisitesFrozenAndBudgeted(t *testing.T) {
	t.Parallel()
	req := &backend.CommitBatchRequest{Events: []backend.EventWrite{{Key: []byte("k"), Revision: 9}, {Key: []byte("k"), Revision: 7}}, LeaseExpiryDeletes: []int64{42}}
	p, err := buildCommitPlan(req, true)
	require.NoError(t, err)
	require.Len(t, p.prerequisites, 2)
	require.Equal(t, []any{[]byte("k"), int64(7)}, p.prerequisites[0].args)
	req.Events[0].Key[0] = 'x'
	req.LeaseExpiryDeletes[0] = 99
	require.Equal(t, []any{[]byte("k"), int64(7)}, p.prerequisites[0].args)
	require.Equal(t, []any{int64(42)}, p.prerequisites[1].args)
	gate := &revisionTx{used: 7, preparation: &revisionPreparation{}}
	require.NoError(t, gate.sealPreparation(p))
	require.Equal(t, 10+len(p.statements)+len(p.prerequisites), gate.limits.MaxStatements)
}

// Prepared revision writes defer their WAL flush to the synchronous watermark
// publication; every other fenced transaction commits synchronously.
func TestRevisionCoreCommitDurabilityByPath(t *testing.T) {
	b, c, _, _ := newRevisionCoreFixture(t)
	_, r := coreTestActivate(t, c, "durability")
	ctx := coreTestContext(t)
	show := func(tx *Transaction) string {
		t.Helper()
		var setting string
		require.NoError(t, tx.fenced.Tx.QueryRow(ctx, `SHOW synchronous_commit`).Scan(&setting))
		return setting
	}
	prepared, err := b.BeginRevisionPreparation(ctx, r.Token, backend.RevisionPreparationLimits{MaxReadStatements: 4, StatementTimeout: 3 * time.Second, IdleTimeout: 5 * time.Second})
	require.NoError(t, err)
	require.Equal(t, "off", show(prepared.(*Transaction)))
	require.NoError(t, prepared.Rollback())

	fenced, err := b.BeginFenced(ctx, r.Token, coreTestLimits())
	require.NoError(t, err)
	require.Equal(t, "on", show(fenced.(*Transaction)))
	require.NoError(t, fenced.Rollback())

	lease, err := b.BeginLeaseFenced(ctx, r.Token, coreTestLimits())
	require.NoError(t, err)
	require.Equal(t, "on", show(lease.(*fencedPipeline).Transaction))
	lease.Release()
}
