// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"
)

func TestRevisionCorePreparedChanged(t *testing.T) {
	for _, scenario := range []string{"value", "missing-key", "tombstone", "range-phantom", "lease-attachment", "lease-renewed", "missing-lease", "historical-compacted"} {
		t.Run(scenario, func(t *testing.T) {
			b, c, pool, prefix := newRevisionCoreFixture(t)
			_, reservation := coreTestActivate(t, c, "prepared")
			ctx := coreTestContext(t)
			key := []byte(prefix + "a")
			write := func(req *backend.CommitBatchRequest) {
				tx, err := b.BeginFenced(ctx, reservation.Token, coreTestLimits())
				require.NoError(t, err)
				defer tx.Rollback()
				req.RevisionToken = reservation.Token
				_, err = tx.CommitBatch(ctx, req)
				require.NoError(t, err)
			}
			event := backend.EventWrite{Key: key, Value: []byte("original"), Revision: reservation.Start, CreateRevision: reservation.Start, ModRevision: reservation.Start, Version: 1}
			if scenario == "lease-attachment" {
				event.LeaseID = 11
			}
			if scenario == "tombstone" {
				event.IsDelete = true
				event.Value = nil
			}
			write(&backend.CommitBatchRequest{Events: []backend.EventWrite{event}, LeaseGrants: []backend.LeaseGrant{{LeaseID: 11, TTLSeconds: 30}}})
			prepared, err := b.BeginRevisionPreparation(ctx, reservation.Token, backend.RevisionPreparationLimits{MaxReadStatements: 1, StatementTimeout: 3 * time.Second, IdleTimeout: 5 * time.Second})
			require.NoError(t, err)
			defer prepared.Rollback()
			var originalID, originalRevision int64
			switch scenario {
			case "value", "tombstone":
				values, err := prepared.BatchGetLatestEvents(ctx, [][]byte{key})
				require.NoError(t, err)
				if scenario == "value" {
					values[string(key)].Value[0] = 'x'
					values[string(key)].Version = 99
				} else {
					require.Empty(t, values)
				}
			case "missing-key":
				value, err := prepared.GetLatestEvent(ctx, []byte(prefix+"b"))
				require.NoError(t, err)
				require.Nil(t, value)
			case "range-phantom":
				_, err := prepared.ForEachDeleteCandidate(ctx, []byte(prefix), []byte(prefix+"z"), true, 0, func(candidate *backend.DeleteCandidate) bool { candidate.Key[0] = 'x'; return false })
				require.NoError(t, err)
			case "lease-attachment":
				_, err := prepared.GetKeysForLeases(ctx, []int64{11})
				require.NoError(t, err)
			case "lease-renewed", "missing-lease":
				id := int64(11)
				if scenario == "missing-lease" {
					id = 12
				}
				_, err := prepared.GetLeaseNew(ctx, id)
				require.NoError(t, err)
			case "historical-compacted":
				require.NoError(t, pool.QueryRow(ctx, `SELECT event_id, revision FROM kv_latest WHERE key=$1`, key).Scan(&originalID, &originalRevision))
				_, err := prepared.GetEventByID(ctx, backend.EventRef{Revision: originalRevision, EventID: originalID})
				require.NoError(t, err)
			}
			event.Revision++
			event.ModRevision++
			event.Version++
			event.Value = []byte("changed")
			switch scenario {
			case "missing-key", "range-phantom", "lease-attachment":
				event.Key = []byte(prefix + "b")
			case "tombstone":
				event.Value = nil
			}
			switch scenario {
			case "lease-renewed":
				write(&backend.CommitBatchRequest{LeaseKeepalives: []int64{11}})
			case "missing-lease":
				write(&backend.CommitBatchRequest{LeaseGrants: []backend.LeaseGrant{{LeaseID: 12, TTLSeconds: 30}}})
			case "historical-compacted":
				// Fixture-only compaction under the same production guard.
				tx, err := b.beginFenced(ctx, b.pool, reservation.Token, coreTestLimits(), revisionCommitSynchronous)
				require.NoError(t, err)
				defer tx.Rollback()
				require.NoError(t, tx.GuardRevision(ctx))
				_, err = tx.tx.Exec(ctx, `DELETE FROM kv_events WHERE revision=$1 AND event_id=$2`, originalRevision, originalID)
				require.NoError(t, err)
				require.NoError(t, tx.Commit(ctx))
			default:
				write(&backend.CommitBatchRequest{Events: []backend.EventWrite{event}})
			}
			result, err := prepared.CommitBatch(ctx, &backend.CommitBatchRequest{RevisionToken: reservation.Token, LeaseGrants: []backend.LeaseGrant{{LeaseID: 99, TTLSeconds: 30}}})
			require.Error(t, err)
			require.Nil(t, result)
			// Snapshot-mapped engines can reject the guard with serialization failure
			// instead of reaching the READ COMMITTED observation comparison.
			var outcome *backend.RevisionOutcomeError
			require.ErrorAs(t, err, &outcome)
			require.Equal(t, backend.RevisionOutcomeAborted, outcome.Outcome)
			var sqlErr *pgconn.PgError
			if !errors.Is(err, backend.ErrRevisionPreparationChanged) {
				require.ErrorAs(t, err, &sqlErr)
				require.Equal(t, "40001", sqlErr.Code)
			}
			require.Equal(t, backend.RevisionOutcomeAborted, prepared.TransactionOutcome())
			var count int
			require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM kv_leases WHERE lease_id=99`).Scan(&count))
			require.Zero(t, count)
		})
	}
}

func TestRevisionCorePreparedReadSurfaces(t *testing.T) {
	b, c, _, prefix := newRevisionCoreFixture(t)
	_, r := coreTestActivate(t, c, "prepared")
	ctx := coreTestContext(t)
	seed, err := b.BeginFenced(ctx, r.Token, coreTestLimits())
	require.NoError(t, err)
	defer seed.Rollback()
	key := []byte(prefix + "key")
	id, err := seed.PutEvent(ctx, r.Start, key, []byte{}, 11, r.Start, r.Start, 1)
	require.NoError(t, err)
	require.NoError(t, seed.GrantLease(ctx, 11, 30))
	require.NoError(t, seed.Commit(ctx))
	for _, call := range []func(backend.PreparedRevisionTxn) error{
		func(tx backend.PreparedRevisionTxn) error { _, e := tx.GetLatestEvent(ctx, key); return e },
		func(tx backend.PreparedRevisionTxn) error {
			_, e := tx.BatchGetLatestEvents(ctx, [][]byte{key, []byte("missing")})
			return e
		},
		func(tx backend.PreparedRevisionTxn) error {
			_, e := tx.BatchGetLatestMetadata(ctx, [][]byte{key})
			return e
		},
		func(tx backend.PreparedRevisionTxn) error {
			_, e := tx.BatchGetEventsByIDs(ctx, []backend.EventRef{{Revision: r.Start, EventID: id}})
			return e
		},
		func(tx backend.PreparedRevisionTxn) error {
			_, e := tx.GetEventByID(ctx, backend.EventRef{Revision: r.Start, EventID: id})
			return e
		},
		func(tx backend.PreparedRevisionTxn) error { _, e := tx.GetLeaseNew(ctx, 11); return e },
		func(tx backend.PreparedRevisionTxn) error { _, e := tx.GetKeysForLease(ctx, 11); return e },
		func(tx backend.PreparedRevisionTxn) error { _, e := tx.GetKeysForLeases(ctx, []int64{11}); return e },
		func(tx backend.PreparedRevisionTxn) error { _, e := tx.GetCompactedRevision(ctx); return e },
		func(tx backend.PreparedRevisionTxn) error {
			_, e := tx.ForEachDeleteCandidate(ctx, []byte(prefix), []byte(prefix+"z"), true, 0, func(*backend.DeleteCandidate) bool { return true })
			return e
		},
		func(tx backend.PreparedRevisionTxn) error {
			_, e := tx.ForEachDeleteCandidate(ctx, []byte(prefix), []byte(prefix+"z"), false, 1, func(*backend.DeleteCandidate) bool { return true })
			return e
		},
	} {
		tx, err := b.BeginLeaseRevisionPreparation(ctx, r.Token, backend.RevisionPreparationLimits{MaxReadStatements: 1, StatementTimeout: 3 * time.Second, IdleTimeout: 5 * time.Second})
		require.NoError(t, err)
		defer tx.Rollback()
		require.NoError(t, call(tx))
		_, err = tx.CommitBatch(ctx, nil)
		require.NoError(t, err)
		require.Equal(t, backend.RevisionOutcomeCommitted, tx.TransactionOutcome())
		gate := tx.(*Transaction).fenced
		require.Equal(t, 12, gate.used) // 7 setup + 1 read + 2 guard + 1 validation + 1 commit
		require.Equal(t, gate.used, gate.limits.MaxStatements)
	}
}

func TestRevisionCorePreparedEmptyAndBudget(t *testing.T) {
	b, c, _, _ := newRevisionCoreFixture(t)
	_, r := coreTestActivate(t, c, "prepared")
	ctx := coreTestContext(t)
	for _, reads := range []int{0, 1} {
		for _, empty := range []bool{false, true} {
			t.Run(fmt.Sprintf("reads=%d/empty=%t", reads, empty), func(t *testing.T) {
				tx, err := b.BeginRevisionPreparation(ctx, r.Token, backend.RevisionPreparationLimits{MaxReadStatements: reads, StatementTimeout: 3 * time.Second, IdleTimeout: 5 * time.Second})
				require.NoError(t, err)
				defer tx.Rollback()
				if !empty {
					_, err = tx.GetLatestEvent(context.Background(), []byte("missing"))
					if reads == 0 {
						require.ErrorIs(t, err, backend.ErrRevisionLimit)
					} else {
						require.NoError(t, err)
					}
				}
				_, err = tx.CommitBatch(ctx, &backend.CommitBatchRequest{})
				if reads == 0 && !empty {
					require.ErrorIs(t, err, backend.ErrRevisionLimit)
					require.Equal(t, backend.RevisionOutcomeAborted, tx.TransactionOutcome())
					return
				}
				require.NoError(t, err)
				gate := tx.(*Transaction).fenced
				want := 10
				if !empty {
					want = 12
				}
				require.Equal(t, want, gate.used)
				require.Equal(t, want, gate.limits.MaxStatements)
				require.Equal(t, backend.RevisionOutcomeCommitted, tx.TransactionOutcome())
			})
		}
	}
}

func TestRevisionCorePreparedZeroReadTakeover(t *testing.T) {
	b, c, _, _ := newRevisionCoreFixture(t)
	claim, r := coreTestActivate(t, c, "old-prepared")
	ctx := coreTestContext(t)
	limits := backend.RevisionPreparationLimits{MaxReadStatements: 0, StatementTimeout: 3 * time.Second, IdleTimeout: 5 * time.Second}
	old, err := b.BeginRevisionPreparation(ctx, r.Token, limits)
	require.NoError(t, err)
	defer old.Rollback()
	require.NoError(t, c.ReleaseRevisionLeadership(ctx, claim))
	_, next := coreTestActivate(t, c, "new-prepared")
	require.Greater(t, next.Token.Epoch, r.Token.Epoch)
	result, err := old.CommitBatch(ctx, nil)
	require.Nil(t, result)
	var outcome *backend.RevisionOutcomeError
	require.ErrorAs(t, err, &outcome)
	require.Equal(t, backend.RevisionOutcomeAborted, outcome.Outcome)
	require.Equal(t, backend.RevisionOutcomeAborted, old.TransactionOutcome())
	// Snapshot-mapped engines may abort the guard with a serialization conflict.
	if !errors.Is(err, backend.ErrRevisionAdmissionClosed) {
		var sqlErr *pgconn.PgError
		require.ErrorAs(t, err, &sqlErr)
		require.Equal(t, "40001", sqlErr.Code)
	}
	gate := old.(*Transaction).fenced
	require.Equal(t, 10, gate.limits.MaxStatements)
	require.Zero(t, gate.preparation.reads)
}

func TestRevisionCorePreparedMutationAndToken(t *testing.T) {
	b, c, _, prefix := newRevisionCoreFixture(t)
	claim, r := coreTestActivate(t, c, "prepared")
	ctx := coreTestContext(t)
	begin := func() backend.PreparedRevisionTxn {
		tx, err := b.BeginRevisionPreparation(ctx, r.Token, backend.RevisionPreparationLimits{MaxReadStatements: 1, StatementTimeout: 3 * time.Second, IdleTimeout: 5 * time.Second})
		require.NoError(t, err)
		t.Cleanup(func() { _ = tx.Rollback() })
		return tx
	}
	tx := begin()
	result, err := tx.CommitBatch(ctx, &backend.CommitBatchRequest{RevisionToken: r.Token, Events: []backend.EventWrite{{Key: []byte(prefix + "k"), Value: []byte("value"), Revision: r.Start, CreateRevision: r.Start, ModRevision: r.Start, Version: 1}}})
	require.NoError(t, err)
	require.Equal(t, r.Start, result.MaxRevision)
	require.Equal(t, 12, tx.(*Transaction).fenced.used)
	tx = begin()
	_, err = tx.CommitBatch(ctx, &backend.CommitBatchRequest{LeaseGrants: []backend.LeaseGrant{{LeaseID: 99, TTLSeconds: 30}}})
	require.ErrorIs(t, err, backend.ErrRevisionToken)
	require.Equal(t, backend.RevisionOutcomeAborted, tx.TransactionOutcome())
	require.False(t, tx.(*Transaction).fenced.guarded)
	// An empty response branch with reads still has to fence against takeover.
	tx = begin()
	_, err = tx.GetLatestEvent(ctx, []byte(prefix+"k"))
	require.NoError(t, err)
	require.NoError(t, c.CloseRevisionAdmission(ctx, claim))
	_, err = c.ActivateRevisionEpoch(ctx, claim, 100)
	require.NoError(t, err)
	_, err = tx.CommitBatch(ctx, nil)
	require.Error(t, err)
	require.Equal(t, backend.RevisionOutcomeAborted, tx.TransactionOutcome())
	var outcome *backend.RevisionOutcomeError
	require.ErrorAs(t, err, &outcome)
	require.Equal(t, backend.RevisionOutcomeAborted, outcome.Outcome)
}

// A shared epoch guard lets prepared writers hold the guard together while
// still fencing takeover: activation waits for every shared holder, and a
// shared writer with a superseded token is rejected.
func TestRevisionCoreSharedGuardFencesTakeover(t *testing.T) {
	b, c, pool, prefix := newRevisionCoreFixture(t)
	claimA, a := coreTestActivate(t, c, "shared-A")
	ctx := coreTestContext(t)
	limits := backend.RevisionPreparationLimits{MaxReadStatements: 1, StatementTimeout: 3 * time.Second, IdleTimeout: 5 * time.Second, SharedGuard: true}
	begin := func(token backend.RevisionToken) backend.PreparedRevisionTxn {
		t.Helper()
		tx, err := b.BeginRevisionPreparation(ctx, token, limits)
		require.NoError(t, err)
		t.Cleanup(func() { _ = tx.Rollback() })
		return tx
	}
	write := func(token backend.RevisionToken, revision int64, key string) *backend.CommitBatchRequest {
		return &backend.CommitBatchRequest{RevisionToken: token, Events: []backend.EventWrite{{Key: []byte(prefix + key), Value: []byte("v"), Revision: revision, ModRevision: revision, CreateRevision: revision, Version: 1}}}
	}

	holder := begin(a.Token)
	// Take the guard as a prepared commit does, then hold it uncommitted.
	held := holder.(*Transaction).fenced
	_, err := held.Tx.Exec(ctx, held.epochGuardSQL(), a.Token.Epoch, a.Token.Owner)
	require.NoError(t, err)
	// A second shared writer takes the guard and commits while the first holds it.
	other := begin(a.Token)
	otherCtx, otherCancel := context.WithTimeout(ctx, 2*time.Second)
	_, err = other.CommitBatch(otherCtx, write(a.Token, a.Start+1, "other"))
	otherCancel()
	require.NoError(t, err, "shared writers must not wait for each other")

	_, err = pool.Exec(ctx, `UPDATE cluster_leader SET heartbeat_at=now()-interval '1 hour' WHERE id`)
	require.NoError(t, err)
	claimB, err := c.ClaimRevisionLeadership(ctx, "shared-B", "address", time.Second)
	require.NoError(t, err)
	require.NoError(t, c.CloseRevisionAdmission(ctx, claimB))
	require.ErrorIs(t, c.HeartbeatRevisionLeadership(ctx, claimA), backend.ErrRevisionClaimLost)
	waitCtx, waitCancel := context.WithTimeout(ctx, 200*time.Millisecond)
	_, err = c.ActivateRevisionEpoch(waitCtx, claimB, 100)
	waitCancel()
	require.Error(t, err, "activation must wait for the shared holder")

	_, err = holder.CommitBatch(ctx, write(a.Token, a.Start, "holder"))
	require.NoError(t, err)
	next, err := c.ActivateRevisionEpoch(ctx, claimB, 100)
	require.NoError(t, err)
	require.NoError(t, c.PublishReady(ctx, claimB, next.Token))

	_, err = b.BeginRevisionPreparation(ctx, a.Token, limits)
	require.ErrorIs(t, err, backend.ErrRevisionAdmissionClosed, "a superseded token is not admitted")
	stale := begin(next.Token)
	stale.(*Transaction).fenced.token = a.Token // forge an old-epoch writer past admission
	_, err = stale.CommitBatch(ctx, write(a.Token, a.Start+2, "stale"))
	require.Error(t, err, "the shared guard rejects a superseded token")
	var count int
	require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM kv_latest WHERE key=$1`, []byte(prefix+"stale")).Scan(&count))
	require.Zero(t, count)
}

// TestRevisionCoreReservationSharesGuard extends a reservation while a write
// batch holds the shared epoch guard: the extension must not wait for it. A
// takeover must still start above the extension, and the superseded token can
// no longer reserve.
func TestRevisionCoreReservationSharesGuard(t *testing.T) {
	b, c, pool, _ := newRevisionCoreFixture(t)
	claimA, a := coreTestActivate(t, c, "reserve-A")
	ctx := coreTestContext(t)
	limits := backend.RevisionPreparationLimits{MaxReadStatements: 1, StatementTimeout: 3 * time.Second, IdleTimeout: 5 * time.Second, SharedGuard: true}
	holder, err := b.BeginRevisionPreparation(ctx, a.Token, limits)
	require.NoError(t, err)
	t.Cleanup(func() { _ = holder.Rollback() })
	held := holder.(*Transaction).fenced
	_, err = held.Tx.Exec(ctx, held.epochGuardSQL(), a.Token.Epoch, a.Token.Owner)
	require.NoError(t, err)

	reserveCtx, reserveCancel := context.WithTimeout(ctx, 2*time.Second)
	extension, err := c.ReserveRevisions(reserveCtx, a.Token, 10)
	reserveCancel()
	require.NoError(t, err, "an extension must not wait for a shared write batch")
	require.Equal(t, a.EndExclusive, extension.Start)
	require.Equal(t, a.EndExclusive+10, extension.EndExclusive)
	require.NoError(t, holder.Rollback())

	_, err = pool.Exec(ctx, `UPDATE cluster_leader SET heartbeat_at=now()-interval '1 hour' WHERE id`)
	require.NoError(t, err)
	claimB, err := c.ClaimRevisionLeadership(ctx, "reserve-B", "address", time.Second)
	require.NoError(t, err)
	require.NoError(t, c.CloseRevisionAdmission(ctx, claimB))
	require.ErrorIs(t, c.HeartbeatRevisionLeadership(ctx, claimA), backend.ErrRevisionClaimLost)
	next, err := c.ActivateRevisionEpoch(ctx, claimB, 100)
	require.NoError(t, err)
	require.Equal(t, extension.EndExclusive, next.Start, "the takeover starts above the extension")
	_, err = c.ReserveRevisions(ctx, a.Token, 10)
	require.Error(t, err, "a superseded token cannot reserve")
}

// TestRevisionCoreMetadataGuardTimeoutAborts runs metadata operations whose
// exclusive epoch guard waits behind a write batch holding the shared guard
// until the operation deadline expires, as background compaction did under
// deep write load. COMMIT was never sent, so the outcome must be aborted: an
// unknown outcome retires the term.
func TestRevisionCoreMetadataGuardTimeoutAborts(t *testing.T) {
	b, c, _, _ := newRevisionCoreFixture(t)
	b.revisionManager = c
	_, a := coreTestActivate(t, c, "metadata-timeout")
	ctx := coreTestContext(t)
	limits := backend.RevisionPreparationLimits{MaxReadStatements: 1, StatementTimeout: 3 * time.Second, IdleTimeout: 5 * time.Second, SharedGuard: true}
	holder, err := b.BeginRevisionPreparation(ctx, a.Token, limits)
	require.NoError(t, err)
	t.Cleanup(func() { _ = holder.Rollback() })
	held := holder.(*Transaction).fenced
	_, err = held.Tx.Exec(ctx, held.epochGuardSQL(), a.Token.Epoch, a.Token.Owner)
	require.NoError(t, err)

	tests := []struct {
		name string
		run  func(context.Context, func()) error
	}{
		{"sql", func(ctx context.Context, called func()) error {
			return b.RunRevisionMetadata(ctx, a.Token, coreTestLimits(), func(RevisionMetadataSQL) error { called(); return nil })
		}},
		{"txn", func(ctx context.Context, called func()) error {
			return b.RunRevisionMetadataTxn(ctx, a.Token, coreTestLimits(), false, func(context.Context, backend.Txn) error { called(); return nil })
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			opCtx, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
			defer cancel()
			calls := 0
			err := tc.run(opCtx, func() { calls++ })
			require.Error(t, err)
			require.Zero(t, calls, "the guard must still be waiting at the deadline")
			var outcome *backend.RevisionOutcomeError
			require.ErrorAs(t, err, &outcome)
			require.Equal(t, backend.RevisionOutcomeAborted, outcome.Outcome, "a guard timeout before COMMIT is not an unknown outcome: %v", err)
		})
	}

	require.NoError(t, holder.Rollback())
	require.NoError(t, b.RunRevisionMetadata(ctx, a.Token, coreTestLimits(), func(RevisionMetadataSQL) error { return nil }))
	state, err := c.LoadRevisionState(ctx)
	require.NoError(t, err)
	require.Equal(t, a.Token, state.Token)
	require.True(t, state.Ready)
}

// TestRevisionCoreSharedMetadataGuard runs metadata under the shared epoch
// guard while a write batch holds it, as fenced compaction does: it must not
// wait for the batch, a takeover must still wait for a shared metadata holder,
// and a superseded token must be rejected before its statements run.
func TestRevisionCoreSharedMetadataGuard(t *testing.T) {
	b, c, pool, _ := newRevisionCoreFixture(t)
	b.revisionManager = c
	claimA, a := coreTestActivate(t, c, "shared-metadata-A")
	ctx := coreTestContext(t)
	shared := coreTestLimits()
	shared.SharedGuard = true
	holder, err := b.BeginRevisionPreparation(ctx, a.Token, backend.RevisionPreparationLimits{MaxReadStatements: 1, StatementTimeout: 3 * time.Second, IdleTimeout: 5 * time.Second, SharedGuard: true})
	require.NoError(t, err)
	t.Cleanup(func() { _ = holder.Rollback() })
	held := holder.(*Transaction).fenced
	_, err = held.Tx.Exec(ctx, held.epochGuardSQL(), a.Token.Epoch, a.Token.Owner)
	require.NoError(t, err)

	tests := []struct {
		name string
		run  func(context.Context, backend.RevisionToken, func()) error
	}{
		{"sql", func(ctx context.Context, token backend.RevisionToken, called func()) error {
			return b.RunRevisionMetadata(ctx, token, shared, func(RevisionMetadataSQL) error { called(); return nil })
		}},
		{"txn", func(ctx context.Context, token backend.RevisionToken, called func()) error {
			return b.RunRevisionMetadataTxn(ctx, token, shared, false, func(context.Context, backend.Txn) error { called(); return nil })
		}},
	}
	for _, tc := range tests {
		opCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		calls := 0
		err := tc.run(opCtx, a.Token, func() { calls++ })
		cancel()
		require.NoError(t, err, "%s: shared metadata must not wait for a write batch", tc.name)
		require.Equal(t, 1, calls, tc.name)
	}
	require.NoError(t, holder.Rollback())

	// Hold the shared guard in a metadata transaction across a takeover attempt.
	entered, release, done := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	go func() { // Shutdown: release is closed below before the test returns.
		done <- b.RunRevisionMetadata(ctx, a.Token, shared, func(RevisionMetadataSQL) error {
			close(entered)
			<-release
			return nil
		})
	}()
	<-entered
	_, err = pool.Exec(ctx, `UPDATE cluster_leader SET heartbeat_at=now()-interval '1 hour' WHERE id`)
	require.NoError(t, err)
	claimB, err := c.ClaimRevisionLeadership(ctx, "shared-metadata-B", "address", time.Second)
	require.NoError(t, err)
	require.NoError(t, c.CloseRevisionAdmission(ctx, claimB))
	require.ErrorIs(t, c.HeartbeatRevisionLeadership(ctx, claimA), backend.ErrRevisionClaimLost)
	waitCtx, waitCancel := context.WithTimeout(ctx, 200*time.Millisecond)
	_, err = c.ActivateRevisionEpoch(waitCtx, claimB, 100)
	waitCancel()
	require.ErrorIs(t, err, context.DeadlineExceeded, "activation must wait for the shared metadata holder")
	close(release)
	require.NoError(t, <-done)
	next, err := c.ActivateRevisionEpoch(ctx, claimB, 100)
	require.NoError(t, err)
	require.NoError(t, c.PublishReady(ctx, claimB, next.Token))

	for _, tc := range tests {
		calls := 0
		require.Error(t, tc.run(ctx, a.Token, func() { calls++ }), "%s: a superseded token must be rejected", tc.name)
		require.Zero(t, calls, tc.name)
	}
}

// Compaction metadata runs under the shared guard, so concurrent setters are
// no longer serialized: the compacted revision marker must never move back.
func TestRevisionCoreCompactedRevisionMonotonic(t *testing.T) {
	b, c, _, _ := newRevisionCoreFixture(t)
	b.revisionManager = c
	_, a := coreTestActivate(t, c, "compacted-monotonic")
	ctx := coreTestContext(t)
	shared := coreTestLimits()
	shared.SharedGuard = true
	set := func(revision int64) {
		t.Helper()
		require.NoError(t, b.RunRevisionMetadataTxn(ctx, a.Token, shared, false, func(ctx context.Context, txn backend.Txn) error {
			return txn.SetCompactedRevision(ctx, revision)
		}))
	}
	get := func() int64 {
		t.Helper()
		var revision int64
		require.NoError(t, b.RunRevisionMetadataTxn(ctx, a.Token, shared, false, func(ctx context.Context, txn backend.Txn) error {
			var err error
			revision, err = txn.GetCompactedRevision(ctx)
			return err
		}))
		return revision
	}
	set(200)
	require.Equal(t, int64(200), get())
	set(100)
	require.Equal(t, int64(200), get(), "a lower compacted revision must not replace a higher one")
	set(300)
	require.Equal(t, int64(300), get())
}

// PipelinedTxn sets the compacted revision with the same monotonic upsert.
func TestPipelinedCompactedRevisionMonotonic(t *testing.T) {
	if testing.Short() || os.Getenv("TEST_POSTGRES_DSN") == "" {
		t.Skip("requires TEST_POSTGRES_DSN")
	}
	ctx := coreTestContext(t)
	cfg, err := pgxpool.ParseConfig(os.Getenv("TEST_POSTGRES_DSN"))
	require.NoError(t, err)
	schema := "pipelined_compacted_" + strings.ToLower(rand.Text())
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	cfg.MaxConns = 2
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	_, err = pool.Exec(ctx, "CREATE SCHEMA "+schema+"; CREATE TABLE kv_compaction (id INT PRIMARY KEY, compacted_revision BIGINT NOT NULL, updated_at TIMESTAMPTZ)")
	require.NoError(t, err)
	t.Cleanup(func() { _, _ = pool.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE") })
	conn, err := pool.Acquire(ctx)
	require.NoError(t, err)
	defer conn.Release()
	txn := &PipelinedTxn{conn: conn, ctx: ctx}
	for _, step := range []struct{ set, want int64 }{{200, 200}, {100, 200}, {300, 300}} {
		require.NoError(t, txn.SetCompactedRevision(ctx, step.set))
		got, err := txn.GetCompactedRevision(ctx)
		require.NoError(t, err)
		require.Equal(t, step.want, got, "after setting %d", step.set)
	}
}

// Stream discovery lists the partitions of the kv_events the search_path
// resolves, qualified with their own schema, not those of public.kv_events.
func TestKVEventsPartitionsFollowSearchPath(t *testing.T) {
	if testing.Short() || os.Getenv("TEST_POSTGRES_DSN") == "" {
		t.Skip("requires TEST_POSTGRES_DSN")
	}
	ctx := coreTestContext(t)
	suffix := strings.ToLower(rand.Text())
	other, tenant := "parts_other_"+suffix, "parts_tenant_"+suffix
	cfg, err := pgxpool.ParseConfig(os.Getenv("TEST_POSTGRES_DSN"))
	require.NoError(t, err)
	cfg.ConnConfig.RuntimeParams["search_path"] = tenant + "," + other
	cfg.MaxConns = 2
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	for _, schema := range []string{other, tenant} {
		_, err = pool.Exec(ctx, "CREATE SCHEMA "+schema+"; CREATE TABLE "+schema+".kv_events (revision BIGINT, event_id BIGINT, PRIMARY KEY (revision, event_id)) PARTITION BY HASH (event_id)")
		require.NoError(t, err)
		t.Cleanup(func() { _, _ = pool.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE") })
	}
	for i := range 3 {
		_, err = pool.Exec(ctx, fmt.Sprintf("CREATE TABLE %[1]s.kv_events_p%02[2]d PARTITION OF %[1]s.kv_events FOR VALUES WITH (MODULUS 3, REMAINDER %[2]d)", tenant, i))
		require.NoError(t, err)
	}
	_, err = pool.Exec(ctx, "CREATE TABLE "+other+".kv_events_p00 PARTITION OF "+other+".kv_events FOR VALUES WITH (MODULUS 1, REMAINDER 0)")
	require.NoError(t, err)
	names, err := listKVEventsPartitions(ctx, pool)
	require.NoError(t, err)
	require.Equal(t, []string{`"` + tenant + `"."kv_events_p00"`, `"` + tenant + `"."kv_events_p01"`, `"` + tenant + `"."kv_events_p02"`}, names)
}
