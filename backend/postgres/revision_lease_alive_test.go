// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"
)

func TestRevisionCoreLeaseAliveObservation(t *testing.T) {
	b, c, pool, _ := newRevisionCoreFixture(t)
	b.revisionManager = c
	_, r := coreTestActivate(t, c, "lease-alive")
	ctx := coreTestContext(t)
	zero, err := b.BeginRevisionPreparation(ctx, r.Token, backend.RevisionPreparationLimits{StatementTimeout: time.Second, IdleTimeout: time.Second})
	require.NoError(t, err)
	_, err = zero.IsLeaseAlive(ctx, 42)
	require.ErrorIs(t, err, backend.ErrRevisionLimit)
	require.NoError(t, zero.Rollback())
	for _, scenario := range []string{"live", "expired", "missing", "renewed", "phantom", "unrelated"} {
		t.Run(scenario, func(t *testing.T) {
			// Fixture initialization precedes preparation; interference below is fenced.
			_, err := pool.Exec(ctx, `DELETE FROM kv_leases WHERE lease_id IN (41,42,99)`)
			require.NoError(t, err)
			if scenario != "missing" && scenario != "phantom" {
				offset := time.Hour
				if scenario == "expired" {
					offset = -time.Hour
				}
				_, err = pool.Exec(ctx, `INSERT INTO kv_leases VALUES(42,60,$1)`, time.Now().Add(offset))
				require.NoError(t, err)
			}
			var expiryBefore time.Time
			if scenario == "renewed" || scenario == "unrelated" {
				require.NoError(t, pool.QueryRow(ctx, `SELECT expires_at FROM kv_leases WHERE lease_id=42`).Scan(&expiryBefore))
			}
			var counterBefore int64
			require.NoError(t, pool.QueryRow(ctx, `SELECT counter FROM revision_epoch WHERE id`).Scan(&counterBefore))
			tx, err := b.BeginRevisionPreparation(ctx, r.Token, backend.RevisionPreparationLimits{MaxReadStatements: 1, StatementTimeout: time.Second, IdleTimeout: time.Second})
			require.NoError(t, err)
			defer tx.Rollback()
			alive, err := tx.IsLeaseAlive(ctx, 42)
			require.NoError(t, err)
			require.Equal(t, 1, tx.(*Transaction).fenced.preparation.reads)
			require.Equal(t, scenario == "live" || scenario == "renewed" || scenario == "unrelated", alive)
			interference := scenario == "renewed" || scenario == "phantom" || scenario == "unrelated"
			if interference {
				require.NoError(t, b.RunRevisionMetadataTxn(ctx, r.Token, coreTestLimits(), true, func(ctx context.Context, actor backend.Txn) error {
					switch scenario {
					case "renewed":
						return actor.KeepaliveLeaseNew(ctx, 42)
					case "phantom":
						return actor.GrantLease(ctx, 42, 60)
					default:
						return actor.GrantLease(ctx, 41, 60)
					}
				}))
				var counterAfter int64
				require.NoError(t, pool.QueryRow(ctx, `SELECT counter FROM revision_epoch WHERE id`).Scan(&counterAfter))
				require.Greater(t, counterAfter, counterBefore)
				state, err := c.LoadRevisionState(ctx)
				require.NoError(t, err)
				require.Equal(t, r.Token, state.Token)
				var expiryAfter time.Time
				require.NoError(t, pool.QueryRow(ctx, `SELECT expires_at FROM kv_leases WHERE lease_id=42`).Scan(&expiryAfter))
				if scenario == "renewed" {
					require.False(t, expiryBefore.Equal(expiryAfter), "renewal must change exact expiry, not necessarily increase it")
				}
				if scenario == "unrelated" {
					require.True(t, expiryBefore.Equal(expiryAfter))
				}
			}
			var req *backend.CommitBatchRequest
			if interference {
				req = &backend.CommitBatchRequest{RevisionToken: r.Token, LeaseGrants: []backend.LeaseGrant{{LeaseID: 99, TTLSeconds: 60}}}
			}
			result, err := tx.CommitBatch(ctx, req)
			if interference && (scenario != "unrelated" || err != nil) {
				requirePreparationAbort(t, result, err, tx, scenario != "unrelated")
				require.Equal(t, 13, tx.(*Transaction).fenced.limits.MaxStatements) // setup 7 + read 1 + guard 2 + validation 1 + grant 1 + commit 1
				var sentinelCount int
				require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM kv_leases WHERE lease_id=99`).Scan(&sentinelCount))
				require.Zero(t, sentinelCount)
			} else {
				require.NoError(t, err)
				budget := 12
				if interference {
					budget = 13
					var sentinelCount int
					require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM kv_leases WHERE lease_id=99`).Scan(&sentinelCount))
					require.Equal(t, 1, sentinelCount)
				}
				require.Equal(t, backend.RevisionOutcomeCommitted, tx.TransactionOutcome())
				require.Equal(t, budget, tx.(*Transaction).fenced.used)
			}
		})
	}
}

// This deliberately violates the all-writers-fenced precondition. Its observed
// outcome is diagnostic only, not a portable fencing safety assertion.
func TestRevisionLeaseAliveUnfencedInterferenceDiagnostic(t *testing.T) {
	b, c, pool, _ := newRevisionCoreFixture(t)
	_, r := coreTestActivate(t, c, "unfenced-diagnostic")
	ctx := coreTestContext(t)
	_, err := pool.Exec(ctx, `INSERT INTO kv_leases VALUES(42,60,NOW()+interval '1 hour')`)
	require.NoError(t, err)
	tx, err := b.BeginRevisionPreparation(ctx, r.Token, backend.RevisionPreparationLimits{MaxReadStatements: 1, StatementTimeout: time.Second, IdleTimeout: time.Second})
	require.NoError(t, err)
	defer tx.Rollback()
	alive, err := tx.IsLeaseAlive(ctx, 42)
	require.NoError(t, err)
	require.True(t, alive)
	var before, after time.Time
	require.NoError(t, pool.QueryRow(ctx, `SELECT expires_at FROM kv_leases WHERE lease_id=42`).Scan(&before))
	_, err = pool.Exec(ctx, `UPDATE kv_leases SET expires_at=expires_at+interval '1 hour' WHERE lease_id=42`)
	require.NoError(t, err)
	require.NoError(t, pool.QueryRow(ctx, `SELECT expires_at FROM kv_leases WHERE lease_id=42`).Scan(&after))
	require.False(t, before.Equal(after))
	_, commitErr := tx.CommitBatch(ctx, nil)
	code := ""
	if pgErr, ok := errors.AsType[*pgconn.PgError](commitErr); ok {
		code = pgErr.Code
	}
	t.Logf("DIAGNOSTIC_ONLY unfenced interference: expiry_changed=%t commit_success=%t transaction_outcome=%d sqlstate=%s; not portable safety proof", !before.Equal(after), commitErr == nil, tx.TransactionOutcome(), code)
}
