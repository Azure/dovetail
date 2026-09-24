// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"
)

// TestRevisionCoreLeaseAttachmentRevokeOrdering forces both interleavings
// without sleeps. Replayed preparation reads and the epoch guard must prevent
// an attachment from surviving a successful revoke without its lease.
func TestRevisionCoreLeaseAttachmentRevokeOrdering(t *testing.T) {
	t.Parallel()
	for _, putWins := range []bool{true, false} {
		name := "revoke wins"
		if putWins {
			name = "put wins"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			b, c, pool, prefix := newRevisionCoreFixture(t)
			_, reservation := coreTestActivate(t, c, "lease-attachment")
			ctx := coreTestContext(t)
			const leaseID int64 = 41
			key := []byte(prefix + "attached")
			grant, err := b.BeginFenced(ctx, reservation.Token, coreTestLimits())
			require.NoError(t, err)
			defer grant.Rollback()
			_, err = grant.CommitBatch(ctx, &backend.CommitBatchRequest{RevisionToken: reservation.Token,
				LeaseGrants: []backend.LeaseGrant{{LeaseID: leaseID, TTLSeconds: 60}}})
			require.NoError(t, err)
			limits := backend.RevisionPreparationLimits{MaxReadStatements: 3, StatementTimeout: 3 * time.Second, IdleTimeout: 5 * time.Second}
			put, err := b.BeginRevisionPreparation(ctx, reservation.Token, limits)
			require.NoError(t, err)
			defer put.Rollback()
			revoke, err := b.BeginRevisionPreparation(ctx, reservation.Token, limits)
			require.NoError(t, err)
			defer revoke.Rollback()
			readLease := func(tx backend.PreparedRevisionTxn) {
				t.Helper()
				lease, readErr := tx.GetLeaseNew(ctx, leaseID)
				require.NoError(t, readErr)
				require.NotNil(t, lease)
			}
			readLease(put)
			readLease(revoke)
			keys, err := revoke.GetKeysForLease(ctx, leaseID)
			require.NoError(t, err)
			require.Empty(t, keys, "revoke must prepare before the new mapping exists")
			putRequest := &backend.CommitBatchRequest{RevisionToken: reservation.Token, Events: []backend.EventWrite{{
				Key: key, Value: []byte("value"), Revision: reservation.Start, CreateRevision: reservation.Start,
				ModRevision: reservation.Start, Version: 1, LeaseID: leaseID,
			}}}
			revokeRequest := &backend.CommitBatchRequest{RevisionToken: reservation.Token, LeaseDeletes: []int64{leaseID}}
			if putWins {
				_, err = put.CommitBatch(ctx, putRequest)
				require.NoError(t, err)
				result, staleErr := revoke.CommitBatch(ctx, revokeRequest)
				require.Nil(t, result)
				require.ErrorIs(t, staleErr, backend.ErrRevisionPreparationChanged)
				require.Equal(t, backend.RevisionOutcomeAborted, revoke.TransactionOutcome())
				var leaseCount, mappingCount int
				require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM kv_leases WHERE lease_id=$1`, leaseID).Scan(&leaseCount))
				require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM kv_key_leases WHERE lease_id=$1 AND key=$2`, leaseID, key).Scan(&mappingCount))
				require.Equal(t, 1, leaseCount)
				require.Equal(t, 1, mappingCount)
				// Retry the revoke from a fresh preparation. The attached key is now
				// visible and must be tombstoned in the same commit as lease removal.
				fresh, beginErr := b.BeginRevisionPreparation(ctx, reservation.Token, limits)
				require.NoError(t, beginErr)
				defer fresh.Rollback()
				readLease(fresh)
				keys, err = fresh.GetKeysForLease(ctx, leaseID)
				require.NoError(t, err)
				require.Equal(t, [][]byte{key}, keys)
				previous, err := fresh.GetLatestEvent(ctx, key)
				require.NoError(t, err)
				require.NotNil(t, previous)
				revokeRequest.Events = []backend.EventWrite{{Key: key, Revision: reservation.Start + 1,
					CreateRevision: reservation.Start, ModRevision: reservation.Start + 1,
					Version: 2, PrevEventID: previous.EventID, IsDelete: true, LeaseID: leaseID}}
				_, err = fresh.CommitBatch(ctx, revokeRequest)
				require.NoError(t, err)
			} else {
				_, err = revoke.CommitBatch(ctx, revokeRequest)
				require.NoError(t, err)
				result, staleErr := put.CommitBatch(ctx, putRequest)
				require.Nil(t, result)
				require.ErrorIs(t, staleErr, backend.ErrRevisionPreparationChanged)
				require.Equal(t, backend.RevisionOutcomeAborted, put.TransactionOutcome())
			}
			var leaseCount, mappingCount, liveKeys int
			require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM kv_leases WHERE lease_id=$1`, leaseID).Scan(&leaseCount))
			require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM kv_key_leases WHERE lease_id=$1`, leaseID).Scan(&mappingCount))
			require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM kv_latest WHERE key=$1 AND event_type=0`, key).Scan(&liveKeys))
			require.Zero(t, leaseCount)
			require.Zero(t, mappingCount)
			require.Zero(t, liveKeys)
		})
	}
}
