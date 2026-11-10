// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"math/rand/v2"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestGetExpiredLeasesEarliestFirst requires the lease reaper's bounded
// selection to return the earliest-expired leases first, as etcd revokes
// them, whatever order the rows were written in.
func TestGetExpiredLeasesEarliestFirst(t *testing.T) {
	if testing.Short() {
		t.Skip("requires PostgreSQL")
	}
	be := canonicalShadowTestBackend(t)
	ctx := context.Background()
	base := rand.Int64N(1<<40) + 1<<50
	ids := []int64{base, base + 1, base + 2}
	t.Cleanup(func() {
		_, _ = be.GetPool().Exec(context.Background(), `DELETE FROM kv_leases WHERE lease_id = ANY($1)`, ids)
	})
	// Written in id order, expiring in reverse id order.
	for i, id := range ids {
		_, err := be.GetPool().Exec(ctx, `INSERT INTO kv_leases (lease_id, ttl_seconds, expires_at)
			VALUES ($1, 60, now() - make_interval(hours => 1000 + $2::int))`, id, i)
		require.NoError(t, err)
	}
	snap, err := be.GetSnapshot(ctx)
	require.NoError(t, err)
	defer snap.Close()
	expired, err := snap.GetExpiredLeases(ctx, 0)
	require.NoError(t, err)
	var got []int64
	for _, lease := range expired {
		for _, id := range ids {
			if lease.LeaseID == id {
				got = append(got, id)
			}
		}
	}
	require.Equal(t, []int64{ids[2], ids[1], ids[0]}, got)
	// A bounded cycle takes the earliest: these are the oldest leases.
	first, err := snap.GetExpiredLeases(ctx, 1)
	require.NoError(t, err)
	require.Len(t, first, 1)
	require.Equal(t, ids[2], first[0].LeaseID)
}
