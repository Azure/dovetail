// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"
)

func TestRevisionCoordinatorQueuedEpochWorkCancelsBeforeCheckout(t *testing.T) {
	t.Parallel()
	c := &RevisionCoordinator{epochGate: make(chan struct{}, 1), claimGate: make(chan struct{}, 1)}
	release, err := revisionControlLane(t.Context(), c.epochGate)
	require.NoError(t, err)
	t.Cleanup(release)
	token := backend.RevisionToken{Epoch: 1, Owner: "owner"}
	for _, tt := range []struct {
		name string
		call func(context.Context) error
	}{
		{"reserve", func(ctx context.Context) error { _, err := c.ReserveRevisions(ctx, token, 1); return err }},
		{"publish", func(ctx context.Context) error { return c.PublishRevisionWatermark(ctx, token, 1) }},
		{"activate", func(ctx context.Context) error {
			_, err := c.ActivateRevisionEpoch(ctx, backend.RevisionClaim{ID: 1, Owner: token.Owner}, 1)
			return err
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
			defer cancel()
			require.ErrorIs(t, tt.call(ctx), context.DeadlineExceeded, "nil pool proves no checkout while queued")
		})
	}
	// The claim lane remains available while epoch operations are queued.
	leave, err := revisionControlLane(t.Context(), c.claimGate)
	require.NoError(t, err)
	leave()
}

func TestRevisionCoordinatorCanceledClaimWorkNeverChecksOut(t *testing.T) {
	t.Parallel()
	c := &RevisionCoordinator{claimGate: make(chan struct{}, 1)}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	claim := backend.RevisionClaim{ID: 1, Owner: "owner"}
	_, err := c.LoadRevisionDiscovery(ctx)
	require.ErrorIs(t, err, context.Canceled)
	_, err = c.ClaimRevisionLeadership(ctx, claim.Owner, "address", time.Second)
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorIs(t, c.CloseRevisionAdmission(ctx, claim), context.Canceled)
	require.ErrorIs(t, c.HeartbeatRevisionLeadership(ctx, claim), context.Canceled)
	require.ErrorIs(t, c.ReleaseRevisionLeadership(ctx, claim), context.Canceled)
	require.ErrorIs(t, c.PublishReady(ctx, claim, backend.RevisionToken{Epoch: 1, Owner: claim.Owner}), context.Canceled)
}

func TestRevisionCoordinatorDiscoveryTransitions(t *testing.T) {
	_, c, pool, _ := newRevisionCoreFixture(t)
	ctx := coreTestContext(t)
	d, err := c.LoadRevisionDiscovery(ctx)
	require.NoError(t, err)
	require.True(t, d.State.Active)
	require.Zero(t, d.State.Token.Epoch)
	claim, r := coreTestActivate(t, c, "first")
	d, err = c.LoadRevisionDiscovery(ctx)
	require.NoError(t, err)
	require.True(t, d.State.Ready)
	require.Equal(t, "address", d.Address)
	require.Equal(t, r.Token, d.State.Token)
	require.NoError(t, c.ReleaseRevisionLeadership(ctx, claim))
	next, err := c.ClaimRevisionLeadership(ctx, "second", "second:1234", time.Minute)
	require.NoError(t, err)
	d, err = c.LoadRevisionDiscovery(ctx)
	require.NoError(t, err)
	require.Equal(t, r.Token, d.State.Token, "closed transition retains the previous durable prefix identity")
	require.Equal(t, next, d.State.Claim)
	require.Equal(t, "second:1234", d.Address)
	require.False(t, d.State.Ready)
	require.False(t, d.State.Open)
	nextRange, err := c.ActivateRevisionEpoch(ctx, next, 10)
	require.NoError(t, err)
	d, err = c.LoadRevisionDiscovery(ctx)
	require.NoError(t, err)
	require.Equal(t, nextRange.Token, d.State.Token)
	require.False(t, d.State.Ready)
	require.True(t, d.State.Open)
	require.NoError(t, c.PublishReady(ctx, next, nextRange.Token))
	// A mismatched leader row must not qualify readiness merely because its
	// ready bit is true. The singleton still exists, so this is not a join miss.
	_, err = pool.Exec(ctx, `UPDATE cluster_leader SET epoch=epoch+1 WHERE id`)
	require.NoError(t, err)
	d, err = c.LoadRevisionDiscovery(ctx)
	require.NoError(t, err)
	require.False(t, d.State.Ready)
	_, err = pool.Exec(ctx, `DELETE FROM revision_watermark WHERE id`)
	require.NoError(t, err)
	_, err = c.LoadRevisionDiscovery(ctx)
	require.ErrorIs(t, err, backend.ErrSchemaIncomplete)
}
