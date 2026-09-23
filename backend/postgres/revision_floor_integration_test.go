// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"fmt"
	"math"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"
)

func TestRevisionBootstrapDurableFloor(t *testing.T) {
	for _, source := range []string{"empty", "events revision", "events mod", "events create", "latest revision", "latest mod", "latest create", "watermark", "compaction", "sequence"} {
		t.Run(source, func(t *testing.T) {
			_, c, pool, _ := newRevisionCoreUninitialized(t)
			ctx := coreTestContext(t)
			var sequence, watermark int64
			require.NoError(t, pool.QueryRow(ctx, `SELECT (SELECT last_value FROM revision_seq),(SELECT visible_revision FROM revision_watermark WHERE id)`).Scan(&sequence, &watermark))
			require.Zero(t, sequence)
			require.Zero(t, watermark)
			want := int64(47)
			var sql string
			switch source {
			case "empty":
				want = 1
			case "watermark":
				sql = `UPDATE revision_watermark SET visible_revision=47 WHERE id`
			case "compaction":
				sql = `UPDATE kv_compaction SET compacted_revision=47 WHERE id=1`
			case "sequence":
				sql = `SELECT setval('revision_seq',47)`
			default:
				var rev, mod, create int
				switch source {
				case "events revision", "latest revision":
					rev = 47
				case "events mod", "latest mod":
					mod = 47
				default:
					create = 47
				}
				if source[:6] == "events" {
					sql = fmt.Sprintf(`INSERT INTO kv_events(revision,mod_revision,create_revision,key,event_type) VALUES(%d,%d,%d,'key',0)`, rev, mod, create)
				} else {
					sql = fmt.Sprintf(`INSERT INTO kv_latest(revision,mod_revision,create_revision,key,event_id) VALUES(%d,%d,%d,'key',1)`, rev, mod, create)
				}
			}
			if sql != "" {
				_, err := pool.Exec(ctx, sql)
				require.NoError(t, err)
			}
			state, err := c.BootstrapRevisionFencing(ctx, true)
			require.NoError(t, err)
			require.Equal(t, want, state.Floor)
			require.Equal(t, want, state.VisibleRevision)
			require.Equal(t, want, state.ReservedThrough)
			_, r := coreTestActivate(t, c, "owner")
			require.Equal(t, want+1, r.Start)
		})
	}
}

func TestRevisionActivationDurableFloor(t *testing.T) {
	for _, cap := range []int64{0, 1024, math.MaxInt64 - 2, math.MaxInt64 - 1} {
		t.Run(strconv.FormatInt(cap, 10), func(t *testing.T) {
			_, c, pool, _ := newRevisionCoreFixture(t)
			ctx := coreTestContext(t)
			// Model restored initialized metadata before admitting any writer.
			_, err := pool.Exec(ctx, `UPDATE revision_allocator SET floor=0,reserved_through=$1 WHERE epoch=0`, cap)
			require.NoError(t, err)
			_, err = pool.Exec(ctx, `UPDATE revision_watermark SET visible_revision=0 WHERE id`)
			require.NoError(t, err)
			claim, err := c.ClaimRevisionLeadership(ctx, "owner", "address", time.Minute)
			require.NoError(t, err)
			r, err := c.ActivateRevisionEpoch(ctx, claim, 1)
			if cap == math.MaxInt64-1 {
				require.ErrorIs(t, err, backend.ErrRevisionOverflow)
				return
			}
			require.NoError(t, err)
			floor := max(int64(1), cap)
			require.Equal(t, floor+1, r.Start)
			require.Equal(t, floor+2, r.EndExclusive)
			state, err := c.LoadRevisionState(ctx)
			require.NoError(t, err)
			require.Equal(t, floor, state.Floor)
			require.Equal(t, floor, state.VisibleRevision)
			require.Equal(t, floor+1, state.ReservedThrough)
		})
	}
}

func TestRevisionActivationRetiresPositiveCapWithZeroWatermark(t *testing.T) {
	b, c, pool, _ := newRevisionCoreFixture(t)
	ctx := coreTestContext(t)
	// Restore an active term with a positive reservation but no published writes.
	_, first := coreTestActivate(t, c, "owner")
	_, err := pool.Exec(ctx, `UPDATE revision_allocator SET floor=0,reserved_through=1024 WHERE epoch=$1`, first.Token.Epoch)
	require.NoError(t, err)
	_, err = pool.Exec(ctx, `UPDATE revision_watermark SET visible_revision=0 WHERE id`)
	require.NoError(t, err)
	guarded, err := b.BeginFenced(ctx, first.Token, coreTestLimits())
	require.NoError(t, err)
	defer guarded.Rollback()
	require.NoError(t, guarded.(backend.RevisionGuardTxn).GuardRevision(ctx))
	claim, err := c.ClaimRevisionLeadership(ctx, "owner", "address", time.Minute)
	require.NoError(t, err)
	blockedCtx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	_, err = c.ActivateRevisionEpoch(blockedCtx, claim, 10)
	cancel()
	require.Error(t, err, "epoch activation cannot pass a held old guard")
	state, err := c.LoadRevisionState(ctx)
	require.NoError(t, err)
	require.Equal(t, first.Token, state.Token)
	require.Zero(t, state.VisibleRevision)
	require.Equal(t, int64(1024), state.ReservedThrough)
	require.NoError(t, guarded.Commit(ctx))
	next, err := c.ActivateRevisionEpoch(ctx, claim, 10)
	require.NoError(t, err)
	require.Equal(t, int64(1025), next.Start)
	state, err = c.LoadRevisionState(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(1024), state.Floor)
	require.Equal(t, int64(1024), state.VisibleRevision)
}
