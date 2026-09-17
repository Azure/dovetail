// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"io"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"
)

type commitCleanupTx struct {
	pgx.Tx
	rollbackCtx context.Context
	rollbacks   int
}

func (t *commitCleanupTx) Rollback(ctx context.Context) error {
	t.rollbacks++
	t.rollbackCtx = ctx
	<-ctx.Done()
	return ctx.Err()
}

type commitCleanupConnection struct {
	released, discarded int
	discardCtx          context.Context
}

func (c *commitCleanupConnection) Release()                    { c.released++ }
func (c *commitCleanupConnection) discard(ctx context.Context) { c.discarded++; c.discardCtx = ctx }

func TestRevisionCommitFailureUsesRemainingCleanupBudget(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		duration time.Duration
		failure  error
	}{
		{"expired poisoned", -time.Second, io.ErrUnexpectedEOF},
		{"short poisoned", 10 * time.Millisecond, io.ErrUnexpectedEOF},
		{"short statement budget", 10 * time.Millisecond, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), tc.duration)
			defer cancel()
			raw, conn := &commitCleanupTx{}, &commitCleanupConnection{}
			tx := &revisionTx{Tx: raw, conn: conn, failure: tc.failure, used: 1, limits: backend.RevisionExecutionLimits{MaxStatements: 1}}
			err := tx.Commit(ctx)
			cause := tc.failure
			if cause == nil {
				cause = backend.ErrRevisionLimit
			}
			require.ErrorIs(t, err, cause)
			var outcome *backend.RevisionOutcomeError
			require.ErrorAs(t, err, &outcome)
			require.Equal(t, backend.RevisionOutcomeUnknown, outcome.Outcome)
			require.Equal(t, outcome.Outcome, tx.outcome)
			require.Same(t, ctx, raw.rollbackCtx, "must not manufacture a fresh cleanup context")
			deadline, ok := raw.rollbackCtx.Deadline()
			require.True(t, ok)
			originalDeadline, _ := ctx.Deadline()
			require.Equal(t, originalDeadline, deadline)
			require.Same(t, ctx, conn.discardCtx)
			require.Equal(t, 1, raw.rollbacks)
			require.Equal(t, 1, conn.discarded)
			require.Zero(t, conn.released)
			require.True(t, tx.finished)
			require.NoError(t, tx.Rollback(context.Background()), "finished cleanup cannot retry")
			require.Equal(t, 1, raw.rollbacks)
		})
	}
}
