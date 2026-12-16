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

func TestRevisionCleanupDeadline(t *testing.T) {
	t.Parallel()
	b, c, _, _ := newRevisionCoreFixture(t)
	b.revisionManager = c
	_, r := coreTestActivate(t, c, "cleanup-deadline")
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	limits := coreTestLimits()
	limits.SharedGuard = true
	err := b.RunRevisionCleanup(ctx, r.Token, limits, func(tx RevisionMetadataSQL) error {
		_, err := tx.Exec(ctx, `SELECT pg_sleep(10)`)
		return err
	})
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.NoError(t, ctx.Err(), "rollback must still have time on the outer context")
	var stage *MetadataStageError
	require.ErrorAs(t, err, &stage)
	require.Equal(t, "execute", stage.Stage)
	var outcome *backend.RevisionOutcomeError
	require.ErrorAs(t, err, &outcome)
	require.Equal(t, backend.RevisionOutcomeAborted, outcome.Outcome)
}
