// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"testing"
	"time"

	"github.com/Azure/dovetail/backend"
	"github.com/stretchr/testify/require"
)

func TestPreparationPreBeginErrorsAreAborted(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	be := &Backend{ctx: ctx}
	for _, limits := range []backend.RevisionPreparationLimits{{}, {StatementTimeout: time.Second, IdleTimeout: time.Second}} {
		tx, err := be.BeginRevisionPreparation(t.Context(), backend.RevisionToken{Epoch: 1, Owner: "test"}, limits)
		require.Nil(t, tx)
		var outcome *backend.RevisionOutcomeError
		require.ErrorAs(t, err, &outcome)
		require.Equal(t, backend.RevisionOutcomeAborted, outcome.Outcome)
	}
}
