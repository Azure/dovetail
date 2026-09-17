// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"io"
	"testing"

	"github.com/Azure/dovetail/backend"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"
)

func TestRevisionAttemptOutcomeAuthority(t *testing.T) {
	t.Parallel()
	unknown := &backend.RevisionOutcomeError{Outcome: backend.RevisionOutcomeUnknown, Err: &pgconn.PgError{Code: "40001"}}
	require.Same(t, unknown, revisionAttemptError(unknown, nil))
	require.False(t, backend.IsRevisionAbortRetryable(revisionAttemptError(unknown, nil)))
	for _, tc := range []struct {
		cause, rollback error
		outcome         backend.TransactionOutcome
	}{
		{io.EOF, nil, backend.RevisionOutcomeAborted},
		{io.EOF, context.DeadlineExceeded, backend.RevisionOutcomeUnknown},
		{&pgconn.PgError{Code: "40001"}, context.DeadlineExceeded, backend.RevisionOutcomeAborted},
	} {
		var outcome *backend.RevisionOutcomeError
		require.ErrorAs(t, revisionAttemptError(tc.cause, tc.rollback), &outcome)
		require.Equal(t, tc.outcome, outcome.Outcome)
	}
}
