// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"io"
	"testing"
	"time"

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

// TestRevisionMetadataAttemptOutcome classifies a metadata attempt whose
// rollback fails on the spent operation deadline. Before COMMIT the attempt
// is aborted and its connection discarded; once Commit ran, its outcome
// stands.
func TestRevisionMetadataAttemptOutcome(t *testing.T) {
	t.Parallel()
	callback := &backend.RevisionOutcomeError{Outcome: backend.RevisionOutcomeUnknown, Err: io.EOF}
	tests := []struct {
		name     string
		cause    error
		finished bool
		outcome  backend.TransactionOutcome
		discards int
	}{
		{"guard deadline", context.DeadlineExceeded, false, backend.RevisionOutcomeAborted, 1},
		{"transport", io.EOF, false, backend.RevisionOutcomeAborted, 1},
		{"callback outcome kept", callback, false, backend.RevisionOutcomeUnknown, 1},
		{"after commit", revisionCommitError(io.EOF), true, backend.RevisionOutcomeUnknown, 0},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), -time.Second)
			defer cancel()
			raw, conn := &commitCleanupTx{}, &commitCleanupConnection{}
			tx := &revisionTx{Tx: raw, conn: conn, finished: tc.finished}
			err := metadataAttemptError(ctx, tc.cause, tx)
			require.ErrorIs(t, err, tc.cause)
			var outcome *backend.RevisionOutcomeError
			require.ErrorAs(t, err, &outcome)
			require.Equal(t, tc.outcome, outcome.Outcome)
			require.Equal(t, tc.discards, conn.discarded, "an unconfirmed rollback discards the connection")
			require.True(t, tx.finished)
		})
	}
	require.NoError(t, metadataAttemptError(t.Context(), nil, &revisionTx{finished: true}))
}

func TestRevisionMetadataBeginAborted(t *testing.T) {
	t.Parallel()
	unknown := &backend.RevisionOutcomeError{Outcome: backend.RevisionOutcomeUnknown, Err: context.DeadlineExceeded}
	var outcome *backend.RevisionOutcomeError
	require.ErrorAs(t, beginAborted(unknown), &outcome)
	require.Equal(t, backend.RevisionOutcomeAborted, outcome.Outcome)
	require.ErrorIs(t, beginAborted(unknown), context.DeadlineExceeded)
	aborted := &backend.RevisionOutcomeError{Outcome: backend.RevisionOutcomeAborted, Err: io.EOF}
	require.Same(t, aborted, beginAborted(aborted))
}
