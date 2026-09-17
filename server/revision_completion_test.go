// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/Azure/dovetail/backend"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestPublicationAbortRetirementReason(t *testing.T) {
	t.Parallel()
	s, m, token, events := newFencedTestSequencer(t, 10)
	r, err := s.Allocate(t.Context(), token, 1)
	require.NoError(t, err)
	m.publishHook = func(context.Context, int64) error {
		return &backend.RevisionOutcomeError{Outcome: backend.RevisionOutcomeAborted, Err: &pgconn.PgError{Code: "40001"}}
	}
	require.Error(t, s.MarkComplete(t.Context(), token, []int64{r.Start}))
	select {
	case event := <-events:
		require.Equal(t, FencedRevisionOperationFailure, event.Reason)
	case <-time.After(time.Second):
		t.Fatal("no retirement notification")
	}
}

type failingCompletionClient struct {
	FencedRevisionClient
	cause              error
	calls, retirements int
}

func (c *failingCompletionClient) Complete(context.Context, []int64) error { c.calls++; return c.cause }
func (c *failingCompletionClient) Retire(context.Context) error            { c.retirements++; return nil }

func TestCompletionFailureNeverReplaysApplication(t *testing.T) {
	t.Parallel()
	for _, outcome := range []backend.TransactionOutcome{backend.RevisionOutcomeCommitted, backend.RevisionOutcomeAborted} {
		client := &failingCompletionClient{cause: &backend.RevisionOutcomeError{Outcome: backend.RevisionOutcomeAborted, Err: &pgconn.PgError{Code: "40001", Message: "secret SQL"}}}
		txn := &Transaction{prepared: runtimeOutcomePreparation{outcome: outcome}}
		err := completeRevisionAttempt(RevisionRuntimeHandle{Client: client}, txn, []int64{42})
		var completion *CompletionError
		require.ErrorAs(t, err, &completion)
		require.Equal(t, outcome, completion.ApplicationOutcome)
		require.ErrorIs(t, err, client.cause)
		require.False(t, backend.IsRetriableError(err))
		require.False(t, revisionApplicationRetryable(err))
		require.Equal(t, codes.Unavailable, status.Code(err))
		require.Contains(t, status.Convert(err).Message(), "publication")
		if outcome == backend.RevisionOutcomeCommitted {
			require.Contains(t, status.Convert(err).Message(), "application_outcome=committed")
		} else {
			require.Contains(t, status.Convert(err).Message(), "application_outcome=aborted")
		}
		require.NotContains(t, status.Convert(err).Message(), "secret")
		require.Equal(t, 1, client.calls)
	}
	err := &CompletionError{PublicationCause: errors.Join(backend.ErrRevisionPreparationChanged, &pgconn.PgError{Code: "40001"})}
	require.False(t, revisionApplicationRetryable(err))
}

func TestCompletionStatusSanitizesUnknownPhaseAndOutcome(t *testing.T) {
	t.Parallel()
	err := &CompletionError{Phase: "secret SQL", ApplicationOutcome: backend.TransactionOutcome(255), PublicationCause: errors.New("secret SQL")}
	require.Equal(t, "revision finalization failed; application_outcome=unknown", status.Convert(err).Message())
}

func TestCompletionRetainsApplicationCauseWithoutUnwrappingIt(t *testing.T) {
	t.Parallel()
	application := &pgconn.PgError{Code: "40001"}
	publication := errors.New("publication failed")
	failure := &CompletionError{ApplicationOutcome: backend.RevisionOutcomeAborted, PublicationCause: publication, Phase: "publication"}
	err := attachApplicationCause(failure, application)
	require.Same(t, application, failure.ApplicationCause)
	require.ErrorIs(t, err, publication)
	require.NotErrorIs(t, err, application)
	require.False(t, revisionApplicationRetryable(err))
}
