// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"errors"
	"time"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/pkg/logger"
	"github.com/jackc/pgx/v5/pgconn"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// CompletionError separates application durability from publication failure.
// Unwrap retains diagnostics; the marker forbids application-level replay.
type CompletionError struct {
	ApplicationOutcome backend.TransactionOutcome
	ApplicationCause   error
	PublicationCause   error
	Phase              string
}

func attachApplicationCause(completion error, cause error) error {
	var failure *CompletionError
	if errors.As(completion, &failure) {
		failure.ApplicationCause = cause
		var pgErr *pgconn.PgError
		code := ""
		if errors.As(cause, &pgErr) {
			code = pgErr.Code
		}
		logger.Warn("revision application failed before finalization", "phase", failure.Phase, "application_outcome", failure.ApplicationOutcome, "application_sqlstate", code)
	}
	return completion
}

func (e *CompletionError) Error() string              { return "revision " + e.Phase + " failed" }
func (e *CompletionError) Unwrap() error              { return e.PublicationCause }
func (*CompletionError) RevisionFinalizationFailure() {}
func (e *CompletionError) GRPCStatus() *status.Status {
	outcome := "unknown"
	switch e.ApplicationOutcome {
	case backend.RevisionOutcomePending:
		outcome = "pending"
	case backend.RevisionOutcomeCommitted:
		outcome = "committed"
	case backend.RevisionOutcomeAborted:
		outcome = "aborted"
	}
	phase := "finalization"
	switch e.Phase {
	case "publication", "visibility", "application_outcome":
		phase = e.Phase
	}
	return status.New(codes.Unavailable, "revision "+phase+" failed; application_outcome="+outcome)
}

func revisionApplicationRetryable(err error) bool {
	var completion *CompletionError
	if errors.As(err, &completion) {
		return false
	}
	return backend.IsRetriableError(err) || errors.Is(err, backend.ErrRevisionPreparationChanged)
}

func completionFailure(outcome backend.TransactionOutcome, cause error, phase string, started time.Time) *CompletionError {
	err := &CompletionError{ApplicationOutcome: outcome, PublicationCause: cause, Phase: phase}
	logRevisionFailure(cause, phase, outcome, started)
	return err
}

func logRevisionFailure(cause error, phase string, outcome backend.TransactionOutcome, started time.Time) {
	var pgErr *pgconn.PgError
	code := ""
	if errors.As(cause, &pgErr) {
		code = pgErr.Code
	}
	var transaction *backend.RevisionOutcomeError
	publicationOutcome := backend.RevisionOutcomeUnknown
	if errors.As(cause, &transaction) {
		publicationOutcome = transaction.Outcome
	}
	var retry *backend.RevisionRetryError
	attempts := 0
	var deadline time.Time
	firstCode, firstPhase := "", ""
	if errors.As(cause, &retry) {
		attempts = retry.Attempts
		deadline = retry.Deadline
		firstCode, firstPhase = retry.FirstSQLState, retry.FirstPhase
	}
	logger.Warn("revision operation failed", "phase", phase, "application_outcome", outcome, "operation_outcome", publicationOutcome, "sqlstate", code, "first_sqlstate", firstCode, "first_phase", firstPhase, "elapsed", time.Since(started), "attempts", attempts, "retry_deadline", deadline)
}
