// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"errors"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/backend/postgres"
	"github.com/Azure/dovetail/pkg/logger"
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
	if failure, ok := errors.AsType[*CompletionError](completion); ok {
		failure.ApplicationCause = cause
		code := ""
		if pgErr, ok := errors.AsType[*pgconn.PgError](cause); ok {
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
	if _, ok := errors.AsType[*CompletionError](err); ok {
		return false
	}
	return backend.IsRetriableError(err) || errors.Is(err, backend.ErrRevisionPreparationChanged)
}

func completionFailure(outcome backend.TransactionOutcome, cause error, phase string, started time.Time) *CompletionError {
	err := &CompletionError{ApplicationOutcome: outcome, PublicationCause: cause, Phase: phase}
	logRevisionFailure(cause, "complete_revision", phase, outcome, started)
	return err
}

func logRevisionFailure(cause error, operation, phase string, outcome backend.TransactionOutcome, started time.Time) {
	code := ""
	if pgErr, ok := errors.AsType[*pgconn.PgError](cause); ok {
		code = pgErr.Code
	}
	publicationOutcome := backend.RevisionOutcomeUnknown
	if transaction, ok := errors.AsType[*backend.RevisionOutcomeError](cause); ok {
		publicationOutcome = transaction.Outcome
	}
	attempts := 0
	var deadline time.Time
	firstCode, firstPhase := "", ""
	if retry, ok := errors.AsType[*backend.RevisionRetryError](cause); ok {
		attempts = retry.Attempts
		deadline = retry.Deadline
		firstCode, firstPhase = retry.FirstSQLState, retry.FirstPhase
	}
	stage := ""
	var stageElapsed time.Duration
	if metadata, ok := errors.AsType[*postgres.MetadataStageError](cause); ok {
		stage, stageElapsed = metadata.Stage, metadata.Elapsed
	}
	logger.Warn("revision operation failed", "operation", operation, "phase", phase,
		"stage", stage, "stage_elapsed", stageElapsed, "elapsed", time.Since(started),
		"application_outcome", outcome, "operation_outcome", publicationOutcome, "sqlstate", code,
		"first_sqlstate", firstCode, "first_phase", firstPhase, "attempts", attempts, "retry_deadline", deadline)
}
