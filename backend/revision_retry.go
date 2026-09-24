// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package backend

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

const RevisionOperationTimeout = 5 * time.Second

// RevisionRetryError carries bounded-operation diagnostics without changing
// the authoritative transaction outcome retained in its cause.
type RevisionRetryError struct {
	Phase         string
	Attempts      int
	Elapsed       time.Duration
	Deadline      time.Time
	Err           error
	FirstSQLState string
	FirstPhase    string
}

func (e *RevisionRetryError) Error() string { return e.Phase + ": " + e.Err.Error() }
func (e *RevisionRetryError) Unwrap() error { return e.Err }

func IsRevisionAbortRetryable(err error) bool {
	outcome, ok := errors.AsType[*RevisionOutcomeError](err)
	return ok && outcome.Outcome == RevisionOutcomeAborted && IsRetriableError(err)
}

// RetryRevisionOperation never rebinds a token. The caller must release every
// attempt's transaction/connection before returning from attempt. A caller-owned
// epoch lane may remain held: load uses only the independent claim lane.
func RetryRevisionOperation(ctx context.Context, token RevisionToken, phase string, load func(context.Context) (RevisionState, error), attempt func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(ctx, RevisionOperationTimeout)
	defer cancel()
	started := time.Now()
	deadline, _ := ctx.Deadline()
	var err error
	attempts := 0
	firstCode := ""
	for attempts < 10 {
		if contextErr := ctx.Err(); contextErr != nil {
			if err == nil {
				err = contextErr
			}
			break
		}
		if attempts > 0 {
			var state RevisionState
			state, err = load(ctx)
			if err != nil {
				break
			}
			if !state.Active || !state.Open || !state.Ready || state.Token != token {
				err = ErrRevisionAdmissionClosed
				break
			}
		}
		attempts++
		err = attempt(ctx)
		if firstCode == "" {
			if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok {
				firstCode = pgErr.Code
			}
		}
		if err == nil {
			return nil
		}
		if !IsRevisionAbortRetryable(err) || attempts == 10 {
			break
		}
		timer := time.NewTimer(10 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return &RevisionRetryError{Phase: phase, Attempts: attempts, Elapsed: time.Since(started), Deadline: deadline, Err: err, FirstSQLState: firstCode, FirstPhase: phase}
		case <-timer.C:
		}
	}
	return &RevisionRetryError{Phase: phase, Attempts: attempts, Elapsed: time.Since(started), Deadline: deadline, Err: err, FirstSQLState: firstCode, FirstPhase: phase}
}
