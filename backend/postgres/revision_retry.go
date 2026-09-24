// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/Azure/dovetail/backend"
)

// Before COMMIT, a successful rollback or explicit transaction-abort SQLSTATE
// proves abort. A COMMIT outcome wrapper always wins over nested SQLSTATEs.
func revisionAttemptError(err error, rollbackErr error) error {
	if err == nil {
		return nil
	}
	if _, ok := errors.AsType[*backend.RevisionOutcomeError](err); ok {
		return err
	}
	state := backend.RevisionOutcomeUnknown
	pgErr, ok := errors.AsType[*pgconn.PgError](err)
	if rollbackErr == nil || (ok && (pgErr.Code == "40001" || pgErr.Code == "40P01")) {
		state = backend.RevisionOutcomeAborted
	}
	return &backend.RevisionOutcomeError{Outcome: state, Err: err}
}

// Use only the remaining operation budget. On expiry pgx closes the connection
// instead of retaining an idle transaction. Cleanup is not a new retry budget.
func rollbackRevisionAttempt(ctx context.Context, tx pgx.Tx) error {
	err := tx.Rollback(ctx)
	if errors.Is(err, pgx.ErrTxClosed) {
		return nil
	}
	return err
}

func (t *revisionTx) rollbackAttempt(ctx context.Context) error {
	if t.finished {
		return nil
	}
	err := rollbackRevisionAttempt(ctx, t.Tx)
	t.finished = true
	t.outcome = backend.RevisionOutcomeAborted
	if err != nil {
		t.outcome = backend.RevisionOutcomeUnknown
		// Remove a broken/expired session from pool accounting synchronously.
		// Close with the same budget; pgx closes the socket on cancellation.
		t.conn.discard(ctx)
		return err
	}
	t.conn.Release()
	return err
}
