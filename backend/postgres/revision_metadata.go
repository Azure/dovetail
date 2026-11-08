// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"errors"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/Azure/dovetail/backend"
)

// RevisionMetadataSQL is for repository-owned parameterized metadata statements,
// not user SQL. It exposes no connection, transaction control, or timeout changes.
// Results must be consumed before the callback returns.
type RevisionMetadataSQL interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
	Query(context.Context, string, ...any) (pgx.Rows, error)
	QueryRow(context.Context, string, ...any) pgx.Row
}

type revisionMetadataSQL struct {
	tx  *revisionTx
	ctx context.Context
}

func metadataStatement(sql string) bool {
	words := strings.Fields(sql)
	if len(words) == 0 || strings.Contains(sql, ";") {
		return false
	}
	switch strings.ToUpper(words[0]) {
	case "SELECT", "INSERT", "UPDATE", "DELETE", "WITH":
		return true
	}
	return false
}

func (m revisionMetadataSQL) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	if !metadataStatement(sql) {
		return pgconn.CommandTag{}, backend.ErrRevisionLimit
	}
	return m.tx.Exec(m.ctx, sql, args...)
}
func (m revisionMetadataSQL) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	if !metadataStatement(sql) {
		return nil, backend.ErrRevisionLimit
	}
	return m.tx.Query(m.ctx, sql, args...)
}
func (m revisionMetadataSQL) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	if !metadataStatement(sql) {
		return revisionMetadataError{backend.ErrRevisionLimit}
	}
	return m.tx.QueryRow(m.ctx, sql, args...)
}

type revisionMetadataError struct{ err error }

func (r revisionMetadataError) Scan(...any) error { return r.err }

func (b *Backend) RunRevisionMetadata(ctx context.Context, token backend.RevisionToken, limits backend.RevisionExecutionLimits, fn func(RevisionMetadataSQL) error) (resultErr error) {
	return backend.RetryRevisionOperation(ctx, token, "metadata", b.revisionManager.LoadRevisionState, func(ctx context.Context) error {
		return b.runRevisionMetadataAttempt(ctx, token, limits, fn)
	})
}

func (b *Backend) runRevisionMetadataAttempt(ctx context.Context, token backend.RevisionToken, limits backend.RevisionExecutionLimits, fn func(RevisionMetadataSQL) error) (resultErr error) {
	txn, err := b.beginFenced(ctx, b.pool, token, limits, revisionCommitSynchronous)
	if err != nil {
		return beginAborted(err)
	}
	defer func() {
		resultErr = metadataAttemptError(ctx, resultErr, txn.fenced)
	}()
	if err := txn.GuardRevision(ctx); err != nil {
		return err
	}
	if err := fn(revisionMetadataSQL{tx: txn.fenced, ctx: ctx}); err != nil {
		return err
	}
	return txn.Commit(ctx)
}

// metadataAttemptError rolls back a metadata attempt and classifies its
// failure. A transaction that is not yet finished never sent COMMIT (Commit
// marks it finished whatever its result), so it is definitively aborted even when
// its rollback fails on the expired operation deadline: rollbackAttempt then
// discards the connection, and PostgreSQL never commits a transaction it
// received no COMMIT for, as commitPreparation and CommitBatch also rely on.
// An exclusive guard that waits out the deadline behind the writers holding
// the shared guard therefore fails only this operation, instead of reporting
// an unknown outcome that retires the term. Once COMMIT may have been sent,
// revisionAttemptError decides as before.
func metadataAttemptError(ctx context.Context, err error, tx *revisionTx) error {
	commitMayHaveBeenSent := tx.finished
	rollbackErr := tx.rollbackAttempt(ctx)
	if err == nil {
		return nil
	}
	if commitMayHaveBeenSent {
		return revisionAttemptError(err, rollbackErr)
	}
	return abortedBeforeCommit(err)
}

// abortedBeforeCommit marks a failure from before COMMIT as aborted. An
// outcome the callback reported itself is kept as it is.
func abortedBeforeCommit(err error) error {
	if _, ok := errors.AsType[*backend.RevisionOutcomeError](err); ok {
		return err
	}
	return &backend.RevisionOutcomeError{Outcome: backend.RevisionOutcomeAborted, Err: err}
}

// beginAborted marks a failed metadata BEGIN as aborted. beginFenced reports
// an unknown outcome when BEGIN or its setup statements fail and the rollback
// cannot be confirmed, for example once the operation deadline was spent
// waiting for a pooled connection; no COMMIT was ever sent, so nothing can
// have committed.
func beginAborted(err error) error {
	if outcome, ok := errors.AsType[*backend.RevisionOutcomeError](err); ok && outcome.Outcome == backend.RevisionOutcomeAborted {
		return err
	}
	return &backend.RevisionOutcomeError{Outcome: backend.RevisionOutcomeAborted, Err: err}
}

// RunRevisionMetadataTxn owns the entire typed metadata transaction, including
// guard and COMMIT. Callbacks must keep attempt results private until success.
func (b *Backend) RunRevisionMetadataTxn(ctx context.Context, token backend.RevisionToken, limits backend.RevisionExecutionLimits, lease bool, fn func(context.Context, backend.Txn) error) error {
	return backend.RetryRevisionOperation(ctx, token, "metadata", b.revisionManager.LoadRevisionState, func(ctx context.Context) (attemptErr error) {
		pool := b.pool
		if lease && b.leasePool != nil {
			pool = b.leasePool
		}
		tx, err := b.beginFenced(ctx, pool, token, limits, revisionCommitSynchronous)
		if err != nil {
			return beginAborted(err)
		}
		defer func() { attemptErr = metadataAttemptError(ctx, attemptErr, tx.fenced) }()
		if err := tx.GuardRevision(ctx); err != nil {
			return err
		}
		if err := fn(ctx, tx); err != nil {
			return err
		}
		return tx.Commit(ctx)
	})
}
