// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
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
		return revisionAttemptError(err, err)
	}
	defer func() {
		resultErr = revisionAttemptError(resultErr, txn.fenced.rollbackAttempt(ctx))
	}()
	if err := txn.GuardRevision(ctx); err != nil {
		return err
	}
	if err := fn(revisionMetadataSQL{tx: txn.fenced, ctx: ctx}); err != nil {
		return err
	}
	return txn.Commit(ctx)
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
			return revisionAttemptError(err, err)
		}
		defer func() { attemptErr = revisionAttemptError(attemptErr, tx.fenced.rollbackAttempt(ctx)) }()
		if err := tx.GuardRevision(ctx); err != nil {
			return err
		}
		if err := fn(ctx, tx); err != nil {
			return err
		}
		return tx.Commit(ctx)
	})
}
