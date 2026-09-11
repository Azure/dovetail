// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/Azure/dovetail/backend"
)

// rangeTimeoutMilliseconds rounds up so a positive sub-millisecond budget never
// disables statement_timeout. PostgreSQL accepts at most MaxInt32 milliseconds.
func rangeTimeoutMilliseconds(remaining time.Duration, admin int64) (int64, error) {
	if remaining <= 0 {
		return 0, fmt.Errorf("Range deadline expired: %w", context.DeadlineExceeded)
	}
	ms := int64(remaining / time.Millisecond)
	if remaining%time.Millisecond != 0 {
		ms++
	}
	ms = min(ms, int64(math.MaxInt32))
	if admin > 0 {
		ms = min(ms, admin)
	}
	return ms, nil
}

// rangeTimeoutTx keeps the original administrative ceiling, not the timeout set
// for an earlier statement. The embedded transaction retains its isolation level.
type rangeTimeoutTx struct {
	pgx.Tx
	adminTimeout int64
	adminLoaded  bool
}

func (tx *rangeTimeoutTx) setRangeTimeout(ctx context.Context) error {
	if !backend.IsRangeRequest(ctx) {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("Range context ended: %w", err)
	}
	if !tx.adminLoaded {
		// pg_settings.setting is numeric milliseconds, unlike SHOW's unit strings.
		if err := tx.Tx.QueryRow(ctx, "SELECT setting::bigint FROM pg_settings WHERE name = 'statement_timeout'").Scan(&tx.adminTimeout); err != nil {
			return fmt.Errorf("failed to read Range administrative statement timeout: %w", err)
		}
		tx.adminLoaded = true
	}
	timeout := tx.adminTimeout
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("Range context ended after reading statement timeout: %w", err)
	}
	if deadline, ok := ctx.Deadline(); ok {
		// Recompute after the settings query has consumed part of the budget.
		var err error
		timeout, err = rangeTimeoutMilliseconds(time.Until(deadline), tx.adminTimeout)
		if err != nil {
			return err
		}
	}
	// SET must complete separately, before PostgreSQL starts the serving SQL.
	if _, err := tx.Tx.Exec(ctx, fmt.Sprintf("SET LOCAL statement_timeout = '%dms'", timeout)); err != nil {
		return fmt.Errorf("failed to set Range statement timeout: %w", err)
	}
	return nil
}

func (tx *rangeTimeoutTx) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	if !backend.IsRangeRequest(ctx) {
		return tx.Tx.Query(ctx, sql, args...)
	}
	if err := tx.setRangeTimeout(ctx); err != nil {
		return nil, err
	}
	rows, err := tx.Tx.Query(ctx, sql, args...)
	if err != nil {
		return nil, fmt.Errorf("failed to query Range statement: %w", err)
	}
	return rows, nil
}

func (tx *rangeTimeoutTx) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	if !backend.IsRangeRequest(ctx) {
		return tx.Tx.QueryRow(ctx, sql, args...)
	}
	if err := tx.setRangeTimeout(ctx); err != nil {
		return rangeErrorRow{err: err}
	}
	return &rangeRow{Row: tx.Tx.QueryRow(ctx, sql, args...)}
}

type rangeErrorRow struct{ err error }

func (r rangeErrorRow) Scan(...any) error { return r.err }

// rangeStatement owns exactly one original direct SQL statement. In particular,
// a page and its count never share a transaction or retain a pool connection.
type rangeStatement struct {
	tx      pgx.Tx
	cancel  context.CancelFunc
	release func()
	once    sync.Once
}

func (s *rangeStatement) close() {
	s.once.Do(func() {
		s.cancel()
		rollbackWithTimeout(s.tx)
		s.release()
	})
}

func (b *Backend) beginRangeStatement(ctx context.Context) (*rangeTimeoutTx, context.Context, *rangeStatement, error) {
	conn, err := b.readPool.Acquire(ctx)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("failed to acquire Range connection: %w", err)
	}
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted, AccessMode: pgx.ReadOnly})
	if err != nil {
		conn.Release()
		return nil, nil, nil, fmt.Errorf("failed to begin Range statement transaction: %w", err)
	}
	ctx, cancel := context.WithCancel(ctx)
	statement := &rangeStatement{tx: tx, cancel: cancel, release: conn.Release}
	return &rangeTimeoutTx{Tx: tx}, ctx, statement, nil
}

func (b *Backend) queryRange(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	if !b.rangeStatementTimeouts || !backend.IsRangeRequest(ctx) {
		return b.readPool.Query(ctx, sql, args...)
	}
	tx, ctx, statement, err := b.beginRangeStatement(ctx)
	if err != nil {
		return nil, err
	}
	rows, err := tx.Query(ctx, sql, args...)
	if err != nil {
		statement.close()
		return nil, err
	}
	return &rangeRows{Rows: rows, statement: statement}, nil
}

func (b *Backend) queryRangeRow(ctx context.Context, sql string, args ...any) pgx.Row {
	if !b.rangeStatementTimeouts || !backend.IsRangeRequest(ctx) {
		return b.readPool.QueryRow(ctx, sql, args...)
	}
	tx, ctx, statement, err := b.beginRangeStatement(ctx)
	if err != nil {
		return rangeErrorRow{err: err}
	}
	if err := tx.setRangeTimeout(ctx); err != nil {
		statement.close()
		return rangeErrorRow{err: err}
	}
	return &rangeRow{Row: tx.Tx.QueryRow(ctx, sql, args...), statement: statement}
}

type rangeRows struct {
	pgx.Rows
	statement *rangeStatement
	closed    bool
	err       error
}

func (r *rangeRows) Close() {
	if r.closed {
		return
	}
	r.closed = true
	// Cancel before draining unconsumed rows so Close is not held up by SQL.
	r.statement.cancel()
	r.Rows.Close()
	if err := r.Rows.Err(); r.err == nil && err != nil {
		r.err = fmt.Errorf("Range row iteration failed: %w", err)
	}
	r.statement.close()
}

func (r *rangeRows) Next() bool {
	if r.closed {
		return false
	}
	if r.Rows.Next() {
		return true
	}
	r.Close()
	return false
}

func (r *rangeRows) Scan(dest ...any) error {
	if err := r.Rows.Scan(dest...); err != nil {
		r.err = fmt.Errorf("failed to scan Range row: %w", err)
		r.Close()
		return r.err
	}
	return nil
}

func (r *rangeRows) Err() error {
	if r.err != nil {
		return r.err
	}
	if err := r.Rows.Err(); err != nil {
		return fmt.Errorf("Range row iteration failed: %w", err)
	}
	return nil
}

type rangeRow struct {
	pgx.Row
	statement *rangeStatement // nil for snapshot rows; Snapshot.Close owns the tx.
}

func (r *rangeRow) Scan(dest ...any) error {
	if r.statement != nil {
		defer r.statement.close()
	}
	if err := r.Row.Scan(dest...); err != nil {
		return fmt.Errorf("failed to scan Range row: %w", err)
	}
	return nil
}
