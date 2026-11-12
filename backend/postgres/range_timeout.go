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
		return 0, fmt.Errorf("range deadline expired: %w", context.DeadlineExceeded)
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

// rangeTimeoutSQL installs the transaction-local Range settings in one
// statement: the statement timeout and jit = off. Range statements are short
// OLTP reads, but a wide range can push a custom plan's estimated cost past
// the JIT thresholds (the planner charges a CASE-guarded history lookup to
// every row), and compiling then costs hundreds of milliseconds on a query
// that runs in a few. $1 is the deadline-derived budget in milliseconds (0 when there
// is no deadline) and $2 the administrative ceiling, or NULL on the first
// statement of a transaction, when it is still the session's current value.
// current_setting renders statement_timeout as an integer with a unit suffix
// (ms, s, min, h, d) or "0", all of which interval input accepts; unlike
// pg_settings, it does not materialize every GUC on each call.
const rangeTimeoutSQL = `SELECT a, set_config('statement_timeout', (CASE
	WHEN $1::bigint = 0 THEN a WHEN a = 0 THEN $1::bigint ELSE least(a, $1::bigint)
	END)::text || 'ms', true), set_config('jit', 'off', true)
FROM (SELECT coalesce($2::bigint,
	(extract(epoch FROM current_setting('statement_timeout')::interval) * 1000)::bigint) AS a) s`

// rangeTimeoutTx keeps the original administrative ceiling, not the timeout set
// for an earlier statement. The embedded transaction retains its isolation level.
type rangeTimeoutTx struct {
	pgx.Tx
	adminTimeout int64
	adminLoaded  bool
}

// sendRange pipelines the timeout statement and the serving SQL in one round
// trip. PostgreSQL (13+) disarms the statement timer after each extended-protocol
// Execute and re-arms it with the current setting for the next statement, so
// the serving SQL runs under the timeout installed just before it. The caller
// owns the returned results and must Close them.
func (tx *rangeTimeoutTx) sendRange(ctx context.Context, sql string, args []any) (pgx.BatchResults, error) {
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("range context ended: %w", err)
	}
	var budget int64
	if deadline, ok := ctx.Deadline(); ok {
		var err error
		if budget, err = rangeTimeoutMilliseconds(time.Until(deadline), 0); err != nil {
			return nil, err
		}
	}
	var admin *int64
	if tx.adminLoaded {
		admin = &tx.adminTimeout
	}
	batch := &pgx.Batch{}
	batch.Queue(rangeTimeoutSQL, budget, admin)
	batch.Queue(sql, args...)
	results := tx.SendBatch(ctx, batch)
	var loaded int64
	if err := results.QueryRow().Scan(&loaded, nil, nil); err != nil {
		_ = results.Close()
		return nil, fmt.Errorf("failed to set Range statement timeout: %w", err)
	}
	tx.adminTimeout, tx.adminLoaded = loaded, true
	return results, nil
}

func (tx *rangeTimeoutTx) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	if !backend.IsRangeRequest(ctx) {
		return tx.Tx.Query(ctx, sql, args...)
	}
	results, err := tx.sendRange(ctx, sql, args)
	if err != nil {
		return nil, err
	}
	rows, err := results.Query()
	if err != nil {
		_ = results.Close()
		return nil, fmt.Errorf("failed to query Range statement: %w", err)
	}
	return &batchRows{Rows: rows, results: results}, nil
}

func (tx *rangeTimeoutTx) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	if !backend.IsRangeRequest(ctx) {
		return tx.Tx.QueryRow(ctx, sql, args...)
	}
	return &rangeRow{Row: tx.queryRow(ctx, sql, args)}
}

func (tx *rangeTimeoutTx) queryRow(ctx context.Context, sql string, args []any) pgx.Row {
	results, err := tx.sendRange(ctx, sql, args)
	if err != nil {
		return rangeErrorRow{err: err}
	}
	return batchRow{results: results}
}

// batchRows closes the pipeline after its serving rows, so the connection is
// idle again before the statement's transaction is rolled back.
type batchRows struct {
	pgx.Rows
	results  pgx.BatchResults
	closed   bool
	closeErr error
}

func (r *batchRows) Close() {
	if r.closed {
		return
	}
	r.closed = true
	r.Rows.Close()
	r.closeErr = r.results.Close()
}

// Next completes the pipeline at EOF, while the statement context is still
// live: rangeRows cancels that context before Close to avoid draining unread
// rows, which would otherwise discard a healthy connection.
func (r *batchRows) Next() bool {
	if r.closed {
		return false
	}
	if r.Rows.Next() {
		return true
	}
	r.Close()
	return false
}

func (r *batchRows) Err() error {
	if err := r.Rows.Err(); err != nil {
		return err
	}
	return r.closeErr
}

type batchRow struct{ results pgx.BatchResults }

func (r batchRow) Scan(dest ...any) error {
	err := r.results.QueryRow().Scan(dest...)
	if closeErr := r.results.Close(); err == nil {
		err = closeErr
	}
	return err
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
	conn, err := b.readShard().Acquire(ctx)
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
		return b.readShard().Query(ctx, sql, args...)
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
		return b.readShard().QueryRow(ctx, sql, args...)
	}
	tx, ctx, statement, err := b.beginRangeStatement(ctx)
	if err != nil {
		return rangeErrorRow{err: err}
	}
	row := tx.queryRow(ctx, sql, args)
	if errRow, ok := row.(rangeErrorRow); ok {
		statement.close()
		return errRow
	}
	return &rangeRow{Row: row, statement: statement}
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
		r.err = fmt.Errorf("range row iteration failed: %w", err)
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
		return fmt.Errorf("range row iteration failed: %w", err)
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
