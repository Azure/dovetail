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
const rangeTimeoutSQL = rangeTimeoutSelect + rangeTimeoutFrom

const (
	rangeTimeoutSelect = `SELECT a, set_config('statement_timeout', (CASE
	WHEN $1::bigint = 0 THEN a WHEN a = 0 THEN $1::bigint ELSE least(a, $1::bigint)
	END)::text || 'ms', true), set_config('jit', 'off', true)`
	rangeTimeoutFrom = `
FROM (SELECT coalesce($2::bigint,
	(extract(epoch FROM current_setting('statement_timeout')::interval) * 1000)::bigint) AS a) s`
)

// rangeStatementSQL is rangeTimeoutSQL for a Range statement sent without
// BEGIN (see sendRangeStatement); $2 is then always NULL. It also makes the
// statement's implicit transaction read only, as BEGIN READ ONLY did: unlike
// leaving read-only mode, entering it is allowed after the transaction's first
// snapshot.
const rangeStatementSQL = rangeTimeoutSelect + `, set_config('transaction_read_only', 'on', true)` + rangeTimeoutFrom

// rangeBatchSender is the transaction or bare connection a Range batch runs on.
type rangeBatchSender interface {
	SendBatch(ctx context.Context, b *pgx.Batch) pgx.BatchResults
}

// sendRangeBatch pipelines the timeout statement and the serving SQL in one
// round trip and returns the administrative ceiling the timeout statement
// used. PostgreSQL (13+) disarms the statement timer after each
// extended-protocol Execute and re-arms it with the current setting for the
// next statement, so the serving SQL runs under the timeout installed just
// before it. statement selects rangeStatementSQL instead of rangeTimeoutSQL.
// The caller owns the returned results and must Close them.
func sendRangeBatch(ctx context.Context, sender rangeBatchSender, statement bool, admin *int64, sql string, args []any) (pgx.BatchResults, int64, error) {
	if err := ctx.Err(); err != nil {
		return nil, 0, fmt.Errorf("range context ended: %w", err)
	}
	var budget int64
	if deadline, ok := ctx.Deadline(); ok {
		var err error
		if budget, err = rangeTimeoutMilliseconds(time.Until(deadline), 0); err != nil {
			return nil, 0, err
		}
	}
	settingsSQL, columns := rangeTimeoutSQL, 3
	if statement {
		settingsSQL, columns = rangeStatementSQL, 4
	}
	batch := &pgx.Batch{}
	batch.Queue(settingsSQL, budget, admin)
	batch.Queue(sql, args...)
	results := sender.SendBatch(ctx, batch)
	var loaded int64
	dest := [4]any{&loaded}
	if err := results.QueryRow().Scan(dest[:columns]...); err != nil {
		_ = results.Close()
		return nil, 0, fmt.Errorf("failed to set Range statement timeout: %w", err)
	}
	return results, loaded, nil
}

// queryRangeBatch returns the serving rows of a Range batch; closing them
// closes the batch.
func queryRangeBatch(results pgx.BatchResults) (pgx.Rows, error) {
	rows, err := results.Query()
	if err != nil {
		_ = results.Close()
		return nil, fmt.Errorf("failed to query Range statement: %w", err)
	}
	return &batchRows{Rows: rows, results: results}, nil
}

// rangeTimeoutTx keeps the original administrative ceiling, not the timeout set
// for an earlier statement. The embedded transaction retains its isolation level.
type rangeTimeoutTx struct {
	pgx.Tx
	adminTimeout int64
	adminLoaded  bool
}

// sendRange pipelines the timeout statement and serving SQL in one round
// trip inside the transaction; see sendRangeBatch.
func (tx *rangeTimeoutTx) sendRange(ctx context.Context, sql string, args []any) (pgx.BatchResults, error) {
	var admin *int64
	if tx.adminLoaded {
		admin = &tx.adminTimeout
	}
	results, loaded, err := sendRangeBatch(ctx, tx.Tx, false, admin, sql, args)
	if err != nil {
		return nil, err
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
	return queryRangeBatch(results)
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
// idle again (or, in a snapshot, ready for its next statement) before it is
// released.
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

// rangeStatement owns exactly one original direct SQL statement and the read
// connection it runs on. In particular, a page and its count never share a
// transaction or retain a pool connection.
type rangeStatement struct {
	cancel  context.CancelFunc
	release func()
	once    sync.Once
}

// close needs no ROLLBACK: the statement's implicit transaction ended at its
// batch's Sync. A connection whose batch did not complete (an unread or
// cancelled pipeline) is closed, busy or not idle, and pgxpool's Release
// destroys such a connection instead of pooling it, so no transaction-local
// setting can reach the next user.
func (s *rangeStatement) close() {
	s.once.Do(func() {
		s.cancel()
		s.release()
	})
}

// beginRangeStatement acquires a read connection for one Range statement.
func (b *Backend) beginRangeStatement(ctx context.Context) (*pgx.Conn, context.Context, *rangeStatement, error) {
	conn, err := b.readShard().Acquire(ctx)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("failed to acquire Range connection: %w", err)
	}
	ctx, cancel := context.WithCancel(ctx)
	return conn.Conn(), ctx, &rangeStatement{cancel: cancel, release: conn.Release}, nil
}

// sendRangeStatement sends the Range settings and the serving SQL as one batch
// on a connection outside any transaction: one round trip where BEGIN, the
// batch and ROLLBACK took three. pgx ends the batch's Bind/Execute messages
// with a single Sync (statements new to the connection are prepared first,
// under their own Sync, before anything executes), and PostgreSQL runs every
// Execute up to a Sync in one implicit transaction, which it commits, or after
// an error rolls back, at that Sync. The set_config(..., true) settings are
// local to that transaction and end with it, as they ended at ROLLBACK, so the
// connection goes back to the pool with its session settings. Unlike BEGIN
// ISOLATION LEVEL READ COMMITTED, the implicit transaction takes the session's
// default_transaction_isolation, which Dovetail does not change.
func sendRangeStatement(ctx context.Context, conn *pgx.Conn, sql string, args []any) (pgx.BatchResults, error) {
	results, _, err := sendRangeBatch(ctx, conn, true, nil, sql, args)
	return results, err
}

func (b *Backend) queryRange(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	if !b.rangeStatementTimeouts || !backend.IsRangeRequest(ctx) {
		return b.readShard().Query(ctx, sql, args...)
	}
	conn, ctx, statement, err := b.beginRangeStatement(ctx)
	if err != nil {
		return nil, err
	}
	results, err := sendRangeStatement(ctx, conn, sql, args)
	if err != nil {
		statement.close()
		return nil, err
	}
	rows, err := queryRangeBatch(results)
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
	conn, ctx, statement, err := b.beginRangeStatement(ctx)
	if err != nil {
		return rangeErrorRow{err: err}
	}
	results, err := sendRangeStatement(ctx, conn, sql, args)
	if err != nil {
		statement.close()
		return rangeErrorRow{err: err}
	}
	return &rangeRow{Row: batchRow{results: results}, statement: statement}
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
