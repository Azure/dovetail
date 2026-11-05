// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"
)

func TestRangeTimeoutMilliseconds(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name      string
		remaining time.Duration
		admin     int64
		want      int64
		expired   bool
	}{
		{name: "negative", remaining: -time.Nanosecond, expired: true},
		{name: "expired", expired: true},
		{name: "sub millisecond", remaining: time.Nanosecond, want: 1},
		{name: "exact millisecond", remaining: time.Millisecond, want: 1},
		{name: "round up", remaining: time.Millisecond + time.Nanosecond, want: 2},
		{name: "admin disabled", remaining: time.Second, want: 1000},
		{name: "admin shorter", remaining: time.Second, admin: 10, want: 10},
		{name: "deadline shorter", remaining: time.Millisecond, admin: 10, want: 1},
		{name: "maximum", remaining: time.Duration(math.MaxInt64), want: math.MaxInt32},
		{name: "maximum with admin", remaining: time.Duration(math.MaxInt64), admin: 500, want: 500},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := rangeTimeoutMilliseconds(tt.remaining, tt.admin)
			if tt.expired {
				require.ErrorIs(t, err, context.DeadlineExceeded)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

type rangeTestRow func(...any) error

func (r rangeTestRow) Scan(dest ...any) error { return r(dest...) }

// rangeTestTx models PostgreSQL's handling of the pipelined Range batch: the
// timeout statement reads the session ceiling only when the caller has none,
// and an error aborts the rest of the pipeline before the serving SQL runs.
type rangeTestTx struct {
	pgx.Tx
	admin         int64
	settingsReads int
	setErr        error
	queryErr      error
	scanErr       error
	commands      []string // serving SQL that PostgreSQL executed
	timeouts      []int64  // effective transaction-local timeouts
	rollback      func(context.Context) error
}

func (tx *rangeTestTx) QueryRow(_ context.Context, sql string, _ ...any) pgx.Row {
	tx.commands = append(tx.commands, sql)
	return rangeTestRow(func(...any) error { return tx.scanErr })
}

func (tx *rangeTestTx) SendBatch(_ context.Context, b *pgx.Batch) pgx.BatchResults {
	results := &rangeTestBatchResults{}
	timeout, serving := b.QueuedQueries[0], b.QueuedQueries[1]
	budget := timeout.Arguments[0].(int64)
	admin := tx.admin
	if known := timeout.Arguments[1].(*int64); known != nil {
		admin = *known
	} else {
		tx.settingsReads++
	}
	if tx.setErr != nil {
		results.items = []rangeTestBatchItem{{err: tx.setErr}, {err: tx.setErr}}
		return results
	}
	effective := admin
	if budget > 0 {
		effective = budget
		if admin > 0 {
			effective = min(admin, budget)
		}
	}
	tx.timeouts = append(tx.timeouts, effective)
	tx.commands = append(tx.commands, serving.SQL)
	results.items = []rangeTestBatchItem{
		{row: func(dest ...any) error { *dest[0].(*int64) = admin; return nil }},
		{err: tx.queryErr, row: func(...any) error { return tx.scanErr }},
	}
	return results
}

type rangeTestBatchItem struct {
	err error
	row func(...any) error
}

type rangeTestBatchResults struct {
	items  []rangeTestBatchItem
	next   int
	closes int
}

func (r *rangeTestBatchResults) item() rangeTestBatchItem {
	item := r.items[r.next]
	r.next++
	return item
}

func (r *rangeTestBatchResults) Exec() (pgconn.CommandTag, error) {
	return pgconn.CommandTag{}, r.item().err
}

func (r *rangeTestBatchResults) Query() (pgx.Rows, error) {
	item := r.item()
	return &rangeTestRows{}, item.err
}

func (r *rangeTestBatchResults) QueryRow() pgx.Row {
	item := r.item()
	if item.err != nil {
		return rangeTestRow(func(...any) error { return item.err })
	}
	return rangeTestRow(item.row)
}

func (r *rangeTestBatchResults) Close() error { r.closes++; return nil }

func (tx *rangeTestTx) Query(_ context.Context, sql string, _ ...any) (pgx.Rows, error) {
	tx.commands = append(tx.commands, sql)
	return &rangeTestRows{}, tx.queryErr
}

func (tx *rangeTestTx) Rollback(ctx context.Context) error { return tx.rollback(ctx) }

// A controlled deadline avoids sleeps and never cancels on its own.
type rangeTestContext struct {
	context.Context
	deadline time.Time
}

func (ctx *rangeTestContext) Deadline() (time.Time, bool) { return ctx.deadline, true }

func TestRangeTimeoutTxRefresh(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name       string
		admin      int64
		wantSecond int64
	}{
		{name: "disabled admin remains disabled", wantSecond: 60000},
		{name: "original admin ceiling preserved", admin: 30000, wantSecond: 30000},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx := &rangeTestContext{Context: backend.WithRangeRequest(context.Background()), deadline: time.Now().Add(10 * time.Second)}
			underlying := &rangeTestTx{admin: tt.admin}
			tx := &rangeTimeoutTx{Tx: underlying}
			require.NoError(t, tx.QueryRow(ctx, "SELECT page").Scan())
			require.Len(t, underlying.timeouts, 1)
			assert.InDelta(t, 10000, underlying.timeouts[0], 100)
			// The first local timeout must not be mistaken for the ceiling.
			underlying.admin = underlying.timeouts[0]
			ctx.deadline = time.Now().Add(time.Minute)
			rows, err := tx.Query(ctx, "SELECT count")
			require.NoError(t, err)
			assert.False(t, rows.Next())
			rows.Close()
			require.Len(t, underlying.timeouts, 2)
			assert.InDelta(t, tt.wantSecond, underlying.timeouts[1], 100)
			ctx.deadline = time.Now().Add(5 * time.Second)
			require.NoError(t, tx.QueryRow(ctx, "SELECT value").Scan())
			assert.InDelta(t, 5000, underlying.timeouts[2], 100)
			assert.Equal(t, 1, underlying.settingsReads)
			assert.Equal(t, []string{"SELECT page", "SELECT count", "SELECT value"}, underlying.commands)
		})
	}
}

func TestRangeTimeoutTxErrors(t *testing.T) {
	t.Parallel()
	failure := &pgconn.PgError{Code: "57014", Message: "statement timeout"}
	tests := []struct {
		name  string
		setup func(*rangeTestTx, context.CancelFunc)
		want  error
	}{
		{name: "set timeout", setup: func(tx *rangeTestTx, _ context.CancelFunc) { tx.setErr = failure }, want: failure},
		{name: "canceled before send", setup: func(_ *rangeTestTx, cancel context.CancelFunc) { cancel() }, want: context.Canceled},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithCancel(backend.WithRangeRequest(context.Background()))
			defer cancel()
			underlying := &rangeTestTx{}
			tt.setup(underlying, cancel)
			tx := &rangeTimeoutTx{Tx: underlying}
			require.ErrorIs(t, tx.QueryRow(ctx, "SELECT serving").Scan(), tt.want)
			_, err := tx.Query(ctx, "SELECT serving")
			require.ErrorIs(t, err, tt.want)
			assert.Empty(t, underlying.commands, "serving SQL must not run")
			assert.Empty(t, underlying.timeouts)
		})
	}
}

func TestRangeTimeoutTxExpiredBeforeSend(t *testing.T) {
	t.Parallel()
	ctx := &rangeTestContext{Context: backend.WithRangeRequest(context.Background()), deadline: time.Now().Add(-time.Second)}
	underlying := &rangeTestTx{}
	tx := &rangeTimeoutTx{Tx: underlying}
	require.ErrorIs(t, tx.QueryRow(ctx, "SELECT serving").Scan(), context.DeadlineExceeded)
	assert.Zero(t, underlying.settingsReads, "nothing may be sent")
	assert.Empty(t, underlying.commands)
}

func TestRangeTimeoutTxUnmarked(t *testing.T) {
	t.Parallel()
	underlying := &rangeTestTx{}
	tx := &rangeTimeoutTx{Tx: underlying}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	require.NoError(t, tx.QueryRow(ctx, "SELECT point").Scan())
	rows, err := tx.Query(ctx, "SELECT page")
	require.NoError(t, err)
	rows.Close()
	assert.Equal(t, []string{"SELECT point", "SELECT page"}, underlying.commands)
	assert.Zero(t, underlying.settingsReads)
	assert.Empty(t, underlying.timeouts)
}

func TestRangeTimeoutTxNoDeadline(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		admin int64
	}{
		{name: "disabled"},
		{name: "administrative ceiling", admin: 1234},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			underlying := &rangeTestTx{admin: tt.admin}
			tx := &rangeTimeoutTx{Tx: underlying}
			require.NoError(t, tx.QueryRow(backend.WithRangeRequest(context.Background()), "SELECT point").Scan())
			assert.Equal(t, []int64{tt.admin}, underlying.timeouts)
		})
	}
}

func TestRangeTimeoutTxServingErrors(t *testing.T) {
	t.Parallel()
	failure := &pgconn.PgError{Code: "57014", Message: "statement timeout"}
	underlying := &rangeTestTx{queryErr: failure, scanErr: failure}
	tx := &rangeTimeoutTx{Tx: underlying}
	ctx, cancel := context.WithTimeout(backend.WithRangeRequest(context.Background()), time.Minute)
	defer cancel()
	_, err := tx.Query(ctx, "SELECT page")
	require.ErrorIs(t, err, failure)
	var pgErr *pgconn.PgError
	require.ErrorAs(t, err, &pgErr)
	err = tx.QueryRow(ctx, "SELECT point").Scan()
	require.ErrorIs(t, err, failure)
	require.ErrorAs(t, err, &pgErr)
	assert.Equal(t, 1, underlying.settingsReads)
	assert.Len(t, underlying.timeouts, 2)
}

// Rows read to EOF must complete the pipeline themselves; a later Close must
// not touch it again.
func TestRangeTimeoutTxBatchRowsEOF(t *testing.T) {
	t.Parallel()
	results := &rangeTestBatchResults{}
	rows := &batchRows{Rows: &rangeTestRows{}, results: results}
	assert.False(t, rows.Next())
	assert.Equal(t, 1, results.closes, "EOF closes the pipeline while the context is live")
	rows.Close()
	assert.False(t, rows.Next())
	assert.Equal(t, 1, results.closes)
	require.NoError(t, rows.Err())
}

type rangeTestRows struct {
	pgx.Rows
	closeCount int
	err        error
	scanErr    error
}

func (r *rangeTestRows) Close()            { r.closeCount++ }
func (r *rangeTestRows) Next() bool        { return false }
func (r *rangeTestRows) Err() error        { return r.err }
func (r *rangeTestRows) Scan(...any) error { return r.scanErr }

func TestRangeStatementCleanup(t *testing.T) {
	t.Parallel()
	failure := errors.New("scan failed")
	iterationFailure := &pgconn.PgError{Code: "57014", Message: "statement timeout"}
	tests := []struct {
		name         string
		scanErr      error
		iterationErr error
		finish       func(*testing.T, *rangeRows)
	}{
		{name: "close", finish: func(_ *testing.T, r *rangeRows) { r.Close() }},
		{name: "EOF", finish: func(t *testing.T, r *rangeRows) { assert.False(t, r.Next()) }},
		{name: "iteration error", iterationErr: iterationFailure, finish: func(t *testing.T, r *rangeRows) {
			assert.False(t, r.Next())
			require.ErrorIs(t, r.Err(), iterationFailure)
			var pgErr *pgconn.PgError
			require.ErrorAs(t, r.Err(), &pgErr)
		}},
		{name: "scan error", scanErr: failure, finish: func(t *testing.T, r *rangeRows) { require.ErrorIs(t, r.Scan(), failure) }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var rollbacks, releases int
			underlying := &rangeTestRows{scanErr: tt.scanErr, err: tt.iterationErr}
			tx := &rangeTestTx{rollback: func(cleanupCtx context.Context) error {
				rollbacks++
				assert.Equal(t, 1, underlying.closeCount)
				require.ErrorIs(t, ctx.Err(), context.Canceled)
				require.NoError(t, cleanupCtx.Err())
				deadline, ok := cleanupCtx.Deadline()
				require.True(t, ok)
				assert.LessOrEqual(t, time.Until(deadline), cleanupRollbackTimeout)
				return errors.New("rollback failed")
			}}
			statement := &rangeStatement{tx: tx, cancel: cancel, release: func() {
				releases++
				assert.Equal(t, 1, rollbacks)
			}}
			rows := &rangeRows{Rows: underlying, statement: statement}
			tt.finish(t, rows)
			assert.Equal(t, 1, releases)
			rows.Close()
			statement.close()
			assert.False(t, rows.Next())
			assert.Equal(t, 1, underlying.closeCount)
			assert.Equal(t, 1, rollbacks)
			assert.Equal(t, 1, releases)
		})
	}
}

func TestRangeRowCleanup(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		err  error
	}{
		{name: "success"},
		{name: "no rows", err: pgx.ErrNoRows},
		{name: "scan failure", err: errors.New("scan failed")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			var rollbacks, releases int
			statement := &rangeStatement{
				tx:     &rangeTestTx{rollback: func(context.Context) error { rollbacks++; return nil }},
				cancel: func() {}, release: func() { releases++ },
			}
			row := &rangeRow{Row: rangeTestRow(func(...any) error { return tt.err }), statement: statement}
			require.ErrorIs(t, row.Scan(), tt.err)
			statement.close()
			assert.Equal(t, 1, rollbacks)
			assert.Equal(t, 1, releases)
		})
	}
}
