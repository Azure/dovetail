// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Azure/dovetail/backend"
)

// revisionTx intercepts every SQL entry point used by Transaction. Reads count
// toward the budget too, preventing a guarded transaction from staying alive
// indefinitely by issuing reads. A failed budget/guard poisons the whole unit.
type revisionConnection interface {
	Release()
	discard(context.Context)
}

type revisionPoolConnection struct{ *pgxpool.Conn }

func (c revisionPoolConnection) discard(ctx context.Context) { _ = c.Hijack().Close(ctx) }

type revisionTx struct {
	pgx.Tx
	conn                   revisionConnection
	token                  backend.RevisionToken
	limits                 backend.RevisionExecutionLimits
	epochTable             string
	allocatorTable         string
	floor, reservedThrough int64
	used                   int
	guarded, finished      bool
	control                bool // Count control SQL without recursively taking a write guard.
	failure                error
	outcome                backend.TransactionOutcome
	preparation            *revisionPreparation
	// sharedGuard takes the epoch row FOR SHARE instead of updating it: a
	// takeover still waits for the holder, but writers no longer wait for
	// each other (see RevisionPreparationLimits.SharedGuard).
	sharedGuard bool
}

// revisionCommitDurability is the synchronous_commit setting of a fenced
// transaction.
type revisionCommitDurability string

const (
	// revisionCommitSynchronous: COMMIT returns once the transaction is
	// durable. Required wherever a caller may act on the commit or answer a
	// client directly: watermark publication, reservation, activation,
	// maintenance, guarded metadata and leases.
	revisionCommitSynchronous revisionCommitDurability = "on"
	// revisionCommitDeferred: COMMIT does not wait for the WAL flush. Only
	// for prepared revision writes, whose effects reach clients solely
	// through a later watermark publication. That publication commits
	// synchronously after this commit, and PostgreSQL flushes WAL in order,
	// so the publication's flush makes this commit durable before any
	// client can observe or be acknowledged for it. A PostgreSQL crash
	// before that flush can lose only revisions that were never published
	// or acknowledged, which a later term treats as never applied.
	revisionCommitDeferred revisionCommitDurability = "off"
)

func setRevisionTimeouts(ctx context.Context, tx pgx.Tx, limits backend.RevisionExecutionLimits, durability revisionCommitDurability) error {
	if durability != revisionCommitSynchronous && durability != revisionCommitDeferred {
		return backend.ErrRevisionLimit
	}
	if err := limits.Validate(); err != nil {
		return err
	}
	// The six statements go out as one pipelined batch rather than a round
	// trip each. Each SET still runs before the SHOW that verifies it, in the
	// same order, and every result is checked before the transaction is used.
	settings := []revisionTimeoutSetting{
		{"statement_timeout", limits.StatementTimeout}, {"idle_in_transaction_session_timeout", limits.IdleTimeout},
	}
	batch := &pgx.Batch{}
	for _, setting := range settings {
		value := strconv.FormatInt(setting.duration.Milliseconds(), 10)
		batch.Queue(`SET LOCAL ` + setting.name + ` = '` + value + `ms'`)
		batch.Queue(`SHOW ` + setting.name)
	}
	batch.Queue(`SET LOCAL synchronous_commit = '` + string(durability) + `'`)
	batch.Queue(`SHOW synchronous_commit`)
	results := tx.SendBatch(ctx, batch)
	err := checkRevisionTimeouts(results, settings, durability)
	if closeErr := results.Close(); err == nil && closeErr != nil {
		err = closeErr
	}
	return err
}

type revisionTimeoutSetting struct {
	name     string
	duration time.Duration
}

// checkRevisionTimeouts reads setRevisionTimeouts' batch results in order.
func checkRevisionTimeouts(results pgx.BatchResults, settings []revisionTimeoutSetting, durability revisionCommitDurability) error {
	for _, setting := range settings {
		if _, err := results.Exec(); err != nil {
			return fmt.Errorf("set revision timeout: %w", err)
		}
		var actual string
		if err := results.QueryRow().Scan(&actual); err != nil {
			return err
		}
		// PostgreSQL returns units; some compatible engines return bare ms.
		d, err := parseRevisionTimeout(actual)
		if err != nil || d <= 0 || d > time.Duration(setting.duration.Milliseconds())*time.Millisecond {
			return fmt.Errorf("unverified revision timeout %s", setting.name)
		}
	}
	if _, err := results.Exec(); err != nil {
		return err
	}
	var actual string
	if err := results.QueryRow().Scan(&actual); err != nil {
		return err
	}
	if actual != string(durability) {
		return fmt.Errorf("revision fencing requires synchronous_commit=%s, got %q", durability, actual)
	}
	return nil
}

func parseRevisionTimeout(value string) (time.Duration, error) {
	value = strings.TrimSpace(value)
	if n, err := strconv.ParseInt(value, 10, 64); err == nil && n > 0 && n <= 2147483647 {
		return time.Duration(n) * time.Millisecond, nil
	}
	if strings.HasSuffix(value, "min") {
		value = strings.TrimSuffix(value, "min") + "m"
	}
	if strings.HasSuffix(value, "d") {
		n, err := strconv.ParseInt(strings.TrimSuffix(value, "d"), 10, 64)
		if err != nil || n <= 0 || n > 24 {
			return 0, backend.ErrRevisionLimit
		}
		return time.Duration(n) * 24 * time.Hour, nil
	}
	return time.ParseDuration(value)
}

func beginRevisionTx(ctx context.Context, conn *pgxpool.Conn, token backend.RevisionToken, limits backend.RevisionExecutionLimits, schemas *revisionSchemaCache, durability revisionCommitDurability) (result *revisionTx, resultErr error) {
	beginAttempted := false
	defer func() {
		if resultErr != nil && !beginAttempted {
			resultErr = revisionAttemptError(resultErr, nil)
		}
	}()
	if !token.Valid() {
		return nil, backend.ErrRevisionToken
	}
	if err := limits.Validate(); err != nil {
		return nil, err
	}
	// BEGIN and the six SET/SHOW setup statements are part of the budget.
	if limits.MaxStatements < 8 {
		return nil, backend.ErrRevisionLimit
	}
	schema, active, err := schemas.resolve(ctx, conn)
	if err != nil {
		return nil, err
	}
	if !active {
		return nil, backend.ErrRevisionFencingInactive
	}
	table := func(name string) string { return pgx.Identifier{schema, name}.Sanitize() }
	// This is a fresh autocommit snapshot on the retained connection, before BEGIN.
	if err := executeRevisionAdmission(ctx, conn, schema, token); err != nil {
		return nil, err
	}
	beginAttempted = true
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return nil, revisionAttemptError(err, err)
	}
	if err := setRevisionTimeouts(ctx, tx, limits, durability); err != nil {
		return nil, revisionAttemptError(err, rollbackRevisionAttempt(ctx, tx))
	}
	return &revisionTx{Tx: tx, conn: revisionPoolConnection{conn}, token: token, limits: limits, used: 7, epochTable: table("revision_epoch"), allocatorTable: table("revision_allocator"), sharedGuard: limits.SharedGuard}, nil
}

func executeRevisionAdmission(ctx context.Context, conn interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}, schema string, token backend.RevisionToken) error {
	var admitted bool
	err := conn.QueryRow(ctx, revisionAdmissionQuery(schema), token.Epoch, token.Owner).Scan(&admitted)
	if errors.Is(err, pgx.ErrNoRows) {
		return backend.ErrRevisionAdmissionClosed
	}
	if err != nil {
		return fmt.Errorf("revision admission: %w", err)
	}
	if !admitted {
		return backend.ErrRevisionAdmissionClosed
	}
	return nil
}

// Keep the unchanged production query available to the post-refresh diagnostic.
func revisionAdmissionQuery(schema string) string {
	table := func(name string) string { return pgx.Identifier{schema, name}.Sanitize() }
	return `SELECT a.open AND l.ready AND l.epoch=a.epoch AND l.claim_id=a.claim_id AND l.instance_id=a.claim_owner
		FROM ` + table("revision_admission") + ` a JOIN ` + table("cluster_leader") + ` l ON l.id=a.id WHERE a.id AND a.epoch=$1 AND a.owner=$2`
}

// epochGuardSQL bumps the epoch row's counter for the current token. The row
// lock it takes serializes writers with each other and with epoch changes
// until COMMIT; zero affected rows means the token was superseded.
func (t *revisionTx) epochGuardSQL() string {
	if t.sharedGuard {
		return `SELECT 1 FROM ` + t.epochTable + ` WHERE id AND epoch=$1 AND owner=$2 FOR SHARE`
	}
	return `UPDATE ` + t.epochTable + ` SET counter=CASE WHEN counter=9223372036854775807 THEN 0 ELSE counter+1 END WHERE id AND epoch=$1 AND owner=$2`
}

func (t *revisionTx) allocatorReadSQL() string {
	return `SELECT floor,reserved_through FROM ` + t.allocatorTable + ` WHERE epoch=$1 AND owner=$2`
}

func (t *revisionTx) guard(ctx context.Context) error {
	if t.preparation != nil && !t.preparation.sealed {
		t.failure = backend.ErrRevisionPlanRequired
		return t.failure
	}
	if err := ctx.Err(); err != nil {
		t.failure = err
		return err
	}
	if t.failure != nil {
		return t.failure
	}
	if t.finished {
		return pgx.ErrTxClosed
	}
	if t.guarded {
		return nil
	}
	if err := t.preflight(0, true); err != nil {
		return err
	}
	if err := t.charge(1); err != nil {
		return err
	}
	tag, err := t.Tx.Exec(ctx, t.epochGuardSQL(), t.token.Epoch, t.token.Owner)
	if err == nil && tag.RowsAffected() != 1 {
		err = backend.ErrRevisionAdmissionClosed
	}
	if err != nil {
		t.failure = err
		return err
	}
	t.guarded = true
	if err := t.charge(1); err != nil {
		return err
	}
	if err := t.Tx.QueryRow(ctx, t.allocatorReadSQL(), t.token.Epoch, t.token.Owner).Scan(&t.floor, &t.reservedThrough); err != nil {
		t.failure = err
		return err
	}
	return nil
}

func (t *revisionTx) validateRevision(ctx context.Context, revision int64) error {
	if err := t.guard(ctx); err != nil {
		return err
	}
	if revision <= t.floor || revision > t.reservedThrough {
		t.failure = backend.ErrRevisionToken
		return t.failure
	}
	return nil
}

func (t *revisionTx) charge(n int) error {
	if t.failure != nil {
		return t.failure
	}
	if t.finished {
		return pgx.ErrTxClosed
	}
	if n < 0 || n > t.limits.MaxStatements-t.used {
		t.failure = backend.ErrRevisionLimit
		return t.failure
	}
	t.used += n
	return nil
}

// Preflight never charges: execution does. Reserve COMMIT and the complete
// known operation before the first guard or DML, including multi-statement puts.
func (t *revisionTx) preflight(statements int, mutation bool) error {
	if mutation && t.preparation != nil && !t.preparation.sealed {
		t.failure = backend.ErrRevisionPlanRequired
		return t.failure
	}
	if t.failure != nil {
		return t.failure
	}
	if t.finished {
		return pgx.ErrTxClosed
	}
	remaining := t.limits.MaxStatements - t.used
	overhead := 1
	if mutation && !t.control && !t.guarded {
		overhead += 2
	}
	if statements < 0 || remaining < overhead || statements > remaining-overhead {
		t.failure = backend.ErrRevisionLimit
		return t.failure
	}
	return nil
}

// revisionStatementMutates reports whether sql must run under the guard:
// direct mutators, CTE DML and row/advisory locks.
func revisionStatementMutates(sql string) bool {
	upper := strings.ToUpper(sql)
	for _, word := range []string{"INSERT", "UPDATE", "DELETE", "PG_ADVISORY", "FOR SHARE"} {
		if strings.Contains(upper, word) {
			return true
		}
	}
	return false
}

func (t *revisionTx) before(ctx context.Context, sql string) error {
	if err := ctx.Err(); err != nil {
		t.failure = err
		return err
	}
	mutation := revisionStatementMutates(sql)
	if p := t.preparation; p != nil && !p.sealed {
		if mutation {
			t.failure = backend.ErrRevisionPlanRequired
			return t.failure
		}
		if p.reads >= p.maxReads {
			t.failure = backend.ErrRevisionLimit
			return t.failure
		}
		if err := t.charge(1); err != nil {
			return err
		}
		p.reads++
		return nil
	}
	if err := t.preflight(1, mutation); err != nil {
		return err
	}
	if mutation && !t.control {
		if err := t.guard(ctx); err != nil {
			return err
		}
	}
	return t.charge(1)
}

func (t *revisionTx) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	if t.preparation != nil && !t.preparation.sealed {
		t.failure = backend.ErrRevisionPlanRequired
		return pgconn.CommandTag{}, t.failure
	}
	if err := t.before(ctx, sql); err != nil {
		return pgconn.CommandTag{}, err
	}
	tag, err := t.Tx.Exec(ctx, sql, args...)
	if err != nil {
		t.failure = err
	}
	return tag, err
}
func (t *revisionTx) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	if t.preparation != nil && !t.preparation.sealed {
		return t.preparationQuery(ctx, sql, args...)
	}
	if err := t.before(ctx, sql); err != nil {
		return nil, err
	}
	rows, err := t.Tx.Query(ctx, sql, args...)
	if err != nil {
		t.failure = err
		return nil, err
	}
	return &revisionRows{Rows: rows, tx: t}, nil
}

type revisionRows struct {
	pgx.Rows
	tx *revisionTx
}

func (r *revisionRows) Scan(dest ...any) error {
	err := r.Rows.Scan(dest...)
	if err != nil {
		r.tx.failure = err
	}
	return err
}
func (r *revisionRows) Next() bool {
	next := r.Rows.Next()
	if !next && r.Err() != nil {
		r.tx.failure = r.Err()
	}
	return next
}

type revisionRow struct {
	pgx.Row
	tx *revisionTx
}

func (r revisionRow) Scan(dest ...any) error {
	err := r.Row.Scan(dest...)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		r.tx.failure = err
	}
	return err
}

type revisionRowError struct{ err error }

func (r revisionRowError) Scan(...any) error { return r.err }
func (t *revisionTx) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	if t.preparation != nil && !t.preparation.sealed {
		rows, err := t.preparationQuery(ctx, sql, args...)
		if err != nil {
			return revisionRowError{err}
		}
		return preparationRow{rows: rows}
	}
	if err := t.before(ctx, sql); err != nil {
		return revisionRowError{err}
	}
	return revisionRow{Row: t.Tx.QueryRow(ctx, sql, args...), tx: t}
}

type revisionBatchError struct{ err error }

func (r revisionBatchError) Exec() (pgconn.CommandTag, error) { return pgconn.CommandTag{}, r.err }
func (r revisionBatchError) Query() (pgx.Rows, error)         { return nil, r.err }
func (r revisionBatchError) QueryRow() pgx.Row                { return revisionRowError(r) }
func (r revisionBatchError) Close() error                     { return r.err }
func (r revisionBatchError) Tx() pgx.Tx                       { return nil }
func (t *revisionTx) SendBatch(ctx context.Context, batch *pgx.Batch) pgx.BatchResults {
	if err := t.preflight(batch.Len(), true); err != nil {
		return revisionBatchError{err}
	}
	if err := t.guard(ctx); err != nil {
		return revisionBatchError{err}
	}
	if err := t.charge(batch.Len()); err != nil {
		return revisionBatchError{err}
	}
	return t.Tx.SendBatch(ctx, batch)
}

func (t *revisionTx) Commit(ctx context.Context) error {
	if t.preparation != nil && !t.preparation.sealed {
		t.failure = backend.ErrRevisionPlanRequired
		return t.failure
	}
	if t.finished {
		return pgx.ErrTxClosed
	}
	if err := t.charge(1); err != nil {
		_ = t.rollbackAttempt(ctx)
		return &backend.RevisionOutcomeError{Outcome: t.outcome, Err: err}
	}
	err := revisionCommitError(t.Tx.Commit(ctx))
	t.finished = true
	t.outcome = backend.RevisionOutcomeCommitted
	if err != nil {
		if outcome, ok := errors.AsType[*backend.RevisionOutcomeError](err); ok {
			t.outcome = outcome.Outcome
		}
	}
	t.conn.Release()
	return err
}
func (t *revisionTx) Rollback(ctx context.Context) error {
	if t.finished {
		return nil
	}
	cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := t.Tx.Rollback(cleanup)
	t.finished = true
	t.outcome = backend.RevisionOutcomeAborted
	if err != nil {
		t.outcome = backend.RevisionOutcomeUnknown
	}
	t.conn.Release()
	return err
}

// Fenced pipelines retain the API but use an explicit transaction and separate
// COMMIT. DML results and Close must succeed before COMMIT is ever sent.
type fencedPipeline struct{ *Transaction }

func (t *fencedPipeline) Release() { _ = t.Rollback() }

var _ backend.RevisionBackend = (*Backend)(nil)

// RefreshRevisionFencingConnections retires catalog-cached physical sessions
// after offline bootstrap; it does not close pools or alter fencing state.
// offlineConfirmed attests external global quiescence, including other
// instances. AcquiredConns is only a local precheck, not proof of quiescence:
// the caller must prohibit concurrent pool users throughout this operation.
// The coordinator refreshes its own control pool after successful bootstrap;
// any other caller-owned pools remain the caller's responsibility.
func (b *Backend) RefreshRevisionFencingConnections(offlineConfirmed bool) error {
	if !offlineConfirmed {
		return backend.ErrRevisionOfflineRequired
	}
	candidates := append([]*pgxpool.Pool{b.pool}, b.readPools()...)
	candidates = append(candidates, b.watchPool, b.leasePool, b.partitionPool)
	pools := make([]*pgxpool.Pool, 0, len(candidates))
	for _, pool := range candidates {
		if pool == nil {
			continue
		}
		duplicate := false
		for _, seen := range pools {
			if pool == seen {
				duplicate = true
				break
			}
		}
		if !duplicate {
			pools = append(pools, pool)
		}
	}
	// Complete the precheck before resetting even the first pool.
	for _, pool := range pools {
		if pool.Stat().AcquiredConns() != 0 {
			return backend.ErrRevisionConnectionsBusy
		}
	}
	for _, pool := range pools {
		pool.Reset()
	}
	return nil
}

func (b *Backend) beginFenced(ctx context.Context, pool *pgxpool.Pool, token backend.RevisionToken, limits backend.RevisionExecutionLimits, durability revisionCommitDurability) (result *Transaction, resultErr error) {
	beginAttempted := false
	defer func() {
		if resultErr != nil && !beginAttempted {
			resultErr = revisionAttemptError(resultErr, nil)
		}
	}()
	if !token.Valid() {
		return nil, backend.ErrRevisionToken
	}
	if err := limits.Validate(); err != nil {
		return nil, err
	}
	if b.ctx != nil && b.ctx.Err() != nil {
		return nil, b.ctx.Err()
	}
	acquireCtx, cancel := b.acquireCtx(ctx)
	defer cancel()
	conn, err := pool.Acquire(acquireCtx)
	if err != nil {
		return nil, err
	}
	beginAttempted = true
	tx, err := beginRevisionTx(acquireCtx, conn, token, limits, &b.revisionSchema, durability)
	if err != nil {
		conn.Release()
		return nil, err
	}
	return &Transaction{tx: tx, ctx: ctx, fenced: tx, rangeLayout: b.KVEventsRangePartitioned()}, nil
}
func (b *Backend) BeginFenced(ctx context.Context, token backend.RevisionToken, limits backend.RevisionExecutionLimits) (backend.Txn, error) {
	tx, err := b.beginFenced(ctx, b.pool, token, limits, revisionCommitSynchronous)
	if err != nil {
		return nil, err
	}
	return tx, nil
}
func (b *Backend) BeginPipelinedFenced(ctx context.Context, token backend.RevisionToken, limits backend.RevisionExecutionLimits) (backend.PipelinedTxn, error) {
	tx, err := b.beginFenced(ctx, b.pool, token, limits, revisionCommitSynchronous)
	if err != nil {
		return nil, err
	}
	return &fencedPipeline{tx}, nil
}
func (b *Backend) BeginLeaseFenced(ctx context.Context, token backend.RevisionToken, limits backend.RevisionExecutionLimits) (backend.PipelinedTxn, error) {
	pool := b.leasePool
	if pool == nil {
		pool = b.pool
	}
	tx, err := b.beginFenced(ctx, pool, token, limits, revisionCommitSynchronous)
	if err != nil {
		return nil, err
	}
	return &fencedPipeline{tx}, nil
}

// Probe durable state on the acquired write connection, not a process cache.
// Offline bootstrap is required so no legacy transaction can straddle activation.
func rejectUnfencedRevision(ctx context.Context, conn *pgxpool.Conn) error {
	_, active, err := resolveRevisionSchema(ctx, conn, "")
	if err != nil {
		return fmt.Errorf("probe revision fencing: %w", err)
	}
	if active {
		return backend.ErrRevisionFencingRequired
	}
	return nil
}
