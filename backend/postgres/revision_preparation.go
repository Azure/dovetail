// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Azure/dovetail/backend"
)

// RevisionReadObservation freezes a private typed-read predicate (SQL and cloned
// arguments) and its complete result, including missing rows. Replaying the same
// predicate captures range and lease-attachment phantoms, not just known keys.
// Fields stay private so neither callers nor returned data can change evidence.
type RevisionReadObservation struct {
	query string
	args  []any
	rows  []string
}

type revisionPreparation struct {
	maxReads, reads int
	sealed          bool
	observations    []RevisionReadObservation
}

var _ backend.PreparedRevisionTxn = (*Transaction)(nil)
var _ backend.RevisionGuardTxn = (*Transaction)(nil)

func (b *Backend) BeginRevisionPreparation(ctx context.Context, token backend.RevisionToken, limits backend.RevisionPreparationLimits) (backend.PreparedRevisionTxn, error) {
	return b.beginRevisionPreparation(ctx, b.pool, token, limits)
}

func (b *Backend) BeginLeaseRevisionPreparation(ctx context.Context, token backend.RevisionToken, limits backend.RevisionPreparationLimits) (backend.PreparedRevisionTxn, error) {
	pool := b.leasePool
	if pool == nil {
		pool = b.pool
	}
	return b.beginRevisionPreparation(ctx, pool, token, limits)
}

func (b *Backend) beginRevisionPreparation(ctx context.Context, pool *pgxpool.Pool, token backend.RevisionToken, limits backend.RevisionPreparationLimits) (backend.PreparedRevisionTxn, error) {
	if err := limits.Validate(); err != nil {
		return nil, &backend.RevisionOutcomeError{Outcome: backend.RevisionOutcomeAborted, Err: err}
	}
	// Reuse admission on the retained connection and the verified seven-execution
	// setup. The constructor reserves COMMIT; preparation has its own read cap.
	// Prepared writes reach clients only through a later synchronous
	// watermark publication; see revisionCommitDeferred.
	t, err := b.beginFenced(ctx, pool, token, backend.RevisionExecutionLimits{
		MaxStatements: 8 + limits.MaxReadStatements, StatementTimeout: limits.StatementTimeout, IdleTimeout: limits.IdleTimeout,
	}, revisionCommitDeferred)
	if err != nil {
		return nil, err
	}
	t.fenced.limits.MaxStatements = 7 + limits.MaxReadStatements
	t.fenced.preparation = &revisionPreparation{maxReads: limits.MaxReadStatements}
	t.fenced.sharedGuard = limits.SharedGuard
	return t, nil
}

func (t *Transaction) GuardRevision(ctx context.Context) error {
	if t.fenced == nil {
		return backend.ErrRevisionFencingRequired
	}
	return t.fenced.guard(ctx)
}

func (t *Transaction) GetEventByID(ctx context.Context, ref backend.EventRef) (*backend.Event, error) {
	events, err := t.BatchGetEventsByIDs(ctx, []backend.EventRef{ref})
	return events[ref.EventID], err
}

func (t *Transaction) IsLeaseAlive(ctx context.Context, id int64) (bool, error) {
	var expiresAt time.Time
	var alive bool
	err := t.tx.QueryRow(ctx, `SELECT expires_at, expires_at > NOW() FROM kv_leases WHERE lease_id=$1`, id).Scan(&expiresAt, &alive)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	return alive, err
}

func (t *Transaction) RangeRevisionEvents(ctx context.Context, key, end []byte, revision int64) ([]*backend.Event, error) {
	predicate := `key >= $1 AND key < $2`
	args := []any{key, end}
	if len(end) == 0 {
		predicate = `key = $1`
		args = args[:1]
	} else if len(end) == 1 && end[0] == 0 {
		predicate = `key >= $1`
		args = args[:1]
	}
	var query string
	if revision > 0 {
		args = append(args, revision)
		query = fmt.Sprintf(`SELECT DISTINCT ON (key) event_id,revision,key,value,event_type,COALESCE(lease_id,0),create_revision,mod_revision,version,COALESCE(prev_event_id,0)
			FROM kv_events WHERE %s AND revision <= $%d ORDER BY key,revision DESC,event_id DESC`, predicate, len(args))
	} else {
		query = `SELECT l.event_id,l.revision,l.key,e.value,l.event_type,COALESCE(l.lease_id,0),l.create_revision,l.mod_revision,l.version,COALESCE(l.prev_event_id,0)
			FROM (SELECT * FROM kv_latest WHERE ` + predicate + rangeLookupSQL(t.rangeLayout, `) l JOIN kv_events e ON e.event_id=l.event_id ORDER BY l.key`)
	}
	rows, err := t.tx.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var events []*backend.Event
	for rows.Next() {
		e := &backend.Event{}
		if err := rows.Scan(&e.EventID, &e.Revision, &e.Key, &e.Value, &e.EventType, &e.LeaseID, &e.CreateRevision, &e.ModRevision, &e.Version, &e.PrevEventID); err != nil {
			return nil, err
		}
		events = append(events, e)
	}
	return events, rows.Err()
}

func clonePreparationArgs(args []any) ([]any, error) {
	cloned := slices.Clone(args)
	for i, arg := range args {
		switch v := arg.(type) {
		case []byte:
			cloned[i] = bytes.Clone(v)
		case byteaArray:
			keys := slices.Clone(v)
			for j := range keys {
				keys[j] = bytes.Clone(keys[j])
			}
			cloned[i] = keys
		case []int64:
			cloned[i] = slices.Clone(v)
		case int64, int, bool, string, nil:
		default:
			return nil, fmt.Errorf("unsupported revision read argument %T: %w", arg, backend.ErrRevisionPlanRequired)
		}
	}
	return cloned, nil
}

// Length framing distinguishes NULL, empty bytea, and concatenation ambiguities.
func preparationRowKey(values [][]byte) string {
	var key []byte
	for _, value := range values {
		if value == nil {
			key = append(key, 0)
			continue
		}
		key = append(key, 1)
		key = binary.BigEndian.AppendUint64(key, uint64(len(value)))
		key = append(key, value...)
	}
	return string(key)
}

// Buffer before exposing rows: callbacks may stop early or mutate every byte.
// Capture memory is proportional to input arguments and complete SQL results,
// not only the consumed prefix. Statement-count tests are not an RTO proof.
func (t *revisionTx) preparationQuery(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	frozen, err := clonePreparationArgs(args)
	if err != nil {
		t.failure = err
		return nil, err
	}
	if err := t.before(ctx, sql); err != nil {
		return nil, err
	}
	rows, err := t.Tx.Query(ctx, sql, frozen...)
	if err != nil {
		t.failure = err
		return nil, err
	}
	defer rows.Close()
	buffer := &preparationRows{fields: slices.Clone(rows.FieldDescriptions()), types: rows.TypeMap(), tx: t}
	if buffer.types == nil {
		buffer.types = pgtype.NewMap()
	}
	observation := RevisionReadObservation{query: sql, args: frozen}
	for rows.Next() {
		values := rows.RawValues()
		copy := make([][]byte, len(values))
		for i := range values {
			copy[i] = bytes.Clone(values[i])
		}
		buffer.rows = append(buffer.rows, copy)
		observation.rows = append(observation.rows, preparationRowKey(copy))
	}
	if err := rows.Err(); err != nil {
		t.failure = err
		return nil, err
	}
	slices.Sort(observation.rows)
	t.preparation.observations = append(t.preparation.observations, observation)
	return buffer, nil
}

type preparationRows struct {
	fields []pgconn.FieldDescription
	types  *pgtype.Map
	rows   [][][]byte
	next   int
	closed bool
	err    error
	tx     *revisionTx
}

func (r *preparationRows) Close()                                       { r.closed = true }
func (r *preparationRows) Err() error                                   { return r.err }
func (r *preparationRows) CommandTag() pgconn.CommandTag                { return pgconn.CommandTag{} }
func (r *preparationRows) FieldDescriptions() []pgconn.FieldDescription { return r.fields }
func (r *preparationRows) Conn() *pgx.Conn                              { return nil }
func (r *preparationRows) TypeMap() *pgtype.Map                         { return r.types }
func (r *preparationRows) Next() bool {
	if r.closed || r.next == len(r.rows) {
		r.Close()
		return false
	}
	r.next++
	return true
}
func (r *preparationRows) RawValues() [][]byte { return r.rows[r.next-1] }
func (r *preparationRows) Scan(dest ...any) error {
	r.err = pgx.ScanRow(r.types, r.fields, r.RawValues(), dest...)
	if r.err != nil {
		r.tx.failure = r.err
		r.Close()
	}
	return r.err
}
func (r *preparationRows) Values() ([]any, error) {
	values := make([]any, len(r.fields))
	dest := make([]any, len(values))
	for i := range values {
		dest[i] = &values[i]
	}
	return values, r.Scan(dest...)
}

type preparationRow struct {
	rows pgx.Rows
}

func (r preparationRow) Scan(dest ...any) error {
	defer r.rows.Close()
	if !r.rows.Next() {
		if err := r.rows.Err(); err != nil {
			return err
		}
		return pgx.ErrNoRows
	}
	return r.rows.Scan(dest...)
}

func (t *revisionTx) sealPreparation(plan *commitPlan) error {
	p := t.preparation
	if t.failure != nil {
		return t.failure
	}
	if t.finished {
		return pgx.ErrTxClosed
	}
	if p.sealed || t.guarded {
		return backend.ErrRevisionPlanRequired
	}
	p.sealed = true // One-way even if checked arithmetic fails.
	plan.validations = p.observations
	p.observations = nil
	total := t.used
	for _, n := range []int{2, len(plan.validations), len(plan.prerequisites), len(plan.statements), 1} {
		var err error
		total, err = checkedCommitAdd(total, n)
		if err != nil {
			t.failure = backend.ErrRevisionLimit
			return t.failure
		}
	}
	t.limits.MaxStatements = total
	return nil
}

func (t *revisionTx) validatePreparation(ctx context.Context, plan *commitPlan) error {
	// Even a zero-read, zero-mutation commit must reject a superseded token.
	if err := t.guard(ctx); err != nil {
		return err
	}
	// Validation is consumed completely before even sending the mutation batch.
	for _, observation := range plan.validations {
		rows, err := t.Query(ctx, observation.query, observation.args...)
		if err != nil {
			return err
		}
		var actual []string
		for rows.Next() {
			actual = append(actual, preparationRowKey(rows.RawValues()))
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			t.failure = err
			return err
		}
		slices.Sort(actual)
		if !slices.Equal(actual, observation.rows) {
			t.failure = backend.ErrRevisionPreparationChanged
			return t.failure
		}
	}
	return nil
}

// guardAndValidate runs guard, validatePreparation and
// validateCommitPrerequisites as one pipelined round trip. The statements,
// their order, the budget charges and the result checks are those of the
// sequential calls; only the number of round trips taken while holding the
// epoch row lock changes. Writers serialize on that lock from the guard to
// COMMIT, so each round trip saved shortens every writer's critical section.
// Any failure still aborts before the mutation batch is sent.
func (t *revisionTx) guardAndValidate(ctx context.Context, plan *commitPlan) error {
	if t.preparation != nil && !t.preparation.sealed {
		t.failure = backend.ErrRevisionPlanRequired
		return t.failure
	}
	for _, observation := range plan.validations {
		if revisionStatementMutates(observation.query) {
			return t.validateSequentially(ctx, plan) // would need the guard first
		}
	}
	for _, check := range plan.prerequisites {
		if revisionStatementMutates(check.query) {
			return t.validateSequentially(ctx, plan)
		}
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
	batch := &pgx.Batch{}
	guarding := !t.guarded
	if guarding {
		// guard's checks and charges, in its order.
		if err := t.preflight(0, true); err != nil {
			return err
		}
		if err := t.charge(1); err != nil {
			return err
		}
		batch.Queue(t.epochGuardSQL(), t.token.Epoch, t.token.Owner)
		if err := t.charge(1); err != nil {
			return err
		}
		batch.Queue(t.allocatorReadSQL(), t.token.Epoch, t.token.Owner)
	}
	// Query and QueryRow charge each read through before.
	for _, observation := range plan.validations {
		if err := t.before(ctx, observation.query); err != nil {
			return err
		}
		batch.Queue(observation.query, observation.args...)
	}
	for _, check := range plan.prerequisites {
		if err := t.before(ctx, check.query); err != nil {
			return err
		}
		batch.Queue(check.query, check.args...)
	}
	if batch.Len() == 0 {
		return nil
	}
	results := t.Tx.SendBatch(ctx, batch)
	err := t.consumeGuardAndValidate(results, guarding, plan)
	if closeErr := results.Close(); err == nil && closeErr != nil {
		t.failure = closeErr
		err = closeErr
	}
	return err
}

func (t *revisionTx) consumeGuardAndValidate(results pgx.BatchResults, guarding bool, plan *commitPlan) error {
	if guarding {
		tag, err := results.Exec()
		if err == nil && tag.RowsAffected() != 1 {
			err = backend.ErrRevisionAdmissionClosed
		}
		if err != nil {
			t.failure = err
			return err
		}
		t.guarded = true
		if err := results.QueryRow().Scan(&t.floor, &t.reservedThrough); err != nil {
			t.failure = err
			return err
		}
	}
	for _, observation := range plan.validations {
		rows, err := results.Query()
		if err != nil {
			t.failure = err
			return err
		}
		var actual []string
		for rows.Next() {
			actual = append(actual, preparationRowKey(rows.RawValues()))
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			t.failure = err
			return err
		}
		slices.Sort(actual)
		if !slices.Equal(actual, observation.rows) {
			t.failure = backend.ErrRevisionPreparationChanged
			return t.failure
		}
	}
	for range plan.prerequisites {
		var valid bool
		if err := results.QueryRow().Scan(&valid); err != nil {
			if !errors.Is(err, pgx.ErrNoRows) {
				t.failure = err
			}
			return err
		}
		if !valid {
			t.failure = backend.ErrRevisionPreparationChanged
			return t.failure
		}
	}
	return nil
}

func (t *revisionTx) validateSequentially(ctx context.Context, plan *commitPlan) error {
	if err := t.validatePreparation(ctx, plan); err != nil {
		return err
	}
	return t.validateCommitPrerequisites(ctx, plan)
}

// Called with Transaction.mu held. Before COMMIT is sent, all failures are
// definitively aborted even if cleanup loses its connection (no commit request).
func (t *Transaction) commitPreparation(ctx context.Context, req *backend.CommitBatchRequest) (result *backend.CommitBatchResult, err error) {
	if t.fenced.finished {
		return nil, pgx.ErrTxClosed
	}
	commitAttempted := false
	defer func() {
		if err != nil && !commitAttempted {
			_ = t.fenced.Rollback(context.Background())
			t.fenced.outcome = backend.RevisionOutcomeAborted
			err = &backend.RevisionOutcomeError{Outcome: backend.RevisionOutcomeAborted, Err: err}
		}
	}()
	if req == nil {
		req = &backend.CommitBatchRequest{RevisionToken: t.fenced.token}
	}
	if req.RevisionToken != t.fenced.token && (!req.IsEmpty() || req.RevisionToken != (backend.RevisionToken{})) {
		return nil, backend.ErrRevisionToken
	}
	// Under a shared guard writers are not serialized, so keep the per-key
	// advisory lock the fenced plan otherwise omits.
	plan, err := buildCommitPlanWithKeyLocks(req, true, t.fenced.sharedGuard)
	if err == nil && t.rangeLayout {
		err = plan.writePrevRevision()
	}
	if err != nil {
		return nil, err
	}
	if err = t.fenced.sealPreparation(plan); err != nil {
		return nil, err
	}
	if err = t.fenced.guardAndValidate(ctx, plan); err != nil {
		return nil, err
	}
	for _, revision := range plan.revisions {
		if err = t.fenced.validateRevision(ctx, revision); err != nil {
			return nil, err
		}
	}
	result = &backend.CommitBatchResult{MaxRevision: plan.maxRevision}
	if len(plan.statements) != 0 {
		results := t.tx.SendBatch(ctx, plan.queue())
		result, err = plan.consume(results)
		closeErr := results.Close()
		if err = errors.Join(err, closeErr); err != nil {
			return nil, err
		}
	}
	commitAttempted = true
	if err = t.tx.Commit(ctx); err != nil {
		return nil, err
	}
	t.committed = true
	return result, nil
}
