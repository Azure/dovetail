// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"errors"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"
)

func preparationTestGate(maxReads int) *revisionTx {
	return &revisionTx{used: 7, limits: backend.RevisionExecutionLimits{MaxStatements: 7 + maxReads}, preparation: &revisionPreparation{maxReads: maxReads}}
}

func TestRevisionPreparationLimits(t *testing.T) {
	t.Parallel()
	for _, n := range []int{-1, 0, 1, 100, math.MaxInt} {
		l := backend.RevisionPreparationLimits{MaxReadStatements: n, StatementTimeout: time.Second, IdleTimeout: time.Second}
		if n < 0 || n == math.MaxInt {
			require.ErrorIs(t, l.Validate(), backend.ErrRevisionLimit)
		} else {
			require.NoError(t, l.Validate())
		}
	}
	for _, l := range []backend.RevisionPreparationLimits{
		{StatementTimeout: time.Second}, {IdleTimeout: time.Second},
		{StatementTimeout: time.Microsecond, IdleTimeout: time.Second},
		{StatementTimeout: time.Second, IdleTimeout: 2147483648 * time.Millisecond},
	} {
		require.ErrorIs(t, l.Validate(), backend.ErrRevisionLimit)
	}
	// Rejection before pool acquisition.
	_, err := (&Backend{}).BeginRevisionPreparation(context.Background(), backend.RevisionToken{Epoch: 1, Owner: "a"}, backend.RevisionPreparationLimits{})
	require.ErrorIs(t, err, backend.ErrRevisionLimit)
}

func TestRevisionPreparationReadBudget(t *testing.T) {
	t.Parallel()
	for _, n := range []int{0, 1, 5} {
		gate := preparationTestGate(n)
		for range n {
			require.NoError(t, gate.before(context.Background(), "SELECT key FROM kv_latest"))
		}
		require.Equal(t, 7+n, gate.used)
		require.Equal(t, n, gate.preparation.reads)
		require.ErrorIs(t, gate.before(context.Background(), "SELECT key FROM kv_latest"), backend.ErrRevisionLimit)
		require.ErrorIs(t, gate.sealPreparation(&commitPlan{}), backend.ErrRevisionLimit)
		require.False(t, gate.guarded)
	}
}

func TestRevisionPreparationRejectsMutators(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for _, call := range []func(*Transaction) error{
		func(tx *Transaction) error { _, err := tx.PutEvent(ctx, 1, nil, nil, 0, 1, 1, 1); return err },
		func(tx *Transaction) error { _, err := tx.DeleteEvent(ctx, 1, nil, 1, 1, 1, 0); return err },
		func(tx *Transaction) error { return tx.GrantLease(ctx, 1, 30) },
		func(tx *Transaction) error { return tx.DeleteLease(ctx, 1) },
		func(tx *Transaction) error { return tx.KeepaliveLeaseNew(ctx, 1) },
		func(tx *Transaction) error { _, err := tx.KeepaliveLeasesBatch(ctx, nil); return err },
		func(tx *Transaction) error { _, err := tx.GetNextWatchSequence(ctx, 0, nil); return err },
		func(tx *Transaction) error { return tx.RegisterWatchPattern(ctx, 0, nil, "a") },
		func(tx *Transaction) error { return tx.UnregisterWatchPattern(ctx, 0, nil, "a") },
		func(tx *Transaction) error { _, err := tx.CleanupStaleWatchPatterns(ctx, time.Now()); return err },
		func(tx *Transaction) error { _, err := tx.IncrementWatchRegistryVersion(ctx); return err },
		func(tx *Transaction) error { return tx.UpdateWatchRegistryAck(ctx, "a", 1, 1, 1) },
		func(tx *Transaction) error { _, err := tx.CleanupStaleWatchRegistryAcks(ctx, time.Now()); return err },
		func(tx *Transaction) error { return tx.SetCompactedRevision(ctx, 1) },
		func(tx *Transaction) error { return tx.GuardRevision(ctx) },
		func(tx *Transaction) error { return tx.Commit(ctx) },
		func(tx *Transaction) error { _, err := tx.tx.Exec(ctx, "SELECT 1"); return err },
		func(tx *Transaction) error { return tx.tx.QueryRow(ctx, "SELECT pg_advisory_xact_lock(1)").Scan() },
		func(tx *Transaction) error { return tx.tx.SendBatch(ctx, &pgx.Batch{}).Close() },
	} {
		gate := preparationTestGate(10) // Nil raw Tx proves no SQL or guard is sent.
		tx := &Transaction{tx: gate, fenced: gate}
		require.ErrorIs(t, call(tx), backend.ErrRevisionPlanRequired)
		require.Equal(t, 7, gate.used)
		require.False(t, gate.guarded)
	}
}

func TestRevisionPreparationSealBudget(t *testing.T) {
	t.Parallel()
	for _, reads := range []int{0, 1, 5} {
		for _, mutations := range []int{0, 1, 7} {
			gate := preparationTestGate(100)
			gate.used += reads
			gate.preparation.reads = reads
			gate.preparation.observations = make([]RevisionReadObservation, reads)
			plan := &commitPlan{statements: make([]commitStatement, mutations)}
			require.NoError(t, gate.sealPreparation(plan))
			want := 7 + reads + 2 + reads + mutations + 1
			require.Equal(t, want, gate.limits.MaxStatements)
			require.Len(t, plan.validations, reads)
			require.Nil(t, gate.preparation.observations)
			require.False(t, gate.guarded)
			require.ErrorIs(t, gate.sealPreparation(plan), backend.ErrRevisionPlanRequired)
		}
	}
	gate := preparationTestGate(1)
	gate.used = math.MaxInt
	require.ErrorIs(t, gate.sealPreparation(&commitPlan{}), backend.ErrRevisionLimit)
	require.True(t, gate.preparation.sealed)
}

type preparationTestTx struct {
	pgx.Tx
	queries                           int
	values                            [][][]byte
	err                               error
	stale                             bool
	guardArgs                         []any
	commits, rollbacks, guards, sends int
	validationBatches                 int
}

func (t *preparationTestTx) Exec(_ context.Context, _ string, args ...any) (pgconn.CommandTag, error) {
	t.guards++
	t.guardArgs = slices.Clone(args)
	if t.stale {
		return pgconn.NewCommandTag("UPDATE 0"), nil
	}
	return pgconn.NewCommandTag("UPDATE 1"), nil
}

func TestRevisionPreparationEmptyAlwaysFenced(t *testing.T) {
	t.Parallel()
	for _, stale := range []bool{false, true} {
		for _, req := range []*backend.CommitBatchRequest{nil, {}} {
			raw := &preparationTestTx{stale: stale}
			gate := preparationTestGate(0)
			gate.Tx, gate.conn = raw, revisionPoolConnection{&pgxpool.Conn{}}
			gate.token = backend.RevisionToken{Epoch: 7, Owner: "retained"}
			tx := &Transaction{tx: gate, fenced: gate, ctx: context.Background()}
			result, err := tx.CommitBatch(context.Background(), req)
			require.Equal(t, 10, gate.limits.MaxStatements)
			require.Equal(t, []any{int64(7), "retained"}, raw.guardArgs)
			require.Equal(t, 1, raw.guards)
			require.Zero(t, raw.queries)
			require.Zero(t, raw.sends)
			if stale {
				require.ErrorIs(t, err, backend.ErrRevisionAdmissionClosed)
				var outcome *backend.RevisionOutcomeError
				require.ErrorAs(t, err, &outcome)
				require.Equal(t, backend.RevisionOutcomeAborted, outcome.Outcome)
				require.Equal(t, backend.RevisionOutcomeAborted, tx.TransactionOutcome())
				require.Nil(t, result)
				require.Zero(t, raw.commits)
				require.Equal(t, 1, raw.rollbacks)
			} else {
				require.NoError(t, err)
				require.NotNil(t, result)
				require.Equal(t, 10, gate.used)
				require.Equal(t, 1, raw.commits)
				require.Equal(t, backend.RevisionOutcomeCommitted, tx.TransactionOutcome())
			}
		}
	}
}
func (t *preparationTestTx) QueryRow(context.Context, string, ...any) pgx.Row {
	return planTestRow(func(dest ...any) error { *dest[0].(*int64) = 0; *dest[1].(*int64) = 100; return nil })
}
func (t *preparationTestTx) Commit(context.Context) error   { t.commits++; return nil }
func (t *preparationTestTx) Rollback(context.Context) error { t.rollbacks++; return nil }

// SendBatch replays a pipelined guard/validation batch through Exec, Query and
// QueryRow in order, so the counters mean the same as for sequential calls.
// Any other batch is a mutation batch, which these tests count in sends.
func (t *preparationTestTx) SendBatch(ctx context.Context, b *pgx.Batch) pgx.BatchResults {
	for _, q := range b.QueuedQueries {
		if !strings.Contains(q.SQL, "SET counter=") && revisionStatementMutates(q.SQL) {
			t.sends++
			return revisionBatchError{errors.New("unexpected mutation batch")}
		}
	}
	t.validationBatches++
	return &replayBatchResults{ctx: ctx, tx: t, queued: b.QueuedQueries}
}

type replayBatchResults struct {
	ctx    context.Context
	tx     *preparationTestTx
	queued []*pgx.QueuedQuery
}

func (r *replayBatchResults) pop() *pgx.QueuedQuery {
	q := r.queued[0]
	r.queued = r.queued[1:]
	return q
}
func (r *replayBatchResults) Exec() (pgconn.CommandTag, error) {
	q := r.pop()
	return r.tx.Exec(r.ctx, q.SQL, q.Arguments...)
}
func (r *replayBatchResults) Query() (pgx.Rows, error) {
	q := r.pop()
	return r.tx.Query(r.ctx, q.SQL, q.Arguments...)
}
func (r *replayBatchResults) QueryRow() pgx.Row {
	q := r.pop()
	return r.tx.QueryRow(r.ctx, q.SQL, q.Arguments...)
}
func (r *replayBatchResults) Close() error { return nil }

func (t *preparationTestTx) Query(context.Context, string, ...any) (pgx.Rows, error) {
	t.queries++
	if t.err != nil {
		return nil, t.err
	}
	return &preparationRows{fields: []pgconn.FieldDescription{{DataTypeOID: pgtype.ByteaOID, Format: pgx.BinaryFormatCode}}, types: pgtype.NewMap(), rows: t.values}, nil
}

func TestRevisionPreparationFrozenEvidence(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for _, change := range []string{"same", "reorder", "value", "missing", "phantom", "null"} {
		t.Run(change, func(t *testing.T) {
			t.Parallel()
			raw := &preparationTestTx{values: [][][]byte{{[]byte("first")}, {[]byte("second")}}}
			gate := preparationTestGate(1)
			gate.Tx = raw
			keys := byteaArray{[]byte("key"), nil, {}}
			rows, err := gate.Query(ctx, "SELECT value FROM kv_latest WHERE key=ANY($1)", keys)
			require.NoError(t, err)
			require.True(t, rows.Next())
			var value []byte
			require.NoError(t, rows.Scan(&value))
			value[0] = 'x'
			keys[0][0] = 'x'
			rows.Close() // Full evidence already includes the unconsumed second row.
			plan := &commitPlan{}
			require.NoError(t, gate.sealPreparation(plan))
			require.Equal(t, byteaArray{[]byte("key"), nil, {}}, plan.validations[0].args[0])
			require.Len(t, plan.validations[0].rows, 2)
			switch change {
			case "reorder":
				slices.Reverse(raw.values)
			case "value":
				raw.values[0][0] = []byte("new")
			case "missing":
				raw.values = raw.values[:1]
			case "phantom":
				raw.values = append(raw.values, [][]byte{[]byte("third")})
			case "null":
				raw.values[0][0] = nil
			}
			gate.guarded = true // Validation tests isolate the two already-validated guard executions.
			gate.used += 2
			err = gate.validatePreparation(ctx, plan)
			if change == "same" || change == "reorder" {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, backend.ErrRevisionPreparationChanged)
			}
			require.Equal(t, 2, raw.queries)
		})
	}
}

func TestRevisionPreparationNullEmptyAndErrors(t *testing.T) {
	t.Parallel()
	require.NotEqual(t, preparationRowKey([][]byte{nil}), preparationRowKey([][]byte{{}}))
	require.NotEqual(t, preparationRowKey([][]byte{[]byte("ab"), []byte("c")}), preparationRowKey([][]byte{[]byte("a"), []byte("bc")}))
	gate := preparationTestGate(1)
	failure := errors.New("read failed")
	gate.Tx = &preparationTestTx{err: failure}
	_, err := gate.Query(context.Background(), "SELECT key FROM kv_latest")
	require.ErrorIs(t, err, failure)
	require.ErrorIs(t, gate.sealPreparation(&commitPlan{}), failure)
	require.Empty(t, gate.preparation.observations)
	gate = preparationTestGate(1)
	gate.Tx = &preparationTestTx{}
	var value []byte
	err = gate.QueryRow(context.Background(), "SELECT key FROM kv_latest").Scan(&value)
	require.ErrorIs(t, err, pgx.ErrNoRows)
	require.NoError(t, gate.failure)
	require.Len(t, gate.preparation.observations, 1)
	_, err = clonePreparationArgs([]any{map[string]string{}})
	require.ErrorIs(t, err, backend.ErrRevisionPlanRequired)
}

func TestRevisionPreparationCommitOrderingAndOutcome(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"empty", "unchanged", "changed", "mutation-changed", "wrong-token", "read-failed"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			raw := &preparationTestTx{values: [][][]byte{{[]byte("original")}}}
			gate := preparationTestGate(1)
			gate.Tx, gate.conn = raw, revisionPoolConnection{&pgxpool.Conn{}}
			gate.token = backend.RevisionToken{Epoch: 1, Owner: "owner"}
			tx := &Transaction{tx: gate, fenced: gate, ctx: ctx}
			if mode != "empty" && mode != "wrong-token" {
				rows, err := gate.Query(ctx, "SELECT key FROM kv_latest")
				require.NoError(t, err)
				rows.Close()
			}
			var req *backend.CommitBatchRequest
			if mode == "changed" || mode == "mutation-changed" {
				raw.values = nil
			}
			if mode == "mutation-changed" || mode == "wrong-token" {
				req = &backend.CommitBatchRequest{RevisionToken: gate.token, LeaseGrants: []backend.LeaseGrant{{LeaseID: 1}}}
				if mode == "wrong-token" {
					req.RevisionToken.Epoch++
				}
			}
			if mode == "read-failed" {
				raw.err = errors.New("validation read failed")
			}
			result, err := tx.CommitBatch(ctx, req)
			if mode == "empty" || mode == "unchanged" {
				require.NoError(t, err)
				require.NotNil(t, result)
				require.Equal(t, 1, raw.commits)
				require.Equal(t, backend.RevisionOutcomeCommitted, tx.TransactionOutcome())
				require.Equal(t, gate.limits.MaxStatements, gate.used)
			} else {
				require.Error(t, err)
				require.Nil(t, result)
				var outcome *backend.RevisionOutcomeError
				require.ErrorAs(t, err, &outcome)
				require.Equal(t, backend.RevisionOutcomeAborted, outcome.Outcome)
				require.Equal(t, backend.RevisionOutcomeAborted, tx.TransactionOutcome())
				require.Zero(t, raw.commits)
				require.Equal(t, 1, raw.rollbacks)
				if mode == "changed" || mode == "mutation-changed" {
					require.ErrorIs(t, err, backend.ErrRevisionPreparationChanged)
				}
			}
			require.Zero(t, raw.sends, "validation must finish before mutation batch is even sent")
			wantGuards := 1
			if mode == "wrong-token" {
				wantGuards = 0
			}
			require.Equal(t, wantGuards, raw.guards)
			require.Equal(t, wantGuards, raw.validationBatches, "guard and validation reads share one round trip")
		})
	}
}
