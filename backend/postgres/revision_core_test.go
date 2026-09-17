// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"
)

func TestRevisionCommitOutcome(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name string
		err  error
		want backend.TransactionOutcome
	}{
		{"transport", errors.New("connection lost"), backend.RevisionOutcomeUnknown},
		{"deadline", context.DeadlineExceeded, backend.RevisionOutcomeUnknown},
		{"rollback", pgx.ErrTxCommitRollback, backend.RevisionOutcomeAborted},
		{"serialization", &pgconn.PgError{Code: "40001"}, backend.RevisionOutcomeAborted},
		{"fatal", &pgconn.PgError{Code: "57P01"}, backend.RevisionOutcomeUnknown},
		{"completion unknown", &pgconn.PgError{Code: "40003"}, backend.RevisionOutcomeUnknown},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			err := revisionCommitError(tt.err)
			var outcome *backend.RevisionOutcomeError
			require.ErrorAs(t, err, &outcome)
			require.Equal(t, tt.want, outcome.Outcome)
			require.ErrorIs(t, err, tt.err)
		})
	}
	require.NoError(t, revisionCommitError(nil))
}

func TestRevisionBudgetPoisonsTransaction(t *testing.T) {
	t.Parallel()
	tx := &revisionTx{limits: backend.RevisionExecutionLimits{MaxStatements: 2, StatementTimeout: time.Second, IdleTimeout: time.Second}}
	require.NoError(t, tx.charge(2))
	require.ErrorIs(t, tx.charge(1), backend.ErrRevisionLimit)
	require.ErrorIs(t, tx.charge(0), backend.ErrRevisionLimit)
	require.ErrorIs(t, tx.guard(context.Background()), backend.ErrRevisionLimit)
	require.Equal(t, 2, tx.used)
}

func TestRevisionCommitPlanFreezesToken(t *testing.T) {
	t.Parallel()
	token := backend.RevisionToken{Epoch: 7, Owner: "incarnation"}
	req := &backend.CommitBatchRequest{RevisionToken: token, LeaseKeepalives: []int64{1}}
	plan, err := buildCommitPlan(req, true)
	require.NoError(t, err)
	req.RevisionToken = backend.RevisionToken{Epoch: 8, Owner: "other"}
	require.Equal(t, token, plan.revisionToken)
	require.Len(t, plan.statements, 1)
}

func TestParseRevisionTimeout(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		value string
		want  time.Duration
	}{
		{"1000", time.Second}, {"1s", time.Second}, {"100ms", 100 * time.Millisecond}, {"1min", time.Minute}, {"1h", time.Hour}, {"1d", 24 * time.Hour},
	} {
		t.Run(tt.value, func(t *testing.T) {
			t.Parallel()
			got, err := parseRevisionTimeout(tt.value)
			require.NoError(t, err)
			require.Equal(t, tt.want, got)
		})
	}
	_, err := parseRevisionTimeout("9223372036854775807d")
	require.Error(t, err)
}

func TestRevisionOperationPreflight(t *testing.T) {
	t.Parallel()
	for _, guarded := range []bool{false, true} {
		for _, statements := range []int{0, 1, 2, 3, 100} {
			for _, short := range []bool{false, true} {
				limits := coreTestLimits()
				overhead := 1
				if !guarded {
					overhead += 2
				}
				limits.MaxStatements = 7 + statements + overhead
				if short {
					limits.MaxStatements--
				}
				tx := &revisionTx{used: 7, limits: limits, guarded: guarded}
				err := tx.preflight(statements, true)
				if short {
					require.ErrorIs(t, err, backend.ErrRevisionLimit)
					require.ErrorIs(t, tx.preflight(0, false), backend.ErrRevisionLimit)
				} else {
					require.NoError(t, err)
				}
				require.Equal(t, 7, tx.used, "preflight must not charge execution")
			}
		}
	}
}

func TestRevisionInsufficientBudgetNeverGuards(t *testing.T) {
	t.Parallel()
	token := backend.RevisionToken{Epoch: 1, Owner: "owner"}
	for _, tt := range []struct {
		name       string
		req        *backend.CommitBatchRequest
		statements int
	}{
		{"event", &backend.CommitBatchRequest{RevisionToken: token, Events: []backend.EventWrite{{Revision: 1}}}, 1},
		{"tracked event", &backend.CommitBatchRequest{RevisionToken: token, TrackLiveTransitions: true, Events: []backend.EventWrite{{Revision: 1}}}, 1},
		{"lease only", &backend.CommitBatchRequest{RevisionToken: token, LeaseGrants: []backend.LeaseGrant{{LeaseID: 1, TTLSeconds: 30}}}, 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			limits := coreTestLimits()
			limits.MaxStatements = 7 + 2 + tt.statements               // one short of COMMIT
			gate := &revisionTx{used: 7, limits: limits, token: token} // nil Tx panics if a guard is attempted
			raw := &planTestTx{t: t}
			tx := &Transaction{tx: raw, fenced: gate}
			_, err := tx.CommitBatch(context.Background(), tt.req)
			require.ErrorIs(t, err, backend.ErrRevisionLimit)
			require.False(t, gate.guarded)
			require.Equal(t, 7, gate.used)
			require.Zero(t, raw.sends)
			require.Zero(t, raw.commits)
			require.Equal(t, 1, raw.rollbacks)
		})
	}
	for _, lease := range []int64{0, 1} {
		statements := 2
		if lease != 0 {
			statements++
		}
		limits := coreTestLimits()
		limits.MaxStatements = 7 + 2 + statements
		for _, put := range []bool{false, true} {
			gate := &revisionTx{used: 7, limits: limits, token: token}
			tx := &Transaction{tx: gate, fenced: gate}
			var err error
			if put {
				_, err = tx.PutEvent(context.Background(), 1, nil, nil, lease, 1, 1, 1)
			} else {
				_, err = tx.DeleteEvent(context.Background(), 1, nil, 1, 1, 1, lease)
			}
			require.ErrorIs(t, err, backend.ErrRevisionLimit)
			require.False(t, gate.guarded)
			require.Equal(t, 7, gate.used)
		}
	}
	limits := coreTestLimits()
	limits.MaxStatements = 10
	gate := &revisionTx{used: 7, limits: limits, token: token}
	tx := &Transaction{tx: gate, fenced: gate}
	require.ErrorIs(t, tx.GrantLease(context.Background(), 1, 30), backend.ErrRevisionLimit)
	require.False(t, gate.guarded)
}

func TestRevisionControlBudget(t *testing.T) {
	t.Parallel()
	for _, statements := range []int{1, 2, 3, 8, 13} {
		limits := coreTestLimits()
		limits.MaxStatements = 8 + statements
		require.NoError(t, revisionControlBudget(limits, statements))
		limits.MaxStatements--
		require.ErrorIs(t, revisionControlBudget(limits, statements), backend.ErrRevisionLimit)
		c := &RevisionCoordinator{limits: limits} // nil pool proves rejection precedes acquisition/BEGIN
		_, err := c.begin(context.Background(), statements)
		require.ErrorIs(t, err, backend.ErrRevisionLimit)
	}
}

func TestRevisionSingleton(t *testing.T) {
	t.Parallel()
	for _, tag := range []string{"UPDATE 0", "UPDATE 2", "INSERT 0 0", "DELETE 0"} {
		require.ErrorIs(t, revisionSingleton(pgconn.NewCommandTag(tag), nil), backend.ErrSchemaIncomplete)
	}
	require.NoError(t, revisionSingleton(pgconn.NewCommandTag("UPDATE 1"), nil))
	require.ErrorIs(t, revisionSingleton(pgconn.CommandTag{}, context.Canceled), context.Canceled)
}

func TestRevisionFencedPlanOmitsOnlyAdvisoryLock(t *testing.T) {
	t.Parallel()
	for _, token := range []backend.RevisionToken{{}, {Epoch: 1, Owner: "owner"}} {
		req := planTestRequest(true)
		req.RevisionToken = token
		legacy, err := buildCommitPlan(req, false)
		require.NoError(t, err)
		fenced, err := buildCommitPlan(req, true)
		require.NoError(t, err)
		var expected []commitStatement
		locks := 0
		for _, statement := range legacy.statements {
			if strings.Contains(statement.query, "pg_advisory_xact_lock") {
				locks++
				continue
			}
			expected = append(expected, statement)
		}
		require.Equal(t, len(req.Events), locks)
		for i := range expected {
			if expected[i].errorContext == "lease expiry delete failed" {
				expected[i].resultKind = commitRequireOne
			}
		}
		require.Equal(t, expected, fenced.statements, "mutation SQL is unchanged; fenced expiry requires one affected row")
		require.Equal(t, legacy.revisions, fenced.revisions)
		require.Equal(t, legacy.maxRevision, fenced.maxRevision)
		require.Equal(t, legacy.logicalBytes, fenced.logicalBytes)
	}
	req := &backend.CommitBatchRequest{TrackLiveTransitions: true, Events: []backend.EventWrite{{Revision: 1, Key: []byte("k")}}}
	plan, err := buildCommitPlan(req, true)
	require.NoError(t, err)
	require.Len(t, plan.statements, 1)
	require.Equal(t, commitTransition, plan.statements[0].resultKind)
	for _, budget := range []int{10, 11} {
		limits := coreTestLimits()
		limits.MaxStatements = budget
		gate := &revisionTx{used: 7, limits: limits}
		err := gate.preflight(len(plan.statements), true)
		if budget == 10 {
			require.ErrorIs(t, err, backend.ErrRevisionLimit)
		} else {
			require.NoError(t, err)
		}
		require.False(t, gate.guarded)
		require.Equal(t, 7, gate.used)
	}
}

func TestRevisionDiagnosticErrorRedaction(t *testing.T) {
	t.Parallel()
	err := &pgconn.PgError{Code: "42703", Message: "invalid column containing a secret", Detail: "secret DSN"}
	require.Equal(t, "sqlstate=42703 category=invalid-column", revisionDiagnosticError(err))
	require.Equal(t, "non-server-error", revisionDiagnosticError(errors.New("secret connection string")))
}
