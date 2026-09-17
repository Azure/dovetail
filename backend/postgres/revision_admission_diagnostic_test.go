// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"
)

// Diagnostic only: the candidate stays in this file. Each pair runs on a fresh
// physical connection after committed fixture changes, using the same cached
// statement mode and autocommit prelude as production. No savepoint/transaction
// surrounds the probes. Offline bootstrap now refreshes cached catalog sessions;
// both shapes must agree afterward on every engine. Historical failures of both
// shapes do not justify adopting the candidate in production.
func TestRevisionCoreAdmissionQueryShapes(t *testing.T) {
	b, c, pool, _ := newRevisionCoreFixture(t)
	_, reservation := coreTestActivate(t, c, "diagnostic-owner")
	ctx := coreTestContext(t)
	flavor, _ := detectPGFlavor(ctx, pool)
	require.NotEqual(t, PGFlavorUnknown, flavor, "engine identity must be established")
	oldQuery := revisionAdmissionQuery(c.schema)
	newQuery := `SELECT EXISTS (
		SELECT 1 FROM ` + c.table("revision_admission") + ` a
		JOIN ` + c.table("cluster_leader") + ` l ON l.id=a.id
		WHERE a.id AND a.epoch=$1 AND a.owner=$2 AND a.open AND l.ready
		AND l.epoch=a.epoch AND l.claim_id=a.claim_id AND l.instance_id=a.claim_owner
	)`

	// Preserve every column, not only the predicates being varied. Restoration
	// commits after each case, including assertion failure, before another starts.
	var admission struct {
		id         bool
		epoch      int64
		owner      string
		open       bool
		claimID    int64
		claimOwner string
	}
	var leader struct {
		id                  bool
		owner, address      string
		acquired, heartbeat time.Time
		claimID             int64
		ready               bool
		epoch               int64
	}
	require.NoError(t, pool.QueryRow(ctx, `SELECT id,epoch,owner,open,claim_id,claim_owner FROM `+c.table("revision_admission")).Scan(
		&admission.id, &admission.epoch, &admission.owner, &admission.open, &admission.claimID, &admission.claimOwner))
	require.NoError(t, pool.QueryRow(ctx, `SELECT id,instance_id,grpc_address,acquired_at,heartbeat_at,claim_id,ready,epoch FROM `+c.table("cluster_leader")).Scan(
		&leader.id, &leader.owner, &leader.address, &leader.acquired, &leader.heartbeat, &leader.claimID, &leader.ready, &leader.epoch))
	baseline := revisionCoreMetadata(t, ctx, pool, c)

	// The fixture refreshed backend and control pools before claiming leadership.
	// Corroborate the unchanged query through the complete production API.
	actual, beginErr := b.BeginFenced(ctx, reservation.Token, coreTestLimits())
	coreTestCleanupTxn(t, actual)
	if actual != nil {
		require.NoError(t, actual.Rollback())
	}
	t.Logf("engine=%s offline_refresh=completed production_begin=%s", flavor, revisionDiagnosticError(beginErr))
	require.Equal(t, "ok", revisionDiagnosticError(beginErr))

	for _, tt := range []struct {
		name, mutation string
		want           bool
	}{
		{"ready", "", true},
		{"admission closed", `UPDATE revision_admission SET open=false`, false},
		{"leader not ready", `UPDATE cluster_leader SET ready=false`, false},
		{"admission epoch", `UPDATE revision_admission SET epoch=epoch+1`, false},
		{"admission owner", `UPDATE revision_admission SET owner='wrong-owner'`, false},
		{"leader epoch", `UPDATE cluster_leader SET epoch=epoch+1`, false},
		{"admission claim id", `UPDATE revision_admission SET claim_id=claim_id+1`, false},
		{"leader claim id", `UPDATE cluster_leader SET claim_id=claim_id+1`, false},
		{"claim owner", `UPDATE revision_admission SET claim_owner='wrong-owner'`, false},
		{"leader owner", `UPDATE cluster_leader SET instance_id='wrong-owner'`, false},
		{"missing admission", `DELETE FROM revision_admission`, false},
		{"missing leader", `DELETE FROM cluster_leader`, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			caseCtx := coreTestContext(t)
			defer func() {
				restoreCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
				defer cancel()
				tx, err := pool.BeginTx(restoreCtx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
				if tx != nil {
					defer rollbackWithTimeout(tx)
				}
				require.NoError(t, err)
				_, err = tx.Exec(restoreCtx, `DELETE FROM `+c.table("revision_admission"))
				require.NoError(t, err)
				_, err = tx.Exec(restoreCtx, `INSERT INTO `+c.table("revision_admission")+` (id,epoch,owner,open,claim_id,claim_owner) VALUES($1,$2,$3,$4,$5,$6)`,
					admission.id, admission.epoch, admission.owner, admission.open, admission.claimID, admission.claimOwner)
				require.NoError(t, err)
				_, err = tx.Exec(restoreCtx, `DELETE FROM `+c.table("cluster_leader"))
				require.NoError(t, err)
				_, err = tx.Exec(restoreCtx, `INSERT INTO `+c.table("cluster_leader")+` (id,instance_id,grpc_address,acquired_at,heartbeat_at,claim_id,ready,epoch) VALUES($1,$2,$3,$4,$5,$6,$7,$8)`,
					leader.id, leader.owner, leader.address, leader.acquired, leader.heartbeat, leader.claimID, leader.ready, leader.epoch)
				require.NoError(t, err)
				require.NoError(t, tx.Commit(restoreCtx))
				require.Equal(t, baseline, revisionCoreMetadata(t, restoreCtx, pool, c), "restore complete committed fixture state")
			}()
			if tt.mutation != "" {
				tx, err := pool.BeginTx(caseCtx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
				if tx != nil {
					defer rollbackWithTimeout(tx)
				}
				require.NoError(t, err)
				_, err = tx.Exec(caseCtx, tt.mutation)
				require.NoError(t, err)
				require.NoError(t, tx.Commit(caseCtx))
			}
			var prelude []revisionDiagnosticTraceEntry
			for _, order := range []string{"old-candidate", "candidate-old"} {
				t.Run(order, func(t *testing.T) {
					pairCtx := coreTestContext(t)
					config := pool.Config().ConnConfig.Copy()
					// Do not silently change execution/cache settings to make a probe pass.
					require.Equal(t, pgx.QueryExecModeCacheStatement, config.DefaultQueryExecMode)
					require.Equal(t, 512, config.StatementCacheCapacity, "pgx default statement cache")
					require.Equal(t, 512, config.DescriptionCacheCapacity, "pgx default description cache")
					tracer := &revisionDiagnosticTracer{t: t}
					config.Tracer = tracer
					conn, err := pgx.ConnectConfig(pairCtx, config)
					if conn != nil {
						defer func() {
							closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
							defer cancel()
							assert.NoError(t, conn.Close(closeCtx))
						}()
					}
					require.True(t, err == nil, "fresh physical diagnostic connection failed; details suppressed")
					require.Equal(t, byte('I'), conn.PgConn().TxStatus())
					// The identical production namespace prelude runs before either order.
					resolved, active, err := resolveRevisionSchema(pairCtx, conn, "")
					require.NoError(t, err)
					require.True(t, active)
					require.Equal(t, c.schema, resolved)
					require.Equal(t, byte('I'), conn.PgConn().TxStatus())
					require.Len(t, tracer.entries, 1)
					if prelude == nil {
						prelude = append([]revisionDiagnosticTraceEntry(nil), tracer.entries...)
					} else {
						require.Equal(t, prelude, tracer.entries, "both physical connections must execute identical prelude")
					}
					shapes := []string{"old", "candidate"}
					if order == "candidate-old" {
						shapes = []string{"candidate", "old"}
					}
					for _, shape := range shapes {
						require.Equal(t, byte('I'), conn.PgConn().TxStatus(), "probe must start in autocommit")
						before := len(tracer.entries)
						var value bool
						var rawErr, decision error
						if shape == "old" {
							capture := &revisionDiagnosticAdmissionConn{Conn: conn, expectedSQL: oldQuery, t: t}
							decision = executeRevisionAdmission(pairCtx, capture, resolved, reservation.Token)
							value, rawErr = capture.value, capture.rawErr
						} else {
							rawErr = conn.QueryRow(pairCtx, newQuery, reservation.Token.Epoch, reservation.Token.Owner).Scan(&value)
							decision = rawErr
							if rawErr == nil && !value {
								decision = backend.ErrRevisionAdmissionClosed
							}
						}
						require.Equal(t, byte('I'), conn.PgConn().TxStatus(), "probe must finish in autocommit even on error")
						require.Len(t, tracer.entries, before+1, "exactly one query per probe, no BEGIN/savepoint")
						expectedSQL := newQuery
						if shape == "old" {
							expectedSQL = oldQuery
						}
						require.True(t, tracer.entries[before].sql == expectedSQL, "executed SQL must match builder bytes exactly")
						require.Equal(t, []string{"int64", "string"}, tracer.entries[before].parameterTypes)
						t.Logf("engine=%s case=%s order=%s shape=%s server_bool=%t raw_no_rows=%t raw=%s decision=%s", flavor, tt.name, order, shape, value, errors.Is(rawErr, pgx.ErrNoRows), revisionDiagnosticError(rawErr), revisionDiagnosticError(decision))
						wantDecision := "admission-closed"
						if tt.want {
							wantDecision = "ok"
						}
						if shape == "candidate" {
							assert.Equal(t, "ok", revisionDiagnosticError(rawErr), "candidate must return one boolean row")
							assert.Equal(t, tt.want, value)
							assert.Equal(t, wantDecision, revisionDiagnosticError(decision))
						} else {
							assert.Equal(t, wantDecision, revisionDiagnosticError(decision), "OLD and candidate must have the same normalized admission decision")
							assert.Equal(t, tt.want, value)
						}
					}
				})
			}
		})
	}
	require.Equal(t, baseline, revisionCoreMetadata(t, ctx, pool, c))
}

type revisionDiagnosticTraceEntry struct {
	sql            string
	parameterTypes []string
}

type revisionDiagnosticTracer struct {
	t       *testing.T
	entries []revisionDiagnosticTraceEntry
}

func (tr *revisionDiagnosticTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	entry := revisionDiagnosticTraceEntry{sql: data.SQL}
	for _, arg := range data.Args {
		entry.parameterTypes = append(entry.parameterTypes, fmt.Sprintf("%T", arg))
	}
	tr.entries = append(tr.entries, entry)
	tr.t.Logf("query_sha256=%x sql_bytes=%d parameter_types=%v", sha256.Sum256([]byte(data.SQL)), len(data.SQL), entry.parameterTypes)
	return ctx
}

func (*revisionDiagnosticTracer) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

// Capture raw Scan results while running the actual production executor and
// its ErrNoRows/false/error normalization, without duplicating OLD SQL.
type revisionDiagnosticAdmissionConn struct {
	*pgx.Conn
	t           *testing.T
	expectedSQL string
	value       bool
	rawErr      error
}

func (c *revisionDiagnosticAdmissionConn) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	require.True(c.t, sql == c.expectedSQL, "production executor must send exact revisionAdmissionQuery bytes")
	return revisionDiagnosticAdmissionRow{Row: c.Conn.QueryRow(ctx, sql, args...), capture: c}
}

type revisionDiagnosticAdmissionRow struct {
	pgx.Row
	capture *revisionDiagnosticAdmissionConn
}

func (r revisionDiagnosticAdmissionRow) Scan(dest ...any) error {
	r.capture.rawErr = r.Row.Scan(dest...)
	r.capture.value = *(dest[0].(*bool))
	return r.capture.rawErr
}

func revisionDiagnosticSQLState(err error) string {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code
	}
	return ""
}

func TestRevisionAdmissionExecutorPreservesDecisions(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name            string
		value           bool
		rawErr, wantErr error
	}{
		{name: "ready", value: true},
		{name: "false", wantErr: backend.ErrRevisionAdmissionClosed},
		{name: "missing row", rawErr: pgx.ErrNoRows, wantErr: backend.ErrRevisionAdmissionClosed},
		{name: "server failure", rawErr: &pgconn.PgError{Code: "XX000"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			token := backend.RevisionToken{Epoch: 1, Owner: "owner"}
			q := &revisionDiagnosticExecutorStub{t: t, token: token, value: tt.value, err: tt.rawErr}
			err := executeRevisionAdmission(t.Context(), q, "fixture", token)
			if tt.name == "server failure" {
				require.ErrorIs(t, err, tt.rawErr)
				require.True(t, strings.HasPrefix(err.Error(), "revision admission:"))
			} else if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, 1, q.calls)
		})
	}
}

type revisionDiagnosticExecutorStub struct {
	t     *testing.T
	token backend.RevisionToken
	value bool
	err   error
	calls int
}

func (q *revisionDiagnosticExecutorStub) QueryRow(_ context.Context, sql string, args ...any) pgx.Row {
	q.calls++
	require.Equal(q.t, revisionAdmissionQuery("fixture"), sql)
	require.Equal(q.t, []any{q.token.Epoch, q.token.Owner}, args)
	return q
}

func (q *revisionDiagnosticExecutorStub) Scan(dest ...any) error {
	if q.err == nil {
		*(dest[0].(*bool)) = q.value
	}
	return q.err
}

// Log only normalized categories, never raw server messages, details, or DSNs.
func revisionDiagnosticError(err error) string {
	if err == nil {
		return "ok"
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		category := "server-error"
		message := strings.ToLower(pgErr.Message)
		if strings.Contains(message, "column") && (strings.Contains(message, "invalid") || strings.Contains(message, "does not exist") || strings.Contains(message, "not found")) {
			category = "invalid-column"
		}
		return "sqlstate=" + pgErr.Code + " category=" + category
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return "no-rows"
	}
	if errors.Is(err, backend.ErrRevisionAdmissionClosed) {
		return "admission-closed"
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "deadline"
	}
	return "non-server-error"
}
