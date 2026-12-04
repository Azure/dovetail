// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package revisionfence

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"testing"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"
)

func TestRevisionFenceContract(t *testing.T) {
	cfg := configurationFromEnv(t)
	// Deliberately serial: four dedicated sessions per case, bounded external
	// database load, and no goroutine/client cancellation used as recovery proof.
	tests := []struct {
		name string
		run  func(*fixture)
	}{
		{"LateToken", func(f *fixture) { lateToken(f, false) }},
		{"LateTokenTransactionAlreadyBegun", func(f *fixture) { lateToken(f, true) }},
		{"RetainedGuardMutationStaged", func(f *fixture) { retainedGuard(f, true) }},
		{"RetainedGuardMutationDelayed", func(f *fixture) { retainedGuard(f, false) }},
		{"HeartbeatIndependent", heartbeatIndependent},
		{"AbandonedWriterIdleTimeout", abandonedWriter},
		{"StatementTimeoutWithGuard", statementTimeoutWithGuard},
	}
	for _, mode := range []string{"shared", "real_update"} {
		t.Run(mode, func(t *testing.T) {
			for _, policy := range []string{"default", "read_committed"} {
				t.Run(policy, func(t *testing.T) {
					unsupported := false
					t.Run("Capability", func(t *testing.T) {
						f := newFixture(t, cfg, mode, policy)
						tx := f.begin(f.old)
						accepted, err := f.guard(tx, 1, "old")
						if mode == "shared" && optionalShareUnsupported(cfg.engine, err) {
							f.rollback(tx)
							unsupported = true
							t.Skipf("UNSUPPORTED engine=%s guard=shared SQLSTATE=0A000; required real_update remains enabled", cfg.engine)
						}
						f.must(err, "guard capability probe")
						require.True(t, accepted, "capability probe must capture initial token")
						f.rollback(tx)
						t.Log("guard accepted; capability alone is NOT a safety qualification")
					})
					for _, test := range tests {
						t.Run(test.name, func(t *testing.T) {
							if unsupported {
								t.Skip("UNSUPPORTED optional shared guard; see separate Capability probe")
							}
							f := newFixture(t, cfg, mode, policy)
							test.run(f)
							f.passed()
						})
					}
				})
			}
		})
	}
}

func lateToken(f *fixture, beginBefore bool) {
	var old pgx.Tx
	if beginBefore {
		old = f.begin(f.old)
	}
	f.must(f.takeoverAttempt(f.begin(f.takeover)), "commit takeover before late old guard")
	f.observe(0)
	if !beginBefore {
		old = f.begin(f.old)
	}
	accepted, err := f.guard(old, 1, "old")
	if err != nil {
		require.Equal(f.t, "40001", sqlState(err), "INDETERMINATE: late guard must reject token or definitively serialize-abort; %v", safeError(err))
		f.rollback(old)
	} else if !accepted {
		// A rejected token must not even attempt mutation-table DML.
		f.rollback(old)
	} else {
		// Do not repair a stale accepted token with a fresh read. Exercise the
		// promised transaction fence, including its commit-time validation.
		f.t.Log("late guard unexpectedly accepted old token; testing commit without revalidation")
		writeErr := f.mutation(old, "old-distinct-key", 1, "old")
		commitErr := f.commit(old)
		requireOldAborted(f, writeErr, commitErr)
	}
	f.newWriter(0)
}

func requireOldAborted(f *fixture, writeErr, commitErr error) {
	f.t.Helper()
	if commitErr == nil {
		f.t.Fatal("UNSAFE: old mutation committed after takeover without a fresh guard")
	}
	// A transport failure, deadline, or ambiguous Commit is never safety proof.
	if writeErr != nil {
		require.Contains(f.t, []string{"40001", "25P02"}, sqlState(writeErr), "INDETERMINATE: old write failure; %v", safeError(writeErr))
	}
	require.True(f.t, sqlState(commitErr) == "40001" || sqlState(commitErr) == "25P02" || errors.Is(commitErr, pgx.ErrTxCommitRollback), "INDETERMINATE: old commit not definitively aborted; %v", safeError(commitErr))
	f.observe(0)
}

func retainedGuard(f *fixture, staged bool) {
	old := f.begin(f.old)
	f.requireGuard(old, 1, "old")
	if staged {
		f.must(f.mutation(old, "old-distinct-key", 1, "old"), "stage old mutation before takeover")
	}
	takeover := f.begin(f.takeover)
	started := time.Now()
	err := f.takeoverAttempt(takeover)
	f.t.Logf("takeover_while_guard_held elapsed=%s SQLSTATE=%s committed=%t", time.Since(started), sqlState(err), err == nil)
	if err == nil {
		// Finish the old transaction before observer reads can wait on its intents.
		var writeErr error
		if !staged {
			writeErr = f.mutation(old, "old-distinct-key", 1, "old")
		}
		requireOldAborted(f, writeErr, f.commit(old))
		f.newWriter(0)
		return
	}
	// 57014 is only statement cancellation, not proof of lock-timeout fencing.
	require.Contains(f.t, []string{"55P03", "40001"}, sqlState(err), "INDETERMINATE: takeover requires lock timeout or serialization failure; %v", safeError(err))
	f.rollback(takeover)
	if !staged {
		f.must(f.mutation(old, "old-distinct-key", 1, "old"), "old mutation after failed takeover, without re-guard")
	}
	f.must(f.commit(old), "old writer commits before successful takeover")
	f.must(f.takeoverAttempt(f.begin(f.takeover)), "fresh takeover after old commit")
	f.newWriter(1)
}

func heartbeatIndependent(f *fixture) {
	old := f.begin(f.old)
	f.requireGuard(old, 1, "old")
	heartbeat := f.begin(f.heartbeat)
	var epoch, counter int64
	var owner string
	f.must(f.scan(heartbeat, "UPDATE "+f.table("heartbeat")+" SET beat_counter = beat_counter + 1 WHERE slot = 1 AND epoch = 1 AND owner = 'old' RETURNING epoch, owner, beat_counter", nil, &epoch, &owner, &counter), "independent qualified heartbeat update while guard held")
	require.Equal(f.t, int64(1), epoch)
	require.Equal(f.t, "old", owner)
	require.Equal(f.t, int64(1), counter)
	f.must(f.commit(heartbeat), "commit heartbeat while old guard held")
	f.must(f.scan(f.observer, "SELECT beat_counter FROM "+f.table("heartbeat")+" WHERE slot = 1 AND epoch = 1 AND owner = 'old'", nil, &counter), "observe committed independent heartbeat")
	require.Equal(f.t, int64(1), counter)
	f.must(f.mutation(old, "old-distinct-key", 1, "old"), "old guard remains usable after independent heartbeat")
	f.must(f.commit(old), "commit old writer")
	f.must(f.takeoverAttempt(f.begin(f.takeover)), "takeover after heartbeat scenario")
	f.newWriter(1)
}

func abandonedWriter(f *fixture) {
	// Configure and verify on the old session before BEGIN. No client action on
	// this session is allowed between the staged mutation and committed takeover.
	f.setting(f.old, "idle_in_transaction_session_timeout", idleTimeout.String(), false)
	old := f.begin(f.old)
	f.requireGuard(old, 1, "old")
	abandonedAt := time.Now()
	f.must(f.mutation(old, "old-distinct-key", 1, "old"), "stage abandoned mutation")
	deadline := abandonedAt.Add(3 * time.Second)
	for {
		require.True(f.t, time.Now().Before(deadline), "INDETERMINATE: idle writer did not release fence within 3s")
		takeover := f.begin(f.takeover)
		err := f.takeoverAttempt(takeover)
		if err == nil {
			break
		}
		// Only a definitive server lock timeout permits a fresh takeover retry.
		require.Equal(f.t, "55P03", sqlState(err), "INDETERMINATE: idle recovery takeover; %v", safeError(err))
		f.rollback(takeover)
	}
	elapsed := time.Since(abandonedAt)
	// Always collect the old outcome immediately, even for an early takeover.
	// Observer reads and timing assertions must not hide a stale commit or wait
	// on the old transaction's unresolved intents.
	commitErr := f.commit(old)
	if commitErr == nil {
		f.t.Fatal("UNSAFE: abandoned old mutation committed after takeover")
	}
	if sqlState(commitErr) == "40001" {
		f.observe(0)
		f.newWriter(0)
		f.t.Fatalf("INDETERMINATE: serialization abort demonstrated fencing safety but not required idle-timeout recovery; takeover_elapsed=%s", elapsed)
	}
	// In particular, EOF alone cannot establish that the server idle timeout
	// caused recovery. Require the server's explicit idle-termination SQLSTATE.
	require.Equal(f.t, "25P03", sqlState(commitErr), "INDETERMINATE: missing server idle-timeout termination evidence; %v", safeError(commitErr))
	require.GreaterOrEqual(f.t, elapsed, idleTimeout, "INDETERMINATE: takeover preceded configured idle expiry")
	require.LessOrEqual(f.t, elapsed, 3*time.Second, "INDETERMINATE: takeover exceeded idle recovery bound")
	f.observe(0)
	// Timing starts before the staging request; the SQLSTATE above, not elapsed
	// wall time alone, proves the server termination mechanism.
	f.t.Logf("server_idle_termination SQLSTATE=25P03 configured=%s takeover_elapsed=%s no_client_cleanup_before_takeover=true", idleTimeout, elapsed)
	f.newWriter(0)
}

func TestRevisionFenceErrorClassification(t *testing.T) {
	t.Parallel()
	secret := "credential-canary-must-not-appear"
	tests := []struct {
		name        string
		engine      string
		err         error
		state       string
		unsupported bool
	}{
		{"success", "cockroach", nil, "", false},
		{"known_cockroach_share", "cockroach", &pgconn.PgError{Code: "0A000", Message: "SELECT FOR SHARE is not supported " + secret}, "0A000", true},
		{"known_yugabyte_disabled", "yugabyte", &pgconn.PgError{Code: "0A000", Message: "shared locking is disabled " + secret}, "0A000", true},
		{"postgres_share_required", "postgres", &pgconn.PgError{Code: "0A000", Message: "FOR SHARE is not supported " + secret}, "0A000", false},
		{"citus_share_required", "citus", &pgconn.PgError{Code: "0A000", Message: "FOR SHARE is not supported " + secret}, "0A000", false},
		{"unrelated_unsupported", "cockroach", &pgconn.PgError{Code: "0A000", Message: "unrelated operation is not supported " + secret}, "0A000", false},
		{"unknown_share_error", "cockroach", &pgconn.PgError{Code: "XX000", Message: "FOR SHARE is not supported " + secret}, "XX000", false},
		{"lock_timeout", "cockroach", &pgconn.PgError{Code: "55P03", Message: secret}, "55P03", false},
		{"statement_timeout", "yugabyte", &pgconn.PgError{Code: "57014", Message: secret}, "57014", false},
		{"serialization", "cockroach", &pgconn.PgError{Code: "40001", Message: secret}, "40001", false},
		{"idle_termination_wrapped", "postgres", fmt.Errorf("%s: %w", secret, &pgconn.PgError{Code: "25P03", Message: secret}), "25P03", false},
		{"transport", "cockroach", errors.New(secret), "", false},
		{"deadline_wrapped", "yugabyte", fmt.Errorf("%s: %w", secret, context.DeadlineExceeded), "", false},
		{"commit_rollback", "postgres", pgx.ErrTxCommitRollback, "", false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, test.state, sqlState(test.err))
			require.Equal(t, test.unsupported, optionalShareUnsupported(test.engine, test.err))
			redacted := safeError(test.err)
			if test.err == nil {
				require.NoError(t, redacted)
			} else {
				require.Error(t, redacted)
				require.NotContains(t, redacted.Error(), secret)
				if test.state != "" {
					require.Contains(t, redacted.Error(), test.state)
				}
			}
		})
	}
}

func statementTimeoutWithGuard(f *fixture) {
	old := f.begin(f.old)
	f.requireGuard(old, 1, "old")
	f.must(f.mutation(old, "old-distinct-key", 1, "old"), "stage mutation before statement timeout")
	f.setting(old, "statement_timeout", "100ms", true)
	err := f.exec(old, "SELECT pg_sleep(1)")
	require.Equal(f.t, "57014", sqlState(err), "INDETERMINATE: required server statement timeout; %v", safeError(err))
	// PostgreSQL releases locks on transaction abort even while the client has
	// not sent ROLLBACK. Test this separately from idle-session termination.
	takeover := f.begin(f.takeover)
	err = f.takeoverAttempt(takeover)
	f.t.Logf("statement_timeout SQLSTATE=57014 fence_released_before_client_rollback=%t takeover_SQLSTATE=%s", err == nil, sqlState(err))
	f.must(err, "INDETERMINATE: statement-timeout recovery must allow takeover before old client rollback")
	commitErr := f.commit(old)
	require.True(f.t, errors.Is(commitErr, pgx.ErrTxCommitRollback) || sqlState(commitErr) == "25P02" || sqlState(commitErr) == "40001", "INDETERMINATE: timed-out old transaction must not commit successfully; %v", safeError(commitErr))
	f.observe(0)
	f.newWriter(0)
}

func TestRevisionFenceCommitEvidence(t *testing.T) {
	t.Parallel()
	const secret = "credential-canary-must-not-appear"
	tests := []struct {
		name string
		err  error
		want commitEvidence
	}{
		{name: "success", want: commitEvidence{}},
		{name: "wrapped_eof", err: fmt.Errorf("%s: %w", secret, io.EOF), want: commitEvidence{EOF: true}},
		{name: "wrapped_unexpected_eof", err: fmt.Errorf("%s: %w", secret, io.ErrUnexpectedEOF), want: commitEvidence{UnexpectedEOF: true}},
		{name: "wrapped_serialization", err: fmt.Errorf("%s: %w", secret, &pgconn.PgError{Code: "40001", Message: secret, Detail: secret}), want: commitEvidence{SQLState: "40001"}},
		{name: "invalid_sqlstate", err: &pgconn.PgError{Code: secret, Message: secret}, want: commitEvidence{}},
		{name: "lowercase_sqlstate", err: &pgconn.PgError{Code: "xx000", Message: secret}, want: commitEvidence{}},
		{name: "wrapped_canceled", err: fmt.Errorf("%s: %w", secret, context.Canceled), want: commitEvidence{Canceled: true}},
		{name: "wrapped_deadline", err: fmt.Errorf("%s: %w", secret, context.DeadlineExceeded), want: commitEvidence{DeadlineExceeded: true, NetTimeout: true}},
		{name: "wrapped_rollback", err: fmt.Errorf("%s: %w", secret, pgx.ErrTxCommitRollback), want: commitEvidence{CommitRollback: true}},
		{name: "network_timeout", err: &net.OpError{Op: secret, Net: secret, Addr: &net.TCPAddr{IP: net.IPv4(192, 0, 2, 1), Port: 1234}, Err: context.DeadlineExceeded}, want: commitEvidence{DeadlineExceeded: true, NetTimeout: true}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
			defer cancel()
			got := captureCommitEvidence(ctx, test.err, true, 'E')
			cancel() // The captured operation context must not reflect cleanup cancellation.
			require.False(t, got.ContextCanceled)
			require.False(t, got.ContextDeadlineExceeded)
			require.True(t, got.ConnIsClosed)
			require.Equal(t, byte('E'), got.TxStatus)
			text := fmt.Sprintf("%+v %v", got, safeError(test.err))
			require.NotContains(t, text, secret)
			require.NotContains(t, text, "192.0.2.1")
			require.False(t, optionalShareUnsupported("cockroach", test.err), "diagnostics must not turn ambiguous errors into unsupported skips")
			if test.err != nil {
				require.NotEmpty(t, got.ChainTypes)
			}
			if test.name == "wrapped_eof" {
				require.Equal(t, []string{"*fmt.wrapError", "*errors.errorString"}, got.ChainTypes)
			}
			if test.name == "wrapped_serialization" {
				require.Equal(t, []string{"*fmt.wrapError", "*pgconn.PgError"}, got.ChainTypes)
			}
			got.ChainTypes, got.ConnIsClosed, got.TxStatus = nil, false, 0
			require.Equal(t, test.want, got)
		})
	}
	t.Run("bounded_chain", func(t *testing.T) {
		t.Parallel()
		err := io.EOF
		for range 12 {
			err = fmt.Errorf("%s: %w", secret, err)
		}
		got := captureCommitEvidence(context.Background(), err, false, 'I')
		require.Len(t, got.ChainTypes, 8)
		require.True(t, got.EOF)
		require.NotContains(t, fmt.Sprintf("%+v", got), secret)
	})
	t.Run("operation_context_expired", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
		defer cancel()
		got := captureCommitEvidence(ctx, io.EOF, false, 'T')
		require.True(t, got.ContextDeadlineExceeded)
		require.False(t, got.ContextCanceled)
		require.False(t, got.DeadlineExceeded, "context evidence must not alter the original error flags")
		ctx, cancelCanceled := context.WithCancel(context.Background())
		defer cancelCanceled()
		cancelCanceled()
		got = captureCommitEvidence(ctx, nil, false, 'I')
		require.True(t, got.ContextCanceled)
		require.False(t, got.Canceled)
	})
}

func TestRevisionFenceOldErrorCallback(t *testing.T) {
	t.Parallel()
	const secret = "credential-canary-must-not-appear"
	for _, result := range []bool{true, false} {
		t.Run(fmt.Sprintf("previous_%t", result), func(t *testing.T) {
			t.Parallel()
			var recorder oldErrorRecorder
			recorder.setPhase("commit")
			conn := &pgconn.PgConn{}
			pgErr := &pgconn.PgError{Severity: "FATAL", Code: "25P03", Message: secret, Detail: secret, Hint: secret}
			calls := 0
			handler := recorder.wrap(func(gotConn *pgconn.PgConn, gotErr *pgconn.PgError) bool {
				calls++
				require.Same(t, conn, gotConn)
				require.Same(t, pgErr, gotErr)
				require.Len(t, recorder.snapshot(), 1, "previous handler must execute outside recorder lock")
				return result
			})
			require.Equal(t, result, handler(conn, pgErr))
			require.Equal(t, 1, calls)
			pgErr.Code, pgErr.Severity = secret, secret
			events := recorder.snapshot()
			require.Equal(t, "25P03", events[0].Code, "metadata must not retain the PgError pointer")
			require.Equal(t, "FATAL", events[0].Severity)
			require.NotContains(t, fmt.Sprintf("%+v", recorder.snapshot()), secret)
		})
	}
	t.Run("nil_handler_bounded_retention", func(t *testing.T) {
		t.Parallel()
		var recorder oldErrorRecorder
		require.Empty(t, recorder.snapshot())
		handler := recorder.wrap(nil)
		before := time.Now().UTC()
		require.True(t, handler(nil, &pgconn.PgError{Severity: "ERROR", Code: "40001", Message: secret}))
		recorder.setPhase("mutation")
		require.False(t, handler(nil, &pgconn.PgError{Severity: "fAtAl", Code: "25P03", Message: secret}))
		firstFatal := recorder.snapshot()[0]
		require.Equal(t, uint64(2), firstFatal.Sequence)
		require.Equal(t, "mutation", firstFatal.Phase)
		require.Equal(t, "old", firstFatal.Role)
		require.Equal(t, time.UTC, firstFatal.ReceiptUTC.Location())
		require.False(t, firstFatal.ReceiptUTC.Before(before))
		recorder.setPhase("commit")
		require.False(t, handler(nil, &pgconn.PgError{Severity: "FATAL", Code: "XX000"}))
		recorder.setPhase(secret)
		for range 20 {
			require.True(t, handler(nil, &pgconn.PgError{Severity: secret, Code: secret, Message: secret, InternalQuery: secret}))
			events := recorder.snapshot()
			require.Len(t, events, 2)
			require.Equal(t, firstFatal, events[0])
			require.Greater(t, events[1].Sequence, events[0].Sequence)
			require.False(t, events[1].ReceiptUTC.Before(events[0].ReceiptUTC))
			require.Equal(t, "", events[1].Code)
			require.Equal(t, "UNKNOWN", events[1].Severity)
			require.Equal(t, "unknown", events[1].Phase)
			require.NotContains(t, fmt.Sprintf("%+v", events), secret)
		}
		snapshot := recorder.snapshot()
		snapshot[0].Code = secret
		require.Equal(t, "25P03", recorder.snapshot()[0].Code)
	})
}

func TestRevisionFenceTakeoverDiagnostic(t *testing.T) {
	t.Parallel()
	const scenario = "TestRevisionFenceContract/real_update/default/RetainedGuardMutationDelayed"
	const secret = "credential-canary-must-not-appear"
	pgErr := &pgconn.PgError{Code: "XX000", Message: "synthetic conflict", Detail: secret, Hint: secret, InternalQuery: secret}
	tests := []struct {
		name, enabled, engine, mode, policy, scenario string
		err                                           error
		want                                          string
	}{
		{"enabled", "1", "yugabyte", "real_update", "default", scenario, pgErr, "synthetic conflict"},
		{"default_off", "", "yugabyte", "real_update", "default", scenario, pgErr, ""},
		{"not_exact_opt_in", "true", "yugabyte", "real_update", "default", scenario, pgErr, ""},
		{"other_engine", "1", "cockroach", "real_update", "default", scenario, pgErr, ""},
		{"other_mode", "1", "yugabyte", "shared", "default", scenario, pgErr, ""},
		{"other_policy", "1", "yugabyte", "real_update", "read_committed", scenario, pgErr, ""},
		{"other_case", "1", "yugabyte", "real_update", "default", scenario + "Unknown", pgErr, ""},
		{"non_pg_error", "1", "yugabyte", "real_update", "default", scenario, errors.New(secret), ""},
		{"success", "1", "yugabyte", "real_update", "default", scenario, nil, ""},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			got := takeoverDiagnostic(test.enabled, test.engine, test.mode, test.policy, test.scenario, test.err)
			require.Equal(t, test.want, got)
			require.NotContains(t, got, secret)
		})
	}
	for _, test := range []struct{ name, message, want string }{
		{"uri", "connect postgresql://user:" + secret + "@host/db failed", "[redacted credential indicator]"},
		{"password", "password='" + secret + "' failed", "[redacted credential indicator]"},
		{"password_controls", "PASSWORD\n=\t" + secret, "[redacted credential indicator]"},
		{"pwd", "pwd: " + secret, "[redacted credential indicator]"},
		{"uri_after_bound", strings.Repeat("a", 600) + " postgres://" + secret, "[redacted credential indicator]"},
		{"controls", "a\n\r\t\x00b\u202ec", "a b c"},
		{"unicode_bound", strings.Repeat("\u754c", 300), strings.Repeat("\u754c", 170)},
		{"invalid_utf8", "a\xffb", "a b"},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			err := &pgconn.PgError{Code: "XX000", Message: test.message, Detail: secret}
			got := takeoverDiagnostic("1", "yugabyte", "real_update", "default", scenario, err)
			require.Equal(t, test.want, got)
			require.LessOrEqual(t, len(got), 512)
			require.True(t, utf8.ValidString(got))
			require.NotContains(t, got, secret)
			for _, char := range got {
				require.False(t, unicode.IsControl(char))
			}
		})
	}
	t.Run("original_error_identity", func(t *testing.T) {
		t.Parallel()
		f := &fixture{t: t, engine: "yugabyte", mode: "real_update", policy: "default"}
		original := fmt.Errorf("%s: %w", secret, pgErr)
		require.Same(t, original, f.takeoverQueryError(original))
		require.Equal(t, "XX000", sqlState(original))
		require.False(t, optionalShareUnsupported("yugabyte", original))
	})
}
