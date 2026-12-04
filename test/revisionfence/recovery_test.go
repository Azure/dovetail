// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package revisionfence

import (
	"context"
	"errors"
	"fmt"
	"io"
	"regexp"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"
)

const recoveryTimeout = 3 * time.Second

func TestRevisionFenceRecoveryEvidence(t *testing.T) {
	cfg := configurationFromEnv(t)
	for _, engine := range []string{"cockroach", "yugabyte"} {
		t.Run(engine, func(t *testing.T) {
			if cfg.engine != engine {
				t.Skip("evidence target does not match configured engine; not a qualification")
			}
			t.Run("real_update", func(t *testing.T) {
				policies := []string{"default"}
				if engine == "cockroach" {
					policies = append(policies, "read_committed")
				}
				for _, policy := range policies {
					t.Run(policy, func(t *testing.T) {
						name, run := "TerminalAbort", terminalAbortEvidence
						if engine == "yugabyte" {
							name, run = "FailedTakeoverRollback", failedTakeoverRollbackEvidence
						}
						t.Run(name, func(t *testing.T) { run(newFixture(t, cfg, "real_update", policy)) })
					})
				}
			})
		})
	}
}

// Keep UPDATE failure distinct from a COMMIT failure, with original error identity.
func updateThenCommit(ctx context.Context, update, commit func(context.Context) error) (commitInvoked bool, err error) {
	if err = update(ctx); err != nil {
		return false, err
	}
	return true, commit(ctx)
}

func (f *fixture) evidenceTakeover(parent context.Context, tx pgx.Tx) (bool, error) {
	return updateThenCommit(parent, func(ctx context.Context) error {
		var epoch int64
		var owner string
		err := f.scanContext(ctx, tx, "UPDATE "+f.table("fence")+" SET epoch = epoch + 1, owner = 'new', conflict_counter = conflict_counter + 1 WHERE slot = 1 AND epoch = 1 AND owner = 'old' RETURNING epoch, owner", nil, &epoch, &owner)
		if err != nil {
			return err
		}
		if epoch != 2 || owner != "new" {
			return errors.New("INDETERMINATE: unexpected takeover identity")
		}
		return nil
	}, func(ctx context.Context) error { return f.commitContext(ctx, tx) })
}

func (f *fixture) evidenceRollback(parent context.Context, tx pgx.Tx) {
	f.t.Helper()
	ctx, cancel := operationContext(parent)
	defer cancel()
	// ErrTxClosed is not evidence that this explicit rollback succeeded.
	f.must(tx.Rollback(ctx), "INDETERMINATE: actual takeover rollback must return nil")
	require.Equal(f.t, byte('I'), tx.Conn().PgConn().TxStatus(), "takeover connection must be idle after rollback")
}

type fenceState struct {
	Epoch, Counter                   int64
	Owner                            string
	OldCount, NewCount, InvalidCount int64
}

func (f *fixture) evidenceState(parent context.Context) fenceState {
	var s fenceState
	// One fresh autocommit statement observes the fence and all mutation rows.
	err := f.scanContext(parent, f.observer, "SELECT epoch, owner, conflict_counter,"+
		" (SELECT count(*) FROM "+f.table("mutations")+" WHERE epoch = 1 OR owner = 'old'),"+
		" (SELECT count(*) FROM "+f.table("mutations")+" WHERE epoch = 2 OR owner = 'new'),"+
		" (SELECT count(*) FROM "+f.table("mutations")+" WHERE NOT ((key = 'old-distinct-key' AND epoch = 1 AND owner = 'old' AND value = 'payload') OR (key = 'new-distinct-key' AND epoch = 2 AND owner = 'new' AND value = 'payload')))"+
		" FROM "+f.table("fence")+" WHERE slot = 1", nil, &s.Epoch, &s.Owner, &s.Counter, &s.OldCount, &s.NewCount, &s.InvalidCount)
	f.must(err, "INDETERMINATE: independent committed-state observation (blocking is not evidence; do not reorder old I/O)")
	return s
}

type sessionIdentity struct{ ID, Application string }
type sessionVisibility struct {
	Complete bool
	Owned    []sessionIdentity
}

// Cockroach's cluster-unique session ID is hex; tolerate its UUID rendering too.
var sessionIDPattern = regexp.MustCompile(`^(?:[0-9a-fA-F]{32}|[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12})$`)

func captureSessionVisibility(rows pgx.Rows, queryErr error, old, observer sessionIdentity) (result sessionVisibility, err error) {
	if rows != nil {
		defer rows.Close()
	}
	if queryErr != nil {
		return result, queryErr
	}
	if rows == nil {
		return result, errors.New("INDETERMINATE: missing session rows")
	}
	fields := rows.FieldDescriptions()
	slots := map[string]int{"session_id": -1, "application_name": -1, "error": -1}
	for i, field := range fields {
		if previous, required := slots[field.Name]; required {
			if previous != -1 {
				return result, errors.New("INDETERMINATE: duplicate session field")
			}
			slots[field.Name] = i
		}
	}
	for _, name := range []string{"session_id", "application_name"} {
		if slots[name] == -1 {
			return result, errors.New("INDETERMINATE: missing required session field")
		}
	}
	for rows.Next() {
		var id, app, nodeError *string
		dest := make([]any, len(fields)) // nil destinations discard optional fields, including raw SQL.
		dest[slots["session_id"]], dest[slots["application_name"]] = &id, &app
		if slots["error"] != -1 {
			dest[slots["error"]] = &nodeError
		}
		if err := rows.Scan(dest...); err != nil {
			return sessionVisibility{}, err
		}
		if nodeError != nil && *nodeError != "" {
			return sessionVisibility{}, errors.New("INDETERMINATE: cluster session listing reported a node error")
		}
		if id == nil || !sessionIDPattern.MatchString(*id) || app == nil {
			return sessionVisibility{}, errors.New("INDETERMINATE: invalid session identity in listing")
		}
		if *id == old.ID || *id == observer.ID || *app == old.Application || *app == observer.Application {
			result.Owned = append(result.Owned, sessionIdentity{*id, *app})
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return sessionVisibility{}, err
	}
	result.Complete = true
	return result, nil
}

func (v sessionVisibility) matches(old, observer sessionIdentity, oldPresent bool) bool {
	if !v.Complete || !sessionIDPattern.MatchString(old.ID) || !sessionIDPattern.MatchString(observer.ID) ||
		old.ID == observer.ID || old.Application == "" || observer.Application == "" || old.Application == observer.Application {
		return false
	}
	wantOld := 0
	if oldPresent {
		wantOld = 1
	}
	oldCount, observerCount := 0, 0
	for _, identity := range v.Owned {
		switch identity {
		case old:
			oldCount++
		case observer:
			observerCount++
		default:
			return false
		}
	}
	return oldCount == wantOld && observerCount == 1
}

// ALL avoids the default application-name filter, which also hides NULL node-error rows.
const clusterSessionsQuery = "SELECT * FROM [SHOW ALL CLUSTER SESSIONS]"

func (f *fixture) sessionVisibility(parent context.Context, old, observer sessionIdentity) sessionVisibility {
	ctx, cancel := operationContext(parent)
	defer cancel()
	// Do not filter out node-error rows or depend on optional version-specific
	// columns. Some versions represent node errors with a NULL session_id.
	rows, queryErr := f.observer.Query(ctx, clusterSessionsQuery)
	visibility, err := captureSessionVisibility(rows, queryErr, old, observer)
	f.must(err, "INDETERMINATE: complete cluster session visibility required")
	return visibility
}

type terminalAbortProof struct {
	Old, Observer                     sessionIdentity
	Before, PreCommit, After          sessionVisibility
	PreState, PostState               fenceState
	TakeoverCommitted                 bool
	TakeoverElapsed                   time.Duration
	OldCommitInvoked, OldCommitFailed bool
}

func (p terminalAbortProof) verified() bool {
	want := fenceState{Epoch: 2, Owner: "new", Counter: 1}
	return p.Before.matches(p.Old, p.Observer, true) && p.PreCommit.matches(p.Old, p.Observer, false) &&
		p.After.matches(p.Old, p.Observer, false) && p.PreState == want && p.PostState == want &&
		p.TakeoverCommitted && p.TakeoverElapsed >= 0 && p.TakeoverElapsed <= recoveryTimeout &&
		p.OldCommitInvoked && p.OldCommitFailed
}

func terminalAbortEvidence(f *fixture) {
	p := terminalAbortProof{Old: sessionIdentity{Application: f.applications[0]}, Observer: sessionIdentity{Application: f.applications[2]}}
	f.must(f.scan(f.old, "SHOW session_id", nil, &p.Old.ID), "capture old session ID before idle setting")
	f.must(f.scan(f.observer, "SHOW session_id", nil, &p.Observer.ID), "capture observer session ID")
	require.True(f.t, sessionIDPattern.MatchString(p.Old.ID) && sessionIDPattern.MatchString(p.Observer.ID), "invalid captured session IDs (redacted)")
	f.t.Logf("captured_sessions old=%+v observer=%+v", p.Old, p.Observer)
	p.Before = f.sessionVisibility(f.ctx, p.Old, p.Observer)
	require.True(f.t, p.Before.matches(p.Old, p.Observer, true), "INDETERMINATE: initial exact session visibility control")
	f.setting(f.old, "idle_in_transaction_session_timeout", idleTimeout.String(), false)
	old := f.begin(f.old)
	f.requireGuard(old, 1, "old")
	var counter int64
	f.must(f.scan(old, "SELECT conflict_counter FROM "+f.table("fence")+" WHERE slot = 1", nil, &counter), "old uncommitted guard counter")
	require.Equal(f.t, int64(1), counter)
	started := time.Now()
	recoveryCtx, recoveryCancel := context.WithDeadline(f.ctx, started.Add(recoveryTimeout))
	defer recoveryCancel()
	f.must(f.mutation(old, "old-distinct-key", 1, "old"), "stage old mutation; last old I/O before independent proof")
	for {
		f.must(recoveryCtx.Err(), "INDETERMINATE: fixed recovery deadline")
		tx := f.beginContext(recoveryCtx, f.takeover)
		invoked, err := f.evidenceTakeover(recoveryCtx, tx)
		if err == nil {
			p.TakeoverCommitted = invoked
			p.TakeoverElapsed = time.Since(started) // Stop measurement at successful B COMMIT, not observer reads.
			break
		}
		require.False(f.t, invoked, "INDETERMINATE: no retry after COMMIT was invoked")
		require.Equal(f.t, "55P03", sqlState(err), "INDETERMINATE: only lock-timeout UPDATE failures retry; %v", safeError(err))
		f.evidenceRollback(recoveryCtx, tx)
	}
	require.LessOrEqual(f.t, p.TakeoverElapsed, recoveryTimeout)
	// No old connection operation, including Commit/Close/Ping/Rollback, precedes
	// a complete fresh listing proving absence with a live observer control.
	for {
		p.PreCommit = f.sessionVisibility(recoveryCtx, p.Old, p.Observer)
		if p.PreCommit.matches(p.Old, p.Observer, false) {
			break
		}
		require.True(f.t, p.PreCommit.matches(p.Old, p.Observer, true), "INDETERMINATE: lost observer or mismatched identity")
		timer := time.NewTimer(10 * time.Millisecond)
		select {
		case <-recoveryCtx.Done():
			timer.Stop()
			f.t.Fatal("INDETERMINATE: session absence not visible within fixed recovery deadline")
		case <-timer.C:
		}
	}
	observationCtx, observationCancel := operationContext(f.ctx)
	p.PreState = f.evidenceState(observationCtx)
	observationCancel()
	require.Equal(f.t, fenceState{Epoch: 2, Owner: "new", Counter: 1}, p.PreState, "UNSAFE: old guard/mutation must be rolled back before old I/O")
	f.t.Log("terminal_abort full_proof_pending=true independent_precommit_evidence=true")
	p.OldCommitInvoked = true
	commitErr := f.commit(old) // Exactly once; its error alone never proves abort or cause.
	p.OldCommitFailed = commitErr != nil
	require.True(f.t, p.OldCommitFailed, "UNSAFE: old Commit succeeded")
	observationCtx, observationCancel = operationContext(f.ctx)
	defer observationCancel()
	p.After = f.sessionVisibility(observationCtx, p.Old, p.Observer)
	p.PostState = f.evidenceState(observationCtx)
	require.True(f.t, p.verified(), "INDETERMINATE: complete terminal-abort proof required")
	idleCause := "unknown"
	if sqlState(commitErr) == "25P03" {
		idleCause = "observed_25P03"
	}
	for _, event := range f.oldErrors.snapshot() {
		if event.Code == "25P03" {
			idleCause = "observed_25P03"
		}
	}
	f.newWriter(0)
	require.Equal(f.t, fenceState{Epoch: 2, Owner: "new", Counter: 2, NewCount: 1}, f.evidenceState(f.ctx))
	f.t.Logf("VERIFIED_TERMINAL_ABORT_SINGLE_NODE full_proof_pending=false takeover_elapsed=%s idle_cause=%s StrictIdleCauseQualified=false engine=%s policy=%s", p.TakeoverElapsed, idleCause, f.engine, f.policy)
}

func failedTakeoverRollbackEvidence(f *fixture) {
	old := f.begin(f.old)
	f.requireGuard(old, 1, "old")
	takeover := f.begin(f.takeover)
	invoked, err := f.evidenceTakeover(f.ctx, takeover)
	f.t.Logf("failed_takeover COMMIT-INVOKED=%t SQLSTATE=%s error=%v", invoked, sqlState(err), safeError(err))
	require.False(f.t, invoked, "INDETERMINATE: expected UPDATE failure before COMMIT")
	require.Equal(f.t, "XX000", sqlState(err), "INDETERMINATE: unexpected failed-attempt outcome; %v", safeError(err))
	f.evidenceRollback(f.ctx, takeover)
	// Read before ANY further old I/O. Blocking here fails, never reorders proof.
	require.Equal(f.t, fenceState{Epoch: 1, Owner: "old", Counter: 0}, f.evidenceState(f.ctx))
	f.must(f.mutation(old, "old-distinct-key", 1, "old"), "delayed old write without a new guard")
	f.must(f.commit(old), "old transaction remains committable after failed takeover rollback")
	require.Equal(f.t, fenceState{Epoch: 1, Owner: "old", Counter: 1, OldCount: 1}, f.evidenceState(f.ctx))
	invoked, err = f.evidenceTakeover(f.ctx, f.begin(f.takeover))
	f.must(err, "fresh takeover after old commit")
	require.True(f.t, invoked)
	require.Equal(f.t, fenceState{Epoch: 2, Owner: "new", Counter: 2, OldCount: 1}, f.evidenceState(f.ctx))
	f.newWriter(1)
	require.Equal(f.t, fenceState{Epoch: 2, Owner: "new", Counter: 3, OldCount: 1, NewCount: 1}, f.evidenceState(f.ctx))
	f.t.Log("VERIFIED_FAILED_ATTEMPT_ROLLBACK server_timeout_guarantee=false strict_XX000_failure_unchanged=true")
}

func TestRevisionFenceRecoveryContext(t *testing.T) {
	t.Parallel()
	for _, duration := range []time.Duration{10 * time.Second, recoveryTimeout, -time.Second} {
		t.Run(duration.String(), func(t *testing.T) {
			t.Parallel()
			parentDeadline := time.Now().Add(duration)
			parent, cancel := context.WithDeadline(context.Background(), parentDeadline)
			defer cancel()
			before := time.Now()
			child, childCancel := operationContext(parent)
			defer childCancel()
			deadline, ok := child.Deadline()
			require.True(t, ok)
			if duration <= operationTimeout {
				require.Equal(t, parentDeadline, deadline)
			} else {
				require.False(t, deadline.Before(before.Add(operationTimeout)))
				require.False(t, deadline.After(time.Now().Add(operationTimeout)))
			}
			next, nextCancel := operationContext(child)
			defer nextCancel()
			nextDeadline, _ := next.Deadline()
			require.Equal(t, deadline, nextDeadline, "nested/retried operations cannot reset deadline")
			if duration < 0 {
				require.ErrorIs(t, next.Err(), context.DeadlineExceeded)
			}
			cancel()
			require.Error(t, next.Err(), "parent cancellation propagates")
		})
	}
}

func TestRevisionFenceRecoveryTakeoverPhases(t *testing.T) {
	t.Parallel()
	const secret = "postgres://user:credential-canary@host/db"
	for _, test := range []struct {
		name                 string
		updateErr, commitErr error
	}{
		{"success", nil, nil},
		{"failed_update", &pgconn.PgError{Code: "XX000", Message: secret}, nil},
		{"lock_timeout", &pgconn.PgError{Code: "55P03", Message: secret}, nil},
		{"transport_update", errors.New(secret), nil},
		{"failed_commit", nil, io.EOF},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(context.Background(), recoveryTimeout)
			defer cancel()
			updates, commits := 0, 0
			invoked, err := updateThenCommit(ctx, func(got context.Context) error {
				require.Same(t, ctx, got)
				updates++
				return test.updateErr
			}, func(got context.Context) error {
				require.Same(t, ctx, got)
				commits++
				return test.commitErr
			})
			require.Equal(t, 1, updates)
			require.Equal(t, test.updateErr == nil, invoked)
			if test.updateErr != nil {
				require.Zero(t, commits)
				require.Same(t, test.updateErr, err)
			} else {
				require.Equal(t, 1, commits)
				require.Equal(t, test.commitErr, err)
			}
			require.NotContains(t, fmt.Sprint(safeError(err)), secret)
		})
	}
}

func TestRevisionFenceRecoveryTerminalProof(t *testing.T) {
	t.Parallel()
	old := sessionIdentity{ID: "00000000000000000000000000000001", Application: "rf_fixture_old"}
	observer := sessionIdentity{ID: "00000000000000000000000000000002", Application: "rf_fixture_observer"}
	valid := func() terminalAbortProof {
		return terminalAbortProof{
			Old: old, Observer: observer,
			Before:            sessionVisibility{Complete: true, Owned: []sessionIdentity{old, observer}},
			PreCommit:         sessionVisibility{Complete: true, Owned: []sessionIdentity{observer}},
			After:             sessionVisibility{Complete: true, Owned: []sessionIdentity{observer}},
			PreState:          fenceState{Epoch: 2, Owner: "new", Counter: 1},
			PostState:         fenceState{Epoch: 2, Owner: "new", Counter: 1},
			TakeoverCommitted: true, TakeoverElapsed: time.Second,
			OldCommitInvoked: true, OldCommitFailed: true,
		}
	}
	require.True(t, valid().verified())
	for _, test := range []struct {
		name       string
		breakProof func(*terminalAbortProof)
	}{
		{"incomplete_before", func(p *terminalAbortProof) { p.Before.Complete = false }},
		{"incomplete_precommit", func(p *terminalAbortProof) { p.PreCommit.Complete = false }},
		{"incomplete_after", func(p *terminalAbortProof) { p.After.Complete = false }},
		{"missing_old_before", func(p *terminalAbortProof) { p.Before.Owned = []sessionIdentity{observer} }},
		{"missing_observer_before", func(p *terminalAbortProof) { p.Before.Owned = []sessionIdentity{old} }},
		{"missing_observer_precommit", func(p *terminalAbortProof) { p.PreCommit.Owned = nil }},
		{"missing_observer_after", func(p *terminalAbortProof) { p.After.Owned = nil }},
		{"old_still_present", func(p *terminalAbortProof) { p.PreCommit.Owned = []sessionIdentity{old, observer} }},
		{"old_reappears", func(p *terminalAbortProof) { p.After.Owned = []sessionIdentity{old, observer} }},
		{"duplicate_old", func(p *terminalAbortProof) { p.Before.Owned = append(p.Before.Owned, old) }},
		{"duplicate_observer", func(p *terminalAbortProof) { p.PreCommit.Owned = append(p.PreCommit.Owned, observer) }},
		{"wrong_old_sid", func(p *terminalAbortProof) { p.Old.ID = "00000000000000000000000000000003" }},
		{"wrong_observer_sid", func(p *terminalAbortProof) { p.PreCommit.Owned[0].ID = old.ID }},
		{"wrong_old_app", func(p *terminalAbortProof) { p.Old.Application = "wrong" }},
		{"wrong_observer_app", func(p *terminalAbortProof) { p.PreCommit.Owned[0].Application = "wrong" }},
		{"invalid_sid", func(p *terminalAbortProof) { p.Old.ID = "not-a-session-id" }},
		{"same_sid", func(p *terminalAbortProof) { p.Old.ID = p.Observer.ID }},
		{"empty_app", func(p *terminalAbortProof) { p.Old.Application = "" }},
		{"same_app", func(p *terminalAbortProof) { p.Old.Application = p.Observer.Application }},
		{"wrong_epoch", func(p *terminalAbortProof) { p.PreState.Epoch = 1 }},
		{"wrong_owner", func(p *terminalAbortProof) { p.PreState.Owner = "old" }},
		{"old_guard_committed", func(p *terminalAbortProof) { p.PreState.Counter = 2 }},
		{"counter_missing", func(p *terminalAbortProof) { p.PreState.Counter = 0 }},
		{"old_mutation_present", func(p *terminalAbortProof) { p.PreState.OldCount = 1 }},
		{"old_mutation_after", func(p *terminalAbortProof) { p.PostState.OldCount = 1 }},
		{"counter_after", func(p *terminalAbortProof) { p.PostState.Counter = 2 }},
		{"unexpected_mutation", func(p *terminalAbortProof) { p.PostState.InvalidCount = 1 }},
		{"premature_new_mutation", func(p *terminalAbortProof) { p.PreState.NewCount = 1 }},
		{"takeover_not_committed", func(p *terminalAbortProof) { p.TakeoverCommitted = false }},
		{"late_takeover", func(p *terminalAbortProof) { p.TakeoverElapsed = recoveryTimeout + time.Nanosecond }},
		{"negative_elapsed", func(p *terminalAbortProof) { p.TakeoverElapsed = -time.Nanosecond }},
		{"old_commit_not_invoked", func(p *terminalAbortProof) { p.OldCommitInvoked = false }},
		{"successful_old_commit", func(p *terminalAbortProof) { p.OldCommitFailed = false }},
		{"eof_alone", func(p *terminalAbortProof) {
			*p = terminalAbortProof{OldCommitInvoked: true, OldCommitFailed: captureCommitEvidence(context.Background(), io.EOF, true, 'I').EOF}
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			p := valid()
			test.breakProof(&p)
			require.False(t, p.verified())
		})
	}
}

// Only the streaming rows methods used by the collector are implemented.
type evidenceRows struct {
	pgx.Rows
	fields            []pgconn.FieldDescription
	values            [][]*string
	index             int
	scanErr, finalErr error
	closed            bool
}

func (r *evidenceRows) FieldDescriptions() []pgconn.FieldDescription { return r.fields }
func (r *evidenceRows) Next() bool {
	if r.closed || r.index >= len(r.values) {
		return false
	}
	r.index++
	return true
}
func (r *evidenceRows) Scan(dest ...any) error {
	if r.scanErr != nil {
		return r.scanErr
	}
	for i, d := range dest {
		if d != nil {
			*d.(**string) = r.values[r.index-1][i]
		}
	}
	return nil
}
func (r *evidenceRows) Close()     { r.closed = true }
func (r *evidenceRows) Err() error { return r.finalErr }

func TestRevisionFenceRecoverySessionVisibility(t *testing.T) {
	t.Parallel()
	// Guard the actual query text; this is not proof of live server filtering behavior.
	require.Equal(t, "SELECT * FROM [SHOW ALL CLUSTER SESSIONS]", clusterSessionsQuery)
	old := sessionIdentity{ID: "00000000000000000000000000000001", Application: "rf_fixture_old"}
	observer := sessionIdentity{ID: "00000000000000000000000000000002", Application: "rf_fixture_observer"}
	const secret = "postgres://user:credential-canary@host/db"
	for _, test := range []struct {
		name      string
		alter     func(*evidenceRows)
		queryErr  error
		wantErr   bool
		wantMatch bool
	}{
		{name: "complete", wantMatch: true},
		{name: "query_error", queryErr: errors.New(secret), wantErr: true},
		{name: "scan_error", alter: func(r *evidenceRows) { r.scanErr = errors.New(secret) }, wantErr: true},
		{name: "rows_error_after_visible_rows", alter: func(r *evidenceRows) { r.finalErr = errors.New(secret) }, wantErr: true},
		{name: "missing_sid_column", alter: func(r *evidenceRows) { r.fields[2].Name = "other" }, wantErr: true},
		{name: "missing_app_column", alter: func(r *evidenceRows) { r.fields[0].Name = "other" }, wantErr: true},
		{name: "version_without_error_column", alter: func(r *evidenceRows) { r.fields[3].Name = "other" }, wantMatch: true},
		{name: "node_error_without_error_column", alter: func(r *evidenceRows) {
			r.fields[3].Name = "other"
			r.values = append(r.values, []*string{nil, nil, nil, nil})
		}, wantErr: true},
		{name: "duplicate_column", alter: func(r *evidenceRows) { r.fields[1].Name = "session_id" }, wantErr: true},
		{name: "node_error", alter: func(r *evidenceRows) { s := secret; r.values = append(r.values, []*string{nil, nil, nil, &s}) }, wantErr: true},
		{name: "invalid_sid", alter: func(r *evidenceRows) { s := secret; r.values[0][2] = &s }, wantErr: true},
		{name: "unrelated_invalid_sid_not_ignored", alter: func(r *evidenceRows) {
			s, app := secret, "unrelated"
			r.values = append(r.values, []*string{&app, nil, &s, nil})
		}, wantErr: true},
		{name: "null_sid", alter: func(r *evidenceRows) { r.values[0][2] = nil }, wantErr: true},
		{name: "null_app", alter: func(r *evidenceRows) { r.values[0][0] = nil }, wantErr: true},
		{name: "missing_observer", alter: func(r *evidenceRows) { r.values = r.values[:1] }},
		{name: "wrong_sid_same_app", alter: func(r *evidenceRows) { s := "00000000000000000000000000000003"; r.values[1][2] = &s }},
		{name: "wrong_app_same_sid", alter: func(r *evidenceRows) { s := "wrong"; r.values[1][0] = &s }},
		{name: "duplicate_old", alter: func(r *evidenceRows) { r.values = append(r.values, r.values[0]) }},
		{name: "unrelated_valid_session", alter: func(r *evidenceRows) {
			s, app := "00000000000000000000000000000003", "unrelated"
			r.values = append(r.values, []*string{&app, nil, &s, nil})
		}, wantMatch: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			rawQuery := secret
			r := &evidenceRows{
				fields: []pgconn.FieldDescription{{Name: "application_name"}, {Name: "active_queries"}, {Name: "session_id"}, {Name: "error"}, {Name: "num_txns_alloc_bytes"}},
				values: [][]*string{{&old.Application, &rawQuery, &old.ID, nil, nil}, {&observer.Application, &rawQuery, &observer.ID, nil, nil}},
			}
			if test.alter != nil {
				test.alter(r)
			}
			got, err := captureSessionVisibility(r, test.queryErr, old, observer)
			require.True(t, r.closed, "all success/error paths must close rows before acceptance")
			require.Equal(t, test.wantErr, err != nil)
			require.Equal(t, test.wantMatch, got.matches(old, observer, true))
			if test.wantErr {
				require.False(t, got.Complete, "partial observations must never become complete evidence")
			}
			require.NotContains(t, fmt.Sprintf("%+v %v", got, safeError(err)), secret)
		})
	}
	t.Run("nil_rows", func(t *testing.T) {
		t.Parallel()
		got, err := captureSessionVisibility(nil, nil, old, observer)
		require.Error(t, err)
		require.False(t, got.Complete)
	})
}
