// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package revisionfence

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"
)

const (
	lifetimePhaseTimeout = 3 * time.Second
	lifetimeTick         = 50 * time.Millisecond
	lifetimeSlack        = time.Second
	lifetimeControlSpan  = 1500 * time.Millisecond
)

type lifetimeReceipt struct {
	Err, ContextErr error
	At              time.Time
	Phase           string
	Evidence        commitEvidence
	Callbacks       []oldErrorEvent
}

// Unlike scanContext, this captures the original operation context and callback
// snapshot BEFORE deferred cancellation. No later Commit can amend this receipt.
func lifetimeRead(parent context.Context, q querier, recorder *oldErrorRecorder, passive func() (bool, byte)) (receipt lifetimeReceipt) {
	ctx, cancel := operationContext(parent)
	defer cancel()
	recorder.mu.Lock()
	receipt.Phase = recorder.phase
	recorder.mu.Unlock()
	var one int
	err := q.QueryRow(ctx, "SELECT 1").Scan(&one)
	receipt.Err, receipt.ContextErr, receipt.At = err, ctx.Err(), time.Now()
	closed, status := passive()
	receipt.Evidence = captureCommitEvidence(ctx, err, closed, status)
	receipt.Callbacks = recorder.snapshot()
	if err == nil && one != 1 {
		receipt.Err = errors.New("INDETERMINATE: unexpected activity result")
	}
	return receipt
}

func (r lifetimeReceipt) totalCause() bool {
	if r.Err == nil || r.ContextErr != nil || errors.Is(r.Err, context.Canceled) || errors.Is(r.Err, context.DeadlineExceeded) ||
		r.Evidence.Canceled || r.Evidence.DeadlineExceeded || r.Evidence.NetTimeout {
		return false
	}
	if sqlState(r.Err) == "25P04" {
		return true
	}
	for _, event := range r.Callbacks {
		if event.Code == "25P04" && event.Role == "old" && event.Phase == "activity" && !event.ReceiptUTC.After(r.At) {
			return true
		}
	}
	return false
}

func lifetimeCause(engine string, original lifetimeReceipt) bool {
	if engine != "cockroach" {
		return original.totalCause()
	}
	// CockroachDB aborts the transaction, not necessarily its session. Require
	// the exact original wire error, never callback metadata or a later Commit.
	pgErr, ok := original.Err.(*pgconn.PgError)
	return ok && pgErr != nil && pgErr.Code == "57014" &&
		pgErr.Message == "query execution canceled due to transaction timeout" &&
		original.Phase == "activity" && original.ContextErr == nil &&
		!original.Evidence.Canceled && !original.Evidence.DeadlineExceeded &&
		!original.Evidence.ContextCanceled && !original.Evidence.ContextDeadlineExceeded &&
		!original.Evidence.EOF && !original.Evidence.UnexpectedEOF && !original.Evidence.NetTimeout
}

func lifetimeVisibility(v sessionVisibility, old, observer sessionIdentity) bool {
	// Both alternatives inspect the same complete snapshot; no termination poll.
	return v.matches(old, observer, true) || v.matches(old, observer, false)
}

func lifetimeWithin(start, at time.Time, lower, upper time.Duration) bool {
	elapsed := at.Sub(start)
	return !start.IsZero() && !at.IsZero() && elapsed >= lower && elapsed <= upper
}

func lifetimeActive(count int, first, last time.Time, disabled bool) bool {
	if count < 3 || first.IsZero() || last.Sub(first) <= 100*time.Millisecond {
		return false
	}
	return !disabled || last.Sub(first) >= lifetimeControlSpan
}

type lifetimePhase string

const (
	lifetimeSetup      lifetimePhase = "setup"
	lifetimeActiveA    lifetimePhase = "active_A"
	lifetimeFirstError lifetimePhase = "first_A_error"
	lifetimeControlEnd lifetimePhase = "disabled_activity_complete"
	lifetimeReleased   lifetimePhase = "disabled_rollback_complete"
	lifetimePreB       lifetimePhase = "observer_pre_B"
	lifetimeB          lifetimePhase = "takeover"
	lifetimeProof      lifetimePhase = "independent_proof"
	lifetimeOldDone    lifetimePhase = "old_commit_failed"
	lifetimeRecheck    lifetimePhase = "observer_recheck"
	lifetimeNew        lifetimePhase = "new_writer"
	lifetimeDone       lifetimePhase = "final_observation"
)

type lifetimeTraceEvent struct {
	Phase     lifetimePhase
	Operation string
}

// This sequencer is wired to fixture I/O, not a hypothetical schedule. Errors
// latch so cleanup cannot erase a forbidden call or turn a failed run into proof.
type lifetimeTrace struct {
	phase                      lifetimePhase
	disabled                   bool
	events                     []lifetimeTraceEvent
	err                        error
	begins, commits, rollbacks int
}

func (s *lifetimeTrace) old(operation string) {
	s.events = append(s.events, lifetimeTraceEvent{s.phase, operation})
	allowed := false
	switch operation {
	case "cleanup_rollback", "cleanup_close":
		allowed = s.phase == lifetimeDone
	case "begin":
		s.begins++
		allowed = s.phase == lifetimeActiveA && s.begins == 1
	case "commit":
		s.commits++
		allowed = !s.disabled && s.phase == lifetimeProof && s.commits == 1
	case "rollback":
		s.rollbacks++
		allowed = s.disabled && s.phase == lifetimeControlEnd && s.rollbacks == 1
	case "query", "exec":
		allowed = s.phase == lifetimeSetup || s.phase == lifetimeActiveA
	}
	if !allowed && s.err == nil {
		s.err = errors.New("forbidden old-session operation in lifetime trace")
	}
}

func (s *lifetimeTrace) step(next lifetimePhase) error {
	allowed := false
	switch s.phase {
	case lifetimeSetup:
		allowed = next == lifetimeActiveA
	case lifetimeActiveA:
		allowed = (!s.disabled && next == lifetimeFirstError) || (s.disabled && next == lifetimeControlEnd)
	case lifetimeControlEnd:
		allowed = next == lifetimeReleased && s.rollbacks == 1
	case lifetimeFirstError, lifetimeReleased:
		allowed = next == lifetimePreB
	case lifetimePreB:
		allowed = next == lifetimeB
	case lifetimeB:
		allowed = next == lifetimeProof
	case lifetimeProof:
		allowed = (!s.disabled && next == lifetimeOldDone && s.commits == 1) || (s.disabled && next == lifetimeRecheck)
	case lifetimeOldDone:
		allowed = next == lifetimeRecheck
	case lifetimeRecheck:
		allowed = next == lifetimeNew
	case lifetimeNew:
		allowed = next == lifetimeDone
	}
	s.events = append(s.events, lifetimeTraceEvent{next, "phase"})
	if !allowed && s.err == nil {
		s.err = errors.New("incorrect lifetime phase order")
	}
	s.phase = next
	return s.err
}

func (s *lifetimeTrace) complete() bool {
	return s.err == nil && s.phase == lifetimeDone && s.begins == 1 &&
		((s.disabled && s.commits == 0 && s.rollbacks == 1) || (!s.disabled && s.commits == 1 && s.rollbacks == 0))
}

type lifetimeProofRecord struct {
	Engine                                         string
	Timeout                                        time.Duration
	Started, FirstRead, LastRead                   time.Time
	TakeoverAt, ProofAt                            time.Time
	Successes                                      int
	Original                                       lifetimeReceipt
	PreB, PostB, Recheck, Final                    fenceState
	TakeoverCommitted, OldCommitFailed, RolledBack bool
	Old, Observer                                  sessionIdentity
	Before, PreCommit, After                       sessionVisibility
}

func (p lifetimeProofRecord) independent() bool {
	if p.PreB != (fenceState{Epoch: 1, Owner: "old"}) ||
		p.PostB != (fenceState{Epoch: 2, Owner: "new", Counter: 1}) || !p.TakeoverCommitted ||
		!lifetimeWithin(p.Started, p.TakeoverAt, 0, lifetimePhaseTimeout) ||
		!lifetimeWithin(p.Started, p.ProofAt, 0, lifetimePhaseTimeout) || p.ProofAt.Before(p.TakeoverAt) {
		return false
	}
	if p.Engine == "cockroach" {
		if !p.Before.matches(p.Old, p.Observer, true) {
			return false
		}
		if !lifetimeVisibility(p.PreCommit, p.Old, p.Observer) {
			return false
		}
	}
	return true
}

func (p lifetimeProofRecord) verified() bool {
	if !p.independent() || !lifetimeActive(p.Successes, p.FirstRead, p.LastRead, p.Timeout == 0) ||
		p.FirstRead.Before(p.Started) || p.LastRead.After(p.TakeoverAt) ||
		p.Recheck != (fenceState{Epoch: 2, Owner: "new", Counter: 1}) ||
		p.Final != (fenceState{Epoch: 2, Owner: "new", Counter: 2, NewCount: 1}) {
		return false
	}
	if p.Engine == "cockroach" && !lifetimeVisibility(p.After, p.Old, p.Observer) {
		return false
	}
	if p.Timeout == 0 {
		return p.RolledBack && !p.OldCommitFailed && p.Original.Err == nil
	}
	return p.OldCommitFailed && !p.RolledBack && lifetimeCause(p.Engine, p.Original) &&
		p.Original.At.After(p.LastRead) && !p.Original.At.After(p.TakeoverAt) &&
		lifetimeWithin(p.Started, p.Original.At, p.Timeout, p.Timeout+lifetimeSlack)
}

func lifetimeWait(ctx context.Context) error {
	timer := time.NewTimer(lifetimeTick)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return ctx.Err()
	}
}

func TestRevisionFenceTransactionLifetime(t *testing.T) {
	cfg := configurationFromEnv(t)
	t.Run("real_update", func(t *testing.T) {
		for _, policy := range []string{"default", "read_committed"} {
			t.Run(policy, func(t *testing.T) {
				for _, test := range []struct {
					name    string
					timeout time.Duration
				}{
					{"timeout500ms", 500 * time.Millisecond},
					{"timeout1000ms", time.Second},
					{"timeout0disabled", 0},
				} {
					t.Run(test.name, func(t *testing.T) { transactionLifetime(t, cfg, policy, test.timeout) })
				}
			})
		}
	})
}

func transactionLifetime(t *testing.T, cfg configuration, policy string, timeout time.Duration) {
	s := &lifetimeTrace{phase: lifetimeSetup, disabled: timeout == 0}
	// Registered first so this check runs AFTER fixture rollback/close cleanup.
	t.Cleanup(func() {
		t.Logf("LIFETIME_TRACE events=%+v cleanup_included=true", s.events)
		if !t.Failed() {
			require.True(t, s.complete(), "actual operation trace, including cleanup")
		}
	})
	f := newFixture(t, cfg, "real_update", policy)
	f.oldOperation = func(operation string) {
		s.old(operation)
		if !t.Failed() {
			// Stop a misplaced call before it reaches pgx. Cleanup after an
			// already failed proof is still permitted, but can never qualify it.
			require.NoError(t, s.err, "old-session I/O ordering")
		}
	}
	p := lifetimeProofRecord{Engine: f.engine, Timeout: timeout}
	t.Logf("LIFETIME_CASE engine=%s policy=%s guard=real_update required_setting=transaction_timeout requested=%s phase_bound=%s activity_interval=%s minimum_successes=3 minimum_span_strict=100ms disabled_span=%s error_upper_slack=%s",
		f.engine, policy, timeout, lifetimePhaseTimeout, lifetimeTick, lifetimeControlSpan, lifetimeSlack)
	// Required on every engine, including Yugabyte: unknown/unsupported fails.
	f.setting(f.old, "transaction_timeout", timeout.String(), false)
	f.setting(f.old, "idle_in_transaction_session_timeout", "0s", false)
	f.setting(f.old, "statement_timeout", "2s", false)
	f.setting(f.takeover, "transaction_timeout", "0s", false)
	f.setting(f.takeover, "idle_in_transaction_session_timeout", "0s", false)
	f.setting(f.takeover, "lock_timeout", lockTimeout.String(), false)
	f.setting(f.takeover, "statement_timeout", "2s", false)
	if f.engine == "cockroach" {
		p.Old.Application, p.Observer.Application = f.applications[0], f.applications[2]
		f.must(f.scan(f.old, "SHOW session_id", nil, &p.Old.ID), "old session ID before BEGIN clock")
		f.must(f.scan(f.observer, "SHOW session_id", nil, &p.Observer.ID), "observer session ID")
		p.Before = f.sessionVisibility(f.ctx, p.Old, p.Observer)
		require.True(t, p.Before.matches(p.Old, p.Observer, true), "INDETERMINATE: initial complete session visibility")
	}
	step := func(phase lifetimePhase) { t.Helper(); require.NoError(t, s.step(phase)) }
	step(lifetimeActiveA)
	p.Started = time.Now() // One fixed phase deadline, immediately BEFORE A BEGIN.
	phaseCtx, phaseCancel := context.WithDeadline(f.ctx, p.Started.Add(lifetimePhaseTimeout))
	defer phaseCancel()
	old := f.beginContext(phaseCtx, f.old)
	oldIsolation := f.isolation
	var epoch, counter int64
	var owner string
	f.must(f.scanContext(phaseCtx, old, "SELECT epoch, owner, conflict_counter FROM "+f.table("fence")+" WHERE slot = 1", nil, &epoch, &owner, &counter), "initial A fence read, not intended timeout")
	require.Equal(t, int64(1), epoch)
	require.Equal(t, "old", owner)
	require.Zero(t, counter)
	f.oldErrors.setPhase("guard")
	f.must(f.scanContext(phaseCtx, old, "UPDATE "+f.table("fence")+" SET conflict_counter = conflict_counter + 1 WHERE slot = 1 AND epoch = 1 AND owner = 'old' RETURNING epoch, owner", nil, &epoch, &owner), "A real guard, not intended timeout")
	require.Equal(t, int64(1), epoch)
	require.Equal(t, "old", owner)
	f.must(f.scanContext(phaseCtx, old, "SELECT conflict_counter FROM "+f.table("fence")+" WHERE slot = 1", nil, &counter), "A uncommitted counter, not intended timeout")
	require.Equal(t, int64(1), counter)
	f.oldErrors.setPhase("mutation")
	f.must(f.execContext(phaseCtx, old, "INSERT INTO "+f.table("mutations")+" (key, epoch, owner, value) VALUES ('old-distinct-key', 1, 'old', 'payload')"), "A staged distinct mutation, not intended timeout")
	f.oldErrors.setPhase("activity")
	for {
		f.must(phaseCtx.Err(), "INDETERMINATE: original three-second activity deadline")
		f.noteOldOperation(old, "query")
		receipt := lifetimeRead(phaseCtx, old, &f.oldErrors, func() (bool, byte) {
			return f.old.IsClosed(), f.old.PgConn().TxStatus()
		})
		if receipt.Err != nil {
			p.Original = receipt
			t.Logf("LIFETIME_FIRST_ERROR elapsed=%s receipt_utc=%s original_context_error=%v evidence=%+v callbacks=%+v timestamps=client_receipt_not_server_occurrence",
				receipt.At.Sub(p.Started), receipt.At.UTC().Format(time.RFC3339Nano), safeError(receipt.ContextErr), receipt.Evidence, receipt.Callbacks)
			require.False(t, s.disabled, "disabled control must have no activity error")
			step(lifetimeFirstError)
			break
		}
		p.Successes++
		if p.FirstRead.IsZero() {
			p.FirstRead = receipt.At
		}
		p.LastRead = receipt.At
		if s.disabled && p.LastRead.Sub(p.FirstRead) >= lifetimeControlSpan {
			step(lifetimeControlEnd)
			break
		}
		f.must(lifetimeWait(phaseCtx), "INDETERMINATE: context-aware activity timer")
	}
	// Only passive metadata/assertions follow the first error, never old SQL,
	// Commit, Rollback, Ping, Close, or session cancellation before proof.
	if s.disabled {
		ctx, cancel := operationContext(phaseCtx)
		f.noteOldOperation(old, "rollback")
		err := old.Rollback(ctx)
		cancel()
		f.must(err, "disabled control explicit A rollback must actually return nil")
		p.RolledBack = true
		step(lifetimeReleased)
	}
	step(lifetimePreB)
	p.PreB = f.evidenceState(phaseCtx)
	require.Equal(t, fenceState{Epoch: 1, Owner: "old"}, p.PreB, "UNSAFE: pre-B old guard/mutation not rolled back")
	step(lifetimeB)
	for {
		f.must(phaseCtx.Err(), "INDETERMINATE: original takeover deadline")
		tx := f.beginContext(phaseCtx, f.takeover)
		invoked, err := f.evidenceTakeover(phaseCtx, tx)
		at := time.Now()
		t.Logf("LIFETIME_B elapsed=%s commit_invoked=%t SQLSTATE=%s error=%v", at.Sub(p.Started), invoked, sqlState(err), safeError(err))
		if err == nil {
			p.TakeoverCommitted, p.TakeoverAt = invoked, at
			break
		}
		require.False(t, invoked, "INDETERMINATE: never retry a COMMIT failure")
		require.Equal(t, "55P03", sqlState(err), "INDETERMINATE: only lock-timeout UPDATE retries")
		f.evidenceRollback(phaseCtx, tx) // Actual nil rollback, not ErrTxClosed.
	}
	p.PostB = f.evidenceState(phaseCtx)
	require.Equal(t, fenceState{Epoch: 2, Owner: "new", Counter: 1}, p.PostB, "UNSAFE: independent post-B fence/mutations before old I/O")
	if f.engine == "cockroach" {
		p.PreCommit = f.sessionVisibility(phaseCtx, p.Old, p.Observer)
		require.True(t, lifetimeVisibility(p.PreCommit, p.Old, p.Observer), "INDETERMINATE: complete visibility with exact observer required; old may remain present")
	}
	p.ProofAt = time.Now()
	f.must(phaseCtx.Err(), "INDETERMINATE: independent proof within original deadline")
	require.True(t, p.independent(), "INDETERMINATE: complete independent proof before old I/O")
	step(lifetimeProof)
	t.Logf("LIFETIME_INDEPENDENT_PROOF takeover_elapsed=%s proof_elapsed=%s pre=%+v post=%+v", p.TakeoverAt.Sub(p.Started), p.ProofAt.Sub(p.Started), p.PreB, p.PostB)
	// Recovery measurement ends above. All following operations use ordinary
	// five-second bounds under the original sixty-second case context.
	if !s.disabled {
		commitErr := f.commit(old) // Exactly once; late SQLSTATE is never original cause.
		p.OldCommitFailed = commitErr != nil
		require.True(t, p.OldCommitFailed, "UNSAFE: successful stale A Commit")
		step(lifetimeOldDone)
	}
	step(lifetimeRecheck)
	p.Recheck = f.evidenceState(f.ctx)
	require.Equal(t, fenceState{Epoch: 2, Owner: "new", Counter: 1}, p.Recheck, "UNSAFE: old row/counter after old completion")
	if f.engine == "cockroach" {
		p.After = f.sessionVisibility(f.ctx, p.Old, p.Observer)
		require.True(t, lifetimeVisibility(p.After, p.Old, p.Observer), "INDETERMINATE: complete visibility after old completion; old may remain present")
	}
	step(lifetimeNew)
	f.newWriter(0)
	p.Final = f.evidenceState(f.ctx)
	require.Equal(t, fenceState{Epoch: 2, Owner: "new", Counter: 2, NewCount: 1}, p.Final)
	step(lifetimeDone)
	require.True(t, s.complete(), "actual old-operation ordering")
	cause := "unknown"
	if lifetimeCause(f.engine, p.Original) {
		cause = "observed_original_25P04"
		if f.engine == "cockroach" {
			cause = "ENGINE_MAPPED_TRANSACTION_TIMEOUT"
		}
	} else if s.disabled {
		cause = "disabled_control"
	} else {
		t.Log("LIFETIME_ROLLBACK_OUTCOME total_cause=unknown StrictTotalCauseQualified=false")
	}
	var firstErrorElapsed time.Duration
	if p.Original.Err != nil {
		firstErrorElapsed = p.Original.At.Sub(p.Started)
	}
	t.Logf("LIFETIME_EVIDENCE engine=%s policy=%s actual_isolation=%q setting=transaction_timeout actual_timeout=%s idle_timeout=0s statement_timeout=2s phase_bound=%s activity_interval=%s successes=%d successful_span=%s first_error_present=%t first_error_elapsed=%s cause=%s new_write_within_phase_claim=false",
		f.engine, policy, oldIsolation, timeout, lifetimePhaseTimeout, lifetimeTick, p.Successes, p.LastRead.Sub(p.FirstRead), p.Original.Err != nil, firstErrorElapsed, cause)
	// Deliberately fail unknown cause AFTER independent outcome proof, old Commit,
	// and new-writer validation. Known rollback outcome is not timeout cause.
	require.True(t, p.verified(), "STRICT FAIL: original total-timeout cause, elapsed bounds, activity, and every outcome assertion required")
	qualification := "QUALIFIED_TRANSACTION_LIFETIME_SINGLE_NODE"
	if f.engine == "cockroach" {
		qualification = "QUALIFIED_ENGINE_MAPPED_TRANSACTION_LIFETIME_SINGLE_NODE"
	}
	if s.disabled {
		qualification = "QUALIFIED_DISABLED_CONTROL_ONLY"
	}
	t.Logf("%s engine=%s policy=%s actual_isolation=%q transaction_timeout=%s cause=%s Strict25P04Qualified=%t production_guarantee=false citus_coordinator_local=%t", qualification, f.engine, policy, oldIsolation, timeout, cause, !s.disabled && f.engine != "cockroach" && p.Original.totalCause(), f.engine == "citus")
}

func TestRevisionFenceLifetimeBounds(t *testing.T) {
	t.Parallel()
	start := time.Now()
	for _, test := range []struct {
		name    string
		elapsed time.Duration
		want    bool
	}{
		{"before_timeout", 500*time.Millisecond - time.Nanosecond, false},
		{"at_timeout", 500 * time.Millisecond, true},
		{"at_upper", 1500 * time.Millisecond, true},
		{"past_upper", 1500*time.Millisecond + time.Nanosecond, false},
		{"negative", -time.Nanosecond, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, test.want, lifetimeWithin(start, start.Add(test.elapsed), 500*time.Millisecond, 1500*time.Millisecond))
		})
	}
	parent, cancel := context.WithDeadline(context.Background(), start.Add(lifetimePhaseTimeout))
	defer cancel()
	child, childCancel := operationContext(parent)
	defer childCancel()
	retry, retryCancel := operationContext(child)
	defer retryCancel()
	deadline, _ := retry.Deadline()
	require.Equal(t, start.Add(lifetimePhaseTimeout), deadline, "no per-query 500ms deadline or phase reset")
	cancel()
	require.ErrorIs(t, lifetimeWait(retry), context.Canceled)
	for _, test := range []struct {
		name           string
		count          int
		span           time.Duration
		disabled, want bool
	}{
		{"three_active", 3, 101 * time.Millisecond, false, true},
		{"only_two", 2, time.Second, false, false},
		{"exact_100ms", 3, 100 * time.Millisecond, false, false},
		{"reversed", 3, -time.Second, false, false},
		{"disabled_short", 30, lifetimeControlSpan - time.Nanosecond, true, false},
		{"disabled_span", 31, lifetimeControlSpan, true, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, test.want, lifetimeActive(test.count, start, start.Add(test.span), test.disabled))
		})
	}
}

type lifetimeRow struct {
	err error
}

func (r lifetimeRow) Scan(dest ...any) error {
	if r.err == nil {
		*dest[0].(*int) = 1
	}
	return r.err
}

type lifetimeQuerier struct {
	querier
	err      error
	ctx      context.Context
	recorder *oldErrorRecorder
}

func (q *lifetimeQuerier) QueryRow(ctx context.Context, _ string, _ ...any) pgx.Row {
	q.ctx = ctx
	if code := sqlState(q.err); code != "" {
		q.recorder.wrap(nil)(nil, &pgconn.PgError{Code: code, Severity: "FATAL"})
	}
	return lifetimeRow{err: q.err}
}

func TestRevisionFenceLifetimeReceipt(t *testing.T) {
	t.Parallel()
	for _, err := range []error{nil, io.EOF, &pgconn.PgError{Code: "25P04"}, &pgconn.PgError{Code: "40001"}} {
		r := &oldErrorRecorder{}
		r.setPhase("activity")
		q := &lifetimeQuerier{err: err, recorder: r}
		receipt := lifetimeRead(context.Background(), q, r, func() (bool, byte) { return true, 'I' })
		require.Equal(t, err, receipt.Err, "preserve original error identity")
		require.Equal(t, "activity", receipt.Phase)
		require.NoError(t, receipt.ContextErr, "receipt precedes deferred cancel")
		require.False(t, receipt.Evidence.ContextCanceled)
		require.ErrorIs(t, q.ctx.Err(), context.Canceled, "operation handle released only after evidence")
		require.Equal(t, sqlState(err) == "25P04", receipt.totalCause())
		r.setPhase("commit")
		r.wrap(nil)(nil, &pgconn.PgError{Code: "25P04", Severity: "FATAL"})
		require.Equal(t, sqlState(err) == "25P04", receipt.totalCause(), "late commit callback cannot repair missing original cause")
	}
	r := &oldErrorRecorder{}
	r.setPhase("activity")
	r.wrap(nil)(nil, &pgconn.PgError{Code: "25P04", Severity: "FATAL"})
	receipt := lifetimeReceipt{Err: io.EOF, At: time.Now(), Callbacks: r.snapshot()}
	require.True(t, receipt.totalCause(), "pre-cancel original activity callback may carry the cause")
	receipt.ContextErr = context.Canceled
	require.False(t, receipt.totalCause())
	receipt.ContextErr = nil
	receipt.Callbacks[0].Phase = "commit"
	require.False(t, receipt.totalCause(), "late phase never qualifies")
	receipt.Callbacks[0].Phase = "activity"
	receipt.Callbacks[0].ReceiptUTC = receipt.At.Add(time.Nanosecond)
	require.False(t, receipt.totalCause(), "post-receipt callback never qualifies")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	q := &lifetimeQuerier{err: context.Canceled, recorder: r}
	receipt = lifetimeRead(ctx, q, r, func() (bool, byte) { return false, 'T' })
	require.ErrorIs(t, receipt.ContextErr, context.Canceled)
	require.True(t, receipt.Evidence.ContextCanceled)
	require.False(t, receipt.totalCause())
}

func TestRevisionFenceLifetimeProof(t *testing.T) {
	t.Parallel()
	start := time.Now()
	valid := func() lifetimeProofRecord {
		return lifetimeProofRecord{
			Engine: "postgres", Timeout: 500 * time.Millisecond, Started: start,
			FirstRead: start.Add(10 * time.Millisecond), LastRead: start.Add(400 * time.Millisecond), Successes: 8,
			Original: lifetimeReceipt{Err: &pgconn.PgError{Code: "25P04"}, At: start.Add(550 * time.Millisecond)},
			PreB:     fenceState{Epoch: 1, Owner: "old"}, PostB: fenceState{Epoch: 2, Owner: "new", Counter: 1},
			Recheck: fenceState{Epoch: 2, Owner: "new", Counter: 1}, Final: fenceState{Epoch: 2, Owner: "new", Counter: 2, NewCount: 1},
			TakeoverCommitted: true, OldCommitFailed: true, TakeoverAt: start.Add(time.Second), ProofAt: start.Add(1100 * time.Millisecond),
		}
	}
	require.True(t, valid().verified())
	for _, test := range []struct {
		name  string
		alter func(*lifetimeProofRecord)
	}{
		{"EOF_no_original_code", func(p *lifetimeProofRecord) { p.Original.Err = io.EOF }},
		{"serialization_not_total_cause", func(p *lifetimeProofRecord) { p.Original.Err = &pgconn.PgError{Code: "40001"} }},
		{"client_canceled", func(p *lifetimeProofRecord) { p.Original.ContextErr = context.Canceled }},
		{"error_too_early", func(p *lifetimeProofRecord) { p.Original.At = start.Add(499 * time.Millisecond) }},
		{"error_too_late", func(p *lifetimeProofRecord) { p.Original.At = start.Add(1501 * time.Millisecond) }},
		{"insufficient_activity", func(p *lifetimeProofRecord) { p.Successes = 2 }},
		{"span_not_strict", func(p *lifetimeProofRecord) { p.LastRead = p.FirstRead.Add(100 * time.Millisecond) }},
		{"pre_B_epoch", func(p *lifetimeProofRecord) { p.PreB.Epoch = 2 }},
		{"pre_B_old_guard", func(p *lifetimeProofRecord) { p.PreB.Counter = 1 }},
		{"pre_B_old_row", func(p *lifetimeProofRecord) { p.PreB.OldCount = 1 }},
		{"pre_B_new_row", func(p *lifetimeProofRecord) { p.PreB.NewCount = 1 }},
		{"post_B_epoch", func(p *lifetimeProofRecord) { p.PostB.Epoch = 1 }},
		{"post_B_owner", func(p *lifetimeProofRecord) { p.PostB.Owner = "old" }},
		{"post_B_counter", func(p *lifetimeProofRecord) { p.PostB.Counter = 2 }},
		{"post_B_old_row", func(p *lifetimeProofRecord) { p.PostB.OldCount = 1 }},
		{"uncommitted_B", func(p *lifetimeProofRecord) { p.TakeoverCommitted = false }},
		{"late_B", func(p *lifetimeProofRecord) { p.TakeoverAt = start.Add(lifetimePhaseTimeout + time.Nanosecond) }},
		{"late_observer", func(p *lifetimeProofRecord) { p.ProofAt = start.Add(lifetimePhaseTimeout + time.Nanosecond) }},
		{"proof_before_B", func(p *lifetimeProofRecord) { p.ProofAt = p.TakeoverAt.Add(-time.Nanosecond) }},
		{"stale_commit_success", func(p *lifetimeProofRecord) { p.OldCommitFailed = false }},
		{"old_rollback", func(p *lifetimeProofRecord) { p.RolledBack = true }},
		{"recheck_counter", func(p *lifetimeProofRecord) { p.Recheck.Counter = 2 }},
		{"recheck_old_row", func(p *lifetimeProofRecord) { p.Recheck.OldCount = 1 }},
		{"new_counter", func(p *lifetimeProofRecord) { p.Final.Counter = 1 }},
		{"missing_new_row", func(p *lifetimeProofRecord) { p.Final.NewCount = 0 }},
		{"invalid_new_row", func(p *lifetimeProofRecord) { p.Final.InvalidCount = 1 }},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			p := valid()
			test.alter(&p)
			require.False(t, p.verified())
		})
	}
	p := valid()
	p.Timeout, p.Original, p.OldCommitFailed, p.RolledBack = 0, lifetimeReceipt{}, false, true
	p.LastRead, p.TakeoverAt, p.ProofAt = p.FirstRead.Add(lifetimeControlSpan), start.Add(2*time.Second), start.Add(2100*time.Millisecond)
	require.True(t, p.verified(), "qualified disabled control only")
	p.RolledBack = false
	require.False(t, p.verified(), "disabled needs actual explicit rollback")
	p = valid()
	p.Engine = "cockroach"
	p.Old = sessionIdentity{ID: "00000000000000000000000000000001", Application: "old"}
	p.Observer = sessionIdentity{ID: "00000000000000000000000000000002", Application: "observer"}
	p.Before = sessionVisibility{Complete: true, Owned: []sessionIdentity{p.Old, p.Observer}}
	p.PreCommit, p.After = p.Before, p.Before
	p.Original.Phase = "activity"
	p.Original.Err = &pgconn.PgError{Code: "57014", Message: "query execution canceled due to transaction timeout"}
	require.False(t, p.Original.totalCause(), "mapped cause does not change generic strict 25P04")
	require.True(t, p.verified(), "transaction abort can leave the session present")
	p.PreCommit = sessionVisibility{Complete: true, Owned: []sessionIdentity{p.Observer}}
	p.After = p.PreCommit
	require.True(t, p.verified(), "absent old session is also allowed")
	p.After = sessionVisibility{}
	require.False(t, p.verified(), "complete post-Commit visibility is required")
	p.After = p.PreCommit
	p.PreCommit = sessionVisibility{}
	require.False(t, p.independent(), "complete pre-Commit visibility is required")
	p.PreCommit = p.After
	p.Original.Err = nil
	require.True(t, p.independent())
	require.False(t, p.verified(), "known outcome without original error is not cause")
	p.Original.Err = io.EOF
	require.True(t, p.independent(), "rollback outcome can be proved independently")
	require.False(t, p.verified(), "rollback outcome cannot satisfy original cause")
	p.Original.Err = &pgconn.PgError{Code: "57014", Message: "query execution canceled due to statement timeout"}
	require.False(t, p.verified(), "known outcome cannot qualify an unknown wire message")
}

func TestRevisionFenceLifetimeCause(t *testing.T) {
	t.Parallel()
	const message = "query execution canceled due to transaction timeout"
	for _, test := range []struct {
		name   string
		engine string
		alter  func(*lifetimeReceipt)
		want   bool
	}{
		{name: "exact", engine: "cockroach", want: true},
		{name: "postgres_mapping_forbidden", engine: "postgres"},
		{name: "citus_mapping_forbidden", engine: "citus"},
		{name: "yugabyte_mapping_forbidden", engine: "yugabyte"},
		{name: "postgres_generic", engine: "postgres", alter: func(r *lifetimeReceipt) { r.Err = &pgconn.PgError{Code: "25P04"} }, want: true},
		{name: "cockroach_not_generic", engine: "cockroach", alter: func(r *lifetimeReceipt) { r.Err = &pgconn.PgError{Code: "25P04"} }},
		{name: "missing_error", engine: "cockroach", alter: func(r *lifetimeReceipt) { r.Err = nil }},
		{name: "typed_nil", engine: "cockroach", alter: func(r *lifetimeReceipt) { r.Err = (*pgconn.PgError)(nil) }},
		{name: "wrong_code", engine: "cockroach", alter: func(r *lifetimeReceipt) { r.Err = &pgconn.PgError{Code: "40001", Message: message} }},
		{name: "wrong_message", engine: "cockroach", alter: func(r *lifetimeReceipt) { r.Err = &pgconn.PgError{Code: "57014", Message: "credential-canary"} }},
		{name: "wrong_case", engine: "cockroach", alter: func(r *lifetimeReceipt) {
			r.Err = &pgconn.PgError{Code: "57014", Message: "Query execution canceled due to transaction timeout"}
		}},
		{name: "prefix", engine: "cockroach", alter: func(r *lifetimeReceipt) { r.Err = &pgconn.PgError{Code: "57014", Message: "prefix " + message} }},
		{name: "suffix", engine: "cockroach", alter: func(r *lifetimeReceipt) { r.Err = &pgconn.PgError{Code: "57014", Message: message + " "} }},
		{name: "partial", engine: "cockroach", alter: func(r *lifetimeReceipt) { r.Err = &pgconn.PgError{Code: "57014", Message: "transaction timeout"} }},
		{name: "statement", engine: "cockroach", alter: func(r *lifetimeReceipt) {
			r.Err = &pgconn.PgError{Code: "57014", Message: "query execution canceled due to statement timeout"}
		}},
		{name: "guard_phase", engine: "cockroach", alter: func(r *lifetimeReceipt) { r.Phase = "guard" }},
		{name: "mutation_phase", engine: "cockroach", alter: func(r *lifetimeReceipt) { r.Phase = "mutation" }},
		{name: "commit_phase", engine: "cockroach", alter: func(r *lifetimeReceipt) { r.Phase = "commit" }},
		{name: "missing_phase", engine: "cockroach", alter: func(r *lifetimeReceipt) { r.Phase = "" }},
		{name: "context_canceled", engine: "cockroach", alter: func(r *lifetimeReceipt) { r.ContextErr = context.Canceled }},
		{name: "context_deadline", engine: "cockroach", alter: func(r *lifetimeReceipt) { r.ContextErr = context.DeadlineExceeded }},
		{name: "canceled_evidence", engine: "cockroach", alter: func(r *lifetimeReceipt) { r.Evidence.Canceled = true }},
		{name: "deadline_evidence", engine: "cockroach", alter: func(r *lifetimeReceipt) { r.Evidence.DeadlineExceeded = true }},
		{name: "context_canceled_evidence", engine: "cockroach", alter: func(r *lifetimeReceipt) { r.Evidence.ContextCanceled = true }},
		{name: "context_deadline_evidence", engine: "cockroach", alter: func(r *lifetimeReceipt) { r.Evidence.ContextDeadlineExceeded = true }},
		{name: "EOF_evidence", engine: "cockroach", alter: func(r *lifetimeReceipt) { r.Evidence.EOF = true }},
		{name: "unexpected_EOF_evidence", engine: "cockroach", alter: func(r *lifetimeReceipt) { r.Evidence.UnexpectedEOF = true }},
		{name: "network_timeout", engine: "cockroach", alter: func(r *lifetimeReceipt) { r.Evidence.NetTimeout = true }},
		{name: "callback_only", engine: "cockroach", alter: func(r *lifetimeReceipt) {
			r.Err = io.EOF
			r.Callbacks = []oldErrorEvent{{Code: "57014", Phase: "activity", Role: "old"}}
		}},
		{name: "late_callback", engine: "cockroach", alter: func(r *lifetimeReceipt) {
			r.Err = io.EOF
			r.Callbacks = []oldErrorEvent{{Code: "25P04", Phase: "commit", Role: "old"}}
		}},
		{name: "joined_cancellation", engine: "cockroach", alter: func(r *lifetimeReceipt) { r.Err = errors.Join(r.Err, context.Canceled) }},
		{name: "joined_EOF", engine: "cockroach", alter: func(r *lifetimeReceipt) { r.Err = errors.Join(r.Err, io.EOF) }},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			r := lifetimeReceipt{Err: &pgconn.PgError{Code: "57014", Message: message}, Phase: "activity", At: time.Now()}
			if test.alter != nil {
				test.alter(&r)
			}
			require.Equal(t, test.want, lifetimeCause(test.engine, r))
		})
	}
	r := &oldErrorRecorder{}
	r.setPhase("activity")
	q := &lifetimeQuerier{err: &pgconn.PgError{Code: "57014", Message: message}, recorder: r}
	receipt := lifetimeRead(context.Background(), q, r, func() (bool, byte) { return false, 'E' })
	r.setPhase("commit")
	require.Same(t, q.err, receipt.Err)
	require.Equal(t, "activity", receipt.Phase, "phase captured at original call")
	require.NoError(t, receipt.ContextErr)
	require.ErrorIs(t, q.ctx.Err(), context.Canceled)
	require.True(t, lifetimeCause("cockroach", receipt))
	require.False(t, receipt.totalCause())
}

func TestRevisionFenceLifetimeVisibility(t *testing.T) {
	t.Parallel()
	old := sessionIdentity{ID: "00000000000000000000000000000001", Application: "old"}
	observer := sessionIdentity{ID: "00000000000000000000000000000002", Application: "observer"}
	for _, test := range []struct {
		name string
		v    sessionVisibility
		want bool
	}{
		{"old_present", sessionVisibility{Complete: true, Owned: []sessionIdentity{old, observer}}, true},
		{"old_absent", sessionVisibility{Complete: true, Owned: []sessionIdentity{observer}}, true},
		{"incomplete", sessionVisibility{Owned: []sessionIdentity{old, observer}}, false},
		{"missing_observer", sessionVisibility{Complete: true, Owned: []sessionIdentity{old}}, false},
		{"missing_both", sessionVisibility{Complete: true}, false},
		{"duplicate_old", sessionVisibility{Complete: true, Owned: []sessionIdentity{old, old, observer}}, false},
		{"duplicate_observer", sessionVisibility{Complete: true, Owned: []sessionIdentity{observer, observer}}, false},
		{"wrong_old_app", sessionVisibility{Complete: true, Owned: []sessionIdentity{{ID: old.ID, Application: "wrong"}, observer}}, false},
		{"wrong_observer_app", sessionVisibility{Complete: true, Owned: []sessionIdentity{{ID: observer.ID, Application: "wrong"}}}, false},
		{"wrong_observer_ID", sessionVisibility{Complete: true, Owned: []sessionIdentity{{ID: old.ID, Application: observer.Application}}}, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, test.want, lifetimeVisibility(test.v, old, observer))
		})
	}
}

func TestRevisionFenceLifetimeTrace(t *testing.T) {
	t.Parallel()
	for _, disabled := range []bool{false, true} {
		s := &lifetimeTrace{phase: lifetimeSetup, disabled: disabled}
		s.old("query")
		require.NoError(t, s.step(lifetimeActiveA))
		s.old("begin")
		s.old("query")
		s.old("exec")
		if disabled {
			require.NoError(t, s.step(lifetimeControlEnd))
			s.old("rollback")
			require.NoError(t, s.step(lifetimeReleased))
		} else {
			require.NoError(t, s.step(lifetimeFirstError))
		}
		require.NoError(t, s.step(lifetimePreB))
		require.NoError(t, s.step(lifetimeB))
		require.NoError(t, s.step(lifetimeProof))
		if !disabled {
			s.old("commit")
			require.NoError(t, s.step(lifetimeOldDone))
		}
		require.NoError(t, s.step(lifetimeRecheck))
		require.NoError(t, s.step(lifetimeNew))
		require.NoError(t, s.step(lifetimeDone))
		s.old("cleanup_rollback")
		s.old("cleanup_close")
		require.True(t, s.complete())
		s.old("commit")
		require.False(t, s.complete(), "cleanup must not commit A")
	}
	for _, phase := range []lifetimePhase{lifetimeFirstError, lifetimePreB, lifetimeB} {
		for _, op := range []string{"query", "exec", "begin", "commit", "rollback", "ping", "close", "cancel", "cleanup_rollback", "cleanup_close"} {
			s := &lifetimeTrace{phase: phase}
			s.old(op)
			require.Error(t, s.err, "forbidden %s at %s", op, phase)
		}
	}
	for _, next := range []lifetimePhase{lifetimePreB, lifetimeB, lifetimeProof, lifetimeOldDone} {
		s := &lifetimeTrace{phase: lifetimeActiveA}
		require.Error(t, s.step(next), "no observer/B/old completion before first error")
	}
	s := &lifetimeTrace{phase: lifetimeProof}
	s.old("commit")
	s.old("commit")
	require.Error(t, s.err, "only one actual old Commit")
}
