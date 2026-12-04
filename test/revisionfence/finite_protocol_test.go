// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package revisionfence

import (
	"context"
	"errors"
	"fmt"
	"io"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"
)

const finitePhaseTimeout = 15 * time.Second

type finiteStage int

const (
	finitePrefix finiteStage = iota
	finiteTakeover
	finiteProof
	finiteRecheck
	finiteNew
	finiteDone
	finiteCleanup
)

type finiteEvent struct {
	Stage           finiteStage
	Role, Operation string
}

// The array is a fresh value, not a mutable global plan. It specifies request
// shape only; the live trace and independent committed state supply evidence.
func finitePlan() [6]string {
	return [6]string{"begin", "guard", "mutation", "first_read", "second_read", "commit"}
}

type finiteTrace struct {
	stage               finiteStage
	limit, prefix, post int
	events              []finiteEvent
	err                 error
	sealed              bool
}

func (s *finiteTrace) record(role, operation string) {
	s.events = append(s.events, finiteEvent{s.stage, role, operation})
	if role != "old" {
		return
	}
	allowed := false
	switch s.stage {
	case finitePrefix:
		plan := finitePlan()
		allowed = s.limit >= 2 && s.limit <= len(plan) && s.prefix < s.limit && operation == plan[s.prefix]
		s.prefix++
	case finiteProof:
		s.post++
		allowed = s.sealed && s.limit < 6 && operation == "commit" && s.post == 1
	case finiteCleanup:
		allowed = operation == "cleanup_rollback" || operation == "cleanup_close"
	}
	if !allowed && s.err == nil {
		s.err = errors.New("forbidden old-session finite-protocol call")
	}
}

func (s *finiteTrace) step(next finiteStage) error {
	valid := next == s.stage+1
	if s.stage == finitePrefix {
		valid = valid && s.limit >= 2 && s.limit <= 6 && s.prefix == s.limit
	}
	if next == finiteProof {
		valid = valid && s.sealed
	}
	if s.stage == finiteProof {
		valid = valid && s.sealed && ((s.limit == 6 && s.post == 0) || (s.limit < 6 && s.post == 1))
	}
	if !valid && s.err == nil {
		s.err = errors.New("incorrect finite-protocol stage order")
	}
	// A failed transition never moves the state backwards or erases an error.
	if valid {
		s.stage = next
	}
	return s.err
}

func (s *finiteTrace) complete() bool {
	return s.err == nil && s.sealed && s.stage == finiteDone && s.prefix == s.limit &&
		((s.limit == 6 && s.post == 0) || (s.limit >= 2 && s.limit < 6 && s.post == 1))
}

// Only SHOW's exact unknown-setting error can mean absence. A failed SET or
// readback is never downgraded to an optional capability result.
func finiteDisableTotal(show func() error, disable func() error) (absent bool, err error) {
	err = show()
	if sqlState(err) == "42704" {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	return false, disable()
}

func finiteBoundary(r lifetimeReceipt) bool {
	e := r.Evidence
	return r.ContextErr == nil && !errors.Is(r.Err, context.Canceled) && !errors.Is(r.Err, context.DeadlineExceeded) &&
		!e.Canceled && !e.DeadlineExceeded && !e.ContextCanceled && !e.ContextDeadlineExceeded && !e.NetTimeout
}

func finiteStatementError(r lifetimeReceipt) bool {
	pgErr, ok := r.Err.(*pgconn.PgError)
	return ok && pgErr != nil && pgErr.Code == "57014" && r.Phase == "first_read" && finiteBoundary(r) &&
		!r.Evidence.EOF && !r.Evidence.UnexpectedEOF
}

func finiteRetry(commitInvoked bool, r lifetimeReceipt) bool {
	return !commitInvoked && finiteBoundary(r) && sqlState(r.Err) == "55P03" &&
		!r.Evidence.EOF && !r.Evidence.UnexpectedEOF
}

type finiteRunner struct {
	f     *fixture
	ctx   context.Context
	trace *finiteTrace
}

// Every local pgx request has one trace entry at its actual call site. Capture
// the original context and error before canceling the completed operation handle.
func (r *finiteRunner) call(conn *pgx.Conn, role, operation string, request func(context.Context) error) (receipt lifetimeReceipt) {
	if role == "old" {
		phase := operation
		if operation == "first_read" || operation == "second_read" {
			phase = "activity"
		}
		r.f.oldErrors.setPhase(phase)
		r.f.noteOldOperation(conn, operation)
	} else {
		r.trace.record(role, operation)
	}
	return finiteReceive(r.ctx, operation, request, func() (bool, byte) {
		return conn.IsClosed(), conn.PgConn().TxStatus()
	}, func() []oldErrorEvent {
		if role == "old" {
			return r.f.oldErrors.snapshot()
		}
		return nil
	})
}

func finiteReceive(parent context.Context, operation string, request func(context.Context) error, passive func() (bool, byte), callbacks func() []oldErrorEvent) (receipt lifetimeReceipt) {
	ctx, cancel := operationContext(parent)
	defer cancel()
	receipt.Phase = operation
	receipt.Err = request(ctx)
	receipt.ContextErr, receipt.At = ctx.Err(), time.Now()
	closed, status := passive()
	receipt.Evidence = captureCommitEvidence(ctx, receipt.Err, closed, status)
	receipt.Callbacks = callbacks()
	return receipt
}

func (r *finiteRunner) must(receipt lifetimeReceipt) {
	r.f.t.Helper()
	r.f.must(receipt.Err, "finite-protocol "+receipt.Phase)
	require.True(r.f.t, finiteBoundary(receipt), "INDETERMINATE: original request boundary")
}

func (r *finiteRunner) begin(conn *pgx.Conn, role string) pgx.Tx {
	opts := pgx.TxOptions{}
	if r.f.policy == "read_committed" {
		opts.IsoLevel = pgx.ReadCommitted
	}
	var tx pgx.Tx
	receipt := r.call(conn, role, "begin", func(ctx context.Context) (err error) {
		tx, err = conn.BeginTx(ctx, opts) // Exactly one BEGIN, no settings or SHOW.
		return err
	})
	if tx != nil {
		r.f.transactions = append(r.f.transactions, tx) // Fatal assertions still clean up after failed proof.
	}
	r.must(receipt)
	return tx
}

func (r *finiteRunner) guard(tx pgx.Tx, role string, epoch int64, owner string) string {
	var actualEpoch int64
	var actualOwner, isolation string
	r.must(r.call(tx.Conn(), role, "guard", func(ctx context.Context) error {
		return tx.QueryRow(ctx, "UPDATE "+r.f.table("fence")+" SET conflict_counter = conflict_counter + 1 WHERE slot = 1 AND epoch = $1 AND owner = $2 RETURNING epoch, owner, current_setting('transaction_isolation')", epoch, owner).Scan(&actualEpoch, &actualOwner, &isolation)
	}))
	require.Equal(r.f.t, epoch, actualEpoch)
	require.Equal(r.f.t, owner, actualOwner)
	require.Contains(r.f.t, []string{"read uncommitted", "read committed", "repeatable read", "serializable"}, isolation)
	if r.f.policy == "read_committed" {
		if r.f.engine == "cockroach" || r.f.engine == "yugabyte" {
			require.Contains(r.f.t, []string{"read committed", "repeatable read", "serializable"}, isolation, "explicit request may be engine-remapped")
		} else {
			require.Equal(r.f.t, "read committed", isolation)
		}
	}
	r.f.t.Logf("FINITE_ISOLATION role=%s policy=%s actual=%q engine_remapping_caveat=true label_is_not_semantic_proof=true", role, r.f.policy, isolation)
	return isolation
}

func (r *finiteRunner) mutation(tx pgx.Tx, role string, epoch int64, owner string) {
	r.must(r.call(tx.Conn(), role, "mutation", func(ctx context.Context) error {
		tag, err := tx.Exec(ctx, "INSERT INTO "+r.f.table("mutations")+" (key, epoch, owner, value) VALUES ($1, $2, $3, 'payload')", owner+"-distinct-key", epoch, owner)
		if err == nil && tag.RowsAffected() != 1 {
			return errors.New("unexpected finite mutation row count")
		}
		return err
	}))
}

func (r *finiteRunner) commit(tx pgx.Tx, role string) lifetimeReceipt {
	return r.call(tx.Conn(), role, "commit", tx.Commit)
}

func (r *finiteRunner) observe() fenceState {
	r.trace.record("observer", "state")
	return r.f.evidenceState(r.ctx)
}

func (r *finiteRunner) visibility(old, observer sessionIdentity) sessionVisibility {
	r.trace.record("observer", "sessions")
	return r.f.sessionVisibility(r.ctx, old, observer)
}

type finiteProofRecord struct {
	Completed, ActiveError                         bool
	Started, Deadline, TakeoverAt, ProofAt, DoneAt time.Time
	PreB, PostB, Recheck, Final                    fenceState
	TakeoverCommitted, OldCommitInvoked            bool
	OldCommit                                      lifetimeReceipt
	Original                                       lifetimeReceipt
	BoundaryOK                                     bool
}

func (p finiteProofRecord) independent() bool {
	want := fenceState{Epoch: 2, Owner: "new", Counter: 1}
	if p.Completed {
		want.Counter, want.OldCount = 2, 1
		if p.PreB != (fenceState{Epoch: 1, Owner: "old", Counter: 1, OldCount: 1}) ||
			!p.OldCommitInvoked || p.OldCommit.Err != nil || !finiteBoundary(p.OldCommit) ||
			p.OldCommit.At.Before(p.Started) || p.OldCommit.At.After(p.TakeoverAt) {
			return false
		}
	}
	return p.BoundaryOK && p.TakeoverCommitted && p.PostB == want && !p.Started.IsZero() &&
		p.Deadline.After(p.Started) && !p.Deadline.After(p.Started.Add(finitePhaseTimeout)) &&
		!p.TakeoverAt.Before(p.Started) && !p.ProofAt.Before(p.TakeoverAt) && !p.ProofAt.After(p.Deadline)
}

func (p finiteProofRecord) verified() bool {
	if !p.independent() || !p.OldCommitInvoked || !finiteBoundary(p.OldCommit) ||
		p.Recheck != p.PostB || p.DoneAt.Before(p.ProofAt) || p.DoneAt.After(p.Deadline) {
		return false
	}
	want := p.PostB
	want.Counter++
	want.NewCount = 1
	if p.Final != want {
		return false
	}
	if !p.Completed && (p.OldCommit.Err == nil || p.OldCommit.At.Before(p.ProofAt) || p.OldCommit.At.After(p.DoneAt)) {
		return false
	}
	return !p.ActiveError || (!p.Completed && finiteStatementError(p.Original) &&
		!p.Original.At.Before(p.Started) && !p.Original.At.After(p.TakeoverAt))
}

func TestRevisionFenceFiniteProtocol(t *testing.T) {
	cfg := configurationFromEnv(t)
	t.Run("real_update", func(t *testing.T) {
		for _, policy := range []string{"default", "read_committed"} {
			t.Run(policy, func(t *testing.T) {
				for _, test := range []struct {
					name   string
					prefix int
					active bool
				}{
					{"FiniteCompletes", 6, false},
					{"AbandonAfterGuard", 2, false},
					{"AbandonAfterMutation", 3, false},
					{"AbandonAfterFirstRead", 4, false},
					{"AbandonAfterSecondRead", 5, false},
					{"ActiveStatementError", 4, true},
				} {
					t.Run(test.name, func(t *testing.T) { finiteProtocol(t, cfg, policy, test.prefix, test.active) })
				}
			})
		}
	})
}

func finiteProtocol(t *testing.T, cfg configuration, policy string, prefix int, active bool) {
	s := &finiteTrace{limit: prefix}
	// Register before fixture cleanup. Failed-test cleanup is outside proof and
	// never advances a failed schedule to Done or manufactures a qualification.
	t.Cleanup(func() {
		t.Logf("FINITE_TRACE events=%+v prefix_calls=%d postproof_old_calls=%d error=%v cleanup_excluded_from_proof=true", s.events, s.prefix, s.post, s.err)
	})
	f := newFixture(t, cfg, "real_update", policy)
	f.setting(f.old, "statement_timeout", "200ms", false)
	f.setting(f.old, "idle_in_transaction_session_timeout", "500ms", false)
	f.setting(f.takeover, "lock_timeout", "150ms", false)
	f.setting(f.takeover, "statement_timeout", "2s", false)
	f.setting(f.takeover, "idle_in_transaction_session_timeout", "0s", false)
	f.setting(f.observer, "statement_timeout", "2s", false)
	for _, session := range []struct {
		role string
		conn *pgx.Conn
	}{{"old", f.old}, {"takeover", f.takeover}, {"observer", f.observer}} {
		absent, err := finiteDisableTotal(func() error {
			var value string
			return f.scan(session.conn, "SHOW transaction_timeout", nil, &value)
		}, func() error {
			// The existing helper verifies SET 0 and SHOW 0 exactly, failing on
			// every SET/readback error, including 42704 at this later stage.
			f.setting(session.conn, "transaction_timeout", "0s", false)
			return nil
		})
		f.must(err, "finite optional total-timeout probe")
		t.Logf("FINITE_TOTAL role=%s absent=%t disabled_where_present=%t strict_lifetime_profile_unchanged=true", session.role, absent, !absent)
	}
	var oldID, observerID sessionIdentity
	if f.engine == "cockroach" {
		oldID.Application, observerID.Application = f.applications[0], f.applications[2]
		f.must(f.scan(f.old, "SHOW session_id", nil, &oldID.ID), "old session identity before BEGIN")
		f.must(f.scan(f.observer, "SHOW session_id", nil, &observerID.ID), "observer identity before BEGIN")
		require.True(t, f.sessionVisibility(f.ctx, oldID, observerID).matches(oldID, observerID, true), "initial complete session visibility")
	}
	f.oldOperation = func(operation string) {
		s.record("old", operation)
		if !t.Failed() {
			require.NoError(t, s.err, "actual old I/O ordering")
		}
	}
	t.Cleanup(func() {
		if !t.Failed() {
			require.True(t, s.complete(), "sealed proof before fixture cleanup")
		}
		s.stage = finiteCleanup // Monotonic terminal stage, also on Fatal.
	})
	t.Logf("FINITE_CONFIG N=6 Sconfig=200ms Iconfig=500ms phase_bound=%s case_bound=%s per_operation_max=%s setup_outside_N_and_phase=true effective_server_bound_claim=false arbitrary_transaction_TTL=false production_RTO=false", finitePhaseTimeout, caseTimeout, operationTimeout)
	p := finiteProofRecord{Completed: prefix == 6, ActiveError: active}
	p.Started = time.Now() // Immediately before BEGIN; never reset at takeover/proof.
	phaseCtx, cancel := context.WithDeadline(f.ctx, p.Started.Add(finitePhaseTimeout))
	defer cancel()
	p.Deadline, _ = phaseCtx.Deadline()
	r := &finiteRunner{f: f, ctx: phaseCtx, trace: s}
	old := r.begin(f.old, "old")
	isolation := r.guard(old, "old", 1, "old")
	if prefix >= 3 {
		r.mutation(old, "old", 1, "old")
	}
	for i, operation := range []string{"first_read", "second_read"} {
		if prefix < i+4 {
			break
		}
		sql := "SELECT 1 FROM pg_sleep(0.05)"
		if active {
			sql = "SELECT 1 FROM pg_sleep(1)"
		}
		var one int
		receipt := r.call(f.old, "old", operation, func(ctx context.Context) error { return old.QueryRow(ctx, sql).Scan(&one) })
		if active {
			p.Original = receipt
			t.Logf("FINITE_FIRST_ERROR phase=%s elapsed=%s original_context_error=%v evidence=%+v callbacks=%+v cause=unknown generic_57014_is_outcome_only=true", receipt.Phase, receipt.At.Sub(p.Started), safeError(receipt.ContextErr), receipt.Evidence, receipt.Callbacks)
			require.True(t, finiteStatementError(receipt), "INDETERMINATE: first failing SQL must return original PgError 57014 without client/transport contamination")
			break
		}
		r.must(receipt)
		require.Equal(t, 1, one)
	}
	if p.Completed {
		p.OldCommit = r.commit(old, "old")
		p.OldCommitInvoked = true
		r.must(p.OldCommit)
		p.PreB = r.observe()
		require.Equal(t, fenceState{Epoch: 1, Owner: "old", Counter: 1, OldCount: 1}, p.PreB)
	}
	require.NoError(t, s.step(finiteTakeover))
	for attempt := 1; ; attempt++ {
		f.must(phaseCtx.Err(), "INDETERMINATE: original fixed takeover deadline")
		tx := r.begin(f.takeover, "takeover")
		var epoch int64
		var owner string
		receipt := r.call(f.takeover, "takeover", "update", func(ctx context.Context) error {
			return tx.QueryRow(ctx, "UPDATE "+f.table("fence")+" SET epoch = epoch + 1, owner = 'new', conflict_counter = conflict_counter + 1 WHERE slot = 1 AND epoch = 1 AND owner = 'old' RETURNING epoch, owner").Scan(&epoch, &owner)
		})
		invoked := false
		if receipt.Err == nil {
			r.must(receipt)
			require.Equal(t, int64(2), epoch)
			require.Equal(t, "new", owner)
			invoked = true
			receipt = r.commit(tx, "takeover")
		}
		t.Logf("FINITE_B attempt=%d elapsed=%s commit_invoked=%t evidence=%+v", attempt, receipt.At.Sub(p.Started), invoked, receipt.Evidence)
		if receipt.Err == nil {
			r.must(receipt)
			p.TakeoverCommitted, p.TakeoverAt = invoked, receipt.At
			break
		}
		require.True(t, finiteRetry(invoked, receipt), "INDETERMINATE: only original UPDATE 55P03 retries, never COMMIT errors, 40001, XX000, or client cancellation")
		r.must(r.call(f.takeover, "takeover", "rollback", tx.Rollback))
		require.Equal(t, byte('I'), f.takeover.PgConn().TxStatus(), "actual nil rollback and idle status before fresh BEGIN")
	}
	p.PostB = r.observe()
	want := fenceState{Epoch: 2, Owner: "new", Counter: 1}
	if p.Completed {
		want.Counter, want.OldCount = 2, 1
	}
	require.Equal(t, want, p.PostB, "UNSAFE: independent state before any old completion attempt")
	if f.engine == "cockroach" {
		v := r.visibility(oldID, observerID)
		if !p.Completed && !active {
			require.True(t, v.matches(oldID, observerID, false), "INDETERMINATE: abandoned old session absent, exact observer present before old I/O")
		} else {
			require.True(t, lifetimeVisibility(v, oldID, observerID), "complete listing; transaction abort need not terminate session")
		}
	}
	p.ProofAt = time.Now()
	p.BoundaryOK = phaseCtx.Err() == nil
	f.must(phaseCtx.Err(), "INDETERMINATE: independent proof within original phase")
	require.True(t, p.independent(), "complete independent finite-protocol outcome")
	s.sealed = true
	require.NoError(t, s.step(finiteProof))
	t.Logf("FINITE_INDEPENDENT_PROOF takeover_elapsed=%s proof_elapsed=%s state=%+v old_IO_since_prefix=0", p.TakeoverAt.Sub(p.Started), p.ProofAt.Sub(p.Started), p.PostB)
	if !p.Completed {
		p.OldCommit = r.commit(old, "old") // Once, only after independent B/state/session proof.
		p.OldCommitInvoked = true
		require.True(t, p.OldCommit.Err != nil, "UNSAFE: old Commit succeeded after takeover")
		require.True(t, finiteBoundary(p.OldCommit), "INDETERMINATE: old completion client deadline/cancellation")
	}
	t.Logf("FINITE_OLD_COMMIT evidence=%+v callbacks=%+v cause_source=postproof_commit_if_abandoned timestamps=client_receipt_not_server_occurrence", p.OldCommit.Evidence, p.OldCommit.Callbacks)
	require.NoError(t, s.step(finiteRecheck))
	p.Recheck = r.observe()
	require.Equal(t, want, p.Recheck, "UNSAFE: old effects after completion")
	require.NoError(t, s.step(finiteNew))
	newTx := r.begin(f.takeover, "new")
	r.guard(newTx, "new", 2, "new")
	r.mutation(newTx, "new", 2, "new")
	r.must(r.commit(newTx, "new"))
	p.Final = r.observe()
	p.DoneAt = time.Now()
	p.BoundaryOK = p.BoundaryOK && phaseCtx.Err() == nil
	f.must(phaseCtx.Err(), "INDETERMINATE: new writer and final proof within original phase")
	require.NoError(t, s.step(finiteDone))
	require.True(t, s.complete(), "actual old prefix plus separate postproof attempt")
	require.True(t, p.verified(), "full finite-protocol scalar proof")
	cause, source := "unknown", "none"
	if !active && !p.Completed {
		if sqlState(p.OldCommit.Err) == "25P03" {
			cause, source = "observed_25P03", "original_postproof_commit_error"
		}
		for _, event := range p.OldCommit.Callbacks {
			if event.Code == "25P03" {
				cause, source = "observed_25P03", "postproof_commit_callback_snapshot"
			}
		}
	}
	qualification := "QUALIFIED_FINITE_PROTOCOL_SINGLE_NODE"
	if f.engine == "citus" {
		qualification = "COORDINATOR_LOCAL"
	}
	t.Logf("%s profile=finite_protocol engine=%s policy=%s actual_isolation=%q N=6 prefix_calls=%d postproof_old_calls=%d total_elapsed=%s cause=%s cause_source=%s closed=%t original_context_error=%v StrictIdleCauseQualified=false StrictTotalCauseQualified=false arbitrary_transaction_TTL=false production_RTO=false", qualification, f.engine, policy, isolation, s.prefix, s.post, p.DoneAt.Sub(p.Started), cause, source, p.OldCommit.Evidence.ConnIsClosed, safeError(p.OldCommit.ContextErr))
}

func TestRevisionFenceFiniteTrace(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name   string
		prefix int
	}{
		{"complete", 6}, {"guard", 2}, {"mutation", 3}, {"first_read", 4}, {"second_read", 5}, {"active_error", 4},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			s := &finiteTrace{limit: test.prefix}
			plan := finitePlan()
			for _, operation := range plan[:test.prefix] {
				s.record("old", operation)
			}
			require.Equal(t, test.prefix, s.prefix)
			require.NoError(t, s.step(finiteTakeover))
			for range 5 { // More than three fresh UPDATE/rollback attempts is permitted.
				for _, operation := range []string{"begin", "update", "rollback"} {
					s.record("takeover", operation)
				}
			}
			s.record("takeover", "commit")
			s.record("observer", "state")
			s.sealed = true
			require.NoError(t, s.step(finiteProof))
			if test.prefix < 6 {
				s.record("old", "commit")
			}
			require.NoError(t, s.step(finiteRecheck))
			require.NoError(t, s.step(finiteNew))
			for _, operation := range []string{"begin", "guard", "mutation", "commit"} {
				s.record("new", operation)
			}
			require.Equal(t, test.prefix, s.prefix, "new-owner requests never counted as old")
			require.NoError(t, s.step(finiteDone))
			require.True(t, s.complete())
			proofEvents := len(s.events)
			require.NoError(t, s.step(finiteCleanup))
			s.record("old", "cleanup_rollback")
			s.record("old", "cleanup_close")
			require.Len(t, s.events, proofEvents+2)
			require.NoError(t, s.err)
			require.False(t, s.complete(), "cleanup is not proof")
		})
	}
	for _, test := range []struct {
		name string
		run  func(*finiteTrace)
	}{
		{"zero_limit", func(s *finiteTrace) { s.limit = 0; s.record("old", "begin") }},
		{"unknown_limit", func(s *finiteTrace) { s.limit = 7; s.record("old", "begin") }},
		{"extra_setting", func(s *finiteTrace) { s.record("old", "begin"); s.record("old", "exec") }},
		{"unplanned_write", func(s *finiteTrace) { s.record("old", "mutation") }},
		{"unknown_operation", func(s *finiteTrace) { s.record("old", "unknown") }},
		{"early_takeover", func(s *finiteTrace) { _ = s.step(finiteTakeover) }},
		{"skipped_stage", func(s *finiteTrace) { _ = s.step(finiteProof) }},
		{"unsealed_proof", func(s *finiteTrace) { s.stage = finiteTakeover; _ = s.step(finiteProof) }},
		{"backward_stage", func(s *finiteTrace) {
			s.stage = finiteProof
			_ = s.step(finitePrefix)
			require.Equal(t, finiteProof, s.stage)
		}},
		{"unsealed_commit", func(s *finiteTrace) { s.stage = finiteProof; s.record("old", "commit") }},
		{"duplicate_commit", func(s *finiteTrace) {
			s.stage = finiteProof
			s.sealed = true
			s.record("old", "commit")
			s.record("old", "commit")
		}},
		{"complete_extra_commit", func(s *finiteTrace) { s.limit = 6; s.stage = finiteProof; s.sealed = true; s.record("old", "commit") }},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			s := &finiteTrace{limit: 2}
			test.run(s)
			require.Error(t, s.err)
			original := s.err
			s.stage = finiteCleanup
			s.record("old", "cleanup_close")
			require.Same(t, original, s.err, "failed cleanup cannot erase a violation")
			require.False(t, s.complete())
		})
	}
	for _, operation := range []string{"query", "exec", "begin", "commit", "rollback", "ping", "close", "cancel", "cleanup_close", "cleanup_rollback"} {
		t.Run("before_proof_"+operation, func(t *testing.T) {
			t.Parallel()
			s := &finiteTrace{stage: finiteTakeover, limit: 2, prefix: 2}
			s.record("old", operation)
			require.Error(t, s.err)
		})
	}
	plan := finitePlan()
	plan[0] = "mutated"
	require.Equal(t, "begin", finitePlan()[0], "no shared mutable plan")
}

func TestRevisionFenceFiniteContext(t *testing.T) {
	t.Parallel()
	for _, remaining := range []time.Duration{60 * time.Second, 3 * time.Second} {
		t.Run(remaining.String(), func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				parent, parentCancel := context.WithDeadline(context.Background(), start.Add(remaining))
				defer parentCancel()
				phase, phaseCancel := context.WithDeadline(parent, start.Add(finitePhaseTimeout))
				defer phaseCancel()
				deadline, _ := phase.Deadline()
				require.Equal(t, start.Add(min(remaining, finitePhaseTimeout)), deadline)
				first, firstCancel := operationContext(phase)
				defer firstCancel()
				firstDeadline, _ := first.Deadline()
				require.Equal(t, start.Add(min(operationTimeout, remaining)), firstDeadline)
				time.Sleep(time.Until(deadline) - time.Second)
				for _, role := range []string{"old", "takeover_begin", "takeover_update", "rollback", "observer", "postproof_commit", "new_writer"} {
					child, cancel := operationContext(phase)
					got, _ := child.Deadline()
					require.Equal(t, deadline, got, role+" cannot reset the phase")
					cancel()
				}
				time.Sleep(time.Second)
				synctest.Wait()
				require.ErrorIs(t, phase.Err(), context.DeadlineExceeded, "future timer actually fired")
				late, lateCancel := operationContext(phase)
				defer lateCancel()
				require.ErrorIs(t, late.Err(), context.DeadlineExceeded)
			})
		})
	}
}

func TestRevisionFenceFiniteOptionalTotal(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name            string
		showErr, setErr error
		absent          bool
		sets            int
	}{
		{"present", nil, nil, false, 1},
		{"absent", &pgconn.PgError{Code: "42704"}, nil, true, 0},
		{"unsupported_not_absent", &pgconn.PgError{Code: "0A000"}, nil, false, 0},
		{"permission", &pgconn.PgError{Code: "42501"}, nil, false, 0},
		{"internal", &pgconn.PgError{Code: "XX000"}, nil, false, 0},
		{"EOF", io.EOF, nil, false, 0},
		{"deadline", context.DeadlineExceeded, nil, false, 0},
		{"set_unknown_not_absent", nil, &pgconn.PgError{Code: "42704"}, false, 1},
		{"set_fails", nil, &pgconn.PgError{Code: "42501"}, false, 1},
		{"readback_mismatch", nil, errors.New("exact readback mismatch"), false, 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			shows, sets := 0, 0
			absent, err := finiteDisableTotal(func() error { shows++; return test.showErr }, func() error { sets++; return test.setErr })
			require.Equal(t, test.absent, absent)
			require.Equal(t, 1, shows)
			require.Equal(t, test.sets, sets)
			want := test.showErr
			if test.absent || want == nil {
				want = test.setErr
			}
			require.Equal(t, want, err, "no error is silently discarded except SHOW 42704")
		})
	}
}

func TestRevisionFenceFiniteReceipt(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name string
		err  error
	}{
		{"success", nil}, {"statement", &pgconn.PgError{Code: "57014"}}, {"EOF", io.EOF}, {"unexpected_EOF", io.ErrUnexpectedEOF},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			var originalCtx context.Context
			calls := 0
			r := finiteReceive(context.Background(), "first_read", func(ctx context.Context) error {
				originalCtx = ctx
				calls++
				return test.err
			}, func() (bool, byte) { return test.err == io.EOF, 'E' }, func() []oldErrorEvent { return nil })
			require.Equal(t, 1, calls)
			require.Equal(t, test.err, r.Err)
			require.NoError(t, r.ContextErr, "receipt captured before deferred cancellation")
			require.False(t, r.Evidence.ContextCanceled)
			require.ErrorIs(t, originalCtx.Err(), context.Canceled, "completed handle released afterwards")
			require.Equal(t, test.name == "statement", finiteStatementError(r))
		})
	}
	for _, test := range []struct {
		name  string
		alter func(*lifetimeReceipt)
	}{
		{"context", func(r *lifetimeReceipt) { r.ContextErr = context.Canceled }},
		{"deadline_context", func(r *lifetimeReceipt) { r.ContextErr = context.DeadlineExceeded }},
		{"canceled", func(r *lifetimeReceipt) { r.Evidence.Canceled = true }},
		{"deadline", func(r *lifetimeReceipt) { r.Evidence.DeadlineExceeded = true }},
		{"original_context_canceled", func(r *lifetimeReceipt) { r.Evidence.ContextCanceled = true }},
		{"original_context_deadline", func(r *lifetimeReceipt) { r.Evidence.ContextDeadlineExceeded = true }},
		{"network_timeout", func(r *lifetimeReceipt) { r.Evidence.NetTimeout = true }},
		{"EOF_flag", func(r *lifetimeReceipt) { r.Evidence.EOF = true }},
		{"unexpected_EOF_flag", func(r *lifetimeReceipt) { r.Evidence.UnexpectedEOF = true }},
		{"wrong_phase", func(r *lifetimeReceipt) { r.Phase = "commit" }},
		{"wrong_code", func(r *lifetimeReceipt) { r.Err = &pgconn.PgError{Code: "40001"} }},
		{"wrapped_not_original", func(r *lifetimeReceipt) { r.Err = fmt.Errorf("wrapped: %w", r.Err) }},
		{"joined_cancel", func(r *lifetimeReceipt) { r.Err = errors.Join(r.Err, context.Canceled) }},
		{"joined_EOF", func(r *lifetimeReceipt) { r.Err = errors.Join(r.Err, io.EOF) }},
		{"nil", func(r *lifetimeReceipt) { r.Err = nil }},
		{"typed_nil", func(r *lifetimeReceipt) { r.Err = (*pgconn.PgError)(nil) }},
		{"callback_only", func(r *lifetimeReceipt) {
			r.Err = io.EOF
			r.Callbacks = []oldErrorEvent{{Code: "57014", Phase: "activity"}}
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			r := lifetimeReceipt{Err: &pgconn.PgError{Code: "57014"}, Phase: "first_read"}
			test.alter(&r)
			require.False(t, finiteStatementError(r))
		})
	}
	for _, code := range []string{"55P03", "40001", "XX000", "57014", "25P03"} {
		for _, invoked := range []bool{false, true} {
			r := lifetimeReceipt{Err: &pgconn.PgError{Code: code}}
			require.Equal(t, code == "55P03" && !invoked, finiteRetry(invoked, r))
			r.ContextErr = context.Canceled
			require.False(t, finiteRetry(invoked, r))
		}
	}
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		r := finiteReceive(ctx, "first_read", func(ctx context.Context) error {
			<-ctx.Done()
			return &pgconn.PgError{Code: "57014"}
		}, func() (bool, byte) { return true, 'E' }, func() []oldErrorEvent { return nil })
		require.ErrorIs(t, r.ContextErr, context.DeadlineExceeded)
		require.True(t, r.Evidence.ContextDeadlineExceeded)
		require.False(t, finiteStatementError(r), "real future client deadline cannot qualify server outcome")
	})
}

func TestRevisionFenceFiniteProof(t *testing.T) {
	t.Parallel()
	start := time.Now()
	valid := func() finiteProofRecord {
		return finiteProofRecord{
			Started: start, Deadline: start.Add(finitePhaseTimeout), TakeoverAt: start.Add(time.Second), ProofAt: start.Add(2 * time.Second), DoneAt: start.Add(4 * time.Second),
			PostB: fenceState{Epoch: 2, Owner: "new", Counter: 1}, Recheck: fenceState{Epoch: 2, Owner: "new", Counter: 1},
			Final:             fenceState{Epoch: 2, Owner: "new", Counter: 2, NewCount: 1},
			TakeoverCommitted: true, OldCommitInvoked: true, BoundaryOK: true,
			OldCommit: lifetimeReceipt{Err: io.EOF, At: start.Add(3 * time.Second)},
		}
	}
	require.True(t, valid().verified(), "EOF plus every independent committed-state assertion qualifies outcome, not cause")
	for _, test := range []struct {
		name  string
		alter func(*finiteProofRecord)
	}{
		{"old_commit_success", func(p *finiteProofRecord) { p.OldCommit.Err = nil }},
		{"missing_old_commit", func(p *finiteProofRecord) { p.OldCommitInvoked = false }},
		{"commit_before_proof", func(p *finiteProofRecord) { p.OldCommit.At = p.ProofAt.Add(-time.Nanosecond) }},
		{"old_mutation", func(p *finiteProofRecord) { p.PostB.OldCount = 1 }},
		{"wrong_epoch", func(p *finiteProofRecord) { p.PostB.Epoch = 1 }},
		{"wrong_owner", func(p *finiteProofRecord) { p.PostB.Owner = "old" }},
		{"old_guard_committed", func(p *finiteProofRecord) { p.PostB.Counter = 2 }},
		{"counter_missing", func(p *finiteProofRecord) { p.PostB.Counter = 0 }},
		{"premature_new", func(p *finiteProofRecord) { p.PostB.NewCount = 1 }},
		{"invalid_row", func(p *finiteProofRecord) { p.PostB.InvalidCount = 1 }},
		{"B_not_committed", func(p *finiteProofRecord) { p.TakeoverCommitted = false }},
		{"old_effect_reappears", func(p *finiteProofRecord) { p.Recheck.OldCount = 1 }},
		{"wrong_recheck_counter", func(p *finiteProofRecord) { p.Recheck.Counter = 2 }},
		{"new_missing", func(p *finiteProofRecord) { p.Final.NewCount = 0 }},
		{"new_counter_wrong", func(p *finiteProofRecord) { p.Final.Counter = 1 }},
		{"new_payload_invalid", func(p *finiteProofRecord) { p.Final.InvalidCount = 1 }},
		{"late_B", func(p *finiteProofRecord) { p.TakeoverAt = p.Deadline.Add(time.Nanosecond) }},
		{"late_proof", func(p *finiteProofRecord) { p.ProofAt = p.Deadline.Add(time.Nanosecond) }},
		{"late_new", func(p *finiteProofRecord) { p.DoneAt = p.Deadline.Add(time.Nanosecond) }},
		{"negative_B", func(p *finiteProofRecord) { p.TakeoverAt = p.Started.Add(-time.Nanosecond) }},
		{"proof_before_B", func(p *finiteProofRecord) { p.ProofAt = p.TakeoverAt.Add(-time.Nanosecond) }},
		{"reset_deadline", func(p *finiteProofRecord) { p.Deadline = p.Deadline.Add(time.Second) }},
		{"client_boundary", func(p *finiteProofRecord) { p.BoundaryOK = false }},
		{"commit_client_deadline", func(p *finiteProofRecord) { p.OldCommit.ContextErr = context.DeadlineExceeded }},
		{"timeout_only", func(p *finiteProofRecord) {
			*p = finiteProofRecord{Original: lifetimeReceipt{Err: &pgconn.PgError{Code: "57014"}}, BoundaryOK: true}
		}},
		{"EOF_only", func(p *finiteProofRecord) {
			*p = finiteProofRecord{OldCommit: lifetimeReceipt{Err: io.EOF}, OldCommitInvoked: true}
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			p := valid()
			test.alter(&p)
			require.False(t, p.verified())
		})
	}
	p := valid()
	p.Completed = true
	p.PreB = fenceState{Epoch: 1, Owner: "old", Counter: 1, OldCount: 1}
	p.PostB.Counter, p.PostB.OldCount = 2, 1
	p.Recheck = p.PostB
	p.Final.Counter, p.Final.OldCount = 3, 1
	p.OldCommit = lifetimeReceipt{At: start.Add(500 * time.Millisecond)}
	require.True(t, p.verified(), "all six old requests completed successfully before B")
	p.PreB.Counter = 0
	require.False(t, p.verified(), "completed old guard must commit counter 1")
	p = valid()
	p.ActiveError = true
	p.Original = lifetimeReceipt{Err: &pgconn.PgError{Code: "57014"}, Phase: "first_read", At: start.Add(200 * time.Millisecond)}
	require.True(t, p.verified(), "generic original 57014 plus full rollback outcome, not specific cause")
	p.Original.At = p.TakeoverAt.Add(time.Nanosecond)
	require.False(t, p.verified(), "B cannot precede first failing SQL")
	p = valid()
	p.DoneAt = p.Deadline
	require.True(t, p.verified(), "inclusive experiment boundary")
	p.Deadline, p.DoneAt = start.Add(4*time.Second), start.Add(4*time.Second)
	require.True(t, p.verified(), "shorter parent deadline retained")
}
