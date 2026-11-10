// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"errors"
	"math"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"
)

type fencedTestManager struct {
	backend.RevisionManager // Unexpected control calls panic: activation is external.
	mu                      sync.Mutex
	state                   backend.RevisionState
	reserves                []int64
	publications            []int64
	readyCalls              int
	reserveHook             func(context.Context, backend.RevisionReservation) (backend.RevisionReservation, error)
	publishHook             func(context.Context, int64) error
	readyHook               func(context.Context) error
}

func (m *fencedTestManager) LoadRevisionState(context.Context) (backend.RevisionState, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.state, nil
}

func (m *fencedTestManager) PublishReady(ctx context.Context, claim backend.RevisionClaim, token backend.RevisionToken) error {
	m.mu.Lock()
	m.readyCalls++
	if claim != m.state.Claim || token != m.state.Token {
		m.mu.Unlock()
		return backend.ErrRevisionClaimLost
	}
	m.state.Ready = true
	m.mu.Unlock()
	if m.readyHook != nil {
		return m.readyHook(ctx)
	}
	return nil
}

func (m *fencedTestManager) ReserveRevisions(ctx context.Context, token backend.RevisionToken, count int64) (backend.RevisionReservation, error) {
	m.mu.Lock()
	if token != m.state.Token || !m.state.Ready {
		m.mu.Unlock()
		return backend.RevisionReservation{}, backend.ErrRevisionAdmissionClosed
	}
	m.reserves = append(m.reserves, count)
	r := backend.RevisionReservation{Token: token, Start: m.state.ReservedThrough + 1, EndExclusive: m.state.ReservedThrough + count + 1}
	m.state.ReservedThrough += count
	m.mu.Unlock()
	if m.reserveHook != nil {
		return m.reserveHook(ctx, r)
	}
	return r, nil
}

func (m *fencedTestManager) PublishRevisionWatermark(ctx context.Context, token backend.RevisionToken, revision int64) error {
	m.mu.Lock()
	if token != m.state.Token {
		m.mu.Unlock()
		return backend.ErrRevisionAdmissionClosed
	}
	m.publications = append(m.publications, revision)
	m.state.VisibleRevision = revision
	m.mu.Unlock()
	if m.publishHook != nil {
		return m.publishHook(ctx, revision)
	}
	return nil
}

// reserveCounts returns the reservation sizes requested so far. Extensions run
// in the background, so tests read them under the manager's lock.
func (m *fencedTestManager) reserveCounts() []int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.reserves)
}

func (m *fencedTestManager) reservedThrough() int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.state.ReservedThrough
}

// fencedTestSettle waits until no reservation extension is in flight.
func fencedTestSettle(t *testing.T, s *FencedRevisionSequencer) {
	t.Helper()
	require.Eventually(t, func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.term == nil || s.term.extending == nil
	}, 5*time.Second, time.Millisecond)
}

func fencedTestActivation(epoch, floor, size int64) (backend.RevisionState, backend.RevisionReservation) {
	token := backend.RevisionToken{Epoch: epoch, Owner: "incarnation"}
	s := backend.RevisionState{Active: true, Token: token, Claim: backend.RevisionClaim{ID: epoch, Owner: token.Owner},
		Open: true, Floor: floor, VisibleRevision: floor, ReservedThrough: floor + size}
	return s, backend.RevisionReservation{Token: token, Start: floor + 1, EndExclusive: floor + size + 1}
}

func newFencedTestSequencer(t *testing.T, size int64) (*FencedRevisionSequencer, *fencedTestManager, backend.RevisionToken, <-chan FencedRevisionRecoveryRequest) {
	t.Helper()
	state, r := fencedTestActivation(1, 100, size)
	m := &fencedTestManager{state: state}
	events := make(chan FencedRevisionRecoveryRequest, 16)
	s, err := NewFencedRevisionSequencer(m, FencedRevisionSequencerOptions{StuckWatermarkTimeout: time.Hour,
		OnRecoveryRequest: func(event FencedRevisionRecoveryRequest) { events <- event }})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	require.NoError(t, s.InstallTerm(t.Context(), state, r))
	require.NoError(t, s.MarkReady(t.Context(), state.Claim, state.Token))
	return s, m, state.Token, events
}

func fencedTestReplace(t *testing.T, s *FencedRevisionSequencer, m *fencedTestManager) backend.RevisionState {
	t.Helper()
	m.mu.Lock()
	state, r := fencedTestActivation(m.state.Token.Epoch+1, m.state.ReservedThrough, 10)
	m.state = state
	m.mu.Unlock()
	require.NoError(t, s.InstallTerm(t.Context(), state, r))
	require.NoError(t, s.MarkReady(t.Context(), state.Claim, state.Token))
	state.Ready = true
	return state
}

func fencedTestEvent(t *testing.T, events <-chan FencedRevisionRecoveryRequest) FencedRevisionRecoveryRequest {
	t.Helper()
	select {
	case event := <-events:
		return event
	case <-time.After(5 * time.Second):
		t.Fatal("missing recovery request")
		return FencedRevisionRecoveryRequest{}
	}
}

func TestFencedRevisionSequencerActivationValidation(t *testing.T) {
	t.Parallel()
	state, r := fencedTestActivation(1, 100, 10)
	tests := []struct {
		name   string
		mutate func(*backend.RevisionState, *backend.RevisionReservation)
	}{
		{"inactive", func(s *backend.RevisionState, _ *backend.RevisionReservation) { s.Active = false }},
		{"closed", func(s *backend.RevisionState, _ *backend.RevisionReservation) { s.Open = false }},
		{"already ready", func(s *backend.RevisionState, _ *backend.RevisionReservation) { s.Ready = true }},
		{"bootstrap", func(s *backend.RevisionState, _ *backend.RevisionReservation) { s.Token.Epoch = 0 }},
		{"claim", func(s *backend.RevisionState, _ *backend.RevisionReservation) { s.Claim.ID = 0 }},
		{"owner", func(s *backend.RevisionState, _ *backend.RevisionReservation) { s.Claim.Owner = "other" }},
		{"floor", func(s *backend.RevisionState, _ *backend.RevisionReservation) { s.Floor-- }},
		{"visible", func(s *backend.RevisionState, _ *backend.RevisionReservation) { s.VisibleRevision++ }},
		{"reserved", func(s *backend.RevisionState, _ *backend.RevisionReservation) { s.ReservedThrough++ }},
		{"token", func(_ *backend.RevisionState, r *backend.RevisionReservation) { r.Token.Owner = "other" }},
		{"empty", func(_ *backend.RevisionState, r *backend.RevisionReservation) { r.EndExclusive = r.Start }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			m := &fencedTestManager{state: state}
			s, err := NewFencedRevisionSequencer(m, FencedRevisionSequencerOptions{StuckWatermarkTimeout: time.Hour, OnRecoveryRequest: func(FencedRevisionRecoveryRequest) {}})
			require.NoError(t, err)
			defer s.Close()
			bad, reservation := state, r
			tt.mutate(&bad, &reservation)
			require.ErrorIs(t, s.InstallTerm(t.Context(), bad, reservation), backend.ErrRevisionToken)
		})
	}
	t.Run("actual readiness required", func(t *testing.T) {
		m := &fencedTestManager{state: state}
		s, err := NewFencedRevisionSequencer(m, FencedRevisionSequencerOptions{StuckWatermarkTimeout: time.Hour, OnRecoveryRequest: func(FencedRevisionRecoveryRequest) {}})
		require.NoError(t, err)
		defer s.Close()
		m.state.Ready = true
		require.ErrorIs(t, s.InstallTerm(t.Context(), state, r), backend.ErrRevisionAdmissionClosed)
		m.state = state
		require.NoError(t, s.InstallTerm(t.Context(), state, r))
		_, err = s.Allocate(t.Context(), state.Token, 1)
		require.ErrorIs(t, err, backend.ErrRevisionAdmissionClosed)
		require.ErrorIs(t, s.MarkReady(t.Context(), backend.RevisionClaim{}, state.Token), backend.ErrRevisionClaimLost)
		require.NoError(t, s.MarkReady(t.Context(), state.Claim, state.Token))
		require.Equal(t, 1, m.readyCalls)
		require.ErrorIs(t, s.InstallTerm(t.Context(), state, r), backend.ErrRevisionAdmissionClosed)
	})
}

func TestFencedRevisionSequencerReservationBlock(t *testing.T) {
	t.Parallel()
	// A positive block extends in the background once the unallocated part
	// of the reservation falls to the low-water mark, so the first extension
	// is the configured block (or the shortfall, if larger) and later ones are
	// sized from the measured rate; only the first is deterministic here.
	tests := []struct {
		name         string
		block        int64
		counts       []int64
		wantFirst    int64
		wantReserves []int64 // exact, for the foreground zero-block mode
		wantReserved int64   // exact, for the foreground zero-block mode
	}{
		{name: "block covers many allocations", block: 50, counts: []int64{6, 7, 1, 1}, wantFirst: 50},
		{name: "large allocation exceeds block", block: 5, counts: []int64{6, 20}, wantFirst: 16},
		{name: "zero block reserves the shortfall", block: 0, counts: []int64{6, 7, 1}, wantReserves: []int64{3, 1}, wantReserved: 114},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			state, r := fencedTestActivation(1, 100, 10)
			m := &fencedTestManager{state: state}
			s, err := NewFencedRevisionSequencer(m, FencedRevisionSequencerOptions{StuckWatermarkTimeout: time.Hour,
				ReservationBlock: tt.block, OnRecoveryRequest: func(FencedRevisionRecoveryRequest) {}})
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, s.Close()) })
			require.NoError(t, s.InstallTerm(t.Context(), state, r))
			require.NoError(t, s.MarkReady(t.Context(), state.Claim, state.Token))
			next := int64(101)
			for _, n := range tt.counts {
				a, err := s.Allocate(t.Context(), state.Token, n)
				require.NoError(t, err)
				require.Equal(t, backend.RevisionReservation{Token: state.Token, Start: next, EndExclusive: next + n}, a)
				next += n
			}
			fencedTestSettle(t, s)
			got, err := s.State(t.Context())
			require.NoError(t, err)
			if tt.block == 0 {
				require.Equal(t, tt.wantReserves, m.reserveCounts())
				require.Equal(t, tt.wantReserved, got.ReservedThrough)
			} else {
				require.Equal(t, tt.wantFirst, m.reserveCounts()[0])
				require.GreaterOrEqual(t, got.ReservedThrough, next-1)
			}
			require.Equal(t, m.reservedThrough(), got.ReservedThrough, "local and durable reservations agree")
		})
	}
}

func TestFencedRevisionSequencerRejectsNegativeReservationBlock(t *testing.T) {
	t.Parallel()
	_, err := NewFencedRevisionSequencer(&fencedTestManager{}, FencedRevisionSequencerOptions{StuckWatermarkTimeout: time.Hour,
		ReservationBlock: -1, OnRecoveryRequest: func(FencedRevisionRecoveryRequest) {}})
	require.ErrorIs(t, err, backend.ErrRevisionLimit)
}

func TestFencedRevisionSequencerExactReservationAndAtomicCompletion(t *testing.T) {
	t.Parallel()
	s, m, token, _ := newFencedTestSequencer(t, 10)
	a, err := s.Allocate(t.Context(), token, 6)
	require.NoError(t, err)
	require.Equal(t, backend.RevisionReservation{Token: token, Start: 101, EndExclusive: 107}, a)
	b, err := s.Allocate(t.Context(), token, 7)
	require.NoError(t, err)
	require.Equal(t, int64(107), b.Start)
	require.Equal(t, int64(114), b.EndExclusive)
	require.Equal(t, []int64{3}, m.reserveCounts(), "preserve four unused revisions, reserve only missing three")
	require.NoError(t, s.MarkComplete(t.Context(), token, []int64{105, 103, 104, 105}))
	before, _ := s.State(t.Context())
	require.Equal(t, int64(100), before.VisibleRevision)
	require.ErrorIs(t, s.MarkComplete(t.Context(), token, []int64{101, 114}), backend.ErrRevisionLimit)
	require.ErrorIs(t, s.MarkComplete(t.Context(), token, []int64{101, -1}), backend.ErrRevisionLimit)
	require.ErrorIs(t, s.MarkComplete(t.Context(), token, []int64{100}), backend.ErrRevisionLimit)
	require.Empty(t, m.publications)
	require.NoError(t, s.MarkComplete(t.Context(), token, []int64{102}))
	require.Empty(t, m.publications, "invalid batch did not accept 101")
	require.NoError(t, s.MarkComplete(t.Context(), token, []int64{101}))
	require.Equal(t, []int64{105}, m.publications)
	require.Len(t, s.term.pending, 2, "partially complete allocation retains original age")
	require.NoError(t, s.MarkComplete(t.Context(), token, []int64{101, 105, 106}))
	require.Len(t, s.term.pending, 1)
	require.NoError(t, s.MarkComplete(t.Context(), token, []int64{113, 112, 111, 110, 109, 108, 107}))
	state, err := s.State(t.Context())
	require.NoError(t, err)
	require.Equal(t, int64(113), state.VisibleRevision)
	require.Empty(t, s.term.pending)
	require.Empty(t, s.term.completed)
}

func TestFencedRevisionSequencerReservationFailuresRetire(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		hook func(context.Context, backend.RevisionReservation) (backend.RevisionReservation, error)
	}{
		{"lost ack", func(_ context.Context, r backend.RevisionReservation) (backend.RevisionReservation, error) {
			return r, errors.New("lost ack")
		}},
		{"wrong token", func(_ context.Context, r backend.RevisionReservation) (backend.RevisionReservation, error) {
			r.Token.Epoch++
			return r, nil
		}},
		{"zero token", func(_ context.Context, r backend.RevisionReservation) (backend.RevisionReservation, error) {
			r.Token = backend.RevisionToken{}
			return r, nil
		}},
		{"wrong start", func(_ context.Context, r backend.RevisionReservation) (backend.RevisionReservation, error) {
			r.Start++
			return r, nil
		}},
		{"wrong end", func(_ context.Context, r backend.RevisionReservation) (backend.RevisionReservation, error) {
			r.EndExclusive++
			return r, nil
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			s, m, token, events := newFencedTestSequencer(t, 1)
			m.reserveHook = tt.hook
			r, err := s.Allocate(t.Context(), token, 2)
			require.Error(t, err)
			require.Zero(t, r)
			state, _ := s.State(t.Context())
			require.False(t, state.Ready)
			require.Equal(t, int64(100), state.VisibleRevision)
			require.Empty(t, s.term.pending)
			event := fencedTestEvent(t, events)
			require.Equal(t, token, event.Token)
			require.Equal(t, state.Claim, event.Claim)
			require.Equal(t, FencedRevisionUnknownOutcome, event.Reason)
			_, err = s.Allocate(t.Context(), token, 1)
			require.ErrorIs(t, err, backend.ErrRevisionAdmissionClosed)
			require.Len(t, m.reserveCounts(), 1, "no blind retry")
		})
	}
}

func TestFencedRevisionSequencerPublicationAck(t *testing.T) {
	t.Parallel()
	for _, fail := range []bool{false, true} {
		t.Run(map[bool]string{false: "ack", true: "lost ack"}[fail], func(t *testing.T) {
			t.Parallel()
			s, m, token, events := newFencedTestSequencer(t, 10)
			entered, release := make(chan struct{}), make(chan struct{})
			m.publishHook = func(ctx context.Context, _ int64) error {
				close(entered)
				select {
				case <-release:
				case <-ctx.Done():
					return ctx.Err()
				}
				if fail {
					return errors.New("lost publication ack")
				}
				return nil
			}
			_, err := s.Allocate(t.Context(), token, 1)
			require.NoError(t, err)
			done := make(chan error, 1)
			go func() { done <- s.MarkComplete(t.Context(), token, []int64{101}) }() // test context/Close cancels publication
			<-entered
			state, _ := s.State(t.Context())
			require.Equal(t, int64(100), state.VisibleRevision, "SQL outcome not yet acknowledged")
			_, err = s.Allocate(t.Context(), token, 1)
			require.NoError(t, err, "publisher holds no state/allocation lock")
			close(release)
			err = <-done
			state, _ = s.State(t.Context())
			if fail {
				require.Error(t, err)
				require.Equal(t, int64(100), state.VisibleRevision)
				require.False(t, state.Ready)
				require.NotEmpty(t, s.term.completed, "accepted completion retained on retirement")
				require.Equal(t, FencedRevisionUnknownOutcome, fencedTestEvent(t, events).Reason)
			} else {
				require.NoError(t, err)
				require.Equal(t, int64(101), state.VisibleRevision)
			}
		})
	}
}

func TestFencedRevisionSequencerLateOperationsCannotMutateReplacement(t *testing.T) {
	t.Parallel()
	for _, operation := range []string{"allocate", "complete", "ready"} {
		t.Run(operation, func(t *testing.T) {
			t.Parallel()
			s, m, token, events := newFencedTestSequencer(t, 1)
			entered, release := make(chan struct{}), make(chan struct{})
			block := func(ctx context.Context) error {
				close(entered)
				// Deliberately ignore term cancellation until the test releases the
				// late ACK, bounded by the test lifecycle.
				select {
				case <-release:
				case <-t.Context().Done():
				}
				return nil
			}
			var run func() error
			switch operation {
			case "allocate":
				m.reserveHook = func(ctx context.Context, r backend.RevisionReservation) (backend.RevisionReservation, error) {
					return r, block(ctx)
				}
				run = func() error { _, err := s.Allocate(t.Context(), token, 2); return err }
			case "complete":
				_, err := s.Allocate(t.Context(), token, 1)
				require.NoError(t, err)
				m.publishHook = func(ctx context.Context, _ int64) error { return block(ctx) }
				run = func() error { return s.MarkComplete(t.Context(), token, []int64{101}) }
			case "ready":
				m.readyHook = func(ctx context.Context) error {
					m.mu.Lock()
					epoch := m.state.Token.Epoch
					m.mu.Unlock()
					if epoch == 1 {
						return block(ctx)
					}
					return nil
				}
				run = func() error { return s.MarkReady(t.Context(), backend.RevisionClaim{ID: 1, Owner: token.Owner}, token) }
			}
			done := make(chan error, 1)
			go func() { done <- run() }() // release or test cancellation terminates
			<-entered
			want := fencedTestReplace(t, s, m)
			close(release)
			require.Error(t, <-done)
			got, err := s.State(t.Context())
			require.NoError(t, err)
			require.Equal(t, want, got)
			require.ErrorIs(t, s.RequestRecovery(t.Context(), token, FencedRevisionUnknownOutcome), backend.ErrRevisionAdmissionClosed)
			select {
			case event := <-events:
				t.Fatalf("late task retired new term: %+v", event)
			default:
			}
		})
	}
}

func TestFencedRevisionSequencerBudgetsAndOverflow(t *testing.T) {
	t.Parallel()
	s, m, token, _ := newFencedTestSequencer(t, 1)
	for _, count := range []int64{-1, 0, math.MaxInt64} {
		_, err := s.Allocate(t.Context(), token, count)
		require.Error(t, err)
	}
	_, err := s.Allocate(t.Context(), backend.RevisionToken{}, 1)
	require.ErrorIs(t, err, backend.ErrRevisionToken)
	require.Empty(t, m.reserveCounts())
	require.ErrorIs(t, s.MarkComplete(t.Context(), token, make([]int64, FencedRevisionCompletionLimit+1)), backend.ErrRevisionLimit)
	r, err := s.Allocate(t.Context(), token, fencedRevisionWindow+1)
	require.NoError(t, err, "oversized allocation is allowed only with empty outstanding window")
	require.Equal(t, fencedRevisionWindow+1, r.EndExclusive-r.Start)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = s.Allocate(ctx, token, 1)
	require.ErrorIs(t, err, context.Canceled)
	require.Len(t, m.reserveCounts(), 1)
}

func TestFencedRevisionSequencerCompletionFragmentBudget(t *testing.T) {
	t.Parallel()
	s, _, token, events := newFencedTestSequencer(t, 10000)
	_, err := s.Allocate(t.Context(), token, 9000)
	require.NoError(t, err)
	revisions := make([]int64, FencedRevisionCompletionLimit)
	for i := range revisions {
		revisions[i] = 102 + 2*int64(i)
	}
	require.NoError(t, s.MarkComplete(t.Context(), token, revisions))
	require.Len(t, s.term.completed, FencedRevisionCompletionLimit)
	before := append([]fencedRevisionInterval(nil), s.term.completed...)
	require.ErrorIs(t, s.MarkComplete(t.Context(), token, []int64{101, 9000, 9002}), backend.ErrRevisionLimit)
	require.Equal(t, before, s.term.completed, "no batch delta accepted, including prefix 101")
	state, _ := s.State(t.Context())
	require.Equal(t, int64(100), state.VisibleRevision)
	require.False(t, state.Ready)
	require.Equal(t, FencedRevisionCompletionBudget, fencedTestEvent(t, events).Reason)
}

func TestFencedRevisionSequencerPendingBudgetWakeAndAge(t *testing.T) {
	t.Parallel()
	s, _, token, events := newFencedTestSequencer(t, 10000)
	for range FencedRevisionCompletionLimit {
		_, err := s.Allocate(t.Context(), token, 1)
		require.NoError(t, err)
	}
	require.Len(t, s.term.pending, FencedRevisionCompletionLimit)
	done := make(chan error, 1)
	go func() { _, err := s.Allocate(t.Context(), token, 1); done <- err }() // completion/Close wakes allocation
	require.NoError(t, s.MarkComplete(t.Context(), token, []int64{101}))
	require.NoError(t, <-done)
	s.mu.Lock()
	oldest := s.term.pending[0].issued
	s.mu.Unlock()
	s.checkStuck(oldest.Add(time.Hour + time.Nanosecond))
	event := fencedTestEvent(t, events)
	require.Equal(t, token, event.Token)
	require.Equal(t, FencedRevisionStuckAllocation, event.Reason)
	state, _ := s.State(t.Context())
	require.Equal(t, int64(101), state.VisibleRevision, "recovery never invents completions")
	s.checkStuck(oldest.Add(2 * time.Hour))
	select {
	case <-events:
		t.Fatal("duplicate retirement")
	default:
	}
}

func TestFencedRevisionSequencerPartialCompletionKeepsAge(t *testing.T) {
	t.Parallel()
	s, _, token, events := newFencedTestSequencer(t, 10)
	_, err := s.Allocate(t.Context(), token, 3)
	require.NoError(t, err)
	issued := s.term.pending[0].issued
	require.NoError(t, s.MarkComplete(t.Context(), token, []int64{101, 103}))
	require.Equal(t, issued, s.term.pending[0].issued)
	s.checkStuck(issued.Add(time.Hour + time.Nanosecond))
	require.Equal(t, FencedRevisionStuckAllocation, fencedTestEvent(t, events).Reason)
	state, _ := s.State(t.Context())
	require.Equal(t, int64(101), state.VisibleRevision)
}

func TestFencedRevisionSequencerCancellationAndClose(t *testing.T) {
	t.Parallel()
	for _, op := range []string{"reserve", "publish"} {
		t.Run(op, func(t *testing.T) {
			t.Parallel()
			s, m, token, _ := newFencedTestSequencer(t, 1)
			entered := make(chan struct{})
			block := func(ctx context.Context) error { close(entered); <-ctx.Done(); return ctx.Err() }
			var run func(context.Context) error
			if op == "reserve" {
				m.reserveHook = func(ctx context.Context, r backend.RevisionReservation) (backend.RevisionReservation, error) {
					return r, block(ctx)
				}
				run = func(ctx context.Context) error { _, err := s.Allocate(ctx, token, 2); return err }
			} else {
				_, err := s.Allocate(t.Context(), token, 1)
				require.NoError(t, err)
				m.publishHook = func(ctx context.Context, _ int64) error { return block(ctx) }
				run = func(ctx context.Context) error { return s.MarkComplete(ctx, token, []int64{101}) }
			}
			done := make(chan error, 1)
			go func() { done <- run(t.Context()) }() // Close cancels manager call
			<-entered
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			require.ErrorIs(t, run(ctx), context.Canceled, "gate wait is cancellable")
			require.NoError(t, s.Close())
			require.Error(t, <-done)
		})
	}
}

func TestFencedRevisionSequencerCanceledAckRetiresCapturedTerm(t *testing.T) {
	t.Parallel()
	// A canceled Allocate no longer retires the term: the extension runs on the
	// term's context (TestFencedRevisionSequencerCallerCancelDuringExtensionKeepsTerm).
	for _, operation := range []string{"complete", "ready"} {
		t.Run(operation, func(t *testing.T) {
			t.Parallel()
			s, m, token, events := newFencedTestSequencer(t, 1)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var err error
			switch operation {
			case "complete":
				_, err = s.Allocate(ctx, token, 1)
				require.NoError(t, err)
				m.publishHook = func(context.Context, int64) error { cancel(); return nil }
				err = s.MarkComplete(ctx, token, []int64{101})
			case "ready":
				m.readyHook = func(context.Context) error { cancel(); return nil }
				err = s.MarkReady(ctx, backend.RevisionClaim{ID: 1, Owner: token.Owner}, token)
			}
			require.ErrorIs(t, err, context.Canceled)
			state, err := s.State(t.Context())
			require.NoError(t, err)
			require.False(t, state.Ready)
			require.Equal(t, int64(100), state.VisibleRevision)
			event := fencedTestEvent(t, events)
			require.Equal(t, token, event.Token)
			require.Equal(t, state.Claim, event.Claim)
		})
	}
}

func TestFencedRevisionSequencerConcurrentIssuedPrefix(t *testing.T) {
	t.Parallel()
	s, m, token, _ := newFencedTestSequencer(t, 1)
	const workers = 64
	var wg sync.WaitGroup
	results := make(chan backend.RevisionReservation, workers)
	errors := make(chan error, workers)
	wg.Add(workers)
	for range workers {
		// Test context and sequencer Close cancel any blocked operation; joined below.
		go func() {
			defer wg.Done()
			r, err := s.Allocate(t.Context(), token, 2)
			if err == nil {
				err = s.MarkComplete(t.Context(), token, []int64{r.Start + 1, r.Start})
			}
			results <- r
			errors <- err
		}()
	}
	wg.Wait()
	close(results)
	close(errors)
	for err := range errors {
		require.NoError(t, err)
	}
	seen := make(map[int64]bool, workers)
	for r := range results {
		require.Equal(t, token, r.Token)
		require.Equal(t, int64(2), r.EndExclusive-r.Start)
		require.False(t, seen[r.Start])
		seen[r.Start] = true
	}
	for i := range int64(workers) {
		require.True(t, seen[101+2*i], "issued prefix must have no holes")
	}
	state, err := s.State(t.Context())
	require.NoError(t, err)
	require.Equal(t, int64(100+2*workers), state.VisibleRevision)
	require.Empty(t, s.term.pending)
	require.Empty(t, s.term.completed)
	for i := 1; i < len(m.publications); i++ {
		require.Greater(t, m.publications[i], m.publications[i-1], "publications are serialized")
	}
}

func TestFencedRevisionSequencerMaximumRevision(t *testing.T) {
	t.Parallel()
	state, reservation := fencedTestActivation(1, math.MaxInt64-3, 1)
	m := &fencedTestManager{state: state}
	s, err := NewFencedRevisionSequencer(m, FencedRevisionSequencerOptions{StuckWatermarkTimeout: time.Hour, OnRecoveryRequest: func(FencedRevisionRecoveryRequest) {}})
	require.NoError(t, err)
	defer s.Close()
	require.NoError(t, s.InstallTerm(t.Context(), state, reservation))
	require.NoError(t, s.MarkReady(t.Context(), state.Claim, state.Token))
	r, err := s.Allocate(t.Context(), state.Token, 2)
	require.NoError(t, err)
	require.Equal(t, int64(math.MaxInt64), r.EndExclusive)
	require.Equal(t, []int64{1}, m.reserveCounts())
	require.NoError(t, s.MarkComplete(t.Context(), state.Token, []int64{math.MaxInt64 - 1, math.MaxInt64 - 2}))
	got, err := s.State(t.Context())
	require.NoError(t, err)
	require.Equal(t, int64(math.MaxInt64-1), got.VisibleRevision)
	_, err = s.Allocate(t.Context(), state.Token, 1)
	require.ErrorIs(t, err, backend.ErrRevisionOverflow)
	require.Len(t, m.reserveCounts(), 1, "overflow rejected before another manager call")
}

func TestFencedRevisionSequencerRecoveryQueueNeverDrops(t *testing.T) {
	t.Parallel()
	// No dispatcher in this white-box fixture, so backpressure is deterministic.
	// A full queue rejects installation, never blocks retirement holding mu.
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	m := &fencedTestManager{}
	s := &FencedRevisionSequencer{ctx: ctx, cancel: cancel, manager: m, recovery: make(chan FencedRevisionRecoveryRequest, 2)}
	for epoch := int64(1); epoch <= 2; epoch++ {
		state, r := fencedTestActivation(epoch, epoch*10, 10)
		m.state = state
		require.NoError(t, s.InstallTerm(t.Context(), state, r))
		require.NoError(t, s.RequestRecovery(t.Context(), r.Token, FencedRevisionUnknownOutcome))
	}
	state, r := fencedTestActivation(3, 30, 10)
	m.state = state
	require.ErrorIs(t, s.InstallTerm(t.Context(), state, r), backend.ErrRevisionLimit)
	first := <-s.recovery
	require.Equal(t, int64(1), first.Token.Epoch)
	require.Equal(t, int64(1), first.Claim.ID)
	require.NoError(t, s.InstallTerm(t.Context(), state, r))
	require.NoError(t, s.RequestRecovery(t.Context(), r.Token, FencedRevisionUnknownOutcome))
	require.Equal(t, int64(2), (<-s.recovery).Token.Epoch)
	require.Equal(t, int64(3), (<-s.recovery).Token.Epoch)
	require.NoError(t, s.Close())
}

func TestFencedRevisionSequencerOptions(t *testing.T) {
	t.Parallel()
	for _, options := range []FencedRevisionSequencerOptions{{}, {StuckWatermarkTimeout: time.Second}, {OnRecoveryRequest: func(FencedRevisionRecoveryRequest) {}}, {StuckWatermarkTimeout: -time.Second, OnRecoveryRequest: func(FencedRevisionRecoveryRequest) {}}} {
		_, err := NewFencedRevisionSequencer(&fencedTestManager{}, options)
		require.ErrorIs(t, err, backend.ErrRevisionLimit)
	}
	_, err := NewFencedRevisionSequencer(nil, FencedRevisionSequencerOptions{StuckWatermarkTimeout: time.Second, OnRecoveryRequest: func(FencedRevisionRecoveryRequest) {}})
	require.ErrorIs(t, err, backend.ErrRevisionLimit)
}

func TestFencedRevisionSequencerRejectsRegressingActivationFloor(t *testing.T) {
	t.Parallel()
	s, m, _, _ := newFencedTestSequencer(t, 10)
	state, r := fencedTestActivation(2, 109, 10)
	m.mu.Lock()
	m.state = state
	m.mu.Unlock()
	require.ErrorIs(t, s.InstallTerm(t.Context(), state, r), backend.ErrRevisionAdmissionClosed)
}

func fencedTestPublishWaiters(s *FencedRevisionSequencer) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.term.publishWaiters
}

// Completions accepted while a publish is in flight share the next publish,
// including revisions contiguous with the in-flight target.
func TestFencedRevisionSequencerGroupCommitsPublication(t *testing.T) {
	t.Parallel()
	s, m, token, _ := newFencedTestSequencer(t, 10)
	for range 5 {
		_, err := s.Allocate(t.Context(), token, 1)
		require.NoError(t, err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	m.publishHook = func(context.Context, int64) error {
		once.Do(func() { close(entered); <-release })
		return nil
	}
	results := make(chan error, 5)
	go func() { results <- s.MarkComplete(t.Context(), token, []int64{101}) }()
	<-entered
	for _, revision := range []int64{102, 103, 104, 105} {
		go func() { results <- s.MarkComplete(t.Context(), token, []int64{revision}) }()
	}
	require.Eventually(t, func() bool { return fencedTestPublishWaiters(s) == 5 }, 5*time.Second, time.Millisecond)
	close(release)
	for range 5 {
		require.NoError(t, <-results)
	}
	m.mu.Lock()
	require.Equal(t, []int64{101, 105}, m.publications, "one publish covers every completion that waited")
	m.mu.Unlock()
	state, err := s.State(t.Context())
	require.NoError(t, err)
	require.Equal(t, int64(105), state.VisibleRevision)
	require.Zero(t, fencedTestPublishWaiters(s))
}

// A canceled waiter leaves its completion accepted. Without another writer,
// the stuck check retires the term after the usual timeout.
func TestFencedRevisionSequencerAbandonedCompletionRetires(t *testing.T) {
	t.Parallel()
	s, m, token, events := newFencedTestSequencer(t, 10)
	for range 2 {
		_, err := s.Allocate(t.Context(), token, 1)
		require.NoError(t, err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	m.publishHook = func(context.Context, int64) error {
		once.Do(func() { close(entered); <-release })
		return nil
	}
	first := make(chan error, 1)
	go func() { first <- s.MarkComplete(t.Context(), token, []int64{101}) }()
	<-entered
	ctx, cancel := context.WithCancel(t.Context())
	second := make(chan error, 1)
	go func() { second <- s.MarkComplete(ctx, token, []int64{102}) }()
	require.Eventually(t, func() bool { return fencedTestPublishWaiters(s) == 2 }, 5*time.Second, time.Millisecond)
	cancel()
	require.ErrorIs(t, <-second, context.Canceled)
	close(release)
	require.NoError(t, <-first)

	s.checkStuck(time.Now()) // young: no retirement yet
	state, err := s.State(t.Context())
	require.NoError(t, err)
	require.True(t, state.Ready)
	require.Equal(t, int64(101), state.VisibleRevision)

	s.checkStuck(time.Now().Add(2 * time.Hour))
	require.Equal(t, FencedRevisionStuckAllocation, fencedTestEvent(t, events).Reason)
	state, err = s.State(t.Context())
	require.NoError(t, err)
	require.False(t, state.Ready)
}

// A later writer publishes completions that an earlier waiter abandoned.
func TestFencedRevisionSequencerLaterWriterPublishesAbandonedCompletion(t *testing.T) {
	t.Parallel()
	s, m, token, _ := newFencedTestSequencer(t, 10)
	for range 3 {
		_, err := s.Allocate(t.Context(), token, 1)
		require.NoError(t, err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	m.publishHook = func(context.Context, int64) error {
		once.Do(func() { close(entered); <-release })
		return nil
	}
	first := make(chan error, 1)
	go func() { first <- s.MarkComplete(t.Context(), token, []int64{101}) }()
	<-entered
	ctx, cancel := context.WithCancel(t.Context())
	second := make(chan error, 1)
	go func() { second <- s.MarkComplete(ctx, token, []int64{102}) }()
	require.Eventually(t, func() bool { return fencedTestPublishWaiters(s) == 2 }, 5*time.Second, time.Millisecond)
	cancel()
	require.ErrorIs(t, <-second, context.Canceled)
	close(release)
	require.NoError(t, <-first)
	require.NoError(t, s.MarkComplete(t.Context(), token, []int64{103}))
	state, err := s.State(t.Context())
	require.NoError(t, err)
	require.Equal(t, int64(103), state.VisibleRevision)
	s.checkStuck(time.Now().Add(2 * time.Hour))
	state, err = s.State(t.Context())
	require.NoError(t, err)
	require.True(t, state.Ready)
}

func newFencedTestBlockSequencer(t *testing.T, size, block int64) (*FencedRevisionSequencer, *fencedTestManager, backend.RevisionState, <-chan FencedRevisionRecoveryRequest) {
	t.Helper()
	state, r := fencedTestActivation(1, 100, size)
	m := &fencedTestManager{state: state}
	events := make(chan FencedRevisionRecoveryRequest, 16)
	s, err := NewFencedRevisionSequencer(m, FencedRevisionSequencerOptions{StuckWatermarkTimeout: time.Hour,
		ReservationBlock: block, OnRecoveryRequest: func(event FencedRevisionRecoveryRequest) { events <- event }})
	require.NoError(t, err)
	require.NoError(t, s.InstallTerm(t.Context(), state, r))
	require.NoError(t, s.MarkReady(t.Context(), state.Claim, state.Token))
	return s, m, state, events
}

// TestFencedRevisionSequencerPrefetchesBeforeExhaustion holds a background
// extension in flight and requires allocations that still fit the current
// reservation to proceed without waiting for it.
func TestFencedRevisionSequencerPrefetchesBeforeExhaustion(t *testing.T) {
	t.Parallel()
	s, m, state, events := newFencedTestBlockSequencer(t, 10, 100)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	entered, release := make(chan struct{}), make(chan struct{})
	var first sync.Once
	m.reserveHook = func(_ context.Context, r backend.RevisionReservation) (backend.RevisionReservation, error) {
		// Hold only the first extension; the fast rate measured here makes the
		// sequencer prefetch a larger one as soon as the first lands.
		first.Do(func() {
			close(entered)
			<-release
		})
		return r, nil
	}
	// 8 of 10 used leaves 2, below 30% of the 100 block: extend in the background.
	_, err := s.Allocate(t.Context(), state.Token, 8)
	require.NoError(t, err)
	<-entered
	for want := int64(109); want <= 110; want++ {
		r, err := s.Allocate(t.Context(), state.Token, 1)
		require.NoError(t, err, "fits the current reservation while the extension is in flight")
		require.Equal(t, want, r.Start)
	}
	// The reservation is spent: the next allocation waits for the extension.
	got := make(chan backend.RevisionReservation, 1)
	go func() {
		r, err := s.Allocate(t.Context(), state.Token, 1)
		assert.NoError(t, err)
		got <- r
	}()
	select {
	case <-got:
		t.Fatal("allocation beyond the reservation must wait for the extension")
	case <-time.After(20 * time.Millisecond):
	}
	close(release)
	require.Equal(t, int64(111), (<-got).Start)
	fencedTestSettle(t, s)
	require.Equal(t, int64(100), m.reserveCounts()[0], "the first extension is the configured block")
	current, err := s.State(t.Context())
	require.NoError(t, err)
	require.True(t, current.Ready)
	require.GreaterOrEqual(t, current.ReservedThrough, int64(210))
	require.Equal(t, m.reservedThrough(), current.ReservedThrough, "local and durable reservations agree")
	require.Empty(t, events)
}

// TestFencedRevisionSequencerCallerCancelDuringExtensionKeepsTerm cancels the
// allocation that needed an extension while the extension is in flight. The
// caller gets its cancellation, but the term stays ready, the extension lands,
// and no recovery is requested.
func TestFencedRevisionSequencerCallerCancelDuringExtensionKeepsTerm(t *testing.T) {
	t.Parallel()
	s, m, state, events := newFencedTestBlockSequencer(t, 1, 10)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	ctx, cancel := context.WithCancel(t.Context())
	release := make(chan struct{})
	m.reserveHook = func(_ context.Context, r backend.RevisionReservation) (backend.RevisionReservation, error) {
		cancel()
		<-release
		return r, nil
	}
	_, err := s.Allocate(ctx, state.Token, 2)
	require.ErrorIs(t, err, context.Canceled)
	close(release)
	fencedTestSettle(t, s)
	current, err := s.State(t.Context())
	require.NoError(t, err)
	require.True(t, current.Ready, "a caller's cancellation does not retire the term")
	require.Equal(t, m.reservedThrough(), current.ReservedThrough)
	r, err := s.Allocate(t.Context(), state.Token, 2)
	require.NoError(t, err)
	require.Equal(t, int64(101), r.Start, "the canceled allocation took no revisions")
	require.Empty(t, events)
}

// TestFencedRevisionSequencerAdaptiveBlock checks that extensions grow to last
// fencedRevisionExtensionTarget at the measured rate, stop at
// fencedRevisionMaxBlockFactor blocks, and shrink back when the rate drops.
func TestFencedRevisionSequencerAdaptiveBlock(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		const block = 100
		s, m, state, _ := newFencedTestBlockSequencer(t, block, block)
		defer func() { require.NoError(t, s.Close()) }()
		allocate := func(n int64) {
			t.Helper()
			_, err := s.Allocate(t.Context(), state.Token, n)
			require.NoError(t, err)
			synctest.Wait() // the started extension lands
		}
		// The activation reserved 101..200. Using 70 leaves 30, the low-water
		// mark of a 100 block: the first extension is the configured block.
		allocate(70)
		require.Equal(t, []int64{block}, m.reserveCounts())

		// 100 more in 1s leaves 30 of 301, and 100/s for the 10s target asks
		// for 1000.
		time.Sleep(time.Second)
		allocate(100)
		require.Equal(t, []int64{block, 1000}, m.reserveCounts())

		// 1000 in 10ms would ask for 1,000,000: capped at 16 blocks.
		time.Sleep(10 * time.Millisecond)
		allocate(1000)
		require.Equal(t, []int64{block, 1000, 16 * block}, m.reserveCounts())

		// 1600 over ten minutes asks for about 27: the configured block again.
		time.Sleep(10 * time.Minute)
		allocate(16 * block)
		require.Equal(t, []int64{block, 1000, 16 * block, block}, m.reserveCounts())
		current, err := s.State(t.Context())
		require.NoError(t, err)
		require.Equal(t, m.reservedThrough(), current.ReservedThrough)
	})
}

// The lock-free admission snapshot read by per-request leadership checks
// must follow every term transition that the locked state goes through.
func TestFencedRevisionSequencerAdmissionSnapshot(t *testing.T) {
	t.Parallel()
	admitted := func(s *FencedRevisionSequencer, ready bool) (backend.RevisionToken, bool) {
		a, ok := s.admitted(ready)
		if !ok {
			return backend.RevisionToken{}, false
		}
		return a.token, true
	}
	tests := []struct {
		name string
		end  func(t *testing.T, s *FencedRevisionSequencer, m *fencedTestManager, token backend.RevisionToken)
		// replaced reports that a newer term is admitted after end.
		replaced bool
	}{
		{name: "retired", end: func(t *testing.T, s *FencedRevisionSequencer, _ *fencedTestManager, token backend.RevisionToken) {
			require.NoError(t, s.RequestRecovery(t.Context(), token, FencedRevisionUnknownOutcome))
		}},
		{name: "closed", end: func(t *testing.T, s *FencedRevisionSequencer, _ *fencedTestManager, _ backend.RevisionToken) {
			require.NoError(t, s.Close())
		}},
		{name: "replaced", replaced: true, end: func(t *testing.T, s *FencedRevisionSequencer, m *fencedTestManager, _ backend.RevisionToken) {
			fencedTestReplace(t, s, m)
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			state, r := fencedTestActivation(1, 100, 10)
			m := &fencedTestManager{state: state}
			s, err := NewFencedRevisionSequencer(m, FencedRevisionSequencerOptions{StuckWatermarkTimeout: time.Hour,
				OnRecoveryRequest: func(FencedRevisionRecoveryRequest) {}})
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, s.Close()) })

			_, ok := admitted(s, false)
			require.False(t, ok, "no term installed")

			require.NoError(t, s.InstallTerm(t.Context(), state, r))
			got, ok := admitted(s, false)
			require.True(t, ok)
			require.Equal(t, state.Token, got)
			_, ok = admitted(s, true)
			require.False(t, ok, "installed but not ready")

			require.NoError(t, s.MarkReady(t.Context(), state.Claim, state.Token))
			got, ok = admitted(s, true)
			require.True(t, ok)
			require.Equal(t, state.Token, got)

			before := s.admission.Load()
			require.NoError(t, before.ctx.Err())
			tc.end(t, s, m, state.Token)
			// The old term's snapshot reads closed through its context
			// whatever replaces it.
			require.Error(t, before.ctx.Err(), "the old term's context must be cancelled")
			got, ok = admitted(s, true)
			if tc.replaced {
				require.True(t, ok)
				require.NotEqual(t, state.Token, got)
				require.Equal(t, m.state.Token, got)
				return
			}
			require.False(t, ok)
			_, ok = admitted(s, false)
			require.False(t, ok)
			// The stored snapshot itself is republished closed, not only
			// read closed through the cancelled context.
			after := s.admission.Load()
			require.NotNil(t, after)
			require.Equal(t, state.Token, after.token)
			require.False(t, after.ready, "snapshot still ready after the term ended")
			require.False(t, after.open, "snapshot still open after the term ended")
		})
	}
}
