// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"math"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"
)

func TestFirstIncompleteRevisionIntervals(t *testing.T) {
	t.Parallel()
	issued := time.Now()
	for _, tc := range []struct {
		name          string
		pending       []fencedRevisionAllocation
		completed     []fencedRevisionInterval
		visible, want int64
		found         bool
	}{
		{"huge completed", []fencedRevisionAllocation{{fencedRevisionInterval{1, math.MaxInt64}, issued}}, []fencedRevisionInterval{{1, math.MaxInt64}}, 0, 0, false},
		{"huge last hole", []fencedRevisionAllocation{{fencedRevisionInterval{1, math.MaxInt64}, issued}}, []fencedRevisionInterval{{1, math.MaxInt64 - 1}}, 0, math.MaxInt64 - 1, true},
		{"visible max", []fencedRevisionAllocation{{fencedRevisionInterval{1, math.MaxInt64}, issued}}, nil, math.MaxInt64, 0, false},
		{"partial", []fencedRevisionAllocation{{fencedRevisionInterval{1, 6}, issued}}, []fencedRevisionInterval{{3, 4}, {5, 6}}, 2, 4, true},
		{"higher allocation", []fencedRevisionAllocation{{fencedRevisionInterval{1, 3}, issued}, {fencedRevisionInterval{3, 5}, issued}}, []fencedRevisionInterval{{1, 4}}, 0, 4, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, age, found := firstIncompleteRevision(tc.pending, tc.completed, tc.visible)
			require.Equal(t, tc.found, found)
			require.Equal(t, tc.want, r)
			if found {
				require.Equal(t, issued, age)
			}
		})
	}
}

func publicationTestSequencer(t *testing.T) (*FencedRevisionSequencer, *fencedTestManager, backend.RevisionToken, chan FencedRevisionRecoveryRequest) {
	t.Helper()
	state, reservation := fencedTestActivation(1, 100, 10)
	m := &fencedTestManager{state: state}
	events := make(chan FencedRevisionRecoveryRequest, 10)
	s, err := NewFencedRevisionSequencer(m, FencedRevisionSequencerOptions{StuckWatermarkTimeout: time.Second, OnRecoveryRequest: func(event FencedRevisionRecoveryRequest) { events <- event }})
	require.NoError(t, err)
	require.NoError(t, s.InstallTerm(t.Context(), state, reservation))
	require.NoError(t, s.MarkReady(t.Context(), state.Claim, state.Token))
	return s, m, state.Token, events
}

func TestPublicationAcceptedCompletionHasOwnDeadline(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, m, token, events := publicationTestSequencer(t)
		defer s.Close()
		r, err := s.Allocate(t.Context(), token, 1)
		require.NoError(t, err)
		release := make(chan struct{})
		entered := make(chan context.Context, 1)
		m.publishHook = func(ctx context.Context, _ int64) error { entered <- ctx; <-release; return nil }
		done := make(chan error, 1)
		go func() { done <- s.MarkComplete(t.Context(), token, []int64{r.Start}) }()
		publicationCtx := <-entered
		deadline, _ := publicationCtx.Deadline()
		require.Equal(t, time.Now().Add(backend.RevisionOperationTimeout), deadline)
		time.Sleep(1100 * time.Millisecond)
		synctest.Wait()
		state, err := s.State(t.Context())
		require.NoError(t, err)
		require.True(t, state.Ready)
		require.Equal(t, int64(100), state.VisibleRevision)
		require.Empty(t, events)
		// Resampling must not reset the publication deadline.
		s.checkStuck(time.Now())
		again, _ := publicationCtx.Deadline()
		require.Equal(t, deadline, again)
		time.Sleep(900 * time.Millisecond)
		close(release)
		require.NoError(t, <-done)
		synctest.Wait()
		state, err = s.State(t.Context())
		require.NoError(t, err)
		require.Equal(t, r.Start, state.VisibleRevision)
		time.Sleep(4 * time.Second)
		synctest.Wait()
		require.Empty(t, events)
	})
}

func TestPublicationDeadlineRetiresIgnoringManager(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"five seconds", "caller deadline", "caller cancel", "replacement", "expired replacement", "close"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s, m, token, events := publicationTestSequencer(t)
				defer s.Close()
				r, err := s.Allocate(t.Context(), token, 1)
				require.NoError(t, err)
				release := make(chan struct{})
				entered := make(chan context.Context, 1)
				m.publishHook = func(ctx context.Context, _ int64) error { entered <- ctx; <-release; return nil }
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				if mode == "caller deadline" {
					ctx, cancel = context.WithTimeout(t.Context(), 500*time.Millisecond)
					defer cancel()
				}
				done := make(chan error, 1)
				go func() { done <- s.MarkComplete(ctx, token, []int64{r.Start}) }()
				publicationCtx := <-entered
				var replacement backend.RevisionState
				switch mode {
				case "caller cancel":
					cancel()
				case "caller deadline":
					time.Sleep(500 * time.Millisecond)
				case "replacement":
					replacement = fencedTestReplace(t, s, m)
					time.Sleep(6 * time.Second)
				case "expired replacement":
					time.Sleep(backend.RevisionOperationTimeout)
					synctest.Wait()
					require.Len(t, events, 1)
					require.Equal(t, FencedRevisionUnknownOutcome, (<-events).Reason)
					replacement = fencedTestReplace(t, s, m)
				case "close":
					require.NoError(t, s.Close())
				default:
					time.Sleep(backend.RevisionOperationTimeout)
				}
				synctest.Wait()
				require.Empty(t, done, "manager still ignores cancellation")
				require.Error(t, publicationCtx.Err())
				if mode != "close" {
					state, err := s.State(t.Context())
					require.NoError(t, err)
					if mode == "replacement" || mode == "expired replacement" {
						require.Equal(t, replacement.Token, state.Token)
						require.True(t, state.Ready)
						require.Empty(t, events)
					} else {
						require.False(t, state.Ready)
						require.False(t, state.Open)
						require.Equal(t, int64(100), state.VisibleRevision)
						require.Len(t, events, 1)
						require.Equal(t, FencedRevisionUnknownOutcome, (<-events).Reason)
					}
				}
				close(release)
				require.Error(t, <-done)
				synctest.Wait()
				require.Empty(t, events)
				if mode == "replacement" || mode == "expired replacement" {
					state, err := s.State(t.Context())
					require.NoError(t, err)
					require.Equal(t, replacement, state)
				}
			})
		})
	}
}

func TestPublicationDoesNotProtectGenuineHoles(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"partial allocation", "higher allocation", "partial ACK"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s, m, token, events := publicationTestSequencer(t)
				defer s.Close()
				count := int64(2)
				if mode == "higher allocation" {
					count = 1
				}
				r, err := s.Allocate(t.Context(), token, count)
				require.NoError(t, err)
				issued := time.Now()
				if mode == "higher allocation" {
					_, err = s.Allocate(t.Context(), token, 1)
					require.NoError(t, err)
				}
				release := make(chan struct{})
				entered := make(chan struct{}, 1)
				m.publishHook = func(context.Context, int64) error { entered <- struct{}{}; <-release; return nil }
				done := make(chan error, 1)
				go func() { done <- s.MarkComplete(t.Context(), token, []int64{r.Start}) }()
				<-entered
				if mode == "partial ACK" {
					time.Sleep(500 * time.Millisecond)
					close(release)
					require.NoError(t, <-done)
				}
				s.checkStuck(issued.Add(time.Second))
				require.Empty(t, events, "hole threshold remains strictly greater")
				time.Sleep(1100*time.Millisecond - time.Since(issued))
				synctest.Wait()
				require.Len(t, events, 1)
				require.Equal(t, FencedRevisionStuckAllocation, (<-events).Reason)
				state, err := s.State(t.Context())
				require.NoError(t, err)
				require.False(t, state.Ready)
				if mode != "partial ACK" {
					close(release)
					require.Error(t, <-done)
				} else {
					require.Equal(t, r.Start, state.VisibleRevision)
				}
			})
		})
	}
}

// A completion queued behind an in-flight publish is accepted, not a hole:
// the stuck check leaves it to the publication's own deadline, and the next
// publish covers it.
func TestPublicationGateWaiterIsNotAHole(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, m, token, events := publicationTestSequencer(t)
		defer s.Close()
		r, err := s.Allocate(t.Context(), token, 2)
		require.NoError(t, err)
		issued := time.Now()
		release := make(chan struct{})
		entered := make(chan struct{}, 2)
		m.publishHook = func(context.Context, int64) error { entered <- struct{}{}; <-release; return nil }
		done := make(chan error, 1)
		go func() { done <- s.MarkComplete(t.Context(), token, []int64{r.Start}) }()
		<-entered
		waiter := make(chan error, 1)
		go func() { waiter <- s.MarkComplete(t.Context(), token, []int64{r.Start + 1}) }()
		synctest.Wait()
		time.Sleep(1100*time.Millisecond - time.Since(issued))
		s.checkStuck(time.Now())
		synctest.Wait()
		require.Empty(t, events)
		close(release)
		require.NoError(t, <-done)
		require.NoError(t, <-waiter)
		state, err := s.State(t.Context())
		require.NoError(t, err)
		require.True(t, state.Ready)
		require.Equal(t, r.EndExclusive-1, state.VisibleRevision)
	})
}

func TestPublicationKnownAbortKeepsClassification(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, m, token, events := publicationTestSequencer(t)
		defer s.Close()
		r, err := s.Allocate(t.Context(), token, 1)
		require.NoError(t, err)
		cause := &backend.RevisionOutcomeError{Outcome: backend.RevisionOutcomeAborted, Err: &pgconn.PgError{Code: "40001"}}
		m.publishHook = func(context.Context, int64) error { return cause }
		require.ErrorIs(t, s.MarkComplete(t.Context(), token, []int64{r.Start}), cause)
		synctest.Wait()
		require.Len(t, events, 1)
		require.Equal(t, FencedRevisionOperationFailure, (<-events).Reason)
		time.Sleep(6 * time.Second)
		synctest.Wait()
		require.Empty(t, events)
	})
}

func TestPublicationSweepExpiresWithoutPendingRows(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, m, token, events := publicationTestSequencer(t)
		defer s.Close()
		r, err := s.Allocate(t.Context(), token, 1)
		require.NoError(t, err)
		release := make(chan struct{})
		entered := make(chan struct{}, 1)
		m.publishHook = func(context.Context, int64) error { entered <- struct{}{}; <-release; return nil }
		done := make(chan error, 1)
		go func() { done <- s.MarkComplete(t.Context(), token, []int64{r.Start}) }()
		<-entered
		s.mu.Lock()
		p := s.term.publication
		// Suppress the callback to exercise the independent sweep fallback.
		require.True(t, p.stop())
		p.release()
		s.term.pending = nil
		s.mu.Unlock()
		s.checkStuck(p.deadline.Add(-time.Nanosecond))
		synctest.Wait()
		require.Empty(t, events)
		s.checkStuck(p.deadline) // equality is expired, never a successful ACK
		synctest.Wait()
		require.Len(t, events, 1)
		require.Equal(t, FencedRevisionUnknownOutcome, (<-events).Reason)
		close(release)
		require.Error(t, <-done)
	})
}
