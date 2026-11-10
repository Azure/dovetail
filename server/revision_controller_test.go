// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"
)

type controllerTestManager struct {
	*fencedTestManager
	address       string
	heartbeats    int
	claims        int
	releases      int
	activateHook  func(context.Context) error
	afterActivate func() error
	discoveryErr  error
	heartbeatErr  error
	releaseErr    error
}

func newControllerTestManager() *controllerTestManager {
	return &controllerTestManager{fencedTestManager: &fencedTestManager{state: backend.RevisionState{Active: true, Floor: 1, VisibleRevision: 1, ReservedThrough: 1}}}
}

func (m *controllerTestManager) LoadRevisionDiscovery(context.Context) (backend.RevisionDiscovery, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.discoveryErr != nil {
		return backend.RevisionDiscovery{}, m.discoveryErr
	}
	return backend.RevisionDiscovery{State: m.state, Address: m.address}, nil
}

func (m *controllerTestManager) ClaimRevisionLeadership(_ context.Context, owner, address string, _ time.Duration) (backend.RevisionClaim, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.state.Claim.Owner != "" && m.state.Claim.Owner != owner {
		return backend.RevisionClaim{}, backend.ErrRevisionClaimLost
	}
	m.claims++
	m.state.Claim = backend.RevisionClaim{ID: m.state.Claim.ID + 1, Owner: owner}
	m.state.Ready, m.state.Open, m.address = false, false, address
	return m.state.Claim, nil
}

func (m *controllerTestManager) ActivateRevisionEpoch(ctx context.Context, claim backend.RevisionClaim, size int64) (backend.RevisionReservation, error) {
	if m.activateHook != nil {
		if err := m.activateHook(ctx); err != nil {
			return backend.RevisionReservation{}, err
		}
	}
	m.mu.Lock()
	if m.state.Claim != claim {
		m.mu.Unlock()
		return backend.RevisionReservation{}, backend.ErrRevisionClaimLost
	}
	floor := max(int64(1), m.state.ReservedThrough)
	m.state = backend.RevisionState{Active: true, Token: backend.RevisionToken{Epoch: m.state.Token.Epoch + 1, Owner: claim.Owner},
		Claim: claim, Open: true, Floor: floor, VisibleRevision: floor, ReservedThrough: floor + size}
	r := backend.RevisionReservation{Token: m.state.Token, Start: floor + 1, EndExclusive: floor + size + 1}
	m.mu.Unlock()
	if m.afterActivate != nil {
		if err := m.afterActivate(); err != nil {
			return backend.RevisionReservation{}, err
		}
	}
	return r, nil
}

func (m *controllerTestManager) HeartbeatRevisionLeadership(_ context.Context, claim backend.RevisionClaim) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.heartbeats++
	if m.state.Claim != claim {
		return backend.ErrRevisionClaimLost
	}
	return m.heartbeatErr
}

func (m *controllerTestManager) CloseRevisionAdmission(_ context.Context, claim backend.RevisionClaim) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.state.Claim != claim {
		return backend.ErrRevisionClaimLost
	}
	m.state.Ready, m.state.Open = false, false
	return nil
}

func (m *controllerTestManager) ReleaseRevisionLeadership(_ context.Context, claim backend.RevisionClaim) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.releases++
	if m.state.Claim != claim {
		return backend.ErrRevisionClaimLost
	}
	if m.releaseErr != nil {
		return m.releaseErr
	}
	m.state.Ready, m.state.Open = false, false
	m.state.Claim.Owner, m.address = "", ""
	return nil
}

func controllerTestOptions() RevisionControllerOptions {
	return RevisionControllerOptions{Owner: "incarnation", Address: "localhost:1234", LeaseTimeout: time.Second,
		HeartbeatInterval: 5 * time.Millisecond, OperationTimeout: 50 * time.Millisecond,
		ElectionInterval: time.Millisecond, ObservationInterval: time.Millisecond, RecoveryDetection: time.Hour, InitialReservation: 10}
}

func TestRevisionControllerDiscoveryTimeoutRetainsClaim(t *testing.T) {
	t.Parallel()
	m := newControllerTestManager()
	ready := make(chan RevisionRuntimeHandle, 2)
	retired := make(chan backend.RevisionToken, 2)
	opts := controllerTestOptions()
	opts.ElectionInterval = time.Hour
	opts.ObservationInterval = time.Hour
	opts.OnReady = func(h RevisionRuntimeHandle) { ready <- h }
	opts.OnRetired = func(token backend.RevisionToken) { retired <- token }
	c, err := NewRevisionController(m, opts)
	require.NoError(t, err)
	defer c.Close()
	require.NoError(t, c.Start(t.Context()))
	controllerTestReady(t, ready)
	h, err := c.Capture()
	require.NoError(t, err)

	m.mu.Lock()
	claim, epoch := m.state.Claim, m.state.Token.Epoch
	m.discoveryErr = context.DeadlineExceeded
	m.mu.Unlock()
	require.ErrorIs(t, c.Observer().Refresh(t.Context()), context.DeadlineExceeded)
	require.ErrorIs(t, c.reconcile(), context.DeadlineExceeded)
	require.False(t, c.IsLeader(), "routing must fail closed while discovery is unavailable")
	_, err = c.Capture()
	require.ErrorIs(t, err, backend.ErrRevisionAdmissionClosed)
	require.NoError(t, h.Context.Err())

	m.mu.Lock()
	state := m.state
	m.discoveryErr = nil
	m.mu.Unlock()
	require.True(t, state.Ready)
	require.True(t, state.Open)
	require.Equal(t, claim, state.Claim)
	require.Equal(t, epoch, state.Token.Epoch)
	require.NoError(t, c.Observer().Refresh(t.Context()))
	require.NoError(t, c.reconcile())
	require.True(t, c.IsLeader())
	select {
	case <-ready:
		t.Fatal("transient discovery failure started a new term")
	default:
	}
	select {
	case <-retired:
		t.Fatal("transient discovery failure retired the term")
	default:
	}
	m.mu.Lock()
	claims, finalEpoch := m.claims, m.state.Token.Epoch
	m.mu.Unlock()
	require.Equal(t, 1, claims)
	require.Equal(t, epoch, finalEpoch)
}

func TestRevisionControllerRejectsZeroActivation(t *testing.T) {
	t.Parallel()
	for _, field := range []string{"floor", "visible"} {
		t.Run(field, func(t *testing.T) {
			t.Parallel()
			m := newControllerTestManager()
			m.afterActivate = func() error {
				m.mu.Lock()
				defer m.mu.Unlock()
				if field == "floor" {
					m.state.Floor = 0
				} else {
					m.state.VisibleRevision = 0
				}
				return nil
			}
			opts := controllerTestOptions()
			prepared, announced := false, false
			opts.PrepareServing = func(context.Context, RevisionRuntimeHandle) error { prepared = true; return nil }
			opts.OnReady = func(RevisionRuntimeHandle) { announced = true }
			c, err := NewRevisionController(m, opts)
			require.NoError(t, err)
			defer c.Close()
			require.NoError(t, c.Observer().Refresh(t.Context()))
			require.ErrorIs(t, c.reconcile(), backend.ErrSchemaIncomplete)
			require.False(t, prepared)
			require.False(t, announced)
			require.False(t, m.state.Open, "activation cleanup must close admission")
			require.False(t, m.state.Ready)
			_, err = c.Capture()
			require.Error(t, err)
		})
	}
}

func TestRevisionControllerRelinquishDuringActivation(t *testing.T) {
	t.Parallel()
	m := newControllerTestManager()
	entered, resume := make(chan struct{}), make(chan struct{})
	var resumeOnce sync.Once
	resumeActivation := func() { resumeOnce.Do(func() { close(resume) }) }
	m.afterActivate = func() error {
		close(entered)
		select {
		case <-resume:
		case <-t.Context().Done():
		}
		return nil
	}
	opts := controllerTestOptions()
	opts.OperationTimeout = 300 * time.Millisecond
	var announcements atomic.Int64
	opts.OnReady = func(RevisionRuntimeHandle) { announcements.Add(1) }
	c, err := NewRevisionController(m, opts)
	require.NoError(t, err)
	defer c.Close()
	defer resumeActivation()
	require.NoError(t, c.Start(t.Context()))
	select {
	case <-entered:
	case <-time.After(time.Second):
		resumeActivation()
		t.Fatal("activation not entered")
	}
	done := make(chan error, 1)
	go func() { done <- c.Relinquish(t.Context()) }()
	require.Eventually(t, func() bool { c.mu.Lock(); defer c.mu.Unlock(); return c.relinquished }, time.Second, time.Millisecond)
	resumeActivation()
	require.NoError(t, <-done)
	require.Zero(t, announcements.Load())
	require.False(t, c.IsLeader())
	require.NoError(t, c.Relinquish(t.Context()))
	m.mu.Lock()
	owner := m.state.Claim.Owner
	claims := m.claims
	m.mu.Unlock()
	require.Empty(t, owner)
	require.NoError(t, c.reconcile())
	m.mu.Lock()
	finalClaims := m.claims
	m.mu.Unlock()
	require.Equal(t, claims, finalClaims)
	_, err = c.Observer().Discovery(t.Context())
	require.NoError(t, err, "relinquish does not close discovery")
}

func TestRevisionControllerActivationRecoveryAndBoundHandle(t *testing.T) {
	t.Parallel()
	m := newControllerTestManager()
	ready := make(chan RevisionRuntimeHandle, 10)
	retired := make(chan backend.RevisionToken, 10)
	opts := controllerTestOptions()
	opts.PrepareServing = func(ctx context.Context, h RevisionRuntimeHandle) error {
		s, err := h.Client.State(ctx)
		if err != nil {
			return err
		}
		if s.Ready {
			return errors.New("ready before serving prepared")
		}
		return nil
	}
	opts.OnReady = func(h RevisionRuntimeHandle) { ready <- h }
	opts.OnRetired = func(token backend.RevisionToken) { retired <- token }
	c, err := NewRevisionController(m, opts)
	require.NoError(t, err)
	defer c.Close()
	require.NoError(t, c.Start(t.Context()))
	h := controllerTestReady(t, ready)
	require.True(t, c.IsLeader())
	r, err := h.Client.Allocate(t.Context(), 2)
	require.NoError(t, err)
	require.NoError(t, h.Client.Complete(t.Context(), []int64{r.Start, r.Start + 1}))
	require.NoError(t, h.Client.Retire(t.Context()))
	_, err = h.Client.Allocate(t.Context(), 1)
	require.ErrorIs(t, err, backend.ErrRevisionAdmissionClosed, "retirement rejects allocation before waiting for recovery")
	next := controllerTestReady(t, ready)
	require.Greater(t, next.Token.Epoch, h.Token.Epoch)
	require.Equal(t, h.Token, <-retired)
	require.ErrorIs(t, h.Context.Err(), context.Canceled)
	_, err = h.Client.Allocate(t.Context(), 1)
	require.ErrorIs(t, err, backend.ErrRevisionAdmissionClosed)
	r, err = next.Client.Allocate(t.Context(), 1)
	require.NoError(t, err)
	require.Equal(t, int64(12), r.Start, "new term retires the entire prior reservation")
	require.NoError(t, c.Close())
	require.False(t, c.IsLeader())
	m.mu.Lock()
	defer m.mu.Unlock()
	require.Equal(t, 1, m.releases)
	require.False(t, m.state.Ready)
}

func controllerTestReady(t *testing.T, ready <-chan RevisionRuntimeHandle) RevisionRuntimeHandle {
	t.Helper()
	select {
	case h := <-ready:
		return h
	case <-time.After(2 * time.Second):
		t.Fatal("controller not ready")
		return RevisionRuntimeHandle{}
	}
}

func TestRevisionControllerHeartbeatIndependentOfActivation(t *testing.T) {
	t.Parallel()
	m := newControllerTestManager()
	blocked := make(chan struct{}, 1)
	unblock := make(chan struct{})
	m.activateHook = func(ctx context.Context) error {
		select {
		case blocked <- struct{}{}:
		default:
		}
		select {
		case <-unblock:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	ready := make(chan RevisionRuntimeHandle, 10)
	opts := controllerTestOptions()
	opts.OnReady = func(h RevisionRuntimeHandle) { ready <- h }
	c, err := NewRevisionController(m, opts)
	require.NoError(t, err)
	defer c.Close()
	require.NoError(t, c.Start(t.Context()))
	select {
	case <-blocked:
	case <-time.After(time.Second):
		t.Fatal("activation not attempted")
	}
	require.Eventually(t, func() bool { m.mu.Lock(); defer m.mu.Unlock(); return m.heartbeats >= 3 }, time.Second, time.Millisecond)
	require.False(t, c.IsLeader())
	close(unblock)
	controllerTestReady(t, ready)
	m.mu.Lock()
	defer m.mu.Unlock()
	require.Equal(t, 1, m.claims, "definitively aborted activation retries retain the live claim")
}

func TestRevisionControllerUnknownActivationDiscardsReservation(t *testing.T) {
	t.Parallel()
	m := newControllerTestManager()
	var once atomic.Bool
	m.afterActivate = func() error {
		if once.CompareAndSwap(false, true) {
			return &backend.RevisionOutcomeError{Outcome: backend.RevisionOutcomeUnknown, Err: errors.New("lost commit response")}
		}
		return nil
	}
	ready := make(chan RevisionRuntimeHandle, 10)
	opts := controllerTestOptions()
	opts.OnReady = func(h RevisionRuntimeHandle) { ready <- h }
	c, err := NewRevisionController(m, opts)
	require.NoError(t, err)
	defer c.Close()
	require.NoError(t, c.Start(t.Context()))
	h := controllerTestReady(t, ready)
	require.Equal(t, int64(2), h.Token.Epoch)
	r, err := h.Client.Allocate(t.Context(), 1)
	require.NoError(t, err)
	require.Equal(t, int64(12), r.Start)
	m.mu.Lock()
	defer m.mu.Unlock()
	require.Equal(t, 2, m.claims)
}

func TestRevisionControllerFollowerAndReleaseFailure(t *testing.T) {
	t.Parallel()
	m := newControllerTestManager()
	m.state, _ = fencedTestActivation(1, 100, 10)
	m.state.Token.Owner, m.state.Claim.Owner = "other", "other"
	m.state.Ready, m.address = true, "other:1234"
	c, err := NewRevisionController(m, controllerTestOptions())
	require.NoError(t, err)
	defer c.Close()
	require.NoError(t, c.Start(t.Context()))
	require.False(t, c.IsLeader())
	_, err = c.Capture()
	require.ErrorIs(t, err, backend.ErrRevisionAdmissionClosed)
	d, err := c.Observer().Discovery(t.Context())
	require.NoError(t, err)
	require.Equal(t, "other:1234", d.Address)
	require.NoError(t, c.Close())
	m.mu.Lock()
	require.Zero(t, m.releases)
	m.mu.Unlock()

	m = newControllerTestManager()
	m.releaseErr = errors.New("release unavailable")
	ready := make(chan RevisionRuntimeHandle, 10)
	opts := controllerTestOptions()
	opts.OnReady = func(h RevisionRuntimeHandle) { ready <- h }
	c, err = NewRevisionController(m, opts)
	require.NoError(t, err)
	defer c.Close()
	require.NoError(t, c.Start(t.Context()))
	h := controllerTestReady(t, ready)
	require.ErrorIs(t, c.Close(), m.releaseErr)
	require.ErrorIs(t, h.Context.Err(), context.Canceled)
}

func TestRevisionControllerPreparationFailureClosesAdmission(t *testing.T) {
	t.Parallel()
	m := newControllerTestManager()
	prepared := make(chan RevisionRuntimeHandle, 1)
	opts := controllerTestOptions()
	opts.ElectionInterval = time.Hour
	opts.PrepareServing = func(_ context.Context, h RevisionRuntimeHandle) error {
		select {
		case prepared <- h:
		default:
		}
		return errors.New("listener unavailable")
	}
	c, err := NewRevisionController(m, opts)
	require.NoError(t, err)
	defer c.Close()
	require.NoError(t, c.Start(t.Context()))
	h := controllerTestReady(t, prepared)
	require.Eventually(t, func() bool { m.mu.Lock(); defer m.mu.Unlock(); return !m.state.Open }, time.Second, time.Millisecond)
	require.ErrorIs(t, h.Context.Err(), context.Canceled)
	require.False(t, c.IsLeader())
}

func TestRevisionControllerCloseCancelsBlockedActivation(t *testing.T) {
	t.Parallel()
	m := newControllerTestManager()
	entered := make(chan struct{}, 1)
	m.activateHook = func(ctx context.Context) error {
		select {
		case entered <- struct{}{}:
		default:
		}
		<-ctx.Done()
		return ctx.Err()
	}
	c, err := NewRevisionController(m, controllerTestOptions())
	require.NoError(t, err)
	defer c.Close()
	require.NoError(t, c.Start(t.Context()))
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("activation not entered")
	}
	closed := make(chan error, 1)
	go func() { closed <- c.Close() }()
	select {
	case err := <-closed:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("Close did not cancel activation")
	}
}

func TestRevisionControllerHeartbeatFailureRetiresCurrentTerm(t *testing.T) {
	t.Parallel()
	m := newControllerTestManager()
	ready := make(chan RevisionRuntimeHandle, 100)
	opts := controllerTestOptions()
	opts.OnReady = func(h RevisionRuntimeHandle) { ready <- h }
	c, err := NewRevisionController(m, opts)
	require.NoError(t, err)
	defer c.Close()
	require.NoError(t, c.Start(t.Context()))
	h := controllerTestReady(t, ready)
	m.mu.Lock()
	m.heartbeatErr = errors.New("heartbeat unavailable")
	m.mu.Unlock()
	select {
	case <-h.Context.Done():
	case <-time.After(time.Second):
		t.Fatal("heartbeat failure did not retire term")
	}
	_, err = h.Client.Allocate(t.Context(), 1)
	require.ErrorIs(t, err, backend.ErrRevisionAdmissionClosed)
}

func TestRevisionControllerRejectsInactiveStartup(t *testing.T) {
	t.Parallel()
	m := newControllerTestManager()
	m.state.Active = false
	c, err := NewRevisionController(m, controllerTestOptions())
	require.NoError(t, err)
	defer c.Close()
	require.ErrorIs(t, c.Start(t.Context()), backend.ErrRevisionFencingInactive)
	require.Zero(t, m.claims, "startup never bootstraps or claims inactive metadata")
}

// Install directly to exercise the announcement boundary without poller timing.
func controllerTestAnnouncement(t *testing.T, parent context.Context, ready func(RevisionRuntimeHandle)) (*RevisionController, *controllerTestManager, backend.RevisionState) {
	t.Helper()
	m := newControllerTestManager()
	s, r := fencedTestActivation(1, 100, 10)
	m.state = s
	opts := controllerTestOptions()
	opts.OnReady = ready
	c, err := NewRevisionController(m, opts)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, c.Close()) })
	c.startCtx, c.claim, c.renew = parent, s.Claim, true
	installCtx, cancel := context.WithCancel(t.Context())
	require.NoError(t, c.sequencer.InstallTerm(installCtx, s, r))
	cancel() // Installation's request lifetime must not retire an installed term.
	require.NoError(t, c.sequencer.MarkReady(t.Context(), s.Claim, s.Token))
	return c, m, s
}

func TestRevisionControllerAnnouncementRejectsInvalidatedCapture(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"retired", "parent", "controller", "request", "sequencer", "claim", "token", "health", "closed admission", "not ready"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			parent, cancelParent := context.WithCancel(t.Context())
			defer cancelParent()
			calls := 0
			c, _, s := controllerTestAnnouncement(t, parent, func(RevisionRuntimeHandle) { calls++ })
			h, err := c.capture(true)
			require.NoError(t, err)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			claim, token := s.Claim, s.Token
			switch name {
			case "retired":
				require.NoError(t, h.Client.Retire(t.Context()))
			case "parent":
				// No AfterFunc has propagated cancellation to the controller: the
				// original parent's Err must be checked at the claim itself.
				cancelParent()
				require.NoError(t, c.ctx.Err())
				require.NoError(t, h.Context.Err())
			case "controller":
				c.cancel()
			case "request":
				cancel()
			case "sequencer":
				require.NoError(t, c.sequencer.Close())
			case "claim":
				claim.ID++
			case "token":
				token.Epoch++
			case "health":
				c.healthGeneration++
			case "closed admission":
				c.sequencer.mu.Lock()
				c.sequencer.term.state.Open = false
				c.sequencer.mu.Unlock()
			case "not ready":
				c.sequencer.mu.Lock()
				c.sequencer.term.state.Ready = false
				c.sequencer.mu.Unlock()
			}
			require.Error(t, c.announce(ctx, claim, token, 0))
			require.Zero(t, calls)
			require.True(t, c.renew)
			require.False(t, c.sequencer.term.announcementClaimed)
		})
	}
}

func TestRevisionControllerAnnouncementOneShotAndStaleWithdrawal(t *testing.T) {
	t.Parallel()
	calls := 0
	c, m, s := controllerTestAnnouncement(t, t.Context(), func(RevisionRuntimeHandle) { calls++ })
	require.NoError(t, c.announce(t.Context(), s.Claim, s.Token, 0))
	require.False(t, c.renew)
	require.NoError(t, c.sequencer.MarkReady(t.Context(), s.Claim, s.Token))
	require.Error(t, c.announce(t.Context(), s.Claim, s.Token, 0))
	require.Equal(t, 1, calls)
	require.NoError(t, c.sequencer.RequestRecovery(t.Context(), s.Token, FencedRevisionUnknownOutcome))
	require.Error(t, c.sequencer.MarkReady(t.Context(), s.Claim, s.Token))
	require.True(t, c.sequencer.term.announcementClaimed)
	next, r := fencedTestActivation(2, s.ReservedThrough, 10)
	m.mu.Lock()
	m.state = next
	m.mu.Unlock()
	c.claim = next.Claim
	require.NoError(t, c.sequencer.InstallTerm(t.Context(), next, r))
	require.NoError(t, c.sequencer.MarkReady(t.Context(), next.Claim, next.Token))
	require.NoError(t, c.announce(t.Context(), next.Claim, next.Token, 0))
	require.Error(t, c.sequencer.MarkReady(t.Context(), s.Claim, s.Token))
	c.unannounce(s.Claim, s.Token)
	require.Equal(t, next.Token, c.announced)
	require.Equal(t, next.Claim, c.announcedClaim)
	require.Equal(t, 2, calls)
	m.mu.Lock()
	require.True(t, m.state.Ready)
	m.mu.Unlock()
}

func TestRevisionControllerAnnouncementDeliveryDoesNotRenewRetiredTerm(t *testing.T) {
	t.Parallel()
	entered, resume := make(chan RevisionRuntimeHandle, 1), make(chan struct{})
	delivered := make(chan RevisionRuntimeHandle, 1)
	c, _, s := controllerTestAnnouncement(t, t.Context(), func(h RevisionRuntimeHandle) {
		entered <- h
		// Test-only barrier after admission, before callback work. Production
		// callbacks must not wait; cancellation can happen at this same boundary.
		select {
		case <-resume:
		case <-time.After(time.Second):
		}
		delivered <- h
	})
	result := make(chan error, 1)
	go func() { result <- c.announce(t.Context(), s.Claim, s.Token, 0) }()
	h := controllerTestReady(t, entered)
	require.NoError(t, h.Client.Retire(t.Context()), "callback does not hold sequencer.mu")
	c.mu.Lock()
	c.renew = true
	c.healthGeneration++
	c.mu.Unlock()
	close(resume)
	h = controllerTestReady(t, delivered)
	require.ErrorIs(t, h.Context.Err(), context.Canceled)
	require.NoError(t, <-result)
	require.True(t, c.renew, "delivery must not clear a subsequent health failure")
	_, err := h.Client.Allocate(t.Context(), 1)
	require.ErrorIs(t, err, backend.ErrRevisionAdmissionClosed)
}

func TestRevisionControllerCloseOrdersAnnouncementCallback(t *testing.T) {
	t.Parallel()
	entered, resume := make(chan RevisionRuntimeHandle, 1), make(chan struct{})
	c, m, s := controllerTestAnnouncement(t, t.Context(), func(h RevisionRuntimeHandle) {
		entered <- h
		select {
		case <-resume:
		case <-time.After(time.Second):
		}
	})
	announced := make(chan error, 1)
	go func() { announced <- c.announce(t.Context(), s.Claim, s.Token, 0) }()
	h := controllerTestReady(t, entered)
	require.False(t, c.announceMu.TryLock(), "delivery holds announcement gate")
	closing, closed := make(chan struct{}), make(chan error, 1)
	go func() { close(closing); closed <- c.Close() }()
	<-closing
	require.NoError(t, c.ctx.Err(), "Close cannot cancel across an admitted callback")
	m.mu.Lock()
	require.Zero(t, m.releases)
	m.mu.Unlock()
	close(resume)
	require.NoError(t, <-announced)
	select {
	case err := <-closed:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("Close blocked after callback returned")
	}
	require.ErrorIs(t, h.Context.Err(), context.Canceled)
	require.Error(t, c.announce(t.Context(), s.Claim, s.Token, 0))
}

// The per-request leadership check and the batch path's capture must not
// wait for the sequencer's mutex, which every allocation and completion
// takes: under load, thousands of requests queued on it ahead of each
// allocation. Holding the mutex, both still answer from the admission
// snapshot.
func TestRevisionControllerLeaderCheckSkipsSequencerLock(t *testing.T) {
	t.Parallel()
	m := newControllerTestManager()
	ready := make(chan RevisionRuntimeHandle, 2)
	opts := controllerTestOptions()
	opts.OnReady = func(h RevisionRuntimeHandle) { ready <- h }
	c, err := NewRevisionController(m, opts)
	require.NoError(t, err)
	defer c.Close()
	require.NoError(t, c.Start(t.Context()))
	h := controllerTestReady(t, ready)

	c.sequencer.mu.Lock()
	done := make(chan error, 1)
	go func() {
		if !c.IsLeader() {
			done <- errors.New("IsLeader returned false for the ready term")
			return
		}
		captured, err := c.Capture()
		if err == nil && captured.Token != h.Token {
			err = fmt.Errorf("captured token %v, want %v", captured.Token, h.Token)
		}
		done <- err
	}()
	select {
	case err := <-done:
		c.sequencer.mu.Unlock()
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		c.sequencer.mu.Unlock()
		t.Fatal("leadership check waited for the sequencer mutex")
	}

	// Retirement is seen at once, before any new snapshot: the captured
	// term's context is cancelled.
	require.NoError(t, h.Client.Retire(t.Context()))
	require.Eventually(t, func() bool {
		captured, err := c.Capture()
		return err != nil || captured.Token != h.Token
	}, 5*time.Second, 10*time.Millisecond)
}

// Discovery naming a different term than the local ready one, even a newer
// term of this owner, is not leadership: IsLeader and Capture share one
// predicate and both refuse while the local snapshot still holds the older
// ready term.
func TestRevisionControllerLeaderRequiresDiscoveredTerm(t *testing.T) {
	t.Parallel()
	m := newControllerTestManager()
	ready := make(chan RevisionRuntimeHandle, 2)
	opts := controllerTestOptions()
	opts.ElectionInterval = time.Hour
	opts.ObservationInterval = time.Hour
	opts.OnReady = func(h RevisionRuntimeHandle) { ready <- h }
	c, err := NewRevisionController(m, opts)
	require.NoError(t, err)
	defer c.Close()
	require.NoError(t, c.Start(t.Context()))
	h := controllerTestReady(t, ready)
	require.True(t, c.IsLeader())

	m.mu.Lock()
	local := m.state.Token
	// A newer term, still owned by this node, as a takeover would publish:
	// its floor starts past the old reservation.
	m.state.Token.Epoch++
	m.state.Floor = m.state.ReservedThrough
	m.state.VisibleRevision = max(m.state.VisibleRevision, m.state.Floor)
	m.mu.Unlock()
	require.NoError(t, c.Observer().Refresh(t.Context()))
	d, err := c.Observer().Discovery(t.Context())
	require.NoError(t, err)
	require.Equal(t, local.Owner, d.State.Token.Owner)
	require.NotEqual(t, local, d.State.Token)
	require.NoError(t, h.Context.Err(), "the local term is still ready")
	require.False(t, c.IsLeader(), "IsLeader for a term discovery has superseded")
	_, err = c.Capture()
	require.ErrorIs(t, err, backend.ErrRevisionAdmissionClosed)
}

// After Relinquish the controller is never leader, through the flag that
// IsLeader and Capture read without the controller's mutex. Holding the
// sequencer's mutex stops Relinquish inside the sequencer's Close, after it
// sets the flag but while the admission snapshot is still ready, so only
// the flag can answer there.
func TestRevisionControllerRelinquishedIsNotLeader(t *testing.T) {
	t.Parallel()
	m := newControllerTestManager()
	ready := make(chan RevisionRuntimeHandle, 2)
	opts := controllerTestOptions()
	opts.OnReady = func(h RevisionRuntimeHandle) { ready <- h }
	c, err := NewRevisionController(m, opts)
	require.NoError(t, err)
	defer c.Close()
	require.NoError(t, c.Start(t.Context()))
	controllerTestReady(t, ready)
	require.True(t, c.IsLeader())

	c.sequencer.mu.Lock()
	relinquished := make(chan error, 1)
	go func() { relinquished <- c.Relinquish(t.Context()) }()
	notLeader := assert.Eventually(t, func() bool { return !c.IsLeader() }, 5*time.Second, time.Millisecond,
		"IsLeader stayed true after Relinquish began")
	_, captureErr := c.Capture()
	c.sequencer.mu.Unlock()
	require.True(t, notLeader)
	require.ErrorIs(t, captureErr, backend.ErrRevisionAdmissionClosed)
	require.NoError(t, <-relinquished)
	require.False(t, c.IsLeader())
}
