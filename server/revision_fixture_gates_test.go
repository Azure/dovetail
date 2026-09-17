// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"
)

// Each arm is one-shot and remains busy until the intercepted call returns.
// Callers must release and join their operations before fixture shutdown.
type fixtureRevisionHold struct {
	entered   chan struct{}
	release   chan struct{}
	once      sync.Once
	taken     bool
	discovery backend.RevisionDiscovery // Written before entered closes.
}

func (h *fixtureRevisionHold) Release() { h.once.Do(func() { close(h.release) }) }

func (h *fixtureRevisionHold) wait(ctx context.Context) error {
	close(h.entered)
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-h.release:
		return ctx.Err()
	}
}

type fixtureDiscoveryGate struct {
	backend.RevisionDiscoveryProvider
	mu   sync.Mutex
	hold *fixtureRevisionHold
}

func (g *fixtureDiscoveryGate) arm() (*fixtureRevisionHold, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.hold != nil {
		return nil, errors.New("discovery gate already armed")
	}
	g.hold = &fixtureRevisionHold{entered: make(chan struct{}), release: make(chan struct{})}
	return g.hold, nil
}

func (g *fixtureDiscoveryGate) LoadRevisionDiscovery(ctx context.Context) (backend.RevisionDiscovery, error) {
	g.mu.Lock()
	h := g.hold
	if h != nil && !h.taken {
		h.taken = true
	} else {
		h = nil
	}
	g.mu.Unlock()
	if h != nil {
		defer func() { g.mu.Lock(); g.hold = nil; g.mu.Unlock() }()
	}
	d, err := g.RevisionDiscoveryProvider.LoadRevisionDiscovery(ctx)
	if err != nil || h == nil {
		return d, err
	}
	h.discovery = d
	if err := h.wait(ctx); err != nil {
		return backend.RevisionDiscovery{}, err
	}
	return d, nil
}

type fixturePublicationGate struct {
	backend.RevisionManager
	mu       sync.Mutex
	hold     *fixtureRevisionHold
	token    backend.RevisionToken
	revision int64
}

func (g *fixturePublicationGate) arm(token backend.RevisionToken, revision int64) (*fixtureRevisionHold, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.hold != nil {
		return nil, errors.New("publication gate already armed")
	}
	g.token, g.revision = token, revision
	g.hold = &fixtureRevisionHold{entered: make(chan struct{}), release: make(chan struct{})}
	return g.hold, nil
}

func (g *fixturePublicationGate) PublishRevisionWatermark(ctx context.Context, token backend.RevisionToken, revision int64) error {
	g.mu.Lock()
	h := g.hold
	if h != nil && !h.taken && token == g.token && revision == g.revision {
		h.taken = true
	} else {
		h = nil
	}
	g.mu.Unlock()
	if h != nil {
		defer func() { g.mu.Lock(); g.hold = nil; g.mu.Unlock() }()
		if err := h.wait(ctx); err != nil {
			return err
		}
	}
	return g.RevisionManager.PublishRevisionWatermark(ctx, token, revision)
}

func closeRuntimeFixtureServers[S interface {
	IsLeader() bool
	Close() error
}](servers []S) error {
	leader := -1
	for i, s := range servers {
		if s.IsLeader() {
			leader = i
			break
		}
	}
	var err error
	for i := len(servers) - 1; i >= 0; i-- {
		if i != leader {
			err = errors.Join(err, servers[i].Close())
		}
	}
	if leader >= 0 {
		err = errors.Join(err, servers[leader].Close())
	}
	return err
}

type fixtureGateManager struct {
	backend.RevisionManager
	calls int
}

// Shared by both controllers, installed before Open. Only activation is held;
// discovery, closure, heartbeat and all sequencer operations remain real.
type fixtureActivationControl struct {
	mu     sync.Mutex
	active int
	hold   *fixtureRevisionHold
	token  backend.RevisionToken
}

type fixtureActivationManager struct {
	backend.RevisionManager
	control *fixtureActivationControl
}

func (g *fixtureActivationControl) arm(ctx context.Context, manager backend.RevisionManager, token backend.RevisionToken) (*fixtureRevisionHold, error) {
	g.mu.Lock()
	if g.active != 0 || g.hold != nil {
		g.mu.Unlock()
		return nil, errors.New("activation gate busy")
	}
	h := &fixtureRevisionHold{entered: make(chan struct{}), release: make(chan struct{})}
	g.hold, g.token = h, token
	g.mu.Unlock()
	state, err := manager.LoadRevisionState(ctx)
	if err == nil && (state.Token != token || !state.Ready || !state.Open) {
		err = errors.New("activation gate expected ready original token")
	}
	if err != nil {
		g.release(h)
		return nil, err
	}
	return h, nil
}

func (g *fixtureActivationControl) release(h *fixtureRevisionHold) {
	g.mu.Lock()
	if g.hold == h {
		g.hold = nil
	}
	h.Release()
	g.mu.Unlock()
}

func (m *fixtureActivationManager) ActivateRevisionEpoch(ctx context.Context, claim backend.RevisionClaim, size int64) (backend.RevisionReservation, error) {
	g := m.control
	g.mu.Lock()
	h, token := g.hold, g.token
	g.active++
	g.mu.Unlock()
	defer func() { g.mu.Lock(); g.active--; g.mu.Unlock() }()
	if h != nil {
		state, err := m.RevisionManager.LoadRevisionState(ctx)
		if err == nil && state.Token != token {
			err = errors.New("activation gate predecessor changed")
		}
		if err == nil {
			select {
			case <-h.release:
				err = ctx.Err()
			case <-ctx.Done():
				err = ctx.Err()
			}
		}
		if err != nil {
			return backend.RevisionReservation{}, &backend.RevisionOutcomeError{Outcome: backend.RevisionOutcomeAborted, Err: err}
		}
	}
	return m.RevisionManager.ActivateRevisionEpoch(ctx, claim, size)
}

type fixtureUnknownClient struct {
	FencedRevisionClient
	completions, retirements int
}

func (c *fixtureUnknownClient) Complete(ctx context.Context, revisions []int64) error {
	c.completions++
	return c.FencedRevisionClient.Complete(ctx, revisions)
}
func (c *fixtureUnknownClient) Retire(ctx context.Context) error {
	c.retirements++
	return c.FencedRevisionClient.Retire(ctx)
}

func (m *fixtureGateManager) PublishRevisionWatermark(ctx context.Context, _ backend.RevisionToken, _ int64) error {
	m.calls++
	return ctx.Err()
}

func TestFixturePublicationGate(t *testing.T) {
	t.Parallel()
	for _, canceled := range []bool{false, true} {
		t.Run(map[bool]string{false: "released", true: "canceled"}[canceled], func(t *testing.T) {
			t.Parallel()
			m := &fixtureGateManager{}
			g := &fixturePublicationGate{RevisionManager: m}
			token := backend.RevisionToken{Epoch: 1, Owner: "owner"}
			h, err := g.arm(token, 5)
			require.NoError(t, err)
			_, err = g.arm(token, 5)
			require.Error(t, err)
			require.NoError(t, g.PublishRevisionWatermark(t.Context(), backend.RevisionToken{Epoch: 2, Owner: "owner"}, 5))
			require.NoError(t, g.PublishRevisionWatermark(t.Context(), token, 4))
			require.Equal(t, 2, m.calls)
			ctx, cancel := context.WithCancel(t.Context())
			var wg sync.WaitGroup
			wg.Add(1)
			defer func() { cancel(); h.Release(); wg.Wait() }()
			done := make(chan error, 1)
			go func() { defer wg.Done(); done <- g.PublishRevisionWatermark(ctx, token, 5) }()
			<-h.entered
			require.Equal(t, 2, m.calls, "delegate cannot publish before release")
			_, err = g.arm(token, 6)
			require.Error(t, err, "in-flight hold remains busy")
			if canceled {
				cancel()
			} else {
				h.Release()
				h.Release()
			}
			err = <-done
			wg.Wait()
			if canceled {
				require.ErrorIs(t, err, context.Canceled)
				require.Equal(t, 2, m.calls)
			} else {
				require.NoError(t, err)
				require.Equal(t, 3, m.calls)
			}
			next, err := g.arm(token, 6)
			require.NoError(t, err)
			next.Release()
		})
	}
}

func TestFixtureDiscoveryGate(t *testing.T) {
	t.Parallel()
	for _, canceled := range []bool{false, true} {
		t.Run(map[bool]string{false: "released", true: "canceled"}[canceled], func(t *testing.T) {
			t.Parallel()
			p := &observationTestProvider{d: observerTestDiscovery()}
			g := &fixtureDiscoveryGate{RevisionDiscoveryProvider: p}
			h, err := g.arm()
			require.NoError(t, err)
			ctx, cancel := context.WithCancel(t.Context())
			var wg sync.WaitGroup
			wg.Add(1)
			defer func() { cancel(); h.Release(); wg.Wait() }()
			type result struct {
				d   backend.RevisionDiscovery
				err error
			}
			done := make(chan result, 1)
			go func() { defer wg.Done(); d, err := g.LoadRevisionDiscovery(ctx); done <- result{d, err} }()
			<-h.entered
			require.Equal(t, p.d, h.discovery, "capture is the delegated snapshot")
			_, err = g.arm()
			require.Error(t, err)
			p.mu.Lock()
			p.d.State.VisibleRevision++
			p.mu.Unlock()
			if canceled {
				cancel()
			} else {
				h.Release()
				h.Release()
			}
			got := <-done
			wg.Wait()
			if canceled {
				require.ErrorIs(t, got.err, context.Canceled)
			} else {
				require.NoError(t, got.err)
				require.Equal(t, h.discovery, got.d)
			}
			fresh, err := g.LoadRevisionDiscovery(t.Context())
			require.NoError(t, err)
			require.Equal(t, int64(101), fresh.State.VisibleRevision)
			require.Equal(t, 2, p.calls)
		})
	}
}

type runtimeCleanupServer struct {
	leader bool
	id     int
	order  *[]int
	err    error
}

func (s *runtimeCleanupServer) IsLeader() bool { return s.leader }
func (s *runtimeCleanupServer) Close() error   { *s.order = append(*s.order, s.id); return s.err }

func TestRuntimeFixtureCleanupOrder(t *testing.T) {
	t.Parallel()
	for _, leader := range []int{-1, 0, 1, 2} {
		t.Run(string(rune('A'+leader+1)), func(t *testing.T) {
			t.Parallel()
			var order []int
			failure := errors.New("cleanup failure")
			servers := []*runtimeCleanupServer{{id: 0, order: &order}, {id: 1, order: &order, err: failure}, {id: 2, order: &order}}
			if leader >= 0 {
				servers[leader].leader = true
			}
			require.ErrorIs(t, closeRuntimeFixtureServers(servers), failure)
			require.Len(t, order, 3)
			if leader >= 0 {
				require.Equal(t, leader, order[2])
			} else {
				require.Equal(t, []int{2, 1, 0}, order)
			}
		})
	}
}

func TestFixtureActivationGate(t *testing.T) {
	t.Parallel()
	m := newControllerTestManager()
	claim, err := m.ClaimRevisionLeadership(t.Context(), "owner", "address", time.Minute)
	require.NoError(t, err)
	r, err := m.ActivateRevisionEpoch(t.Context(), claim, 10)
	require.NoError(t, err)
	require.NoError(t, m.PublishReady(t.Context(), claim, r.Token))
	g := &fixtureActivationControl{}
	h, err := g.arm(t.Context(), m, r.Token)
	require.NoError(t, err)
	defer g.release(h)
	_, err = g.arm(t.Context(), m, r.Token)
	require.Error(t, err)
	wrapped := &fixtureActivationManager{RevisionManager: m, control: g}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = wrapped.ActivateRevisionEpoch(ctx, claim, 10)
	var receipt *backend.RevisionOutcomeError
	require.ErrorAs(t, err, &receipt)
	require.Equal(t, backend.RevisionOutcomeAborted, receipt.Outcome)
	require.ErrorIs(t, err, context.Canceled)
	state, err := m.LoadRevisionState(t.Context())
	require.NoError(t, err)
	require.Equal(t, r.Token, state.Token)
	g.release(h)
	g.release(h)
	claim, err = m.ClaimRevisionLeadership(t.Context(), "owner", "address", time.Minute)
	require.NoError(t, err)
	next, err := wrapped.ActivateRevisionEpoch(t.Context(), claim, 10)
	require.NoError(t, err)
	require.Greater(t, next.Token.Epoch, r.Token.Epoch)
}
