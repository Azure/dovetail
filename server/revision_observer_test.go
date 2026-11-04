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

type observationTestProvider struct {
	mu    sync.Mutex
	d     backend.RevisionDiscovery
	err   error
	calls int
}

func (p *observationTestProvider) LoadRevisionDiscovery(context.Context) (backend.RevisionDiscovery, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls++
	return p.d, p.err
}

func observerTestDiscovery() backend.RevisionDiscovery {
	s, _ := fencedTestActivation(1, 100, 10)
	s.Ready = true
	return backend.RevisionDiscovery{State: s, Address: "localhost:1234"}
}

func TestRevisionObserverRegressionLatches(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name   string
		change func(*backend.RevisionDiscovery)
	}{
		{"epoch", func(d *backend.RevisionDiscovery) { d.State.Token.Epoch-- }},
		{"owner", func(d *backend.RevisionDiscovery) { d.State.Token.Owner = "other" }},
		{"prefix", func(d *backend.RevisionDiscovery) { d.State.VisibleRevision-- }},
		{"claim", func(d *backend.RevisionDiscovery) { d.State.Claim.ID-- }},
		{"reservation", func(d *backend.RevisionDiscovery) { d.State.ReservedThrough-- }},
		{"address", func(d *backend.RevisionDiscovery) { d.Address = "" }},
		{"negative compaction", func(d *backend.RevisionDiscovery) { d.CompactedRevision = -1 }},
		{"compaction ahead of prefix", func(d *backend.RevisionDiscovery) { d.CompactedRevision = d.State.VisibleRevision + 1 }},
		{"new epoch floor", func(d *backend.RevisionDiscovery) { d.State.Token.Epoch++; d.State.Claim.ID++ }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			p := &observationTestProvider{d: observerTestDiscovery()}
			calls := 0
			o, err := NewRevisionObserver(p, RevisionObserverOptions{OnInvalid: func(error) { calls++ }})
			require.NoError(t, err)
			defer o.Close()
			require.NoError(t, o.Refresh(t.Context()))
			safe := p.d
			tt.change(&p.d)
			require.ErrorIs(t, o.Refresh(t.Context()), backend.ErrSchemaIncomplete)
			got, err := o.Discovery(t.Context())
			require.ErrorIs(t, err, backend.ErrSchemaIncomplete)
			safe.State.Ready = false
			require.Equal(t, safe, got)
			p.d = observerTestDiscovery()
			require.ErrorIs(t, o.Refresh(t.Context()), backend.ErrSchemaIncomplete)
			require.Equal(t, 1, calls)
			require.Equal(t, 2, p.calls, "fatal observer does not resume querying")
			require.Equal(t, int64(100), o.VisibleRevision())
		})
	}
}

func TestRevisionObserverTransitionsAndTransientError(t *testing.T) {
	t.Parallel()
	p := &observationTestProvider{d: observerTestDiscovery()}
	o, err := NewRevisionObserver(p, RevisionObserverOptions{})
	require.NoError(t, err)
	defer o.Close()
	require.NoError(t, o.Refresh(t.Context()))
	oldToken := p.d.State.Token
	p.d.State.Ready, p.d.State.Open = false, false
	p.d.State.Claim = backend.RevisionClaim{ID: 2, Owner: "next"}
	p.d.Address = "next:1234"
	require.NoError(t, o.Refresh(t.Context()))
	s, err := o.State(t.Context())
	require.NoError(t, err)
	require.Equal(t, oldToken, s.Token)
	require.False(t, s.Ready)
	p.d.State.Claim.Owner, p.d.Address = "", "" // release keeps the claim ID
	require.NoError(t, o.Refresh(t.Context()))
	p.err = errors.New("temporarily offline")
	require.ErrorIs(t, o.Refresh(t.Context()), p.err)
	require.Equal(t, int64(100), o.VisibleRevision())
	p.err = nil
	require.NoError(t, o.Refresh(t.Context()))
	s.VisibleRevision = 999
	require.Equal(t, int64(100), o.VisibleRevision(), "snapshots are values")
}

func TestRevisionObserverSharedWaitAndShutdown(t *testing.T) {
	t.Parallel()
	p := &observationTestProvider{d: observerTestDiscovery()}
	o, err := NewRevisionObserver(p, RevisionObserverOptions{Interval: time.Hour})
	require.NoError(t, err)
	defer o.Close()
	require.NoError(t, o.Start(t.Context()))
	sub := o.Subscribe()
	results := make(chan error, 10)
	var wg sync.WaitGroup
	for range 10 {
		wg.Add(1)
		go func() { defer wg.Done(); results <- o.WaitForRevision(t.Context(), 105) }()
	}
	p.mu.Lock()
	p.d.State.VisibleRevision = 105
	p.mu.Unlock()
	require.NoError(t, o.Refresh(t.Context()))
	wg.Wait()
	for range 10 {
		require.NoError(t, <-results)
	}
	<-sub
	p.mu.Lock()
	// Start and the explicit Refresh load once each; waiters below the
	// visible revision may add coalesced early loads.
	require.GreaterOrEqual(t, p.calls, 2)
	p.mu.Unlock()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, o.WaitForRevision(ctx, 106), context.Canceled)
	go func() { results <- o.WaitForRevision(t.Context(), 106) }()
	require.NoError(t, o.Close())
	require.ErrorIs(t, <-results, ErrRevisionObserverClosed)
	_, open := <-sub
	require.False(t, open)
	_, open = <-o.Subscribe()
	require.False(t, open)
	o.Unsubscribe(sub)
	require.ErrorIs(t, o.Refresh(t.Context()), ErrRevisionObserverClosed)
}

// A revision that is already durably published must become visible to a
// waiter without waiting for the poll interval.
func TestRevisionObserverWaitRequestsEarlyRefresh(t *testing.T) {
	t.Parallel()
	p := &observationTestProvider{d: observerTestDiscovery()}
	o, err := NewRevisionObserver(p, RevisionObserverOptions{Interval: time.Hour})
	require.NoError(t, err)
	defer o.Close()
	require.NoError(t, o.Start(t.Context()))
	for _, target := range []int64{101, 105, 110} {
		p.mu.Lock()
		p.d.State.VisibleRevision = target
		p.mu.Unlock()
		waitCtx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		require.NoError(t, o.WaitForRevision(waitCtx, target))
		cancel()
		require.GreaterOrEqual(t, o.VisibleRevision(), target)
	}
}

func TestRevisionObserverPollsAndParentCancellation(t *testing.T) {
	t.Parallel()
	p := &observationTestProvider{d: observerTestDiscovery()}
	o, err := NewRevisionObserver(p, RevisionObserverOptions{Interval: time.Millisecond})
	require.NoError(t, err)
	defer o.Close()
	ctx, cancel := context.WithCancel(t.Context())
	require.NoError(t, o.Start(ctx))
	p.mu.Lock()
	p.d.State.VisibleRevision++
	p.mu.Unlock()
	waitCtx, waitCancel := context.WithTimeout(t.Context(), time.Second)
	defer waitCancel()
	require.NoError(t, o.WaitForRevision(waitCtx, 101))
	sub := o.Subscribe()
	cancel()
	select {
	case _, open := <-sub:
		require.False(t, open)
	case <-waitCtx.Done():
		t.Fatal("subscriber not closed")
	}
}
