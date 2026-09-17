// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/backend/postgres"
	"github.com/Azure/dovetail/pkg/etcderrors"
	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
)

type readDiscoveryFunc func(context.Context) (backend.RevisionDiscovery, error)

func (f readDiscoveryFunc) LoadRevisionDiscovery(ctx context.Context) (backend.RevisionDiscovery, error) {
	return f(ctx)
}

type pinnedReadBackend struct {
	backend.DirectQueryBackend
	latest     func() (*backend.Event, bool, error)
	historical func(int64) (*backend.Event, error)
}

func (b *pinnedReadBackend) GetLatestEventDirect(context.Context, []byte) (*backend.Event, bool, error) {
	return b.latest()
}

func (b *pinnedReadBackend) GetEventAtRevisionDirect(_ context.Context, _ []byte, revision int64) (*backend.Event, error) {
	return b.historical(revision)
}

func TestRangeReadRevisionPinnedAcrossFallback(t *testing.T) {
	t.Parallel()
	p := &observationTestProvider{d: observerTestDiscovery()}
	o, err := NewRevisionObserver(p, RevisionObserverOptions{})
	require.NoError(t, err)
	defer o.Close()
	queries := 0
	b := &pinnedReadBackend{
		latest: func() (*backend.Event, bool, error) {
			queries++
			// A later refresh cannot raise this request's captured boundary.
			p.d.State.VisibleRevision = 101
			require.NoError(t, o.Refresh(t.Context()))
			return &backend.Event{Key: []byte("key"), Value: []byte("new"), ModRevision: 101}, true, nil
		},
		historical: func(revision int64) (*backend.Event, error) {
			queries++
			require.Equal(t, int64(100), revision)
			return &backend.Event{Key: []byte("key"), Value: []byte("old"), ModRevision: 100}, nil
		},
	}
	s := &Server{store: &Store{backend: b, revisionObserver: o}, opts: &Options{}}
	s.store.(*Store).compactedRevision.Store(102)
	response, err := s.Range(t.Context(), &etcdserverpb.RangeRequest{Key: []byte("key")})
	require.NoError(t, err)
	require.Equal(t, int64(100), response.Header.Revision)
	require.Len(t, response.Kvs, 1)
	require.Equal(t, "old", string(response.Kvs[0].Value))
	require.Equal(t, 2, queries)
	require.Equal(t, 2, p.calls, "one request load plus the injected concurrent refresh, no fallback reacquisition")
}

func TestAcquireReadRevision(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name         string
		serializable bool
		change       func(*observationTestProvider, *RevisionObserver)
		want         int64
		wantErr      bool
	}{
		{"fresh", false, func(p *observationTestProvider, _ *RevisionObserver) { p.d.State.VisibleRevision++ }, 101, false},
		{"serializable", true, func(p *observationTestProvider, _ *RevisionObserver) { p.d.State.VisibleRevision++ }, 100, false},
		{"closed admission", false, func(p *observationTestProvider, _ *RevisionObserver) { p.d.State.Ready = false; p.d.State.Open = false }, 100, false},
		{"load error", false, func(p *observationTestProvider, _ *RevisionObserver) { p.err = errors.New("SQL unavailable") }, 0, true},
		{"inactive", false, func(p *observationTestProvider, _ *RevisionObserver) { p.d.State.Active = false }, 0, true},
		{"invalid", false, func(p *observationTestProvider, _ *RevisionObserver) { p.d.State.VisibleRevision = -1 }, 0, true},
		{"closed observer", true, func(_ *observationTestProvider, o *RevisionObserver) { _ = o.Close() }, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			p := &observationTestProvider{d: observerTestDiscovery()}
			o, err := NewRevisionObserver(p, RevisionObserverOptions{})
			require.NoError(t, err)
			defer o.Close()
			require.NoError(t, o.Refresh(t.Context()))
			tc.change(p, o)
			store := &Store{revisionObserver: o}
			got, err := store.AcquireReadRevision(t.Context(), tc.serializable)
			if tc.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				require.Equal(t, tc.want, got)
			}
		})
	}
	_, err := (&Store{backend: &postgres.Backend{}}).AcquireReadRevision(t.Context(), true)
	require.ErrorIs(t, err, backend.ErrRevisionFencingRequired)
}

func TestAcquireReadRevisionQueuedLoad(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		entered, release := make(chan struct{}), make(chan struct{})
		calls := 0
		o, err := NewRevisionObserver(readDiscoveryFunc(func(ctx context.Context) (backend.RevisionDiscovery, error) {
			calls++
			d := observerTestDiscovery()
			if calls == 1 {
				close(entered)
				select {
				case <-release:
				case <-ctx.Done():
					return d, ctx.Err()
				}
			} else {
				d.State.VisibleRevision++
			}
			return d, nil
		}), RevisionObserverOptions{})
		require.NoError(t, err)
		defer o.Close()
		first := make(chan error, 1)
		go func() { first <- o.Refresh(t.Context()) }() // Joined below; provider is context-bounded.
		<-entered
		result := make(chan int64, 1)
		failure := make(chan error, 1)
		go func() {
			r, err := (&Store{revisionObserver: o}).AcquireReadRevision(t.Context(), false)
			result <- r
			failure <- err
		}()
		synctest.Wait()
		require.Equal(t, 1, calls)
		close(release)
		require.NoError(t, <-first)
		require.NoError(t, <-failure)
		require.Equal(t, int64(101), <-result)
		require.Equal(t, 2, calls)
	})
}

func TestAcquireReadRevisionGateDeadline(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		p := &observationTestProvider{d: observerTestDiscovery()}
		o, err := NewRevisionObserver(p, RevisionObserverOptions{})
		require.NoError(t, err)
		defer o.Close()
		require.NoError(t, o.Refresh(t.Context()))
		o.refreshGate <- struct{}{}
		defer func() { <-o.refreshGate }()
		started := time.Now()
		_, err = (&Store{revisionObserver: o}).AcquireReadRevision(t.Context(), false)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Equal(t, backend.RevisionOperationTimeout, time.Since(started))
		require.Equal(t, 1, p.calls)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		_, err = (&Store{revisionObserver: o}).AcquireReadRevision(ctx, false)
		require.ErrorIs(t, err, context.Canceled)
		require.Equal(t, 1, p.calls)
	})
}

func TestRangeReadBarrierBeforeData(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		revision int64
		loadErr  error
		canceled bool
		want     codes.Code
	}{
		{"zero prefix", 0, nil, false, codes.OK},
		{"future", 1, nil, false, codes.OutOfRange},
		{"load error", 0, errors.New("SQL failed"), false, codes.Unavailable},
		{"canceled", 0, nil, true, codes.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			p := &observationTestProvider{d: backend.RevisionDiscovery{State: backend.RevisionState{Active: true}}, err: tc.loadErr}
			o, err := NewRevisionObserver(p, RevisionObserverOptions{})
			require.NoError(t, err)
			defer o.Close()
			// A nil backend would panic if data or shadow fallback were reached.
			s := &Server{store: &Store{revisionObserver: o}, opts: &Options{}}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.canceled {
				cancel()
			}
			resp, err := s.Range(ctx, &etcdserverpb.RangeRequest{Key: []byte("/registry/pods/"), RangeEnd: []byte("/registry/pods0"), CountOnly: true, Revision: tc.revision})
			if tc.canceled {
				require.ErrorIs(t, err, context.Canceled)
			} else {
				require.Equal(t, tc.want, status.Code(err))
			}
			if tc.want == codes.OK {
				require.Zero(t, resp.Header.Revision)
				require.Zero(t, resp.Count)
			} else {
				require.Nil(t, resp)
			}
			if tc.revision > 0 {
				require.ErrorIs(t, err, etcderrors.ErrGRPCFutureRev)
			}
			if !tc.canceled {
				require.Equal(t, 1, p.calls)
			}
		})
	}
}
