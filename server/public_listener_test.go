// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"errors"
	"net"
	"testing"

	"github.com/stretchr/testify/require"
)

type listenerFailureStore struct {
	Storer
	failure error
	closed  int
	open    func(context.Context) error
}

func (s *listenerFailureStore) Open(ctx context.Context) error {
	if s.open != nil {
		return s.open(ctx)
	}
	return s.failure
}
func (s *listenerFailureStore) Close() error { s.closed++; return nil }

func TestFailedOpenReleasesPublicListener(t *testing.T) {
	// Open changes grpc.EnableTracing; do not run concurrent Open tests.
	failure := errors.New("injected startup failure after public bind")
	store := &listenerFailureStore{failure: failure}
	s := &Server{opts: &Options{ListenAddress: "127.0.0.1:0"}, store: store}
	require.ErrorIs(t, s.Open(t.Context()), failure)
	require.NotEmpty(t, s.ListenAddress())
	host, _, err := net.SplitHostPort(s.ListenAddress())
	require.NoError(t, err)
	require.Equal(t, "127.0.0.1", host)
	_, port, err := net.SplitHostPort(s.ListenAddress())
	require.NoError(t, err)
	require.Equal(t, port, s.opts.Port, "MemberList must not advertise port zero")
	listener, err := net.Listen("tcp", s.ListenAddress())
	require.NoError(t, err, "failed Open must release the socket before returning")
	defer listener.Close()
	require.NoError(t, s.Close())
	require.Equal(t, 1, store.closed)
}

func TestOccupiedRevisionListenerReleasesPublicSocket(t *testing.T) {
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer occupied.Close()
	controller, err := NewRevisionController(newControllerTestManager(), controllerTestOptions())
	require.NoError(t, err)
	store := &listenerFailureStore{}
	s := &Server{opts: &Options{ListenAddress: "127.0.0.1:0", LeaderElection: &LeaderElectionConfig{GRPCAddress: occupied.Addr().String()}}, store: store, revisionController: controller}
	store.open = s.startRevisionRuntime
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	err = s.Open(t.Context())
	require.ErrorContains(t, err, "listen for fenced revision RPCs")
	require.Empty(t, s.RevisionAddress())
	public, err := net.Listen("tcp", s.ListenAddress())
	require.NoError(t, err)
	defer public.Close()
	other, err := net.Listen("tcp", occupied.Addr().String())
	if other != nil {
		other.Close()
	}
	require.Error(t, err, "the occupying actor must retain its listener")
	require.Equal(t, 1, store.closed)
}

type closeErrorListener struct {
	net.Listener
	failure error
	calls   int
}

func (l *closeErrorListener) Close() error { l.calls++; return l.failure }

func TestPublicListenerCloseErrors(t *testing.T) {
	t.Parallel()
	for _, failure := range []error{net.ErrClosed, errors.New("close failed")} {
		t.Run(failure.Error(), func(t *testing.T) {
			t.Parallel()
			listener := &closeErrorListener{failure: failure}
			store := &listenerFailureStore{}
			s := &Server{ownedPublicListener: listener, store: store}
			err := s.Close()
			if errors.Is(failure, net.ErrClosed) {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, failure)
			}
			require.Equal(t, err, s.Close())
			require.Equal(t, 1, listener.calls)
			require.Equal(t, 1, store.closed, "socket failure must not stop remaining cleanup")
		})
	}
}
