// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type recordingNotifier struct {
	mu   sync.Mutex
	sent []string
}

func (n *recordingNotifier) Broadcast(_ context.Context, channel, _ string) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.sent = append(n.sent, channel)
	return nil
}

func (n *recordingNotifier) Listen(ctx context.Context, _ string, _ func(string)) error {
	<-ctx.Done()
	return nil
}

func (n *recordingNotifier) SupportsNotify() bool { return true }

func (n *recordingNotifier) count() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return len(n.sent)
}

func startTestObserver(t *testing.T) (*RevisionObserver, *observationTestProvider) {
	t.Helper()
	p := &observationTestProvider{d: observerTestDiscovery()}
	o, err := NewRevisionObserver(p, RevisionObserverOptions{Interval: time.Hour})
	require.NoError(t, err)
	t.Cleanup(func() { _ = o.Close() })
	require.NoError(t, o.Start(t.Context()))
	return o, p
}

func advanceTestObserver(t *testing.T, o *RevisionObserver, p *observationTestProvider, by int64) {
	t.Helper()
	p.mu.Lock()
	p.d.State.VisibleRevision += by
	p.d.State.ReservedThrough += by
	p.mu.Unlock()
	require.NoError(t, o.Refresh(t.Context()))
}

func TestBroadcastWatermarkAdvances(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		owner string
		want  int
	}{
		{name: "leader broadcasts each advance", owner: "incarnation", want: 2},
		{name: "follower never broadcasts", owner: "someone-else", want: 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			o, p := startTestObserver(t)
			n := &recordingNotifier{}
			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan struct{})
			go func() { defer close(done); broadcastWatermarkAdvances(ctx, o, tt.owner, n) }()
			// Wait for the worker to subscribe before advancing.
			require.Eventually(t, func() bool {
				o.mu.Lock()
				defer o.mu.Unlock()
				return len(o.subscribers) == 1
			}, time.Second, time.Millisecond)
			for i := range 2 {
				advanceTestObserver(t, o, p, 1)
				if tt.want > 0 {
					require.Eventually(t, func() bool { return n.count() == i+1 }, time.Second, time.Millisecond)
				}
			}
			// A refresh without an advance must not re-broadcast.
			require.NoError(t, o.Refresh(t.Context()))
			time.Sleep(20 * time.Millisecond)
			require.Equal(t, tt.want, n.count())
			cancel()
			<-done
		})
	}
}

func TestWatermarkWakeRequestsRefreshOnFollowerOnly(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		owner   string
		refresh bool
	}{
		{name: "follower refreshes", owner: "someone-else", refresh: true},
		{name: "leader ignores its own hint", owner: "incarnation", refresh: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			o, p := startTestObserver(t)
			p.mu.Lock()
			p.d.State.VisibleRevision++
			p.mu.Unlock()
			watermarkWake(o, tt.owner)("")
			if tt.refresh {
				require.Eventually(t, func() bool { return o.VisibleRevision() == 101 }, time.Second, time.Millisecond)
				return
			}
			time.Sleep(20 * time.Millisecond)
			require.Equal(t, int64(100), o.VisibleRevision())
		})
	}
}
