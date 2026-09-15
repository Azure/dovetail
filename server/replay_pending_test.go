// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/Azure/dovetail/backend"
)

type pendingReplayStore struct {
	*replayPageStore
}

func (s *pendingReplayStore) WaitForRevision(context.Context, int64) error {
	panic("pending replay must poll instead of calling the optional waiter")
}

// The pending row predates pattern registration and is deliberately absent from
// the live index. Only historical replay can deliver it.
func (s *pendingReplayStore) WatchSnapshot(context.Context) (*Snapshot, error) {
	return NewSnapshot(&mockBackendSnapshot{}), nil
}

func TestReplayPendingCommittedHistory(t *testing.T) {
	t.Parallel()
	for _, target := range []int64{6, 9} {
		t.Run(fmt.Sprintf("target%d", target), func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				var committed atomic.Int64
				committed.Store(target)
				var scanMu sync.Mutex
				var recorded []*replayLegacySnapshot
				scans := func() []*replayLegacySnapshot {
					scanMu.Lock()
					defer scanMu.Unlock()
					return append([]*replayLegacySnapshot(nil), recorded...)
				}
				s := &pendingReplayStore{replayPageStore: &replayPageStore{mockBroadcasterStorer: &mockBroadcasterStorer{
					revisionFn: committed.Load,
					snapshotFn: func(context.Context) (*Snapshot, error) {
						snap := &replayLegacySnapshot{events: []*backend.Event{{
							Revision: 6, ModRevision: 6, EventID: 60, Key: []byte("/pending"),
							Value: []byte("history-only"), EventType: backend.EventTypePut,
						}}}
						scanMu.Lock()
						recorded = append(recorded, snap)
						scanMu.Unlock()
						return NewSnapshot(&replayCursorSnapshot{snap}), nil
					},
				}}}
				s.safe.Store(5)
				b := NewBroadcaster(s).(*DefaultBroadcaster)
				b.replayAdmission = newReplayAdmission(1)
				b.ctx, b.cancelFn = context.WithCancel(t.Context())
				defer b.Close()
				id := b.RegisterWithFilter(6, []byte("/pending"), nil, false, true, nil)
				w := b.Get(id)
				synctest.Wait()
				require.Empty(t, scans())
				assertReplaySubscriptions(t, s.replayPageStore, 2, 1, 1)
				waitReplayAdmission(t, b.replayAdmission, 0, 0)
				require.True(t, w.isReplaying())
				require.Nil(t, w.patternPoller.Load())
				require.Empty(t, w.ch)
				require.Equal(t, int64(5), w.DeliveryCertificate(target))

				// K=1 remains available to another eligible replay while A waits.
				other := NewWatcherInfo(2, 1, []byte("/other"), nil, false, false, nil)
				defer other.Cancel()
				require.NoError(t, b.sendHistoricalEvents(t.Context(), other))
				require.Len(t, scans(), 1)
				require.Equal(t, int64(5), scans()[0].calls[0].max)
				assertReplaySubscriptions(t, s.replayPageStore, 3, 2, 1)

				committed.Store(target + 1)
				if target == 9 {
					s.safe.Store(8) // Above start=6, but still below the captured H=9.
					time.Sleep(20 * time.Millisecond)
					synctest.Wait()
					require.Len(t, scans(), 1)
					require.True(t, w.isReplaying())
					require.Empty(t, w.ch)
				}
				// Pending watermark lag is not a page/delivery timeout.
				time.Sleep(31 * time.Second)
				synctest.Wait()
				require.Len(t, scans(), 1)
				require.Empty(t, w.cancelCh)
				// Atomic-backed silent advance characterization, not an invocation
				// of ReInitialize: no notification or optional waiter wake is sent.
				s.safe.Store(target)
				synctest.Wait()
				require.Len(t, scans(), 1, "silent advance waits for the ticker")
				time.Sleep(20 * time.Millisecond)
				synctest.Wait()
				require.Len(t, scans(), 2, "ticker must release the fixed-target wait")
				time.Sleep(201 * time.Millisecond)
				synctest.Wait()
				require.False(t, w.isReplaying())
				require.NotNil(t, w.patternPoller.Load())
				require.Len(t, scans(), 2)
				require.Equal(t, int64(6), scans()[1].calls[0].min)
				require.Equal(t, target, scans()[1].calls[0].max)
				require.Equal(t, 1, scans()[1].closeCount)
				msg, ok := w.tryReceive()
				require.True(t, ok)
				require.Equal(t, "history-only", string(msg.event.Kv.Value))
				require.Equal(t, int64(6), msg.event.Kv.ModRevision)
				marker, ok := w.tryReceive()
				require.True(t, ok)
				require.NotNil(t, marker.event)
				require.Nil(t, marker.event.Kv)
				require.Empty(t, w.ch)
				require.Equal(t, ReplayStats{}, b.ReplayStats())
				assertReplaySubscriptions(t, s.replayPageStore, 4, 4, 0)
			})
		})
	}
}

func TestReplayPendingCancellation(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"broadcaster cancellation", "watcher cancellation"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				w := NewWatcherInfo(1, 6, nil, nil, false, false, nil)
				defer w.Cancel()
				s := &pendingReplayStore{replayPageStore: &replayPageStore{mockBroadcasterStorer: &mockBroadcasterStorer{
					revisionFn: func() int64 { return 6 },
				}}}
				s.safe.Store(5)
				b := NewBroadcaster(s).(*DefaultBroadcaster)
				w.setReplaying(true)
				b.wg.Add(1)
				go b.replayHistoricalEvents(ctx, w) // Joined below; either owner ends the wait.
				synctest.Wait()
				assertReplaySubscriptions(t, s.replayPageStore, 2, 1, 1)
				switch mode {
				case "broadcaster cancellation":
					cancel()
				case "watcher cancellation":
					w.Cancel()
				}
				b.wg.Wait()
				assertReplaySubscriptions(t, s.replayPageStore, 2, 2, 0)
				waitReplayAdmission(t, b.replayAdmission, 0, 0)
				require.Empty(t, w.cancelCh)
				require.Equal(t, ReplayStats{}, b.ReplayStats())
				require.Nil(t, w.patternPoller.Load())
				require.Empty(t, w.ch)
			})
		})
	}
}

type pendingFallbackStore struct {
	Storer
	subscribe   func() chan int64
	unsubscribe func(chan int64)
}

func (s *pendingFallbackStore) SubscribeWatermark() chan int64     { return s.subscribe() }
func (s *pendingFallbackStore) UnsubscribeWatermark(ch chan int64) { s.unsubscribe(ch) }

func TestReplayPendingFallback(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"absent", "nil", "closed", "subscribe race", "stale payload", "discarded notification", "broadcaster cancellation", "watcher cancellation"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				var safe atomic.Int64
				safe.Store(5)
				var reads atomic.Int64
				base := &mockBroadcasterStorer{safeRevisionFn: func() int64 {
					reads.Add(1)
					return safe.Load()
				}}
				var store Storer = struct{ Storer }{base} // Hide optional capabilities.
				ch := make(chan int64, 1)
				var subscribed, unsubscribed int
				if mode != "absent" {
					store = &pendingFallbackStore{Storer: base, subscribe: func() chan int64 {
						subscribed++
						switch mode {
						case "nil":
							return nil
						case "closed":
							close(ch)
						case "subscribe race":
							safe.Store(6)
						case "stale payload":
							ch <- 100
						case "discarded notification":
							ch <- 6
							<-ch
						}
						return ch
					}, unsubscribe: func(original chan int64) {
						assert.Equal(t, ch, original)
						unsubscribed++
					}}
				}
				b := NewBroadcaster(store).(*DefaultBroadcaster)
				w := NewWatcherInfo(1, 6, nil, nil, false, false, nil)
				defer w.Cancel()
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				done := make(chan error, 1)
				var wg sync.WaitGroup
				wg.Add(1)
				go func() {
					defer wg.Done()
					done <- b.waitForSafeRevision(ctx, w, 6)
				}() // Context cancellation or the target advance ends this worker.
				synctest.Wait()
				if mode != "subscribe race" {
					require.Empty(t, done, "notification payload is not safe-revision proof")
					before := reads.Load()
					time.Sleep(100 * time.Millisecond)
					synctest.Wait()
					require.LessOrEqual(t, reads.Load()-before, int64(6), "closed channel must not spin")
				}
				switch mode {
				case "broadcaster cancellation":
					cancel()
				case "watcher cancellation":
					w.Cancel()
				default:
					safe.Store(6) // No notification: polling must recover.
				}
				wg.Wait()
				if ctx.Err() != nil || w.ctx.Err() != nil {
					require.ErrorIs(t, <-done, context.Canceled)
				} else {
					require.NoError(t, <-done)
				}
				if mode == "absent" {
					require.Zero(t, subscribed)
				} else {
					require.Equal(t, 1, subscribed)
				}
				if mode == "absent" || mode == "nil" {
					require.Zero(t, unsubscribed)
				} else {
					require.Equal(t, 1, unsubscribed)
				}
			})
		})
	}
}

func TestReplayPendingCreated(t *testing.T) {
	t.Parallel()
	h := newRealWatchRecovery(t, 5, nil)
	s := &pendingReplayStore{replayPageStore: &replayPageStore{mockBroadcasterStorer: &mockBroadcasterStorer{
		revisionFn: func() int64 { return 6 },
	}}}
	s.safe.Store(5)
	// No watches exist yet, so both real owners can safely use the gated source.
	h.b.store, h.srv.store = s, s
	ch := h.cli.Watch(h.ctx, "/pending", clientv3.WithRev(6), clientv3.WithCreatedNotify())
	response := h.receive(ch)
	require.True(t, response.Created)
	require.NoError(t, response.Err())
	require.Equal(t, int64(5), response.Header.Revision)
	require.Eventually(t, func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.subscribed == 2 && s.unsubscribed == 1
	}, 5*time.Second, time.Millisecond, "replay did not enter pending wait")
	aw := h.ready("/pending")
	require.True(t, aw.watcher.isReplaying())
	require.Nil(t, aw.watcher.patternPoller.Load())
	require.Empty(t, aw.watcher.ch)
	assertReplaySubscriptions(t, s.replayPageStore, 2, 1, 1)
	waitReplayAdmission(t, h.b.replayAdmission, 0, 0)
}
