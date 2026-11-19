// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

// newCleanupTestBackend returns a backend whose pools never connect, with its
// cleanup workers running, as NewBackend starts them.
func newCleanupTestBackend(t testing.TB, queue int) *Backend {
	t.Helper()
	cfg, err := pgxpool.ParseConfig("postgres://cleanup-test.invalid:1/x")
	require.NoError(t, err)
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	b := &Backend{ctx: ctx, cancel: cancel, pool: pool, readPool: pool, cleanupCh: make(chan *cleanupItem, queue)}
	for range defaultCleanupWorkers {
		b.cleanupWg.Go(b.cleanupWorker)
	}
	return b
}

func TestEnqueueCleanupOutcomes(t *testing.T) {
	t.Parallel()
	b := newCleanupTestBackend(t, 1)
	require.NoError(t, b.Close())
	require.Equal(t, cleanupBackendClosed, b.enqueueCleanup(&cleanupItem{}), "no send after Close")

	full := &Backend{cleanupCh: make(chan *cleanupItem, 1)}
	require.Equal(t, cleanupQueued, full.enqueueCleanup(&cleanupItem{}))
	require.Equal(t, cleanupQueueFull, full.enqueueCleanup(&cleanupItem{}))
}

// TestEnqueueCleanupRacesClose races sends with Close many times: none may
// panic, and every queued item must be drained before Close returns.
func TestEnqueueCleanupRacesClose(t *testing.T) {
	t.Parallel()
	for range 2000 {
		b := newCleanupTestBackend(t, 64)
		var queued atomic.Int64
		start := make(chan struct{})
		var wg sync.WaitGroup
		for range 16 {
			wg.Go(func() {
				<-start
				for range 8 {
					if b.enqueueCleanup(&cleanupItem{}) == cleanupQueued {
						queued.Add(1)
					}
				}
			})
		}
		wg.Go(func() {
			<-start
			require.NoError(t, b.Close())
		})
		close(start)
		wg.Wait()
		require.Zero(t, len(b.cleanupCh), "Close returned with %d of %d queued items undrained", len(b.cleanupCh), queued.Load())
	}
}

func BenchmarkCleanupEnqueue(b *testing.B) {
	run := func(b *testing.B, send func(*Backend, *cleanupItem) bool) {
		be := newCleanupTestBackend(b, defaultCleanupChannelBufferSize)
		b.Cleanup(func() { _ = be.Close() })
		item := &cleanupItem{}
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				send(be, item)
			}
		})
	}
	b.Run("channel-only", func(b *testing.B) {
		run(b, func(be *Backend, item *cleanupItem) bool {
			select {
			case be.cleanupCh <- item:
				return true
			default:
				return false
			}
		})
	})
	b.Run("rlock-closed-channel", func(b *testing.B) {
		run(b, func(be *Backend, item *cleanupItem) bool { return be.enqueueCleanup(item) == cleanupQueued })
	})
}
