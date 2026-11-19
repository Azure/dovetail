// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

// TestSnapshotCloseRacesBackendClose closes snapshots concurrently with the
// backend: no Close may panic, and every snapshot connection must be released
// (none stranded in the cleanup queue), so Backend.Close never waits out its
// pool-close timeout.
func TestSnapshotCloseRacesBackendClose(t *testing.T) {
	if testing.Short() || os.Getenv("DOVETAIL_TEST_DSN") == "" {
		t.Skip("set DOVETAIL_TEST_DSN")
	}
	iterations := 150
	if v := os.Getenv("RACE_ITERS"); v != "" {
		n, err := strconv.Atoi(v)
		require.NoError(t, err, "RACE_ITERS must be an integer")
		require.Positive(t, n, "RACE_ITERS must run at least one iteration")
		iterations = n
	}
	var panics, stranded, slowCloses atomic.Int64
	var firstPanic atomic.Value
	for range iterations {
		cfg, err := pgxpool.ParseConfig(os.Getenv("DOVETAIL_TEST_DSN"))
		require.NoError(t, err)
		cfg.MaxConns = 24
		pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
		require.NoError(t, err)
		ctx, cancel := context.WithCancel(context.Background())
		b := &Backend{ctx: ctx, cancel: cancel, pool: pool, readPool: pool, acquireTimeout: 5 * time.Second,
			cleanupCh: make(chan *cleanupItem, 1024)}
		for range defaultCleanupWorkers {
			b.cleanupWg.Go(b.cleanupWorker)
		}
		snaps := acquireSnapshots(t, b, 20)
		start := make(chan struct{})
		var wg sync.WaitGroup
		for _, s := range snaps {
			wg.Go(func() {
				defer func() {
					if r := recover(); r != nil {
						panics.Add(1)
						firstPanic.CompareAndSwap(nil, fmt.Sprint(r))
					}
				}()
				<-start
				_ = s.Close()
			})
		}
		var closeTook time.Duration
		wg.Go(func() {
			<-start
			began := time.Now()
			_ = b.Close()
			closeTook = time.Since(began)
		})
		close(start)
		wg.Wait()
		if n := len(b.cleanupCh); n > 0 {
			stranded.Add(int64(n))
		}
		if closeTook >= defaultCloseTimeout {
			slowCloses.Add(1)
		}
	}
	t.Logf("iterations=%d panics=%d stranded_items=%d closes_hitting_timeout=%d first_panic=%v",
		iterations, panics.Load(), stranded.Load(), slowCloses.Load(), firstPanic.Load())
	require.Zero(t, panics.Load(), "Snapshot.Close must not panic when racing Backend.Close")
	require.Zero(t, stranded.Load(), "no cleanup item may be left unprocessed")
	require.Zero(t, slowCloses.Load(), "Backend.Close must not wait out the pool-close timeout")
}

// acquireSnapshots takes n snapshots from b. If one cannot be taken, it closes
// those it took and then b before failing t, so no connection or cleanup
// worker outlives the test.
func acquireSnapshots(t *testing.T, b *Backend, n int) []*Snapshot {
	t.Helper()
	snaps := make([]*Snapshot, 0, n)
	for range n {
		s, err := b.GetSnapshot(context.Background())
		if err != nil {
			for _, s := range snaps {
				_ = s.Close()
			}
			_ = b.Close()
			require.NoError(t, err)
		}
		snaps = append(snaps, s.(*Snapshot))
	}
	return snaps
}
