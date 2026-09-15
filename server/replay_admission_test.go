// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func waitReplayAdmission(t *testing.T, a *replayAdmission, occupied, queued int) {
	t.Helper()
	require.Eventually(t, func() bool {
		a.mu.Lock()
		defer a.mu.Unlock()
		return a.occupied == occupied && a.waiters.Len() == queued
	}, 5*time.Second, time.Millisecond, "admission should have %d occupied and %d queued", occupied, queued)
}

type replayAcquireResult struct {
	lease *replayLease
	err   error
}

func startReplayAcquire(t *testing.T, a *replayAdmission, ctx, wctx context.Context) <-chan replayAcquireResult {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	result := make(chan replayAcquireResult, 1)
	var wg sync.WaitGroup
	var acquired replayAcquireResult
	wg.Add(1)
	// Cleanup cancels and joins the waiter, including on assertion failure.
	go func() {
		defer wg.Done()
		acquired.lease, acquired.err = a.acquire(ctx, wctx)
		result <- acquired
	}()
	t.Cleanup(func() {
		cancel()
		wg.Wait()
		if acquired.lease != nil {
			acquired.lease.release()
		}
	})
	return result
}

func receiveReplayLease(t *testing.T, result <-chan replayAcquireResult) *replayLease {
	t.Helper()
	select {
	case got := <-result:
		require.NoError(t, got.err)
		require.NotNil(t, got.lease)
		return got.lease
	case <-time.After(5 * time.Second):
		t.Fatal("admission did not grant the next waiter")
		return nil
	}
}

func TestReplayAdmissionFIFO(t *testing.T) {
	t.Parallel()
	for _, limit := range []int{1, 3} {
		t.Run(strconv.Itoa(limit), func(t *testing.T) {
			t.Parallel()
			a := newReplayAdmission(limit)
			var held []*replayLease
			for range limit {
				lease, err := a.acquire(t.Context(), t.Context())
				require.NoError(t, err)
				t.Cleanup(lease.release)
				held = append(held, lease)
			}
			b := startReplayAcquire(t, a, t.Context(), t.Context())
			waitReplayAdmission(t, a, limit, 1)
			c := startReplayAcquire(t, a, t.Context(), t.Context())
			waitReplayAdmission(t, a, limit, 2)
			held[0].release()
			// A's continuation must queue behind both B's reserved grant and C.
			continuation := startReplayAcquire(t, a, t.Context(), t.Context())
			waitReplayAdmission(t, a, limit, 2)
			bLease := receiveReplayLease(t, b)
			select {
			case <-c:
				t.Fatal("C barged ahead of B")
			case <-continuation:
				t.Fatal("continuation barged ahead of queued work")
			default:
			}
			bLease.release()
			bLease.release()
			cLease := receiveReplayLease(t, c)
			waitReplayAdmission(t, a, limit, 1)
			cLease.release()
			receiveReplayLease(t, continuation).release()
			for _, lease := range held {
				lease.release()
			}
			waitReplayAdmission(t, a, 0, 0)
		})
	}
}

func TestReplayAdmissionCancellation(t *testing.T) {
	t.Parallel()
	for _, owner := range []string{"replay", "watcher"} {
		for _, position := range []string{"before enqueue", "head", "middle", "tail", "reserved"} {
			t.Run(owner+"/"+position, func(t *testing.T) {
				t.Parallel()
				a := newReplayAdmission(1)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				rctx, wctx := context.Context(t.Context()), context.Context(t.Context())
				if owner == "replay" {
					rctx = ctx
				} else {
					wctx = ctx
				}
				if position == "before enqueue" {
					cancel()
					lease, err := a.acquire(rctx, wctx)
					require.ErrorIs(t, err, context.Canceled)
					require.Nil(t, lease)
					waitReplayAdmission(t, a, 0, 0)
					return
				}
				held, err := a.acquire(t.Context(), t.Context())
				require.NoError(t, err)
				defer held.release()
				index := map[string]int{"head": 0, "middle": 1, "tail": 2, "reserved": 0}[position]
				results := make([]<-chan replayAcquireResult, 3)
				for i := range results {
					if i == index {
						results[i] = startReplayAcquire(t, a, rctx, wctx)
					} else {
						results[i] = startReplayAcquire(t, a, t.Context(), t.Context())
					}
					waitReplayAdmission(t, a, 1, i+1)
				}
				if position == "reserved" {
					// Dispatch and cancel under the same lock: the grant is ready,
					// but acquire cannot return before the cancellation check.
					a.mu.Lock()
					waiter := a.waiters.Front().Value.(*replayWaiter)
					held.released = true
					a.occupied--
					a.dispatchLocked()
					assert.Equal(t, replayReserved, waiter.state)
					assert.Equal(t, 1, a.occupied, "unscheduled reservation consumes capacity")
					cancel()
					a.mu.Unlock()
				} else {
					cancel()
				}
				select {
				case got := <-results[index]:
					require.ErrorIs(t, got.err, context.Canceled)
					require.Nil(t, got.lease)
				case <-time.After(5 * time.Second):
					t.Fatal("canceled acquisition did not return")
				}
				if position != "reserved" {
					waitReplayAdmission(t, a, 1, 2)
					held.release()
				}
				for i, result := range results {
					if i != index {
						receiveReplayLease(t, result).release()
					}
				}
				waitReplayAdmission(t, a, 0, 0)
				lease, err := a.acquire(t.Context(), t.Context())
				require.NoError(t, err)
				lease.release()
				lease.release()
				waitReplayAdmission(t, a, 0, 0)
			})
		}
	}
}

func TestReplayAdmissionPositiveLimit(t *testing.T) {
	t.Parallel()
	assert.Panics(t, func() { newReplayAdmission(0) })
	assert.Panics(t, func() { newReplayAdmission(-1) })
}

func TestReplayAdmissionReservedSlotCannotBeBarged(t *testing.T) {
	t.Parallel()
	a := newReplayAdmission(1)
	// Keep the oldest waiter unscheduled deterministically. This is the exact
	// dispatch state an acquire sees before its awakened peer runs again.
	a.mu.Lock()
	w := &replayWaiter{grant: make(chan struct{})}
	w.entry = a.waiters.PushBack(w)
	a.dispatchLocked()
	assert.Equal(t, replayReserved, w.state)
	assert.Equal(t, 1, a.occupied)
	assert.Zero(t, a.waiters.Len())
	a.mu.Unlock()
	newcomer := startReplayAcquire(t, a, t.Context(), t.Context())
	waitReplayAdmission(t, a, 1, 1)
	select {
	case <-newcomer:
		t.Fatal("new arrival stole an unscheduled reservation")
	default:
	}
	a.mu.Lock()
	w.state = replayGranted
	a.mu.Unlock()
	(&replayLease{admission: a}).release()
	receiveReplayLease(t, newcomer).release()
	waitReplayAdmission(t, a, 0, 0)
}
