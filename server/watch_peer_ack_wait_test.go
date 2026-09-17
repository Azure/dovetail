// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

func TestPeerAckWaitersPollWithoutGlobalMaxChange(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		ackCh := make(chan struct{}, 1)
		var peer atomic.Int64
		peer.Store(16)
		globalMax := int64(17)
		var checks [2]atomic.Int64
		done := make(chan error, 2)
		for i := range checks {
			go func() {
				done <- waitForPeerAckPredicate(ctx, ackCh, func(context.Context) (bool, error) {
					checks[i].Add(1)
					return peer.Load() >= 17, nil
				})
			}()
		}
		synctest.Wait()
		for i := range checks {
			require.Equal(t, int64(1), checks[i].Load())
		}
		peer.Store(17) // MAX remains 17, so no notification is generated.
		require.Equal(t, globalMax, peer.Load())
		time.Sleep(20 * time.Millisecond)
		synctest.Wait()
		require.Len(t, done, 2)
		require.NoError(t, <-done)
		require.NoError(t, <-done)
		for i := range checks {
			require.Equal(t, int64(2), checks[i].Load())
		}
	})
}

func TestPeerAckPredicateWaitBoundaries(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"nil", "closed", "notification", "deadline", "cancel", "error", "initial"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
				defer cancel()
				var ch chan struct{}
				if mode == "closed" {
					ch = make(chan struct{})
					close(ch)
				}
				if mode == "notification" {
					ch = make(chan struct{}, 1)
				}
				var ready atomic.Bool
				ready.Store(mode == "initial")
				var checks atomic.Int64
				cause := errors.New("predicate query failed")
				done := make(chan error, 1)
				go func() {
					done <- waitForPeerAckPredicate(ctx, ch, func(context.Context) (bool, error) {
						checks.Add(1)
						if mode == "error" {
							return false, cause
						}
						return ready.Load(), nil
					})
				}()
				synctest.Wait()
				switch mode {
				case "deadline":
					time.Sleep(50 * time.Millisecond)
				case "cancel":
					cancel()
				case "nil", "closed", "notification":
					ready.Store(true)
					if mode == "notification" {
						ch <- struct{}{}
					} else {
						time.Sleep(20 * time.Millisecond)
					}
				}
				synctest.Wait()
				require.Len(t, done, 1)
				err := <-done
				switch mode {
				case "deadline":
					require.ErrorIs(t, err, context.DeadlineExceeded)
				case "cancel":
					require.ErrorIs(t, err, context.Canceled)
				case "error":
					require.ErrorIs(t, err, cause)
				default:
					require.NoError(t, err)
				}
				require.LessOrEqual(t, checks.Load(), int64(4), "closed channel must not spin")
				finishedChecks := checks.Load()
				time.Sleep(time.Second)
				synctest.Wait()
				require.Equal(t, finishedChecks, checks.Load())
			})
		})
	}
}
