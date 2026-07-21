// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestPollNotifier_BroadcastIsNoOp verifies that Broadcast on a pollNotifier
// returns nil without performing any I/O. Callers must not treat success as a
// delivery confirmation.
func TestPollNotifier_BroadcastIsNoOp(t *testing.T) {
	t.Parallel()

	n := NewPollNotifier(50 * time.Millisecond)
	require.False(t, n.SupportsNotify(), "pollNotifier must report SupportsNotify=false")

	for i := 0; i < 5; i++ {
		require.NoError(t, n.Broadcast(context.Background(), "any_channel", "payload"))
	}
}

// TestPollNotifier_ListenTicks verifies that Listen invokes onWake with an
// empty payload on the configured cadence and shuts down cleanly when the
// context is cancelled.
func TestPollNotifier_ListenTicks(t *testing.T) {
	t.Parallel()

	const interval = 25 * time.Millisecond
	n := NewPollNotifier(interval)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	const requiredTicks = 3
	ticks := make(chan string, requiredTicks)
	done := make(chan error, 1)
	go func() {
		done <- n.Listen(ctx, "watermark_advance", func(payload string) {
			select {
			case ticks <- payload:
			default:
			}
		})
	}()

	deadline := time.NewTimer(2 * time.Second)
	defer deadline.Stop()

	observedTicks := 0
	timedOut := false
	for observedTicks < requiredTicks {
		select {
		case payload := <-ticks:
			assert.Empty(t, payload, "pollNotifier must invoke onWake with empty payload")
			observedTicks++
		case <-deadline.C:
			timedOut = true
		}
		if timedOut {
			break
		}
	}

	cancel()

	select {
	case err := <-done:
		require.NoError(t, err, "Listen must return nil on context cancellation")
	case <-time.After(2 * time.Second):
		t.Fatal("Listen did not return within 2s of context cancellation")
	}

	require.False(t, timedOut, "timed out after observing %d of %d ticks", observedTicks, requiredTicks)
}

// TestPollNotifier_ListenReturnsOnCtxCancel verifies that Listen exits promptly
// when the context is already cancelled before Listen is called.
func TestPollNotifier_ListenReturnsOnCtxCancel(t *testing.T) {
	t.Parallel()

	n := NewPollNotifier(time.Second)

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // cancel before Listen

	done := make(chan error, 1)
	go func() {
		done <- n.Listen(ctx, "any", func(string) {})
	}()

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("Listen did not return promptly on pre-cancelled context")
	}
}
