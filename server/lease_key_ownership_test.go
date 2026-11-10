// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestAcquireKeysCancelKeepsOrder cancels a lease mutation's wait for key
// ownership while an earlier batch still owns the key. A batch registered
// after the mutation waits only on the mutation, so the mutation must keep
// its registration until the earlier batch finishes.
func TestAcquireKeysCancelKeepsOrder(t *testing.T) {
	t.Parallel()
	cq := &CommandQueue{}
	cq.initKeyShards(16)

	earlier := newInFlightBatch("k")
	require.Empty(t, cq.registerBatchAndWaits(earlier))

	ctx, cancel := context.WithCancel(t.Context())
	acquired := make(chan error, 1)
	go func() {
		_, err := cq.acquireKeys(ctx, map[string]struct{}{"k": {}})
		acquired <- err
	}()
	// Register the mutation, then cancel its wait.
	require.Eventually(t, func() bool {
		cq.lockShards(cq.shardMask(earlier.keys))
		defer cq.unlockShards(cq.shardMask(earlier.keys))
		return cq.keyShards[keyShardIndex("k")].keys["k"] != earlier
	}, 5*time.Second, time.Millisecond)
	cancel()
	require.ErrorIs(t, <-acquired, context.Canceled)

	later := newInFlightBatch("k")
	waits := cq.registerBatchAndWaits(later)
	require.Len(t, waits, 1)
	select {
	case <-waits[0]:
		t.Fatal("the cancelled mutation released ownership before the earlier batch finished")
	case <-time.After(50 * time.Millisecond):
	}

	cq.releaseBatchKeys(earlier)
	close(earlier.done)
	select {
	case <-waits[0]:
	case <-time.After(5 * time.Second):
		t.Fatal("the cancelled mutation never released ownership")
	}
}
