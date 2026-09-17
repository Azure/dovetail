// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"
)

func TestLeaseBatcherClose(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		batcher := newLeaseBatcher(&Server{})
		defer batcher.Close()

		synctest.Wait()
		require.Len(t, batcher.workers, defaultLeaseWorkers)
	})
}

func TestMaxLeaseTTL_Constant(t *testing.T) {
	// Verify MaxLeaseTTL matches etcd's value (~285 years in seconds)
	expectedMaxTTL := int64(9000000000)
	if MaxLeaseTTL != expectedMaxTTL {
		t.Errorf("MaxLeaseTTL = %d, want %d", MaxLeaseTTL, expectedMaxTTL)
	}

	// Verify it's approximately 285 years
	years := float64(MaxLeaseTTL) / (365.25 * 24 * 60 * 60)
	if years < 285 || years > 286 {
		t.Errorf("MaxLeaseTTL represents %.2f years, expected ~285 years", years)
	}
}
