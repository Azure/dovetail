// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"testing"
)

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
