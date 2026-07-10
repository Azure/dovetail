// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestKVEventsLayoutForFlavor(t *testing.T) {
	t.Parallel()

	tests := []struct {
		flavor PGFlavor
		want   kvEventsLayout
	}{
		{flavor: PGFlavorVanilla, want: kvEventsLayoutHashPartitioned},
		{flavor: PGFlavorCitus, want: kvEventsLayoutHashPartitioned},
		{flavor: PGFlavorYugabyte, want: kvEventsLayoutUnpartitioned},
		{flavor: PGFlavorCockroach, want: kvEventsLayoutUnpartitioned},
		{flavor: PGFlavorUnknown, want: kvEventsLayoutUnpartitioned},
	}

	for _, tc := range tests {
		t.Run(string(tc.flavor), func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.want, kvEventsLayoutForFlavor(tc.flavor))
		})
	}
}
