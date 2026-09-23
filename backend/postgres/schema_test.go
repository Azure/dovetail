// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"fmt"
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

func TestKVEventsStorageReloptionStatements(t *testing.T) {
	t.Parallel()

	ordinary := kvEventsStorageReloptionStatements(false)
	assert.Len(t, ordinary, 1)
	assert.Contains(t, ordinary[0], "ALTER TABLE kv_events SET")

	partitioned := kvEventsStorageReloptionStatements(true)
	assert.Len(t, partitioned, kvEventsPartitions)
	for i, statement := range partitioned {
		assert.Contains(t, statement, fmt.Sprintf("ALTER TABLE kv_events_p%02d SET", i))
		assert.Contains(t, statement, "autovacuum_vacuum_scale_factor = 0.01")
		assert.Contains(t, statement, "autovacuum_analyze_scale_factor = 0.01")
		assert.Contains(t, statement, "toast_tuple_target = 8160")
	}
}
