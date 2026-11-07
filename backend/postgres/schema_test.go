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

	ordinary := kvEventsStorageReloptionStatements(0)
	assert.Len(t, ordinary, 1)
	assert.Contains(t, ordinary[0], "ALTER TABLE kv_events SET")

	// An existing database keeps its own partition count.
	assert.Len(t, kvEventsStorageReloptionStatements(32), 32)

	partitioned := kvEventsStorageReloptionStatements(kvEventsPartitions)
	assert.Len(t, partitioned, kvEventsPartitions)
	for i, statement := range partitioned {
		assert.Contains(t, statement, fmt.Sprintf("ALTER TABLE kv_events_p%02d SET", i))
		assert.Contains(t, statement, "autovacuum_vacuum_scale_factor = 0.01")
		assert.Contains(t, statement, "autovacuum_analyze_scale_factor = 0.01")
		assert.Contains(t, statement, "toast_tuple_target = 8160")
	}
}

func hashBounds(modulus int, names ...int) map[string]string {
	bounds := make(map[string]string, len(names))
	for _, i := range names {
		bounds[fmt.Sprintf("kv_events_p%02d", i)] = fmt.Sprintf("forvalueswith(modulus%d,remainder%d)", modulus, i)
	}
	return bounds
}

func seq(n int) []int {
	out := make([]int, n)
	for i := range out {
		out[i] = i
	}
	return out
}

func TestKVEventsTopologyComplete(t *testing.T) {
	t.Parallel()

	mixed := hashBounds(8, seq(8)...)
	mixed["kv_events_p03"] = "forvalueswith(modulus32,remainder3)"
	renamed := hashBounds(8, seq(8)...)
	delete(renamed, "kv_events_p07")
	renamed["events_p07"] = "forvalueswith(modulus8,remainder7)"
	nonHash := hashBounds(8, seq(8)...)
	nonHash["kv_events_p00"] = "forvaluesfrom(0)to(10)"

	tests := []struct {
		name     string
		bounds   map[string]string
		count    int
		complete bool
	}{
		{name: "none", bounds: map[string]string{}, count: 0, complete: false},
		{name: "default count", bounds: hashBounds(kvEventsPartitions, seq(kvEventsPartitions)...), count: kvEventsPartitions, complete: true},
		{name: "existing 32", bounds: hashBounds(32, seq(32)...), count: 32, complete: true},
		{name: "missing partition", bounds: hashBounds(8, 0, 1, 2, 3, 4, 5, 6), count: 8, complete: false},
		{name: "mixed moduli", bounds: mixed, count: -1, complete: false},
		{name: "wrong name", bounds: renamed, count: 8, complete: false},
		{name: "non-hash bound", bounds: nonHash, count: -1, complete: false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.count, kvEventsPartitionCount(tc.bounds))
			assert.Equal(t, tc.complete, kvEventsTopologyComplete(tc.bounds))
		})
	}
}
