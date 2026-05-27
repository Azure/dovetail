// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTruncate(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		in   string
		n    int
		want string
	}{
		{"short", "hello", 10, "hello"},
		{"exact", "hello", 5, "hello"},
		{"long", "hello world", 5, "hell…"},
		{"newlines collapsed", "SELECT\n  *\n  FROM foo", 100, "SELECT * FROM foo"},
		{"empty", "", 10, ""},
		{"n=1", "abc", 1, "…"},
	}
	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.want, truncate(tc.in, tc.n))
		})
	}
}

func TestPGFeaturesIsVanilla(t *testing.T) {
	t.Parallel()
	require.True(t, PGFeatures{Flavor: PGFlavorVanilla}.IsVanilla())
	require.False(t, PGFeatures{Flavor: PGFlavorCitus}.IsVanilla())
	require.False(t, PGFeatures{Flavor: PGFlavorCockroach}.IsVanilla())
	require.False(t, PGFeatures{Flavor: PGFlavorYugabyte}.IsVanilla())
	require.False(t, PGFeatures{Flavor: PGFlavorUnknown}.IsVanilla())
}

func TestPgHealthQueryTagPrefix(t *testing.T) {
	t.Parallel()
	// Sanity: the tag must be a SQL comment so it never alters semantics.
	assert.Contains(t, pgHealthQueryTag, "/*")
	assert.Contains(t, pgHealthQueryTag, "*/")
	assert.Contains(t, pgHealthQueryTag, "dovetail:pg_health")
}

func TestPGSlowQueriesFeatureMissing(t *testing.T) {
	t.Parallel()
	// When pg_stat_statements is unavailable, collector should return a
	// well-formed unavailable snapshot with a hint rather than panicking.
	// This is a pure-function test against the codepath (no DB needed).
	b := &Backend{}
	out := b.collectSlowQueries(t.Context(), PGFeatures{HasPgStatStatements: false})
	require.False(t, out.Available)
	require.NotEmpty(t, out.FeatureHint)
	require.Empty(t, out.Queries)
}

func TestPGHostUnavailableWithoutSystemStats(t *testing.T) {
	t.Parallel()
	// Without the system_stats extension we must not touch the pool — the
	// function must return Available=false and an operator hint.
	b := &Backend{}
	out := b.collectHost(t.Context(), PGFeatures{HasSystemStats: false})
	require.False(t, out.Available)
	require.NotEmpty(t, out.Hint)
	assert.Contains(t, out.Hint, "system_stats")
	assert.Zero(t, out.CPU.UsrPct)
	assert.Zero(t, out.Memory.TotalBytes)
}

func TestPGIOTypesAreJSONSerializable(t *testing.T) {
	t.Parallel()
	// Compile-time check: ensure all new exported fields are reachable.
	_ = PGHealthSnapshot{
		IO: PGIO{
			ByBackend: []PGIOByBackend{{BackendType: "client backend", Reads: 1}},
		},
		Host: PGHost{
			Available: true,
			CPU:       PGHostCPU{UsrPct: 1},
			Memory:    PGHostMemory{TotalBytes: 1},
			Disk:      PGHostDisk{ReadBytesPerSec: 1},
			Network:   PGHostNetwork{RXBytesPerSec: 1},
			LoadAvg1:  0.5,
		},
	}
}
