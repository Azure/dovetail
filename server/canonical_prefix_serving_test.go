// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// buildServingShadow builds a canonicalPrefixShadow with a single published
// immutable snapshot at the given revision containing the supplied live keys.
func buildServingShadow(t *testing.T, revision int64, generation uint64, keys ...string) *canonicalPrefixShadow {
	t.Helper()
	builder, err := newCanonicalPrefixBuilder(testCanonicalPrefixConfig())
	require.NoError(t, err)
	for _, k := range keys {
		require.NoError(t, builder.Apply([]byte(k), 1))
	}
	snap, err := builder.Snapshot(revision, generation)
	require.NoError(t, err)
	shadow := &canonicalPrefixShadow{config: builder.config}
	shadow.snapshot.Store(snap)
	return shadow
}

func TestTryCountHit(t *testing.T) {
	t.Parallel()
	shadow := buildServingShadow(t, 42, 1,
		"/registry/pods/default/pod-a",
		"/registry/pods/default/pod-b",
		"/registry/services/kubernetes")

	// Root prefix.
	count, ok := shadow.TryCount([]byte("/registry/"), 42)
	require.True(t, ok)
	require.Equal(t, int64(3), count)

	// Resource prefix.
	count, ok = shadow.TryCount([]byte("/registry/pods/"), 42)
	require.True(t, ok)
	require.Equal(t, int64(2), count)

	// Namespace prefix (depth 2).
	count, ok = shadow.TryCount([]byte("/registry/pods/default/"), 42)
	require.True(t, ok)
	require.Equal(t, int64(2), count)

	require.Zero(t, shadow.metrics.servingMissNil.Load()+
		shadow.metrics.servingMissRevision.Load()+
		shadow.metrics.servingMissIneligible.Load(), "no misses expected on hits")
}

func TestTryCountEligibleAbsentIsExactZero(t *testing.T) {
	t.Parallel()
	shadow := buildServingShadow(t, 42, 1, "/registry/pods/default/pod-a")

	// Structurally eligible but absent resource prefix -> exact zero, hit.
	count, ok := shadow.TryCount([]byte("/registry/configmaps/"), 42)
	require.True(t, ok)
	require.Equal(t, int64(0), count)
	require.Zero(t, shadow.metrics.servingMissIneligible.Load())
}

func TestTryCountMissNil(t *testing.T) {
	t.Parallel()
	shadow := &canonicalPrefixShadow{config: testCanonicalPrefixConfig()}
	count, ok := shadow.TryCount([]byte("/registry/"), 42)
	require.False(t, ok)
	require.Equal(t, int64(0), count)
	require.Equal(t, uint64(1), shadow.metrics.servingMissNil.Load())
}

func TestTryCountMissRevisionMismatch(t *testing.T) {
	t.Parallel()
	shadow := buildServingShadow(t, 42, 1, "/registry/pods/default/pod-a")

	// responseRevision below the snapshot revision -> hard invariant miss.
	count, ok := shadow.TryCount([]byte("/registry/"), 41)
	require.False(t, ok)
	require.Equal(t, int64(0), count)
	require.Equal(t, uint64(1), shadow.metrics.servingMissRevision.Load())

	// responseRevision above the snapshot revision -> also a miss.
	_, ok = shadow.TryCount([]byte("/registry/"), 43)
	require.False(t, ok)
	require.Equal(t, uint64(2), shadow.metrics.servingMissRevision.Load())
}

func TestTryCountMissIneligible(t *testing.T) {
	t.Parallel()
	shadow := buildServingShadow(t, 42, 1, "/registry/pods/default/pod-a")

	cases := []struct {
		name   string
		prefix string
	}{
		{"depth beyond max", "/registry/pods/default/sub/"},
		{"non registry root", "/other/pods/"},
		{"missing trailing separator", "/registry/pods"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			count, ok := shadow.TryCount([]byte(tc.prefix), 42)
			require.False(t, ok)
			require.Equal(t, int64(0), count)
		})
	}
	require.Equal(t, uint64(len(cases)), shadow.metrics.servingMissIneligible.Load())
}
