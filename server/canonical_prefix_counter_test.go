// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"math"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/backend/postgres"
)

func testCanonicalPrefixConfig() canonicalPrefixConfig {
	return canonicalPrefixConfig{
		roots: [][]byte{[]byte("/registry/")}, separator: '/', maxDepth: 2,
		maxCount: math.MaxInt64, maxEntries: 100,
	}
}

func TestCanonicalPrefixCounterSnapshot(t *testing.T) {
	t.Parallel()
	builder, err := newCanonicalPrefixBuilder(testCanonicalPrefixConfig())
	require.NoError(t, err)
	require.NoError(t, builder.Apply([]byte("/registry/pods/default/pod-a"), 1))
	require.NoError(t, builder.Apply([]byte("/registry/pods/default/pod-b"), 1))
	require.NoError(t, builder.Apply([]byte("/registry/services/kubernetes"), 1))

	snapshot, err := builder.Snapshot(42, 7)
	require.NoError(t, err)
	require.Equal(t, int64(42), snapshot.indexedRevision)
	require.Equal(t, uint64(7), snapshot.generation)

	tests := []struct {
		prefix string
		count  uint64
		known  bool
	}{
		{"/registry/", 3, true},
		{"/registry/pods/", 2, true},
		{"/registry/pods/default/", 2, true},
		{"/registry/configmaps/", 0, true},
		{"/registry/pods/default", 0, false},
	}
	for _, tc := range tests {
		count, known := snapshot.Count([]byte(tc.prefix))
		require.Equal(t, tc.count, count, tc.prefix)
		require.Equal(t, tc.known, known, tc.prefix)
	}
}

func TestCanonicalPrefixCounterApplyAtomicity(t *testing.T) {
	t.Parallel()
	config := testCanonicalPrefixConfig()
	config.maxCount = 2
	builder, err := newCanonicalPrefixBuilder(config)
	require.NoError(t, err)
	key := []byte("/registry/pods/default/pod-a")
	require.NoError(t, builder.Apply(key, 2))
	require.ErrorIs(t, builder.Apply(key, 1), errCanonicalPrefixOverflow)
	require.ErrorIs(t, builder.Apply(key, -3), errCanonicalPrefixUnderflow)
	require.NoError(t, builder.Apply(key, -2))
	require.Empty(t, builder.counts)
}

func TestCanonicalPrefixRangeEnd(t *testing.T) {
	t.Parallel()
	require.Equal(t, []byte("/registry0"), mustCanonicalPrefixRangeEnd(t, []byte("/registry/")))
	require.Equal(t, []byte{0x12, 0x35}, mustCanonicalPrefixRangeEnd(t, []byte{0x12, 0x34, 0xff}))
	_, ok := canonicalPrefixRangeEnd([]byte{0xff, 0xff})
	require.False(t, ok)
}

func mustCanonicalPrefixRangeEnd(t *testing.T, prefix []byte) []byte {
	t.Helper()
	end, ok := canonicalPrefixRangeEnd(prefix)
	require.True(t, ok)
	return end
}

func TestApplyCanonicalShadowEvents(t *testing.T) {
	t.Parallel()
	builder, err := newCanonicalPrefixBuilder(testCanonicalPrefixConfig())
	require.NoError(t, err)
	key := []byte("/registry/pods/default/pod-a")
	require.NoError(t, applyCanonicalShadowEvents(builder, []postgres.CanonicalShadowEvent{
		{Key: key, EventType: backend.EventTypePut, Version: 1},
		{Key: key, EventType: backend.EventTypePut, Version: 2},
		{Key: key, EventType: backend.EventTypeDelete, Version: 2},
	}))
	require.Empty(t, builder.counts)
}

func TestCanonicalPrefixCounterCountAllocs(t *testing.T) {
	builder, err := newCanonicalPrefixBuilder(testCanonicalPrefixConfig())
	require.NoError(t, err)
	require.NoError(t, builder.Apply([]byte("/registry/pods/default/pod-a"), 1))
	snapshot, err := builder.Snapshot(1, 1)
	require.NoError(t, err)
	prefix := []byte("/registry/pods/")
	require.Zero(t, testing.AllocsPerRun(1000, func() {
		_, _ = snapshot.Count(prefix)
	}))
}

func TestCanonicalPrefixShadowPublicationInvalidation(t *testing.T) {
	t.Parallel()
	builder, err := newCanonicalPrefixBuilder(testCanonicalPrefixConfig())
	require.NoError(t, err)
	require.NoError(t, builder.Apply([]byte("/registry/pods/default/pod-a"), 1))

	for range 100 {
		shadow := &canonicalPrefixShadow{config: builder.config}
		generation := shadow.generation.Load()
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			_ = shadow.publishGeneration(builder, 42, generation)
		}()
		go func() {
			defer wg.Done()
			shadow.Invalidate()
		}()
		wg.Wait()
		snapshot := shadow.snapshot.Load()
		if snapshot != nil {
			require.Equal(t, shadow.generation.Load(), snapshot.generation)
		}
	}
}

func TestCanonicalPrefixShadowCompactionInvalidation(t *testing.T) {
	t.Parallel()
	builder, err := newCanonicalPrefixBuilder(testCanonicalPrefixConfig())
	require.NoError(t, err)
	shadow := &canonicalPrefixShadow{config: builder.config}
	shadow.InvalidateCompacted(1)
	require.Equal(t, uint64(1), shadow.generation.Load())
	require.Equal(t, uint64(1), shadow.metrics.compactionInvalidations.Load())
	require.Error(t, shadow.publishGeneration(builder, 42, 0))
	require.Nil(t, shadow.snapshot.Load())
	require.NoError(t, shadow.publishGeneration(builder, 42, shadow.generation.Load()))

	shadow.InvalidateCompacted(42)
	require.NotNil(t, shadow.snapshot.Load())
	shadow.InvalidateCompacted(43)
	require.Nil(t, shadow.snapshot.Load())
	require.False(t, shadow.metrics.ready.Load())
	require.Equal(t, uint64(2), shadow.metrics.compactionInvalidations.Load())
	require.Equal(t, shadow.generation.Load(), shadow.metrics.generation.Load())
}

func TestCanonicalPrefixShadowAuditComparisons(t *testing.T) {
	t.Parallel()
	builder, err := newCanonicalPrefixBuilder(testCanonicalPrefixConfig())
	require.NoError(t, err)
	require.NoError(t, builder.Apply([]byte("/registry/pods/default/pod-a"), 1))
	snapshot, err := builder.Snapshot(42, 7)
	require.NoError(t, err)

	identical, err := builder.Snapshot(42, 7)
	require.NoError(t, err)
	require.True(t, canonicalPrefixSnapshotsEqual(snapshot, identical))
	require.True(t, canonicalRootCountsEqual(snapshot, []int64{1}))

	differentRevision, err := builder.Snapshot(43, 7)
	require.NoError(t, err)
	require.False(t, canonicalPrefixSnapshotsEqual(snapshot, differentRevision))
	require.False(t, canonicalRootCountsEqual(snapshot, []int64{0}))
	require.False(t, canonicalRootCountsEqual(snapshot, nil))
}
