// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"math"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"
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

func TestCanonicalPrefixShadowCommittedTransitions(t *testing.T) {
	t.Parallel()
	builder, err := newCanonicalPrefixBuilder(testCanonicalPrefixConfig())
	require.NoError(t, err)
	shadow := &canonicalPrefixShadow{config: builder.config, builder: builder, indexedRevision: 1, pending: make(map[int64][]canonicalPrefixDelta)}
	shadow.RecordCommitted(0, []backend.LiveTransition{{Revision: 2, Key: []byte("/registry/pods/default/pod-a"), IsLive: true}})
	require.Len(t, shadow.pending, 1)
	require.Equal(t, int64(1), shadow.pending[2][0].delta)
}

func TestCanonicalPrefixShadowNetsReverseCommitOrder(t *testing.T) {
	t.Parallel()

	t.Run("absent key delete then create revisions", func(t *testing.T) {
		builder, err := newCanonicalPrefixBuilder(testCanonicalPrefixConfig())
		require.NoError(t, err)
		shadow := &canonicalPrefixShadow{
			config: builder.config, builder: builder, indexedRevision: 0,
			pending: make(map[int64][]canonicalPrefixDelta),
		}
		// Revision 2 physically commits first and creates the key. Revision 1
		// commits second and deletes it. The net cardinality through revision 2
		// is unchanged even though applying the transitions in revision order
		// would temporarily underflow.
		shadow.RecordCommitted(0, []backend.LiveTransition{{
			Revision: 2, Key: []byte("/registry/pods/default/pod-a"), IsLive: true,
		}})
		shadow.RecordCommitted(0, []backend.LiveTransition{{
			Revision: 1, Key: []byte("/registry/pods/default/pod-a"), WasLive: true,
		}})
		shadow.store = &Store{revisionSequencer: NewRevisionSequencer(nil, "test")}
		shadow.store.revisionSequencer.visibleRevision.Store(2)
		shadow.advance()

		require.False(t, shadow.poisoned)
		require.Equal(t, int64(2), shadow.snapshot.Load().indexedRevision)
		count, known := shadow.snapshot.Load().Count([]byte("/registry/pods/"))
		require.True(t, known)
		require.Zero(t, count)
	})

	t.Run("live key update then delete revisions", func(t *testing.T) {
		builder, err := newCanonicalPrefixBuilder(testCanonicalPrefixConfig())
		require.NoError(t, err)
		key := []byte("/registry/pods/default/pod-a")
		require.NoError(t, builder.Apply(key, 1))
		shadow := &canonicalPrefixShadow{
			config: builder.config, builder: builder, indexedRevision: 0,
			pending: make(map[int64][]canonicalPrefixDelta),
		}
		shadow.RecordCommitted(0, []backend.LiveTransition{{
			Revision: 2, Key: key, WasLive: true, IsLive: true,
		}})
		shadow.RecordCommitted(0, []backend.LiveTransition{{
			Revision: 1, Key: key, WasLive: true,
		}})
		shadow.store = &Store{revisionSequencer: NewRevisionSequencer(nil, "test")}
		shadow.store.revisionSequencer.visibleRevision.Store(2)
		shadow.advance()

		require.False(t, shadow.poisoned)
		count, known := shadow.snapshot.Load().Count([]byte("/registry/pods/"))
		require.True(t, known)
		require.Zero(t, count)
	})
}

func TestCanonicalPrefixShadowWaitsForCompletePhysicalTransitionChain(t *testing.T) {
	t.Parallel()
	builder, err := newCanonicalPrefixBuilder(testCanonicalPrefixConfig())
	require.NoError(t, err)
	shadow := &canonicalPrefixShadow{
		config: builder.config, builder: builder, indexedRevision: 0,
		pending: make(map[int64][]canonicalPrefixDelta),
	}
	key := []byte("/registry/pods/default/pod-a")
	shadow.RecordCommitted(0, []backend.LiveTransition{{Revision: 2, Key: key, IsLive: true}})
	shadow.RecordCommitted(0, []backend.LiveTransition{{Revision: 1, Key: key, WasLive: true}})
	shadow.store = &Store{revisionSequencer: NewRevisionSequencer(nil, "test")}

	shadow.store.revisionSequencer.visibleRevision.Store(1)
	shadow.advance()
	require.False(t, shadow.poisoned)
	require.Nil(t, shadow.snapshot.Load())
	require.Len(t, shadow.pending, 2)

	shadow.store.revisionSequencer.visibleRevision.Store(2)
	shadow.advance()
	require.False(t, shadow.poisoned)
	require.Equal(t, int64(2), shadow.snapshot.Load().indexedRevision)
	count, known := shadow.snapshot.Load().Count([]byte("/registry/pods/"))
	require.True(t, known)
	require.Zero(t, count)
}

func TestCanonicalPrefixShadowActiveMutationBlocksPublication(t *testing.T) {
	builder, err := newCanonicalPrefixBuilder(testCanonicalPrefixConfig())
	require.NoError(t, err)
	shadow := &canonicalPrefixShadow{
		config: builder.config, builder: builder, indexedRevision: 1,
		pending: make(map[int64][]canonicalPrefixDelta),
	}
	snapshot, err := builder.Snapshot(1, 0)
	require.NoError(t, err)
	shadow.publishLocked(snapshot)
	_, tracked := shadow.captureMutationGeneration()
	require.True(t, tracked)
	shadow.RecordCommitted(0, []backend.LiveTransition{{Revision: 2, Key: []byte("/registry/pods/default/a"), IsLive: true}})
	shadow.store = &Store{revisionSequencer: NewRevisionSequencer(nil, "test")}
	shadow.store.revisionSequencer.visibleRevision.Store(2)
	shadow.advance()
	require.Equal(t, int64(1), shadow.snapshot.Load().indexedRevision)
	shadow.finishMutation()
	shadow.advance()
	require.Equal(t, int64(2), shadow.snapshot.Load().indexedRevision)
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
		shadow := &canonicalPrefixShadow{config: builder.config, builder: builder, pending: make(map[int64][]canonicalPrefixDelta)}
		generation := shadow.generation.Load()
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			snapshot, snapshotErr := builder.Snapshot(42, generation)
			if snapshotErr == nil {
				shadow.state.Lock()
				if generation == shadow.generation.Load() {
					shadow.publishLocked(snapshot)
				}
				shadow.state.Unlock()
			}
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

func TestCanonicalPrefixShadowCompactionDoesNotInvalidate(t *testing.T) {
	t.Parallel()
	builder, err := newCanonicalPrefixBuilder(testCanonicalPrefixConfig())
	require.NoError(t, err)
	shadow := &canonicalPrefixShadow{config: builder.config, builder: builder, pending: make(map[int64][]canonicalPrefixDelta)}
	snapshot, err := builder.Snapshot(42, 0)
	require.NoError(t, err)
	shadow.publishLocked(snapshot)
	// Compaction has no shadow hook; the immutable live-count snapshot remains valid.
	require.NotNil(t, shadow.snapshot.Load())
	require.Equal(t, int64(42), shadow.snapshot.Load().indexedRevision)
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
