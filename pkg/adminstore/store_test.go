// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package adminstore

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math/rand"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/vfs"
	"github.com/cockroachdb/pebble/vfs/errorfs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestStoreWriteAndReadLatest(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	s, err := Open(dir, 0)
	require.NoError(t, err)
	defer s.Close()

	// Write a snapshot
	err = s.WriteSnapshot("rpc", []byte(`{"count":42}`))
	require.NoError(t, err)

	// Read it back
	data, err := s.ReadLatest("rpc")
	require.NoError(t, err)
	assert.Equal(t, `{"count":42}`, string(data))
}

func TestStoreReadLatestReturnsNilForMissingCategory(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	s, err := Open(dir, 0)
	require.NoError(t, err)
	defer s.Close()

	data, err := s.ReadLatest("nonexistent")
	require.NoError(t, err)
	assert.Nil(t, data)
}

func TestStoreReadLatestReturnsMostRecent(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	s, err := Open(dir, 0)
	require.NoError(t, err)
	defer s.Close()

	// Write multiple snapshots with different time buckets by writing directly
	// with keys that have different timestamps
	key1 := makeKey("rpc", time.Now().Add(-30*time.Second))
	key2 := makeKey("rpc", time.Now())

	require.NoError(t, s.db.Set(key1, []byte(`{"count":1}`), pebble.NoSync))
	require.NoError(t, s.db.Set(key2, []byte(`{"count":2}`), pebble.NoSync))

	data, err := s.ReadLatest("rpc")
	require.NoError(t, err)
	assert.Equal(t, `{"count":2}`, string(data))
}

func TestStoreReadRange(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	s, err := Open(dir, 0)
	require.NoError(t, err)
	defer s.Close()

	now := time.Now()

	// Write entries at different time buckets
	for i := 0; i < 5; i++ {
		ts := now.Add(time.Duration(i*timeBucketSeconds) * time.Second)
		key := makeKey("rpc", ts)
		require.NoError(t, s.db.Set(key, []byte(fmt.Sprintf(`{"i":%d}`, i)), pebble.NoSync))
	}

	// Read all entries
	entries, err := s.ReadRange("rpc", now.Add(-time.Second))
	require.NoError(t, err)
	assert.Len(t, entries, 5)

	// Read entries since midpoint
	entries, err = s.ReadRange("rpc", now.Add(2*timeBucketSeconds*time.Second))
	require.NoError(t, err)
	assert.Len(t, entries, 3)
}

func TestStoreCategoriesAreIsolated(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	s, err := Open(dir, 0)
	require.NoError(t, err)
	defer s.Close()

	require.NoError(t, s.WriteSnapshot("rpc", []byte(`{"rpc":true}`)))
	require.NoError(t, s.WriteSnapshot("pools", []byte(`{"pools":true}`)))

	rpcData, err := s.ReadLatest("rpc")
	require.NoError(t, err)
	assert.Equal(t, `{"rpc":true}`, string(rpcData))

	poolsData, err := s.ReadLatest("pools")
	require.NoError(t, err)
	assert.Equal(t, `{"pools":true}`, string(poolsData))
}

func TestStoreCloseIsIdempotent(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	s, err := Open(dir, 0)
	require.NoError(t, err)

	require.NoError(t, s.Close())
	require.NoError(t, s.Close()) // Second close should not panic
}

func TestStoreRejectsWritesAfterClose(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	s, err := Open(dir, 0)
	require.NoError(t, err)
	require.NoError(t, s.Close())

	err = s.WriteSnapshot("rpc", []byte(`{}`))
	assert.Error(t, err)
}

func TestMakeKeyAndParseTimestamp(t *testing.T) {
	t.Parallel()

	now := time.Now()
	key := makeKey("rpc", now)

	parsed := parseTimestamp(key)
	// Should be bucketed to the nearest timeBucketSeconds
	expectedBucket := now.Unix() / timeBucketSeconds * timeBucketSeconds
	assert.Equal(t, expectedBucket, parsed.Unix())
}

func TestCategoryUpperBound(t *testing.T) {
	t.Parallel()

	upper := categoryUpperBound("rpc")
	// The upper bound should be "rpc" followed by ';' (one byte above ':')
	assert.Equal(t, "rpc;", string(upper))
}

func TestStoreEnforceDiskLimits(t *testing.T) {
	t.Parallel()

	s := openEvictionTestStore(t, nil)
	s.maxDiskUsage = 128 * 1024
	rng := rand.New(rand.NewSource(42))
	latest := make(map[string][]byte)
	for _, category := range []string{"a", "z"} {
		for bucket := uint64(1); bucket <= 4; bucket++ {
			data := make([]byte, 256*1024)
			_, err := rng.Read(data)
			require.NoError(t, err)
			writeEvictionEntry(t, s, category, bucket, data)
			latest[category] = data
		}
	}
	// Test-only flush makes the physical trigger deterministic. Incompressible
	// latest values alone exceed the cap, so best-effort cleanup must stop.
	require.NoError(t, s.db.Flush())
	require.Greater(t, s.DiskUsage(), s.maxDiskUsage)
	result, err := s.checkAndEnforceLimits()
	require.NoError(t, err)
	assert.Equal(t, 6, result.deletedCount)
	assert.True(t, result.exhausted)
	for category, data := range latest {
		for bucket := uint64(1); bucket < 4; bucket++ {
			assertEvictionEntry(t, s, evictionTestKey(category, bucket), nil)
		}
		assertEvictionEntry(t, s, evictionTestKey(category, 4), data)
	}
	for range 3 {
		require.Greater(t, s.DiskUsage(), s.maxDiskUsage)
		result, err = s.checkAndEnforceLimits()
		require.NoError(t, err)
		assert.Zero(t, result.deletedCount)
		assert.Zero(t, result.deletedBytes)
		assert.True(t, result.exhausted)
		for category, data := range latest {
			assertEvictionEntry(t, s, evictionTestKey(category, 4), data)
		}
	}
}

// These private stores have no background enforcer, so tests own serialized
// enforcement without changing production options or lifecycle behavior.
func openEvictionTestStore(t *testing.T, opts *pebble.Options) *Store {
	t.Helper()
	if opts == nil {
		opts = &pebble.Options{}
	}
	cache := pebble.NewCache(blockCacheSize)
	opts.Cache = cache
	dir := t.TempDir()
	db, err := pebble.Open(dir, opts)
	if err != nil {
		cache.Unref()
		t.Fatal(err)
	}
	s := &Store{db: db, blockCache: cache, dir: dir, maxDiskUsage: 1, enforceDone: make(chan struct{})}
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	return s
}

func evictionTestKey(category string, bucket uint64) []byte {
	key := append([]byte(category+":"), make([]byte, 8)...)
	binary.BigEndian.PutUint64(key[len(key)-8:], bucket)
	return key
}

func writeEvictionEntry(t *testing.T, s *Store, category string, bucket uint64, data []byte) []byte {
	t.Helper()
	key := evictionTestKey(category, bucket)
	require.NoError(t, s.db.Set(key, data, pebble.NoSync))
	return key
}

func assertEvictionEntry(t *testing.T, s *Store, key, want []byte) {
	t.Helper()
	value, closer, err := s.db.Get(key)
	if want == nil {
		if closer != nil {
			require.NoError(t, closer.Close())
		}
		require.ErrorIs(t, err, pebble.ErrNotFound, "key %x", key)
		return
	}
	require.NoError(t, err, "key %x", key)
	assert.Equal(t, want, value, "key %x", key)
	require.NoError(t, closer.Close())
}

func TestStoreHistoricalEvictionBudgets(t *testing.T) {
	t.Parallel()
	// Each key has one category byte, a colon, and eight bucket bytes.
	const entrySize = int64(11)
	tests := []struct {
		name    string
		budget  int64
		deleted int
	}{
		{name: "negative", budget: -1},
		{name: "zero", budget: 0},
		{name: "partial entry", budget: 1, deleted: 1},
		{name: "exact", budget: entrySize, deleted: 1},
		{name: "partial second", budget: entrySize + 1, deleted: 2},
		{name: "timestamp tie", budget: 3 * entrySize, deleted: 3},
		{name: "all exact", budget: 4 * entrySize, deleted: 4},
		{name: "oversized", budget: 1000, deleted: 4},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			s := openEvictionTestStore(t, nil)
			value := []byte("v")
			// Oldest history is lexicographically last; equal buckets use key order.
			ordered := [][]byte{
				writeEvictionEntry(t, s, "z", 10, value),
				writeEvictionEntry(t, s, "a", 20, value),
				writeEvictionEntry(t, s, "a", 30, value),
				writeEvictionEntry(t, s, "z", 30, value),
			}
			protected := [][]byte{
				writeEvictionEntry(t, s, "a", 40, value),
				writeEvictionEntry(t, s, "z", 40, value),
				writeEvictionEntry(t, s, "b", 1, value), // Old sole snapshot.
			}
			candidates, protectedBytes, err := s.collectEvictionCandidates()
			require.NoError(t, err)
			require.Len(t, candidates, len(ordered))
			for i, entry := range candidates {
				assert.Equal(t, ordered[i], entry.key)
				assert.Equal(t, entrySize, entry.size)
			}
			assert.Equal(t, 3*entrySize, protectedBytes)
			walBefore := s.db.Metrics().WAL.BytesIn
			result, err := s.deleteHistorical(candidates, protectedBytes, tt.budget)
			require.NoError(t, err)
			assert.Equal(t, evictionResult{
				deletedCount: tt.deleted, deletedBytes: int64(tt.deleted) * entrySize,
				protectedLatestBytes: 3 * entrySize, exhausted: tt.deleted == len(ordered),
			}, result)
			if tt.deleted == 0 {
				assert.Equal(t, walBefore, s.db.Metrics().WAL.BytesIn, "no empty batch commit")
			}
			for i, key := range ordered {
				want := value
				if i < tt.deleted {
					want = nil
				}
				assertEvictionEntry(t, s, key, want)
			}
			for _, key := range protected {
				assertEvictionEntry(t, s, key, value)
			}
		})
	}
}

func TestStoreHistoricalEvictionRepeated(t *testing.T) {
	t.Parallel()
	s := openEvictionTestStore(t, nil)
	for _, seeded := range []bool{false, true} {
		if seeded {
			writeEvictionEntry(t, s, "rpc", 10, []byte("original"))
		}
		candidates, protectedBytes, err := s.collectEvictionCandidates()
		require.NoError(t, err)
		require.Empty(t, candidates)
		walBefore := s.db.Metrics().WAL.BytesIn
		result, err := s.deleteHistorical(candidates, protectedBytes, 1000)
		require.NoError(t, err)
		assert.Zero(t, result.deletedCount)
		assert.True(t, result.exhausted)
		assert.Equal(t, walBefore, s.db.Metrics().WAL.BytesIn)
	}
	data, err := s.ReadLatest("rpc")
	require.NoError(t, err)
	writeEvictionEntry(t, s, "rpc", 20, []byte("new latest"))
	result, err := s.checkAndEnforceLimits()
	require.NoError(t, err)
	assert.Equal(t, 1, result.deletedCount)
	assertEvictionEntry(t, s, evictionTestKey("rpc", 10), nil)
	assertEvictionEntry(t, s, evictionTestKey("rpc", 20), []byte("new latest"))
	assert.Equal(t, []byte("original"), data, "ReadLatest owns its payload after cleanup")
}

func TestStoreCollectEvictionCategories(t *testing.T) {
	t.Parallel()
	s := openEvictionTestStore(t, nil)
	value := []byte("payload")
	categories := []string{"", ":", "rpc", "rpc:\x80", "a:b:c"}
	var protectedBytes int64
	for _, category := range categories {
		writeEvictionEntry(t, s, category, 58, value) // ':' in timestamp, not delimiter.
		key := writeEvictionEntry(t, s, category, uint64(0xff)<<56, value)
		protectedBytes += int64(len(key) + len(value))
	}
	// rpc's keys straddle rpc:\x80's keys, so a contiguous-category scan is unsafe.
	require.Negative(t, bytes.Compare(evictionTestKey("rpc", 58), evictionTestKey("rpc:\x80", 58)))
	require.Positive(t, bytes.Compare(evictionTestKey("rpc", uint64(0xff)<<56), evictionTestKey("rpc:\x80", 58)))
	candidates, gotProtectedBytes, err := s.collectEvictionCandidates()
	require.NoError(t, err)
	require.Len(t, candidates, len(categories))
	assert.Equal(t, protectedBytes, gotProtectedBytes)
	for _, entry := range candidates {
		assert.Equal(t, uint64(58), entry.bucket)
	}
	result, err := s.deleteHistorical(candidates, gotProtectedBytes, 1<<30)
	require.NoError(t, err)
	assert.Equal(t, len(categories), result.deletedCount)
	for _, category := range categories {
		assertEvictionEntry(t, s, evictionTestKey(category, 58), nil)
		assertEvictionEntry(t, s, evictionTestKey(category, uint64(0xff)<<56), value)
	}
}

func TestStoreHistoricalEvictionConcurrentChanges(t *testing.T) {
	t.Parallel()
	s := openEvictionTestStore(t, nil)
	historical := writeEvictionEntry(t, s, "z", 10, []byte("old"))
	protected := writeEvictionEntry(t, s, "z", 20, []byte("latest"))
	candidates, protectedBytes, err := s.collectEvictionCandidates()
	require.NoError(t, err)
	require.Len(t, candidates, 1)
	// Deterministically schedule writes between collection and deletion.
	newCategory := writeEvictionEntry(t, s, "a", 1, []byte("new category"))
	newLatest := writeEvictionEntry(t, s, "z", 30, []byte("new latest"))
	writeEvictionEntry(t, s, "z", 20, []byte("protected overwrite"))
	writeEvictionEntry(t, s, "z", 10, []byte("historical overwrite"))
	result, err := s.deleteHistorical(candidates, protectedBytes, 1<<30)
	require.NoError(t, err)
	assert.Equal(t, 1, result.deletedCount)
	assert.Equal(t, int64(len(historical)+len("old")), result.deletedBytes)
	// The contract protects the numeric latest, not post-collection writes to history.
	assertEvictionEntry(t, s, historical, nil)
	assertEvictionEntry(t, s, protected, []byte("protected overwrite"))
	assertEvictionEntry(t, s, newCategory, []byte("new category"))
	assertEvictionEntry(t, s, newLatest, []byte("new latest"))
}

func TestStoreHistoricalEvictionMalformedKey(t *testing.T) {
	t.Parallel()
	for _, key := range [][]byte{[]byte("z"), []byte("z!12345678")} {
		t.Run(hex.EncodeToString(key), func(t *testing.T) {
			t.Parallel()
			s := openEvictionTestStore(t, nil)
			old := writeEvictionEntry(t, s, "a", 1, []byte("old"))
			latest := writeEvictionEntry(t, s, "a", 2, []byte("latest"))
			require.NoError(t, s.db.Set(key, []byte("malformed"), pebble.NoSync))
			result, err := s.checkAndEnforceLimits()
			require.ErrorContains(t, err, "failed to collect admin metrics eviction candidates")
			require.ErrorContains(t, err, "malformed admin metrics key")
			assert.Equal(t, evictionResult{}, result)
			assertEvictionEntry(t, s, old, []byte("old"))
			assertEvictionEntry(t, s, latest, []byte("latest"))
			assertEvictionEntry(t, s, key, []byte("malformed"))
		})
	}
}

func TestStoreHistoricalEvictionReadFault(t *testing.T) {
	t.Parallel()
	var inject atomic.Bool
	var faults atomic.Int64
	fs := errorfs.Wrap(vfs.NewMem(), errorfs.InjectorFunc(func(op errorfs.Op, path string) error {
		if inject.Load() && strings.HasSuffix(path, ".sst") && (op == errorfs.OpFileRead || op == errorfs.OpFileReadAt) {
			faults.Add(1)
			return errorfs.ErrInjected
		}
		return nil
	}))
	s := openEvictionTestStore(t, &pebble.Options{FS: fs, DisableAutomaticCompactions: true})
	seeded := make(map[string][]byte)
	for _, category := range []string{"a", "z"} {
		for bucket := uint64(1); bucket <= 4; bucket++ {
			value := bytes.Repeat([]byte(category), 4096)
			key := writeEvictionEntry(t, s, category, bucket, value)
			seeded[string(key)] = value
		}
	}
	require.NoError(t, s.db.Flush())
	require.NoError(t, s.db.Close())
	s.blockCache.Unref()
	// A fresh cache and reopened DB ensure collection must read the SST, not
	// cached blocks or a memtable. Fault injection starts only after reopen.
	s.blockCache = pebble.NewCache(blockCacheSize)
	var err error
	s.db, err = pebble.Open(s.dir, &pebble.Options{FS: fs, Cache: s.blockCache, DisableAutomaticCompactions: true})
	require.NoError(t, err)
	// Memtable history sorts before the SST: any candidates encountered before
	// the read failure must be discarded rather than partially evicted.
	for bucket := uint64(1); bucket <= 3; bucket++ {
		key := writeEvictionEntry(t, s, "0", bucket, []byte("memtable"))
		seeded[string(key)] = []byte("memtable")
	}
	inject.Store(true)
	result, err := s.checkAndEnforceLimits()
	inject.Store(false)
	require.Positive(t, faults.Load(), "must actually exercise an uncached SST read")
	require.ErrorIs(t, err, errorfs.ErrInjected)
	require.ErrorContains(t, err, "failed to collect admin metrics eviction candidates")
	assert.Equal(t, evictionResult{}, result)
	// Background table statistics can retain a failed table-open result. Reopen
	// unfaulted before verifying persisted keys rather than racing that cache.
	require.NoError(t, s.db.Close())
	s.db, err = pebble.Open(s.dir, &pebble.Options{FS: fs, Cache: s.blockCache, DisableAutomaticCompactions: true})
	require.NoError(t, err)
	for key, value := range seeded {
		assertEvictionEntry(t, s, []byte(key), value)
	}
}

func TestStoreHistoricalEvictionCommitFailure(t *testing.T) {
	t.Parallel()
	s := openEvictionTestStore(t, nil)
	old := writeEvictionEntry(t, s, "rpc", 1, []byte("old"))
	latest := writeEvictionEntry(t, s, "rpc", 2, []byte("latest"))
	require.NoError(t, s.db.Close())
	var err error
	s.db, err = pebble.Open(s.dir, &pebble.Options{Cache: s.blockCache, ReadOnly: true})
	require.NoError(t, err)
	candidates, protectedBytes, err := s.collectEvictionCandidates()
	require.NoError(t, err)
	require.Len(t, candidates, 1)
	result, err := s.deleteHistorical(candidates, protectedBytes, 1000)
	require.ErrorIs(t, err, pebble.ErrReadOnly)
	require.ErrorContains(t, err, "failed to commit admin metrics eviction")
	assert.Equal(t, evictionResult{}, result, "failed commit must not report deletion statistics")
	assertEvictionEntry(t, s, old, []byte("old"))
	assertEvictionEntry(t, s, latest, []byte("latest"))
}

func TestStoreHistoricalEvictionConcurrentReadersAndWriters(t *testing.T) {
	t.Parallel()
	s := openEvictionTestStore(t, nil)
	categories := []string{"rpc", "pools", "process"}
	for _, category := range categories {
		writeEvictionEntry(t, s, category, 1, []byte("seed"))
	}
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	// Cancellation stops all workers; joining precedes the store's cleanup/Close,
	// including on assertion failure in the enforcement loop.
	defer func() { cancel(); wg.Wait() }()
	errs := make(chan error, 2)
	ready := make(chan struct{}, 2)
	var writes, reads atomic.Int64
	wg.Add(2)
	go func() {
		defer wg.Done()
		for bucket := uint64(2); ctx.Err() == nil; bucket++ {
			for _, category := range categories {
				if err := s.db.Set(evictionTestKey(category, bucket), []byte("snapshot"), pebble.NoSync); err != nil {
					errs <- err
					return
				}
			}
			if writes.Add(1) == 1 {
				ready <- struct{}{}
			}
		}
	}()
	go func() {
		defer wg.Done()
		for ctx.Err() == nil {
			for _, category := range categories {
				data, err := s.ReadLatest(category)
				if err != nil || len(data) == 0 {
					errs <- fmt.Errorf("category %s missing after seed: data=%q error=%v", category, data, err)
					return
				}
			}
			if reads.Add(1) == 1 {
				ready <- struct{}{}
			}
		}
	}()
	for range 2 {
		select {
		case <-ready:
		case err := <-errs:
			t.Fatal(err)
		case <-time.After(10 * time.Second):
			t.Fatal("timed out waiting for reader/writer readiness")
		}
	}
	for range 50 {
		_, err := s.checkAndEnforceLimits()
		require.NoError(t, err)
	}
	cancel()
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	assert.Positive(t, writes.Load())
	assert.Positive(t, reads.Load())
	for _, category := range categories {
		data, err := s.ReadLatest(category)
		require.NoError(t, err)
		assert.NotEmpty(t, data)
	}
}
