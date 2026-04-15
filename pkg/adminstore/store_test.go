// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package adminstore

import (
	"fmt"
	"testing"
	"time"

	"github.com/cockroachdb/pebble"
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

	dir := t.TempDir()
	// Open with a very small disk limit
	s, err := Open(dir, 1024*1024) // 1 MB
	require.NoError(t, err)
	defer s.Close()

	// Write enough data to exceed the limit
	largeData := make([]byte, 64*1024) // 64 KB per entry
	for i := 0; i < 50; i++ {
		ts := time.Now().Add(time.Duration(i*timeBucketSeconds) * time.Second)
		key := makeKey("test", ts)
		require.NoError(t, s.db.Set(key, largeData, pebble.NoSync))
	}

	// Force a check
	s.checkAndEnforceLimits()

	// After enforcement, disk usage should be reduced
	metrics := s.db.Metrics()
	diskUsage := int64(metrics.DiskSpaceUsage())
	// We can't assert exact size due to compaction, but it should be bounded
	assert.LessOrEqual(t, diskUsage, s.maxDiskUsage*2, "disk usage should be approximately bounded")
}
