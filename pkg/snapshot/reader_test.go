// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package snapshot

import (
	"path/filepath"
	"testing"

	"github.com/Azure/dovetail/proto/etcd/leasepb"
	"github.com/Azure/dovetail/proto/etcd/mvccpb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func createTestSnapshot(t *testing.T, numKeys, numLeases int) string {
	tmpDir := t.TempDir()
	path := filepath.Join(tmpDir, "test.db")

	writer, err := NewWriter(path)
	require.NoError(t, err)

	// Write keys
	for i := 0; i < numKeys; i++ {
		kv := &mvccpb.KeyValue{
			Key:            []byte("/test/key" + string(rune('a'+i%26))),
			Value:          []byte("value"),
			CreateRevision: int64(i + 1),
			ModRevision:    int64(i + 1),
			Version:        1,
		}
		isTombstone := i%3 == 0 // every 3rd key is a tombstone
		err = writer.WriteKey(int64(i+1), kv, isTombstone)
		require.NoError(t, err)
	}

	// Write leases
	for i := 0; i < numLeases; i++ {
		lease := &leasepb.Lease{
			ID:  int64(i + 1000),
			TTL: int64((i + 1) * 60),
		}
		err = writer.WriteLease(lease)
		require.NoError(t, err)
	}

	// Write metadata
	meta := &SnapshotMetadata{
		ConsistentIndex:     uint64(numKeys),
		ScheduledCompactRev: 0,
		FinishedCompactRev:  0,
		Term:                1,
	}
	err = writer.WriteMetadata(meta)
	require.NoError(t, err)

	err = writer.Commit()
	require.NoError(t, err)

	err = writer.Close()
	require.NoError(t, err)

	return path
}

func TestReaderOpenClose(t *testing.T) {
	path := createTestSnapshot(t, 10, 0)

	reader, err := NewReader(path)
	require.NoError(t, err)

	err = reader.Close()
	require.NoError(t, err)
}

func TestReaderOpenNonExistent(t *testing.T) {
	_, err := NewReader("/nonexistent/path/test.db")
	assert.Error(t, err)
}

func TestReaderGetKeyCount(t *testing.T) {
	path := createTestSnapshot(t, 100, 0)

	reader, err := NewReader(path)
	require.NoError(t, err)
	defer reader.Close()

	count, err := reader.GetKeyCount()
	require.NoError(t, err)
	assert.Equal(t, int64(100), count)
}

func TestReaderGetLeaseCount(t *testing.T) {
	path := createTestSnapshot(t, 0, 10)

	reader, err := NewReader(path)
	require.NoError(t, err)
	defer reader.Close()

	count, err := reader.GetLeaseCount()
	require.NoError(t, err)
	assert.Equal(t, int64(10), count)
}

func TestReaderForEachKey(t *testing.T) {
	path := createTestSnapshot(t, 50, 0)

	reader, err := NewReader(path)
	require.NoError(t, err)
	defer reader.Close()

	var count int
	var tombstoneCount int
	var lastRev int64

	err = reader.ForEachKey(func(entry *KeyValueEntry) error {
		count++
		if entry.IsTombstone {
			tombstoneCount++
		}

		// Verify entries are in revision order
		assert.GreaterOrEqual(t, entry.MainRev, lastRev)
		lastRev = entry.MainRev

		return nil
	})
	require.NoError(t, err)
	assert.Equal(t, 50, count)
	// Every 3rd key is a tombstone (indices 0, 3, 6, ..., 48 = 17 tombstones)
	assert.Equal(t, 17, tombstoneCount)
}

func TestReaderForEachLease(t *testing.T) {
	path := createTestSnapshot(t, 0, 20)

	reader, err := NewReader(path)
	require.NoError(t, err)
	defer reader.Close()

	var count int
	var lastID int64

	err = reader.ForEachLease(func(lease *leasepb.Lease) error {
		count++
		// Verify leases are in ID order (due to big-endian encoding)
		assert.Greater(t, lease.ID, lastID)
		lastID = lease.ID
		return nil
	})
	require.NoError(t, err)
	assert.Equal(t, 20, count)
}

func TestReaderGetMinMaxRevision(t *testing.T) {
	path := createTestSnapshot(t, 100, 0)

	reader, err := NewReader(path)
	require.NoError(t, err)
	defer reader.Close()

	minRev, err := reader.GetMinRevision()
	require.NoError(t, err)
	assert.Equal(t, int64(1), minRev)

	maxRev, err := reader.GetMaxRevision()
	require.NoError(t, err)
	assert.Equal(t, int64(100), maxRev)
}

func TestReaderGetMetadata(t *testing.T) {
	tmpDir := t.TempDir()
	path := filepath.Join(tmpDir, "test.db")

	// Create a snapshot with specific metadata
	writer, err := NewWriter(path)
	require.NoError(t, err)

	meta := &SnapshotMetadata{
		ConsistentIndex:     12345,
		ScheduledCompactRev: 100,
		FinishedCompactRev:  100,
		Term:                7,
	}
	err = writer.WriteMetadata(meta)
	require.NoError(t, err)

	err = writer.Commit()
	require.NoError(t, err)
	err = writer.Close()
	require.NoError(t, err)

	// Read and verify metadata
	reader, err := NewReader(path)
	require.NoError(t, err)
	defer reader.Close()

	readMeta, err := reader.GetMetadata()
	require.NoError(t, err)

	assert.Equal(t, uint64(12345), readMeta.ConsistentIndex)
	assert.Equal(t, int64(100), readMeta.ScheduledCompactRev)
	assert.Equal(t, int64(100), readMeta.FinishedCompactRev)
	assert.Equal(t, uint64(7), readMeta.Term)
}

func TestReaderEmptySnapshot(t *testing.T) {
	tmpDir := t.TempDir()
	path := filepath.Join(tmpDir, "test.db")

	// Create an empty snapshot
	writer, err := NewWriter(path)
	require.NoError(t, err)
	err = writer.Commit()
	require.NoError(t, err)
	err = writer.Close()
	require.NoError(t, err)

	// Read empty snapshot
	reader, err := NewReader(path)
	require.NoError(t, err)
	defer reader.Close()

	keyCount, err := reader.GetKeyCount()
	require.NoError(t, err)
	assert.Equal(t, int64(0), keyCount)

	leaseCount, err := reader.GetLeaseCount()
	require.NoError(t, err)
	assert.Equal(t, int64(0), leaseCount)

	minRev, err := reader.GetMinRevision()
	require.NoError(t, err)
	assert.Equal(t, int64(0), minRev)

	maxRev, err := reader.GetMaxRevision()
	require.NoError(t, err)
	assert.Equal(t, int64(0), maxRev)
}

func TestRoundTripKeyValues(t *testing.T) {
	tmpDir := t.TempDir()
	path := filepath.Join(tmpDir, "test.db")

	// Create test data
	testKeys := []struct {
		key            string
		value          string
		revision       int64
		createRevision int64
		modRevision    int64
		version        int64
		lease          int64
		isTombstone    bool
	}{
		{"/app/config", "value1", 1, 1, 1, 1, 0, false},
		{"/app/data", "value2", 2, 2, 2, 1, 12345, false},
		{"/app/deleted", "", 3, 1, 3, 2, 0, true},
		{"/app/updated", "newvalue", 4, 1, 4, 3, 0, false},
	}

	// Write snapshot
	writer, err := NewWriter(path)
	require.NoError(t, err)

	for _, tk := range testKeys {
		kv := &mvccpb.KeyValue{
			Key:            []byte(tk.key),
			Value:          []byte(tk.value),
			CreateRevision: tk.createRevision,
			ModRevision:    tk.modRevision,
			Version:        tk.version,
			Lease:          tk.lease,
		}
		err = writer.WriteKey(tk.revision, kv, tk.isTombstone)
		require.NoError(t, err)
	}

	err = writer.Commit()
	require.NoError(t, err)
	err = writer.Close()
	require.NoError(t, err)

	// Read and verify
	reader, err := NewReader(path)
	require.NoError(t, err)
	defer reader.Close()

	idx := 0
	err = reader.ForEachKey(func(entry *KeyValueEntry) error {
		tk := testKeys[idx]
		assert.Equal(t, tk.key, string(entry.KV.Key))
		assert.Equal(t, tk.value, string(entry.KV.Value))
		assert.Equal(t, tk.revision, entry.MainRev)
		assert.Equal(t, tk.createRevision, entry.KV.CreateRevision)
		assert.Equal(t, tk.modRevision, entry.KV.ModRevision)
		assert.Equal(t, tk.version, entry.KV.Version)
		assert.Equal(t, tk.lease, entry.KV.Lease)
		assert.Equal(t, tk.isTombstone, entry.IsTombstone)
		idx++
		return nil
	})
	require.NoError(t, err)
	assert.Equal(t, len(testKeys), idx)
}

func TestRoundTripLeases(t *testing.T) {
	tmpDir := t.TempDir()
	path := filepath.Join(tmpDir, "test.db")

	// Create test leases
	testLeases := []struct {
		id  int64
		ttl int64
	}{
		{1000, 60},
		{2000, 120},
		{3000, 3600},
	}

	// Write snapshot
	writer, err := NewWriter(path)
	require.NoError(t, err)

	for _, tl := range testLeases {
		lease := &leasepb.Lease{
			ID:  tl.id,
			TTL: tl.ttl,
		}
		err = writer.WriteLease(lease)
		require.NoError(t, err)
	}

	err = writer.Commit()
	require.NoError(t, err)
	err = writer.Close()
	require.NoError(t, err)

	// Read and verify
	reader, err := NewReader(path)
	require.NoError(t, err)
	defer reader.Close()

	readLeases := make([]*leasepb.Lease, 0)
	err = reader.ForEachLease(func(lease *leasepb.Lease) error {
		readLeases = append(readLeases, lease)
		return nil
	})
	require.NoError(t, err)

	require.Len(t, readLeases, len(testLeases))
	for i, tl := range testLeases {
		assert.Equal(t, tl.id, readLeases[i].ID)
		assert.Equal(t, tl.ttl, readLeases[i].TTL)
	}
}
