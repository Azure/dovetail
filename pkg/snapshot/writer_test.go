// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package snapshot

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/Azure/dovetail/proto/etcd/leasepb"
	"github.com/Azure/dovetail/proto/etcd/mvccpb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.etcd.io/bbolt"
)

func TestWriterCreateAndClose(t *testing.T) {
	tmpDir := t.TempDir()
	path := filepath.Join(tmpDir, "test.db")

	writer, err := NewWriter(path)
	require.NoError(t, err)

	err = writer.Commit()
	require.NoError(t, err)

	err = writer.Close()
	require.NoError(t, err)

	// Verify file exists
	_, err = os.Stat(path)
	require.NoError(t, err)
}

func TestWriterWriteKey(t *testing.T) {
	tmpDir := t.TempDir()
	path := filepath.Join(tmpDir, "test.db")

	writer, err := NewWriter(path)
	require.NoError(t, err)
	defer writer.Close()

	// Write a key
	kv := &mvccpb.KeyValue{
		Key:            []byte("/test/key"),
		Value:          []byte("test-value"),
		CreateRevision: 1,
		ModRevision:    1,
		Version:        1,
	}

	err = writer.WriteKey(1, kv, false)
	require.NoError(t, err)

	err = writer.Commit()
	require.NoError(t, err)

	// Read back using reader
	err = writer.Close()
	require.NoError(t, err)

	reader, err := NewReader(path)
	require.NoError(t, err)
	defer reader.Close()

	count, err := reader.GetKeyCount()
	require.NoError(t, err)
	assert.Equal(t, int64(1), count)
}

func TestWriterWriteKeyWithSubRev(t *testing.T) {
	tmpDir := t.TempDir()
	path := filepath.Join(tmpDir, "test.db")

	writer, err := NewWriter(path)
	require.NoError(t, err)
	defer writer.Close()

	// Write multiple keys at same revision with explicit sub-revisions
	for subRev := int64(0); subRev < 5; subRev++ {
		kv := &mvccpb.KeyValue{
			Key:            []byte("/test/key" + string(rune('0'+subRev))),
			Value:          []byte("value"),
			CreateRevision: 10,
			ModRevision:    10,
			Version:        1,
		}
		err = writer.WriteKeyWithSubRev(10, subRev, kv, false)
		require.NoError(t, err)
	}

	err = writer.Commit()
	require.NoError(t, err)

	err = writer.Close()
	require.NoError(t, err)

	reader, err := NewReader(path)
	require.NoError(t, err)
	defer reader.Close()

	count, err := reader.GetKeyCount()
	require.NoError(t, err)
	assert.Equal(t, int64(5), count)
}

func TestWriterWriteTombstone(t *testing.T) {
	tmpDir := t.TempDir()
	path := filepath.Join(tmpDir, "test.db")

	writer, err := NewWriter(path)
	require.NoError(t, err)
	defer writer.Close()

	// Write a tombstone
	kv := &mvccpb.KeyValue{
		Key:            []byte("/deleted/key"),
		CreateRevision: 1,
		ModRevision:    2,
		Version:        2,
	}

	err = writer.WriteKey(2, kv, true)
	require.NoError(t, err)

	err = writer.Commit()
	require.NoError(t, err)
	err = writer.Close()
	require.NoError(t, err)

	// Verify tombstone is readable
	reader, err := NewReader(path)
	require.NoError(t, err)
	defer reader.Close()

	var foundTombstone bool
	err = reader.ForEachKey(func(entry *KeyValueEntry) error {
		if entry.IsTombstone {
			foundTombstone = true
		}
		return nil
	})
	require.NoError(t, err)
	assert.True(t, foundTombstone)
}

func TestWriterWriteLease(t *testing.T) {
	tmpDir := t.TempDir()
	path := filepath.Join(tmpDir, "test.db")

	writer, err := NewWriter(path)
	require.NoError(t, err)
	defer writer.Close()

	// Write a lease
	lease := &leasepb.Lease{
		ID:  12345,
		TTL: 3600,
	}

	err = writer.WriteLease(lease)
	require.NoError(t, err)

	err = writer.Commit()
	require.NoError(t, err)
	err = writer.Close()
	require.NoError(t, err)

	// Verify lease is readable
	reader, err := NewReader(path)
	require.NoError(t, err)
	defer reader.Close()

	count, err := reader.GetLeaseCount()
	require.NoError(t, err)
	assert.Equal(t, int64(1), count)

	var foundLease *leasepb.Lease
	err = reader.ForEachLease(func(l *leasepb.Lease) error {
		foundLease = l
		return nil
	})
	require.NoError(t, err)
	require.NotNil(t, foundLease)
	assert.Equal(t, int64(12345), foundLease.ID)
	assert.Equal(t, int64(3600), foundLease.TTL)
}

func TestWriterWriteMetadata(t *testing.T) {
	tmpDir := t.TempDir()
	path := filepath.Join(tmpDir, "test.db")

	writer, err := NewWriter(path)
	require.NoError(t, err)
	defer writer.Close()

	meta := &SnapshotMetadata{
		ConsistentIndex:     100,
		ScheduledCompactRev: 50,
		FinishedCompactRev:  50,
		Term:                5,
	}

	err = writer.WriteMetadata(meta)
	require.NoError(t, err)

	err = writer.Commit()
	require.NoError(t, err)
	err = writer.Close()
	require.NoError(t, err)

	// Verify metadata is readable
	reader, err := NewReader(path)
	require.NoError(t, err)
	defer reader.Close()

	readMeta, err := reader.GetMetadata()
	require.NoError(t, err)

	assert.Equal(t, uint64(100), readMeta.ConsistentIndex)
	assert.Equal(t, int64(50), readMeta.ScheduledCompactRev)
	assert.Equal(t, int64(50), readMeta.FinishedCompactRev)
	assert.Equal(t, uint64(5), readMeta.Term)
}

func TestWriterBackendMeta(t *testing.T) {
	tmpDir := t.TempDir()
	path := filepath.Join(tmpDir, "test.db")

	writer, err := NewWriter(path)
	require.NoError(t, err)
	defer writer.Close()

	// Write backend metadata (creates required buckets)
	err = writer.WriteBackendMeta()
	require.NoError(t, err)

	err = writer.Commit()
	require.NoError(t, err)
	err = writer.Close()
	require.NoError(t, err)

	// Verify file exists and has expected buckets
	_, err = os.Stat(path)
	require.NoError(t, err)

	// Open the bbolt file directly to verify bucket structure
	db, err := bbolt.Open(path, 0600, &bbolt.Options{ReadOnly: true})
	require.NoError(t, err)
	defer db.Close()

	expectedBuckets := []string{"key", "meta", "lease", "members", "members_removed", "cluster", "authUsers", "authRoles", "alarm"}
	err = db.View(func(tx *bbolt.Tx) error {
		for _, name := range expectedBuckets {
			bkt := tx.Bucket([]byte(name))
			assert.NotNilf(t, bkt, "expected bucket %q to exist", name)
		}
		return nil
	})
	require.NoError(t, err)
}

func TestWriterRollbackOnCloseWithoutCommit(t *testing.T) {
	tmpDir := t.TempDir()
	path := filepath.Join(tmpDir, "test.db")

	writer, err := NewWriter(path)
	require.NoError(t, err)

	// Write a key but don't commit
	kv := &mvccpb.KeyValue{
		Key:   []byte("/test/key"),
		Value: []byte("value"),
	}
	err = writer.WriteKey(1, kv, false)
	require.NoError(t, err)

	// Close without commit - should rollback
	err = writer.Close()
	require.NoError(t, err)

	// Open and verify the key was not written
	reader, err := NewReader(path)
	require.NoError(t, err)
	defer reader.Close()

	count, err := reader.GetKeyCount()
	require.NoError(t, err)
	assert.Equal(t, int64(0), count)
}
