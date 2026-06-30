// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package snapshot

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Azure/dovetail/proto/etcd/mvccpb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"
)

// mockSnapshotSource implements SnapshotSource for testing export functionality.
// Only the methods used by Export() are implemented; all others panic to surface
// unexpected calls during testing.
type mockSnapshotSource struct {
	events       []*backend.Event
	leases       []*backend.LeaseEntry
	compactedRev int64
	minRev       int64
	maxRev       int64
}

func (m *mockSnapshotSource) GetMinRevision(_ context.Context) (int64, error) {
	return m.minRev, nil
}

func (m *mockSnapshotSource) GetMaxRevision(_ context.Context) (int64, error) {
	return m.maxRev, nil
}

func (m *mockSnapshotSource) GetCompactedRevision(_ context.Context) (int64, error) {
	return m.compactedRev, nil
}

func (m *mockSnapshotSource) ForEachEventInRevisionRange(_ context.Context, _, _ int64, _ int, fn func(*backend.Event) bool) error {
	for _, e := range m.events {
		if !fn(e) {
			break
		}
	}
	return nil
}

func (m *mockSnapshotSource) ListAllLeases(_ context.Context) ([]*backend.LeaseEntry, error) {
	return m.leases, nil
}

// All other Snapshot interface methods — not used by Export(), stub with panic to catch misuse.
func (m *mockSnapshotSource) GetLatestEvent(context.Context, []byte) (*backend.Event, error) {
	panic("unused")
}
func (m *mockSnapshotSource) BatchGetLatestEvents(context.Context, [][]byte) (map[string]*backend.Event, error) {
	panic("unused")
}
func (m *mockSnapshotSource) GetEventAtRevision(context.Context, []byte, int64) (*backend.Event, error) {
	panic("unused")
}
func (m *mockSnapshotSource) ForEachEventInRevisionRangeFiltered(context.Context, int64, int64, int, []byte, []byte, func(*backend.Event) bool) error {
	panic("unused")
}
func (m *mockSnapshotSource) GetLatestEventID(context.Context, []byte) (int64, bool, error) {
	panic("unused")
}
func (m *mockSnapshotSource) RangeLatestEventIDs(context.Context, []byte, []byte, int) ([]backend.LatestEntry, error) {
	panic("unused")
}
func (m *mockSnapshotSource) RangeLatestEventIDsIter(context.Context, []byte, []byte) (backend.LatestEntryIterator, error) {
	panic("unused")
}
func (m *mockSnapshotSource) RangeLatestWithOptions(context.Context, *backend.RangeQueryOptions) ([]backend.LatestEntry, int64, bool, error) {
	panic("unused")
}
func (m *mockSnapshotSource) RangeAtRevisionWithOptions(context.Context, int64, *backend.RangeQueryOptions) ([]backend.LatestEntry, int64, bool, error) {
	panic("unused")
}
func (m *mockSnapshotSource) BatchGetLatestEventIDs(context.Context, [][]byte) (map[string]int64, error) {
	panic("unused")
}
func (m *mockSnapshotSource) BatchGetEventsByIDs(context.Context, []int64) (map[int64]*backend.Event, error) {
	panic("unused")
}
func (m *mockSnapshotSource) BatchGetLatestMetadata(context.Context, [][]byte) (map[string]*backend.EventMetadata, error) {
	panic("unused")
}
func (m *mockSnapshotSource) GetEventByID(context.Context, int64) (*backend.Event, error) {
	panic("unused")
}
func (m *mockSnapshotSource) GetExpiredLeases(context.Context, int) ([]*backend.LeaseEntry, error) {
	panic("unused")
}
func (m *mockSnapshotSource) GetLeaseNew(context.Context, int64) (*backend.LeaseEntry, error) {
	panic("unused")
}
func (m *mockSnapshotSource) GetKeysForLease(context.Context, int64) ([][]byte, error) {
	panic("unused")
}
func (m *mockSnapshotSource) GetKeysForLeases(context.Context, []int64) (map[int64][][]byte, error) {
	panic("unused")
}
func (m *mockSnapshotSource) ScanWatchIndex(context.Context, backend.WatchPatternType, []byte, int64, int64, int64, int) (backend.WatchIndexIterator, error) {
	panic("unused")
}
func (m *mockSnapshotSource) QueryDeleteCandidates(context.Context, []byte, []byte, bool, int64) ([]backend.DeleteCandidate, bool, error) {
	panic("unused")
}
func (m *mockSnapshotSource) ForEachDeleteCandidate(context.Context, []byte, []byte, bool, int64, func(*backend.DeleteCandidate) bool) (int64, error) {
	panic("unused")
}
func (m *mockSnapshotSource) GetLatestEvents(context.Context, []byte, []byte, int64, int64) ([]*backend.Event, error) {
	panic("unused")
}
func (m *mockSnapshotSource) GetLatestEventsAtRevision(context.Context, []byte, []byte, int64, int64, int64) ([]*backend.Event, error) {
	panic("unused")
}
func (m *mockSnapshotSource) CountLatestEvents(context.Context, []byte, []byte, int64) (int64, error) {
	panic("unused")
}
func (m *mockSnapshotSource) CountLatestEventsAtRevision(context.Context, []byte, []byte, int64, int64) (int64, error) {
	panic("unused")
}
func (m *mockSnapshotSource) Close() error { return nil }

func TestExport_RoundTrip(t *testing.T) {
	t.Parallel()

	source := &mockSnapshotSource{
		minRev:       1,
		maxRev:       3,
		compactedRev: 0,
		events: []*backend.Event{
			{Key: []byte("/key1"), Value: []byte("val1"), Revision: 1, CreateRevision: 1, ModRevision: 1, Version: 1},
			{Key: []byte("/key2"), Value: []byte("val2"), Revision: 2, CreateRevision: 2, ModRevision: 2, Version: 1},
			{Key: []byte("/key1"), Value: []byte("val1-updated"), Revision: 3, CreateRevision: 1, ModRevision: 3, Version: 2},
		},
		leases: []*backend.LeaseEntry{
			{LeaseID: 100, TTLSeconds: 300, ExpiresAt: time.Now().Add(5 * time.Minute)},
		},
	}

	path := filepath.Join(t.TempDir(), "export.db")

	result, err := Export(context.Background(), source, path, ExportOptions{
		MemberID: 42,
		RaftTerm: 5,
	})
	require.NoError(t, err)

	assert.Equal(t, int64(3), result.EventCount)
	assert.Equal(t, int64(1), result.LeaseCount)
	assert.Equal(t, int64(1), result.MinRev)
	assert.Equal(t, int64(3), result.MaxRev)

	// Verify file exists
	_, err = os.Stat(path)
	require.NoError(t, err)

	// Read back and verify
	reader, err := NewReader(path)
	require.NoError(t, err)
	defer reader.Close()

	keyCount, err := reader.GetKeyCount()
	require.NoError(t, err)
	assert.Equal(t, int64(3), keyCount)

	leaseCount, err := reader.GetLeaseCount()
	require.NoError(t, err)
	assert.Equal(t, int64(1), leaseCount)

	meta, err := reader.GetMetadata()
	require.NoError(t, err)
	assert.Equal(t, uint64(3), meta.ConsistentIndex)
	assert.Equal(t, uint64(5), meta.Term)

	// Verify events in order
	var kvs []*mvccpb.KeyValue
	err = reader.ForEachKey(func(entry *KeyValueEntry) error {
		kvs = append(kvs, entry.KV)
		return nil
	})
	require.NoError(t, err)
	require.Len(t, kvs, 3)

	assert.Equal(t, "/key1", string(kvs[0].Key))
	assert.Equal(t, "val1", string(kvs[0].Value))
	assert.Equal(t, "/key2", string(kvs[1].Key))
	assert.Equal(t, "/key1", string(kvs[2].Key))
	assert.Equal(t, "val1-updated", string(kvs[2].Value))
	assert.Equal(t, int64(2), kvs[2].Version)
}

func TestExport_EmptySource(t *testing.T) {
	t.Parallel()

	source := &mockSnapshotSource{minRev: 0, maxRev: 0}
	path := filepath.Join(t.TempDir(), "empty.db")

	result, err := Export(context.Background(), source, path, ExportOptions{MemberID: 1, RaftTerm: 1})
	require.NoError(t, err)

	assert.Equal(t, int64(0), result.EventCount)
	assert.Equal(t, int64(0), result.LeaseCount)
}

func TestExport_WithTombstone(t *testing.T) {
	t.Parallel()

	source := &mockSnapshotSource{
		minRev: 1,
		maxRev: 2,
		events: []*backend.Event{
			{Key: []byte("/key1"), Value: []byte("val1"), Revision: 1, CreateRevision: 1, ModRevision: 1, Version: 1},
			{Key: []byte("/key1"), Revision: 2, CreateRevision: 1, ModRevision: 2, EventType: backend.EventTypeDelete},
		},
	}

	path := filepath.Join(t.TempDir(), "tombstone.db")

	result, err := Export(context.Background(), source, path, ExportOptions{MemberID: 1, RaftTerm: 1})
	require.NoError(t, err)
	assert.Equal(t, int64(2), result.EventCount)

	// Read back and verify tombstone
	reader, err := NewReader(path)
	require.NoError(t, err)
	defer reader.Close()

	var entries []*KeyValueEntry
	err = reader.ForEachKey(func(entry *KeyValueEntry) error {
		entries = append(entries, entry)
		return nil
	})
	require.NoError(t, err)
	require.Len(t, entries, 2)

	assert.False(t, entries[0].IsTombstone)
	assert.True(t, entries[1].IsTombstone)
}
