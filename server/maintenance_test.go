// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"testing"
	"time"

	"github.com/Azure/dovetail/backend"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

// mockSnapshotStream implements etcdserverpb.Maintenance_SnapshotServer for testing.
type mockSnapshotStream struct {
	grpc.ServerStream
	ctx       context.Context
	responses []*etcdserverpb.SnapshotResponse
}

func (m *mockSnapshotStream) Context() context.Context { return m.ctx }

func (m *mockSnapshotStream) Send(resp *etcdserverpb.SnapshotResponse) error {
	m.responses = append(m.responses, resp)
	return nil
}

func (m *mockSnapshotStream) SendMsg(msg interface{}) error { return nil }
func (m *mockSnapshotStream) RecvMsg(msg interface{}) error { return nil }
func (m *mockSnapshotStream) SetHeader(metadata.MD) error   { return nil }
func (m *mockSnapshotStream) SendHeader(metadata.MD) error  { return nil }
func (m *mockSnapshotStream) SetTrailer(metadata.MD)        {}

// mockMaintenanceStorer implements a minimal Storer for testing Snapshot.
type mockMaintenanceStorer struct {
	snapshot backend.Snapshot
	revision int64
}

func (m *mockMaintenanceStorer) GetBackendSnapshot(ctx context.Context) (backend.Snapshot, error) {
	return m.snapshot, nil
}

func (m *mockMaintenanceStorer) Revision() int64 { return m.revision }

// Methods required by Storer but not used by Snapshot - panic if called unexpectedly.
func (m *mockMaintenanceStorer) Open(ctx context.Context) error { panic("not implemented") }
func (m *mockMaintenanceStorer) Close() error                   { panic("not implemented") }
func (m *mockMaintenanceStorer) CompactedRevision() int64       { panic("not implemented") }
func (m *mockMaintenanceStorer) MaxCommittedRevision() int64    { panic("not implemented") }
func (m *mockMaintenanceStorer) SafeRevision() int64            { panic("not implemented") }
func (m *mockMaintenanceStorer) Begin(ctx context.Context) (*Transaction, error) {
	panic("not implemented")
}
func (m *mockMaintenanceStorer) BeginLease(ctx context.Context) (*Transaction, error) {
	panic("not implemented")
}
func (m *mockMaintenanceStorer) Snapshot(ctx context.Context) (*Snapshot, error) {
	panic("not implemented")
}
func (m *mockMaintenanceStorer) LivePollSnapshot(ctx context.Context) (*Snapshot, error) {
	panic("not implemented")
}
func (m *mockMaintenanceStorer) CompactEvents(ctx context.Context, rev int64) error {
	panic("not implemented")
}
func (m *mockMaintenanceStorer) RegisterExactWatch(key []byte) int64        { return 0 }
func (m *mockMaintenanceStorer) RegisterPrefixWatch(prefix []byte) int64    { return 0 }
func (m *mockMaintenanceStorer) RegisterRangeWatch(start, end []byte) int64 { return 0 }
func (m *mockMaintenanceStorer) UnregisterExactWatch(key []byte)            {}
func (m *mockMaintenanceStorer) UnregisterPrefixWatch(prefix []byte)        {}
func (m *mockMaintenanceStorer) UnregisterRangeWatch(start, end []byte)     {}
func (m *mockMaintenanceStorer) WatchRegistryStats() WatchStats             { return WatchStats{} }
func (m *mockMaintenanceStorer) WatchRegistryPatternStats() []WatchPatternInfo {
	return nil
}
func (m *mockMaintenanceStorer) DatabaseSize(_ context.Context) (int64, error) { return 0, nil }
func (m *mockMaintenanceStorer) MatchWatchPatternKeys(_ []string) map[string]struct{} {
	return nil
}

// mockSnapshotExporter implements snapshotExporter for testing.
type mockSnapshotExporter struct {
	minRev       int64
	maxRev       int64
	compactedRev int64
	events       []*backend.Event
	leases       []*backend.LeaseEntry
}

func (m *mockSnapshotExporter) GetMinRevision(ctx context.Context) (int64, error) {
	return m.minRev, nil
}

func (m *mockSnapshotExporter) GetMaxRevision(ctx context.Context) (int64, error) {
	return m.maxRev, nil
}

func (m *mockSnapshotExporter) GetCompactedRevision(ctx context.Context) (int64, error) {
	return m.compactedRev, nil
}

func (m *mockSnapshotExporter) ForEachEventInRevisionRange(ctx context.Context, minRev, maxRev int64, limit int, fn func(*backend.Event) bool) error {
	for _, evt := range m.events {
		if evt.Revision >= minRev && evt.Revision <= maxRev {
			if !fn(evt) {
				break
			}
		}
	}
	return nil
}

func (m *mockSnapshotExporter) ForEachEventInRevisionRangeFiltered(ctx context.Context, minRev, maxRev int64, limit int, key, rangeEnd []byte, fn func(*backend.Event) bool) error {
	// Delegate to the unfiltered mock — maintenance export never uses key filters.
	return m.ForEachEventInRevisionRange(ctx, minRev, maxRev, limit, fn)
}

func (m *mockSnapshotExporter) ListAllLeases(ctx context.Context) ([]*backend.LeaseEntry, error) {
	return m.leases, nil
}

func (m *mockSnapshotExporter) GetExpiredLeases(ctx context.Context, limit int) ([]*backend.LeaseEntry, error) {
	return nil, nil
}

func (m *mockSnapshotExporter) Close() error { return nil }

// Methods required by backend.Snapshot but not used by Snapshot - return nil/empty.
func (m *mockSnapshotExporter) GetLatestEvent(ctx context.Context, key []byte) (*backend.Event, error) {
	return nil, nil
}

func (m *mockSnapshotExporter) BatchGetLatestEvents(ctx context.Context, keys [][]byte) (map[string]*backend.Event, error) {
	return nil, nil
}

func (m *mockSnapshotExporter) GetEventAtRevision(ctx context.Context, key []byte, revision int64) (*backend.Event, error) {
	return nil, nil
}

func (m *mockSnapshotExporter) GetEventsByRevisionRange(ctx context.Context, minRevision, maxRevision int64) ([]*backend.Event, error) {
	return nil, nil
}

func (m *mockSnapshotExporter) GetLatestEventID(ctx context.Context, key []byte) (int64, bool, error) {
	return 0, false, nil
}

func (m *mockSnapshotExporter) RangeLatestEventIDs(ctx context.Context, startKey, endKey []byte, limit int) ([]backend.LatestEntry, error) {
	return nil, nil
}

func (m *mockSnapshotExporter) RangeLatestEventIDsIter(ctx context.Context, startKey, endKey []byte) (backend.LatestEntryIterator, error) {
	return nil, nil
}

func (m *mockSnapshotExporter) BatchGetLatestEventIDs(ctx context.Context, keys [][]byte) (map[string]int64, error) {
	return nil, nil
}

func (m *mockSnapshotExporter) BatchGetEventsByIDs(ctx context.Context, eventIDs []int64) (map[int64]*backend.Event, error) {
	return nil, nil
}

func (m *mockSnapshotExporter) BatchGetLatestMetadata(ctx context.Context, keys [][]byte) (map[string]*backend.EventMetadata, error) {
	return nil, nil
}

func (m *mockSnapshotExporter) GetEventByID(ctx context.Context, eventID int64) (*backend.Event, error) {
	return nil, nil
}

func (m *mockSnapshotExporter) GetLeaseNew(ctx context.Context, leaseID int64) (*backend.LeaseEntry, error) {
	return nil, nil
}

func (m *mockSnapshotExporter) GetKeysForLease(ctx context.Context, leaseID int64) ([][]byte, error) {
	return nil, nil
}

func (m *mockSnapshotExporter) GetKeysForLeases(ctx context.Context, leaseIDs []int64) (map[int64][][]byte, error) {
	return nil, nil
}

func (m *mockSnapshotExporter) ScanWatchIndex(ctx context.Context, patternType backend.WatchPatternType, patternKey []byte, minRevision, maxRevision, minSequence int64, limit int) (backend.WatchIndexIterator, error) {
	return nil, nil
}

func (m *mockSnapshotExporter) ScanWatchIndexAll(ctx context.Context, minRevision, maxRevision int64) (backend.WatchIndexIterator, error) {
	return nil, nil
}

func (m *mockSnapshotExporter) ListWatchPatterns(ctx context.Context) ([]*backend.WatchPatternRegistration, error) {
	return nil, nil
}

func (m *mockSnapshotExporter) CleanupStaleWatchPatterns(ctx context.Context, olderThan time.Time) (int64, error) {
	return 0, nil
}

func (m *mockSnapshotExporter) GetWatchRegistryVersion(ctx context.Context) (int64, error) {
	return 0, nil
}

func (m *mockSnapshotExporter) ListWatchRegistryAcks(ctx context.Context) ([]backend.WatchRegistryAck, error) {
	return nil, nil
}

func (m *mockSnapshotExporter) RangeLatestWithOptions(ctx context.Context, opts *backend.RangeQueryOptions) ([]backend.LatestEntry, int64, bool, error) {
	return nil, 0, false, nil
}

func (m *mockSnapshotExporter) RangeAtRevisionWithOptions(ctx context.Context, revision int64, opts *backend.RangeQueryOptions) ([]backend.LatestEntry, int64, bool, error) {
	return nil, 0, false, nil
}

func (m *mockSnapshotExporter) QueryDeleteCandidates(ctx context.Context, startKey, endKey []byte, needPrevKv bool, limit int64) ([]backend.DeleteCandidate, bool, error) {
	return nil, false, nil
}

func (m *mockSnapshotExporter) ForEachDeleteCandidate(ctx context.Context, startKey, endKey []byte, needPrevKv bool, limit int64, fn func(c *backend.DeleteCandidate) bool) (int64, error) {
	return 0, nil
}

func TestSnapshot_SendsSHA256Checksum(t *testing.T) {
	t.Parallel()

	// Create mock snapshot exporter with one event
	mockExporter := &mockSnapshotExporter{
		minRev:       1,
		maxRev:       1,
		compactedRev: 0,
		events: []*backend.Event{
			{
				EventID:        1,
				Revision:       1,
				Key:            []byte("test-key"),
				Value:          []byte("test-value"),
				EventType:      backend.EventTypePut,
				CreateRevision: 1,
				ModRevision:    1,
				Version:        1,
			},
		},
		leases: nil,
	}

	// Create mock storer
	mockStore := &mockMaintenanceStorer{
		snapshot: mockExporter,
		revision: 1,
	}

	// Create mock stream
	stream := &mockSnapshotStream{
		ctx:       context.Background(),
		responses: make([]*etcdserverpb.SnapshotResponse, 0),
	}

	// Create handler
	handler := &maintenanceHandler{
		clusterInfo: clusterInfo{
			memberId: 1,
			raftTerm: 1,
		},
		store: mockStore,
	}

	// Call Snapshot
	err := handler.Snapshot(nil, stream)
	if err != nil {
		t.Fatalf("Snapshot() returned error: %v", err)
	}

	// Verify at least 2 responses (data + checksum)
	if len(stream.responses) < 2 {
		t.Fatalf("expected at least 2 responses, got %d", len(stream.responses))
	}

	// Collect all data chunks (all but last response)
	var allData []byte
	for i := 0; i < len(stream.responses)-1; i++ {
		allData = append(allData, stream.responses[i].Blob...)
	}

	// Calculate expected hash
	h := sha256.New()
	h.Write(allData)
	expectedHash := h.Sum(nil)

	// Verify final response
	finalResp := stream.responses[len(stream.responses)-1]
	if finalResp.RemainingBytes != 0 {
		t.Errorf("final response RemainingBytes = %d, want 0", finalResp.RemainingBytes)
	}
	if len(finalResp.Blob) != 32 {
		t.Errorf("final response Blob length = %d, want 32 (SHA256 hash size)", len(finalResp.Blob))
	}
	if !bytes.Equal(finalResp.Blob, expectedHash) {
		t.Errorf("checksum mismatch:\ngot:  %x\nwant: %x", finalResp.Blob, expectedHash)
	}

	// Verify RemainingBytes decreases throughout streaming
	var prevRemaining = ^uint64(0) // max uint64
	for i, resp := range stream.responses[:len(stream.responses)-1] {
		if i > 0 && resp.RemainingBytes >= prevRemaining {
			t.Errorf("response %d: RemainingBytes did not decrease (prev=%d, curr=%d)",
				i, prevRemaining, resp.RemainingBytes)
		}
		prevRemaining = resp.RemainingBytes
	}
}
