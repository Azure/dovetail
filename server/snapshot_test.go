// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"

	"go.etcd.io/etcd/api/v3/mvccpb"
)

// testEvents returns a set of backend.Event fixtures covering various shapes
// (PUT, DELETE, PrevKv, nil fields, large values). Reused across tests.
func testEvents() []*backend.Event {
	return []*backend.Event{
		{
			EventID:        100,
			PrevEventID:    0,
			Revision:       1,
			CreateRevision: 1,
			ModRevision:    1,
			Version:        1,
			LeaseID:        0,
			Key:            []byte("key"),
			Value:          []byte("value"),
			EventType:      backend.EventTypePut,
		},
		{
			EventID:        999,
			PrevEventID:    998,
			Revision:       100,
			CreateRevision: 50,
			ModRevision:    100,
			Version:        5,
			LeaseID:        12345,
			Key:            []byte("/registry/pods/default/nginx"),
			Value:          []byte(`{"apiVersion":"v1","kind":"Pod"}`),
			EventType:      backend.EventTypePut,
		},
		{
			EventID:        500,
			PrevEventID:    499,
			Revision:       200,
			CreateRevision: 100,
			ModRevision:    200,
			Version:        10,
			LeaseID:        0,
			Key:            []byte("deleted-key"),
			Value:          nil,
			EventType:      backend.EventTypeDelete,
		},
		{
			EventID:        0,
			PrevEventID:    0,
			Revision:       1,
			CreateRevision: 1,
			ModRevision:    1,
			Version:        1,
			LeaseID:        0,
			Key:            nil,
			Value:          nil,
			EventType:      backend.EventTypePut,
		},
		{
			EventID:              800,
			PrevEventID:          799,
			Revision:             300,
			CreateRevision:       200,
			ModRevision:          300,
			Version:              3,
			LeaseID:              9999,
			Key:                  []byte("/registry/leases/kube-system/kube-scheduler"),
			Value:                []byte(`{"holderIdentity":"node-1"}`),
			EventType:            backend.EventTypePut,
			PrevKvValue:          []byte(`{"holderIdentity":"node-0"}`),
			PrevKvCreateRevision: 200,
			PrevKvModRevision:    250,
			PrevKvVersion:        2,
			PrevKvLease:          8888,
		},
		{
			EventID:              900,
			PrevEventID:          899,
			Revision:             400,
			CreateRevision:       200,
			ModRevision:          400,
			Version:              5,
			LeaseID:              0,
			Key:                  []byte("delete-with-prevkv"),
			Value:                nil,
			EventType:            backend.EventTypeDelete,
			PrevKvValue:          []byte("old-value"),
			PrevKvCreateRevision: 200,
			PrevKvModRevision:    350,
			PrevKvVersion:        4,
			PrevKvLease:          7777,
		},
	}
}

// TestSnapshotEventToPackedEntryPooled_MatchesNonPooled verifies that the pooled
// variant produces identical packed data to the non-pooled variant for every test event.
func TestSnapshotEventToPackedEntryPooled_MatchesNonPooled(t *testing.T) {
	t.Parallel()
	events := testEvents()

	for _, event := range events {
		t.Run(string(event.Key), func(t *testing.T) {
			t.Parallel()

			// Non-pooled (reference)
			expected := snapshotEventToPackedEntry(event)

			// Pooled
			actual, release := snapshotEventToPackedEntryPooled(event)

			// Packed bytes must be identical before release
			require.Equal(t, len(expected), len(actual), "packed length mismatch")
			assert.True(t, bytes.Equal([]byte(expected), []byte(actual)),
				"packed bytes differ: expected %x, got %x", []byte(expected), []byte(actual))

			// All accessor methods must return identical values
			assert.Equal(t, expected.Revision(), actual.Revision())
			assert.Equal(t, expected.CreateRevision(), actual.CreateRevision())
			assert.Equal(t, expected.ModRevision(), actual.ModRevision())
			assert.Equal(t, expected.Version(), actual.Version())
			assert.Equal(t, expected.Lease(), actual.Lease())
			assert.Equal(t, expected.EventID(), actual.EventID())
			assert.Equal(t, expected.PrevEventID(), actual.PrevEventID())
			assert.Equal(t, expected.EventType(), actual.EventType())
			assert.True(t, bytes.Equal(expected.Key(), actual.Key()))
			assert.True(t, bytes.Equal(expected.Value(), actual.Value()))
			assert.Equal(t, expected.HasPrevKv(), actual.HasPrevKv())
			if expected.HasPrevKv() {
				assert.True(t, bytes.Equal(expected.PrevKvValue(), actual.PrevKvValue()))
				assert.Equal(t, expected.PrevKvCreateRevision(), actual.PrevKvCreateRevision())
				assert.Equal(t, expected.PrevKvModRevision(), actual.PrevKvModRevision())
				assert.Equal(t, expected.PrevKvVersion(), actual.PrevKvVersion())
				assert.Equal(t, expected.PrevKvLease(), actual.PrevKvLease())
			}

			release()
		})
	}
}

// TestSnapshotEventToPackedEntryPooled_AccessorsValid verifies that all accessor
// methods return the correct values from the original event.
func TestSnapshotEventToPackedEntryPooled_AccessorsValid(t *testing.T) {
	t.Parallel()

	event := &backend.Event{
		EventID:              42,
		PrevEventID:          41,
		Revision:             1000,
		CreateRevision:       500,
		ModRevision:          1000,
		Version:              7,
		LeaseID:              12345,
		Key:                  []byte("/registry/configmaps/default/my-config"),
		Value:                []byte(`{"data":{"key":"value"}}`),
		EventType:            backend.EventTypePut,
		PrevKvValue:          []byte(`{"data":{"key":"old-value"}}`),
		PrevKvCreateRevision: 500,
		PrevKvModRevision:    900,
		PrevKvVersion:        6,
		PrevKvLease:          11111,
	}

	packed, release := snapshotEventToPackedEntryPooled(event)
	defer release()

	assert.Equal(t, int64(1000), packed.Revision())
	assert.Equal(t, int64(500), packed.CreateRevision())
	assert.Equal(t, int64(1000), packed.ModRevision())
	assert.Equal(t, int64(7), packed.Version())
	assert.Equal(t, int64(12345), packed.Lease())
	assert.Equal(t, int64(42), packed.EventID())
	assert.Equal(t, int64(41), packed.PrevEventID())
	assert.Equal(t, mvccpb.PUT, packed.EventType())
	assert.Equal(t, []byte("/registry/configmaps/default/my-config"), packed.Key())
	assert.Equal(t, []byte(`{"data":{"key":"value"}}`), packed.Value())
	assert.True(t, packed.HasPrevKv())
	assert.Equal(t, []byte(`{"data":{"key":"old-value"}}`), packed.PrevKvValue())
	assert.Equal(t, int64(500), packed.PrevKvCreateRevision())
	assert.Equal(t, int64(900), packed.PrevKvModRevision())
	assert.Equal(t, int64(6), packed.PrevKvVersion())
	assert.Equal(t, int64(11111), packed.PrevKvLease())
}

// TestSnapshotEventToPackedEntryPooled_DeleteEvent verifies correct EventType for deletes.
func TestSnapshotEventToPackedEntryPooled_DeleteEvent(t *testing.T) {
	t.Parallel()

	event := &backend.Event{
		EventID:        500,
		PrevEventID:    499,
		Revision:       200,
		CreateRevision: 100,
		ModRevision:    200,
		Version:        10,
		Key:            []byte("deleted-key"),
		Value:          nil,
		EventType:      backend.EventTypeDelete,
	}

	packed, release := snapshotEventToPackedEntryPooled(event)
	defer release()

	assert.Equal(t, mvccpb.DELETE, packed.EventType())
	assert.Equal(t, []byte("deleted-key"), packed.Key())
	assert.Empty(t, packed.Value())
}

// TestSnapshotEventToPackedEntryPooled_ReleaseIsSafe verifies that release()
// does not panic and can be called once safely.
func TestSnapshotEventToPackedEntryPooled_ReleaseIsSafe(t *testing.T) {
	t.Parallel()

	event := &backend.Event{
		EventID:   1,
		Revision:  1,
		Key:       []byte("k"),
		Value:     []byte("v"),
		EventType: backend.EventTypePut,
	}

	_, release := snapshotEventToPackedEntryPooled(event)
	// Should not panic
	assert.NotPanics(t, func() {
		release()
	})
}

// TestSnapshotEventToPackedEntryPooled_ConcurrentSafety verifies that the pooled
// variant is safe to call concurrently from multiple goroutines.
func TestSnapshotEventToPackedEntryPooled_ConcurrentSafety(t *testing.T) {
	t.Parallel()

	events := testEvents()
	const goroutines = 16
	const iterations = 100

	done := make(chan struct{})
	for g := 0; g < goroutines; g++ {
		go func() {
			defer func() { done <- struct{}{} }()
			for i := 0; i < iterations; i++ {
				event := events[i%len(events)]

				packed, release := snapshotEventToPackedEntryPooled(event)

				// Verify data is correct before release
				assert.Equal(t, event.Revision, packed.Revision())
				assert.Equal(t, event.EventID, packed.EventID())
				if event.Key != nil {
					assert.True(t, bytes.Equal(event.Key, packed.Key()))
				}

				release()
			}
		}()
	}

	for g := 0; g < goroutines; g++ {
		<-done
	}
}

// ============================================================
// RevisionsFiltered Tests
// ============================================================

// TestRevisionsFiltered tests the RevisionsFiltered method on Snapshot.
func TestRevisionsFiltered(t *testing.T) {
	t.Parallel()

	events := []*backend.Event{
		{EventID: 1, Revision: 10, Key: []byte("/a/1"), Value: []byte("v1"), EventType: backend.EventTypePut, CreateRevision: 10, ModRevision: 10, Version: 1},
		{EventID: 2, Revision: 11, Key: []byte("/b/2"), Value: []byte("v2"), EventType: backend.EventTypePut, CreateRevision: 11, ModRevision: 11, Version: 1},
		{EventID: 3, Revision: 12, Key: []byte("/a/3"), Value: []byte("v3"), EventType: backend.EventTypeDelete, CreateRevision: 5, ModRevision: 12, Version: 3},
		{EventID: 4, Revision: 13, Key: []byte("/c/4"), Value: []byte("v4"), EventType: backend.EventTypePut, CreateRevision: 13, ModRevision: 13, Version: 1},
	}

	tests := []struct {
		name         string
		key          []byte
		rangeEnd     []byte
		backendErr   error
		callbackErr  error
		stopAtIndex  int // callback returns false at this index (-1 = never stop)
		wantKeys     []string
		wantErr      bool
		wantErrMatch string
	}{
		{
			name:        "no filter returns all events",
			key:         nil,
			rangeEnd:    nil,
			stopAtIndex: -1,
			wantKeys:    []string{"/a/1", "/b/2", "/a/3", "/c/4"},
		},
		{
			name:        "exact key filter",
			key:         []byte("/a/1"),
			rangeEnd:    nil,
			stopAtIndex: -1,
			wantKeys:    []string{"/a/1"},
		},
		{
			name:        "range filter [/a, /b)",
			key:         []byte("/a"),
			rangeEnd:    []byte("/b"),
			stopAtIndex: -1,
			wantKeys:    []string{"/a/1", "/a/3"},
		},
		{
			name:        "range filter no matches",
			key:         []byte("/z"),
			rangeEnd:    []byte("/zz"),
			stopAtIndex: -1,
			wantKeys:    nil,
		},
		{
			name:        "exact key no match",
			key:         []byte("/nonexistent"),
			rangeEnd:    nil,
			stopAtIndex: -1,
			wantKeys:    nil,
		},
		{
			name:        "callback stops early",
			key:         nil,
			rangeEnd:    nil,
			stopAtIndex: 1, // stop after second event
			wantKeys:    []string{"/a/1", "/b/2"},
		},
		{
			name:         "callback error propagates",
			key:          nil,
			rangeEnd:     nil,
			callbackErr:  errors.New("callback failed"),
			stopAtIndex:  0,
			wantKeys:     []string{"/a/1"},
			wantErr:      true,
			wantErrMatch: "callback failed",
		},
		{
			name:         "backend error propagates",
			key:          nil,
			rangeEnd:     nil,
			backendErr:   errors.New("backend failure"),
			stopAtIndex:  -1,
			wantKeys:     nil,
			wantErr:      true,
			wantErrMatch: "backend failure",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mock := &mockBackendSnapshot{
				forEachEventFn: func(_ context.Context, _, _ int64, _ int, fn func(*backend.Event) bool) error {
					if tt.backendErr != nil {
						return tt.backendErr
					}
					for _, e := range events {
						if !fn(e) {
							return nil
						}
					}
					return nil
				},
			}

			snap := NewSnapshot("test", mock, nil)
			ctx := context.Background()

			var gotKeys []string
			callCount := 0
			err := snap.RevisionsFiltered(ctx, 1, 100, 0, tt.key, tt.rangeEnd, func(k []byte, entry PackedRevisionEntry) (bool, error) {
				gotKeys = append(gotKeys, string(k))
				if tt.callbackErr != nil && callCount >= tt.stopAtIndex {
					callCount++
					return false, tt.callbackErr
				}
				if tt.stopAtIndex >= 0 && callCount >= tt.stopAtIndex {
					callCount++
					return false, nil
				}
				callCount++
				return true, nil
			})

			if tt.wantErr {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantErrMatch)
			} else {
				require.NoError(t, err)
			}

			if tt.wantKeys == nil {
				assert.Empty(t, gotKeys)
			} else {
				assert.Equal(t, tt.wantKeys, gotKeys)
			}
		})
	}
}

// TestRevisionsFiltered_PackedEntryData verifies that the packed entry
// contains correct data from the source event.
func TestRevisionsFiltered_PackedEntryData(t *testing.T) {
	t.Parallel()

	event := &backend.Event{
		EventID:        42,
		PrevEventID:    41,
		Revision:       100,
		CreateRevision: 50,
		ModRevision:    100,
		Version:        7,
		LeaseID:        12345,
		Key:            []byte("/test/key"),
		Value:          []byte("test-value"),
		EventType:      backend.EventTypePut,
	}

	mock := &mockBackendSnapshot{
		forEachEventFn: func(_ context.Context, _, _ int64, _ int, fn func(*backend.Event) bool) error {
			fn(event)
			return nil
		},
	}

	snap := NewSnapshot("test", mock, nil)
	ctx := context.Background()

	err := snap.RevisionsFiltered(ctx, 1, 200, 0, nil, nil, func(k []byte, entry PackedRevisionEntry) (bool, error) {
		assert.Equal(t, []byte("/test/key"), k)
		assert.Equal(t, int64(100), entry.Revision())
		assert.Equal(t, int64(50), entry.CreateRevision())
		assert.Equal(t, int64(100), entry.ModRevision())
		assert.Equal(t, int64(7), entry.Version())
		assert.Equal(t, int64(12345), entry.Lease())
		assert.Equal(t, int64(42), entry.EventID())
		assert.Equal(t, int64(41), entry.PrevEventID())
		assert.Equal(t, mvccpb.PUT, entry.EventType())
		assert.Equal(t, []byte("/test/key"), entry.Key())
		assert.Equal(t, []byte("test-value"), entry.Value())
		return true, nil
	})
	require.NoError(t, err)
}

// TestRevisionsFiltered_EmptyResultSet verifies that no callback is invoked
// when the backend returns no events.
func TestRevisionsFiltered_EmptyResultSet(t *testing.T) {
	t.Parallel()

	mock := &mockBackendSnapshot{
		forEachEventFn: func(_ context.Context, _, _ int64, _ int, fn func(*backend.Event) bool) error {
			return nil // no events
		},
	}

	snap := NewSnapshot("test", mock, nil)
	ctx := context.Background()

	called := false
	err := snap.RevisionsFiltered(ctx, 1, 100, 0, nil, nil, func(_ []byte, _ PackedRevisionEntry) (bool, error) {
		called = true
		return true, nil
	})
	require.NoError(t, err)
	assert.False(t, called, "callback should not be invoked for empty result set")
}
