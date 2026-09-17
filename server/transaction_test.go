// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"

	"github.com/Azure/dovetail/proto/etcd/mvccpb"
)

func TestEventToPackedEntry(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		eventType     backend.EventType
		wantType      mvccpb.Event_EventType
		wantKey       []byte
		wantRevision  int64
		wantCreateRev int64
		wantModRev    int64
		wantVersion   int64
		wantLease     int64
		wantEventID   int64
		wantValue     []byte
	}{
		{
			name:          "PUT event",
			eventType:     backend.EventTypePut,
			wantType:      mvccpb.PUT,
			wantKey:       []byte("testkey"),
			wantRevision:  100,
			wantCreateRev: 50,
			wantModRev:    100,
			wantVersion:   2,
			wantLease:     7,
			wantEventID:   123,
			wantValue:     []byte("testvalue"),
		},
		{
			name:          "DELETE event",
			eventType:     backend.EventTypeDelete,
			wantType:      mvccpb.DELETE,
			wantKey:       []byte("delkey"),
			wantRevision:  200,
			wantCreateRev: 10,
			wantModRev:    200,
			wantVersion:   5,
			wantLease:     0,
			wantEventID:   456,
			wantValue:     []byte{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			event := &backend.Event{
				EventID:        tt.wantEventID,
				Key:            tt.wantKey,
				Revision:       tt.wantRevision,
				CreateRevision: tt.wantCreateRev,
				ModRevision:    tt.wantModRev,
				Version:        tt.wantVersion,
				LeaseID:        tt.wantLease,
				Value:          tt.wantValue,
				EventType:      tt.eventType,
			}

			packed := eventToPackedEntry(event)

			assert.Equal(t, tt.wantType, packed.EventType(), "event type mismatch")
			assert.Equal(t, tt.wantKey, packed.Key(), "key mismatch")
			assert.Equal(t, tt.wantRevision, packed.Revision(), "revision mismatch")
			assert.Equal(t, tt.wantCreateRev, packed.CreateRevision(), "create revision mismatch")
			assert.Equal(t, tt.wantModRev, packed.ModRevision(), "mod revision mismatch")
			assert.Equal(t, tt.wantVersion, packed.Version(), "version mismatch")
			assert.Equal(t, tt.wantLease, packed.Lease(), "lease mismatch")
			assert.Equal(t, tt.wantEventID, packed.EventID(), "event ID mismatch")
			assert.Equal(t, tt.wantValue, packed.Value(), "value mismatch")
		})
	}
}

// mockGetLatestTxn implements backend.Txn for testing GetLatest().
// Only GetLatestEvent is implemented; all other methods panic.
type mockGetLatestTxn struct {
	backend.PipelinedTxn // embed to satisfy interface
	getLatestEventFn     func(ctx context.Context, key []byte) (*backend.Event, error)
}

func (m *mockGetLatestTxn) GetLatestEvent(ctx context.Context, key []byte) (*backend.Event, error) {
	if m.getLatestEventFn != nil {
		return m.getLatestEventFn(ctx, key)
	}
	return nil, nil
}

// TestPrefetchedDataToPackedEntry verifies the conversion helper produces correct
// PackedRevisionEntry values from PrefetchedData.
func TestPrefetchedDataToPackedEntry(t *testing.T) {
	t.Parallel()

	pd := &PrefetchedData{
		Version:        3,
		CreateRevision: 50,
		ModRevision:    100,
		Lease:          42,
		EventID:        999,
		Value:          []byte("hello"),
	}

	packed := prefetchedDataToPackedEntry([]byte("mykey"), pd)

	assert.Equal(t, []byte("mykey"), packed.Key())
	assert.Equal(t, int64(100), packed.ModRevision())
	assert.Equal(t, int64(100), packed.Revision())
	assert.Equal(t, int64(50), packed.CreateRevision())
	assert.Equal(t, int64(3), packed.Version())
	assert.Equal(t, int64(42), packed.Lease())
	assert.Equal(t, int64(999), packed.EventID())
	assert.Equal(t, mvccpb.PUT, packed.EventType())
	assert.Equal(t, []byte("hello"), packed.Value())
}

// TestPrefetchedDataToPackedEntry_NilValue verifies that nil Value in PrefetchedData
// (from metadata-only prefetch) is correctly preserved.
func TestPrefetchedDataToPackedEntry_NilValue(t *testing.T) {
	t.Parallel()

	pd := &PrefetchedData{
		Version:        1,
		CreateRevision: 10,
		ModRevision:    10,
		Lease:          0,
		EventID:        1,
		Value:          nil, // metadata-only prefetch path
	}

	packed := prefetchedDataToPackedEntry([]byte("key"), pd)

	assert.Equal(t, int64(10), packed.ModRevision())
	assert.Equal(t, int64(1), packed.Version())
	assert.Empty(t, packed.Value()) // nil becomes empty after packing
}

// mockTransactionManager implements the transactionManager interface for testing.
type mockTransactionManager struct {
	seq uint64
}

func (m *mockTransactionManager) NextSequence(_ []byte) (uint64, error) {
	m.seq++
	return m.seq, nil
}

func (m *mockTransactionManager) SetMaxCommittedRevision(_ int64) {}

// TestBuildCommitRequest_WatchIndexesSurvivePoolReturn verifies that watch index
// entries returned by buildCommitRequest are not corrupted when the internal pool
// reclaims the working slice. This is a regression test: a prior implementation
// assigned the pooled slice directly to WatchIndexes, and the deferred pool return
// zeroed the entries before CommitBatch could use them, causing nil-pointer panics.
func TestBuildCommitRequest_WatchIndexesSurvivePoolReturn(t *testing.T) {
	t.Parallel()

	// Set up a WatchRegistry with a prefix pattern that matches our test key.
	registry := NewWatchRegistry(nil, nil, "test-instance")
	registry.RegisterPrefix([]byte("/registry/pods/"))

	txn := &Transaction{
		revision:           100,
		watchRegistry:      registry,
		pendingLatest:      make(map[string]*pendingEntry),
		prefetchedData:     make(map[string]*PrefetchedData),
		transactionManager: &mockTransactionManager{},
	}

	// Queue a PUT entry under the watched prefix.
	key := []byte("/registry/pods/ns-1/pod-1")
	entry := &RevisionEntry{
		Key:            key,
		Value:          []byte("test-value"),
		Revision:       100,
		CreateRevision: 100,
		ModRevision:    100,
		Version:        1,
		Type:           mvccpb.PUT,
	}
	txn.queuedEntries = append(txn.queuedEntries, queuedEntry{
		key:   key,
		entry: entry,
	})

	req := txn.buildCommitRequest()

	// The critical assertion: WatchIndexes must be non-empty and entries must not be nil.
	// Before the fix, the pooled slice was returned and zeroed by the defer, leaving
	// req.WatchIndexes populated with nil pointers.
	require.NotEmpty(t, req.WatchIndexes, "WatchIndexes should contain entries for matching prefix watch")
	require.Len(t, req.Events, 1)

	for i, wi := range req.WatchIndexes {
		require.NotNilf(t, wi, "WatchIndexes[%d] should not be nil (pool corruption)", i)
		assert.Equal(t, []byte("/registry/pods/"), wi.PatternKey)
		assert.Equal(t, key, wi.EventKey)
		assert.Equal(t, int64(100), wi.Revision)
		assert.Equal(t, backend.EventTypePut, wi.EventType)
	}
	txn.watchRegistry = nil
	require.Nil(t, txn.buildCommitRequest().WatchIndexes)
}

// TestGetLatest_UsesPrefetchedData verifies that GetLatest() checks prefetchedData
// before falling through to the database query.
func TestGetLatest_UsesPrefetchedData(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name            string
		pendingLatest   map[string]*pendingEntry
		prefetchedData  map[string]*PrefetchedData
		dbEvent         *backend.Event
		dbErr           error
		key             string
		wantModRevision int64
		wantVersion     int64
		wantNil         bool
		wantDBCalled    bool
	}{
		{
			name: "key in prefetchedData with metadata",
			prefetchedData: map[string]*PrefetchedData{
				"/key1": {
					Version:        5,
					CreateRevision: 10,
					ModRevision:    50,
					Lease:          0,
					EventID:        100,
					Value:          []byte("val"),
				},
			},
			key:             "/key1",
			wantModRevision: 50,
			wantVersion:     5,
			wantDBCalled:    false,
		},
		{
			name: "key in prefetchedData with CreateRevision 0 returns nil",
			prefetchedData: map[string]*PrefetchedData{
				"/deleted": {
					Version:        0,
					CreateRevision: 0, // not found / deleted marker
					ModRevision:    0,
				},
			},
			key:          "/deleted",
			wantNil:      true,
			wantDBCalled: false,
		},
		{
			name:           "key NOT in prefetchedData falls through to DB",
			prefetchedData: map[string]*PrefetchedData{},
			dbEvent: &backend.Event{
				Key:            []byte("/other"),
				EventID:        200,
				Revision:       75,
				CreateRevision: 20,
				ModRevision:    75,
				Version:        3,
				Value:          []byte("dbval"),
			},
			key:             "/other",
			wantModRevision: 75,
			wantVersion:     3,
			wantDBCalled:    true,
		},
		{
			name: "pendingLatest takes priority over prefetchedData",
			pendingLatest: map[string]*pendingEntry{
				"/key1": {
					entry: &RevisionEntry{
						Key:            []byte("/key1"),
						ModRevision:    99,
						Version:        10,
						CreateRevision: 5,
						Revision:       99,
						Type:           mvccpb.PUT,
					},
				},
			},
			prefetchedData: map[string]*PrefetchedData{
				"/key1": {
					Version:        5,
					CreateRevision: 10,
					ModRevision:    50,
				},
			},
			key:             "/key1",
			wantModRevision: 99, // from pendingLatest, not prefetchedData
			wantVersion:     10,
			wantDBCalled:    false,
		},
		{
			name:           "nil prefetchedData falls through to DB",
			prefetchedData: nil,
			dbEvent: &backend.Event{
				Key:            []byte("/key1"),
				EventID:        300,
				Revision:       80,
				CreateRevision: 30,
				ModRevision:    80,
				Version:        4,
				Value:          []byte("dbval2"),
			},
			key:             "/key1",
			wantModRevision: 80,
			wantVersion:     4,
			wantDBCalled:    true,
		},
		{
			name:           "DB returns nil event",
			prefetchedData: map[string]*PrefetchedData{},
			dbEvent:        nil,
			key:            "/nonexistent",
			wantNil:        true,
			wantDBCalled:   true,
		},
		{
			name:           "DB returns error",
			prefetchedData: map[string]*PrefetchedData{},
			dbErr:          errors.New("connection lost"),
			key:            "/key1",
			wantNil:        true,
			wantDBCalled:   true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			dbCalled := false
			mockTxn := &mockGetLatestTxn{
				getLatestEventFn: func(_ context.Context, key []byte) (*backend.Event, error) {
					dbCalled = true
					if tt.dbErr != nil {
						return nil, tt.dbErr
					}
					return tt.dbEvent, nil
				},
			}

			txn := &Transaction{
				backendTxn:     mockTxn,
				pendingLatest:  tt.pendingLatest,
				prefetchedData: tt.prefetchedData,
			}
			if txn.pendingLatest == nil {
				txn.pendingLatest = make(map[string]*pendingEntry)
			}

			result, err := txn.GetLatest(context.Background(), []byte(tt.key))

			assert.Equal(t, tt.wantDBCalled, dbCalled, "DB call expectation mismatch")

			if tt.dbErr != nil {
				require.Error(t, err)
				return
			}

			require.NoError(t, err)

			if tt.wantNil {
				assert.Nil(t, result)
				return
			}

			require.NotNil(t, result)
			assert.Equal(t, tt.wantModRevision, result.ModRevision())
			assert.Equal(t, tt.wantVersion, result.Version())
		})
	}
}
