package server

import (
	"bytes"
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
