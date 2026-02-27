package server

import (
	"testing"

	"github.com/Azure/dovetail/backend"
)

// FuzzDeserializeEvent feeds arbitrary bytes into deserializeEvent to ensure
// it never panics on malformed input.
func FuzzDeserializeEvent(f *testing.F) {
	if testing.Short() {
		f.Skip("skipping fuzz test in -short mode")
	}

	// Seed corpus: serialize known-good events
	seeds := []*backend.Event{
		{
			EventID:        100,
			Revision:       200,
			EventType:      backend.EventTypePut,
			LeaseID:        0,
			CreateRevision: 150,
			ModRevision:    200,
			Version:        1,
			Key:            []byte("test-key"),
			Value:          []byte("test-value"),
		},
		{
			EventID:        101,
			Revision:       201,
			EventType:      backend.EventTypeDelete,
			LeaseID:        0,
			CreateRevision: 100,
			ModRevision:    201,
			Version:        5,
			Key:            []byte("deleted-key"),
			Value:          nil,
		},
		{
			EventID:        102,
			Revision:       202,
			EventType:      backend.EventTypePut,
			LeaseID:        12345,
			CreateRevision: 202,
			ModRevision:    202,
			Version:        1,
			Key:            []byte("leased-key"),
			Value:          []byte("leased-value"),
		},
		{
			EventID:        103,
			Revision:       203,
			EventType:      backend.EventTypePut,
			LeaseID:        0,
			CreateRevision: 203,
			ModRevision:    203,
			Version:        1,
			Key:            []byte{},
			Value:          []byte{},
		},
	}

	for _, event := range seeds {
		data := serializeEvent(event)
		f.Add([]byte(data))
		returnSerializeBuffer(data)
	}

	// Edge cases
	f.Add([]byte{})
	f.Add(make([]byte, 50))  // too short for header
	f.Add(make([]byte, 54))  // header only, no key data
	f.Add(make([]byte, 100)) // has header but key/value lengths are zero

	f.Fuzz(func(t *testing.T, data []byte) {
		result := deserializeEvent(data)
		if result == nil {
			return // expected for malformed data
		}
		defer returnBackendEvent(result)

		// If deserialization succeeded, verify basic invariants
		if result.Key != nil && len(result.Key) < 0 {
			t.Fatal("Key has negative length")
		}
		if result.Value != nil && len(result.Value) < 0 {
			t.Fatal("Value has negative length")
		}
	})
}

// FuzzEventSerializationRoundTrip verifies that serializing and deserializing
// a backend.Event produces identical results for any valid input combination.
func FuzzEventSerializationRoundTrip(f *testing.F) {
	if testing.Short() {
		f.Skip("skipping fuzz test in -short mode")
	}

	f.Add(
		int64(100), int64(200), uint16(0), int64(0),
		int64(150), int64(200), int64(1),
		[]byte("test-key"), []byte("test-value"),
	)
	f.Add(
		int64(101), int64(201), uint16(1), int64(0),
		int64(100), int64(201), int64(5),
		[]byte("deleted-key"), []byte{},
	)
	f.Add(
		int64(0), int64(0), uint16(0), int64(0),
		int64(0), int64(0), int64(0),
		[]byte{}, []byte{},
	)
	f.Add(
		int64(102), int64(202), uint16(0), int64(12345),
		int64(202), int64(202), int64(1),
		[]byte("leased-key"), []byte("leased-value"),
	)

	f.Fuzz(func(t *testing.T, eventID, revision int64, eventType uint16,
		leaseID, createRev, modRev, version int64,
		key, value []byte,
	) {
		event := &backend.Event{
			EventID:        eventID,
			Revision:       revision,
			EventType:      backend.EventType(eventType),
			LeaseID:        leaseID,
			CreateRevision: createRev,
			ModRevision:    modRev,
			Version:        version,
			Key:            key,
			Value:          value,
		}

		// Serialize
		data := serializeEvent(event)
		defer returnSerializeBuffer(data)

		// Deserialize
		result := deserializeEvent(data)
		if result == nil {
			t.Fatal("deserializeEvent returned nil for data produced by serializeEvent")
		}
		defer returnBackendEvent(result)

		// Verify round-trip
		if result.EventID != eventID {
			t.Errorf("EventID: got %d, want %d", result.EventID, eventID)
		}
		if result.Revision != revision {
			t.Errorf("Revision: got %d, want %d", result.Revision, revision)
		}
		if result.EventType != backend.EventType(eventType) {
			t.Errorf("EventType: got %d, want %d", result.EventType, eventType)
		}
		if result.LeaseID != leaseID {
			t.Errorf("LeaseID: got %d, want %d", result.LeaseID, leaseID)
		}
		if result.CreateRevision != createRev {
			t.Errorf("CreateRevision: got %d, want %d", result.CreateRevision, createRev)
		}
		if result.ModRevision != modRev {
			t.Errorf("ModRevision: got %d, want %d", result.ModRevision, modRev)
		}
		if result.Version != version {
			t.Errorf("Version: got %d, want %d", result.Version, version)
		}
		if string(result.Key) != string(key) {
			t.Errorf("Key: got %q, want %q", result.Key, key)
		}
		if string(result.Value) != string(value) {
			t.Errorf("Value: got %q, want %q", result.Value, value)
		}
	})
}
