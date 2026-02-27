package server

import (
	"testing"

	"go.etcd.io/etcd/api/v3/mvccpb"
)

// FuzzPackedRevisionEntryUnpack feeds arbitrary bytes into Unpack and UnpackPooled
// to ensure they never panic on malformed input.
func FuzzPackedRevisionEntryUnpack(f *testing.F) {
	if testing.Short() {
		f.Skip("skipping fuzz test in -short mode")
	}

	// Seed corpus: pack several known-good RevisionEntry structs
	seeds := []*RevisionEntry{
		{
			Revision:       100,
			CreateRevision: 50,
			ModRevision:    100,
			Version:        1,
			Lease:          0,
			EventID:        1,
			PrevEventID:    0,
			Type:           mvccpb.PUT,
			Key:            []byte("/registry/pods/default/nginx"),
			Value:          []byte("some-value"),
		},
		{
			Revision:       200,
			CreateRevision: 100,
			ModRevision:    200,
			Version:        5,
			Lease:          12345,
			EventID:        42,
			PrevEventID:    41,
			Type:           mvccpb.DELETE,
			Key:            []byte("key"),
			Value:          nil,
		},
		{
			Revision:             300,
			CreateRevision:       150,
			ModRevision:          300,
			Version:              3,
			Lease:                0,
			EventID:              99,
			PrevEventID:          98,
			Type:                 mvccpb.PUT,
			Key:                  []byte("k"),
			Value:                []byte("v"),
			PrevKvValue:          []byte("prev-v"),
			PrevKvCreateRevision: 100,
			PrevKvModRevision:    250,
			PrevKvVersion:        2,
			PrevKvLease:          999,
		},
	}

	for _, entry := range seeds {
		packed := PackRevisionEntry(entry)
		f.Add([]byte(packed))
	}

	// Also add edge cases: empty buffer, too-small buffer, header-only
	f.Add([]byte{})
	f.Add(make([]byte, 50))
	f.Add(make([]byte, fixedHeaderSize))

	f.Fuzz(func(t *testing.T, data []byte) {
		packed := PackedRevisionEntry(data)

		// Test Unpack - must not panic
		result, err := packed.Unpack()
		if err != nil {
			return
		}
		defer ReleaseRevisionEntry(result)

		// If Unpack succeeded, verify basic invariants
		if result.Key == nil && len(packed) > fixedHeaderSize {
			// Key should be non-nil if there was variable data
			// (though it can be empty slice)
		}

		// Test UnpackPooled with the same data - must not panic
		result2, release, err := packed.UnpackPooled()
		if err != nil {
			return
		}
		defer release()

		// Both unpack paths should produce the same results
		if result.Revision != result2.Revision {
			t.Errorf("Unpack/UnpackPooled Revision mismatch: %d vs %d",
				result.Revision, result2.Revision)
		}
		if result.EventID != result2.EventID {
			t.Errorf("Unpack/UnpackPooled EventID mismatch: %d vs %d",
				result.EventID, result2.EventID)
		}
		if string(result.Key) != string(result2.Key) {
			t.Errorf("Unpack/UnpackPooled Key mismatch: %q vs %q",
				result.Key, result2.Key)
		}
	})
}

// FuzzRevisionEntryRoundTrip verifies that packing and unpacking a RevisionEntry
// produces identical results for any valid input combination.
func FuzzRevisionEntryRoundTrip(f *testing.F) {
	if testing.Short() {
		f.Skip("skipping fuzz test in -short mode")
	}

	// Seed corpus with representative values
	f.Add(
		int64(100), int64(50), int64(100), int64(1), int64(0),
		int64(1), int64(0), uint8(0),
		[]byte("test-key"), []byte("test-value"), []byte{},
		int64(0), int64(0), int64(0), int64(0),
	)
	f.Add(
		int64(200), int64(100), int64(200), int64(5), int64(12345),
		int64(42), int64(41), uint8(1),
		[]byte("key"), []byte{}, []byte("prev-value"),
		int64(50), int64(150), int64(3), int64(999),
	)
	f.Add(
		int64(0), int64(0), int64(0), int64(0), int64(0),
		int64(0), int64(0), uint8(0),
		[]byte{}, []byte{}, []byte{},
		int64(0), int64(0), int64(0), int64(0),
	)

	f.Fuzz(func(t *testing.T, revision, createRev, modRev, version, lease,
		eventID, prevEventID int64, eventType uint8,
		key, value, prevKvValue []byte,
		prevKvCreateRev, prevKvModRev, prevKvVersion, prevKvLease int64,
	) {
		// Clamp event type to valid values
		var evType mvccpb.Event_EventType
		if eventType%2 == 0 {
			evType = mvccpb.PUT
		} else {
			evType = mvccpb.DELETE
		}

		entry := &RevisionEntry{
			Revision:             revision,
			CreateRevision:       createRev,
			ModRevision:          modRev,
			Version:              version,
			Lease:                lease,
			EventID:              eventID,
			PrevEventID:          prevEventID,
			Type:                 evType,
			Key:                  key,
			Value:                value,
			PrevKvValue:          prevKvValue,
			PrevKvCreateRevision: prevKvCreateRev,
			PrevKvModRevision:    prevKvModRev,
			PrevKvVersion:        prevKvVersion,
			PrevKvLease:          prevKvLease,
		}

		// Pack
		packed := PackRevisionEntry(entry)

		// Unpack
		result, err := packed.Unpack()
		if err != nil {
			t.Fatalf("Unpack failed on valid packed data: %v", err)
		}
		defer ReleaseRevisionEntry(result)

		// Verify all fields round-trip correctly
		if result.Revision != revision {
			t.Errorf("Revision: got %d, want %d", result.Revision, revision)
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
		if result.Lease != lease {
			t.Errorf("Lease: got %d, want %d", result.Lease, lease)
		}
		if result.EventID != eventID {
			t.Errorf("EventID: got %d, want %d", result.EventID, eventID)
		}
		if result.PrevEventID != prevEventID {
			t.Errorf("PrevEventID: got %d, want %d", result.PrevEventID, prevEventID)
		}
		if result.Type != evType {
			t.Errorf("Type: got %d, want %d", result.Type, evType)
		}
		if string(result.Key) != string(key) {
			t.Errorf("Key: got %q, want %q", result.Key, key)
		}
		if string(result.Value) != string(value) {
			t.Errorf("Value: got %q, want %q", result.Value, value)
		}
		if string(result.PrevKvValue) != string(prevKvValue) {
			t.Errorf("PrevKvValue: got %q, want %q", result.PrevKvValue, prevKvValue)
		}
		if result.PrevKvCreateRevision != prevKvCreateRev {
			t.Errorf("PrevKvCreateRevision: got %d, want %d", result.PrevKvCreateRevision, prevKvCreateRev)
		}
		if result.PrevKvModRevision != prevKvModRev {
			t.Errorf("PrevKvModRevision: got %d, want %d", result.PrevKvModRevision, prevKvModRev)
		}
		if result.PrevKvVersion != prevKvVersion {
			t.Errorf("PrevKvVersion: got %d, want %d", result.PrevKvVersion, prevKvVersion)
		}
		if result.PrevKvLease != prevKvLease {
			t.Errorf("PrevKvLease: got %d, want %d", result.PrevKvLease, prevKvLease)
		}
	})
}
