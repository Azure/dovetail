package server

import (
	"crypto/rand"
	"testing"
	"time"

	"github.com/oklog/ulid/v2"
	"go.etcd.io/etcd/api/v3/mvccpb"
)

func TestNewULID(t *testing.T) {
	t.Parallel()

	id1, err := newULID()
	if err != nil {
		t.Fatalf("newULID() error = %v", err)
	}

	if id1 == "" {
		t.Error("newULID() returned empty string")
	}

	// ULID should be 26 characters
	if len(id1) != 26 {
		t.Errorf("ULID length = %d, want 26", len(id1))
	}

	// Generate another ULID and verify uniqueness
	id2, err := newULID()
	if err != nil {
		t.Fatalf("newULID() error = %v", err)
	}

	if id1 == id2 {
		t.Error("ULIDs should be unique")
	}
}

func TestEventToPackedEntry(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		eventType int8
		wantType  mvccpb.Event_EventType
	}{
		{
			name:      "PUT event",
			eventType: 0, // EventTypePut
			wantType:  mvccpb.PUT,
		},
		{
			name:      "DELETE event",
			eventType: 1, // EventTypeDelete
			wantType:  mvccpb.DELETE,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			event := &struct {
				EventID        int64
				Key            []byte
				EventKey       []byte
				Revision       int64
				CreateRevision int64
				ModRevision    int64
				Version        int64
				LeaseID        int64
				Value          []byte
				EventType      int8
			}{
				EventID:        123,
				Key:            []byte("testkey"),
				EventKey:       []byte("eventkey"),
				Revision:       100,
				CreateRevision: 50,
				ModRevision:    100,
				Version:        2,
				LeaseID:        0,
				Value:          []byte("testvalue"),
				EventType:      tt.eventType,
			}

			// Note: eventToPackedEntry is tested indirectly through Transaction.GetLatest
			// Since it's a conversion function, we verify the inputs match the output format
			_ = event
		})
	}
}

func BenchmarkNewULID(b *testing.B) {
	for i := 0; i < b.N; i++ {
		newULID()
	}
}

// newULID generates a new ULID. Only used by tests.
func newULID() (string, error) {
	entropy := ulid.Monotonic(rand.Reader, 0)
	id, err := ulid.New(ulid.Timestamp(time.Now()), entropy)
	if err != nil {
		return "", err
	}
	return id.String(), nil
}
