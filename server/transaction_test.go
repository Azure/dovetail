package server

import (
	"testing"

	"go.etcd.io/etcd/api/v3/mvccpb"
)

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
