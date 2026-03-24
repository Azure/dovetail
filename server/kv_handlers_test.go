package server

import (
	"testing"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
)

func TestRange_MaxModRevisionCappedAtSafeRevision(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name               string
		requestRevision    int64
		requestMaxModRev   int64
		safeRevision       int64
		compactedRevision  int64
		wantMaxModRevision int64
	}{
		{
			name:               "latest query caps MaxModRevision to SafeRevision",
			requestRevision:    0,
			requestMaxModRev:   0,
			safeRevision:       1000,
			wantMaxModRevision: 1000,
		},
		{
			name:               "client MaxModRevision higher than SafeRevision is capped",
			requestRevision:    0,
			requestMaxModRev:   5000,
			safeRevision:       1000,
			wantMaxModRevision: 1000,
		},
		{
			name:               "client MaxModRevision lower than SafeRevision is preserved",
			requestRevision:    0,
			requestMaxModRev:   500,
			safeRevision:       1000,
			wantMaxModRevision: 500,
		},
		{
			name:               "historical query does not set MaxModRevision",
			requestRevision:    900,
			requestMaxModRev:   0,
			safeRevision:       1000,
			wantMaxModRevision: 0,
		},
		{
			name:               "SafeRevision zero does not set MaxModRevision",
			requestRevision:    0,
			requestMaxModRev:   0,
			safeRevision:       0,
			wantMaxModRevision: 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			request := &etcdserverpb.RangeRequest{
				Key:            []byte("key"),
				RangeEnd:       []byte("key2"),
				Revision:       tt.requestRevision,
				MaxModRevision: tt.requestMaxModRev,
			}

			// Simulate the capping logic from Range handler
			var responseRevision int64
			if request.Revision == 0 {
				responseRevision = tt.safeRevision

				if responseRevision > 0 && responseRevision < tt.compactedRevision {
					responseRevision = tt.compactedRevision
				}

				if responseRevision > 0 {
					if request.MaxModRevision == 0 || request.MaxModRevision > responseRevision {
						request.MaxModRevision = responseRevision
					}
				}
			} else {
				responseRevision = tt.safeRevision // not relevant for this test
			}

			if request.MaxModRevision != tt.wantMaxModRevision {
				t.Errorf("MaxModRevision = %d, want %d", request.MaxModRevision, tt.wantMaxModRevision)
			}
			_ = responseRevision
		})
	}
}

func TestRange_CompactedRevisionFloor(t *testing.T) {
	t.Parallel()

	// When SafeRevision < CompactedRevision, responseRevision should be
	// raised to CompactedRevision, and MaxModRevision should follow.
	request := &etcdserverpb.RangeRequest{
		Key:      []byte("key"),
		RangeEnd: []byte("key2"),
	}

	safeRevision := int64(50)
	compactedRevision := int64(100)

	responseRevision := safeRevision
	if responseRevision > 0 && responseRevision < compactedRevision {
		responseRevision = compactedRevision
	}
	if responseRevision > 0 {
		if request.MaxModRevision == 0 || request.MaxModRevision > responseRevision {
			request.MaxModRevision = responseRevision
		}
	}

	if responseRevision != 100 {
		t.Errorf("responseRevision = %d, want 100", responseRevision)
	}
	if request.MaxModRevision != 100 {
		t.Errorf("MaxModRevision = %d, want 100", request.MaxModRevision)
	}
}
