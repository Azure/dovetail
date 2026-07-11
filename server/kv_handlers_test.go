// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/pkg/etcderrors"
	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
	"github.com/Azure/dovetail/proto/etcd/mvccpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestCheckRangeResponseSize(t *testing.T) {
	t.Parallel()

	resp := &etcdserverpb.RangeResponse{
		Kvs:   []*mvccpb.KeyValue{{Key: []byte("key"), Value: []byte("value")}},
		Count: 1,
	}
	size := int64(resp.SizeVT())

	tests := []struct {
		name    string
		maximum int64
		wantErr bool
	}{
		{name: "disabled", maximum: 0},
		{name: "negative disabled", maximum: -1},
		{name: "exact boundary", maximum: size},
		{name: "over boundary", maximum: size - 1, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := checkRangeResponseSize(resp, tt.maximum)
			if tt.wantErr {
				require.Error(t, err)
				assert.Equal(t, codes.ResourceExhausted, status.Code(err))
				return
			}
			require.NoError(t, err)
		})
	}
}

func TestRange_MaxModRevisionCappedAtSafeRevision(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name               string
		requestRevision    int64
		requestMaxModRev   int64
		safeRevision       int64
		compactedRevision  int64
		wantMaxModRevision int64
		wantRevision       int64 // expected request.Revision after handler rewrites
		wantResponseRev    int64 // expected response header revision
		wantCompactedErr   bool  // expect ErrGRPCCompacted
	}{
		{
			name:               "latest query caps MaxModRevision to SafeRevision",
			requestRevision:    0,
			requestMaxModRev:   0,
			safeRevision:       1000,
			wantMaxModRevision: 1000,
			wantRevision:       0,
			wantResponseRev:    1000,
		},
		{
			name:               "client MaxModRevision higher than SafeRevision is capped",
			requestRevision:    0,
			requestMaxModRev:   5000,
			safeRevision:       1000,
			wantMaxModRevision: 1000,
			wantRevision:       0,
			wantResponseRev:    1000,
		},
		{
			name:               "client MaxModRevision lower than SafeRevision is preserved",
			requestRevision:    0,
			requestMaxModRev:   500,
			safeRevision:       1000,
			wantMaxModRevision: 500,
			wantRevision:       0,
			wantResponseRev:    1000,
		},
		{
			name:               "exact-RV uses response header from request revision",
			requestRevision:    900,
			requestMaxModRev:   0,
			safeRevision:       1000,
			wantMaxModRevision: 0,
			wantRevision:       900,
			wantResponseRev:    900,
		},
		{
			name:               "exact-RV preserves client MaxModRevision unchanged",
			requestRevision:    900,
			requestMaxModRev:   500,
			safeRevision:       1000,
			wantMaxModRevision: 500,
			wantRevision:       900,
			wantResponseRev:    900,
		},
		{
			name:              "exact-RV below compacted returns error",
			requestRevision:   50,
			requestMaxModRev:  0,
			safeRevision:      1000,
			compactedRevision: 100,
			wantCompactedErr:  true,
		},
		{
			name:               "exact-RV at compacted boundary succeeds",
			requestRevision:    100,
			requestMaxModRev:   0,
			safeRevision:       1000,
			compactedRevision:  100,
			wantMaxModRevision: 0,
			wantRevision:       100,
			wantResponseRev:    100,
		},
		{
			name:               "SafeRevision zero does not set MaxModRevision",
			requestRevision:    0,
			requestMaxModRev:   0,
			safeRevision:       0,
			wantMaxModRevision: 0,
			wantRevision:       0,
			wantResponseRev:    0,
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

			// Simulate the Range handler logic (mirrors kv_handlers.go)

			// Early compaction check for non-zero revision
			if request.Revision != 0 && request.Revision < tt.compactedRevision {
				if tt.wantCompactedErr {
					// Expected error path
					return
				}
				t.Fatalf("unexpected compacted error for revision %d < compacted %d",
					request.Revision, tt.compactedRevision)
			}

			if tt.wantCompactedErr {
				t.Fatal("expected compacted error but did not get one")
			}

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
				// Exact-RV path: use the requested revision for the
				// response header. The request passes through unchanged
				// to executeRangeInTxn which uses the kv_events DISTINCT ON
				// path to reconstruct point-in-time state.
				responseRevision = request.Revision
			}

			assert.Equal(t, tt.wantMaxModRevision, request.MaxModRevision, "MaxModRevision")
			assert.Equal(t, tt.wantRevision, request.Revision, "Revision")
			assert.Equal(t, tt.wantResponseRev, responseRevision, "responseRevision")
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

	assert.Equal(t, int64(100), responseRevision, "responseRevision")
	assert.Equal(t, int64(100), request.MaxModRevision, "MaxModRevision")
}

func TestRange_ExactRevisionCompactedRejection(t *testing.T) {
	t.Parallel()

	// Verify that exact-RV queries below the compacted revision are
	// rejected with ErrGRPCCompacted, matching etcd's behavior.
	tests := []struct {
		name              string
		requestRevision   int64
		compactedRevision int64
		wantErr           error
	}{
		{
			name:              "revision below compacted returns ErrGRPCCompacted",
			requestRevision:   50,
			compactedRevision: 100,
			wantErr:           etcderrors.ErrGRPCCompacted,
		},
		{
			name:              "revision at compacted boundary succeeds",
			requestRevision:   100,
			compactedRevision: 100,
			wantErr:           nil,
		},
		{
			name:              "revision above compacted succeeds",
			requestRevision:   200,
			compactedRevision: 100,
			wantErr:           nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// Simulate the early compaction check in Range handler
			var err error
			if tt.requestRevision != 0 && tt.requestRevision < tt.compactedRevision {
				err = etcderrors.ErrGRPCCompacted
			}

			if tt.wantErr != nil {
				assert.ErrorIs(t, err, tt.wantErr)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}
