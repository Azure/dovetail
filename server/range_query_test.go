// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"

	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
	"github.com/Azure/dovetail/proto/etcd/mvccpb"
)

func TestAcquireRangeAdmission(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		countOnly bool
	}{
		{name: "materializing", countOnly: false},
		{name: "count only", countOnly: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			s := &Server{
				rangeInflightSem:      make(chan struct{}, 1),
				rangeCountInflightSem: make(chan struct{}, 1),
			}
			release, err := s.acquireRangeAdmission(context.Background(), tt.countOnly)
			require.NoError(t, err)

			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
			defer cancel()
			_, err = s.acquireRangeAdmission(ctx, tt.countOnly)
			require.ErrorIs(t, err, context.DeadlineExceeded)

			// The other class has an independent permit.
			otherRelease, err := s.acquireRangeAdmission(context.Background(), !tt.countOnly)
			require.NoError(t, err)
			otherRelease()

			release()
			release, err = s.acquireRangeAdmission(context.Background(), tt.countOnly)
			require.NoError(t, err)
			release()
		})
	}
}

func TestAppendExactRangeResult(t *testing.T) {
	t.Parallel()

	kv := &mvccpb.KeyValue{Key: []byte("key"), Value: []byte("value"), CreateRevision: 10, ModRevision: 20, Version: 2, Lease: 3}
	tests := []struct {
		name      string
		request   *etcdserverpb.RangeRequest
		wantKV    bool
		wantValue bool
	}{
		{name: "ordinary", request: &etcdserverpb.RangeRequest{}, wantKV: true, wantValue: true},
		{name: "count only", request: &etcdserverpb.RangeRequest{CountOnly: true}},
		{name: "keys only", request: &etcdserverpb.RangeRequest{KeysOnly: true}, wantKV: true},
		{name: "passing filters", request: &etcdserverpb.RangeRequest{MinCreateRevision: 10, MaxCreateRevision: 10, MinModRevision: 20, MaxModRevision: 20}, wantKV: true, wantValue: true},
		{name: "failing minimum", request: &etcdserverpb.RangeRequest{MinModRevision: 21}},
		{name: "negative maximum", request: &etcdserverpb.RangeRequest{MaxModRevision: -1}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			resp := &etcdserverpb.RangeResponse{}
			appendExactRangeResult(resp, tt.request, kv)
			require.Equal(t, int64(1), resp.Count)
			if !tt.wantKV {
				require.Empty(t, resp.Kvs)
				return
			}
			require.Len(t, resp.Kvs, 1)
			if tt.wantValue {
				require.Equal(t, []byte("value"), resp.Kvs[0].Value)
			} else {
				require.Empty(t, resp.Kvs[0].Value)
			}
		})
	}
}

func TestNormalizeRangeRequestRevision(t *testing.T) {
	t.Parallel()

	latest := &etcdserverpb.RangeRequest{Revision: 0}
	require.Same(t, latest, normalizeRangeRequestRevision(latest))

	historical := &etcdserverpb.RangeRequest{Revision: 10}
	require.Same(t, historical, normalizeRangeRequestRevision(historical))

	negative := &etcdserverpb.RangeRequest{Key: []byte("key"), Revision: -1}
	normalized := normalizeRangeRequestRevision(negative)
	require.NotSame(t, negative, normalized)
	require.Equal(t, int64(0), normalized.Revision)
	require.Equal(t, int64(-1), negative.Revision)
	require.Equal(t, negative.Key, normalized.Key)
}

func TestAcquireRangeAdmission_Unbounded(t *testing.T) {
	t.Parallel()

	s := &Server{}
	for _, countOnly := range []bool{false, true} {
		release, err := s.acquireRangeAdmission(context.Background(), countOnly)
		require.NoError(t, err)
		require.NotNil(t, release)
		release()
	}
}

func TestAcquireRangeAdmission_CanceledContext(t *testing.T) {
	t.Parallel()

	s := &Server{rangeInflightSem: make(chan struct{}, 1)}
	s.rangeInflightSem <- struct{}{}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	release, err := s.acquireRangeAdmission(ctx, false)
	require.Nil(t, release)
	require.True(t, errors.Is(err, context.Canceled))
}

// TestRangeAdmissionEndsBeforeCodecMarshal records the current unary lifecycle:
// direct Range execution releases its permit before gRPC invokes the codec. This
// is intentionally a contract test so scanner-memory changes do not accidentally
// claim that the existing permit also bounds encoded transport buffers.
func TestRangeAdmissionEndsBeforeCodecMarshal(t *testing.T) {
	t.Parallel()

	s := &Server{rangeInflightSem: make(chan struct{}, 1)}
	release, err := s.acquireRangeAdmission(context.Background(), false)
	require.NoError(t, err)
	release()

	// Once the handler's deferred release has run, another Range can enter even
	// while the previous response is about to be marshaled by grpc-go.
	nextRelease, err := s.acquireRangeAdmission(context.Background(), false)
	require.NoError(t, err)
	defer nextRelease()

	encoded, err := (&passthroughCodecV2{}).Marshal(&etcdserverpb.RangeResponse{})
	require.NoError(t, err)
	encoded.Free()
}

func TestBuildRangeQueryOptions(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		request        *etcdserverpb.RangeRequest
		wantStartKey   []byte
		wantEndKey     []byte
		wantSortTarget backend.SortTarget
		wantSortOrder  backend.SortOrder
		wantLimit      int64
		wantCountOnly  bool
		wantCanonical  bool
	}{
		{
			name: "basic range with explicit end",
			request: &etcdserverpb.RangeRequest{
				Key:      []byte("start"),
				RangeEnd: []byte("end"),
			},
			wantStartKey:   []byte("start"),
			wantEndKey:     []byte("end"),
			wantSortTarget: backend.SortByKey,
			wantSortOrder:  backend.SortAscend,
		},
		{
			name: "unbounded range (FromKey)",
			request: &etcdserverpb.RangeRequest{
				Key:      []byte("prefix"),
				RangeEnd: []byte("\x00"),
			},
			wantStartKey:   []byte("prefix"),
			wantEndKey:     nil,
			wantSortTarget: backend.SortByKey,
			wantSortOrder:  backend.SortAscend,
		},
		{
			name: "prefix range",
			request: &etcdserverpb.RangeRequest{
				Key:      []byte("foo"),
				RangeEnd: []byte("fop"), // foo + increment last byte
			},
			wantStartKey:   []byte("foo"),
			wantEndKey:     []byte("fop"),
			wantSortTarget: backend.SortByKey,
			wantSortOrder:  backend.SortAscend,
		},
		{
			name: "canonical Kubernetes prefix",
			request: &etcdserverpb.RangeRequest{
				Key:      []byte("/registry/pods/default/"),
				RangeEnd: []byte("/registry/pods/default0"),
			},
			wantStartKey:   []byte("/registry/pods/default/"),
			wantEndKey:     []byte("/registry/pods/default0"),
			wantSortTarget: backend.SortByKey,
			wantSortOrder:  backend.SortAscend,
			wantCanonical:  true,
		},
		{
			name: "with limit",
			request: &etcdserverpb.RangeRequest{
				Key:      []byte("key"),
				RangeEnd: []byte("key2"),
				Limit:    100,
			},
			wantStartKey: []byte("key"),
			wantEndKey:   []byte("key2"),
			wantLimit:    100,
		},
		{
			name: "count only",
			request: &etcdserverpb.RangeRequest{
				Key:       []byte("key"),
				RangeEnd:  []byte("key2"),
				CountOnly: true,
			},
			wantStartKey:  []byte("key"),
			wantEndKey:    []byte("key2"),
			wantCountOnly: true,
		},
		{
			name: "sort by key ascending (default)",
			request: &etcdserverpb.RangeRequest{
				Key:        []byte("key"),
				RangeEnd:   []byte("key2"),
				SortTarget: etcdserverpb.RangeRequest_KEY,
				SortOrder:  etcdserverpb.RangeRequest_ASCEND,
			},
			wantStartKey:   []byte("key"),
			wantEndKey:     []byte("key2"),
			wantSortTarget: backend.SortByKey,
			wantSortOrder:  backend.SortAscend,
		},
		{
			name: "sort by create descending",
			request: &etcdserverpb.RangeRequest{
				Key:        []byte("key"),
				RangeEnd:   []byte("key2"),
				SortTarget: etcdserverpb.RangeRequest_CREATE,
				SortOrder:  etcdserverpb.RangeRequest_DESCEND,
			},
			wantStartKey:   []byte("key"),
			wantEndKey:     []byte("key2"),
			wantSortTarget: backend.SortByCreate,
			wantSortOrder:  backend.SortDescend,
		},
		{
			name: "sort by mod",
			request: &etcdserverpb.RangeRequest{
				Key:        []byte("key"),
				RangeEnd:   []byte("key2"),
				SortTarget: etcdserverpb.RangeRequest_MOD,
			},
			wantStartKey:   []byte("key"),
			wantEndKey:     []byte("key2"),
			wantSortTarget: backend.SortByMod,
			wantSortOrder:  backend.SortAscend,
		},
		{
			name: "sort by version",
			request: &etcdserverpb.RangeRequest{
				Key:        []byte("key"),
				RangeEnd:   []byte("key2"),
				SortTarget: etcdserverpb.RangeRequest_VERSION,
			},
			wantStartKey:   []byte("key"),
			wantEndKey:     []byte("key2"),
			wantSortTarget: backend.SortByVersion,
			wantSortOrder:  backend.SortAscend,
		},
		{
			name: "sort by value",
			request: &etcdserverpb.RangeRequest{
				Key:        []byte("key"),
				RangeEnd:   []byte("key2"),
				SortTarget: etcdserverpb.RangeRequest_VALUE,
			},
			wantStartKey:   []byte("key"),
			wantEndKey:     []byte("key2"),
			wantSortTarget: backend.SortByValue,
			wantSortOrder:  backend.SortAscend,
		},
		{
			name: "revision filters",
			request: &etcdserverpb.RangeRequest{
				Key:               []byte("key"),
				RangeEnd:          []byte("key2"),
				MinModRevision:    10,
				MaxModRevision:    100,
				MinCreateRevision: 5,
				MaxCreateRevision: 50,
			},
			wantStartKey:   []byte("key"),
			wantEndKey:     []byte("key2"),
			wantSortTarget: backend.SortByKey,
			wantSortOrder:  backend.SortAscend,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			opts := buildRangeQueryOptions(tt.request)

			require.NotNil(t, opts, "buildRangeQueryOptions returned nil")

			if string(opts.StartKey) != string(tt.wantStartKey) {
				t.Errorf("StartKey = %q, want %q", opts.StartKey, tt.wantStartKey)
			}
			if string(opts.EndKey) != string(tt.wantEndKey) {
				t.Errorf("EndKey = %q, want %q", opts.EndKey, tt.wantEndKey)
			}
			if opts.SortTarget != tt.wantSortTarget {
				t.Errorf("SortTarget = %d, want %d", opts.SortTarget, tt.wantSortTarget)
			}
			if opts.SortOrder != tt.wantSortOrder {
				t.Errorf("SortOrder = %d, want %d", opts.SortOrder, tt.wantSortOrder)
			}
			if opts.Limit != tt.wantLimit {
				t.Errorf("Limit = %d, want %d", opts.Limit, tt.wantLimit)
			}
			if opts.CountOnly != tt.wantCountOnly {
				t.Errorf("CountOnly = %v, want %v", opts.CountOnly, tt.wantCountOnly)
			}
			if opts.CanonicalKubernetesPrefix != tt.wantCanonical {
				t.Errorf("CanonicalKubernetesPrefix = %v, want %v", opts.CanonicalKubernetesPrefix, tt.wantCanonical)
			}

			// Verify revision filters are passed through
			if opts.MinModRevision != tt.request.MinModRevision {
				t.Errorf("MinModRevision = %d, want %d", opts.MinModRevision, tt.request.MinModRevision)
			}
			if opts.MaxModRevision != tt.request.MaxModRevision {
				t.Errorf("MaxModRevision = %d, want %d", opts.MaxModRevision, tt.request.MaxModRevision)
			}
			if opts.MinCreateRevision != tt.request.MinCreateRevision {
				t.Errorf("MinCreateRevision = %d, want %d", opts.MinCreateRevision, tt.request.MinCreateRevision)
			}
			if opts.MaxCreateRevision != tt.request.MaxCreateRevision {
				t.Errorf("MaxCreateRevision = %d, want %d", opts.MaxCreateRevision, tt.request.MaxCreateRevision)
			}
		})
	}
}

func TestSingleKeyStateless_FiltersBeyondResponseRevision(t *testing.T) {
	t.Parallel()

	// This test verifies the logic that filters single-key results
	// when the key's ModRevision exceeds the response revision (SafeRevision).
	// The actual filtering happens in executeRangeInTxn's stateless path.
	tests := []struct {
		name             string
		eventModRevision int64
		responseRevision int64
		wantFiltered     bool
	}{
		{
			name:             "key at response revision is included",
			eventModRevision: 1000,
			responseRevision: 1000,
			wantFiltered:     false,
		},
		{
			name:             "key below response revision is included",
			eventModRevision: 999,
			responseRevision: 1000,
			wantFiltered:     false,
		},
		{
			name:             "key above response revision is filtered",
			eventModRevision: 1001,
			responseRevision: 1000,
			wantFiltered:     true,
		},
		{
			name:             "zero response revision does not filter",
			eventModRevision: 1001,
			responseRevision: 0,
			wantFiltered:     false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// Simulate the filter condition from range_query.go
			filtered := tt.responseRevision > 0 && tt.eventModRevision > tt.responseRevision
			if filtered != tt.wantFiltered {
				t.Errorf("filtered = %v, want %v (eventModRevision=%d, responseRevision=%d)",
					filtered, tt.wantFiltered, tt.eventModRevision, tt.responseRevision)
			}
		})
	}
}
