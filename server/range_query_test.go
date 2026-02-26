package server

import (
	"testing"

	"github.com/Azure/dovetail/backend"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
)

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

			if opts == nil {
				t.Fatal("buildRangeQueryOptions returned nil")
			}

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
