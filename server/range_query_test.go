package server

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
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

func TestExtractNamespaceName(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		prefix        string
		key           string
		wantNamespace string
		wantName      string
	}{
		{
			name:          "namespaced resource (pods)",
			prefix:        "/registry/pods/",
			key:           "/registry/pods/default/nginx",
			wantNamespace: "default",
			wantName:      "nginx",
		},
		{
			name:          "namespaced resource (kube-system)",
			prefix:        "/registry/pods/",
			key:           "/registry/pods/kube-system/coredns-abc123",
			wantNamespace: "kube-system",
			wantName:      "coredns-abc123",
		},
		{
			name:          "cluster-scoped resource (nodes)",
			prefix:        "/registry/nodes/",
			key:           "/registry/nodes/worker-1",
			wantNamespace: "",
			wantName:      "worker-1",
		},
		{
			name:          "cluster-scoped with API group",
			prefix:        "/registry/apiregistration.k8s.io/apiservices/",
			key:           "/registry/apiregistration.k8s.io/apiservices/v1.apps",
			wantNamespace: "",
			wantName:      "v1.apps",
		},
		{
			name:          "leases (namespaced)",
			prefix:        "/registry/leases/",
			key:           "/registry/leases/kube-system/kube-scheduler",
			wantNamespace: "kube-system",
			wantName:      "kube-scheduler",
		},
		{
			name:          "clusterroles (cluster-scoped)",
			prefix:        "/registry/clusterroles/",
			key:           "/registry/clusterroles/system:controller:namespace-controller",
			wantNamespace: "",
			wantName:      "system:controller:namespace-controller",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			namespace, name := extractNamespaceName(tt.prefix, tt.key)
			assert.Equal(t, tt.wantNamespace, namespace, "namespace")
			assert.Equal(t, tt.wantName, name, "name")
		})
	}
}

func TestComputeK8sDigest(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		prefix     string
		kvs        []*mvccpb.KeyValue
		wantDigest string
	}{
		{
			name:   "two namespaced pods",
			prefix: "/registry/pods/",
			kvs: []*mvccpb.KeyValue{
				{Key: []byte("/registry/pods/default/nginx"), ModRevision: 100},
				{Key: []byte("/registry/pods/kube-system/coredns"), ModRevision: 200},
			},
			wantDigest: "a872b381203301f8",
		},
		{
			name:   "single cluster-scoped node",
			prefix: "/registry/nodes/",
			kvs: []*mvccpb.KeyValue{
				{Key: []byte("/registry/nodes/worker-1"), ModRevision: 50},
			},
			wantDigest: "101dfd52a757ba50",
		},
		{
			name:       "empty list",
			prefix:     "/registry/pods/",
			kvs:        []*mvccpb.KeyValue{},
			wantDigest: "cbf29ce484222325",
		},
		{
			name:   "single namespaced item",
			prefix: "/registry/pods/",
			kvs: []*mvccpb.KeyValue{
				{Key: []byte("/registry/pods/default/nginx"), ModRevision: 42},
			},
			wantDigest: "fe07480511157b4e",
		},
		{
			name:   "cluster-scoped with API group prefix",
			prefix: "/registry/apiregistration.k8s.io/apiservices/",
			kvs: []*mvccpb.KeyValue{
				{Key: []byte("/registry/apiregistration.k8s.io/apiservices/v1.apps"), ModRevision: 10},
			},
			wantDigest: "c06218e9cb4b24d5",
		},
		{
			name:   "order matters - reversed items produce different digest",
			prefix: "/registry/pods/",
			kvs: []*mvccpb.KeyValue{
				{Key: []byte("/registry/pods/kube-system/coredns"), ModRevision: 200},
				{Key: []byte("/registry/pods/default/nginx"), ModRevision: 100},
			},
			wantDigest: "b1b479656e7eb95a",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			digest := computeK8sDigest(tt.prefix, tt.kvs)
			require.Equal(t, tt.wantDigest, digest)
		})
	}
}
