// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"strings"
	"testing"

	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
)

func TestIsPrefixRange(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		key      []byte
		rangeEnd []byte
		want     bool
	}{
		{
			name:     "simple prefix - abc",
			key:      []byte("abc"),
			rangeEnd: []byte("abd"),
			want:     true,
		},
		{
			name:     "simple prefix - foo",
			key:      []byte("foo"),
			rangeEnd: []byte("fop"),
			want:     true,
		},
		{
			name:     "not a prefix - different length",
			key:      []byte("abc"),
			rangeEnd: []byte("abcd"),
			want:     false,
		},
		{
			name:     "not a prefix - wrong increment",
			key:      []byte("abc"),
			rangeEnd: []byte("abe"),
			want:     false,
		},
		{
			name:     "empty range end",
			key:      []byte("abc"),
			rangeEnd: []byte{},
			want:     false,
		},
		{
			name:     "range end less than key",
			key:      []byte("xyz"),
			rangeEnd: []byte("abc"),
			want:     false,
		},
		{
			name:     "range end equals key",
			key:      []byte("abc"),
			rangeEnd: []byte("abc"),
			want:     false,
		},
		{
			name:     "single byte key",
			key:      []byte("a"),
			rangeEnd: []byte("b"),
			want:     true,
		},
		{
			name:     "key ending with 0xFF - prefix should wrap",
			key:      []byte{0x61, 0xFF}, // "a" + 0xFF
			rangeEnd: []byte{0x62},       // "b"
			want:     true,
		},
		{
			name:     "key all 0xFF bytes",
			key:      []byte{0xFF, 0xFF},
			rangeEnd: []byte{},
			want:     false,
		},
		{
			name:     "nil key",
			key:      nil,
			rangeEnd: []byte("a"),
			want:     false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := isPrefixRange(tt.key, tt.rangeEnd)
			if got != tt.want {
				t.Errorf("isPrefixRange(%q, %q) = %v, want %v", tt.key, tt.rangeEnd, got, tt.want)
			}
		})
	}
}

func TestIsCanonicalKubernetesPrefixRange(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		key      []byte
		rangeEnd []byte
		want     bool
	}{
		{name: "resource prefix", key: []byte("/registry/pods/"), rangeEnd: []byte("/registry/pods0"), want: true},
		{name: "namespace prefix", key: []byte("/registry/pods/default/"), rangeEnd: []byte("/registry/pods/default0"), want: true},
		{name: "registry root", key: []byte("/registry/"), rangeEnd: []byte("/registry0"), want: true},
		{name: "object key", key: []byte("/registry/pods/default/pod-1"), rangeEnd: []byte("/registry/pods/default/pod-2")},
		{name: "generic prefix", key: []byte("/other/pods/"), rangeEnd: []byte("/other/pods0")},
		{name: "from key", key: []byte("/registry/pods/"), rangeEnd: []byte{0}},
		{name: "wrong prefix end", key: []byte("/registry/pods/"), rangeEnd: []byte("/registry/pods1")},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := isCanonicalKubernetesPrefixRange(tc.key, tc.rangeEnd); got != tc.want {
				t.Fatalf("isCanonicalKubernetesPrefixRange(%q, %q) = %v, want %v", tc.key, tc.rangeEnd, got, tc.want)
			}
		})
	}
}

func TestNewResponseHeaderRevision(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		cluster  clusterInfo
		revision int64
	}{
		{
			name: "basic cluster info",
			cluster: clusterInfo{
				clusterId: 123,
				memberId:  456,
				raftTerm:  789,
			},
			revision: 100,
		},
		{
			name: "zero values",
			cluster: clusterInfo{
				clusterId: 0,
				memberId:  0,
				raftTerm:  0,
			},
			revision: 0,
		},
		{
			name: "large values",
			cluster: clusterInfo{
				clusterId: 0xFFFFFFFFFFFFFFFF,
				memberId:  0xFFFFFFFFFFFFFFFF,
				raftTerm:  0xFFFFFFFFFFFFFFFF,
			},
			revision: 9223372036854775807,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			header := newResponseHeaderRevision(tt.cluster, tt.revision)

			if header.ClusterId != tt.cluster.clusterId {
				t.Errorf("ClusterId = %d, want %d", header.ClusterId, tt.cluster.clusterId)
			}
			if header.MemberId != tt.cluster.memberId {
				t.Errorf("MemberId = %d, want %d", header.MemberId, tt.cluster.memberId)
			}
			if header.Revision != tt.revision {
				t.Errorf("Revision = %d, want %d", header.Revision, tt.revision)
			}
			if header.RaftTerm != tt.cluster.raftTerm {
				t.Errorf("RaftTerm = %d, want %d", header.RaftTerm, tt.cluster.raftTerm)
			}
		})
	}
}

func TestFormatCompares(t *testing.T) {
	t.Parallel()

	s := &Server{}

	tests := []struct {
		name     string
		compares []*etcdserverpb.Compare
		want     string
	}{
		{
			name:     "empty compares",
			compares: nil,
			want:     "[]",
		},
		{
			name:     "empty slice",
			compares: []*etcdserverpb.Compare{},
			want:     "[]",
		},
		{
			name: "single VERSION compare",
			compares: []*etcdserverpb.Compare{
				{
					Key:    []byte("key1"),
					Target: etcdserverpb.Compare_VERSION,
					Result: etcdserverpb.Compare_EQUAL,
				},
			},
			want: `[[key="key1" target=VERSION result===]]`,
		},
		{
			name: "single CREATE compare",
			compares: []*etcdserverpb.Compare{
				{
					Key:    []byte("key2"),
					Target: etcdserverpb.Compare_CREATE,
					Result: etcdserverpb.Compare_GREATER,
				},
			},
			want: `[[key="key2" target=CREATE result=>]]`,
		},
		{
			name: "single MOD compare",
			compares: []*etcdserverpb.Compare{
				{
					Key:    []byte("key3"),
					Target: etcdserverpb.Compare_MOD,
					Result: etcdserverpb.Compare_LESS,
				},
			},
			want: `[[key="key3" target=MOD result=<]]`,
		},
		{
			name: "single VALUE compare",
			compares: []*etcdserverpb.Compare{
				{
					Key:    []byte("key4"),
					Target: etcdserverpb.Compare_VALUE,
					Result: etcdserverpb.Compare_NOT_EQUAL,
				},
			},
			want: `[[key="key4" target=VALUE result=!=]]`,
		},
		{
			name: "single LEASE compare",
			compares: []*etcdserverpb.Compare{
				{
					Key:    []byte("key5"),
					Target: etcdserverpb.Compare_LEASE,
					Result: etcdserverpb.Compare_EQUAL,
				},
			},
			want: `[[key="key5" target=LEASE result===]]`,
		},
		{
			name: "unknown target",
			compares: []*etcdserverpb.Compare{
				{
					Key:    []byte("key6"),
					Target: etcdserverpb.Compare_CompareTarget(999),
					Result: etcdserverpb.Compare_EQUAL,
				},
			},
			want: `[[key="key6" target=UNKNOWN(999) result===]]`,
		},
		{
			name: "unknown result",
			compares: []*etcdserverpb.Compare{
				{
					Key:    []byte("key7"),
					Target: etcdserverpb.Compare_VERSION,
					Result: etcdserverpb.Compare_CompareResult(999),
				},
			},
			want: `[[key="key7" target=VERSION result=?]]`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := s.formatCompares(tt.compares)
			if got != tt.want {
				t.Errorf("formatCompares() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestFormatOperations(t *testing.T) {
	t.Parallel()

	s := &Server{}

	tests := []struct {
		name       string
		operations []*etcdserverpb.RequestOp
		want       string
	}{
		{
			name:       "empty operations",
			operations: nil,
			want:       "[]",
		},
		{
			name:       "empty slice",
			operations: []*etcdserverpb.RequestOp{},
			want:       "[]",
		},
		{
			name: "single range",
			operations: []*etcdserverpb.RequestOp{
				{
					Request: &etcdserverpb.RequestOp_RequestRange{
						RequestRange: &etcdserverpb.RangeRequest{Key: []byte("key1")},
					},
				},
			},
			want: `[[RANGE(key="key1")]]`,
		},
		{
			name: "single put",
			operations: []*etcdserverpb.RequestOp{
				{
					Request: &etcdserverpb.RequestOp_RequestPut{
						RequestPut: &etcdserverpb.PutRequest{Key: []byte("key2")},
					},
				},
			},
			want: `[[PUT(key="key2")]]`,
		},
		{
			name: "single delete",
			operations: []*etcdserverpb.RequestOp{
				{
					Request: &etcdserverpb.RequestOp_RequestDeleteRange{
						RequestDeleteRange: &etcdserverpb.DeleteRangeRequest{Key: []byte("key3")},
					},
				},
			},
			want: `[[DELETE(key="key3")]]`,
		},
		{
			name: "nested txn",
			operations: []*etcdserverpb.RequestOp{
				{
					Request: &etcdserverpb.RequestOp_RequestTxn{
						RequestTxn: &etcdserverpb.TxnRequest{},
					},
				},
			},
			want: `[[TXN(...)]]`,
		},
		{
			name: "multiple operations",
			operations: []*etcdserverpb.RequestOp{
				{
					Request: &etcdserverpb.RequestOp_RequestRange{
						RequestRange: &etcdserverpb.RangeRequest{Key: []byte("a")},
					},
				},
				{
					Request: &etcdserverpb.RequestOp_RequestPut{
						RequestPut: &etcdserverpb.PutRequest{Key: []byte("b")},
					},
				},
				{
					Request: &etcdserverpb.RequestOp_RequestDeleteRange{
						RequestDeleteRange: &etcdserverpb.DeleteRangeRequest{Key: []byte("c")},
					},
				},
			},
			want: `[[RANGE(key="a") PUT(key="b") DELETE(key="c")]]`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := s.formatOperations(tt.operations)
			if got != tt.want {
				t.Errorf("formatOperations() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestComparisonResultOperator(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		result etcdserverpb.Compare_CompareResult
		want   string
	}{
		{
			name:   "EQUAL",
			result: etcdserverpb.Compare_EQUAL,
			want:   "==",
		},
		{
			name:   "GREATER",
			result: etcdserverpb.Compare_GREATER,
			want:   ">",
		},
		{
			name:   "LESS",
			result: etcdserverpb.Compare_LESS,
			want:   "<",
		},
		{
			name:   "NOT_EQUAL",
			result: etcdserverpb.Compare_NOT_EQUAL,
			want:   "!=",
		},
		{
			name:   "unknown",
			result: etcdserverpb.Compare_CompareResult(999),
			want:   "?",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := comparisonResultOperator(tt.result)
			if got != tt.want {
				t.Errorf("comparisonResultOperator() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestNextRequestID(t *testing.T) {
	t.Parallel()

	t.Run("uniqueness", func(t *testing.T) {
		t.Parallel()
		seen := make(map[string]struct{}, 10000)
		for i := 0; i < 10000; i++ {
			id := nextRequestID()
			if _, exists := seen[id]; exists {
				t.Fatalf("duplicate request ID after %d calls: %s", i, id)
			}
			seen[id] = struct{}{}
		}
	})

	t.Run("format", func(t *testing.T) {
		t.Parallel()
		id := nextRequestID()
		parts := strings.SplitN(id, "-", 2)
		if len(parts) != 2 {
			t.Fatalf("expected format <prefix>-<counter>, got %q", id)
		}
		if parts[0] == "" {
			t.Fatal("instance prefix is empty")
		}
		if parts[1] == "" {
			t.Fatal("counter part is empty")
		}
	})

	t.Run("stable prefix", func(t *testing.T) {
		t.Parallel()
		id1 := nextRequestID()
		id2 := nextRequestID()
		prefix1 := strings.SplitN(id1, "-", 2)[0]
		prefix2 := strings.SplitN(id2, "-", 2)[0]
		if prefix1 != prefix2 {
			t.Errorf("instance prefix changed between calls: %q vs %q", prefix1, prefix2)
		}
	})

	t.Run("monotonic counter", func(t *testing.T) {
		t.Parallel()
		id1 := nextRequestID()
		id2 := nextRequestID()
		// Counter portion should differ (monotonically increasing)
		counter1 := strings.SplitN(id1, "-", 2)[1]
		counter2 := strings.SplitN(id2, "-", 2)[1]
		if counter1 == counter2 {
			t.Errorf("counter did not increment: both %q", counter1)
		}
	})
}

func TestEffectiveRevision(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		revision     int64
		safeRevision int64
		want         int64
	}{
		{
			name:         "revision ahead (leader steady state)",
			revision:     100,
			safeRevision: 95,
			want:         100,
		},
		{
			name:         "equal revisions",
			revision:     100,
			safeRevision: 100,
			want:         100,
		},
		{
			name:         "safe revision ahead (follower lag)",
			revision:     95,
			safeRevision: 100,
			want:         100,
		},
		{
			name:         "both zero (startup)",
			revision:     0,
			safeRevision: 0,
			want:         0,
		},
		{
			name:         "revision is 1, safe revision is 0",
			revision:     1,
			safeRevision: 0,
			want:         1,
		},
		{
			name:         "large gap - safe revision far ahead",
			revision:     50,
			safeRevision: 200,
			want:         200,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			store := &mockStorer{
				revision:     tt.revision,
				safeRevision: tt.safeRevision,
			}
			got := effectiveRevision(store)
			if got != tt.want {
				t.Errorf("effectiveRevision() = %d, want %d (revision=%d, safeRevision=%d)",
					got, tt.want, tt.revision, tt.safeRevision)
			}
		})
	}
}
