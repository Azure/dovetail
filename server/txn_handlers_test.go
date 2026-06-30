// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"testing"

	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
	"github.com/Azure/dovetail/proto/etcd/mvccpb"
)

func TestCompareValues(t *testing.T) {
	t.Parallel()

	s := &Server{}

	tests := []struct {
		name   string
		a      []byte
		b      []byte
		result etcdserverpb.Compare_CompareResult
		want   bool
	}{
		// EQUAL tests
		{
			name:   "equal - same values",
			a:      []byte("abc"),
			b:      []byte("abc"),
			result: etcdserverpb.Compare_EQUAL,
			want:   true,
		},
		{
			name:   "equal - different values",
			a:      []byte("abc"),
			b:      []byte("def"),
			result: etcdserverpb.Compare_EQUAL,
			want:   false,
		},
		{
			name:   "equal - both nil",
			a:      nil,
			b:      nil,
			result: etcdserverpb.Compare_EQUAL,
			want:   true,
		},
		{
			name:   "equal - one nil",
			a:      nil,
			b:      []byte("abc"),
			result: etcdserverpb.Compare_EQUAL,
			want:   false,
		},
		{
			name:   "equal - empty bytes",
			a:      []byte{},
			b:      []byte{},
			result: etcdserverpb.Compare_EQUAL,
			want:   true,
		},

		// NOT_EQUAL tests
		{
			name:   "not_equal - same values",
			a:      []byte("abc"),
			b:      []byte("abc"),
			result: etcdserverpb.Compare_NOT_EQUAL,
			want:   false,
		},
		{
			name:   "not_equal - different values",
			a:      []byte("abc"),
			b:      []byte("def"),
			result: etcdserverpb.Compare_NOT_EQUAL,
			want:   true,
		},

		// LESS tests
		{
			name:   "less - a < b",
			a:      []byte("abc"),
			b:      []byte("def"),
			result: etcdserverpb.Compare_LESS,
			want:   true,
		},
		{
			name:   "less - a > b",
			a:      []byte("def"),
			b:      []byte("abc"),
			result: etcdserverpb.Compare_LESS,
			want:   false,
		},
		{
			name:   "less - a == b",
			a:      []byte("abc"),
			b:      []byte("abc"),
			result: etcdserverpb.Compare_LESS,
			want:   false,
		},

		// GREATER tests
		{
			name:   "greater - a > b",
			a:      []byte("def"),
			b:      []byte("abc"),
			result: etcdserverpb.Compare_GREATER,
			want:   true,
		},
		{
			name:   "greater - a < b",
			a:      []byte("abc"),
			b:      []byte("def"),
			result: etcdserverpb.Compare_GREATER,
			want:   false,
		},
		{
			name:   "greater - a == b",
			a:      []byte("abc"),
			b:      []byte("abc"),
			result: etcdserverpb.Compare_GREATER,
			want:   false,
		},

		// Unknown result
		{
			name:   "unknown result type",
			a:      []byte("abc"),
			b:      []byte("abc"),
			result: etcdserverpb.Compare_CompareResult(999),
			want:   false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := s.compareValues(tt.a, tt.b, tt.result)
			if got != tt.want {
				t.Errorf("compareValues(%q, %q, %v) = %v, want %v", tt.a, tt.b, tt.result, got, tt.want)
			}
		})
	}
}

func TestCompareInt64(t *testing.T) {
	t.Parallel()

	s := &Server{}

	tests := []struct {
		name   string
		a      int64
		b      int64
		result etcdserverpb.Compare_CompareResult
		want   bool
	}{
		// EQUAL tests
		{
			name:   "equal - same values",
			a:      42,
			b:      42,
			result: etcdserverpb.Compare_EQUAL,
			want:   true,
		},
		{
			name:   "equal - different values",
			a:      42,
			b:      100,
			result: etcdserverpb.Compare_EQUAL,
			want:   false,
		},
		{
			name:   "equal - zeros",
			a:      0,
			b:      0,
			result: etcdserverpb.Compare_EQUAL,
			want:   true,
		},
		{
			name:   "equal - negative numbers",
			a:      -5,
			b:      -5,
			result: etcdserverpb.Compare_EQUAL,
			want:   true,
		},

		// NOT_EQUAL tests
		{
			name:   "not_equal - same values",
			a:      42,
			b:      42,
			result: etcdserverpb.Compare_NOT_EQUAL,
			want:   false,
		},
		{
			name:   "not_equal - different values",
			a:      42,
			b:      100,
			result: etcdserverpb.Compare_NOT_EQUAL,
			want:   true,
		},

		// LESS tests
		{
			name:   "less - a < b",
			a:      10,
			b:      20,
			result: etcdserverpb.Compare_LESS,
			want:   true,
		},
		{
			name:   "less - a > b",
			a:      20,
			b:      10,
			result: etcdserverpb.Compare_LESS,
			want:   false,
		},
		{
			name:   "less - a == b",
			a:      10,
			b:      10,
			result: etcdserverpb.Compare_LESS,
			want:   false,
		},
		{
			name:   "less - negative numbers",
			a:      -20,
			b:      -10,
			result: etcdserverpb.Compare_LESS,
			want:   true,
		},

		// GREATER tests
		{
			name:   "greater - a > b",
			a:      20,
			b:      10,
			result: etcdserverpb.Compare_GREATER,
			want:   true,
		},
		{
			name:   "greater - a < b",
			a:      10,
			b:      20,
			result: etcdserverpb.Compare_GREATER,
			want:   false,
		},
		{
			name:   "greater - a == b",
			a:      10,
			b:      10,
			result: etcdserverpb.Compare_GREATER,
			want:   false,
		},

		// Edge cases
		{
			name:   "max int64",
			a:      9223372036854775807,
			b:      9223372036854775807,
			result: etcdserverpb.Compare_EQUAL,
			want:   true,
		},
		{
			name:   "min int64",
			a:      -9223372036854775808,
			b:      -9223372036854775808,
			result: etcdserverpb.Compare_EQUAL,
			want:   true,
		},

		// Unknown result
		{
			name:   "unknown result type",
			a:      42,
			b:      42,
			result: etcdserverpb.Compare_CompareResult(999),
			want:   false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := s.compareInt64(tt.a, tt.b, tt.result)
			if got != tt.want {
				t.Errorf("compareInt64(%d, %d, %v) = %v, want %v", tt.a, tt.b, tt.result, got, tt.want)
			}
		})
	}
}

func TestKeyValueFromPacked(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		entry *RevisionEntry
		want  *mvccpb.KeyValue
	}{
		{
			name: "all fields populated",
			entry: &RevisionEntry{
				Key:            []byte("test-key"),
				Value:          []byte("test-value"),
				CreateRevision: 100,
				ModRevision:    200,
				Version:        5,
				Lease:          12345,
				Type:           mvccpb.PUT,
			},
			want: &mvccpb.KeyValue{
				Key:            []byte("test-key"),
				Value:          []byte("test-value"),
				CreateRevision: 100,
				ModRevision:    200,
				Version:        5,
				Lease:          12345,
			},
		},
		{
			name: "empty key and value",
			entry: &RevisionEntry{
				Key:            []byte{},
				Value:          []byte{},
				CreateRevision: 0,
				ModRevision:    0,
				Version:        0,
				Lease:          0,
				Type:           mvccpb.PUT,
			},
			want: &mvccpb.KeyValue{
				Key:            []byte{},
				Value:          []byte{},
				CreateRevision: 0,
				ModRevision:    0,
				Version:        0,
				Lease:          0,
			},
		},
		{
			name: "delete event",
			entry: &RevisionEntry{
				Key:            []byte("deleted-key"),
				Value:          nil,
				CreateRevision: 1,
				ModRevision:    10,
				Version:        3,
				Lease:          0,
				Type:           mvccpb.DELETE,
			},
			want: &mvccpb.KeyValue{
				Key:            []byte("deleted-key"),
				Value:          nil,
				CreateRevision: 1,
				ModRevision:    10,
				Version:        3,
				Lease:          0,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			packed := PackRevisionEntry(tt.entry)
			got := keyValueFromPacked(packed)

			if string(got.Key) != string(tt.want.Key) {
				t.Errorf("Key = %q, want %q", got.Key, tt.want.Key)
			}
			if string(got.Value) != string(tt.want.Value) {
				t.Errorf("Value = %q, want %q", got.Value, tt.want.Value)
			}
			if got.CreateRevision != tt.want.CreateRevision {
				t.Errorf("CreateRevision = %d, want %d", got.CreateRevision, tt.want.CreateRevision)
			}
			if got.ModRevision != tt.want.ModRevision {
				t.Errorf("ModRevision = %d, want %d", got.ModRevision, tt.want.ModRevision)
			}
			if got.Version != tt.want.Version {
				t.Errorf("Version = %d, want %d", got.Version, tt.want.Version)
			}
			if got.Lease != tt.want.Lease {
				t.Errorf("Lease = %d, want %d", got.Lease, tt.want.Lease)
			}
		})
	}
}
