// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"fmt"
	"testing"

	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
	"github.com/Azure/dovetail/proto/etcd/mvccpb"
)

func benchmarkRangeResponse(rows, valueSize int) *etcdserverpb.RangeResponse {
	resp := &etcdserverpb.RangeResponse{
		Header: &etcdserverpb.ResponseHeader{Revision: 10000},
		Kvs:    make([]*mvccpb.KeyValue, rows),
		Count:  int64(rows),
	}
	backing := make([]mvccpb.KeyValue, rows)
	value := make([]byte, valueSize)
	for i := range backing {
		backing[i] = mvccpb.KeyValue{
			Key:            []byte(fmt.Sprintf("/registry/pods/pod-%08d", i)),
			Value:          value,
			CreateRevision: int64(i + 1),
			ModRevision:    int64(i + 1),
			Version:        1,
		}
		resp.Kvs[i] = &backing[i]
	}
	return resp
}

func BenchmarkRangeResponseEncoding(b *testing.B) {
	codec := &passthroughCodecV2{}
	for _, tc := range []struct {
		rows      int
		valueSize int
	}{
		{rows: 100, valueSize: 0},
		{rows: 1000, valueSize: 2048},
		{rows: 10000, valueSize: 2048},
	} {
		b.Run(fmt.Sprintf("rows=%d/value=%d", tc.rows, tc.valueSize), func(b *testing.B) {
			resp := benchmarkRangeResponse(tc.rows, tc.valueSize)
			b.ReportAllocs()
			b.SetBytes(int64(resp.SizeVT()))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				bufs, err := codec.Marshal(resp)
				if err != nil {
					b.Fatal(err)
				}
				bufs.Free()
			}
		})
	}
}
