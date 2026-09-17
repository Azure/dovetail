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
			for b.Loop() {
				bufs, err := codec.Marshal(resp)
				if err != nil {
					b.Fatal(err)
				}
				bufs.Free()
			}
		})
	}
}

func BenchmarkDirectRangeCarrier(b *testing.B) {
	for _, fixture := range []struct {
		rows      int
		valueSize int
	}{
		{rows: 1},
		{rows: 16},
		{rows: 128},
		{rows: 1000, valueSize: 2048},
	} {
		b.Run(fmt.Sprintf("rows=%d/value=%d", fixture.rows, fixture.valueSize), func(b *testing.B) {
			response := benchmarkRangeResponse(fixture.rows, fixture.valueSize)
			maximum := response.SizeVT()
			b.ReportAllocs()
			b.SetBytes(int64(maximum))
			for b.Loop() {
				carrier := &directRangeCarrier{maximum: maximum}
				carrier.start(response.Header)
				for _, value := range response.Kvs {
					if err := carrier.AppendDirectRangeKeyValue(value.Key, value.Value, value.CreateRevision, value.ModRevision, value.Version, value.Lease); err != nil {
						b.Fatal(err)
					}
				}
				metadata := &etcdserverpb.RangeResponse{Count: response.Count}
				chunks, logical, _, err := carrier.complete(metadata)
				if err != nil {
					b.Fatal(err)
				}
				if logical != maximum {
					b.Fatalf("encoded size = %d, want %d", logical, maximum)
				}
				for _, chunk := range chunks {
					recycleDirectRangeSlab(chunk)
				}
			}
		})
	}
}
