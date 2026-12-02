// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestRangeStreamContract(t *testing.T) {
	// The shared fixtures use fixed ports and cannot run in parallel.
	cli := mustSetup(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	client := pb.NewKVClient(cli.ActiveConnection())
	const prefix = "/range-stream/"
	keys := []string{prefix + "a", prefix + "a\x00", prefix + "a\xff"}
	for i := range 40 {
		keys = append(keys, fmt.Sprintf("%skey-%02d", prefix, i))
	}
	var revision int64
	for _, key := range keys {
		resp, err := client.Put(ctx, &pb.PutRequest{Key: []byte(key), Value: []byte("value:" + key)})
		require.NoError(t, err)
		revision = resp.Header.Revision
	}
	_, err := client.Put(ctx, &pb.PutRequest{Key: []byte(keys[0]), Value: []byte("updated")})
	require.NoError(t, err)

	tests := []struct {
		name       string
		req        *pb.RangeRequest
		count      int64
		keys       int
		more       bool
		multichunk bool
	}{
		{name: "exact", req: &pb.RangeRequest{Key: []byte(keys[0])}, count: 1, keys: 1},
		{name: "missing", req: &pb.RangeRequest{Key: []byte(prefix + "missing")}},
		{name: "empty range", req: &pb.RangeRequest{Key: []byte(prefix + "z"), RangeEnd: []byte("/range-stream0")}},
		{name: "prefix", req: &pb.RangeRequest{Key: []byte(prefix), RangeEnd: []byte("/range-stream0")}, count: 43, keys: 43, multichunk: true},
		{name: "all keys", req: &pb.RangeRequest{Key: []byte{0}, RangeEnd: []byte{0}}, count: 43, keys: 43, multichunk: true},
		{name: "open ended", req: &pb.RangeRequest{Key: []byte(keys[2]), RangeEnd: []byte{0}}, count: 41, keys: 41, multichunk: true},
		{name: "binary bounds", req: &pb.RangeRequest{Key: []byte(keys[0]), RangeEnd: []byte(keys[2])}, count: 2, keys: 2},
		{name: "limit one", req: &pb.RangeRequest{Key: []byte(prefix), RangeEnd: []byte("/range-stream0"), Limit: 1}, count: 43, keys: 1, more: true},
		{name: "limit across chunks", req: &pb.RangeRequest{Key: []byte(prefix), RangeEnd: []byte("/range-stream0"), Limit: 25}, count: 43, keys: 25, more: true, multichunk: true},
		{name: "limit exact", req: &pb.RangeRequest{Key: []byte(prefix), RangeEnd: []byte("/range-stream0"), Limit: 43}, count: 43, keys: 43, multichunk: true},
		{name: "limit above total", req: &pb.RangeRequest{Key: []byte(prefix), RangeEnd: []byte("/range-stream0"), Limit: 44}, count: 43, keys: 43, multichunk: true},
		{name: "keys only", req: &pb.RangeRequest{Key: []byte(prefix), RangeEnd: []byte("/range-stream0"), KeysOnly: true}, count: 43, keys: 43, multichunk: true},
		{name: "count only", req: &pb.RangeRequest{Key: []byte(prefix), RangeEnd: []byte("/range-stream0"), CountOnly: true}, count: 43},
		{name: "historical", req: &pb.RangeRequest{Key: []byte(keys[0]), Revision: revision}, count: 1, keys: 1},
		{name: "explicit key order and serializable", req: &pb.RangeRequest{Key: []byte(prefix), RangeEnd: []byte("/range-stream0"), SortOrder: pb.RangeRequest_ASCEND, Serializable: true}, count: 43, keys: 43, multichunk: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			want, err := client.Range(ctx, tt.req)
			require.NoError(t, err)
			got, chunks := collectRangeStream(t, ctx, client, tt.req)
			require.NotZero(t, got.Header.GetClusterId())
			require.NotZero(t, got.Header.GetMemberId())
			// With multiple endpoints, Range and RangeStream may land on different members.
			require.Equal(t, want.Header.GetRevision(), got.Header.GetRevision())
			require.Equal(t, tt.count, got.Count)
			require.Equal(t, tt.more, got.More)
			require.Len(t, got.Kvs, tt.keys)
			if tt.multichunk {
				require.Greater(t, chunks, 1)
			}
			want.Header, got.Header = nil, nil
			require.True(t, proto.Equal(want, got), "unary and streamed results differ")
		})
	}
	t.Run("SDK GetStream", func(t *testing.T) {
		streamCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		parts, err := cli.GetStream(streamCtx, prefix, clientv3.WithPrefix())
		require.NoError(t, err)
		result := &pb.RangeResponse{}
		var streamErr error
		for part := range parts {
			if err := part.Err(); err != nil {
				streamErr = err
				continue
			}
			proto.Merge(result, part.RangeResponse)
		}
		require.NoError(t, streamErr)
		require.NotNil(t, result.Header)
		require.EqualValues(t, len(keys), result.Count)
		require.Len(t, result.Kvs, len(keys))
	})

	t.Run("cross instance read", func(t *testing.T) {
		endpoints := cli.Endpoints()
		if len(endpoints) < 2 {
			t.Skip("requires `DOVETAIL_INSTANCES=2`")
		}
		writerConn, err := cli.Dial(endpoints[0])
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, writerConn.Close()) })
		readerConn, err := cli.Dial(endpoints[1])
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, readerConn.Close()) })
		key := []byte("/cross-instance-key")
		write, err := pb.NewKVClient(writerConn).Put(ctx, &pb.PutRequest{Key: key, Value: []byte("written on another endpoint")})
		require.NoError(t, err)
		writeEndpoint, err := pb.NewKVClient(writerConn).Range(ctx, &pb.RangeRequest{Key: key})
		require.NoError(t, err)
		result, _ := collectRangeStream(t, ctx, pb.NewKVClient(readerConn), &pb.RangeRequest{Key: key})
		require.Len(t, result.Kvs, 1)
		require.Equal(t, write.Header.Revision, result.Kvs[0].ModRevision)
		require.NotEqual(t, writeEndpoint.Header.MemberId, result.Header.MemberId)
	})

	for _, tt := range []struct {
		name string
		req  *pb.RangeRequest
		code codes.Code
		err  error
	}{
		{name: "empty key", req: &pb.RangeRequest{}, code: codes.InvalidArgument, err: rpctypes.ErrGRPCEmptyKey},
		{name: "invalid order", req: &pb.RangeRequest{Key: []byte(prefix), SortOrder: 20}, code: codes.InvalidArgument, err: rpctypes.ErrGRPCInvalidSortOption},
		{name: "invalid target", req: &pb.RangeRequest{Key: []byte(prefix), SortTarget: 20}, code: codes.InvalidArgument, err: rpctypes.ErrGRPCInvalidSortOption},
		{name: "descending", req: &pb.RangeRequest{Key: []byte(prefix), SortOrder: pb.RangeRequest_DESCEND}, code: codes.Unimplemented},
		{name: "value ordering", req: &pb.RangeRequest{Key: []byte(prefix), SortOrder: pb.RangeRequest_ASCEND, SortTarget: pb.RangeRequest_VALUE}, code: codes.Unimplemented},
		{name: "mod filter", req: &pb.RangeRequest{Key: []byte(prefix), MinModRevision: 1}, code: codes.Unimplemented},
		{name: "create filter", req: &pb.RangeRequest{Key: []byte(prefix), MaxCreateRevision: 1}, code: codes.Unimplemented},
		{name: "future", req: &pb.RangeRequest{Key: []byte(keys[0]), Revision: revision + 100}, code: codes.OutOfRange, err: rpctypes.ErrGRPCFutureRev},
	} {
		t.Run(tt.name, func(t *testing.T) {
			stream, err := client.RangeStream(ctx, tt.req)
			if err == nil {
				var chunk *pb.RangeStreamResponse
				chunk, err = stream.Recv()
				require.Nil(t, chunk)
			}
			require.Equal(t, tt.code, status.Code(err), "%v", err)
			if tt.err != nil {
				require.Equal(t, status.Convert(tt.err).Message(), status.Convert(err).Message())
			}
		})
	}
}

func TestRangeStreamAggregateExceedsMessageLimit(t *testing.T) {
	cli := mustSetup(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	client := pb.NewKVClient(cli.ActiveConnection())
	const count, valueSize, receiveLimit = 80, 48 << 10, 2 << 20
	value := []byte(strings.Repeat("v", valueSize))
	for i := range count {
		_, err := client.Put(ctx, &pb.PutRequest{Key: fmt.Appendf(nil, "/large/%03d", i), Value: value})
		require.NoError(t, err)
	}
	req := &pb.RangeRequest{Key: []byte("/large/"), RangeEnd: []byte("/large0")}
	_, err := client.Range(ctx, req, grpc.MaxCallRecvMsgSize(receiveLimit))
	require.Equal(t, codes.ResourceExhausted, status.Code(err), "%v", err)
	result, chunks := collectRangeStream(t, ctx, client, req, grpc.MaxCallRecvMsgSize(receiveLimit))
	require.Greater(t, chunks, 1)
	require.EqualValues(t, count, result.Count)
	require.Len(t, result.Kvs, count)
	for i, kv := range result.Kvs {
		require.Equal(t, fmt.Sprintf("/large/%03d", i), string(kv.Key))
		require.Equal(t, value, kv.Value)
	}
}

func TestRangeStreamProgressWithStalledReaders(t *testing.T) {
	cli := mustSetup(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	endpoint := cli.Endpoints()[0]
	probeConn, err := cli.Dial(endpoint)
	require.NoError(t, err)
	defer probeConn.Close()
	probe := pb.NewKVClient(probeConn)

	var slowConn *grpc.ClientConn
	if testMTLSEnabled() && len(cli.Endpoints()) > 1 {
		// Reuse the fixture's TLS credentials. The large result below also
		// exceeds grpc-go's adaptive flow-control window on this connection.
		slowConn, err = cli.Dial(endpoint)
	} else {
		slowConn, err = grpc.NewClient(endpoint, grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithStaticStreamWindowSize(64<<10), grpc.WithStaticConnWindowSize(64<<10))
	}
	require.NoError(t, err)
	defer slowConn.Close()
	slow := pb.NewKVClient(slowConn)

	// Each result is 24 MiB. Keep writes below etcd's per-request limit.
	const keys, valueSize, writeBatch, stalled = 384, 64 << 10, 12, 32
	value := []byte(strings.Repeat("v", valueSize))
	for start := 0; start < keys; start += writeBatch {
		ops := make([]*pb.RequestOp, 0, writeBatch)
		for i := start; i < start+writeBatch; i++ {
			ops = append(ops, &pb.RequestOp{Request: &pb.RequestOp_RequestPut{
				RequestPut: &pb.PutRequest{Key: fmt.Appendf(nil, "/range-stream-stalled/%03d", i), Value: value},
			}})
		}
		_, err := probe.Txn(ctx, &pb.TxnRequest{Success: ops})
		require.NoError(t, err)
	}
	point := &pb.RangeRequest{Key: []byte("/range-stream-probe")}
	_, err = probe.Put(ctx, &pb.PutRequest{Key: point.Key, Value: []byte("healthy")})
	require.NoError(t, err)
	want, err := probe.Range(ctx, point)
	require.NoError(t, err)
	require.Len(t, want.Kvs, 1)

	stalledCtx, stopStalled := context.WithCancel(ctx)
	defer stopStalled()
	request := &pb.RangeRequest{Key: []byte("/range-stream-stalled/"), RangeEnd: []byte("/range-stream-stalled0")}
	for i := range stalled {
		stream, err := slow.RangeStream(stalledCtx, request)
		require.NoError(t, err, "open slow stream %d", i)
		first, err := stream.Recv()
		require.NoError(t, err, "receive first chunk of slow stream %d", i)
		require.NotEmpty(t, first.GetRangeResponse().GetKvs())
		require.Nil(t, first.GetRangeResponse().GetHeader(), "slow stream must have remaining data")
		// Leave the call open without consuming any further flow-control credit.
	}

	// The deadline bounds the test only. On the same server but a different
	// connection, this read must complete before we cancel the 32 slow calls.
	probeCtx, stopProbe := context.WithTimeout(ctx, 5*time.Second)
	defer stopProbe()
	got, _ := collectRangeStream(t, probeCtx, probe, point)
	require.True(t, proto.Equal(want, got), "point stream must match unary Range")
}

func TestRangeStreamCompactionAfterPartialDelivery(t *testing.T) {
	cli := mustSetup(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	client := pb.NewKVClient(cli.ActiveConnection())
	// The result exceeds gRPC's available send quota while the client is
	// paused. That leaves unread pages after receiving the first chunk.
	value := []byte(strings.Repeat("v", 48<<10))
	for i := range 200 {
		_, err := client.Put(ctx, &pb.PutRequest{Key: fmt.Appendf(nil, "/compact-stream/%03d", i), Value: value})
		require.NoError(t, err)
	}
	request := &pb.RangeRequest{Key: []byte("/compact-stream/"), RangeEnd: []byte("/compact-stream0")}
	t.Run("writes after first chunk are not visible", func(t *testing.T) {
		streamCtx, stop := context.WithCancel(ctx)
		defer stop()
		stream, err := client.RangeStream(streamCtx, request)
		require.NoError(t, err)
		first, err := stream.Recv()
		require.NoError(t, err)
		require.NotEmpty(t, first.GetRangeResponse().GetKvs())
		require.Nil(t, first.GetRangeResponse().GetHeader())
		key := []byte("/compact-stream/199")
		write, err := client.Put(ctx, &pb.PutRequest{Key: key, Value: []byte("replacement")})
		require.NoError(t, err)
		var found, finalized bool
		for {
			chunk, err := stream.Recv()
			if errors.Is(err, io.EOF) {
				break
			}
			require.NoError(t, err)
			resp := chunk.GetRangeResponse()
			for _, kv := range resp.Kvs {
				if string(kv.Key) == string(key) {
					require.False(t, found)
					require.Equal(t, value, kv.Value)
					found = true
				}
			}
			if resp.Header != nil {
				require.Less(t, resp.Header.Revision, write.Header.Revision)
				require.EqualValues(t, 200, resp.Count)
				finalized = true
			}
		}
		require.True(t, found)
		require.True(t, finalized)
	})

	stream, err := client.RangeStream(ctx, request)
	require.NoError(t, err)
	first, err := stream.Recv()
	require.NoError(t, err)
	require.NotEmpty(t, first.GetRangeResponse().GetKvs())
	require.Nil(t, first.GetRangeResponse().GetHeader())

	write, err := client.Put(ctx, &pb.PutRequest{Key: []byte("/next-revision"), Value: []byte("v")})
	require.NoError(t, err)
	// A load-balanced Compact can land on a Dovetail follower that has not
	// yet observed this just-committed revision. Retry only that transient
	// condition; the stream stays paused and pinned throughout.
	compactCtx, stopCompact := context.WithTimeout(ctx, 5*time.Second)
	defer stopCompact()
	for {
		_, err := client.Compact(compactCtx, &pb.CompactionRequest{Revision: write.Header.Revision, Physical: true})
		if !errors.Is(err, rpctypes.ErrGRPCFutureRev) {
			require.NoError(t, err)
			break
		}
		select {
		case <-compactCtx.Done():
			t.Fatal(compactCtx.Err())
		case <-time.After(25 * time.Millisecond):
		}
	}
	for {
		chunk, err := stream.Recv()
		if err != nil {
			require.Equal(t, status.Convert(rpctypes.ErrGRPCCompacted), status.Convert(err))
			break
		}
		require.Nil(t, chunk.GetRangeResponse().GetHeader(), "partially compacted stream must not report success")
	}
}

func collectRangeStream(t *testing.T, ctx context.Context, client pb.KVClient, req *pb.RangeRequest, opts ...grpc.CallOption) (*pb.RangeResponse, int) {
	t.Helper()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stream, err := client.RangeStream(ctx, req, opts...)
	require.NoError(t, err)
	merged := &pb.RangeResponse{}
	chunks := 0
	for {
		chunk, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		require.NoError(t, err)
		require.Nil(t, merged.Header, "received a chunk after final metadata")
		resp := chunk.GetRangeResponse()
		require.NotNil(t, resp)
		if resp.Header == nil {
			require.Zero(t, resp.Count)
			require.False(t, resp.More)
		}
		proto.Merge(merged, resp)
		chunks++
	}
	require.NotNil(t, merged.Header)
	return merged, chunks
}
