// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"fmt"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/mem"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
)

const directRangeBufconnSize = 256 << 20

type benchmarkChunkMessage struct {
	chunks [][]byte
	freed  *atomic.Int64
}

type benchmarkChunkCodec struct{}

func (*benchmarkChunkCodec) Name() string { return "proto" }

func (*benchmarkChunkCodec) Marshal(value any) (mem.BufferSlice, error) {
	if message, ok := value.(*benchmarkChunkMessage); ok {
		remaining := &atomic.Int64{}
		remaining.Store(int64(len(message.chunks)))
		result := make(mem.BufferSlice, 0, len(message.chunks))
		for _, chunk := range message.chunks {
			owned := chunk
			pool := &benchmarkChunkPool{release: func() {
				if remaining.Add(-1) == 0 && message.freed != nil {
					message.freed.Add(1)
				}
			}}
			result = append(result, mem.NewBuffer(&owned, pool))
		}
		return result, nil
	}
	message, ok := value.(proto.Message)
	if !ok {
		return nil, fmt.Errorf("want proto message, got %T", value)
	}
	size := proto.Size(message)
	if mem.IsBelowBufferPoolingThreshold(size) {
		encoded, err := proto.Marshal(message)
		if err != nil {
			return nil, err
		}
		return mem.BufferSlice{mem.SliceBuffer(encoded)}, nil
	}
	pool := mem.DefaultBufferPool()
	encoded := pool.Get(size)
	marshaled, err := proto.MarshalOptions{UseCachedSize: true}.MarshalAppend((*encoded)[:0], message)
	if err != nil {
		pool.Put(encoded)
		return nil, err
	}
	*encoded = marshaled
	return mem.BufferSlice{mem.NewBuffer(encoded, pool)}, nil
}

func (*benchmarkChunkCodec) Unmarshal(data mem.BufferSlice, value any) error {
	message, ok := value.(proto.Message)
	if !ok {
		return fmt.Errorf("want proto message, got %T", value)
	}
	return proto.Unmarshal(data.Materialize(), message)
}

type benchmarkChunkPool struct {
	once    sync.Once
	release func()
}

func (p *benchmarkChunkPool) Get(length int) *[]byte {
	value := make([]byte, length)
	return &value
}

func (p *benchmarkChunkPool) Put(value *[]byte) {
	*value = nil
	p.once.Do(p.release)
}

type benchmarkRangeTransportService struct {
	current *etcdserverpb.RangeResponse
	direct  *benchmarkChunkMessage
}

func benchmarkRangeTransportHandler(service any, ctx context.Context, decode func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
	request := new(etcdserverpb.RangeRequest)
	if err := decode(request); err != nil {
		return nil, err
	}
	impl := service.(*benchmarkRangeTransportService)
	return impl.current, nil
}

func benchmarkChunkTransportHandler(service any, ctx context.Context, decode func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
	request := new(etcdserverpb.RangeRequest)
	if err := decode(request); err != nil {
		return nil, err
	}
	impl := service.(*benchmarkRangeTransportService)
	return impl.direct, nil
}

var benchmarkRangeTransportDesc = grpc.ServiceDesc{
	ServiceName: "benchmark.RangeTransport",
	HandlerType: (*interface{})(nil),
	Methods: []grpc.MethodDesc{
		{MethodName: "Current", Handler: benchmarkRangeTransportHandler},
		{MethodName: "Direct", Handler: benchmarkChunkTransportHandler},
	},
}

func BenchmarkDirectRangeChunkBufconn(b *testing.B) {
	if os.Getenv("DOVETAIL_DIRECT_RANGE_BUFCONN_BENCH") != "1" {
		b.Skip("set DOVETAIL_DIRECT_RANGE_BUFCONN_BENCH=1 to run the 150 MiB transport benchmark")
	}

	response := benchmarkRangeResponse(150_000, 1024)
	wire, err := response.MarshalVT()
	if err != nil {
		b.Fatal(err)
	}
	chunks := make([][]byte, 0, (len(wire)+(1<<20)-1)/(1<<20))
	for len(wire) > 0 {
		size := 1 << 20
		if size > len(wire) {
			size = len(wire)
		}
		chunk := make([]byte, 1<<20)
		copy(chunk, wire[:size])
		chunks = append(chunks, chunk[:size])
		wire = wire[size:]
	}
	freed := &atomic.Int64{}
	service := &benchmarkRangeTransportService{
		current: response,
		direct:  &benchmarkChunkMessage{chunks: chunks, freed: freed},
	}
	codec := &benchmarkChunkCodec{}
	listener := bufconn.Listen(directRangeBufconnSize)
	server := grpc.NewServer(
		grpc.ForceServerCodecV2(codec),
		grpc.MaxSendMsgSize(directRangeBufconnSize),
		grpc.MaxRecvMsgSize(directRangeBufconnSize),
	)
	server.RegisterService(&benchmarkRangeTransportDesc, service)
	go func() { _ = server.Serve(listener) }()
	b.Cleanup(server.Stop)

	conn, err := grpc.NewClient("passthrough:///bufconn",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(
			grpc.ForceCodecV2(codec),
			grpc.MaxCallRecvMsgSize(directRangeBufconnSize),
			grpc.MaxCallSendMsgSize(directRangeBufconnSize),
		),
	)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = conn.Close() })

	for _, mode := range []string{"Current", "Direct"} {
		b.Run(mode, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				beforeFreed := freed.Load()
				var result etcdserverpb.RangeResponse
				if err := conn.Invoke(context.Background(), "/benchmark.RangeTransport/"+mode, &etcdserverpb.RangeRequest{}, &result); err != nil {
					b.Fatal(err)
				}
				if len(result.Kvs) != 150_000 {
					b.Fatalf("got %d KVs", len(result.Kvs))
				}
				if mode == "Direct" && freed.Load() != beforeFreed+1 {
					b.Fatalf("released %d direct responses, want %d", freed.Load(), beforeFreed+1)
				}
			}
		})
	}
	if freed.Load() == 0 {
		b.Fatal("direct chunks were not released")
	}
}
