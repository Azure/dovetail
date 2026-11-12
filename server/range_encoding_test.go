// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sync/semaphore"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/encoding"
	"google.golang.org/grpc/encoding/gzip"
	"google.golang.org/grpc/mem"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/backend/postgres"
	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
	"github.com/Azure/dovetail/proto/etcd/mvccpb"
)

func TestValidateRangeEncodingOptions(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		opts    Options
		wantErr string
	}{
		{name: "disabled"},
		{name: "enabled", opts: Options{MaxRangeResponseBytes: 2048, RangeMaxInflight: 2, LatestDirectRangeMaxInflight: 2, LatestDirectRangeEncodedBudgetBytes: 4096}},
		{name: "negative lifecycle", opts: Options{LatestDirectRangeMaxInflight: -1}, wantErr: "cannot be negative"},
		{name: "only lifecycle", opts: Options{LatestDirectRangeMaxInflight: 1}, wantErr: "enabled together"},
		{name: "only budget", opts: Options{LatestDirectRangeEncodedBudgetBytes: 1}, wantErr: "enabled together"},
		{name: "missing response limit", opts: Options{RangeMaxInflight: 1, LatestDirectRangeMaxInflight: 1, LatestDirectRangeEncodedBudgetBytes: 1}, wantErr: "MaxRangeResponseBytes"},
		{name: "response limit above grpc maximum", opts: Options{MaxRangeResponseBytes: math.MaxInt32 + 1, RangeMaxInflight: 1, LatestDirectRangeMaxInflight: 1, LatestDirectRangeEncodedBudgetBytes: math.MaxInt32 + 1}, wantErr: "at most"},
		{name: "missing materialization limit", opts: Options{MaxRangeResponseBytes: 1, LatestDirectRangeMaxInflight: 1, LatestDirectRangeEncodedBudgetBytes: 1}, wantErr: "RangeMaxInflight"},
		{name: "lifecycle below materialization", opts: Options{MaxRangeResponseBytes: 1, RangeMaxInflight: 2, LatestDirectRangeMaxInflight: 1, LatestDirectRangeEncodedBudgetBytes: 1}, wantErr: "must be at least RangeMaxInflight"},
		{name: "budget below response limit", opts: Options{MaxRangeResponseBytes: 2, RangeMaxInflight: 1, LatestDirectRangeMaxInflight: 1, LatestDirectRangeEncodedBudgetBytes: 1}, wantErr: "rounded reservation"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			err := validateRangeEncodingOptions(&tt.opts)
			if tt.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tt.wantErr)
		})
	}
}

func TestDirectRangeEncodedReservation(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		maximum int64
		want    int64
	}{
		{maximum: 1, want: 4 << 10},
		{maximum: 4 << 10, want: 4 << 10},
		{maximum: (4 << 10) + 1, want: (4 << 10) + (1 << 20)},
		{maximum: (4 << 10) + (1 << 20), want: (4 << 10) + (1 << 20)},
		{maximum: (4 << 10) + (1 << 20) + 1, want: (4 << 10) + (2 << 20)},
	} {
		got, err := directRangeEncodedReservation(tt.maximum)
		require.NoError(t, err)
		require.Equal(t, tt.want, got)
	}
}

func TestCloneDirectRangeKeyValue(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name      string
		key       []byte
		value     []byte
		wantKey   []byte
		wantValue []byte
	}{
		{name: "nil"},
		{name: "empty", key: []byte{}, value: []byte{}, wantValue: []byte{}},
		{name: "owned bytes", key: []byte("key"), value: []byte("value"), wantKey: []byte("key"), wantValue: []byte("value")},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			original := &mvccpb.KeyValue{Key: test.key, Value: test.value, CreateRevision: 1, ModRevision: 2, Version: 3, Lease: 4}
			cloned := cloneDirectRangeKeyValue(original)
			clear(original.Key)
			clear(original.Value)
			require.Equal(t, &mvccpb.KeyValue{
				Key: test.wantKey, Value: test.wantValue, CreateRevision: 1, ModRevision: 2, Version: 3, Lease: 4,
			}, cloned)
		})
	}
}

func TestDirectRangeCarrierMatchesTypedEncoding(t *testing.T) {
	t.Parallel()
	resp := &etcdserverpb.RangeResponse{
		Header: &etcdserverpb.ResponseHeader{ClusterId: 1, MemberId: 2, Revision: 3, RaftTerm: 4},
		Kvs: []*mvccpb.KeyValue{
			{Key: []byte("a"), Value: make([]byte, 2048), CreateRevision: -1, ModRevision: 8, Version: 9, Lease: -2},
			{Key: []byte("b"), Value: []byte{}},
		},
		More:  true,
		Count: 7,
	}
	want, err := resp.MarshalVT()
	require.NoError(t, err)
	carrier := &directRangeCarrier{maximum: len(want)}
	carrier.start(resp.Header)
	for _, kv := range resp.Kvs {
		require.NoError(t, carrier.AppendDirectRangeKeyValue(kv.Key, kv.Value, kv.CreateRevision, kv.ModRevision, kv.Version, kv.Lease))
	}
	metadata := &etcdserverpb.RangeResponse{Header: resp.Header, More: resp.More, Count: resp.Count}
	chunks, logical, chunked, err := carrier.complete(metadata)
	require.NoError(t, err)
	require.True(t, chunked)
	require.Equal(t, len(want), logical)
	var got []byte
	for _, chunk := range chunks {
		got = append(got, chunk...)
	}
	require.Equal(t, want, got)
}

func TestDirectRangeCarrierSizeAccounting(t *testing.T) {
	t.Parallel()
	boundary := benchmarkRangeResponse(1, 0)
	boundary.Count = 0
	boundary.Header.ProtoReflect().SetUnknown([]byte{0x28, 0x01})
	for mem.IsBelowBufferPoolingThreshold(boundary.SizeVT()) {
		boundary.Kvs[0].Value = append(boundary.Kvs[0].Value, 0)
	}
	boundaryValueSize := len(boundary.Kvs[0].Value)
	for _, fixture := range []struct {
		rows      int
		valueSize int
	}{
		{rows: 0},
		{rows: 1},
		{rows: 1, valueSize: boundaryValueSize - 2},
		{rows: 1, valueSize: boundaryValueSize - 1},
		{rows: 1, valueSize: boundaryValueSize},
		{rows: 16},
		{rows: 128},
		{rows: 8, valueSize: 127},
		{rows: 8, valueSize: 128},
		{rows: 2, valueSize: 16383},
		{rows: 2, valueSize: 16384},
	} {
		t.Run(fmt.Sprintf("rows=%d/value=%d", fixture.rows, fixture.valueSize), func(t *testing.T) {
			t.Parallel()
			expected := benchmarkRangeResponse(fixture.rows, fixture.valueSize)
			expected.More = true
			expected.Header.ProtoReflect().SetUnknown([]byte{0x28, 0x01})
			want, err := expected.MarshalVT()
			require.NoError(t, err)
			for _, maximum := range []int{len(want), len(want) - 1} {
				carrier := &directRangeCarrier{maximum: maximum}
				defer carrier.discard()
				carrier.start(expected.Header)
				probe := &etcdserverpb.RangeResponse{Header: expected.Header}
				var appendErr error
				for _, value := range expected.Kvs {
					appendErr = carrier.AppendDirectRangeKeyValue(value.Key, value.Value, value.CreateRevision, value.ModRevision, value.Version, value.Lease)
					if appendErr != nil {
						break
					}
					probe.Kvs = append(probe.Kvs, value)
					require.Equal(t, !mem.IsBelowBufferPoolingThreshold(probe.SizeVT()), len(carrier.writer.chunks) > 0)
				}
				if appendErr != nil {
					require.Less(t, maximum, len(want))
					require.ErrorIs(t, appendErr, errDirectRangeResponseTooLarge)
					continue
				}
				response := &etcdserverpb.RangeResponse{Count: expected.Count, More: expected.More}
				chunks, logical, chunked, err := carrier.complete(response)
				if maximum < len(want) {
					require.ErrorIs(t, err, errDirectRangeResponseTooLarge)
					continue
				}
				require.NoError(t, err)
				require.Equal(t, len(want), logical)
				require.Equal(t, !mem.IsBelowBufferPoolingThreshold(len(want)), chunked)
				if chunked {
					require.Equal(t, want, bytes.Join(chunks, nil))
					for _, chunk := range chunks {
						recycleDirectRangeSlab(chunk)
					}
				} else {
					got, err := response.MarshalVT()
					require.NoError(t, err)
					require.Equal(t, want, got)
				}
			}
		})
	}
}

func TestDirectRangeCarrierCopiesThresholdRowDirectlyIntoChunks(t *testing.T) {
	t.Parallel()

	value := bytes.Repeat([]byte{0x5a}, 2<<20)
	carrier := &directRangeCarrier{maximum: 3 << 20}
	carrier.start(&etcdserverpb.ResponseHeader{})
	require.NoError(t, carrier.AppendDirectRangeKeyValue([]byte("key"), value, 1, 2, 3, 4))
	require.Empty(t, carrier.staged)
	require.NotEmpty(t, carrier.writer.chunks)

	clear(value)
	resp := &etcdserverpb.RangeResponse{More: true, Count: 1}
	chunks, _, chunked, err := carrier.complete(resp)
	require.NoError(t, err)
	require.True(t, chunked)

	encoded := make([]byte, 0, resp.SizeVT()+(2<<20))
	for _, chunk := range chunks {
		encoded = append(encoded, chunk...)
	}
	var got etcdserverpb.RangeResponse
	require.NoError(t, got.UnmarshalVT(encoded))
	require.Len(t, got.Kvs, 1)
	require.Equal(t, bytes.Repeat([]byte{0x5a}, 2<<20), got.Kvs[0].Value)
}

func TestManagedPreEncodedMessageOwnership(t *testing.T) {
	t.Parallel()

	var byteReleases, lifecycleReleases int
	message := &managedPreEncodedMessage{
		response: &etcdserverpb.RangeResponse{},
		chunks:   [][]byte{make([]byte, 2048)},
		byteRelease: func() {
			byteReleases++
		},
		lifecycleRelease: func() {
			lifecycleReleases++
		},
	}

	encoded, err := (&passthroughCodecV2{}).Marshal(message)
	require.NoError(t, err)
	require.Equal(t, 1, lifecycleReleases)
	require.Zero(t, byteReleases)
	require.NotNil(t, message.response)
	require.Nil(t, message.chunks)
	require.Nil(t, message.byteRelease)
	require.Nil(t, message.lifecycleRelease)

	encoded.Ref()
	encoded.Free()
	require.Zero(t, byteReleases)
	encoded.Free()
	require.Equal(t, 1, byteReleases)

	_, err = (&passthroughCodecV2{}).Marshal(message)
	require.ErrorContains(t, err, "already been marshaled")
}

func TestManagedPreEncodedMessageMatchesProtobuf(t *testing.T) {
	t.Parallel()

	resp := largeRangeResponse()
	resp.ProtoReflect().SetUnknown([]byte{0x28, 0x01})
	want, err := proto.Marshal(resp)
	require.NoError(t, err)
	encoded := make([]byte, resp.SizeVT())
	n, err := resp.MarshalToVT(encoded)
	require.NoError(t, err)
	require.Equal(t, len(encoded), n)

	message := &managedPreEncodedMessage{
		response: resp,
		chunks:   [][]byte{encoded},
	}
	buffers, err := (&passthroughCodecV2{}).Marshal(message)
	require.NoError(t, err)
	require.Equal(t, want, buffers.Materialize())
	require.Same(t, resp, message.response)
	buffers.Free()
}

func TestManagedPreEncodedMessageRejectsSmallBuffer(t *testing.T) {
	t.Parallel()

	var byteReleases, lifecycleReleases int
	message := &managedPreEncodedMessage{
		response: &etcdserverpb.RangeResponse{},
		chunks:   [][]byte{make([]byte, 1)},
		byteRelease: func() {
			byteReleases++
		},
		lifecycleRelease: func() {
			lifecycleReleases++
		},
	}

	_, err := (&passthroughCodecV2{}).Marshal(message)
	require.ErrorContains(t, err, "below the gRPC buffer pooling threshold")
	require.Equal(t, 1, byteReleases)
	require.Equal(t, 1, lifecycleReleases)
}

func TestManagedPreEncodedMessageReleasesPartialConstruction(t *testing.T) {
	t.Parallel()

	var byteReleases, lifecycleReleases int
	message := &managedPreEncodedMessage{
		response: &etcdserverpb.RangeResponse{},
		chunks: [][]byte{
			make([]byte, 2048),
			make([]byte, 1),
		},
		byteRelease: func() {
			byteReleases++
		},
		lifecycleRelease: func() {
			lifecycleReleases++
		},
	}

	_, err := (&passthroughCodecV2{}).Marshal(message)
	require.ErrorContains(t, err, "below the gRPC buffer pooling threshold")
	require.Equal(t, 1, byteReleases)
	require.Equal(t, 1, lifecycleReleases)
}

func TestRangeEncodingInterceptorEncodesEligibleResponse(t *testing.T) {
	t.Parallel()

	resp := largeRangeResponse()
	s := encodingTestServer(resp.SizeVT())
	handler := carrierResponseHandler(resp)

	result, err := s.rangeEncodingUnaryInterceptor(context.Background(), eligibleRangeRequest(), rangeUnaryInfo(), handler)
	require.NoError(t, err)
	wrapper, ok := result.(*managedPreEncodedMessage)
	require.True(t, ok)
	require.Len(t, s.rangeLifecycleSem, 1)
	reservation, err := directRangeEncodedReservation(s.opts.MaxRangeResponseBytes)
	require.NoError(t, err)
	require.False(t, s.rangeEncodedSem.TryAcquire(reservation))

	encoded, err := (&passthroughCodecV2{}).Marshal(wrapper)
	require.NoError(t, err)
	require.Empty(t, s.rangeLifecycleSem)
	encoded.Free()
	require.True(t, s.rangeEncodedSem.TryAcquire(reservation))
	s.rangeEncodedSem.Release(reservation)
	require.Zero(t, s.rangeEncodingMetrics.lifecycleActive.Load())
	require.Zero(t, s.rangeEncodingMetrics.publishedBytes.Load())
}

func TestRangeEncodingInterceptorWaitIsCancelable(t *testing.T) {
	t.Parallel()

	resp := largeRangeResponse()
	s := encodingTestServer(resp.SizeVT())
	reservation, err := directRangeEncodedReservation(s.opts.MaxRangeResponseBytes)
	require.NoError(t, err)
	require.NoError(t, s.rangeEncodedSem.Acquire(context.Background(), reservation))
	defer s.rangeEncodedSem.Release(reservation)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	result, err := s.rangeEncodingUnaryInterceptor(ctx, eligibleRangeRequest(), rangeUnaryInfo(), carrierResponseHandler(resp))
	require.Nil(t, result)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Empty(t, s.rangeLifecycleSem)
	require.Equal(t, uint64(1), s.rangeEncodingMetrics.cancellations.Load())
	require.Zero(t, s.rangeEncodingMetrics.lifecycleActive.Load())
	require.Zero(t, s.rangeEncodingMetrics.encodedWaiters.Load())
}

func TestRangeEncodingInterceptorSmallResponsePreservesTypedResult(t *testing.T) {
	t.Parallel()

	resp := &etcdserverpb.RangeResponse{}
	s := encodingTestServer(2048)
	result, err := s.rangeEncodingUnaryInterceptor(context.Background(), eligibleRangeRequest(), rangeUnaryInfo(), carrierResponseHandler(resp))
	require.NoError(t, err)
	_, ok := result.(*etcdserverpb.RangeResponse)
	require.True(t, ok)
	require.LessOrEqual(t, result.(*etcdserverpb.RangeResponse).SizeVT(), 1024)
	require.Empty(t, s.rangeLifecycleSem)
}

func TestRangeEncodingInterceptorLifecycleWaitIsCancelable(t *testing.T) {
	t.Parallel()

	s := encodingTestServer(2048)
	s.rangeLifecycleSem <- struct{}{}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	called := false

	result, err := s.rangeEncodingUnaryInterceptor(ctx, eligibleRangeRequest(), rangeUnaryInfo(), func(context.Context, any) (any, error) {
		called = true
		return nil, nil
	})
	require.Nil(t, result)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.False(t, called)
	require.Equal(t, uint64(1), s.rangeEncodingMetrics.cancellations.Load())
	require.Zero(t, s.rangeEncodingMetrics.lifecycleWaiters.Load())
	<-s.rangeLifecycleSem
}

func TestRangeEncodingInterceptorForcesIdentityResponse(t *testing.T) {
	resp := largeRangeResponse()
	s := encodingTestServer(resp.SizeVT())
	grpcServer := grpc.NewServer(grpc.ChainUnaryInterceptor(s.rangeEncodingUnaryInterceptor))
	etcdserverpb.RegisterKVServer(grpcServer, &rangeResponseServer{resp: resp})
	lis := bufconn.Listen(4 * 1024 * 1024)
	serveDone := make(chan struct{})
	go func() {
		defer close(serveDone)
		require.NoError(t, grpcServer.Serve(lis))
	}()
	t.Cleanup(func() {
		grpcServer.Stop()
		<-serveDone
	})

	conn, err := grpc.NewClient(
		"passthrough:///bufconn",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })

	// Use the real compressor path here rather than the unit-test hook. grpc-go
	// would normally mirror the request compressor onto the response.
	s.rangeSetIdentityCompressor = nil
	var header metadata.MD
	got, err := etcdserverpb.NewKVClient(conn).Range(
		context.Background(),
		eligibleRangeRequest(),
		grpc.UseCompressor(gzip.Name),
		grpc.Header(&header),
	)
	require.NoError(t, err)
	require.Equal(t, resp.Kvs[0].Value, got.Kvs[0].Value)
	require.Empty(t, header.Get("grpc-encoding"))
	require.Eventually(t, func() bool {
		if !s.rangeEncodedSem.TryAcquire(int64(resp.SizeVT())) {
			return false
		}
		s.rangeEncodedSem.Release(int64(resp.SizeVT()))
		return true
	}, time.Second, 10*time.Millisecond)
}

func TestRangeEncodingInterceptorIgnoresCustomContentSubtype(t *testing.T) {
	resp := largeRangeResponse()
	s := encodingTestServer(resp.SizeVT())
	grpcServer := grpc.NewServer(
		grpc.ForceServerCodecV2(&passthroughCodecV2{}),
		grpc.ChainUnaryInterceptor(s.rangeEncodingUnaryInterceptor),
	)
	etcdserverpb.RegisterKVServer(grpcServer, &rangeResponseServer{resp: resp})
	lis := bufconn.Listen(4 * 1024 * 1024)
	serveDone := make(chan struct{})
	go func() {
		defer close(serveDone)
		require.NoError(t, grpcServer.Serve(lis))
	}()
	t.Cleanup(func() {
		grpcServer.Stop()
		<-serveDone
	})

	conn, err := grpc.NewClient(
		"passthrough:///bufconn",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })

	s.rangeSetIdentityCompressor = nil
	got, err := etcdserverpb.NewKVClient(conn).Range(
		context.Background(),
		eligibleRangeRequest(),
		grpc.ForceCodecV2(&namedPassthroughCodec{name: "unknown"}),
	)
	require.NoError(t, err)
	require.Equal(t, resp.Kvs[0].Value, got.Kvs[0].Value)
}

func TestRangeEncodingInterceptorReleasesBudgetOnCanceledTransport(t *testing.T) {
	resp := &etcdserverpb.RangeResponse{
		Kvs: []*mvccpb.KeyValue{{Key: []byte("key"), Value: make([]byte, 2<<20)}},
	}
	s := encodingTestServer(resp.SizeVT())
	s.rangeSetIdentityCompressor = nil
	grpcServer := grpc.NewServer(
		grpc.ForceServerCodecV2(&passthroughCodecV2{}),
		grpc.ChainUnaryInterceptor(s.rangeEncodingUnaryInterceptor),
	)
	entered := make(chan struct{})
	etcdserverpb.RegisterKVServer(grpcServer, &signalingRangeResponseServer{resp: resp, entered: entered})
	lis := bufconn.Listen(64 * 1024)
	serveDone := make(chan struct{})
	go func() {
		defer close(serveDone)
		require.NoError(t, grpcServer.Serve(lis))
	}()
	t.Cleanup(func() {
		grpcServer.Stop()
		<-serveDone
	})

	conn, err := grpc.NewClient(
		"passthrough:///bufconn",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })

	ctx, cancel := context.WithCancel(context.Background())
	callDone := make(chan error, 1)
	go func() {
		_, callErr := etcdserverpb.NewKVClient(conn).Range(ctx, eligibleRangeRequest())
		callDone <- callErr
	}()
	<-entered
	cancel()
	require.Error(t, <-callDone)
	require.Eventually(t, func() bool {
		return s.rangeEncodingMetrics.publishedBytes.Load() == 0 && s.rangeEncodingMetrics.lifecycleActive.Load() == 0
	}, time.Second, time.Millisecond)
}

type namedPassthroughCodec struct {
	name string
}

func (c *namedPassthroughCodec) Marshal(v any) (mem.BufferSlice, error) {
	return (&passthroughCodecV2{}).Marshal(v)
}

func (c *namedPassthroughCodec) Unmarshal(data mem.BufferSlice, v any) error {
	return (&passthroughCodecV2{}).Unmarshal(data, v)
}

func (c *namedPassthroughCodec) Name() string {
	return c.name
}

var _ encoding.CodecV2 = (*namedPassthroughCodec)(nil)

func largeRangeResponse() *etcdserverpb.RangeResponse {
	return &etcdserverpb.RangeResponse{
		Header: &etcdserverpb.ResponseHeader{},
		Kvs:    []*mvccpb.KeyValue{{Key: []byte("key"), Value: make([]byte, 2048)}},
	}
}

func encodingTestServer(budget int) *Server {
	reservation, err := directRangeEncodedReservation(int64(budget))
	if err != nil {
		panic(err)
	}
	return &Server{
		opts:                       &Options{MaxRangeResponseBytes: int64(budget)},
		store:                      &Store{backend: &postgres.Backend{}},
		rangeLifecycleSem:          make(chan struct{}, 1),
		rangeEncodedSem:            semaphore.NewWeighted(reservation),
		rangeSetIdentityCompressor: func(context.Context) error { return nil },
	}
}

func TestRangeEncodingZeroPrefixWire(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		revision int64
		loadErr  error
		code     codes.Code
	}{
		{"empty latest", 0, nil, codes.OK},
		{"metadata failure", 0, errors.New("metadata unavailable"), codes.Unavailable},
		{"future revision", 1, nil, codes.OutOfRange},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s := encodingTestServer(4096)
			s.rangeSetIdentityCompressor = nil
			reservation, err := directRangeEncodedReservation(s.opts.MaxRangeResponseBytes)
			require.NoError(t, err)
			var loads atomic.Int64
			observed := make(chan bool, 1)
			o, err := NewRevisionObserver(readDiscoveryFunc(func(ctx context.Context) (backend.RevisionDiscovery, error) {
				loads.Add(1)
				// The barrier load runs while the request holds its admission. Loads are
				// shared across concurrent readers, so they run on the observer's context
				// rather than the request's.
				admitted := s.rangeEncodingMetrics.lifecycleActive.Load() == 1 && s.rangeEncodingMetrics.reservedBytes.Load() == reservation
				observed <- admitted
				state, _ := fencedTestActivation(1, 0, 10)
				state.Ready = true
				return backend.RevisionDiscovery{State: state, Address: "localhost:1234"}, tc.loadErr
			}), RevisionObserverOptions{})
			require.NoError(t, err)
			defer o.Close()
			s.store.(*Store).revisionObserver = o
			// The concrete PostgreSQL backend has no pools: reaching SQL would panic.
			listener := bufconn.Listen(64 * 1024)
			wire := grpc.NewServer(grpc.ForceServerCodecV2(&passthroughCodecV2{}), grpc.ChainUnaryInterceptor(s.rangeEncodingUnaryInterceptor))
			etcdserverpb.RegisterKVServer(wire, s)
			serveDone := make(chan error, 1)
			go func() { serveDone <- wire.Serve(listener) }() // Joined after Stop below.
			defer func() { wire.Stop(); listener.Close(); require.NoError(t, <-serveDone) }()
			conn, err := grpc.NewClient("passthrough:///bufconn", grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }), grpc.WithTransportCredentials(insecure.NewCredentials()))
			require.NoError(t, err)
			defer conn.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			response, err := etcdserverpb.NewKVClient(conn).Range(ctx, &etcdserverpb.RangeRequest{Key: []byte("/registry/pods/"), RangeEnd: []byte("/registry/pods0"), Limit: 10000, Revision: tc.revision})
			require.Equal(t, tc.code, status.Code(err), "%v", err)
			if tc.code == codes.OK {
				require.NotNil(t, response.Header)
				require.Zero(t, response.Header.Revision)
				require.Empty(t, response.Kvs)
				require.Zero(t, response.Count)
				require.False(t, response.More)
			} else {
				require.Nil(t, response)
			}
			require.Equal(t, tc.revision == 0, <-observed)
			require.Equal(t, int64(1), loads.Load())
			require.Zero(t, s.rangeEncodingMetrics.lifecycleActive.Load())
			require.Zero(t, s.rangeEncodingMetrics.reservedBytes.Load())
			require.Zero(t, s.rangeEncodingMetrics.publishedBytes.Load())
			require.True(t, s.rangeEncodedSem.TryAcquire(reservation))
			s.rangeEncodedSem.Release(reservation)
			select {
			case s.rangeLifecycleSem <- struct{}{}:
				<-s.rangeLifecycleSem
			default:
				t.Fatal("lifecycle permit leaked")
			}
			if tc.revision == 0 {
				require.Equal(t, uint64(1), s.rangeEncodingMetrics.attempts.Load())
			} else {
				require.Zero(t, s.rangeEncodingMetrics.attempts.Load())
			}
			if tc.code == codes.OK {
				require.Equal(t, uint64(1), s.rangeEncodingMetrics.fallbacks.Load())
			}
			require.Zero(t, s.rangeEncodingMetrics.encodingFailures.Load())
			require.Zero(t, s.rangeEncodingMetrics.successes.Load())
			require.Zero(t, s.rangeEncodingMetrics.finalReleases.Load())
		})
	}
}

func carrierResponseHandler(resp *etcdserverpb.RangeResponse) grpc.UnaryHandler {
	return func(ctx context.Context, _ any) (any, error) {
		carrier := directRangeCarrierFromContext(ctx)
		carrier.start(resp.Header)
		for _, kv := range resp.Kvs {
			if err := carrier.AppendDirectRangeKeyValue(kv.Key, kv.Value, kv.CreateRevision, kv.ModRevision, kv.Version, kv.Lease); err != nil {
				return nil, err
			}
		}
		return &etcdserverpb.RangeResponse{Header: resp.Header, More: resp.More, Count: resp.Count}, nil
	}
}

func eligibleRangeRequest() *etcdserverpb.RangeRequest {
	return &etcdserverpb.RangeRequest{Key: []byte("a"), RangeEnd: []byte("z")}
}

func rangeUnaryInfo() *grpc.UnaryServerInfo {
	return &grpc.UnaryServerInfo{FullMethod: etcdserverpb.KV_Range_FullMethodName}
}

type rangeResponseServer struct {
	etcdserverpb.UnimplementedKVServer
	resp *etcdserverpb.RangeResponse
}

func (s *rangeResponseServer) Range(ctx context.Context, _ *etcdserverpb.RangeRequest) (*etcdserverpb.RangeResponse, error) {
	result, err := carrierResponseHandler(s.resp)(ctx, nil)
	if err != nil {
		return nil, err
	}
	return result.(*etcdserverpb.RangeResponse), nil
}

type signalingRangeResponseServer struct {
	etcdserverpb.UnimplementedKVServer
	resp    *etcdserverpb.RangeResponse
	entered chan struct{}
}

func (s *signalingRangeResponseServer) Range(ctx context.Context, _ *etcdserverpb.RangeRequest) (*etcdserverpb.RangeResponse, error) {
	close(s.entered)
	result, err := carrierResponseHandler(s.resp)(ctx, nil)
	if err != nil {
		return nil, err
	}
	return result.(*etcdserverpb.RangeResponse), nil
}

// TestRangeEncodingInterceptorReservesEncodedSize checks that a response holds
// the budget it encodes into, not MaxRangeResponseBytes: a budget of one
// worst-case reservation admits two responses that each use a fraction of it.
func TestRangeEncodingInterceptorReservesEncodedSize(t *testing.T) {
	t.Parallel()

	resp := &etcdserverpb.RangeResponse{
		Header: &etcdserverpb.ResponseHeader{},
		Kvs:    []*mvccpb.KeyValue{{Key: []byte("key"), Value: make([]byte, 3<<19)}},
	}
	s := encodingTestServer(8 << 20)
	s.rangeLifecycleSem = make(chan struct{}, 2)
	worstCase, err := directRangeEncodedReservation(s.opts.MaxRangeResponseBytes)
	require.NoError(t, err)

	encoded := make(chan struct{})
	finish := make(chan struct{})
	type outcome struct {
		result any
		err    error
	}
	first := make(chan outcome, 1)
	go func() {
		result, err := s.rangeEncodingUnaryInterceptor(context.Background(), eligibleRangeRequest(), rangeUnaryInfo(), func(ctx context.Context, req any) (any, error) {
			result, err := carrierResponseHandler(resp)(ctx, req)
			close(encoded)
			<-finish
			return result, err
		})
		first <- outcome{result, err}
	}()
	<-encoded
	held := s.rangeEncodingMetrics.reservedBytes.Load()
	require.Less(t, held, worstCase/2, "the first response holds its encoded size")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	second, err := s.rangeEncodingUnaryInterceptor(ctx, eligibleRangeRequest(), rangeUnaryInfo(), carrierResponseHandler(resp))
	require.NoError(t, err, "the second response is admitted while the first holds part of the budget")
	close(finish)
	got := <-first
	require.NoError(t, got.err)

	for _, result := range []any{got.result, second} {
		wrapper, ok := result.(*managedPreEncodedMessage)
		require.True(t, ok)
		data, err := (&passthroughCodecV2{}).Marshal(wrapper)
		require.NoError(t, err)
		decoded := &etcdserverpb.RangeResponse{}
		require.NoError(t, decoded.UnmarshalVT(data.Materialize()))
		require.Equal(t, resp.Kvs[0].Value, decoded.Kvs[0].Value)
		data.Free()
	}
	require.Zero(t, s.rangeEncodingMetrics.reservedBytes.Load())
	require.Zero(t, s.rangeEncodingMetrics.budgetRetries.Load())
	require.True(t, s.rangeEncodedSem.TryAcquire(worstCase), "every reserved byte is returned")
	s.rangeEncodedSem.Release(worstCase)
}

// TestRangeEncodingInterceptorRetriesWithWorstCase checks the fallback when the
// budget cannot cover a response as it grows: the partial response is dropped,
// its bytes returned, and the read retried holding the worst case.
func TestRangeEncodingInterceptorRetriesWithWorstCase(t *testing.T) {
	t.Parallel()

	resp := &etcdserverpb.RangeResponse{
		Header: &etcdserverpb.ResponseHeader{},
		Kvs:    []*mvccpb.KeyValue{{Key: []byte("key"), Value: make([]byte, 5<<19)}},
	}
	s := encodingTestServer(resp.SizeVT())
	worstCase, err := directRangeEncodedReservation(s.opts.MaxRangeResponseBytes)
	require.NoError(t, err)

	calls := 0
	result, err := s.rangeEncodingUnaryInterceptor(context.Background(), eligibleRangeRequest(), rangeUnaryInfo(), func(ctx context.Context, req any) (any, error) {
		calls++
		if calls > 1 {
			require.Equal(t, worstCase, s.rangeEncodingMetrics.reservedBytes.Load(), "the retry holds the worst case")
			return carrierResponseHandler(resp)(ctx, req)
		}
		// Another response takes everything but the initial chunk this one
		// holds, so its first slab cannot be reserved.
		other := worstCase - directRangeInitialChunkSize
		require.True(t, s.rangeEncodedSem.TryAcquire(other))
		defer s.rangeEncodedSem.Release(other)
		result, err := carrierResponseHandler(resp)(ctx, req)
		require.ErrorIs(t, err, errDirectRangeBudgetExhausted)
		return result, err
	})
	require.NoError(t, err)
	require.Equal(t, 2, calls)
	require.Equal(t, uint64(1), s.rangeEncodingMetrics.budgetRetries.Load())

	wrapper, ok := result.(*managedPreEncodedMessage)
	require.True(t, ok)
	data, err := (&passthroughCodecV2{}).Marshal(wrapper)
	require.NoError(t, err)
	decoded := &etcdserverpb.RangeResponse{}
	require.NoError(t, decoded.UnmarshalVT(data.Materialize()))
	require.Equal(t, resp.Kvs[0].Value, decoded.Kvs[0].Value)
	data.Free()
	require.Zero(t, s.rangeEncodingMetrics.reservedBytes.Load())
	require.True(t, s.rangeEncodedSem.TryAcquire(worstCase), "every reserved byte is returned")
	s.rangeEncodedSem.Release(worstCase)
}
