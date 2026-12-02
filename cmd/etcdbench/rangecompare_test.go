// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package main

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

type rangeCompareTestServer struct {
	pb.UnimplementedKVServer
	kvs       []*mvccpb.KeyValue
	streamErr error
	rangeFn   func(*pb.RangeRequest) (*pb.RangeResponse, error)
	streamFn  func(*pb.RangeRequest, pb.KV_RangeStreamServer) error
}

func (s *rangeCompareTestServer) Range(_ context.Context, req *pb.RangeRequest) (*pb.RangeResponse, error) {
	if s.rangeFn != nil {
		return s.rangeFn(req)
	}
	if string(req.RangeEnd) != "/bench0" {
		return nil, status.Error(codes.InvalidArgument, "wrong end")
	}
	head := &pb.ResponseHeader{Revision: 42}
	switch {
	case req.Limit == 0 && req.Revision == 0 && string(req.Key) == "/bench/":
		return &pb.RangeResponse{Header: head, Kvs: s.kvs, Count: 3}, nil
	case req.Limit == 2 && req.Revision == 0 && string(req.Key) == "/bench/":
		return &pb.RangeResponse{Header: head, Kvs: s.kvs[:2], More: true, Count: 3}, nil
	case req.Limit == 2 && req.Revision == 42 && string(req.Key) == string(s.kvs[1].Key)+"\x00":
		// Continuation headers can advance even though the read is pinned.
		return &pb.RangeResponse{Header: &pb.ResponseHeader{Revision: 43}, Kvs: s.kvs[2:], Count: 1}, nil
	default:
		return nil, status.Error(codes.InvalidArgument, "wrong request")
	}
}

func (s *rangeCompareTestServer) RangeStream(req *pb.RangeRequest, stream pb.KV_RangeStreamServer) error {
	if s.streamFn != nil {
		return s.streamFn(req, stream)
	}
	if req.Limit != 0 || req.Revision != 0 || string(req.Key) != "/bench/" || string(req.RangeEnd) != "/bench0" {
		return status.Error(codes.InvalidArgument, "wrong stream request")
	}
	if err := stream.Send(&pb.RangeStreamResponse{RangeResponse: &pb.RangeResponse{Kvs: s.kvs[:2]}}); err != nil {
		return err
	}
	if err := stream.Send(&pb.RangeStreamResponse{RangeResponse: &pb.RangeResponse{
		Header: &pb.ResponseHeader{Revision: 42}, Kvs: s.kvs[2:], Count: 3,
	}}); err != nil {
		return err
	}
	return s.streamErr
}

func rangeCompareTestClient(t *testing.T, s *rangeCompareTestServer) pb.KVClient {
	t.Helper()
	listener := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	pb.RegisterKVServer(srv, s)
	go func() { _ = srv.Serve(listener) }() // Stop closes the listener and drains Serve.
	t.Cleanup(srv.Stop)
	conn, err := grpc.NewClient("passthrough:///rangecompare-test", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }),
		grpc.WithStatsHandler(rangeComparePayloadStats{}))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	return pb.NewKVClient(conn)
}

func TestRangeCompareEquivalent(t *testing.T) {
	t.Parallel()
	mc := MicroConfig{Prefix: "/bench/", Keys: 3, ValueSize: 64, PageLimit: 2}
	server := &rangeCompareTestServer{}
	for i := range mc.Keys {
		server.kvs = append(server.kvs, &mvccpb.KeyValue{Key: []byte(microKey(mc.Prefix, i)), Value: makeValue(mc.ValueSize, "prng")})
	}
	cli := rangeCompareTestClient(t, server)
	for _, tc := range []struct {
		name           string
		rpcs, messages int
	}{
		{"unary", 1, 1}, {"paginated", 2, 2}, {"stream", 1, 2}, {"stream-merge", 1, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			rc := rangeCompareConfig{mode: tc.name, profile: "full", maxRecv: 1024}
			got, err := rc.once(t.Context(), cli, mc)
			require.NoError(t, err)
			require.Equal(t, mc.Keys, got.keys)
			require.Equal(t, rc.expectedDigest(mc), got.digest)
			require.EqualValues(t, 3*(len(server.kvs[0].Key)+mc.ValueSize), got.logicalBytes)
			require.Equal(t, tc.rpcs, got.rpcs)
			require.Equal(t, tc.messages, got.messages)
			require.Greater(t, got.protobufBytes, got.logicalBytes)
			require.Positive(t, got.maxMessageBytes)
			require.Positive(t, got.firstUsable)
			require.GreaterOrEqual(t, got.completion, got.firstUsable)
		})
	}
	for _, mode := range []string{"unary", "paginated", "stream", "stream-merge"} {
		t.Run(mode+"_recv_limit", func(t *testing.T) {
			t.Parallel()
			rc := rangeCompareConfig{mode: mode, profile: "full", maxRecv: 190}
			got, err := rc.once(t.Context(), cli, mc)
			if mode == "unary" {
				require.Equal(t, codes.ResourceExhausted, status.Code(err))
				require.Zero(t, got.messages)
			} else {
				require.NoError(t, err)
				require.Equal(t, mc.Keys, got.keys)
			}
		})
	}
}

func TestRangeCompareRequiresCleanEOF(t *testing.T) {
	t.Parallel()
	cli := rangeCompareTestClient(t, &rangeCompareTestServer{
		kvs:       []*mvccpb.KeyValue{{Key: []byte("/bench/0")}, {Key: []byte("/bench/1")}, {Key: []byte("/bench/2")}},
		streamErr: status.Error(codes.Aborted, "late error"),
	})
	for _, mode := range []string{"stream", "stream-merge"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			rc := rangeCompareConfig{mode: mode, profile: "full", maxRecv: 1024}
			got, err := rc.once(t.Context(), cli, MicroConfig{Prefix: "/bench/", PageLimit: 2})
			require.Equal(t, codes.Aborted, status.Code(err))
			require.Equal(t, 2, got.messages)
			require.Zero(t, got.completion)
			if mode == "stream-merge" {
				require.Zero(t, got.firstUsable)
			} else {
				require.Positive(t, got.firstUsable)
			}
		})
	}
}

func TestRangeCompareReportsInvalidDigest(t *testing.T) {
	t.Parallel()
	cli := rangeCompareTestClient(t, &rangeCompareTestServer{
		kvs: []*mvccpb.KeyValue{{Key: []byte("/bench/0")}, {Key: []byte("/bench/1")}, {Key: []byte("/bench/2")}},
	})
	mc := MicroConfig{Prefix: "/bench/", Keys: 3, ValueSize: 64, PageLimit: 2, Iterations: 5}
	config := rangeCompareConfig{mode: "stream", profile: "full", maxRecv: 1024, timeout: 5 * time.Second}
	got := config.measure(t.Context(), cli, mc, 8, config.expectedDigest(mc))
	require.Equal(t, mc.Iterations, got.Completion.Concurrency, "report the actual number of workers")
	require.Equal(t, map[string]int{"InvalidResult": 5}, got.Statuses)
	require.Equal(t, 5, got.RPCs)
	require.Equal(t, 10, got.ResponseMessages)
	require.Empty(t, got.VerifiedSHA256)
	require.Zero(t, got.VerifiedKeys)
	require.Zero(t, got.Completion.Ops)
}

func TestRangeCompareProfiles(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, profile   string
		limit, revision int64
		keys, pages     int
	}{
		{"keys-only", "keys-only", 0, 0, 5, 3},
		{"count-only", "count-only", 0, 41, 0, 1},
		{"limited", "full", 3, 0, 3, 2},
		{"historical-limited-keys", "keys-only", 3, 41, 3, 2},
		{"exact-limit", "full", 5, 0, 5, 3},
		{"limit-above-count", "full", 6, 0, 5, 3},
	} {
		for _, mode := range []string{"unary", "paginated", "stream", "stream-merge"} {
			t.Run(tc.name+"/"+mode, func(t *testing.T) {
				t.Parallel()
				mc := MicroConfig{Prefix: "/bench/", Keys: 5, ValueSize: 64, PageLimit: 2, Iterations: 3}
				rc := rangeCompareConfig{mode: mode, profile: tc.profile, limit: tc.limit, revision: tc.revision, maxRecv: 1024, timeout: time.Second}
				var kvs []*mvccpb.KeyValue
				var encoded []byte
				var logical int64
				for i := range mc.Keys {
					key := []byte(microKey(mc.Prefix, i))
					var value []byte
					if tc.profile == "full" {
						value = makeValue(mc.ValueSize, "prng")
					}
					kvs = append(kvs, &mvccpb.KeyValue{Key: key, Value: value})
					if i < tc.keys {
						encoded = binary.BigEndian.AppendUint64(encoded, uint64(len(key)))
						encoded = binary.BigEndian.AppendUint64(encoded, uint64(len(value)))
						encoded = append(append(encoded, key...), value...)
						logical += int64(len(key) + len(value))
					}
				}
				respond := func(req *pb.RangeRequest) (*pb.RangeResponse, error) {
					index := 0
					for index < len(kvs) && string(kvs[index].Key) < string(req.Key) {
						index++
					}
					rev, limit := tc.revision, tc.limit
					wantKey := mc.Prefix
					if index > 0 {
						wantKey = string(kvs[index-1].Key) + "\x00"
						if rev == 0 {
							rev = 50
						}
					}
					if mode == "paginated" && tc.profile != "count-only" {
						limit = int64(mc.PageLimit)
						if tc.limit > 0 {
							limit = min(limit, tc.limit-int64(index))
						}
					}
					if string(req.Key) != wantKey || string(req.RangeEnd) != "/bench0" || req.Limit != limit || req.Revision != rev ||
						req.KeysOnly != (tc.profile == "keys-only") || req.CountOnly != (tc.profile == "count-only") {
						return nil, status.Errorf(codes.InvalidArgument, "unexpected request: %v", req)
					}
					resp := &pb.RangeResponse{Header: &pb.ResponseHeader{Revision: 50 + int64(index)}, Count: int64(len(kvs) - index)}
					if !req.CountOnly {
						end := len(kvs)
						if req.Limit > 0 {
							end = min(end, index+int(req.Limit))
						}
						resp.Kvs, resp.More = kvs[index:end], end < len(kvs)
					}
					return resp, nil
				}
				cli := rangeCompareTestClient(t, &rangeCompareTestServer{rangeFn: respond,
					streamFn: func(req *pb.RangeRequest, stream pb.KV_RangeStreamServer) error {
						resp, err := respond(req)
						if err != nil {
							return err
						}
						return stream.Send(&pb.RangeStreamResponse{RangeResponse: resp})
					},
				})
				digest := rc.expectedDigest(mc)
				if tc.profile == "count-only" {
					require.Zero(t, digest)
				} else {
					require.Equal(t, sha256.Sum256(encoded), digest)
				}
				got := rc.measure(t.Context(), cli, mc, 1, digest)
				require.Empty(t, got.ExampleErrors)
				require.Equal(t, map[string]int{"OK": mc.Iterations}, got.Statuses)
				require.EqualValues(t, mc.Keys*mc.Iterations, got.VerifiedTotalCount)
				require.EqualValues(t, tc.keys*mc.Iterations, got.VerifiedKeys)
				require.EqualValues(t, logical*int64(mc.Iterations), got.VerifiedBytes)
				require.Equal(t, tc.profile == "count-only", got.VerifiedSHA256 == "")
				require.Positive(t, got.FirstUsable.P95Ms)
				require.GreaterOrEqual(t, got.FirstUsable.P95Ms, got.FirstUsable.P90Ms)
				require.Positive(t, got.Completion.P95Ms)
				require.GreaterOrEqual(t, got.Completion.P95Ms, got.Completion.P90Ms)
				pages := 1
				if mode == "paginated" {
					pages = tc.pages
				}
				require.Equal(t, pages*mc.Iterations, got.RPCs)
			})
		}
	}
}

func TestRangeCompareValidation(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, want string
		change     func(*rangeCompareConfig, *MicroConfig)
	}{
		{"valid", "", func(*rangeCompareConfig, *MicroConfig) {}},
		{"mode", "--micro-range-mode", func(rc *rangeCompareConfig, _ *MicroConfig) { rc.mode = "wrong" }},
		{"profile", "--micro-range-profile", func(rc *rangeCompareConfig, _ *MicroConfig) { rc.profile = "wrong" }},
		{"negative limit", "--micro-range-limit", func(rc *rangeCompareConfig, _ *MicroConfig) { rc.limit = -1 }},
		{"limit with count", "count-only", func(rc *rangeCompareConfig, _ *MicroConfig) { rc.profile, rc.limit = "count-only", 1 }},
		{"negative revision", "--micro-range-revision", func(rc *rangeCompareConfig, _ *MicroConfig) { rc.revision = -1 }},
		{"revision with seed", "--micro-skip-seed", func(rc *rangeCompareConfig, _ *MicroConfig) { rc.revision = 42 }},
		{"revision without seed", "", func(rc *rangeCompareConfig, mc *MicroConfig) { rc.revision, mc.SkipSeed = 42, true }},
		{"recv cap", "--micro-range-max-recv-bytes", func(rc *rangeCompareConfig, _ *MicroConfig) { rc.maxRecv = 0 }},
		{"timeout", "--micro-range-timeout", func(rc *rangeCompareConfig, _ *MicroConfig) { rc.timeout = 0 }},
		{"no prefix", "--micro-prefix", func(_ *rangeCompareConfig, mc *MicroConfig) { mc.Prefix = "" }},
		{"no keys", "--micro-keys", func(_ *rangeCompareConfig, mc *MicroConfig) { mc.Keys = 0 }},
		{"too many keys", "--micro-keys", func(_ *rangeCompareConfig, mc *MicroConfig) { mc.Keys = 100_000_001 }},
		{"no value", "--micro-value-size", func(_ *rangeCompareConfig, mc *MicroConfig) { mc.ValueSize = 0 }},
		{"no page", "--micro-page-limit", func(_ *rangeCompareConfig, mc *MicroConfig) { mc.PageLimit = 0 }},
		{"no iterations", "--micro-iterations", func(_ *rangeCompareConfig, mc *MicroConfig) { mc.Iterations = 0 }},
		{"negative warmup", "--micro-warmup", func(_ *rangeCompareConfig, mc *MicroConfig) { mc.Warmup = -time.Second }},
		{"mutually exclusive seeding", "--micro-seed-only", func(_ *rangeCompareConfig, mc *MicroConfig) { mc.SeedOnly, mc.SkipSeed = true, true }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			rc := rangeCompareConfig{mode: "unary", profile: "full", maxRecv: 1024, timeout: time.Second}
			mc := MicroConfig{Prefix: "/bench/", Keys: 5, ValueSize: 64, PageLimit: 2, Iterations: 3}
			tc.change(&rc, &mc)
			err := rc.validate(mc, []string{"localhost:2379"})
			if tc.want == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tc.want)
			}
		})
	}
	t.Run("endpoints", func(t *testing.T) {
		t.Parallel()
		rc := rangeCompareConfig{mode: "unary", profile: "full", maxRecv: 1024, timeout: time.Second}
		mc := MicroConfig{Prefix: "/bench/", Keys: 5, ValueSize: 64, PageLimit: 2, Iterations: 3}
		for _, endpoints := range [][]string{nil, {"localhost:2379", "localhost:22379"}, {"   "}} {
			require.ErrorContains(t, rc.validate(mc, endpoints), "endpoint")
		}
	})
}

func TestRangeCompareRejectsWrongMetadata(t *testing.T) {
	t.Parallel()
	mc := MicroConfig{Prefix: "/bench/", Keys: 3, ValueSize: 64, PageLimit: 2, Iterations: 1}
	kv := &mvccpb.KeyValue{Key: []byte(microKey(mc.Prefix, 0)), Value: makeValue(mc.ValueSize, "prng")}
	for _, tc := range []struct {
		name, profile string
		limit, count  int64
		kvs           []*mvccpb.KeyValue
		more          bool
	}{
		{"limited metadata not total", "full", 1, 1, []*mvccpb.KeyValue{kv}, false},
		{"missing more", "full", 1, 3, []*mvccpb.KeyValue{kv}, false},
		{"count-only includes rows", "count-only", 0, 3, []*mvccpb.KeyValue{kv}, false},
		{"count-only wrong total", "count-only", 0, 2, nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cli := rangeCompareTestClient(t, &rangeCompareTestServer{rangeFn: func(*pb.RangeRequest) (*pb.RangeResponse, error) {
				return &pb.RangeResponse{Header: &pb.ResponseHeader{Revision: 42}, Kvs: tc.kvs, Count: tc.count, More: tc.more}, nil
			}})
			rc := rangeCompareConfig{mode: "unary", profile: tc.profile, limit: tc.limit, maxRecv: 1024, timeout: time.Second}
			got := rc.measure(t.Context(), cli, mc, 1, rc.expectedDigest(mc))
			require.Equal(t, map[string]int{"InvalidResult": 1}, got.Statuses)
			require.Zero(t, got.VerifiedTotalCount)
			require.Zero(t, got.FirstUsable.P95Ms)
		})
	}
}
