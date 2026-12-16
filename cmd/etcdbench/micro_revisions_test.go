// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package main

import (
	"bytes"
	"context"
	"net"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/test/bufconn"
)

// rangeKVServer serves Range over a fixed, sorted key set, honoring the key
// range, keys-only, and limit like etcd.
type rangeKVServer struct {
	pb.UnimplementedKVServer
	kvs []*mvccpb.KeyValue

	mu     sync.Mutex
	ranges int
}

func (s *rangeKVServer) Range(_ context.Context, r *pb.RangeRequest) (*pb.RangeResponse, error) {
	s.mu.Lock()
	s.ranges++
	s.mu.Unlock()
	i := sort.Search(len(s.kvs), func(i int) bool { return bytes.Compare(s.kvs[i].Key, r.Key) >= 0 })
	resp := &pb.RangeResponse{Header: &pb.ResponseHeader{Revision: 1}}
	for ; i < len(s.kvs) && bytes.Compare(s.kvs[i].Key, r.RangeEnd) < 0; i++ {
		if r.Limit > 0 && int64(len(resp.Kvs)) == r.Limit {
			resp.More = true
			break
		}
		src := s.kvs[i]
		kv := &mvccpb.KeyValue{Key: src.Key, ModRevision: src.ModRevision}
		if !r.KeysOnly {
			kv.Value = src.Value
		}
		resp.Kvs = append(resp.Kvs, kv)
	}
	return resp, nil
}

func TestLoadRevisions(t *testing.T) {
	t.Parallel()
	const prefix, n = "/bench/micro/", 25003 // three pages of 10,000
	upstream := &rangeKVServer{}
	for i := range n {
		upstream.kvs = append(upstream.kvs, &mvccpb.KeyValue{
			Key: []byte(microKey(prefix, i)), Value: []byte("v"), ModRevision: int64(100 + i),
		})
	}
	// A key just past the prefix must not be returned.
	upstream.kvs = append(upstream.kvs, &mvccpb.KeyValue{Key: []byte("/bench/micro0"), ModRevision: 1})

	listener := bufconn.Listen(1024 * 1024)
	server := grpc.NewServer()
	pb.RegisterKVServer(server, upstream)
	served := make(chan error, 1)
	// Stop closes the listener and ends Serve.
	go func() { served <- server.Serve(listener) }()
	t.Cleanup(func() {
		server.Stop()
		assert.NoError(t, <-served)
	})
	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{"http://bufconn"},
		DialTimeout: 5 * time.Second,
		DialOptions: []grpc.DialOption{
			grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
				return listener.DialContext(ctx)
			}),
		},
	})
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, cli.Close()) })

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	revs, err := loadRevisions(ctx, cli, prefix)
	require.NoError(t, err)
	require.Len(t, revs, n)
	assert.Equal(t, int64(100), revs[microKey(prefix, 0)])
	assert.Equal(t, int64(100+n-1), revs[microKey(prefix, n-1)])
	assert.NotContains(t, revs, "/bench/micro0")
	assert.Equal(t, 3, upstream.ranges)

	for _, tt := range []struct {
		name    string
		keys    int
		wantErr bool
	}{
		{"partial page", n, false},
		{"exact page", 10000, false},
		{"missing seed", n + 1, true},
		{"outside eight digit range", 100_000_001, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got, err := loadSeededRevisions(ctx, cli, prefix, tt.keys)
			if tt.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Len(t, got, tt.keys)
			assert.Equal(t, int64(100), got[microKey(prefix, 0)])
			assert.Equal(t, int64(100+tt.keys-1), got[microKey(prefix, tt.keys-1)])
		})
	}
}
