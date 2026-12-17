// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package main

import (
	"crypto/sha256"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
)

type snapshotTestServer struct {
	etcdserverpb.UnimplementedMaintenanceServer
	fail bool
}

func (s snapshotTestServer) Snapshot(_ *etcdserverpb.SnapshotRequest, stream grpc.ServerStreamingServer[etcdserverpb.SnapshotResponse]) error {
	if err := stream.Send(&etcdserverpb.SnapshotResponse{Blob: []byte("first"), RemainingBytes: 4}); err != nil {
		return err
	}
	if s.fail {
		return status.Error(codes.DataLoss, "snapshot interrupted")
	}
	if err := stream.Send(&etcdserverpb.SnapshotResponse{Blob: []byte("last")}); err != nil {
		return err
	}
	digest := sha256.Sum256([]byte("firstlast"))
	return stream.Send(&etcdserverpb.SnapshotResponse{Blob: digest[:]})
}

func TestSnapshotSaveGRPC(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		prefix   string
		fallback bool
		fail     bool
	}{
		{name: "host and port"},
		{name: "HTTP endpoint", prefix: "http://"},
		{name: "unreachable first endpoint", fallback: true},
		{name: "interrupted stream", fail: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			srv := grpc.NewServer()
			etcdserverpb.RegisterMaintenanceServer(srv, snapshotTestServer{fail: tt.fail})
			var wg sync.WaitGroup
			// Stop closes the listener and unblocks Serve before cleanup returns.
			wg.Go(func() { _ = srv.Serve(listener) })
			t.Cleanup(func() {
				srv.Stop()
				wg.Wait()
			})
			endpoints := []string{tt.prefix + listener.Addr().String()}
			if tt.fallback {
				endpoints = append([]string{"127.0.0.1:0"}, endpoints...)
			}
			file := filepath.Join(t.TempDir(), "backup.db")
			err = runSnapshotSaveGRPC(file, endpoints, 5*time.Second)
			if tt.fail {
				require.Equal(t, codes.DataLoss, status.Code(err))
				return
			}
			require.NoError(t, err)
			got, err := os.ReadFile(file)
			require.NoError(t, err)
			digest := sha256.Sum256([]byte("firstlast"))
			require.Equal(t, append([]byte("firstlast"), digest[:]...), got)
		})
	}
}

func TestSnapshotConnectionInvalidEndpoints(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name      string
		endpoints []string
	}{
		{name: "none"},
		{name: "missing host", endpoints: []string{"http://"}},
		{name: "missing socket", endpoints: []string{"unix://"}},
		{name: "mixed TLS", endpoints: []string{"localhost:3379", "https://localhost:3380"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			_, err := snapshotConnection(tt.endpoints)
			require.Error(t, err)
		})
	}
}
