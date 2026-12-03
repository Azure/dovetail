// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const probeTestKey = "/watch"
const probeTestValue = "offline"

type probeKV struct {
	pb.UnimplementedKVServer
	missingFinal bool
	singleFrame  bool
	badEnd       bool
	badUnary     bool
}

func (s probeKV) RangeStream(_ *pb.RangeRequest, stream pb.KV_RangeStreamServer) error {
	data := &pb.RangeResponse{
		Kvs: []*mvccpb.KeyValue{{Key: []byte(probeTestKey), Value: []byte(probeTestValue), ModRevision: 7}},
	}
	if s.singleFrame {
		data.Header = &pb.ResponseHeader{Revision: 8}
		data.Count = 1
		return stream.Send(&pb.RangeStreamResponse{RangeResponse: data})
	}
	if err := stream.Send(&pb.RangeStreamResponse{RangeResponse: data}); err != nil {
		return err
	}
	if !s.missingFinal {
		if err := stream.Send(&pb.RangeStreamResponse{RangeResponse: &pb.RangeResponse{
			Header: &pb.ResponseHeader{Revision: 8}, Count: 1,
		}}); err != nil {
			return err
		}
	}
	if s.badEnd {
		return status.Error(codes.Aborted, "interrupted stream")
	}
	return nil
}

func (s probeKV) Range(_ context.Context, req *pb.RangeRequest) (*pb.RangeResponse, error) {
	if string(req.Key) != probeTestKey || s.badUnary {
		return nil, status.Error(codes.Internal, "unexpected unary Range")
	}
	return &pb.RangeResponse{Header: &pb.ResponseHeader{Revision: 8}, Count: 1,
		Kvs: []*mvccpb.KeyValue{{Key: []byte(probeTestKey), Value: []byte(probeTestValue), ModRevision: 7}}}, nil
}

func TestProbeRangeStream(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		server  probeKV
		wantErr string
	}{
		{name: "stream and legacy unary on TLS"},
		{name: "metadata and key in one frame", server: probeKV{singleFrame: true}},
		{name: "missing final metadata", server: probeKV{missingFinal: true}, wantErr: "final metadata"},
		{name: "non-EOF after final metadata", server: probeKV{badEnd: true}, wantErr: "interrupted stream"},
		{name: "failed legacy unary", server: probeKV{badUnary: true}, wantErr: "unexpected unary Range"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			server := grpc.NewServer()
			pb.RegisterKVServer(server, tc.server)
			tlsServer := httptest.NewUnstartedServer(server)
			tlsServer.EnableHTTP2 = true
			tlsServer.StartTLS()
			t.Cleanup(tlsServer.Close)
			t.Cleanup(server.Stop)
			roots := x509.NewCertPool()
			roots.AddCert(tlsServer.Certificate())
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			client, err := clientv3.New(clientv3.Config{
				Endpoints: []string{tlsServer.URL}, TLS: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12},
				Context: ctx, DialTimeout: time.Second,
			})
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			err = probeRangeStream(ctx, client, probeTestKey, probeTestValue)
			if tc.wantErr == "" {
				if err != nil {
					t.Fatal(err)
				}
			} else if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("got %v, want error containing %q", err, tc.wantErr)
			}
		})
	}
}
