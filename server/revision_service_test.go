// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"net"
	"os"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	pb "github.com/Azure/dovetail/proto"
)

func TestRevisionService_AllocateRevisions(t *testing.T) {
	t.Parallel()

	t.Run("invalid count returns error", func(t *testing.T) {
		t.Parallel()
		seq := newTestRevisionSequencer()
		svc := NewRevisionService(seq)

		_, err := svc.AllocateRevisions(context.Background(), &pb.AllocateRevisionsRequest{Count: 0})
		if err == nil {
			t.Error("expected error for count=0")
		}

		_, err = svc.AllocateRevisions(context.Background(), &pb.AllocateRevisionsRequest{Count: -1})
		if err == nil {
			t.Error("expected error for count=-1")
		}
	})

	t.Run("count exceeding max returns error", func(t *testing.T) {
		t.Parallel()
		seq := newTestRevisionSequencer()
		svc := NewRevisionService(seq)

		_, err := svc.AllocateRevisions(context.Background(), &pb.AllocateRevisionsRequest{Count: defaultMaxAllocCount + 1})
		if err == nil {
			t.Fatalf("expected error for count=%d", defaultMaxAllocCount+1)
		}
		if got, want := status.Code(err), codes.InvalidArgument; got != want {
			t.Errorf("got code %v, want %v", got, want)
		}
	})

	t.Run("raised max accepts write batch sized request", func(t *testing.T) {
		t.Parallel()
		seq := newTestRevisionSequencer()
		seq.upperBound.Store(5000)
		svc := NewRevisionService(seq)
		svc.SetMaxAllocCount(2000)

		resp, err := svc.AllocateRevisions(context.Background(), &pb.AllocateRevisionsRequest{Count: 2000})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got, want := resp.End-resp.Start+1, int64(2000); got != want {
			t.Errorf("allocated count = %d, want %d", got, want)
		}

		_, err = svc.AllocateRevisions(context.Background(), &pb.AllocateRevisionsRequest{Count: 2001})
		if err == nil {
			t.Fatal("expected error for count above raised max")
		}
		if got, want := status.Code(err), codes.InvalidArgument; got != want {
			t.Errorf("got code %v, want %v", got, want)
		}
	})
}

func TestRevisionService_MarkComplete(t *testing.T) {
	t.Parallel()

	t.Run("marks revisions complete", func(t *testing.T) {
		t.Parallel()
		seq := newTestRevisionSequencer()
		seq.visibleRevision.Store(10)
		svc := NewRevisionService(seq)

		resp, err := svc.MarkComplete(context.Background(), &pb.MarkCompleteRequest{
			Revisions: []int64{11},
		})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		// Should return current watermark
		if resp.Watermark < 10 {
			t.Errorf("watermark = %d, expected >= 10", resp.Watermark)
		}
	})

	t.Run("handles empty revisions", func(t *testing.T) {
		t.Parallel()
		seq := newTestRevisionSequencer()
		svc := NewRevisionService(seq)

		resp, err := svc.MarkComplete(context.Background(), &pb.MarkCompleteRequest{
			Revisions: []int64{},
		})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if resp.Watermark != 0 {
			t.Errorf("watermark = %d, expected 0", resp.Watermark)
		}
	})
}

func TestRevisionService_GetWatermark(t *testing.T) {
	t.Parallel()

	t.Run("returns current watermark", func(t *testing.T) {
		t.Parallel()
		seq := newTestRevisionSequencer()
		seq.visibleRevision.Store(12345)
		svc := NewRevisionService(seq)

		resp, err := svc.GetWatermark(context.Background(), &pb.GetWatermarkRequest{})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if resp.Watermark != 12345 {
			t.Errorf("watermark = %d, expected 12345", resp.Watermark)
		}
	})
}

func TestRevisionService_StartStop(t *testing.T) {
	t.Parallel()

	t.Run("starts and stops", func(t *testing.T) {
		t.Parallel()
		seq := newTestRevisionSequencer()
		svc := NewRevisionService(seq)

		// Start on random port
		err := svc.Start(":0", nil)
		if err != nil {
			t.Fatalf("failed to start: %v", err)
		}

		addr := svc.Address()
		if addr == "" {
			t.Error("address should not be empty after start")
		}

		// Stop
		svc.Stop()

		// Should be able to stop again without error
		svc.Stop()
	})

	t.Run("cannot start twice", func(t *testing.T) {
		t.Parallel()
		seq := newTestRevisionSequencer()
		svc := NewRevisionService(seq)

		err := svc.Start(":0", nil)
		if err != nil {
			t.Fatalf("failed to start: %v", err)
		}
		defer svc.Stop()

		err = svc.Start(":0", nil)
		if err == nil {
			t.Error("expected error when starting twice")
		}
	})
}

func TestRevisionService_GRPCIntegration(t *testing.T) {
	t.Parallel()

	t.Run("client can call service", func(t *testing.T) {
		t.Parallel()
		seq := newTestRevisionSequencer()
		seq.visibleRevision.Store(100)
		seq.nextRevision.Store(100)
		seq.upperBound.Store(200)
		svc := NewRevisionService(seq)

		err := svc.Start(":0", nil)
		if err != nil {
			t.Fatalf("failed to start: %v", err)
		}
		defer svc.Stop()

		// Create client
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		conn, err := grpc.NewClient(svc.Address(),
			grpc.WithTransportCredentials(insecure.NewCredentials()),
		)
		if err != nil {
			t.Fatalf("failed to connect: %v", err)
		}
		defer conn.Close()

		client := pb.NewRevisionServiceClient(conn)

		// Test GetWatermark
		wmResp, err := client.GetWatermark(ctx, &pb.GetWatermarkRequest{})
		if err != nil {
			t.Fatalf("GetWatermark failed: %v", err)
		}
		if wmResp.Watermark != 100 {
			t.Errorf("watermark = %d, expected 100", wmResp.Watermark)
		}

		// Test MarkComplete
		mcResp, err := client.MarkComplete(ctx, &pb.MarkCompleteRequest{
			Revisions: []int64{101},
		})
		if err != nil {
			t.Fatalf("MarkComplete failed: %v", err)
		}
		if mcResp.Watermark < 100 {
			t.Errorf("watermark after MarkComplete = %d, expected >= 100", mcResp.Watermark)
		}
	})
}

func TestRevisionService_TLS_RequireAndVerifyClientCert(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	caFile, caKeyFile := writeTestCA(t, dir)

	sans := intraClusterSANs{
		CommonName: "dovetail-test",
		DNSNames:   []string{"localhost"},
		IPs:        []net.IP{net.ParseIP("127.0.0.1")},
	}
	issuer, err := newIntraClusterCertIssuer(caFile, caKeyFile, sans)
	if err != nil {
		t.Fatalf("issuer: %v", err)
	}

	caPEM, err := os.ReadFile(caFile)
	if err != nil {
		t.Fatalf("read ca: %v", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caPEM) {
		t.Fatal("append ca")
	}

	srvTLS := &tls.Config{
		MinVersion:     tls.VersionTLS12,
		GetCertificate: issuer.GetCertificate,
		ClientAuth:     tls.RequireAndVerifyClientCert,
		ClientCAs:      pool,
	}

	seq := newTestRevisionSequencer()
	seq.visibleRevision.Store(7)
	svc := NewRevisionService(seq)
	if err := svc.Start("127.0.0.1:0", srvTLS); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer svc.Stop()

	t.Run("plaintext client is rejected", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		conn, err := grpc.NewClient(svc.Address(),
			grpc.WithTransportCredentials(insecure.NewCredentials()),
		)
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		defer conn.Close()
		client := pb.NewRevisionServiceClient(conn)
		if _, err := client.GetWatermark(ctx, &pb.GetWatermarkRequest{}); err == nil {
			t.Fatal("expected error for plaintext client against TLS listener")
		}
	})

	t.Run("client with peer cert succeeds", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		cliTLS := &tls.Config{
			MinVersion:           tls.VersionTLS12,
			GetClientCertificate: issuer.GetClientCertificate,
			RootCAs:              pool,
			ServerName:           "localhost",
		}
		conn, err := grpc.NewClient(svc.Address(),
			grpc.WithTransportCredentials(credentials.NewTLS(cliTLS)),
		)
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		defer conn.Close()
		client := pb.NewRevisionServiceClient(conn)
		resp, err := client.GetWatermark(ctx, &pb.GetWatermarkRequest{})
		if err != nil {
			t.Fatalf("GetWatermark: %v", err)
		}
		if resp.Watermark != 7 {
			t.Errorf("watermark = %d, want 7", resp.Watermark)
		}
	})
}
