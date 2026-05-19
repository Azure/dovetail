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
)

func TestLocalRevisionClient_AllocateRevisions(t *testing.T) {
	t.Parallel()

	t.Run("allocates from sequencer", func(t *testing.T) {
		t.Parallel()
		seq := newTestRevisionSequencer()
		seq.nextRevision.Store(99) // After Add(1), end=100, start=100
		seq.upperBound.Store(200)
		client := NewLocalRevisionClient(seq)

		start, end, err := client.AllocateRevisions(context.Background(), 1)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		if start != 100 {
			t.Errorf("start = %d, expected 100", start)
		}
		if end != 100 {
			t.Errorf("end = %d, expected 100", end)
		}
	})
}

func TestLocalRevisionClient_MarkComplete(t *testing.T) {
	t.Parallel()

	t.Run("marks complete", func(t *testing.T) {
		t.Parallel()
		seq := newTestRevisionSequencer()
		seq.visibleRevision.Store(99)
		client := NewLocalRevisionClient(seq)

		err := client.MarkComplete(context.Background(), []int64{100})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("handles empty list", func(t *testing.T) {
		t.Parallel()
		seq := newTestRevisionSequencer()
		client := NewLocalRevisionClient(seq)

		err := client.MarkComplete(context.Background(), []int64{})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})
}

func TestLocalRevisionClient_GetWatermark(t *testing.T) {
	t.Parallel()

	t.Run("returns watermark", func(t *testing.T) {
		t.Parallel()
		seq := newTestRevisionSequencer()
		seq.visibleRevision.Store(54321)
		client := NewLocalRevisionClient(seq)

		wm, err := client.GetWatermark(context.Background())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if wm != 54321 {
			t.Errorf("watermark = %d, expected 54321", wm)
		}
	})
}

func TestLocalRevisionClient_Close(t *testing.T) {
	t.Parallel()

	t.Run("close is no-op", func(t *testing.T) {
		t.Parallel()
		seq := newTestRevisionSequencer()
		client := NewLocalRevisionClient(seq)

		err := client.Close()
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		// Can close multiple times
		err = client.Close()
		if err != nil {
			t.Fatalf("unexpected error on second close: %v", err)
		}
	})
}

func TestRemoteRevisionClient_NotConnected(t *testing.T) {
	t.Parallel()

	t.Run("AllocateRevisions returns error when not connected", func(t *testing.T) {
		t.Parallel()
		le := &LeaderElection{}
		client := NewRemoteRevisionClient(le, nil)

		_, _, err := client.AllocateRevisions(context.Background(), 1)
		if err == nil {
			t.Error("expected error when not connected")
		}
	})

	t.Run("MarkComplete returns error when not connected", func(t *testing.T) {
		t.Parallel()
		le := &LeaderElection{}
		client := NewRemoteRevisionClient(le, nil)

		err := client.MarkComplete(context.Background(), []int64{1})
		if err == nil {
			t.Error("expected error when not connected")
		}
	})

	t.Run("GetWatermark returns error when not connected", func(t *testing.T) {
		t.Parallel()
		le := &LeaderElection{}
		client := NewRemoteRevisionClient(le, nil)

		_, err := client.GetWatermark(context.Background())
		if err == nil {
			t.Error("expected error when not connected")
		}
	})
}

func TestRemoteRevisionClient_Close(t *testing.T) {
	t.Parallel()

	t.Run("close when not connected", func(t *testing.T) {
		t.Parallel()
		le := &LeaderElection{}
		client := NewRemoteRevisionClient(le, nil)

		err := client.Close()
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})
}

func TestRemoteRevisionClient_LeaderAddress(t *testing.T) {
	t.Parallel()

	t.Run("returns empty when not connected", func(t *testing.T) {
		t.Parallel()
		le := &LeaderElection{}
		client := NewRemoteRevisionClient(le, nil)

		addr := client.LeaderAddress()
		if addr != "" {
			t.Errorf("leader address = %q, expected empty", addr)
		}
	})
}

func TestRemoteRevisionClient_Integration(t *testing.T) {
	t.Parallel()

	t.Run("connects and communicates with service", func(t *testing.T) {
		t.Parallel()

		// Create sequencer and service
		seq := newTestRevisionSequencer()
		seq.visibleRevision.Store(500)
		seq.nextRevision.Store(499) // After Add(1), end=500, start=500
		seq.upperBound.Store(600)
		svc := NewRevisionService(seq)

		err := svc.Start(":0", nil)
		if err != nil {
			t.Fatalf("failed to start service: %v", err)
		}
		defer svc.Stop()

		// Create client with mock leader election that returns our service address
		le := &LeaderElection{}
		client := NewRemoteRevisionClient(le, nil)

		// Manually connect to the service
		err = client.connectToLeader(svc.Address())
		if err != nil {
			t.Fatalf("failed to connect: %v", err)
		}
		defer client.Close()

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		// Test GetWatermark
		wm, err := client.GetWatermark(ctx)
		if err != nil {
			t.Fatalf("GetWatermark failed: %v", err)
		}
		if wm != 500 {
			t.Errorf("watermark = %d, expected 500", wm)
		}

		// Test AllocateRevisions
		start, end, err := client.AllocateRevisions(ctx, 1)
		if err != nil {
			t.Fatalf("AllocateRevisions failed: %v", err)
		}
		if start != 500 {
			t.Errorf("start = %d, expected 500", start)
		}
		if end != 500 {
			t.Errorf("end = %d, expected 500", end)
		}

		// Test MarkComplete
		err = client.MarkComplete(ctx, []int64{500})
		if err != nil {
			t.Fatalf("MarkComplete failed: %v", err)
		}

		// Verify leader address is set
		if client.LeaderAddress() != svc.Address() {
			t.Errorf("leader address = %q, expected %q", client.LeaderAddress(), svc.Address())
		}
	})
}

func TestRemoteRevisionClient_TLS_RoundTrip(t *testing.T) {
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
	seq.visibleRevision.Store(42)
	seq.nextRevision.Store(41)
	seq.upperBound.Store(100)
	svc := NewRevisionService(seq)
	if err := svc.Start("127.0.0.1:0", srvTLS); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer svc.Stop()

	cliTLS := &tls.Config{
		MinVersion:           tls.VersionTLS12,
		GetClientCertificate: issuer.GetClientCertificate,
		RootCAs:              pool,
		ServerName:           "localhost",
	}

	le := &LeaderElection{}
	client := NewRemoteRevisionClient(le, cliTLS)
	if err := client.connectToLeader(svc.Address()); err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	wm, err := client.GetWatermark(ctx)
	if err != nil {
		t.Fatalf("GetWatermark: %v", err)
	}
	if wm != 42 {
		t.Errorf("watermark = %d, want 42", wm)
	}
}

func TestRemoteRevisionClient_TLS_RejectsPlaintextServer(t *testing.T) {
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

	// Plaintext server.
	seq := newTestRevisionSequencer()
	seq.visibleRevision.Store(1)
	svc := NewRevisionService(seq)
	if err := svc.Start("127.0.0.1:0", nil); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer svc.Stop()

	cliTLS := &tls.Config{
		MinVersion:           tls.VersionTLS12,
		GetClientCertificate: issuer.GetClientCertificate,
		RootCAs:              pool,
		ServerName:           "localhost",
	}

	le := &LeaderElection{}
	client := NewRemoteRevisionClient(le, cliTLS)
	if err := client.connectToLeader(svc.Address()); err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, err := client.GetWatermark(ctx); err == nil {
		t.Fatal("expected error: TLS client must not succeed against plaintext server")
	}
}
