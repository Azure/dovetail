// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"testing"
	"time"

	pb "github.com/Azure/dovetail/proto"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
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
		err := svc.Start(":0")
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

		err := svc.Start(":0")
		if err != nil {
			t.Fatalf("failed to start: %v", err)
		}
		defer svc.Stop()

		err = svc.Start(":0")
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

		err := svc.Start(":0")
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
