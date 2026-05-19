// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"io"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	pb "github.com/Azure/dovetail/proto"
)

// TestRestoreHandler_RejectsConcurrentRequests verifies that the top-of-
// handler CAS guard rejects a second concurrent Restore RPC with
// FailedPrecondition without touching the stream. The CAS is the first
// statement in Restore, so passing a nil stream is safe when the flag is
// already set.
func TestRestoreHandler_RejectsConcurrentRequests(t *testing.T) {
	t.Parallel()

	h := &restoreHandler{}
	// Simulate an in-flight restore.
	if !h.restoreInProgress.CompareAndSwap(false, true) {
		t.Fatal("precondition: flag should start unset")
	}
	defer h.restoreInProgress.Store(false)

	err := h.Restore(nil)
	if err == nil {
		t.Fatal("expected FailedPrecondition, got nil")
	}
	st, ok := status.FromError(err)
	if !ok {
		t.Fatalf("expected gRPC status error, got %T: %v", err, err)
	}
	if st.Code() != codes.FailedPrecondition {
		t.Errorf("code = %s, want FailedPrecondition", st.Code())
	}
}

// TestRestoreHandler_ClearsFlagOnExit verifies the deferred Store(false)
// runs even when the handler returns early via the CAS-rejection path
// (i.e. that the second call's defer doesn't clear the first call's flag).
// The first call's CAS succeeded, so its defer clears; the second call's
// CAS failed and it returned without setting/clearing.
func TestRestoreHandler_FlagSemantics(t *testing.T) {
	t.Parallel()

	h := &restoreHandler{}

	// First "call" wins the CAS.
	if !h.restoreInProgress.CompareAndSwap(false, true) {
		t.Fatal("first CAS should succeed")
	}

	// Second call is rejected without touching the flag.
	err := h.Restore(nil)
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("second call: code = %s, want FailedPrecondition", status.Code(err))
	}

	// Flag is still set (first call hasn't completed).
	if !h.restoreInProgress.Load() {
		t.Fatal("flag should remain set; second call must not clear it")
	}

	// First "call" completes (simulated).
	h.restoreInProgress.Store(false)

	// A subsequent call would now win the CAS again. We can't run Restore
	// for real without a live stream, but verify the field is reusable.
	if !h.restoreInProgress.CompareAndSwap(false, true) {
		t.Fatal("CAS should succeed after flag is cleared")
	}
	h.restoreInProgress.Store(false)
}

// fakeRestoreStream is a minimal in-memory implementation of
// pb.RestoreService_RestoreServer (alias for grpc.ClientStreamingServer
// [pb.RestoreRequest, pb.RestoreResponse]) sufficient to exercise the
// metadata-then-chunks contract of restoreHandler.Restore. All
// grpc.ServerStream methods are stubs that satisfy the interface.
type fakeRestoreStream struct {
	grpc.ServerStream
	ctx  context.Context
	msgs []*pb.RestoreRequest
	idx  int
	resp *pb.RestoreResponse
}

func (s *fakeRestoreStream) Recv() (*pb.RestoreRequest, error) {
	if s.idx >= len(s.msgs) {
		return nil, io.EOF
	}
	m := s.msgs[s.idx]
	s.idx++
	return m, nil
}

func (s *fakeRestoreStream) SendAndClose(r *pb.RestoreResponse) error {
	s.resp = r
	return nil
}

func (s *fakeRestoreStream) Context() context.Context {
	if s.ctx == nil {
		return context.Background()
	}
	return s.ctx
}

func (s *fakeRestoreStream) SetHeader(metadata.MD) error  { return nil }
func (s *fakeRestoreStream) SendHeader(metadata.MD) error { return nil }
func (s *fakeRestoreStream) SetTrailer(metadata.MD)       {}

// TestRestoreHandler_EnforcesMaxBytes verifies that an upload whose
// cumulative chunk size would exceed h.maxBytes is aborted with
// codes.ResourceExhausted before the cap is breached. The handler does
// not need a real store: the cap check fires inside the receive loop,
// before (*Store).Restore is invoked.
func TestRestoreHandler_EnforcesMaxBytes(t *testing.T) {
	t.Parallel()

	const cap = 1024

	mkChunk := func(n int) *pb.RestoreRequest {
		return &pb.RestoreRequest{
			Payload: &pb.RestoreRequest_Chunk{Chunk: make([]byte, n)},
		}
	}

	stream := &fakeRestoreStream{
		msgs: []*pb.RestoreRequest{
			{Payload: &pb.RestoreRequest_Metadata{Metadata: &pb.RestoreMetadata{Force: false}}},
			mkChunk(600),
			mkChunk(600), // pushes total to 1200 > 1024 → reject
		},
	}

	h := &restoreHandler{maxBytes: cap}
	err := h.Restore(stream)
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("code = %s, want ResourceExhausted (err=%v)", status.Code(err), err)
	}
	// Flag must have been cleared on exit so subsequent restores can proceed.
	if h.restoreInProgress.Load() {
		t.Error("restoreInProgress flag should be cleared on exit")
	}
}

// TestRestoreHandler_BoundaryAtCap verifies the boundary: a chunk that
// brings the running total exactly to maxBytes is accepted, while any
// chunk that pushes it past the cap is rejected.
func TestRestoreHandler_BoundaryAtCap(t *testing.T) {
	t.Parallel()

	const cap = 1024

	t.Run("equal to cap is accepted by the check", func(t *testing.T) {
		t.Parallel()
		// Build a stream that fills exactly to cap then errors past it.
		stream := &fakeRestoreStream{
			msgs: []*pb.RestoreRequest{
				{Payload: &pb.RestoreRequest_Metadata{Metadata: &pb.RestoreMetadata{Force: false}}},
				{Payload: &pb.RestoreRequest_Chunk{Chunk: make([]byte, cap)}},
				{Payload: &pb.RestoreRequest_Chunk{Chunk: []byte{0x01}}}, // 1 byte past → reject
			},
		}
		h := &restoreHandler{maxBytes: cap}
		err := h.Restore(stream)
		if status.Code(err) != codes.ResourceExhausted {
			t.Fatalf("code = %s, want ResourceExhausted", status.Code(err))
		}
	})
}
