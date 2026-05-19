// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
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
