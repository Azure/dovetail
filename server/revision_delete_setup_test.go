// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"errors"
	"fmt"
	"io"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"
)

// This fixture retries only a definitive preparation or serialization abort.
// Reject unknown receipts and joined errors even if they contain SQLSTATE 40001.
func runtimeDeleteSetupAbort(err error) bool {
	confirmed := false
	for err != nil {
		switch cause := err.(type) {
		case *backend.RevisionOutcomeError:
			if cause == nil || cause.Outcome != backend.RevisionOutcomeAborted {
				return false
			}
			confirmed = true
			err = cause.Err
		case *pgconn.PgError:
			return confirmed && cause != nil && cause.Code == "40001"
		default:
			if err == backend.ErrRevisionPreparationChanged {
				return confirmed
			}
			wrapper, ok := err.(interface{ Unwrap() error })
			if !ok {
				return false
			}
			err = wrapper.Unwrap()
		}
	}
	return false
}

func TestRuntimeDeleteSetupAbortEvidence(t *testing.T) {
	t.Parallel()
	aborted := func(err error) error {
		return &backend.RevisionOutcomeError{Outcome: backend.RevisionOutcomeAborted, Err: err}
	}
	unknown := &backend.RevisionOutcomeError{Outcome: backend.RevisionOutcomeUnknown, Err: &pgconn.PgError{Code: "40001"}}
	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		{"serialization", fmt.Errorf("commit: %w", aborted(&pgconn.PgError{Code: "40001"})), true},
		{"preparation changed", aborted(backend.ErrRevisionPreparationChanged), true},
		{"unknown", unknown, false},
		{"nested unknown", aborted(unknown), false},
		{"network", aborted(io.EOF), false},
		{"deadlock", aborted(&pgconn.PgError{Code: "40P01"}), false},
		{"term changed", aborted(backend.ErrRevisionAdmissionClosed), false},
		{"unclassified", &pgconn.PgError{Code: "40001"}, false},
		{"joined", aborted(errors.Join(&pgconn.PgError{Code: "40001"}, io.EOF)), false},
		{"nil", nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) { t.Parallel(); require.Equal(t, tc.want, runtimeDeleteSetupAbort(tc.err)) })
	}
}
