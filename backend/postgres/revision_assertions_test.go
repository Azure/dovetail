// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"errors"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"
)

// Require authoritative abort evidence, not a SQLSTATE buried in an unknown
// outcome or an arbitrary joined error. Only the two portable rejection causes
// below qualify; unrelated guarded writes permit serialization abort only.
func isPreparationAbort(err error, observationChanged bool) bool {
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
				return confirmed && observationChanged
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

func requirePreparationAbort(t *testing.T, result *backend.CommitBatchResult, err error, tx backend.RevisionOutcomeTxn, observationChanged bool) {
	t.Helper()
	require.Nil(t, result)
	require.True(t, isPreparationAbort(err, observationChanged), "expected definitive preparation/serialization abort, got %v", err)
	require.Equal(t, backend.RevisionOutcomeAborted, tx.TransactionOutcome())
}

func TestPreparationAbortEvidence(t *testing.T) {
	t.Parallel()
	abort := func(err error) error {
		return &backend.RevisionOutcomeError{Outcome: backend.RevisionOutcomeAborted, Err: err}
	}
	unknown := &backend.RevisionOutcomeError{Outcome: backend.RevisionOutcomeUnknown, Err: &pgconn.PgError{Code: "40001"}}
	for _, tc := range []struct {
		name          string
		err           error
		changed, want bool
	}{
		{"changed", abort(backend.ErrRevisionPreparationChanged), true, true},
		{"serialization", fmt.Errorf("commit: %w", abort(&pgconn.PgError{Code: "40001"})), true, true},
		{"unrelated serialization", abort(&pgconn.PgError{Code: "40001"}), false, true},
		{"unrelated observation error", abort(backend.ErrRevisionPreparationChanged), false, false},
		{"unknown serialization", unknown, true, false},
		{"nested unknown", abort(unknown), true, false},
		{"unclassified serialization", &pgconn.PgError{Code: "40001"}, true, false},
		{"arbitrary", abort(errors.New("40001")), true, false},
		{"deadlock", abort(&pgconn.PgError{Code: "40P01"}), true, false},
		{"joined arbitrary", abort(errors.Join(&pgconn.PgError{Code: "40001"}, errors.New("other"))), true, false},
		{"nil", nil, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) { t.Parallel(); require.Equal(t, tc.want, isPreparationAbort(tc.err, tc.changed)) })
	}
}
