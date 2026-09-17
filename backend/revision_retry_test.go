// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package backend

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"
)

func TestRevisionAbortRetryPolicy(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		err      error
		attempts int
		changed  bool
	}{
		{"serialization", &RevisionOutcomeError{Outcome: RevisionOutcomeAborted, Err: &pgconn.PgError{Code: "40001"}}, 2, false},
		{"deadlock", &RevisionOutcomeError{Outcome: RevisionOutcomeAborted, Err: &pgconn.PgError{Code: "40P01"}}, 2, false},
		{"unknown nested serialization", &RevisionOutcomeError{Outcome: RevisionOutcomeUnknown, Err: &pgconn.PgError{Code: "40001"}}, 1, false},
		{"unclassified", &pgconn.PgError{Code: "40001"}, 1, false},
		{"changed token", &RevisionOutcomeError{Outcome: RevisionOutcomeAborted, Err: &pgconn.PgError{Code: "40001"}}, 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			token := RevisionToken{Epoch: 1, Owner: "owner"}
			attempts, loads := 0, 0
			err := RetryRevisionOperation(t.Context(), token, "test", func(context.Context) (RevisionState, error) {
				loads++
				state := RevisionState{Token: token, Active: true, Open: true, Ready: true}
				if tc.changed {
					state.Token.Epoch++
				}
				return state, nil
			}, func(ctx context.Context) error {
				attempts++
				deadline, ok := ctx.Deadline()
				require.True(t, ok)
				require.LessOrEqual(t, time.Until(deadline), 5*time.Second)
				if attempts == 1 {
					return tc.err
				}
				return nil
			})
			require.Equal(t, tc.attempts, attempts)
			if tc.attempts == 2 {
				require.NoError(t, err)
				require.Equal(t, 1, loads)
			} else {
				require.Error(t, err)
			}
		})
	}
}

func TestRevisionRetryLimitAndCancellation(t *testing.T) {
	t.Parallel()
	token := RevisionToken{Epoch: 1, Owner: "owner"}
	load := func(context.Context) (RevisionState, error) {
		return RevisionState{Token: token, Active: true, Open: true, Ready: true}, nil
	}
	abort := &RevisionOutcomeError{Outcome: RevisionOutcomeAborted, Err: &pgconn.PgError{Code: "40001"}}
	attempts := 0
	err := RetryRevisionOperation(t.Context(), token, "test", load, func(context.Context) error { attempts++; return abort })
	require.Equal(t, 10, attempts)
	require.ErrorIs(t, err, abort)
	ctx, cancel := context.WithCancel(t.Context())
	attempts = 0
	err = RetryRevisionOperation(ctx, token, "test", load, func(context.Context) error { attempts++; cancel(); return abort })
	require.Equal(t, 1, attempts)
	require.Error(t, err)
	ctx, cancel = context.WithTimeout(t.Context(), time.Millisecond)
	defer cancel()
	attempts = 0
	err = RetryRevisionOperation(ctx, token, "test", load, func(ctx context.Context) error { attempts++; <-ctx.Done(); return errors.Join(abort, ctx.Err()) })
	require.Equal(t, 1, attempts)
	require.Error(t, err)
}
