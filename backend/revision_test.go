// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package backend

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestRevisionExecutionLimits(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name   string
		limits RevisionExecutionLimits
		valid  bool
	}{
		{"zero", RevisionExecutionLimits{}, false},
		{"valid", RevisionExecutionLimits{MaxStatements: 3, StatementTimeout: time.Second, IdleTimeout: time.Second}, true},
		{"no budget", RevisionExecutionLimits{MaxStatements: 0, StatementTimeout: time.Second, IdleTimeout: time.Second}, false},
		{"no idle bound", RevisionExecutionLimits{MaxStatements: 3, StatementTimeout: time.Second, IdleTimeout: 0}, false},
		{"sub millisecond", RevisionExecutionLimits{MaxStatements: 3, StatementTimeout: time.Microsecond, IdleTimeout: time.Second}, false},
		{"overflow", RevisionExecutionLimits{MaxStatements: 3, StatementTimeout: time.Duration(2147483648) * time.Millisecond, IdleTimeout: time.Second}, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if tt.valid {
				require.NoError(t, tt.limits.Validate())
			} else {
				require.ErrorIs(t, tt.limits.Validate(), ErrRevisionLimit)
			}
		})
	}
}

func TestRevisionTokenAndOutcome(t *testing.T) {
	t.Parallel()
	require.False(t, (RevisionToken{}).Valid())
	require.False(t, (RevisionToken{Epoch: 1}).Valid())
	require.False(t, (RevisionToken{Epoch: -1, Owner: "owner"}).Valid())
	require.True(t, (RevisionToken{Epoch: 1, Owner: "owner"}).Valid())
	err := &RevisionOutcomeError{Outcome: RevisionOutcomeUnknown, Err: context.DeadlineExceeded}
	require.True(t, errors.Is(err, context.DeadlineExceeded))
	require.False(t, IsRetriableError(err))
}
