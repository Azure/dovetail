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
		{"valid", RevisionExecutionLimits{3, time.Second, time.Second}, true},
		{"no budget", RevisionExecutionLimits{0, time.Second, time.Second}, false},
		{"no idle bound", RevisionExecutionLimits{3, time.Second, 0}, false},
		{"sub millisecond", RevisionExecutionLimits{3, time.Microsecond, time.Second}, false},
		{"overflow", RevisionExecutionLimits{3, time.Duration(2147483648) * time.Millisecond, time.Second}, false},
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
