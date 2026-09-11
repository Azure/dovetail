// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package backend

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestRangeRequestMarker(t *testing.T) {
	t.Parallel()
	parent, cancel := context.WithDeadline(context.Background(), time.Now().Add(time.Minute))
	defer cancel()
	marked := WithRangeRequest(parent)
	child, cancelChild := context.WithCancel(marked)
	defer cancelChild()
	tests := []struct {
		name string
		ctx  context.Context
		want bool
	}{
		{name: "unmarked", ctx: parent},
		{name: "marked", ctx: marked, want: true},
		{name: "derived", ctx: child, want: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tt.want, IsRangeRequest(tt.ctx))
		})
	}
	deadline, _ := parent.Deadline()
	markedDeadline, ok := marked.Deadline()
	require.True(t, ok)
	require.Equal(t, deadline, markedDeadline)
	cancel()
	require.ErrorIs(t, marked.Err(), context.Canceled)
}
