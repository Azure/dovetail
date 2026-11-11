// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/backend/postgres"
)

// TestMoveChunkSizerSplitsDownToTheFloor checks that a chunk that timed out
// is split, a quarter at a time, down to the minimum, and that a timeout at
// the minimum reports it.
func TestMoveChunkSizerSplitsDownToTheFloor(t *testing.T) {
	t.Parallel()
	var c moveChunkSizer
	assert.Equal(t, partitionMoveChunkKeys, c.size(), "the zero value starts at the default")
	var sizes []int
	for c.split() {
		sizes = append(sizes, c.size())
	}
	assert.Equal(t, []int{2500, 625, 156, 39, partitionMoveMinChunkKeys}, sizes)
	assert.False(t, c.split(), "the minimum stays the minimum")
	assert.Equal(t, partitionMoveMinChunkKeys, c.size())
}

func TestMoveChunkSizerObserve(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		start   int
		keys    int
		elapsed time.Duration
		want    int
	}{
		{name: "on target", start: 1000, keys: 1000, elapsed: time.Second, want: 1000},
		{name: "fast grows towards the target", start: 1000, keys: 1000, elapsed: 800 * time.Millisecond, want: 1250},
		{name: "grows at most twofold", start: 1000, keys: 1000, elapsed: time.Millisecond, want: 2000},
		{name: "an instant chunk doubles", start: 1000, keys: 1000, elapsed: 0, want: 2000},
		{name: "slow shrinks towards the target", start: 1000, keys: 1000, elapsed: 1250 * time.Millisecond, want: 800},
		{name: "shrinks at most by half", start: 1000, keys: 1000, elapsed: 4 * time.Second, want: 500},
		{name: "a short last chunk does not grow it", start: 1000, keys: 10, elapsed: time.Millisecond, want: 1000},
		{name: "a slow short chunk shrinks it", start: 1000, keys: 500, elapsed: time.Second, want: 500},
		{name: "never above the maximum", start: partitionMoveMaxChunkKeys, keys: partitionMoveMaxChunkKeys, elapsed: time.Millisecond, want: partitionMoveMaxChunkKeys},
		{name: "never below the minimum", start: partitionMoveMinChunkKeys, keys: partitionMoveMinChunkKeys, elapsed: time.Minute, want: partitionMoveMinChunkKeys},
		{name: "an empty chunk changes nothing", start: 1000, keys: 0, elapsed: time.Second, want: 1000},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			c := moveChunkSizer{keys: tt.start}
			c.observe(tt.keys, tt.elapsed)
			assert.Equal(t, tt.want, c.size())
		})
	}
}

// TestMoveChunkSizerRecovers checks that after a run of timeouts the size
// climbs back once chunks are fast again, and that test bounds hold.
func TestMoveChunkSizerRecovers(t *testing.T) {
	t.Parallel()
	c := moveChunkSizer{}
	for c.split() {
	}
	for range 20 {
		c.observe(c.size(), 100*time.Millisecond)
	}
	assert.Equal(t, partitionMoveMaxChunkKeys, c.size(), "fast chunks grow back to the maximum")

	bounded := moveChunkSizer{keys: 4, minKeys: 1, maxKeys: 4}
	bounded.observe(4, time.Millisecond)
	assert.Equal(t, 4, bounded.size())
	assert.True(t, bounded.split())
	assert.Equal(t, 1, bounded.size())
	assert.False(t, bounded.split())
}

func TestLogKey(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "(start)", logKey(nil))
	assert.Equal(t, `"/registry/a"`, logKey([]byte("/registry/a")))
	long := make([]byte, 100)
	for i := range long {
		long[i] = 'x'
	}
	assert.Equal(t, `"`+string(long[:64])+`"...`, logKey(long))
}

func TestRevisionOutcomeUnknown(t *testing.T) {
	t.Parallel()
	unknown := fmt.Errorf("failed to move survivors: %w", &backend.RevisionOutcomeError{Outcome: backend.RevisionOutcomeUnknown, Err: context.DeadlineExceeded})
	aborted := fmt.Errorf("failed to move survivors: %w", &backend.RevisionOutcomeError{Outcome: backend.RevisionOutcomeAborted, Err: context.DeadlineExceeded})
	assert.True(t, revisionOutcomeUnknown(unknown))
	assert.False(t, revisionOutcomeUnknown(aborted))
	assert.False(t, revisionOutcomeUnknown(context.DeadlineExceeded))
	assert.True(t, postgres.IsKVEventsMoveTimeout(aborted), "an aborted deadline is a move timeout")
}
