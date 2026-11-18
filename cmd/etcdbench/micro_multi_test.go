// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package main

import (
	"context"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseMicroShard(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name       string
		in         string
		wantShard  int
		wantShards int
		wantErr    bool
	}{
		{name: "unset", in: "", wantShard: 0, wantShards: 1},
		{name: "first of four", in: "0/4", wantShard: 0, wantShards: 4},
		{name: "last of four", in: "3/4", wantShard: 3, wantShards: 4},
		{name: "index equals count", in: "4/4", wantErr: true},
		{name: "negative index", in: "-1/4", wantErr: true},
		{name: "zero shards", in: "0/0", wantErr: true},
		{name: "no slash", in: "2", wantErr: true},
		{name: "non-numeric", in: "a/b", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			shard, shards, err := parseMicroShard(tt.in)
			if tt.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.wantShard, shard)
			assert.Equal(t, tt.wantShards, shards)
		})
	}
}

func TestMicroHistogramPercentileWithinBucket(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(1, 2))
	samples := make([]time.Duration, 50000)
	for i := range samples {
		// Log-normal-ish spread from ~100µs to ~50ms.
		samples[i] = time.Duration(100*(1+rng.ExpFloat64()*rng.ExpFloat64()*20)) * time.Microsecond
	}
	slices.Sort(samples)
	h := newMicroHistogram(samples)
	for _, p := range []float64{50, 90, 99, 99.9} {
		exact := percentile(samples, p)
		got := h.percentile(p)
		assert.GreaterOrEqual(t, got, exact, "p%v", p)
		assert.LessOrEqual(t, float64(got), float64(exact)*microHistogramRatio*1.0001, "p%v", p)
	}
}

func TestMicroHistogramBucketsAscendingAndComplete(t *testing.T) {
	t.Parallel()
	samples := []time.Duration{0, 500 * time.Nanosecond, time.Microsecond, 2 * time.Microsecond, time.Millisecond, time.Millisecond, time.Second}
	h := newMicroHistogram(samples)
	var total int64
	for i, b := range h.Buckets {
		total += b[1]
		if i > 0 {
			assert.Greater(t, b[0], h.Buckets[i-1][0])
		}
	}
	assert.Equal(t, int64(len(samples)), total)
	assert.Equal(t, int64(0), h.Buckets[0][0], "samples up to 1µs share bucket 0")
	assert.Equal(t, int64(3), h.Buckets[0][1])
}

func TestMicroHistogramEmpty(t *testing.T) {
	t.Parallel()
	h := newMicroHistogram(nil)
	assert.Equal(t, time.Duration(0), h.percentile(99))
	assert.NotNil(t, h.Buckets, "empty histograms marshal as [] rather than null")
}

func TestMicroCASShardsOwnDisjointKeys(t *testing.T) {
	t.Parallel()
	// Mirrors microCAS's ownership rule for every worker of every shard.
	const shards, c = 4, 8
	mc := MicroConfig{Keys: 10, Concurrency: []int{c}, Shards: shards}
	keys := mc.keyCount()
	require.Equal(t, shards*c, keys, "every worker owns at least one key")
	owner := map[int]int{}
	for shard := range shards {
		for idx := range c {
			g := shard*c + idx
			for k := g; k < keys; k += c * shards {
				prev, dup := owner[k]
				require.False(t, dup, "key %d owned by workers %d and %d", k, prev, g)
				owner[k] = g
			}
		}
	}
	assert.Len(t, owner, keys)
}

func TestWaitUntil(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	require.NoError(t, waitUntil(ctx, time.Now().Add(-500*time.Millisecond)), "slightly late starts run at once")
	require.Error(t, waitUntil(ctx, time.Now().Add(-5*time.Second)), "a missed start is an error")

	start := time.Now()
	require.NoError(t, waitUntil(ctx, start.Add(50*time.Millisecond)))
	assert.GreaterOrEqual(t, time.Since(start), 50*time.Millisecond)

	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	require.ErrorIs(t, waitUntil(cancelled, time.Now().Add(time.Hour)), context.Canceled)
}
