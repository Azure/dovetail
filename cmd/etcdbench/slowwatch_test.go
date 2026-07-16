// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package main

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSlowWatchDefaults(t *testing.T) {
	t.Parallel()

	cfg := DefaultConfig()
	assert.Equal(t, "/registry/slowwatch/dovetail-bench/", cfg.SlowWatchPrefix)
	assert.Equal(t, 10000, cfg.SlowWatchKeys)
	assert.Equal(t, 1, cfg.SlowWatchFastWatchers)
	assert.Equal(t, 1, cfg.SlowWatchSlowWatchers)
	assert.Equal(t, 2000, cfg.SlowWatchConsumeQPS)
	assert.Zero(t, cfg.SlowWatchPauseAfter)
	assert.Equal(t, 5*time.Second, cfg.SlowWatchPauseDuration)
	assert.Zero(t, cfg.SlowWatchPauseInterval)
	assert.Equal(t, 2*time.Minute, cfg.SlowWatchDrainTimeout)
}

func TestValidateSlowWatchConfig(t *testing.T) {
	t.Parallel()

	valid := DefaultConfig()
	require.NoError(t, validateSlowWatchConfig(valid))

	tests := []struct {
		name string
		edit func(*Config)
	}{
		{name: "empty prefix", edit: func(cfg *Config) { cfg.SlowWatchPrefix = "" }},
		{name: "keys", edit: func(cfg *Config) { cfg.SlowWatchKeys = 0 }},
		{name: "fast watchers", edit: func(cfg *Config) { cfg.SlowWatchFastWatchers = 0 }},
		{name: "slow watchers", edit: func(cfg *Config) { cfg.SlowWatchSlowWatchers = 0 }},
		{name: "consume QPS", edit: func(cfg *Config) { cfg.SlowWatchConsumeQPS = -1 }},
		{name: "write QPS", edit: func(cfg *Config) { cfg.QPS = 0 }},
		{name: "concurrency", edit: func(cfg *Config) { cfg.Concurrency = 0 }},
		{name: "value size", edit: func(cfg *Config) { cfg.ValueSize = slowWatchValueHeaderSize - 1 }},
		{name: "duration", edit: func(cfg *Config) { cfg.SteadyDuration = 0 }},
		{name: "drain timeout", edit: func(cfg *Config) { cfg.SlowWatchDrainTimeout = 0 }},
		{name: "negative pause after", edit: func(cfg *Config) { cfg.SlowWatchPauseAfter = -time.Second }},
		{name: "missing pause duration", edit: func(cfg *Config) {
			cfg.SlowWatchPauseAfter = time.Second
			cfg.SlowWatchPauseDuration = 0
		}},
		{name: "periodic pause without first pause", edit: func(cfg *Config) {
			cfg.SlowWatchPauseAfter = 0
			cfg.SlowWatchPauseInterval = 10 * time.Second
		}},
		{name: "overlapping periodic pauses", edit: func(cfg *Config) {
			cfg.SlowWatchPauseAfter = time.Second
			cfg.SlowWatchPauseDuration = 5 * time.Second
			cfg.SlowWatchPauseInterval = 5 * time.Second
		}},
		{name: "no slow behavior", edit: func(cfg *Config) {
			cfg.SlowWatchConsumeQPS = 0
			cfg.SlowWatchPauseAfter = 0
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			cfg := valid
			test.edit(&cfg)
			require.Error(t, validateSlowWatchConfig(cfg))
		})
	}

	pauseOnly := valid
	pauseOnly.SlowWatchConsumeQPS = 0
	pauseOnly.SlowWatchPauseAfter = time.Second
	require.NoError(t, validateSlowWatchConfig(pauseOnly))
}

func TestSlowWatchValueRoundTrip(t *testing.T) {
	t.Parallel()

	writtenAt := time.Unix(123, 456)
	value := encodeSlowWatchValue(42, writtenAt, 128)
	sequence, decodedTime, err := decodeSlowWatchValue(value)
	require.NoError(t, err)
	assert.Equal(t, int64(42), sequence)
	assert.Equal(t, writtenAt, decodedTime)
	assert.Len(t, value, 128)

	_, _, err = decodeSlowWatchValue([]byte("not slowwatch"))
	require.Error(t, err)
}

func TestSequenceSetTracksDuplicatesAndMissing(t *testing.T) {
	t.Parallel()

	var expected sequenceSet
	var observed sequenceSet
	for sequence := int64(1); sequence <= 130; sequence++ {
		assert.False(t, expected.add(sequence))
		if sequence != 2 && sequence != 65 && sequence != 130 {
			assert.False(t, observed.add(sequence))
		}
	}
	assert.True(t, observed.add(64))
	assert.Equal(t, int64(3), observed.countMissingFrom(&expected))
	assert.Equal(t, int64(129), observed.maxSequence())
}

func TestSlowWatchObserverTracksDuplicatesGapsAndCatchup(t *testing.T) {
	t.Parallel()

	var successful sequenceSet
	for sequence := int64(1); sequence <= 4; sequence++ {
		successful.add(sequence)
	}
	observer := newSlowWatchObserver("slow-1", "slow")
	writtenAt := time.Now().Add(-time.Millisecond)
	observer.observe(1, writtenAt)
	observer.observe(3, writtenAt)
	observer.observe(3, writtenAt)

	assert.Equal(t, int64(2), observer.unique.Load())
	assert.Equal(t, int64(1), observer.duplicates.Load())
	assert.Equal(t, int64(2), observer.seen.countMissingFrom(&successful))

	observer.startCatchup(4, &successful, time.Now())
	observer.observe(2, writtenAt)
	observer.observe(4, writtenAt)

	observer.catchupMu.Lock()
	defer observer.catchupMu.Unlock()
	assert.Zero(t, observer.catchupRemain)
	assert.Len(t, observer.catchups, 1)
}

func TestPauseControllerWaitsUntilResume(t *testing.T) {
	t.Parallel()

	controller := newPauseController()
	controller.setPaused(true)
	done := make(chan error, 1)
	go func() {
		var acknowledged int64
		done <- controller.wait(context.Background(), &acknowledged)
	}()

	select {
	case <-done:
		t.Fatal("wait returned while paused")
	case <-time.After(10 * time.Millisecond):
	}
	controller.setPaused(false)
	require.NoError(t, <-done)
	assert.Equal(t, int64(1), controller.pauses.Load())
}

func TestPauseControllerCancellation(t *testing.T) {
	t.Parallel()

	controller := newPauseController()
	controller.setPaused(true)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	var acknowledged int64
	require.ErrorIs(t, controller.wait(ctx, &acknowledged), context.Canceled)
}

func TestLatencyHistogram(t *testing.T) {
	t.Parallel()

	histogram := newLatencyHistogram()
	for _, value := range []time.Duration{time.Millisecond, 5 * time.Millisecond, 20 * time.Millisecond, time.Second} {
		histogram.observe(value)
	}
	assert.Equal(t, 5*time.Millisecond, histogram.percentile(50))
	assert.Equal(t, time.Second, histogram.percentile(99))
	assert.Equal(t, time.Second, histogram.max())
}
