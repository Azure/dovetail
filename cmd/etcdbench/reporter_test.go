// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package main

import (
	"bytes"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestReporterSummary(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name             string
		record           func(*Reporter)
		elapsed          time.Duration
		contains, absent []string
	}{
		{
			name:     "batch-only watch events",
			record:   func(r *Reporter) { r.RecordBatch(OpWatch, 123); r.RecordError(OpWatch) },
			elapsed:  2 * time.Second,
			contains: []string{"--- watch_delivery ---", "count:      123 (errors: 1)", "61.5 events/s", "latency:    not sampled"},
			absent:   []string{"p50:", "p95:", "p99:", "max:"},
		},
		{
			name:     "error-only",
			record:   func(r *Reporter) { r.RecordError(OpPut) },
			elapsed:  time.Second,
			contains: []string{"--- put ---", "count:      0 (errors: 1)", "0.0 ops/s"},
			absent:   []string{"p50:"},
		},
		{
			name:     "mixed samples and batches",
			record:   func(r *Reporter) { r.Record(OpPut, time.Millisecond); r.RecordBatch(OpPut, 9) },
			elapsed:  2 * time.Second,
			contains: []string{"count:      10", "5.0 ops/s", "samples:    1", "p50:        1ms"},
		},
		{
			name: "union sorted",
			record: func(r *Reporter) {
				r.RecordBatch(OpWatch, 2)
				r.Record(OpPut, time.Millisecond)
				r.RecordError(OpDelete)
			},
			elapsed:  time.Second,
			contains: []string{"--- delete ---", "--- put ---", "--- watch_delivery ---"},
		},
		{
			name:     "zero duration",
			record:   func(r *Reporter) { r.RecordBatch(OpWatch, 1) },
			contains: []string{"0.0 events/s"},
			absent:   []string{"NaN", "Inf", "p50:"},
		},
		{
			name:     "samples-only union",
			record:   func(r *Reporter) { r.samples[OpRange] = []time.Duration{time.Millisecond} },
			elapsed:  time.Second,
			contains: []string{"--- range ---", "count:      1", "1.0 ops/s", "p99:        1ms"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			r := NewReporter()
			test.record(r)
			var out bytes.Buffer
			r.report(&out, test.elapsed)
			for _, text := range test.contains {
				assert.Contains(t, out.String(), text)
			}
			for _, text := range test.absent {
				assert.NotContains(t, out.String(), text)
			}
		})
	}
}
