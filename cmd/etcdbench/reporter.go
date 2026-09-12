// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package main

import (
	"fmt"
	"io"
	"math"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// OpType identifies the type of etcd operation being measured.
type OpType string

const (
	OpPut    OpType = "put"
	OpTxn    OpType = "txn"
	OpRange  OpType = "range"
	OpList   OpType = "list"
	OpWatch  OpType = "watch_delivery"
	OpDelete OpType = "delete"
	OpLease  OpType = "lease"
)

// Reporter collects latency samples and error counts per operation type.
type Reporter struct {
	mu       sync.Mutex
	samples  map[OpType][]time.Duration
	errors   map[OpType]*atomic.Int64
	counters map[OpType]*atomic.Int64
}

// NewReporter creates a new Reporter instance.
func NewReporter() *Reporter {
	return &Reporter{
		samples:  make(map[OpType][]time.Duration),
		errors:   make(map[OpType]*atomic.Int64),
		counters: make(map[OpType]*atomic.Int64),
	}
}

// Record adds a latency sample for the given operation type.
func (r *Reporter) Record(op OpType, d time.Duration) {
	r.counter(op).Add(1)
	r.mu.Lock()
	r.samples[op] = append(r.samples[op], d)
	r.mu.Unlock()
}

// RecordBatch increments the counter for the given operation type by count,
// without recording individual latency samples. Use this for high-throughput
// paths where per-event latency is not meaningful (e.g., watch event consumption).
func (r *Reporter) RecordBatch(op OpType, count int) {
	r.counter(op).Add(int64(count))
}

// RecordError increments the error counter for the given operation type.
func (r *Reporter) RecordError(op OpType) {
	r.errorCounter(op).Add(1)
}

// Count returns the total number of successful operations for the given type.
func (r *Reporter) Count(op OpType) int64 {
	return r.counter(op).Load()
}

// ErrorCount returns the total number of errors for the given type.
func (r *Reporter) ErrorCount(op OpType) int64 {
	return r.errorCounter(op).Load()
}

func (r *Reporter) counter(op OpType) *atomic.Int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.counters[op] == nil {
		r.counters[op] = &atomic.Int64{}
	}
	return r.counters[op]
}

func (r *Reporter) errorCounter(op OpType) *atomic.Int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.errors[op] == nil {
		r.errors[op] = &atomic.Int64{}
	}
	return r.errors[op]
}

// Report prints a summary of all collected metrics.
func (r *Reporter) Report(elapsed time.Duration) {
	r.report(os.Stdout, elapsed)
}

func (r *Reporter) report(out io.Writer, elapsed time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()

	fmt.Fprintln(out, "\n==================== BENCHMARK RESULTS ====================")
	fmt.Fprintf(out, "Total duration: %s\n\n", elapsed.Round(time.Second))

	seen := make(map[OpType]bool)
	for op := range r.samples {
		seen[op] = true
	}
	for op := range r.counters {
		seen[op] = true
	}
	for op := range r.errors {
		seen[op] = true
	}
	ops := make([]OpType, 0, len(seen))
	for op := range seen {
		ops = append(ops, op)
	}
	sort.Slice(ops, func(i, j int) bool { return ops[i] < ops[j] })

	for _, op := range ops {
		samples := r.samples[op]
		sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })

		count := int64(len(samples))
		if c, ok := r.counters[op]; ok {
			count = c.Load()
		}
		errCount := int64(0)
		if c, ok := r.errors[op]; ok {
			errCount = c.Load()
		}
		throughput := float64(0)
		if elapsed > 0 {
			throughput = float64(count) / elapsed.Seconds()
		}

		fmt.Fprintf(out, "--- %s ---\n", op)
		fmt.Fprintf(out, "  count:      %d (errors: %d)\n", count, errCount)
		unit := "ops/s"
		if op == OpWatch {
			unit = "events/s"
		}
		fmt.Fprintf(out, "  throughput: %.1f %s\n", throughput, unit)
		if len(samples) > 0 {
			fmt.Fprintf(out, "  samples:    %d\n", len(samples))
			fmt.Fprintf(out, "  p50:        %s\n", percentile(samples, 50))
			fmt.Fprintf(out, "  p95:        %s\n", percentile(samples, 95))
			fmt.Fprintf(out, "  p99:        %s\n", percentile(samples, 99))
			fmt.Fprintf(out, "  max:        %s\n", samples[len(samples)-1])
		} else {
			fmt.Fprintln(out, "  latency:    not sampled")
		}
		fmt.Fprintln(out)
	}
	fmt.Fprintln(out, "============================================================")
}

func percentile(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(math.Ceil(p/100*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}
