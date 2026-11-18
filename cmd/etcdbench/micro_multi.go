// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package main

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
)

// Support for running one micro workload from several etcdbench processes,
// usually on several hosts, so a single client host is not the bottleneck:
//
//   - --micro-shard i/n gives each process a disjoint slice of the workers and
//     keys of one combined run with n times the per-process concurrency.
//   - --micro-start-at starts the measured steps of every process at the same
//     wall-clock time.
//   - --micro-histogram adds a latency histogram to each result so the
//     processes' percentiles can be merged exactly (to the bucket width)
//     instead of averaged; see scripts/perf/merge_clients.py.

// microHistogramRatio is the growth factor between latency histogram bucket
// bounds. A sample is reported as its bucket's upper bound, so merged
// percentiles overstate latency by less than 1%.
const microHistogramRatio = 1.01

// MicroHistogram is a sparse log-scaled latency histogram. Bucket i holds
// samples in (Ratio^(i-1), Ratio^i] microseconds; bucket 0 also holds samples
// of at most 1µs.
type MicroHistogram struct {
	Ratio   float64    `json:"ratio"`
	Buckets [][2]int64 `json:"buckets"` // [bucket index, count], ascending index
}

// microHistogramBucket returns the bucket index of a latency.
func microHistogramBucket(d time.Duration) int64 {
	us := float64(d) / float64(time.Microsecond)
	if us <= 1 {
		return 0
	}
	return int64(math.Ceil(math.Log(us) / math.Log(microHistogramRatio)))
}

// microHistogramUpper returns the upper bound of a bucket.
func microHistogramUpper(bucket int64) time.Duration {
	return time.Duration(math.Pow(microHistogramRatio, float64(bucket)) * float64(time.Microsecond))
}

// newMicroHistogram builds a histogram from ascending latency samples.
func newMicroHistogram(sorted []time.Duration) *MicroHistogram {
	h := &MicroHistogram{Ratio: microHistogramRatio, Buckets: [][2]int64{}}
	for _, d := range sorted {
		b := microHistogramBucket(d)
		if n := len(h.Buckets); n > 0 && h.Buckets[n-1][0] == b {
			h.Buckets[n-1][1]++
			continue
		}
		h.Buckets = append(h.Buckets, [2]int64{b, 1})
	}
	return h
}

// percentile returns the upper bound of the bucket holding the p-th
// percentile sample, using the same rank as percentile in reporter.go.
func (h *MicroHistogram) percentile(p float64) time.Duration {
	var total int64
	for _, b := range h.Buckets {
		total += b[1]
	}
	if total == 0 {
		return 0
	}
	rank := max(int64(math.Ceil(p/100*float64(total))), 1)
	var seen int64
	for _, b := range h.Buckets {
		seen += b[1]
		if seen >= rank {
			return microHistogramUpper(b[0])
		}
	}
	return microHistogramUpper(h.Buckets[len(h.Buckets)-1][0])
}

// parseMicroShard parses --micro-shard "i/n" (0 <= i < n).
func parseMicroShard(s string) (shard, shards int, err error) {
	if s == "" {
		return 0, 1, nil
	}
	is, ns, ok := strings.Cut(s, "/")
	if ok {
		shard, err = strconv.Atoi(is)
		if err == nil {
			shards, err = strconv.Atoi(ns)
		}
	}
	if !ok || err != nil || shards < 1 || shard < 0 || shard >= shards {
		return 0, 0, fmt.Errorf("invalid shard %q: want i/n with 0 <= i < n", s)
	}
	return shard, shards, nil
}

// waitUntil blocks until start. A start already more than a second in the
// past is an error: the process would measure out of step with its peers.
func waitUntil(ctx context.Context, start time.Time) error {
	wait := time.Until(start)
	if wait < -time.Second {
		return fmt.Errorf("--micro-start-at %s passed %s ago", start.Format(time.RFC3339), (-wait).Round(time.Millisecond))
	}
	if wait <= 0 {
		return nil
	}
	fmt.Printf("micro: starting at %s (in %s)\n", start.Format(time.RFC3339), wait.Round(time.Millisecond))
	t := time.NewTimer(wait)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return errors.Join(errors.New("cancelled before --micro-start-at"), ctx.Err())
	}
}
