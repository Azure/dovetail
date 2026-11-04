// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package main

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseConcurrencyList(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		in      string
		want    []int
		wantErr bool
	}{
		{name: "single", in: "1", want: []int{1}},
		{name: "list with spaces", in: "1, 16 ,64", want: []int{1, 16, 64}},
		{name: "trailing comma", in: "4,", want: []int{4}},
		{name: "empty", in: "", wantErr: true},
		{name: "zero", in: "0", wantErr: true},
		{name: "negative", in: "-1", wantErr: true},
		{name: "non-numeric", in: "x", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := parseConcurrencyList(tt.in)
			if tt.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestLatenciesResult(t *testing.T) {
	t.Parallel()
	l := &latencies{}
	for i := 100; i >= 1; i-- {
		l.add(time.Duration(i) * time.Millisecond)
	}
	l.errs.Add(2)
	r := l.result("cas", "txn", 4, 10*time.Second)
	assert.Equal(t, "cas", r.Workload)
	assert.Equal(t, "txn", r.Metric)
	assert.Equal(t, 4, r.Concurrency)
	assert.Equal(t, int64(100), r.Ops)
	assert.Equal(t, int64(2), r.Errors)
	assert.InDelta(t, 10.0, r.Throughput, 1e-9)
	assert.InDelta(t, 50.0, r.P50Ms, 1e-9)
	assert.InDelta(t, 90.0, r.P90Ms, 1e-9)
	assert.InDelta(t, 99.0, r.P99Ms, 1e-9)
	assert.InDelta(t, 100.0, r.MaxMs, 1e-9)
}

func TestLatenciesResultEmpty(t *testing.T) {
	t.Parallel()
	r := (&latencies{}).result("get", "get_linearizable", 1, 0)
	assert.Zero(t, r.Ops)
	assert.Zero(t, r.Throughput)
	assert.Zero(t, r.P99Ms)
}
