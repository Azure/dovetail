// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package main

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"
)

func TestNextKey(t *testing.T) {
	t.Parallel()
	got := nextKey([]byte("abc"))
	want := "abc\x00"
	if got != want {
		t.Fatalf("nextKey(abc) = %q, want %q", got, want)
	}
	if nextKey([]byte{}) != "\x00" {
		t.Fatalf("nextKey(empty) = %q, want %q", nextKey([]byte{}), "\x00")
	}
	backing := []byte{'a', 'b', 'c', 'x'}
	if got := nextKey(backing[:3]); got != "abc\x00" {
		t.Fatalf("nextKey(spare capacity) = %q, want %q", got, "abc\x00")
	}
	if backing[3] != 'x' {
		t.Fatalf("nextKey mutated its input backing array: %q", backing)
	}
}

// fakePager returns a pageFn that serves `total` synthetic keys under `prefix`,
// `perPage` at a time, verifying the caller advances the start key correctly.
func fakePager(t *testing.T, prefix string, total, perPage int) pageFn {
	t.Helper()
	// Pre-generate all keys in sorted order.
	all := make([]string, total)
	for i := range total {
		all[i] = fmt.Sprintf("%scm-%08d", prefix, i)
	}
	callsAt := ""
	return func(_ context.Context, startKey string) (int, int64, []byte, bool, error) {
		// Find first key >= startKey.
		if startKey < callsAt {
			t.Fatalf("start key went backwards: %q < %q", startKey, callsAt)
		}
		callsAt = startKey
		idx := 0
		for idx < len(all) && all[idx] < startKey {
			idx++
		}
		end := min(idx+perPage, len(all))
		page := all[idx:end]
		var bytes int64
		var last []byte
		for _, k := range page {
			bytes += int64(len(k) + 10) // pretend 10-byte values
			last = []byte(k)
		}
		more := end < len(all)
		return len(page), bytes, last, more, nil
	}
}

func TestPageList_PagesThroughAll(t *testing.T) {
	prefix := "/registry/configmaps/dovetail-bench-list/"
	for _, tc := range []struct {
		total, perPage int
	}{
		{0, 100}, {1, 100}, {100, 100}, {150, 100}, {1000, 250}, {999, 100},
	} {
		var pages int
		var pageKeys int
		var pageBytes int64
		keys, bytes, err := pageList(context.Background(), fakePager(t, prefix, tc.total, tc.perPage), prefix, func(n int, bytes int64) {
			pages++
			pageKeys += n
			pageBytes += bytes
		})
		if err != nil {
			t.Fatalf("total=%d perPage=%d: %v", tc.total, tc.perPage, err)
		}
		if keys != tc.total {
			t.Fatalf("total=%d perPage=%d: read %d keys, want %d", tc.total, tc.perPage, keys, tc.total)
		}
		if tc.total > 0 && bytes == 0 {
			t.Fatalf("total=%d: expected nonzero bytes", tc.total)
		}
		wantPages := 1
		if tc.total > 0 {
			wantPages = (tc.total + tc.perPage - 1) / tc.perPage
		}
		if pages != wantPages || pageKeys != keys || pageBytes != bytes {
			t.Fatalf("total=%d perPage=%d: progress=(%d, %d, %d), want=(%d, %d, %d)",
				tc.total, tc.perPage, pages, pageKeys, pageBytes, wantPages, keys, bytes)
		}
	}
}

func TestPageList_PropagatesError(t *testing.T) {
	sentinel := errors.New("boom")
	fetch := func(_ context.Context, _ string) (int, int64, []byte, bool, error) {
		return 0, 0, nil, false, sentinel
	}
	if _, _, err := pageList(context.Background(), fetch, "p", nil); !errors.Is(err, sentinel) {
		t.Fatalf("expected sentinel error, got %v", err)
	}
}

func TestPageList_ReportsPartialProgressBeforeError(t *testing.T) {
	sentinel := errors.New("boom")
	calls := 0
	fetch := func(_ context.Context, _ string) (int, int64, []byte, bool, error) {
		calls++
		if calls == 1 {
			return 2, 20, []byte("last"), true, nil
		}
		return 0, 0, nil, false, sentinel
	}
	var pages, keys int
	var bytes int64
	gotKeys, gotBytes, err := pageList(context.Background(), fetch, "p", func(n int, b int64) {
		pages++
		keys += n
		bytes += b
	})
	if !errors.Is(err, sentinel) {
		t.Fatalf("expected sentinel error, got %v", err)
	}
	if gotKeys != 2 || gotBytes != 20 || pages != 1 || keys != 2 || bytes != 20 {
		t.Fatalf("partial progress=(%d, %d, %d), result=(%d, %d)", pages, keys, bytes, gotKeys, gotBytes)
	}
}

func TestListStormDefaults(t *testing.T) {
	c := DefaultConfig()
	if c.ListStormPods != 500 || c.ListStormReqsPerPod != 10 || c.ListStormMaxRetries != 100 {
		t.Fatalf("unexpected liststorm defaults: pods=%d reqs=%d retries=%d",
			c.ListStormPods, c.ListStormReqsPerPod, c.ListStormMaxRetries)
	}
	if c.ListStormBackoffStep.Milliseconds() != 100 {
		t.Fatalf("backoff step = %s, want 100ms", c.ListStormBackoffStep)
	}
	if c.ListStormPageLimit != 0 || c.ListStormInflight != 0 {
		t.Fatalf("page-limit=%d inflight=%d", c.ListStormPageLimit, c.ListStormInflight)
	}
	if c.ListStormAttemptTimeout != 5*time.Minute || c.ListStormTotalTimeout != 30*time.Minute {
		t.Fatalf("attempt-timeout=%s total-timeout=%s", c.ListStormAttemptTimeout, c.ListStormTotalTimeout)
	}
}

func TestValidateListStormConfig(t *testing.T) {
	valid := DefaultConfig()
	if err := validateListStormConfig(valid, 150000); err != nil {
		t.Fatalf("valid config rejected: %v", err)
	}

	tests := []struct {
		name string
		edit func(*Config)
	}{
		{name: "pods", edit: func(c *Config) { c.ListStormPods = 0 }},
		{name: "requests", edit: func(c *Config) { c.ListStormReqsPerPod = 0 }},
		{name: "retries", edit: func(c *Config) { c.ListStormMaxRetries = 0 }},
		{name: "page limit", edit: func(c *Config) { c.ListStormPageLimit = -1 }},
		{name: "inflight", edit: func(c *Config) { c.ListStormInflight = -1 }},
		{name: "attempt timeout", edit: func(c *Config) { c.ListStormAttemptTimeout = 0 }},
		{name: "total timeout", edit: func(c *Config) { c.ListStormTotalTimeout = 0 }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := valid
			tt.edit(&cfg)
			if err := validateListStormConfig(cfg, 150000); err == nil {
				t.Fatal("invalid config accepted")
			}
		})
	}
}
