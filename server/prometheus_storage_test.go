// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestRenderRevisionOptionalMetrics(t *testing.T) {
	t.Parallel()
	s := RevisionSnapshot{
		ActiveKeys: 12, TotalRevisions: 55, DataSize: 80, NextRevision: 42,
		CompactionPending: 13, CompactionSelectionTimeouts: 3, CompactionDeleted: 90,
		KVEventsMoveMs: 1250, KVEventsSurvivorPermill: 75,
	}
	var w metricWriter
	renderRevision(&w, s)
	got := string(w.buf)
	for _, name := range []string{"active_keys", "total_revisions", "data_size", "next_revision", "compaction_pending", "watcher_cap_revision", "kv_events_"} {
		assert.NotContains(t, got, name)
	}
	assert.Contains(t, got, "# TYPE dovetail_compaction_selection_timeouts gauge\n")
	assert.Contains(t, got, "dovetail_compaction_selection_timeouts 3\n")
	assert.Contains(t, got, "# TYPE dovetail_compaction_deleted_rows_total counter\n")

	s.watcherCapPresent = true
	s.rangePartitioned = true
	var partitioned metricWriter
	renderRevision(&partitioned, s)
	got = string(partitioned.buf)
	assert.Contains(t, got, "dovetail_watcher_cap_revision 0\n")
	assert.Contains(t, got, "dovetail_kv_events_survivor_move_seconds 1.25\n")
	assert.Contains(t, got, "dovetail_kv_events_survivor_ratio 0.075\n")
}

func TestRenderReadPipelineUnitsAndLabels(t *testing.T) {
	t.Parallel()
	var w metricWriter
	renderReadPipeline(&w, ReadPipelineSnapshot{
		RangeCountCanonicalDurationNanos: 250_000_000, RangeCountOtherDurationNanos: 1_500_000_000,
		CanonicalShadowEnabled: true, CanonicalShadowVerifySuccessUnix: 9_750_000_000,
		CanonicalShadowServingCountOnlyHits: 4, CanonicalShadowServingMissRevision: 2,
	})
	got := string(w.buf)
	assert.Contains(t, got, "# TYPE dovetail_range_count_duration_seconds_total counter\n")
	assert.Contains(t, got, "dovetail_range_count_duration_seconds_total{kind=\"canonical\"} 0.25\n")
	assert.Contains(t, got, "dovetail_range_count_duration_seconds_total{kind=\"other\"} 1.5\n")
	assert.Contains(t, got, "dovetail_canonical_shadow_enabled 1\n")
	assert.Contains(t, got, "dovetail_canonical_shadow_verify_success_timestamp_seconds 9.75\n")
	assert.Contains(t, got, "dovetail_canonical_shadow_serving_hits_total{kind=\"count_only\"} 4\n")
	assert.Contains(t, got, "dovetail_canonical_shadow_serving_misses_total{reason=\"revision\"} 2\n")
}
