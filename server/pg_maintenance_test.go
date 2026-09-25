// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseWindow(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		input  string
		wantS  int
		wantE  int
		wantOk bool
	}{
		{"valid", "02:00-06:00", 120, 360, true},
		{"midnight crossing", "22:00-04:00", 1320, 240, true},
		{"invalid format", "invalid", 0, 0, false},
		{"missing start", "-06:00", 0, 0, false},
		{"missing end", "02:00-", 0, 0, false},
		{"bad hour", "25:00-06:00", 0, 0, false},
		{"bad minute", "02:60-06:00", 0, 0, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			s, e, ok := parseWindow(tt.input)
			assert.Equal(t, tt.wantOk, ok)
			if ok {
				assert.Equal(t, tt.wantS, s)
				assert.Equal(t, tt.wantE, e)
			}
		})
	}
}

func TestIsWithinWindow(t *testing.T) {
	t.Parallel()

	w := &PGMaintenanceWorker{
		config: PGMaintenanceConfig{MaintenanceWindow: ""},
	}
	assert.True(t, w.isWithinWindow(), "empty window means always allowed")

	w.config.MaintenanceWindow = "invalid"
	assert.True(t, w.isWithinWindow(), "invalid window means always allowed")
}

func TestShouldVacuum(t *testing.T) {
	t.Parallel()

	w := &PGMaintenanceWorker{
		config: DefaultPGMaintenanceConfig(),
	}

	tests := []struct {
		name   string
		stats  TableStats
		expect bool
	}{
		{"below threshold", TableStats{DeadTuples: 100, DeadTupleRatio: 0.01}, false},
		{"above threshold and ratio", TableStats{DeadTuples: 20000, DeadTupleRatio: 0.1}, true},
		{"above threshold but low ratio", TableStats{DeadTuples: 20000, DeadTupleRatio: 0.01}, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.expect, w.shouldVacuum(tt.stats))
		})
	}
}

func TestShouldReindex_ConsecutiveReadings(t *testing.T) {
	t.Parallel()

	w := &PGMaintenanceWorker{
		config:        PGMaintenanceConfig{IndexBloatThreshold: 0.3},
		bloatReadings: make(map[string]int),
	}

	idx := IndexStats{IndexName: "test_idx", BloatEstimate: 0.5, IsValid: true}

	// First reading: should not reindex yet
	assert.False(t, w.shouldReindex(idx))
	// Second reading: should reindex
	assert.True(t, w.shouldReindex(idx))
}

func TestEstimateIndexBloatWithoutBackend(t *testing.T) {
	t.Parallel()

	w := &PGMaintenanceWorker{}
	assert.Zero(t, w.estimateIndexBloat(t.Context(), "test_idx"))
}

func TestCooldownExpired(t *testing.T) {
	t.Parallel()

	w := &PGMaintenanceWorker{
		lastActions: make(map[string]time.Time),
	}

	// No previous action = expired
	assert.True(t, w.cooldownExpired("vacuum:kv_events", 30*time.Minute))

	// Set recent action
	w.lastActions["vacuum:kv_events"] = time.Now()
	assert.False(t, w.cooldownExpired("vacuum:kv_events", 30*time.Minute))

	// Set old action
	w.lastActions["vacuum:kv_events"] = time.Now().Add(-1 * time.Hour)
	assert.True(t, w.cooldownExpired("vacuum:kv_events", 30*time.Minute))
}

func TestDefaultPGMaintenanceConfig(t *testing.T) {
	t.Parallel()

	cfg := DefaultPGMaintenanceConfig()
	require.True(t, cfg.Enabled)
	assert.Equal(t, 5*time.Minute, cfg.Interval)
	assert.Equal(t, 30*time.Minute, cfg.VacuumCooldown)
	assert.Equal(t, time.Hour, cfg.AnalyzeCooldown)
	assert.Equal(t, 24*time.Hour, cfg.ReindexCooldown)
	assert.Equal(t, int64(10000), cfg.DeadTupleThreshold)
	assert.Equal(t, 0.05, cfg.DeadTupleRatio)
	assert.Equal(t, 0.3, cfg.IndexBloatThreshold)
	assert.Equal(t, 0, cfg.VacuumParallelWorkers)
	assert.Equal(t, 60*time.Second, cfg.TimeBudget)
	assert.Equal(t, 24*time.Hour, cfg.LogRetention)
}

func TestPruneOldActions(t *testing.T) {
	t.Parallel()

	w := &PGMaintenanceWorker{
		config: PGMaintenanceConfig{LogRetention: 1 * time.Hour},
		recentActions: []MaintenanceAction{
			{Timestamp: time.Now().Add(-2 * time.Hour), Action: "VACUUM", Target: "old"},
			{Timestamp: time.Now().Add(-30 * time.Minute), Action: "VACUUM", Target: "recent"},
			{Timestamp: time.Now(), Action: "ANALYZE", Target: "now"},
		},
	}

	w.pruneOldActions()
	assert.Len(t, w.recentActions, 2)
	assert.Equal(t, "recent", w.recentActions[0].Target)
	assert.Equal(t, "now", w.recentActions[1].Target)
}

func TestStatus(t *testing.T) {
	t.Parallel()

	w := &PGMaintenanceWorker{
		config: PGMaintenanceConfig{
			Enabled:        true,
			VacuumCooldown: 30 * time.Minute,
		},
		lastActions:   map[string]time.Time{"vacuum:kv_events": time.Now()},
		recentActions: []MaintenanceAction{{Timestamp: time.Now(), Action: "VACUUM", Target: "kv_events", Duration: "1s"}},
		bloatReadings: make(map[string]int),
	}

	status := w.Status()
	assert.True(t, status.Enabled)
	assert.True(t, status.IsLeader)
	assert.Len(t, status.Cooldowns, 1)
	assert.Len(t, status.RecentActions, 1)
}
