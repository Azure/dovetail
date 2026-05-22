// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend/postgres"
)

func vanillaFeats() postgres.PGFeatures {
	return postgres.PGFeatures{Flavor: postgres.PGFlavorVanilla, ServerVersionNum: 160000}
}

// runN drives Evaluate n times with the same inputs to exercise sustain
// windows. The last call's advisories are returned.
func runN(t *testing.T, r *pgRecommender, n int, ov *postgres.PGOverview, locks *postgres.PGLocks) []Advisory {
	t.Helper()
	var out []Advisory
	for i := 0; i < n; i++ {
		out = r.Evaluate(vanillaFeats(), ov, locks, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	}
	return out
}

func TestRuleCacheHit_FiresAfterSustain(t *testing.T) {
	t.Parallel()
	r := newPGRecommender()
	ov := &postgres.PGOverview{
		BlksHit:       50_000,
		BlksRead:      50_000,
		CacheHitRatio: 0.50,
	}
	// Below sustain window: no advisory.
	got := runN(t, r, ruleCacheHitSustainTicks-1, ov, nil)
	assertNoID(t, got, "low_cache_hit_ratio")

	// Cross sustain threshold.
	got = runN(t, r, 1, ov, nil)
	a := findByID(t, got, "low_cache_hit_ratio")
	require.NotNil(t, a)
	assert.Equal(t, SeverityWarning, a.Severity)
}

func TestRuleCacheHit_RecoversResetsCounter(t *testing.T) {
	t.Parallel()
	r := newPGRecommender()
	bad := &postgres.PGOverview{BlksHit: 50_000, BlksRead: 50_000, CacheHitRatio: 0.5}
	good := &postgres.PGOverview{BlksHit: 100_000, BlksRead: 1, CacheHitRatio: 0.999}
	runN(t, r, 3, bad, nil)
	runN(t, r, 1, good, nil)
	// Counter should be reset; one more bad tick must NOT fire.
	got := runN(t, r, 1, bad, nil)
	assertNoID(t, got, "low_cache_hit_ratio")
}

func TestRuleCacheHit_IgnoredOnLowIO(t *testing.T) {
	t.Parallel()
	r := newPGRecommender()
	ov := &postgres.PGOverview{BlksHit: 1, BlksRead: 1, CacheHitRatio: 0.5}
	got := runN(t, r, ruleCacheHitSustainTicks+5, ov, nil)
	assertNoID(t, got, "low_cache_hit_ratio")
}

func TestRulePoolSaturation_CriticalAt95(t *testing.T) {
	t.Parallel()
	r := newPGRecommender()
	ov := &postgres.PGOverview{TotalConnections: 95, MaxConnections: 100}
	got := runN(t, r, rulePoolSustainTicks, ov, nil)
	a := findByID(t, got, "pool_saturation")
	require.NotNil(t, a)
	assert.Equal(t, SeverityCritical, a.Severity)
}

func TestRulePoolSaturation_WarningBelow95(t *testing.T) {
	t.Parallel()
	r := newPGRecommender()
	ov := &postgres.PGOverview{TotalConnections: 90, MaxConnections: 100}
	got := runN(t, r, rulePoolSustainTicks, ov, nil)
	a := findByID(t, got, "pool_saturation")
	require.NotNil(t, a)
	assert.Equal(t, SeverityWarning, a.Severity)
}

func TestRuleIdleInTxn(t *testing.T) {
	t.Parallel()
	r := newPGRecommender()
	ov := &postgres.PGOverview{IdleInTxn: 10}
	got := runN(t, r, ruleIdleInTxnSustainTicks, ov, nil)
	require.NotNil(t, findByID(t, got, "idle_in_txn_pressure"))
}

func TestRuleWraparound_CriticalAndWarning(t *testing.T) {
	t.Parallel()
	r := newPGRecommender()
	vacWarn := &postgres.PGVacuum{DatabaseXidAge: ruleWraparoundWarning + 1}
	vacCrit := &postgres.PGVacuum{DatabaseXidAge: ruleWraparoundCritical + 1}

	r.Evaluate(vanillaFeats(), nil, nil, nil, vacWarn, nil, nil, nil, nil, nil, nil, nil, nil)
	a := findByID(t, r.Evaluate(vanillaFeats(), nil, nil, nil, vacWarn, nil, nil, nil, nil, nil, nil, nil, nil), "wraparound_risk")
	require.NotNil(t, a)
	assert.Equal(t, SeverityWarning, a.Severity)

	r2 := newPGRecommender()
	got := r2.Evaluate(vanillaFeats(), nil, nil, nil, vacCrit, nil, nil, nil, nil, nil, nil, nil, nil)
	a2 := findByID(t, got, "wraparound_risk")
	require.NotNil(t, a2)
	assert.Equal(t, SeverityCritical, a2.Severity)
}

func TestRuleAutoVacuumLag(t *testing.T) {
	t.Parallel()
	old := time.Now().Add(-48 * time.Hour)

	t.Run("fires above absolute floor", func(t *testing.T) {
		t.Parallel()
		r := newPGRecommender()
		vac := &postgres.PGVacuum{
			Tables: []postgres.PGVacuumRow{{
				TableName:      "kv_events",
				LiveTuples:     10000,
				DeadTuples:     5000,
				DeadTupleRatio: 0.5,
				LastAutoVacuum: old,
			}},
		}
		got := r.Evaluate(vanillaFeats(), nil, nil, nil, vac, nil, nil, nil, nil, nil, nil, nil, nil)
		require.NotNil(t, findByID(t, got, "autovacuum_lag"))
	})

	t.Run("ignores tables never vacuumed (fresh database)", func(t *testing.T) {
		t.Parallel()
		r := newPGRecommender()
		vac := &postgres.PGVacuum{
			Tables: []postgres.PGVacuumRow{{
				TableName:      "kv_events",
				LiveTuples:     1600,
				DeadTuples:     33651,
				DeadTupleRatio: 21.06,
				// LastAutoVacuum and LastVacuum are zero — never vacuumed.
			}},
		}
		got := r.Evaluate(vanillaFeats(), nil, nil, nil, vac, nil, nil, nil, nil, nil, nil, nil, nil)
		assertNoID(t, got, "autovacuum_lag")
	})
}

func TestRuleCheckpointPressure_SustainAndReset(t *testing.T) {
	t.Parallel()

	t.Run("fires after sustain on high request-driven ratio", func(t *testing.T) {
		t.Parallel()
		r := newPGRecommender()
		// First sample: no prev yet, rule cannot fire.
		assertNoID(t, r.Evaluate(vanillaFeats(), nil, nil, nil, nil, nil, nil,
			&postgres.PGBGWriterWAL{CheckpointsTimed: 5, CheckpointsReq: 5}, nil, nil, nil, nil, nil), "checkpoint_pressure")
		// Each subsequent sample adds 1 timed + 9 requested checkpoints
		// → 90% req over the delta window, well above the 75% threshold,
		// and 10 events satisfies ruleCheckpointMinEvents.
		timed, req := int64(5), int64(5)
		for i := 0; i < ruleCheckpointSustainTicks-1; i++ {
			timed++
			req += 9
			bgw := &postgres.PGBGWriterWAL{CheckpointsTimed: timed, CheckpointsReq: req}
			assertNoID(t, r.Evaluate(vanillaFeats(), nil, nil, nil, nil, nil, nil, bgw, nil, nil, nil, nil, nil), "checkpoint_pressure")
		}
		timed++
		req += 9
		got := r.Evaluate(vanillaFeats(), nil, nil, nil, nil, nil, nil,
			&postgres.PGBGWriterWAL{CheckpointsTimed: timed, CheckpointsReq: req}, nil, nil, nil, nil, nil)
		require.NotNil(t, findByID(t, got, "checkpoint_pressure"))
	})

	t.Run("sustain resets when delta-window ratio drops", func(t *testing.T) {
		t.Parallel()
		r := newPGRecommender()
		// Prime baseline.
		assertNoID(t, r.Evaluate(vanillaFeats(), nil, nil, nil, nil, nil, nil,
			&postgres.PGBGWriterWAL{CheckpointsTimed: 5, CheckpointsReq: 5}, nil, nil, nil, nil, nil), "checkpoint_pressure")
		// Two ticks above threshold (not enough to fire).
		timed, req := int64(5), int64(5)
		for i := 0; i < 2; i++ {
			timed++
			req += 9
			assertNoID(t, r.Evaluate(vanillaFeats(), nil, nil, nil, nil, nil, nil,
				&postgres.PGBGWriterWAL{CheckpointsTimed: timed, CheckpointsReq: req}, nil, nil, nil, nil, nil), "checkpoint_pressure")
		}
		// Now a healthy window: 9 timed + 1 requested → 10% req, below threshold.
		timed += 9
		req++
		assertNoID(t, r.Evaluate(vanillaFeats(), nil, nil, nil, nil, nil, nil,
			&postgres.PGBGWriterWAL{CheckpointsTimed: timed, CheckpointsReq: req}, nil, nil, nil, nil, nil), "checkpoint_pressure")
		// One more tick above threshold should not fire because sustain reset.
		timed++
		req += 9
		assertNoID(t, r.Evaluate(vanillaFeats(), nil, nil, nil, nil, nil, nil,
			&postgres.PGBGWriterWAL{CheckpointsTimed: timed, CheckpointsReq: req}, nil, nil, nil, nil, nil), "checkpoint_pressure")
	})
}

func TestRuleReplicationLag(t *testing.T) {
	t.Parallel()
	r := newPGRecommender()
	repl := &postgres.PGReplication{Replicas: []postgres.PGReplica{
		{ClientAddr: "10.0.0.5", ReplayLagBytes: 5 * ruleReplicationLagBytes, ReplayLagSec: 12},
	}}
	got := r.Evaluate(vanillaFeats(), nil, nil, nil, nil, nil, nil, nil, repl, nil, nil, nil, nil)
	a := findByID(t, got, "replication_lag")
	require.NotNil(t, a)
	assert.Equal(t, SeverityCritical, a.Severity)
}

func TestSuppressedOnNonVanilla(t *testing.T) {
	t.Parallel()
	r := newPGRecommender()
	ov := &postgres.PGOverview{TotalConnections: 100, MaxConnections: 100,
		BlksHit: 100_000, BlksRead: 1_000_000, CacheHitRatio: 0.1, IdleInTxn: 100}
	for _, flavor := range []postgres.PGFlavor{postgres.PGFlavorCitus, postgres.PGFlavorCockroach, postgres.PGFlavorYugabyte} {
		got := r.Evaluate(postgres.PGFeatures{Flavor: flavor}, ov, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
		assert.Nil(t, got, "flavor %s should suppress recommendations", flavor)
	}
}

// ---- helpers ----

func findByID(t *testing.T, advs []Advisory, id string) *Advisory {
	t.Helper()
	for i := range advs {
		if advs[i].ID == id {
			return &advs[i]
		}
	}
	return nil
}

func assertNoID(t *testing.T, advs []Advisory, id string) {
	t.Helper()
	for _, a := range advs {
		if a.ID == id {
			t.Fatalf("did not expect advisory %q, got: %+v", id, a)
		}
	}
}

func TestCooldown_PersistsAfterConditionResolves(t *testing.T) {
	t.Parallel()
	r := newPGRecommender()

	// Fire the cache-hit rule by supplying low ratio for enough sustain ticks.
	low := &postgres.PGOverview{CacheHitRatio: 0.80, TotalConnections: 10, BlksHit: 5000, BlksRead: 5000}
	for i := 0; i < 10; i++ {
		_ = r.Evaluate(vanillaFeats(), low, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	}
	got := r.Evaluate(vanillaFeats(), low, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	require.NotNil(t, findByID(t, got, "low_cache_hit_ratio"))

	// Now resolve the condition — advisory should persist due to cooldown.
	high := &postgres.PGOverview{CacheHitRatio: 0.999, TotalConnections: 10, BlksHit: 10000, BlksRead: 1}
	got = r.Evaluate(vanillaFeats(), high, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	require.NotNil(t, findByID(t, got, "low_cache_hit_ratio"),
		"advisory should persist within cooldown window")
}

func TestRuleHostCPUSaturated(t *testing.T) {
	t.Parallel()
	r := newPGRecommender()
	host := &postgres.PGHost{Available: true, CPU: postgres.PGHostCPU{IdlePct: 5, IOWaitPct: 2}}
	for i := 0; i < ruleHostCPUSustainTicks-1; i++ {
		r.UpdateHost(host)
		assertNoID(t, r.Evaluate(vanillaFeats(), nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil), "host_cpu_saturated")
	}
	r.UpdateHost(host)
	got := r.Evaluate(vanillaFeats(), nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	require.NotNil(t, findByID(t, got, "host_cpu_saturated"))
}

func TestRuleHostMemoryPressure(t *testing.T) {
	t.Parallel()
	r := newPGRecommender()
	host := &postgres.PGHost{Available: true, Memory: postgres.PGHostMemory{TotalBytes: 8 * 1024 * 1024 * 1024, UsedBytes: 7600 * 1024 * 1024, SwapUsedBytes: 100 * 1024 * 1024}}
	for i := 0; i < ruleHostMemorySustainTicks+1; i++ {
		r.UpdateHost(host)
		r.Evaluate(vanillaFeats(), nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	}
	r.UpdateHost(host)
	got := r.Evaluate(vanillaFeats(), nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	a := findByID(t, got, "host_memory_pressure")
	require.NotNil(t, a)
	assert.Equal(t, SeverityCritical, a.Severity) // swap > 0 → critical
}

func TestRuleHostDiskSpace(t *testing.T) {
	t.Parallel()
	r := newPGRecommender()
	// Fill ring buffer with linearly growing values: 50 GB → 100 GB over
	// 60 samples (30 min). We deliberately stay above ruleDiskSpaceMinDBBytes
	// (10 GB) so the small-database suppression doesn't fire.
	feats := vanillaFeats()
	baseSize := int64(50) * (1 << 30)  // 50 GB
	step := int64(50) * (1 << 30) / 60 // ~853 MB/sample
	for i := 0; i < 60; i++ {
		sizes := &postgres.PGSizes{DatabaseSizeBytes: baseSize + int64(i)*step}
		r.Evaluate(feats, nil, nil, sizes, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	}
	// Manually set ring timestamps to span 30 minutes.
	oldest := r.dbSizeRingIdx % len(r.dbSizeRing)
	now := time.Now()
	for i := 0; i < 60; i++ {
		idx := (oldest + i) % len(r.dbSizeRing)
		r.dbSizeAtRing[idx] = now.Add(time.Duration(i-60) * 30 * time.Second)
	}
	got := r.Evaluate(feats, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	a := findByID(t, got, "host_disk_space")
	require.NotNil(t, a)
	assert.Contains(t, a.Remediation, "Expand the Postgres disk volume")
}

func TestRuleHostDiskSpace_SuppressedForSmallDB(t *testing.T) {
	t.Parallel()
	r := newPGRecommender()
	// Fresh dovetail backfilling: 1 GB → 2 GB over 30 minutes. This is the
	// false-positive scenario the size floor exists to suppress.
	feats := vanillaFeats()
	baseSize := int64(1024 * 1024 * 1024)
	step := int64(1024 * 1024 * 1024 / 60)
	for i := 0; i < 60; i++ {
		sizes := &postgres.PGSizes{DatabaseSizeBytes: baseSize + int64(i)*step}
		r.Evaluate(feats, nil, nil, sizes, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	}
	oldest := r.dbSizeRingIdx % len(r.dbSizeRing)
	now := time.Now()
	for i := 0; i < 60; i++ {
		idx := (oldest + i) % len(r.dbSizeRing)
		r.dbSizeAtRing[idx] = now.Add(time.Duration(i-60) * 30 * time.Second)
	}
	got := r.Evaluate(feats, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	for _, a := range got {
		assert.NotEqual(t, "host_disk_space", a.ID, "small DB should not trigger disk-growth advisory")
	}
}

func TestDbSizeSlope(t *testing.T) {
	t.Parallel()
	r := newPGRecommender()
	// Empty ring.
	_, ok := r.dbSizeSlope()
	assert.False(t, ok)
	// Linear growth.
	now := time.Now()
	for i := 0; i < 60; i++ {
		r.dbSizeRing[i] = int64(1000 + i*10)
		r.dbSizeAtRing[i] = now.Add(time.Duration(i) * 30 * time.Second)
	}
	r.dbSizeRingLen = 60
	r.dbSizeRingIdx = 0
	slope, ok := r.dbSizeSlope()
	require.True(t, ok)
	// 10 bytes per 30 seconds = 0.333 bytes/sec
	assert.InDelta(t, 10.0/30.0, slope, 0.01)
}

func TestRuleSharedBuffersTooSmall(t *testing.T) {
	t.Parallel()
	r := newPGRecommender()
	r.UpdateHost(&postgres.PGHost{Available: true, Memory: postgres.PGHostMemory{TotalBytes: 16 * 1024 * 1024 * 1024}})
	settings := &postgres.PGSettings{SharedBuffersBytes: 128 * 1024 * 1024} // 128 MB on 16 GB → 0.8%
	overview := &postgres.PGOverview{CacheHitRatio: 0.90, BlksHit: 9000, BlksRead: 1000}
	got := r.Evaluate(vanillaFeats(), overview, nil, nil, nil, nil, nil, nil, nil, nil, settings, nil, nil)
	a := findByID(t, got, "shared_buffers_too_small")
	require.NotNil(t, a)
	assert.Contains(t, a.Remediation, "4096 MB")
}

func TestRuleSharedBuffers_NoFireWhenCacheHigh(t *testing.T) {
	t.Parallel()
	r := newPGRecommender()
	r.UpdateHost(&postgres.PGHost{Available: true, Memory: postgres.PGHostMemory{TotalBytes: 16 * 1024 * 1024 * 1024}})
	settings := &postgres.PGSettings{SharedBuffersBytes: 128 * 1024 * 1024}
	overview := &postgres.PGOverview{CacheHitRatio: 0.99, BlksHit: 9900, BlksRead: 100}
	got := r.Evaluate(vanillaFeats(), overview, nil, nil, nil, nil, nil, nil, nil, nil, settings, nil, nil)
	assertNoID(t, got, "shared_buffers_too_small")
}

func TestRuleWorkMemTooSmall(t *testing.T) {
	t.Parallel()
	r := newPGRecommender()
	settings := &postgres.PGSettings{WorkMemBytes: 4 * 1024 * 1024, MaxConnections: 200}
	// Two successive IO samples with temp-bytes growing 50 MB over 30s (~1.7 MB/s).
	io1 := &postgres.PGIO{TempBytes: 100 * 1024 * 1024}
	io2 := &postgres.PGIO{TempBytes: 150 * 1024 * 1024}
	r.Evaluate(vanillaFeats(), nil, nil, nil, nil, nil, nil, nil, nil, io1, settings, nil, nil)
	for i := 0; i < ruleWorkMemSustainTicks; i++ {
		r.Evaluate(vanillaFeats(), nil, nil, nil, nil, nil, nil, nil, nil, io2, settings, nil, nil)
		io2 = &postgres.PGIO{TempBytes: io2.TempBytes + 50*1024*1024}
	}
	got := r.Evaluate(vanillaFeats(), nil, nil, nil, nil, nil, nil, nil, nil, io2, settings, nil, nil)
	a := findByID(t, got, "work_mem_too_small")
	require.NotNil(t, a)
	assert.Contains(t, a.Remediation, "max_connections = 200")
}

func TestRuleDovetailPoolSaturating(t *testing.T) {
	t.Parallel()
	r := newPGRecommender()
	pools := &pgPoolStats{Pools: []pgPoolStat{
		{Name: "write", TotalConns: 30, MaxConns: 30, AcquiredConns: 29},
	}}
	for i := 0; i < ruleDovetailPoolSustainTicks; i++ {
		r.Evaluate(vanillaFeats(), nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, pools, nil)
	}
	got := r.Evaluate(vanillaFeats(), nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, pools, nil)
	a := findByID(t, got, "dovetail_pool_saturating:write")
	require.NotNil(t, a)
	assert.Contains(t, a.Remediation, "--write-pool-max-conns")
}

func TestRulePoolAcquireWait(t *testing.T) {
	t.Parallel()
	r := newPGRecommender()
	// First sample (baseline). Pool is currently under pressure (140/150 ≈ 93%).
	pools1 := &pgPoolStats{Pools: []pgPoolStat{
		{Name: "read", MaxConns: 150, AcquiredConns: 140, AcquireCount: 1000, AcquireDuration: 500 * time.Millisecond},
	}}
	r.Evaluate(vanillaFeats(), nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, pools1, nil)
	// Subsequent samples: +100 acquires with 10 seconds total wait → 100ms mean (above 50ms threshold).
	for i := 0; i < rulePoolAcquireSustainTicks; i++ {
		pools2 := &pgPoolStats{Pools: []pgPoolStat{
			{Name: "read", MaxConns: 150, AcquiredConns: 140,
				AcquireCount:    pools1.Pools[0].AcquireCount + int64(100*(i+1)),
				AcquireDuration: pools1.Pools[0].AcquireDuration + time.Duration(10*(i+1))*time.Second},
		}}
		r.Evaluate(vanillaFeats(), nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, pools2, nil)
	}
	// One more to trigger.
	pools3 := &pgPoolStats{Pools: []pgPoolStat{
		{Name: "read", MaxConns: 150, AcquiredConns: 140,
			AcquireCount:    pools1.Pools[0].AcquireCount + int64(100*(rulePoolAcquireSustainTicks+1)),
			AcquireDuration: pools1.Pools[0].AcquireDuration + time.Duration(10*(rulePoolAcquireSustainTicks+1))*time.Second},
	}}
	got := r.Evaluate(vanillaFeats(), nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, pools3, nil)
	a := findByID(t, got, "pool_acquire_wait:read")
	require.NotNil(t, a)
	assert.Contains(t, a.Remediation, "--read-pool-max-conns")
}

func TestRulePoolAcquireWait_SuppressedWhenPoolIdle(t *testing.T) {
	t.Parallel()
	r := newPGRecommender()
	// High mean acquire wait but pool is essentially idle right now (5/150 = 3%).
	// This is historical noise, not an actionable condition.
	pools1 := &pgPoolStats{Pools: []pgPoolStat{
		{Name: "lease", MaxConns: 20, AcquiredConns: 1, AcquireCount: 7000, AcquireDuration: 700 * time.Second},
	}}
	r.Evaluate(vanillaFeats(), nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, pools1, nil)
	for i := 0; i < rulePoolAcquireSustainTicks+1; i++ {
		pools2 := &pgPoolStats{Pools: []pgPoolStat{
			{Name: "lease", MaxConns: 20, AcquiredConns: 1,
				AcquireCount:    pools1.Pools[0].AcquireCount + int64(50*(i+1)),
				AcquireDuration: pools1.Pools[0].AcquireDuration + time.Duration(10*(i+1))*time.Second},
		}}
		got := r.Evaluate(vanillaFeats(), nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, pools2, nil)
		for _, a := range got {
			require.NotEqual(t, "pool_acquire_wait:lease", a.ID, "should not fire when pool is idle")
		}
	}
}
