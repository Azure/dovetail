// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"strings"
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
		out = r.Evaluate(vanillaFeats(), ov, locks, nil, nil, nil, nil, nil, nil, nil, nil, nil)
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

	r.Evaluate(vanillaFeats(), nil, nil, nil, vacWarn, nil, nil, nil, nil, nil, nil, nil)
	a := findByID(t, r.Evaluate(vanillaFeats(), nil, nil, nil, vacWarn, nil, nil, nil, nil, nil, nil, nil), "wraparound_risk")
	require.NotNil(t, a)
	assert.Equal(t, SeverityWarning, a.Severity)

	r2 := newPGRecommender()
	got := r2.Evaluate(vanillaFeats(), nil, nil, nil, vacCrit, nil, nil, nil, nil, nil, nil, nil)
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
		got := r.Evaluate(vanillaFeats(), nil, nil, nil, vac, nil, nil, nil, nil, nil, nil, nil)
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
		got := r.Evaluate(vanillaFeats(), nil, nil, nil, vac, nil, nil, nil, nil, nil, nil, nil)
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
			&postgres.PGBGWriterWAL{CheckpointsTimed: 5, CheckpointsReq: 5}, nil, nil, nil, nil), "checkpoint_pressure")
		// Each subsequent sample adds 1 timed + 9 requested checkpoints
		// → 90% req over the delta window, well above the 75% threshold,
		// and 10 events satisfies ruleCheckpointMinEvents.
		timed, req := int64(5), int64(5)
		for i := 0; i < ruleCheckpointSustainTicks-1; i++ {
			timed++
			req += 9
			bgw := &postgres.PGBGWriterWAL{CheckpointsTimed: timed, CheckpointsReq: req}
			assertNoID(t, r.Evaluate(vanillaFeats(), nil, nil, nil, nil, nil, nil, bgw, nil, nil, nil, nil), "checkpoint_pressure")
		}
		timed++
		req += 9
		got := r.Evaluate(vanillaFeats(), nil, nil, nil, nil, nil, nil,
			&postgres.PGBGWriterWAL{CheckpointsTimed: timed, CheckpointsReq: req}, nil, nil, nil, nil)
		require.NotNil(t, findByID(t, got, "checkpoint_pressure"))
	})

	t.Run("sustain resets when delta-window ratio drops", func(t *testing.T) {
		t.Parallel()
		r := newPGRecommender()
		// Prime baseline.
		assertNoID(t, r.Evaluate(vanillaFeats(), nil, nil, nil, nil, nil, nil,
			&postgres.PGBGWriterWAL{CheckpointsTimed: 5, CheckpointsReq: 5}, nil, nil, nil, nil), "checkpoint_pressure")
		// Two ticks above threshold (not enough to fire).
		timed, req := int64(5), int64(5)
		for i := 0; i < 2; i++ {
			timed++
			req += 9
			assertNoID(t, r.Evaluate(vanillaFeats(), nil, nil, nil, nil, nil, nil,
				&postgres.PGBGWriterWAL{CheckpointsTimed: timed, CheckpointsReq: req}, nil, nil, nil, nil), "checkpoint_pressure")
		}
		// Now a healthy window: 9 timed + 1 requested → 10% req, below threshold.
		timed += 9
		req++
		assertNoID(t, r.Evaluate(vanillaFeats(), nil, nil, nil, nil, nil, nil,
			&postgres.PGBGWriterWAL{CheckpointsTimed: timed, CheckpointsReq: req}, nil, nil, nil, nil), "checkpoint_pressure")
		// One more tick above threshold should not fire because sustain reset.
		timed++
		req += 9
		assertNoID(t, r.Evaluate(vanillaFeats(), nil, nil, nil, nil, nil, nil,
			&postgres.PGBGWriterWAL{CheckpointsTimed: timed, CheckpointsReq: req}, nil, nil, nil, nil), "checkpoint_pressure")
	})
}

func TestRuleSlowQueryHotspot_UnavailableSuppresses(t *testing.T) {
	t.Parallel()
	r := newPGRecommender()
	sq := &postgres.PGSlowQueries{Available: false}
	got := r.Evaluate(vanillaFeats(), nil, nil, nil, nil, nil, sq, nil, nil, nil, nil, nil)
	assertNoID(t, got, "slow_query_hotspot")
}

func TestRuleSlowQueryHotspot_Fires(t *testing.T) {
	t.Parallel()

	t.Run("mid-band hit rate suggests index", func(t *testing.T) {
		t.Parallel()
		r := newPGRecommender()
		sq := &postgres.PGSlowQueries{
			Available: true,
			Queries: []postgres.PGSlowQuery{
				{QueryID: 42, QueryText: "SELECT * FROM kv_events WHERE key = $1", MeanExecTimeMs: 500, Calls: 1000, SharedHitPct: 0.7},
			},
		}
		got := r.Evaluate(vanillaFeats(), nil, nil, nil, nil, nil, sq, nil, nil, nil, nil, nil)
		a := findByID(t, got, "slow_query_hotspot")
		require.NotNil(t, a)
		assert.Equal(t, SeverityInfo, a.Severity)
		assert.Contains(t, a.Title, "queryid 42")
		assert.Contains(t, a.Subject, "SELECT * FROM kv_events")
		assert.Contains(t, a.Remediation, "consider an appropriate index")
	})

	t.Run("high hit rate suggests CPU-bound", func(t *testing.T) {
		t.Parallel()
		r := newPGRecommender()
		sq := &postgres.PGSlowQueries{
			Available: true,
			Queries: []postgres.PGSlowQuery{
				{QueryID: 99, QueryText: "SELECT count(*) FROM big_table", MeanExecTimeMs: 1500, Calls: 8, SharedHitPct: 0.99},
			},
		}
		got := r.Evaluate(vanillaFeats(), nil, nil, nil, nil, nil, sq, nil, nil, nil, nil, nil)
		a := findByID(t, got, "slow_query_hotspot")
		require.NotNil(t, a)
		assert.Contains(t, a.Remediation, "CPU-bound")
		assert.Contains(t, a.Remediation, "an index alone is unlikely to help")
	})

	t.Run("low hit rate suggests shared_buffers", func(t *testing.T) {
		t.Parallel()
		r := newPGRecommender()
		sq := &postgres.PGSlowQueries{
			Available: true,
			Queries: []postgres.PGSlowQuery{
				{QueryID: 7, QueryText: "SELECT * FROM huge", MeanExecTimeMs: 2000, Calls: 50, SharedHitPct: 0.2},
			},
		}
		got := r.Evaluate(vanillaFeats(), nil, nil, nil, nil, nil, sq, nil, nil, nil, nil, nil)
		a := findByID(t, got, "slow_query_hotspot")
		require.NotNil(t, a)
		assert.Contains(t, a.Remediation, "missing the buffer cache")
	})
}

func TestRuleLockContention(t *testing.T) {
	t.Parallel()

	t.Run("fires on sustained waiters", func(t *testing.T) {
		t.Parallel()
		r := newPGRecommender()
		locks := &postgres.PGLocks{WaitingBackends: 8, LongestWait: 30 * time.Second}
		for i := 0; i < ruleLockSustainTicks; i++ {
			_ = r.Evaluate(vanillaFeats(), nil, locks, nil, nil, nil, nil, nil, nil, nil, nil, nil)
		}
		got := r.Evaluate(vanillaFeats(), nil, locks, nil, nil, nil, nil, nil, nil, nil, nil, nil)
		a := findByID(t, got, "lock_contention")
		require.NotNil(t, a)
		assert.Equal(t, SeverityCritical, a.Severity)
	})

	t.Run("does not fire on long active query with zero waiters", func(t *testing.T) {
		t.Parallel()
		r := newPGRecommender()
		// LongestWait is the longest active query age, not a lock wait.
		// With zero waiters this is not contention.
		locks := &postgres.PGLocks{WaitingBackends: 0, LongestWait: 60 * time.Second}
		for i := 0; i < ruleLockSustainTicks+2; i++ {
			got := r.Evaluate(vanillaFeats(), nil, locks, nil, nil, nil, nil, nil, nil, nil, nil, nil)
			assertNoID(t, got, "lock_contention")
		}
	})
}

func TestRuleReplicationLag(t *testing.T) {
	t.Parallel()
	r := newPGRecommender()
	repl := &postgres.PGReplication{Replicas: []postgres.PGReplica{
		{ClientAddr: "10.0.0.5", ReplayLagBytes: 5 * ruleReplicationLagBytes, ReplayLagSec: 12},
	}}
	got := r.Evaluate(vanillaFeats(), nil, nil, nil, nil, nil, nil, nil, repl, nil, nil, nil)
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
		got := r.Evaluate(postgres.PGFeatures{Flavor: flavor}, ov, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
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
		_ = r.Evaluate(vanillaFeats(), low, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	}
	got := r.Evaluate(vanillaFeats(), low, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	require.NotNil(t, findByID(t, got, "low_cache_hit_ratio"))

	// Now resolve the condition — advisory should persist due to cooldown.
	high := &postgres.PGOverview{CacheHitRatio: 0.999, TotalConnections: 10, BlksHit: 10000, BlksRead: 1}
	got = r.Evaluate(vanillaFeats(), high, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	require.NotNil(t, findByID(t, got, "low_cache_hit_ratio"),
		"advisory should persist within cooldown window")
}

func TestTruncateQuery(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "hello", truncateQuery("  hello  ", 80))
	assert.Equal(t, "SELECT a FROM b WHERE c", truncateQuery("SELECT  a  FROM  b  WHERE  c", 80))
	long := strings.Repeat("x", 100)
	assert.Equal(t, strings.Repeat("x", 80)+"…", truncateQuery(long, 80))
}
