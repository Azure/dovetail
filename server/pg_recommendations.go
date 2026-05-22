// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"fmt"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/Azure/dovetail/backend/postgres"
)

// Severity classifies the urgency of a PG advisory.
type Severity string

const (
	SeverityInfo     Severity = "info"
	SeverityWarning  Severity = "warning"
	SeverityCritical Severity = "critical"
)

// Advisory is one rule-engine recommendation. Stable IDs allow the UI to
// dedupe and link to documentation.
type Advisory struct {
	ID          string   `json:"id"`
	Severity    Severity `json:"severity"`
	Title       string   `json:"title"`
	Detail      string   `json:"detail"`
	Subject     string   `json:"subject,omitempty"`     // e.g. truncated query, table name, replica addr
	Remediation string   `json:"remediation,omitempty"` // actionable imperative sentence(s)
	Metric      string   `json:"metric,omitempty"`
}

// Rule thresholds. Conservative defaults intended to fire on sustained
// problems, not transient spikes. All ratios are 0..1.
const (
	ruleCacheHitMin            = 0.95
	ruleCacheHitSustainTicks   = 6 // ~30s at 5s fast tier
	rulePoolSaturationRatio    = 0.85
	rulePoolSustainTicks       = 6
	ruleIdleInTxnMin           = 5
	ruleIdleInTxnSustainTicks  = 6
	ruleAutoVacuumLagHours     = 24.0
	ruleDeadTupleRatioMin      = 0.20
	ruleDeadTuplesMin          = 1000          // absolute floor; ignores trivially-small tables
	ruleWraparoundCritical     = 1_500_000_000 // out of 2^31
	ruleWraparoundWarning      = 1_000_000_000
	ruleCheckpointReqRatio     = 0.75 // requested / (timed + requested) within delta window
	ruleCheckpointSustainTicks = 4
	ruleCheckpointMinEvents    = 5 // checkpoints in the delta window before the rule may fire
	ruleSlowQueryMeanMs        = 100.0
	ruleLockSustainTicks       = 3
	ruleReplicationLagBytes    = 64 * 1024 * 1024 // 64 MiB

	// Once an advisory fires, it stays visible for at least this long even if
	// the underlying condition briefly resolves. Prevents UI flapping.
	ruleCooldownDuration = 5 * time.Minute
)

// firedEntry records a recently-fired advisory for cooldown persistence.
type firedEntry struct {
	advisory Advisory
	firedAt  time.Time
}

// pgRecommender holds the cross-tick state the rule engine needs
// (sustain-window counters keyed by advisory ID). Methods are safe for
// concurrent use; in practice only the PGHealthCollector goroutine calls
// Evaluate.
type pgRecommender struct {
	mu      sync.Mutex
	sustain map[string]int

	// fired tracks advisories that have been emitted, keeping them visible
	// for ruleCooldownDuration even if the condition momentarily resolves.
	fired map[string]firedEntry

	// Most-recent input snapshots so a fast-tick recompute can still emit
	// advisories that depend on slow-tick data and vice versa.
	lastOverview *postgres.PGOverview
	lastLocks    *postgres.PGLocks
	lastSizes    *postgres.PGSizes
	lastVacuum   *postgres.PGVacuum
	lastIndexes  *postgres.PGIndexes
	lastSlowQ    *postgres.PGSlowQueries
	lastBGW      *postgres.PGBGWriterWAL
	prevBGW      *postgres.PGBGWriterWAL // previous sample, used for delta-window checkpoint pressure
	lastRepl     *postgres.PGReplication
	lastIO       *postgres.PGIO
	prevIO       *postgres.PGIO
	lastSettings *postgres.PGSettings
	lastPool     *pgPoolStats
	prevPool     *pgPoolStats

	// Ring buffer for database-size trend (host_disk_space rule).
	dbSizeRing    [60]int64
	dbSizeAtRing  [60]time.Time
	dbSizeRingLen int
	dbSizeRingIdx int
}

func newPGRecommender() *pgRecommender {
	return &pgRecommender{
		sustain: make(map[string]int),
		fired:   make(map[string]firedEntry),
	}
}

// Evaluate merges the supplied (possibly partial) snapshots into the
// recommender's state and returns the advisories that fire under the current
// inputs. Non-vanilla flavors short-circuit to nil.
func (r *pgRecommender) Evaluate(
	feats postgres.PGFeatures,
	overview *postgres.PGOverview,
	locks *postgres.PGLocks,
	sizes *postgres.PGSizes,
	vacuum *postgres.PGVacuum,
	indexes *postgres.PGIndexes,
	slowQ *postgres.PGSlowQueries,
	bgw *postgres.PGBGWriterWAL,
	repl *postgres.PGReplication,
	io *postgres.PGIO,
	settings *postgres.PGSettings,
	pools *pgPoolStats,
) []Advisory {
	r.mu.Lock()
	defer r.mu.Unlock()

	if overview != nil {
		r.lastOverview = overview
	}
	if locks != nil {
		r.lastLocks = locks
	}
	if sizes != nil {
		r.lastSizes = sizes
	}
	if vacuum != nil {
		r.lastVacuum = vacuum
	}
	if indexes != nil {
		r.lastIndexes = indexes
	}
	if slowQ != nil {
		r.lastSlowQ = slowQ
	}
	if bgw != nil {
		r.prevBGW = r.lastBGW
		r.lastBGW = bgw
	}
	if repl != nil {
		r.lastRepl = repl
	}
	if io != nil {
		r.prevIO = r.lastIO
		r.lastIO = io
	}
	if settings != nil {
		r.lastSettings = settings
	}
	if pools != nil {
		r.prevPool = r.lastPool
		r.lastPool = pools
	}
	// Push database size onto the ring buffer for trend analysis.
	if sizes != nil && sizes.DatabaseSizeBytes > 0 {
		r.dbSizeRing[r.dbSizeRingIdx] = sizes.DatabaseSizeBytes
		r.dbSizeAtRing[r.dbSizeRingIdx] = time.Now()
		r.dbSizeRingIdx = (r.dbSizeRingIdx + 1) % len(r.dbSizeRing)
		if r.dbSizeRingLen < len(r.dbSizeRing) {
			r.dbSizeRingLen++
		}
	}

	if !feats.IsVanilla() {
		return nil
	}
	return r.evaluateRules(feats)
}

// evaluateRules runs each rule against the most-recent inputs. Must be called
// with r.mu held. After collecting fresh advisories it merges them with the
// cooldown window: rules that recently fired remain visible for
// ruleCooldownDuration even if the underlying condition briefly resolves.
func (r *pgRecommender) evaluateRules(feats postgres.PGFeatures) []Advisory {
	fresh := r.collectRules(feats)

	now := time.Now()

	// Build a set of currently-firing rule IDs and refresh their fired time.
	activeIDs := make(map[string]struct{}, len(fresh))
	for i := range fresh {
		activeIDs[fresh[i].ID] = struct{}{}
		r.fired[fresh[i].ID] = firedEntry{advisory: fresh[i], firedAt: now}
	}

	// Merge in recently-fired advisories still within cooldown.
	var out []Advisory
	for id, entry := range r.fired {
		if now.Sub(entry.firedAt) > ruleCooldownDuration {
			delete(r.fired, id)
			continue
		}
		out = append(out, entry.advisory)
	}
	return out
}

// collectRules evaluates every rule and returns the set that fires right now.
func (r *pgRecommender) collectRules(feats postgres.PGFeatures) []Advisory {
	var out []Advisory

	if a := r.ruleCacheHit(); a != nil {
		out = append(out, *a)
	}
	if a := r.rulePoolSaturation(); a != nil {
		out = append(out, *a)
	}
	if a := r.ruleIdleInTxn(); a != nil {
		out = append(out, *a)
	}
	if a := r.ruleAutoVacuumLag(); a != nil {
		out = append(out, *a)
	}
	if a := r.ruleWraparound(); a != nil {
		out = append(out, *a)
	}
	if a := r.ruleCheckpointPressure(); a != nil {
		out = append(out, *a)
	}
	if a := r.ruleSlowQueryHotspot(); a != nil {
		out = append(out, *a)
	}
	if a := r.ruleLockContention(); a != nil {
		out = append(out, *a)
	}
	if a := r.ruleReplicationLag(); a != nil {
		out = append(out, *a)
	}
	return out
}

// sustainHit increments the sustain counter for id and returns the current
// count. Counters reset via sustainReset.
func (r *pgRecommender) sustainHit(id string) int {
	r.sustain[id]++
	return r.sustain[id]
}

func (r *pgRecommender) sustainReset(id string) {
	delete(r.sustain, id)
}

// ---- individual rules ----

func (r *pgRecommender) ruleCacheHit() *Advisory {
	const id = "low_cache_hit_ratio"
	if r.lastOverview == nil {
		return nil
	}
	// Ignore until enough I/O has happened to make the ratio meaningful.
	if r.lastOverview.BlksHit+r.lastOverview.BlksRead < 10_000 {
		r.sustainReset(id)
		return nil
	}
	if r.lastOverview.CacheHitRatio >= ruleCacheHitMin {
		r.sustainReset(id)
		return nil
	}
	if r.sustainHit(id) < ruleCacheHitSustainTicks {
		return nil
	}
	return &Advisory{
		ID:          id,
		Severity:    SeverityWarning,
		Title:       "Buffer cache hit ratio is below 95%",
		Detail:      fmt.Sprintf("Sustained cache hit ratio of %.1f%% — the working set does not fit in shared_buffers.", r.lastOverview.CacheHitRatio*100),
		Remediation: "Increase shared_buffers or scale up RAM.",
		Metric:      "pg_overview.cache_hit_ratio",
	}
}

func (r *pgRecommender) rulePoolSaturation() *Advisory {
	const id = "pool_saturation"
	if r.lastOverview == nil || r.lastOverview.MaxConnections == 0 {
		return nil
	}
	ratio := float64(r.lastOverview.TotalConnections) / float64(r.lastOverview.MaxConnections)
	if ratio < rulePoolSaturationRatio {
		r.sustainReset(id)
		return nil
	}
	if r.sustainHit(id) < rulePoolSustainTicks {
		return nil
	}
	sev := SeverityWarning
	if ratio >= 0.95 {
		sev = SeverityCritical
	}
	return &Advisory{
		ID:          id,
		Severity:    sev,
		Title:       "Connection pool is saturating",
		Detail:      fmt.Sprintf("Active backends = %d / %d (%.0f%%).", r.lastOverview.TotalConnections, r.lastOverview.MaxConnections, ratio*100),
		Remediation: "Increase max_connections, lower client pool sizes, or add a connection pooler (pgbouncer).",
		Metric:      "pg_overview.total_connections",
	}
}

func (r *pgRecommender) ruleIdleInTxn() *Advisory {
	const id = "idle_in_txn_pressure"
	if r.lastOverview == nil {
		return nil
	}
	if r.lastOverview.IdleInTxn < ruleIdleInTxnMin {
		r.sustainReset(id)
		return nil
	}
	if r.sustainHit(id) < ruleIdleInTxnSustainTicks {
		return nil
	}
	return &Advisory{
		ID:          id,
		Severity:    SeverityWarning,
		Title:       "Backends are idle inside transactions",
		Detail:      fmt.Sprintf("%d backends are idle in transaction — these hold locks and pin xmin horizons, blocking vacuum.", r.lastOverview.IdleInTxn),
		Remediation: "Set idle_in_transaction_session_timeout or fix the application's transaction boundaries.",
		Metric:      "pg_overview.idle_in_txn",
	}
}

func (r *pgRecommender) ruleAutoVacuumLag() *Advisory {
	const id = "autovacuum_lag"
	if r.lastVacuum == nil {
		return nil
	}
	cutoff := time.Now().Add(-time.Duration(ruleAutoVacuumLagHours * float64(time.Hour)))
	var worst postgres.PGVacuumRow
	for _, t := range r.lastVacuum.Tables {
		if t.DeadTuples < ruleDeadTuplesMin {
			continue
		}
		if t.DeadTupleRatio < ruleDeadTupleRatioMin {
			continue
		}
		last := t.LastAutoVacuum
		if t.LastVacuum.After(last) {
			last = t.LastVacuum
		}
		// If the table has never been vacuumed at all, autovacuum simply
		// hasn't reached it yet — not actionable on a fresh database.
		if last.IsZero() {
			continue
		}
		if last.After(cutoff) {
			continue
		}
		if t.DeadTuples > worst.DeadTuples {
			worst = t
		}
	}
	if worst.TableName == "" {
		return nil
	}
	return &Advisory{
		ID:          id,
		Severity:    SeverityWarning,
		Title:       "Autovacuum is falling behind",
		Subject:     worst.TableName,
		Detail:      fmt.Sprintf("%d dead tuples (%.0f%% of live), not vacuumed in over %.0fh.", worst.DeadTuples, worst.DeadTupleRatio*100, ruleAutoVacuumLagHours),
		Remediation: "Tune autovacuum_vacuum_scale_factor or run VACUUM manually.",
		Metric:      "pg_vacuum.tables",
	}
}

func (r *pgRecommender) ruleWraparound() *Advisory {
	const id = "wraparound_risk"
	if r.lastVacuum == nil {
		return nil
	}
	age := r.lastVacuum.DatabaseXidAge
	for _, t := range r.lastVacuum.Tables {
		if t.XidAge > age {
			age = t.XidAge
		}
	}
	if age < ruleWraparoundWarning {
		return nil
	}
	sev := SeverityWarning
	if age >= ruleWraparoundCritical {
		sev = SeverityCritical
	}
	return &Advisory{
		ID:          id,
		Severity:    sev,
		Title:       "Transaction ID wraparound risk",
		Detail:      fmt.Sprintf("Maximum relfrozenxid age is %d (limit 2^31 = 2,147,483,648).", age),
		Remediation: "Run VACUUM FREEZE on the oldest tables and confirm autovacuum is running.",
		Metric:      "pg_vacuum.database_xid_age",
	}
}

func (r *pgRecommender) ruleCheckpointPressure() *Advisory {
	const id = "checkpoint_pressure"
	if r.lastBGW == nil || r.prevBGW == nil {
		return nil
	}
	// Compute deltas across the most recent sample window so the rule reflects
	// current behaviour rather than the cumulative ratio since pg_stat_reset.
	// Cumulative ratios can stay above threshold indefinitely even after the
	// underlying write burst has passed.
	dTimed := r.lastBGW.CheckpointsTimed - r.prevBGW.CheckpointsTimed
	dReq := r.lastBGW.CheckpointsReq - r.prevBGW.CheckpointsReq
	if dTimed < 0 || dReq < 0 {
		// stats were reset between samples; rebase on next tick.
		r.sustainReset(id)
		return nil
	}
	total := dTimed + dReq
	if total < ruleCheckpointMinEvents {
		// Not enough checkpoints in the window to draw a conclusion; do not
		// reset the sustain counter so a long, slow burn still trips.
		return nil
	}
	ratio := float64(dReq) / float64(total)
	if ratio < ruleCheckpointReqRatio {
		r.sustainReset(id)
		return nil
	}
	if r.sustainHit(id) < ruleCheckpointSustainTicks {
		return nil
	}
	return &Advisory{
		ID:       id,
		Severity: SeverityWarning,
		Title:    "Requested checkpoints dominate timed checkpoints",
		Detail: fmt.Sprintf("%.0f%% of checkpoints were request-driven (%d / %d) — max_wal_size is being hit before checkpoint_timeout elapses.",
			ratio*100, dReq, total),
		Remediation: "Each request-driven checkpoint causes a brief fsync I/O spike that stalls etcd writes. " +
			"Raise max_wal_size (or, less commonly, checkpoint_timeout) to spread the work over time.",
		Metric: "pg_bgwriter_wal.checkpoints_req",
	}
}

func (r *pgRecommender) ruleSlowQueryHotspot() *Advisory {
	const id = "slow_query_hotspot"
	if r.lastSlowQ == nil || !r.lastSlowQ.Available || len(r.lastSlowQ.Queries) == 0 {
		return nil
	}
	top := r.lastSlowQ.Queries[0]
	if top.MeanExecTimeMs < ruleSlowQueryMeanMs {
		return nil
	}

	snippet := truncateQuery(top.QueryText, 80)
	hitPct := top.SharedHitPct * 100

	var remediation string
	switch {
	case top.SharedHitPct >= 0.95:
		remediation = "The data is fully cached, so this is CPU-bound — likely a sort, hash, or " +
			"aggregation. Inspect the plan with EXPLAIN (ANALYZE, BUFFERS) and look for expensive " +
			"Sort/HashAggregate nodes; an index alone is unlikely to help."
	case top.SharedHitPct < 0.50:
		remediation = "Most reads are missing the buffer cache. Consider adding an index, increasing " +
			"shared_buffers, or revisiting the query shape."
	default:
		remediation = "Review the plan with EXPLAIN (ANALYZE, BUFFERS) and consider an appropriate index."
	}

	return &Advisory{
		ID:          id,
		Severity:    SeverityInfo,
		Title:       fmt.Sprintf("A query is dominating execution time (queryid %d)", top.QueryID),
		Subject:     snippet,
		Detail:      fmt.Sprintf("Mean %.0fms over %d calls (%.0f%% buffer hit rate).", top.MeanExecTimeMs, top.Calls, hitPct),
		Remediation: remediation,
		Metric:      "pg_slow_queries.queries[0]",
	}
}

func (r *pgRecommender) ruleLockContention() *Advisory {
	const id = "lock_contention"
	if r.lastLocks == nil {
		return nil
	}
	// Only fire when backends are actually waiting on locks. A long-running
	// active query with no waiters is not contention — it is a separate
	// concern handled by idle_in_txn / slow_query_hotspot.
	if r.lastLocks.WaitingBackends == 0 {
		r.sustainReset(id)
		return nil
	}
	if r.sustainHit(id) < ruleLockSustainTicks {
		return nil
	}
	sev := SeverityWarning
	if r.lastLocks.WaitingBackends >= 5 {
		sev = SeverityCritical
	}
	return &Advisory{
		ID:          id,
		Severity:    sev,
		Title:       "Sustained lock waits detected",
		Detail:      fmt.Sprintf("%d backend(s) waiting on locks (longest active query age %s).", r.lastLocks.WaitingBackends, r.lastLocks.LongestWait),
		Remediation: "Inspect pg_stat_activity for blocking sessions.",
		Metric:      "pg_locks.waiting_backends",
	}
}

func (r *pgRecommender) ruleReplicationLag() *Advisory {
	const id = "replication_lag"
	if r.lastRepl == nil || len(r.lastRepl.Replicas) == 0 {
		return nil
	}
	var worst postgres.PGReplica
	for _, rep := range r.lastRepl.Replicas {
		if rep.ReplayLagBytes > worst.ReplayLagBytes {
			worst = rep
		}
	}
	if worst.ReplayLagBytes < ruleReplicationLagBytes {
		return nil
	}
	sev := SeverityWarning
	if worst.ReplayLagBytes >= 4*ruleReplicationLagBytes {
		sev = SeverityCritical
	}
	return &Advisory{
		ID:          id,
		Severity:    sev,
		Title:       "Replica is falling behind",
		Subject:     worst.ClientAddr,
		Detail:      fmt.Sprintf("%d bytes behind on replay (%.1fs lag).", worst.ReplayLagBytes, worst.ReplayLagSec),
		Remediation: "Check network throughput and replica I/O.",
		Metric:      "pg_replication.replicas",
	}
}

var wsCollapser = regexp.MustCompile(`\s+`)

// truncateQuery collapses internal whitespace and clips to n characters,
// appending "…" when truncation occurs.
func truncateQuery(s string, n int) string {
	s = strings.TrimSpace(wsCollapser.ReplaceAllString(s, " "))
	if len(s) <= n {
		return s
	}
	return s[:n] + "…"
}
