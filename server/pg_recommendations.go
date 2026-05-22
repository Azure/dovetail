// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"fmt"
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
	ruleCheckpointMinEvents    = 5                // checkpoints in the delta window before the rule may fire
	ruleReplicationLagBytes    = 64 * 1024 * 1024 // 64 MiB

	// Host scale-up rule thresholds (system_stats-dependent).
	ruleHostCPUIdleMaxPct      = 10.0
	ruleHostCPUIOWaitMaxPct    = 30.0
	ruleHostCPUSustainTicks    = 6
	ruleHostIOWaitWarnPct      = 30.0
	ruleHostIOWaitCritPct      = 50.0
	ruleHostIOWaitSustainTicks = 6
	ruleHostMemoryWarnRatio    = 0.92
	ruleHostMemoryCritRatio    = 0.96
	ruleHostMemorySustainTicks = 6
	ruleDiskSpaceWarnDays      = 30
	ruleDiskSpaceCritDays      = 7
	ruleDiskSpaceMinDBBytes    = 20 * (1 << 30) // 20 GB - below this the absolute number is not actionable

	// Postgres-config and dovetail-pool tuning thresholds.
	ruleSharedBuffersTargetRatio = 0.25
	ruleWorkMemTempBytesPerSec   = 1 << 20 // 1 MB/s
	ruleWorkMemSustainTicks      = 6       // 3 min on slow tier
	ruleDovetailPoolWarnRatio    = 0.95
	ruleDovetailPoolCritRatio    = 0.98
	ruleDovetailPoolSustainTicks = 12
	rulePoolAcquireWaitMs        = 50.0
	rulePoolAcquireSustainTicks  = 12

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
	lastHost     *postgres.PGHost
	lastIO       *postgres.PGIO
	prevIO       *postgres.PGIO
	lastSettings *postgres.PGSettings
	lastPool     *pgPoolStats
	prevPool     *pgPoolStats
	lastBloat    []postgres.PGTableBloat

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

// UpdateHost stores the latest host snapshot for use by host-dependent rules.
// Called from the fast-tick path after rate computation.
func (r *pgRecommender) UpdateHost(h *postgres.PGHost) {
	r.mu.Lock()
	r.lastHost = h
	r.mu.Unlock()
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
	bloat []postgres.PGTableBloat,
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
	if bloat != nil {
		r.lastBloat = bloat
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
	if a := r.ruleReplicationLag(); a != nil {
		out = append(out, *a)
	}
	// Host scale-up rules (system_stats-dependent).
	if a := r.ruleHostCPUSaturated(); a != nil {
		out = append(out, *a)
	}
	if a := r.ruleHostDiskIOWait(); a != nil {
		out = append(out, *a)
	}
	if a := r.ruleHostMemoryPressure(); a != nil {
		out = append(out, *a)
	}
	if a := r.ruleHostDiskSpace(); a != nil {
		out = append(out, *a)
	}
	// Postgres-config tuning rules.
	if a := r.ruleSharedBuffersTooSmall(); a != nil {
		out = append(out, *a)
	}
	if a := r.ruleWorkMemTooSmall(); a != nil {
		out = append(out, *a)
	}
	// Dovetail pool rules (one advisory per saturating pool).
	out = append(out, r.ruleDovetailPoolSaturating()...)
	out = append(out, r.rulePoolAcquireWait()...)
	// Table bloat rule.
	out = append(out, r.ruleTableBloat(feats)...)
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
		Remediation: "Raise shared_buffers (currently serving from disk too often) or scale the VM to more RAM so a larger shared_buffers is practical.",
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
		Title:       "Postgres max_connections is saturating",
		Detail:      fmt.Sprintf("Active backends = %d / %d (%.0f%%).", r.lastOverview.TotalConnections, r.lastOverview.MaxConnections, ratio*100),
		Remediation: "Raise Postgres max_connections and restart, or reduce dovetail pool budgets via --write-pool-max-conns / --read-pool-max-conns / --lease-pool-max-conns.",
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
		Remediation: "Set idle_in_transaction_session_timeout on Postgres. Dovetail does not leave idle-in-txn under normal operation, so this points to a non-dovetail client.",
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
		Remediation: "Lower autovacuum_vacuum_scale_factor (default 0.2 → try 0.05) and/or raise autovacuum_max_workers. Increase maintenance_work_mem to speed individual vacuum runs.",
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
	detail := fmt.Sprintf("%.0f%% of checkpoints were request-driven (%d / %d) — max_wal_size is being hit before checkpoint_timeout elapses.",
		ratio*100, dReq, total)
	if r.lastSettings != nil && r.lastSettings.MaxWALSizeBytes > 0 {
		currentMB := r.lastSettings.MaxWALSizeBytes / (1024 * 1024)
		suggestedMB := currentMB * 2
		if suggestedMB > 16384 {
			suggestedMB = 16384
		}
		detail += fmt.Sprintf(" max_wal_size is currently %d MB; try %d MB.", currentMB, suggestedMB)
	}
	remediation := "Each request-driven checkpoint causes a brief fsync I/O spike that stalls etcd writes. " +
		"Raise max_wal_size (or, less commonly, checkpoint_timeout) to spread the work over time."
	if r.lastIO != nil && r.prevIO != nil && r.lastIO.WALBytes > r.prevIO.WALBytes {
		walDelta := r.lastIO.WALBytes - r.prevIO.WALBytes
		if walDelta > 100*1024*1024 { // > 100 MB in the sample window
			remediation += " WAL throughput is high — also consider raising wal_buffers."
		}
	}
	return &Advisory{
		ID:          id,
		Severity:    SeverityWarning,
		Title:       "Requested checkpoints dominate timed checkpoints",
		Detail:      detail,
		Remediation: remediation,
		Metric:      "pg_bgwriter_wal.checkpoints_req",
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
		Remediation: "Check replica network throughput and storage IOPS. If chronic, scale the replica VM up.",
		Metric:      "pg_replication.replicas",
	}
}

// ---- host scale-up rules (system_stats-dependent) ----

func (r *pgRecommender) ruleHostCPUSaturated() *Advisory {
	const id = "host_cpu_saturated"
	if r.lastHost == nil || !r.lastHost.Available {
		return nil
	}
	if r.lastHost.CPU.IdlePct >= ruleHostCPUIdleMaxPct || r.lastHost.CPU.IOWaitPct >= ruleHostCPUIOWaitMaxPct {
		r.sustainReset(id)
		return nil
	}
	if r.sustainHit(id) < ruleHostCPUSustainTicks {
		return nil
	}
	return &Advisory{
		ID:          id,
		Severity:    SeverityWarning,
		Title:       "Host CPU is saturated",
		Detail:      fmt.Sprintf("CPU idle %.1f%%, iowait %.1f%% — sustained CPU saturation.", r.lastHost.CPU.IdlePct, r.lastHost.CPU.IOWaitPct),
		Remediation: "Scale the Postgres VM to more vCPUs.",
		Metric:      "pg_host.cpu",
	}
}

func (r *pgRecommender) ruleHostDiskIOWait() *Advisory {
	const id = "host_disk_iowait"
	if r.lastHost == nil || !r.lastHost.Available {
		return nil
	}
	if r.lastHost.CPU.IOWaitPct < ruleHostIOWaitWarnPct {
		r.sustainReset(id)
		return nil
	}
	if r.sustainHit(id) < ruleHostIOWaitSustainTicks {
		return nil
	}
	sev := SeverityWarning
	if r.lastHost.CPU.IOWaitPct >= ruleHostIOWaitCritPct {
		sev = SeverityCritical
	}
	return &Advisory{
		ID:          id,
		Severity:    sev,
		Title:       "Host disk I/O wait is high",
		Detail:      fmt.Sprintf("CPU iowait %.1f%% — processes are stalled waiting on disk.", r.lastHost.CPU.IOWaitPct),
		Remediation: "Move Postgres to faster storage (higher IOPS / NVMe / premium SSD). If memory pressure is also firing, scale RAM first — high iowait often reflects buffer-cache thrashing.",
		Metric:      "pg_host.cpu.iowait_pct",
	}
}

func (r *pgRecommender) ruleHostMemoryPressure() *Advisory {
	const id = "host_memory_pressure"
	if r.lastHost == nil || !r.lastHost.Available || r.lastHost.Memory.TotalBytes == 0 {
		return nil
	}
	ratio := float64(r.lastHost.Memory.UsedBytes) / float64(r.lastHost.Memory.TotalBytes)
	hasSwap := r.lastHost.Memory.SwapUsedBytes > 0
	if ratio < ruleHostMemoryWarnRatio && !hasSwap {
		r.sustainReset(id)
		return nil
	}
	if r.sustainHit(id) < ruleHostMemorySustainTicks {
		return nil
	}
	sev := SeverityWarning
	if ratio >= ruleHostMemoryCritRatio || hasSwap {
		sev = SeverityCritical
	}
	return &Advisory{
		ID:          id,
		Severity:    sev,
		Title:       "Host memory pressure",
		Detail:      fmt.Sprintf("Memory used %.0f%% (%d MB / %d MB), swap used %d MB.", ratio*100, r.lastHost.Memory.UsedBytes/(1024*1024), r.lastHost.Memory.TotalBytes/(1024*1024), r.lastHost.Memory.SwapUsedBytes/(1024*1024)),
		Remediation: "Increase host RAM. Cross-check with low_cache_hit_ratio — both indicate shared_buffers is undersized relative to working set.",
		Metric:      "pg_host.memory",
	}
}

func (r *pgRecommender) ruleHostDiskSpace() *Advisory {
	const id = "host_disk_space"
	if r.dbSizeRingLen < len(r.dbSizeRing) {
		// Ring not fully populated yet (need 30 min of data).
		return nil
	}
	// Check monotonic-positive growth (no decreases).
	oldest := (r.dbSizeRingIdx) % len(r.dbSizeRing) // oldest slot
	prev := r.dbSizeRing[oldest]
	for i := 1; i < len(r.dbSizeRing); i++ {
		idx := (oldest + i) % len(r.dbSizeRing)
		if r.dbSizeRing[idx] < prev {
			// Non-monotonic: compaction or vacuum reclaimed space; not trending.
			r.sustainReset(id)
			return nil
		}
		prev = r.dbSizeRing[idx]
	}
	// Linear regression for slope (bytes/sec).
	slope, ok := r.dbSizeSlope()
	if !ok || slope <= 0 {
		r.sustainReset(id)
		return nil
	}
	currentBytes := r.dbSizeRing[(r.dbSizeRingIdx+len(r.dbSizeRing)-1)%len(r.dbSizeRing)]
	// Suppress on small databases: a fresh dovetail backfilling its first
	// few GB will trivially "double" within hours, but that's startup
	// transient, not a disk-pressure event the operator needs to act on.
	if currentBytes < ruleDiskSpaceMinDBBytes {
		r.sustainReset(id)
		return nil
	}
	growthPerHour := slope * 3600
	daysToDouble := float64(currentBytes) / (growthPerHour * 24)

	if daysToDouble > float64(ruleDiskSpaceWarnDays) {
		r.sustainReset(id)
		return nil
	}
	sev := SeverityWarning
	if daysToDouble < float64(ruleDiskSpaceCritDays) {
		sev = SeverityCritical
	}
	// Format the time-to-double in the largest sensible unit so a value
	// under one day doesn't render as "0 days".
	var ttd string
	switch {
	case daysToDouble >= 1:
		ttd = fmt.Sprintf("%.0f days", daysToDouble)
	case daysToDouble*24 >= 1:
		ttd = fmt.Sprintf("%.1f hours", daysToDouble*24)
	default:
		ttd = fmt.Sprintf("%.0f minutes", daysToDouble*24*60)
	}
	return &Advisory{
		ID:          id,
		Severity:    sev,
		Title:       "Database is growing rapidly",
		Detail:      fmt.Sprintf("DB size %.1f GB, growing at %.2f GB/h — estimated to double in %s.", float64(currentBytes)/(1024*1024*1024), growthPerHour/(1024*1024*1024), ttd),
		Remediation: "Expand the Postgres disk volume. If growth is driven by event retention, revisit dovetail's compaction settings.",
		Metric:      "pg_sizes.database_size_bytes",
	}
}

// dbSizeSlope computes the least-squares slope of the database-size ring buffer
// in bytes/second. Returns (slope, true) when computable, (0, false) otherwise.
func (r *pgRecommender) dbSizeSlope() (float64, bool) {
	if r.dbSizeRingLen < 2 {
		return 0, false
	}
	n := r.dbSizeRingLen
	oldest := r.dbSizeRingIdx % len(r.dbSizeRing)
	t0 := r.dbSizeAtRing[oldest]

	var sumX, sumY, sumXY, sumXX float64
	for i := 0; i < n; i++ {
		idx := (oldest + i) % len(r.dbSizeRing)
		x := r.dbSizeAtRing[idx].Sub(t0).Seconds()
		y := float64(r.dbSizeRing[idx])
		sumX += x
		sumY += y
		sumXY += x * y
		sumXX += x * x
	}
	nf := float64(n)
	denom := nf*sumXX - sumX*sumX
	if denom == 0 {
		return 0, false
	}
	slope := (nf*sumXY - sumX*sumY) / denom
	return slope, true
}

// ---- Postgres-config and dovetail-pool tuning rules ----

func (r *pgRecommender) ruleSharedBuffersTooSmall() *Advisory {
	const id = "shared_buffers_too_small"
	if r.lastOverview == nil || r.lastSettings == nil || r.lastHost == nil || !r.lastHost.Available {
		return nil
	}
	if r.lastHost.Memory.TotalBytes == 0 || r.lastSettings.SharedBuffersBytes == 0 {
		return nil
	}
	// Only fire when cache hit is also low — avoids false positive when shared_buffers
	// is technically small but the working set fits anyway.
	if r.lastOverview.CacheHitRatio >= 0.95 {
		return nil
	}
	targetBytes := int64(float64(r.lastHost.Memory.TotalBytes) * ruleSharedBuffersTargetRatio)
	if r.lastSettings.SharedBuffersBytes >= targetBytes {
		return nil
	}
	currentMB := r.lastSettings.SharedBuffersBytes / (1024 * 1024)
	targetMB := targetBytes / (1024 * 1024)
	ramMB := r.lastHost.Memory.TotalBytes / (1024 * 1024)
	pct := float64(r.lastSettings.SharedBuffersBytes) * 100 / float64(r.lastHost.Memory.TotalBytes)
	return &Advisory{
		ID:          id,
		Severity:    SeverityWarning,
		Title:       "shared_buffers is undersized",
		Detail:      fmt.Sprintf("shared_buffers = %d MB (%.0f%% of %d MB RAM), recommended ≥ 25%%.", currentMB, pct, ramMB),
		Remediation: fmt.Sprintf("Raise shared_buffers to %d MB and restart Postgres.", targetMB),
		Metric:      "pg_settings.shared_buffers_bytes",
	}
}

func (r *pgRecommender) ruleWorkMemTooSmall() *Advisory {
	const id = "work_mem_too_small"
	if r.lastIO == nil || r.prevIO == nil || r.lastSettings == nil {
		return nil
	}
	tempDelta := r.lastIO.TempBytes - r.prevIO.TempBytes
	if tempDelta < 0 {
		// Counter reset.
		r.sustainReset(id)
		return nil
	}
	// Approximate 30s between slow-tier samples.
	ratePerSec := float64(tempDelta) / 30.0
	if ratePerSec < float64(ruleWorkMemTempBytesPerSec) {
		r.sustainReset(id)
		return nil
	}
	if r.sustainHit(id) < ruleWorkMemSustainTicks {
		return nil
	}
	workMemMB := r.lastSettings.WorkMemBytes / (1024 * 1024)
	maxConns := r.lastSettings.MaxConnections
	return &Advisory{
		ID:          id,
		Severity:    SeverityWarning,
		Title:       "work_mem is too small — spilling to temp files",
		Detail:      fmt.Sprintf("Spilling %.1f MB/s to temp files. work_mem = %d MB.", ratePerSec/(1024*1024), workMemMB),
		Remediation: fmt.Sprintf("Raise work_mem cautiously — total budget is work_mem × max_connections × hash_mem_multiplier. With max_connections = %d, doubling work_mem doubles worst-case query memory.", maxConns),
		Metric:      "pg_io.temp_bytes",
	}
}

func (r *pgRecommender) ruleDovetailPoolSaturating() []Advisory {
	if r.lastPool == nil {
		return nil
	}
	var out []Advisory
	for _, p := range r.lastPool.Pools {
		if p.MaxConns == 0 {
			continue
		}
		ratio := float64(p.AcquiredConns) / float64(p.MaxConns)
		id := "dovetail_pool_saturating:" + p.Name
		if ratio < ruleDovetailPoolWarnRatio {
			r.sustainReset(id)
			continue
		}
		if r.sustainHit(id) < ruleDovetailPoolSustainTicks {
			continue
		}
		sev := SeverityWarning
		if ratio >= ruleDovetailPoolCritRatio {
			sev = SeverityCritical
		}
		out = append(out, Advisory{
			ID:          id,
			Severity:    sev,
			Title:       fmt.Sprintf("Dovetail %s pool is saturating", p.Name),
			Subject:     p.Name,
			Detail:      fmt.Sprintf("%s pool %d/%d (%.0f%%).", p.Name, p.AcquiredConns, p.MaxConns, ratio*100),
			Remediation: fmt.Sprintf("Raise %s.", poolFlag(p.Name)),
			Metric:      "pg_pool." + p.Name,
		})
	}
	return out
}

func (r *pgRecommender) rulePoolAcquireWait() []Advisory {
	if r.lastPool == nil || r.prevPool == nil {
		return nil
	}
	var out []Advisory
	prevByName := make(map[string]pgPoolStat, len(r.prevPool.Pools))
	for _, p := range r.prevPool.Pools {
		prevByName[p.Name] = p
	}
	for _, p := range r.lastPool.Pools {
		prev, ok := prevByName[p.Name]
		if !ok {
			continue
		}
		countDelta := p.AcquireCount - prev.AcquireCount
		if countDelta <= 0 {
			continue
		}
		durDelta := p.AcquireDuration - prev.AcquireDuration
		if durDelta < 0 {
			continue
		}
		meanMs := float64(durDelta.Milliseconds()) / float64(countDelta)
		id := "pool_acquire_wait:" + p.Name
		if meanMs < rulePoolAcquireWaitMs {
			r.sustainReset(id)
			continue
		}
		// Only flag latency when the pool is also currently under pressure.
		// A high mean wait with low current utilization is historical noise.
		if p.MaxConns == 0 || float64(p.AcquiredConns)/float64(p.MaxConns) < 0.85 {
			r.sustainReset(id)
			continue
		}
		if r.sustainHit(id) < rulePoolAcquireSustainTicks {
			continue
		}
		out = append(out, Advisory{
			ID:          id,
			Severity:    SeverityWarning,
			Title:       fmt.Sprintf("Dovetail %s pool acquire latency is high", p.Name),
			Subject:     p.Name,
			Detail:      fmt.Sprintf("%s pool mean acquire wait %.1fms over %d acquires.", p.Name, meanMs, countDelta),
			Remediation: fmt.Sprintf("Raise %s. Consider raising --pool-max-conn-lifetime and --pool-max-conn-idle-time so connections aren't churning.", poolFlag(p.Name)),
			Metric:      "pg_pool." + p.Name + ".acquire_duration",
		})
	}
	return out
}

// poolFlag returns the dovetail CLI flag name for a given pool.
func poolFlag(name string) string {
	switch name {
	case "write":
		return "--write-pool-max-conns"
	case "read":
		return "--read-pool-max-conns"
	case "live_poll":
		return "--read-pool-max-conns (live_poll is sized from the read pool budget)"
	case "lease":
		return "--lease-pool-max-conns"
	default:
		return "--<pool>-pool-max-conns"
	}
}

// ruleTableBloat fires per-table when reclaimable space exceeds thresholds.
func (r *pgRecommender) ruleTableBloat(feats postgres.PGFeatures) []Advisory {
	if r.lastBloat == nil {
		// No pgstattuple — emit a hint.
		if !feats.HasPgstattuple {
			id := "install_pgstattuple"
			if r.sustainHit(id) >= 2 {
				return []Advisory{{
					ID:          id,
					Severity:    SeverityInfo,
					Title:       "Install pgstattuple for accurate bloat detection",
					Detail:      "Without pgstattuple, dovetail cannot measure table and TOAST bloat.",
					Remediation: "Run: CREATE EXTENSION pgstattuple",
				}}
			}
		}
		return nil
	}

	var out []Advisory
	for _, tb := range r.lastBloat {
		if tb.ReclaimableBytes < repackBloatMinBytes || tb.BloatRatio < repackBloatMinRatio {
			r.sustainReset("table_bloat:" + tb.TableName)
			continue
		}
		id := "table_bloat:" + tb.TableName
		if r.sustainHit(id) < 2 {
			continue
		}
		reclaimGB := float64(tb.ReclaimableBytes) / (1 << 30)
		pct := tb.BloatRatio * 100

		if feats.HasPgRepack {
			out = append(out, Advisory{
				ID:          id,
				Severity:    SeverityWarning,
				Title:       fmt.Sprintf("Table %s has %.1f GB reclaimable (%.0f%% bloat)", tb.TableName, reclaimGB, pct),
				Subject:     tb.TableName,
				Detail:      fmt.Sprintf("Total size: %d MB, reclaimable: %.1f GB (%.0f%%). pg_repack is installed.", tb.TotalBytes/(1<<20), reclaimGB, pct),
				Remediation: fmt.Sprintf("Preferred (online, no etcd downtime): run pg_repack out of band from the dovetail host or another machine that can reach this Postgres: `pg_repack -h <host> -d <db> -t public.%s`. The rebuild creates a shadow copy, so reserve ~%.0f GB of free disk space and expect minutes-to-hours of elevated I/O on the database host.\n\nFallback (offline): `VACUUM FULL %s` reclaims the space without pg_repack, but takes an ACCESS EXCLUSIVE lock for the duration. Every etcd read and write against dovetail will block until it finishes — minutes-to-tens-of-minutes for a multi-GB table. Only acceptable during a planned maintenance window.", tb.TableName, float64(tb.TotalBytes)/(1<<30), tb.TableName),
			})
		} else {
			out = append(out, Advisory{
				ID:          id,
				Severity:    SeverityWarning,
				Title:       fmt.Sprintf("Table %s has %.1f GB reclaimable (%.0f%% bloat)", tb.TableName, reclaimGB, pct),
				Subject:     tb.TableName,
				Detail:      fmt.Sprintf("Total size: %d MB, reclaimable: %.1f GB (%.0f%%). Regular VACUUM cannot reclaim this space.", tb.TotalBytes/(1<<20), reclaimGB, pct),
				Remediation: fmt.Sprintf("Preferred (online): install pg_repack (`CREATE EXTENSION pg_repack`) and rebuild out of band: `pg_repack -h <host> -d <db> -t public.%s`. No exclusive lock; reserve ~%.0f GB of free disk space for the shadow copy.\n\nFallback (offline): `VACUUM FULL %s` works without any extension, but takes an ACCESS EXCLUSIVE lock that blocks every etcd read and write for the duration — minutes-to-tens-of-minutes on a multi-GB table. Only acceptable during a planned maintenance window.", tb.TableName, float64(tb.TotalBytes)/(1<<30), tb.TableName),
			})
		}
	}
	return out
}
