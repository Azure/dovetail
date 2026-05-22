// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Azure/dovetail/backend/postgres"
	"github.com/Azure/dovetail/pkg/logger"
)

const (
	// Default maintenance configuration values.
	defaultMaintenanceInterval     = 5 * time.Minute
	defaultVacuumCooldown          = 30 * time.Minute
	defaultAnalyzeCooldown         = 1 * time.Hour
	defaultReindexCooldown         = 24 * time.Hour
	defaultDeadTupleThreshold      = 10000
	defaultDeadTupleRatio          = 0.05
	defaultIndexBloatThreshold     = 0.3
	defaultTimeBudget              = 60 * time.Second
	defaultRepackCooldown          = 1 * time.Hour
	defaultRepackTimeBudget        = 10 * time.Minute
	defaultMaintenanceLogRetention = 24 * time.Hour

	// Bloat thresholds for auto-repack.
	repackBloatMinBytes = 1 << 30  // 1 GB
	repackBloatMinRatio = 0.50     // 50%
)

// PGMaintenanceConfig holds configuration for the PostgreSQL maintenance worker.
type PGMaintenanceConfig struct {
	// Enabled controls whether the maintenance worker runs at all.
	Enabled bool

	// Interval between maintenance evaluation cycles.
	Interval time.Duration

	// VacuumCooldown is the minimum time between VACUUM operations on the same table.
	VacuumCooldown time.Duration

	// AnalyzeCooldown is the minimum time between ANALYZE operations on the same table.
	AnalyzeCooldown time.Duration

	// ReindexCooldown is the minimum time between REINDEX operations on the same index.
	ReindexCooldown time.Duration

	// DeadTupleThreshold is the absolute number of dead tuples before VACUUM is considered.
	DeadTupleThreshold int64

	// DeadTupleRatio is the ratio of dead tuples to live tuples above which VACUUM fires.
	DeadTupleRatio float64

	// IndexBloatThreshold is the estimated bloat ratio (0-1) above which REINDEX fires.
	IndexBloatThreshold float64

	// VacuumParallelWorkers controls VACUUM parallelism. 0 = omit PARALLEL clause.
	VacuumParallelWorkers int

	// TimeBudget is the maximum time per maintenance cycle for executing actions.
	TimeBudget time.Duration

	// RepackCooldown is the minimum time between pg_repack operations on the same table.
	RepackCooldown time.Duration

	// RepackTimeBudget is the separate time budget for repack operations per cycle.
	RepackTimeBudget time.Duration

	// MaintenanceWindow constrains when maintenance actions run (optional).
	// Format: "HH:MM-HH:MM" in UTC. Empty means always allowed.
	MaintenanceWindow string

	// LogRetention is how long maintenance log entries are kept in the admin store.
	LogRetention time.Duration
}

// DefaultPGMaintenanceConfig returns the default configuration.
func DefaultPGMaintenanceConfig() PGMaintenanceConfig {
	return PGMaintenanceConfig{
		Enabled:               true,
		Interval:              defaultMaintenanceInterval,
		VacuumCooldown:        defaultVacuumCooldown,
		AnalyzeCooldown:       defaultAnalyzeCooldown,
		ReindexCooldown:       defaultReindexCooldown,
		DeadTupleThreshold:    defaultDeadTupleThreshold,
		DeadTupleRatio:        defaultDeadTupleRatio,
		IndexBloatThreshold:   defaultIndexBloatThreshold,
		VacuumParallelWorkers: 0,
		TimeBudget:            defaultTimeBudget,
		RepackCooldown:        defaultRepackCooldown,
		RepackTimeBudget:      defaultRepackTimeBudget,
		LogRetention:          defaultMaintenanceLogRetention,
	}
}

// maintenanceTables is the list of tables the maintenance worker manages.
var maintenanceTables = []string{
	"kv_events",
	"kv_latest",
	"kv_leases",
	"kv_watch_index",
}

// maintenanceIndexes is the list of indexes the maintenance worker monitors.
var maintenanceIndexes = []string{
	"kv_events_revision_idx",
	"kv_events_key_idx",
	"kv_events_key_revision_idx",
	"kv_events_event_id_idx",
	"kv_leases_expires_at_idx",
	"kv_key_leases_key_idx",
	"kv_watch_index_scan_idx",
	"kv_watch_index_revision_idx",
}

// TableStats holds pg_stat_user_tables metrics for a single table.
type TableStats struct {
	TableName       string    `json:"table_name"`
	LiveTuples      int64     `json:"live_tuples"`
	DeadTuples      int64     `json:"dead_tuples"`
	DeadTupleRatio  float64   `json:"dead_tuple_ratio"`
	LastVacuum      time.Time `json:"last_vacuum,omitempty"`
	LastAutoVacuum  time.Time `json:"last_autovacuum,omitempty"`
	LastAnalyze     time.Time `json:"last_analyze,omitempty"`
	LastAutoAnalyze time.Time `json:"last_autoanalyze,omitempty"`
	TableSizeBytes  int64     `json:"table_size_bytes"`
}

// IndexStats holds metrics for a single index.
type IndexStats struct {
	IndexName      string  `json:"index_name"`
	TableName      string  `json:"table_name"`
	IndexSizeBytes int64   `json:"index_size_bytes"`
	IndexScans     int64   `json:"index_scans"`
	BloatEstimate  float64 `json:"bloat_estimate"`
	IsValid        bool    `json:"is_valid"`
}

// MaintenanceAction records an action taken by the maintenance worker.
type MaintenanceAction struct {
	Timestamp time.Time `json:"timestamp"`
	Action    string    `json:"action"`
	Target    string    `json:"target"`
	Duration  string    `json:"duration"`
	Error     string    `json:"error,omitempty"`
}

// MaintenanceStatus holds the current state exposed by the status endpoint.
type MaintenanceStatus struct {
	Enabled           bool                     `json:"enabled"`
	IsLeader          bool                     `json:"is_leader"`
	LastCycle         time.Time                `json:"last_cycle,omitempty"`
	LastCycleDuration string                   `json:"last_cycle_duration,omitempty"`
	NextWindow        string                   `json:"next_window,omitempty"`
	Tables            []TableStats             `json:"tables,omitempty"`
	Indexes           []IndexStats             `json:"indexes,omitempty"`
	Cooldowns         map[string]CooldownEntry `json:"cooldowns,omitempty"`
	RecentActions     []MaintenanceAction      `json:"recent_actions,omitempty"`
}

// CooldownEntry shows when a target becomes eligible again.
type CooldownEntry struct {
	LastAction time.Time `json:"last_action"`
	EligibleAt time.Time `json:"eligible_at"`
}

// PGMaintenanceWorker runs periodic PostgreSQL maintenance tasks (VACUUM, ANALYZE, REINDEX).
// It only runs on the leader instance to avoid duplicate maintenance across a cluster.
type PGMaintenanceWorker struct {
	pool    *pgxpool.Pool
	backend *postgres.Backend
	config  PGMaintenanceConfig

	mu            sync.RWMutex
	lastActions   map[string]time.Time // "vacuum:table" or "analyze:table" or "reindex:index" → last action time
	recentActions []MaintenanceAction
	lastCycle     time.Time
	lastCycleDur  time.Duration
	// For index bloat: track consecutive high-bloat readings
	bloatReadings map[string]int // index_name → consecutive high readings

	// pgstattuple extension availability (checked once)
	hasPgstattupleOnce sync.Once
	hasPgstattuple     bool

	// Latest bloat measurements (exposed for recommendations).
	lastBloat []postgres.PGTableBloat

	wg   sync.WaitGroup
	done chan struct{}
}

// NewPGMaintenanceWorker creates a new maintenance worker.
func NewPGMaintenanceWorker(pool *pgxpool.Pool, backend *postgres.Backend, config PGMaintenanceConfig) *PGMaintenanceWorker {
	return &PGMaintenanceWorker{
		pool:          pool,
		backend:       backend,
		config:        config,
		lastActions:   make(map[string]time.Time),
		bloatReadings: make(map[string]int),
		done:          make(chan struct{}),
	}
}

// Start begins the maintenance worker loop.
func (w *PGMaintenanceWorker) Start(ctx context.Context) {
	if !w.config.Enabled {
		logger.InfoContext(ctx, "PostgreSQL maintenance worker disabled")
		return
	}
	w.wg.Add(1)
	go w.loop(ctx)
	logger.InfoContext(ctx, "PostgreSQL maintenance worker started",
		"interval", w.config.Interval,
		"vacuum_cooldown", w.config.VacuumCooldown,
		"analyze_cooldown", w.config.AnalyzeCooldown,
		"reindex_cooldown", w.config.ReindexCooldown,
	)
}

// Stop signals the worker to stop and waits.
func (w *PGMaintenanceWorker) Stop() {
	close(w.done)
	w.wg.Wait()
}

// Status returns the current maintenance status.
func (w *PGMaintenanceWorker) Status() MaintenanceStatus {
	w.mu.RLock()
	defer w.mu.RUnlock()

	status := MaintenanceStatus{
		Enabled:   w.config.Enabled,
		IsLeader:  true, // Only runs on leader
		LastCycle: w.lastCycle,
	}
	if !w.lastCycle.IsZero() {
		status.LastCycleDuration = w.lastCycleDur.String()
	}
	if w.config.MaintenanceWindow != "" {
		status.NextWindow = w.nextWindowString()
	}

	// Copy cooldowns
	status.Cooldowns = make(map[string]CooldownEntry, len(w.lastActions))
	for key, t := range w.lastActions {
		var cooldown time.Duration
		if strings.HasPrefix(key, "vacuum:") {
			cooldown = w.config.VacuumCooldown
		} else if strings.HasPrefix(key, "analyze:") {
			cooldown = w.config.AnalyzeCooldown
		} else if strings.HasPrefix(key, "reindex:") {
			cooldown = w.config.ReindexCooldown
		}
		status.Cooldowns[key] = CooldownEntry{
			LastAction: t,
			EligibleAt: t.Add(cooldown),
		}
	}

	// Copy recent actions (last 20)
	maxActions := 20
	if len(w.recentActions) < maxActions {
		maxActions = len(w.recentActions)
	}
	if maxActions > 0 {
		start := len(w.recentActions) - maxActions
		status.RecentActions = make([]MaintenanceAction, maxActions)
		copy(status.RecentActions, w.recentActions[start:])
	}

	return status
}

func (w *PGMaintenanceWorker) loop(ctx context.Context) {
	defer w.wg.Done()

	ticker := time.NewTicker(w.config.Interval)
	defer ticker.Stop()

	for {
		select {
		case <-w.done:
			return
		case <-ctx.Done():
			return
		case <-ticker.C:
			w.runCycle(ctx)
		}
	}
}

func (w *PGMaintenanceWorker) runCycle(ctx context.Context) {
	start := time.Now()

	if !w.isWithinWindow() {
		logger.DebugContext(ctx, "Maintenance cycle skipped (outside window)")
		return
	}

	logger.InfoContext(ctx, "maintenance cycle starting")

	// Prune old log entries
	w.pruneOldActions()

	var (
		vacuumCount  int
		analyzeCount int
		reindexCount int
		cleanupCount int
		budgetUsed   time.Duration
	)

	// Collect table stats
	tables, err := w.collectTableStats(ctx)
	if err != nil {
		logger.WarnContext(ctx, "Failed to collect table stats for maintenance", "error", err)
		return
	}

	// Table-level metrics are written by PGHealthCollector (pg_vacuum
	// category), not by the maintenance worker.

	// Phase 1: VACUUM tables with high dead tuples
	for _, t := range tables {
		if budgetUsed >= w.config.TimeBudget {
			break
		}
		if w.shouldVacuum(t) && w.cooldownExpired("vacuum:"+t.TableName, w.config.VacuumCooldown) {
			dur, vacErr := w.executeVacuum(ctx, t.TableName)
			budgetUsed += dur
			vacuumCount++
			w.recordAction("VACUUM", t.TableName, dur, vacErr)
		}
	}

	// Phase 2: ANALYZE tables with stale stats
	for _, t := range tables {
		if budgetUsed >= w.config.TimeBudget {
			break
		}
		if w.shouldAnalyze(t) && w.cooldownExpired("analyze:"+t.TableName, w.config.AnalyzeCooldown) {
			dur, anaErr := w.executeAnalyze(ctx, t.TableName)
			budgetUsed += dur
			analyzeCount++
			w.recordAction("ANALYZE", t.TableName, dur, anaErr)
		}
	}

	// Phase 3: REINDEX bloated indexes
	indexes, err := w.collectIndexStats(ctx)
	if err != nil {
		logger.WarnContext(ctx, "Failed to collect index stats for maintenance", "error", err)
	} else {
		for _, idx := range indexes {
			if budgetUsed >= w.config.TimeBudget {
				break
			}
			if w.shouldReindex(idx) && w.cooldownExpired("reindex:"+idx.IndexName, w.config.ReindexCooldown) {
				dur, rErr := w.executeReindex(ctx, idx.IndexName)
				budgetUsed += dur
				reindexCount++
				w.recordAction("REINDEX", idx.IndexName, dur, rErr)
			}
		}
	}

	// Phase 4: Repack bloated tables (online, via pg_repack extension)
	var repackCount int
	if w.backend == nil {
		logger.InfoContext(ctx, "repack phase skipped: backend not configured")
	} else {
		feats := w.backend.Features(ctx)
		logger.InfoContext(ctx, "repack phase: feature probe",
			"has_pgstattuple", feats.HasPgstattuple, "has_pg_repack", feats.HasPgRepack)
		if feats.HasPgstattuple && feats.HasPgRepack {
			bloat := w.backend.CollectTableBloat(ctx, feats, maintenanceTables[:3])
			w.mu.Lock()
			w.lastBloat = bloat
			w.mu.Unlock()
			logger.InfoContext(ctx, "repack phase: bloat measurement complete",
				"tables_measured", len(bloat))

			var repackBudgetUsed time.Duration
			for _, tb := range bloat {
				if repackBudgetUsed >= w.config.RepackTimeBudget {
					logger.InfoContext(ctx, "repack phase: time budget exhausted",
						"budget", w.config.RepackTimeBudget, "used", repackBudgetUsed)
					break
				}
				meetsBytes := tb.ReclaimableBytes >= repackBloatMinBytes
				meetsRatio := tb.BloatRatio >= repackBloatMinRatio
				cooldownOK := w.cooldownExpired("repack:"+tb.TableName, w.config.RepackCooldown)
				logger.InfoContext(ctx, "repack phase: candidate evaluated",
					"table", tb.TableName,
					"reclaimable_bytes", tb.ReclaimableBytes,
					"bloat_ratio", tb.BloatRatio,
					"meets_bytes_threshold", meetsBytes,
					"meets_ratio_threshold", meetsRatio,
					"cooldown_expired", cooldownOK,
					"will_repack", meetsBytes && meetsRatio && cooldownOK,
				)
				if meetsBytes && meetsRatio && cooldownOK {
					dur, rErr := w.executeRepack(ctx, tb.TableName)
					repackBudgetUsed += dur
					repackCount++
					w.recordAction("REPACK", tb.TableName, dur, rErr)
				}
			}
		} else if feats.HasPgstattuple {
			// Measure bloat for recommendations even without pg_repack.
			logger.InfoContext(ctx, "repack phase: pg_repack extension missing; measuring bloat only")
			bloat := w.backend.CollectTableBloat(ctx, feats, maintenanceTables[:3])
			w.mu.Lock()
			w.lastBloat = bloat
			w.mu.Unlock()
		}
	}

	elapsed := time.Since(start)
	w.mu.Lock()
	w.lastCycle = start
	w.lastCycleDur = elapsed
	w.mu.Unlock()

	totalActions := vacuumCount + analyzeCount + reindexCount + repackCount + cleanupCount
	logger.Info("maintenance cycle completed",
		"actions", totalActions,
		"vacuum", vacuumCount,
		"analyze", analyzeCount,
		"reindex", reindexCount,
		"repack", repackCount,
		"cleanup", cleanupCount,
		"duration", elapsed,
		"skipped_budget", budgetUsed >= w.config.TimeBudget,
		"skipped_window", false,
	)
}

// collectTableStats queries pg_stat_user_tables for maintenance-relevant tables.
func (w *PGMaintenanceWorker) collectTableStats(ctx context.Context) ([]TableStats, error) {
	query := `
		SELECT
			relname,
			COALESCE(n_live_tup, 0),
			COALESCE(n_dead_tup, 0),
			last_vacuum,
			last_autovacuum,
			last_analyze,
			last_autoanalyze,
			pg_total_relation_size(relid)
		FROM pg_stat_user_tables
		WHERE relname = ANY($1)
		ORDER BY relname`

	rows, err := w.pool.Query(ctx, query, maintenanceTables)
	if err != nil {
		return nil, fmt.Errorf("failed to query pg_stat_user_tables: %w", err)
	}
	defer rows.Close()

	var stats []TableStats
	for rows.Next() {
		var s TableStats
		var lastVac, lastAutoVac, lastAna, lastAutoAna *time.Time
		if err := rows.Scan(&s.TableName, &s.LiveTuples, &s.DeadTuples,
			&lastVac, &lastAutoVac, &lastAna, &lastAutoAna, &s.TableSizeBytes); err != nil {
			return nil, fmt.Errorf("failed to scan table stats: %w", err)
		}
		if lastVac != nil {
			s.LastVacuum = *lastVac
		}
		if lastAutoVac != nil {
			s.LastAutoVacuum = *lastAutoVac
		}
		if lastAna != nil {
			s.LastAnalyze = *lastAna
		}
		if lastAutoAna != nil {
			s.LastAutoAnalyze = *lastAutoAna
		}
		if s.LiveTuples > 0 {
			s.DeadTupleRatio = float64(s.DeadTuples) / float64(s.LiveTuples)
		}
		stats = append(stats, s)
	}
	return stats, rows.Err()
}

// collectIndexStats queries index information and estimates bloat.
func (w *PGMaintenanceWorker) collectIndexStats(ctx context.Context) ([]IndexStats, error) {
	query := `
		SELECT
			c.relname AS index_name,
			t.relname AS table_name,
			pg_relation_size(c.oid) AS index_size,
			COALESCE(s.idx_scan, 0) AS index_scans,
			i.indisvalid AS is_valid
		FROM pg_class c
		JOIN pg_index i ON c.oid = i.indexrelid
		JOIN pg_class t ON t.oid = i.indrelid
		LEFT JOIN pg_stat_user_indexes s ON s.indexrelid = c.oid
		WHERE c.relname = ANY($1)
		ORDER BY c.relname`

	rows, err := w.pool.Query(ctx, query, maintenanceIndexes)
	if err != nil {
		return nil, fmt.Errorf("failed to query index stats: %w", err)
	}
	defer rows.Close()

	var stats []IndexStats
	for rows.Next() {
		var s IndexStats
		if err := rows.Scan(&s.IndexName, &s.TableName, &s.IndexSizeBytes, &s.IndexScans, &s.IsValid); err != nil {
			return nil, fmt.Errorf("failed to scan index stats: %w", err)
		}
		stats = append(stats, s)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	// Estimate bloat for each index
	for i := range stats {
		stats[i].BloatEstimate = w.estimateIndexBloat(ctx, stats[i].IndexName)
	}

	return stats, nil
}

// estimateIndexBloat estimates index bloat ratio (0-1).
func (w *PGMaintenanceWorker) estimateIndexBloat(ctx context.Context, indexName string) float64 {
	w.hasPgstattupleOnce.Do(func() {
		var exists bool
		err := w.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_extension WHERE extname = 'pgstattuple')`).Scan(&exists)
		if err == nil {
			w.hasPgstattuple = exists
		}
	})

	if w.hasPgstattuple {
		return w.estimateBloatPgstattuple(ctx, indexName)
	}
	return w.estimateBloatHeuristic(ctx, indexName)
}

// estimateBloatPgstattuple uses pgstatindex for accurate bloat estimation.
func (w *PGMaintenanceWorker) estimateBloatPgstattuple(ctx context.Context, indexName string) float64 {
	var leafFragmentation float64
	err := w.pool.QueryRow(ctx, fmt.Sprintf(`SELECT leaf_fragmentation FROM pgstatindex('%s')`, indexName)).Scan(&leafFragmentation)
	if err != nil {
		return 0
	}
	// leaf_fragmentation is percentage of empty space in leaf pages
	return leafFragmentation / 100.0
}

// estimateBloatHeuristic uses pg_class stats as a rough estimate.
func (w *PGMaintenanceWorker) estimateBloatHeuristic(ctx context.Context, indexName string) float64 {
	var actualSize int64
	var reltuples float64
	err := w.pool.QueryRow(ctx, `
		SELECT pg_relation_size(c.oid), c.reltuples
		FROM pg_class c WHERE c.relname = $1`, indexName).Scan(&actualSize, &reltuples)
	if err != nil || actualSize == 0 || reltuples <= 0 {
		return 0
	}
	// Rough estimate: 8 bytes per tuple pointer minimum in a B-tree
	estimatedMinSize := int64(reltuples * 8)
	bloat := 1.0 - float64(estimatedMinSize)/float64(actualSize)
	if bloat < 0 {
		return 0
	}
	if bloat > 1 {
		return 1
	}
	return bloat
}

// shouldVacuum decides whether a table needs vacuuming.
func (w *PGMaintenanceWorker) shouldVacuum(t TableStats) bool {
	return t.DeadTuples >= w.config.DeadTupleThreshold &&
		t.DeadTupleRatio >= w.config.DeadTupleRatio
}

// shouldAnalyze decides whether a table needs fresh statistics.
func (w *PGMaintenanceWorker) shouldAnalyze(t TableStats) bool {
	// Analyze if no analyze in the last 2x cooldown period
	threshold := time.Now().Add(-2 * w.config.AnalyzeCooldown)
	lastAna := t.LastAnalyze
	if t.LastAutoAnalyze.After(lastAna) {
		lastAna = t.LastAutoAnalyze
	}
	return lastAna.Before(threshold)
}

// shouldReindex decides whether an index needs reindexing.
func (w *PGMaintenanceWorker) shouldReindex(idx IndexStats) bool {
	if !idx.IsValid {
		return true // Always reindex invalid indexes
	}
	if idx.BloatEstimate < w.config.IndexBloatThreshold {
		w.mu.Lock()
		w.bloatReadings[idx.IndexName] = 0
		w.mu.Unlock()
		return false
	}
	// Require 2 consecutive high readings
	w.mu.Lock()
	w.bloatReadings[idx.IndexName]++
	readings := w.bloatReadings[idx.IndexName]
	w.mu.Unlock()
	return readings >= 2
}

// cooldownExpired checks if enough time has passed since the last action.
func (w *PGMaintenanceWorker) cooldownExpired(key string, cooldown time.Duration) bool {
	w.mu.RLock()
	last, ok := w.lastActions[key]
	w.mu.RUnlock()
	if !ok {
		return true
	}
	return time.Since(last) >= cooldown
}

// executeVacuum runs VACUUM on a table.
func (w *PGMaintenanceWorker) executeVacuum(ctx context.Context, table string) (time.Duration, error) {
	start := time.Now()
	var query string
	if w.config.VacuumParallelWorkers > 0 {
		query = fmt.Sprintf("VACUUM (PARALLEL %d) %s", w.config.VacuumParallelWorkers, table)
	} else {
		query = fmt.Sprintf("VACUUM %s", table)
	}
	_, err := w.pool.Exec(ctx, query)
	dur := time.Since(start)
	if err != nil {
		logger.Warn("Maintenance VACUUM failed", "table", table, "duration", dur, "error", err)
	} else {
		logger.Info("Maintenance VACUUM completed", "table", table, "duration", dur)
	}
	return dur, err
}

// executeAnalyze runs ANALYZE on a table.
func (w *PGMaintenanceWorker) executeAnalyze(ctx context.Context, table string) (time.Duration, error) {
	start := time.Now()
	query := fmt.Sprintf("ANALYZE %s", table)
	_, err := w.pool.Exec(ctx, query)
	dur := time.Since(start)
	if err != nil {
		logger.Warn("Maintenance ANALYZE failed", "table", table, "duration", dur, "error", err)
	} else {
		logger.Info("Maintenance ANALYZE completed", "table", table, "duration", dur)
	}
	return dur, err
}

// executeReindex runs REINDEX CONCURRENTLY on an index.
func (w *PGMaintenanceWorker) executeReindex(ctx context.Context, index string) (time.Duration, error) {
	start := time.Now()
	query := fmt.Sprintf("REINDEX INDEX CONCURRENTLY %s", index)
	_, err := w.pool.Exec(ctx, query)
	dur := time.Since(start)
	if err != nil {
		logger.Warn("Maintenance REINDEX failed", "index", index, "duration", dur, "error", err)
	} else {
		logger.Info("Maintenance REINDEX completed", "index", index, "duration", dur)
		// Reset bloat readings after successful reindex
		w.mu.Lock()
		w.bloatReadings[index] = 0
		w.mu.Unlock()
	}
	return dur, err
}

// executeRepack runs pg_repack on a table (online, minimal locking).
func (w *PGMaintenanceWorker) executeRepack(ctx context.Context, table string) (time.Duration, error) {
	start := time.Now()
	// Schema-qualify and cast to regclass so resolution is independent of
	// search_path and any naming ambiguity surfaces immediately.
	qualified := "public." + table
	logger.InfoContext(ctx, "Maintenance REPACK starting", "table", qualified)
	_, err := w.pool.Exec(ctx, "SELECT repack.repack_table($1::regclass)", qualified)
	dur := time.Since(start)
	if err != nil {
		logger.Warn("Maintenance REPACK failed", "table", qualified, "duration", dur, "error", err)
	} else {
		logger.Info("Maintenance REPACK completed", "table", qualified, "duration", dur)
	}
	return dur, err
}

// LastBloat returns the most recent bloat measurements (thread-safe).
func (w *PGMaintenanceWorker) LastBloat() []postgres.PGTableBloat {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.lastBloat
}

// recordAction records a maintenance action and updates cooldowns.
func (w *PGMaintenanceWorker) recordAction(action, target string, dur time.Duration, err error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	key := strings.ToLower(action) + ":" + target
	w.lastActions[key] = time.Now()

	entry := MaintenanceAction{
		Timestamp: time.Now(),
		Action:    action,
		Target:    target,
		Duration:  dur.String(),
	}
	if err != nil {
		entry.Error = err.Error()
	}
	w.recentActions = append(w.recentActions, entry)
}

// pruneOldActions removes actions older than LogRetention.
func (w *PGMaintenanceWorker) pruneOldActions() {
	w.mu.Lock()
	defer w.mu.Unlock()

	cutoff := time.Now().Add(-w.config.LogRetention)
	filtered := w.recentActions[:0]
	for _, a := range w.recentActions {
		if a.Timestamp.After(cutoff) {
			filtered = append(filtered, a)
		}
	}
	w.recentActions = filtered
}

// isWithinWindow checks if the current time is within the maintenance window.
func (w *PGMaintenanceWorker) isWithinWindow() bool {
	if w.config.MaintenanceWindow == "" {
		return true
	}
	start, end, ok := parseWindow(w.config.MaintenanceWindow)
	if !ok {
		return true // Invalid window means always allowed
	}
	now := time.Now().UTC()
	nowMinutes := now.Hour()*60 + now.Minute()
	if start <= end {
		return nowMinutes >= start && nowMinutes < end
	}
	// Window crosses midnight
	return nowMinutes >= start || nowMinutes < end
}

// nextWindowString returns a human-readable string about the next maintenance window.
func (w *PGMaintenanceWorker) nextWindowString() string {
	if w.config.MaintenanceWindow == "" {
		return "always"
	}
	start, end, ok := parseWindow(w.config.MaintenanceWindow)
	if !ok {
		return "invalid window"
	}
	return fmt.Sprintf("%02d:%02d-%02d:%02d UTC", start/60, start%60, end/60, end%60)
}

// parseWindow parses "HH:MM-HH:MM" into minutes-of-day.
func parseWindow(window string) (start, end int, ok bool) {
	parts := strings.SplitN(window, "-", 2)
	if len(parts) != 2 {
		return 0, 0, false
	}
	s, sOk := parseHHMM(parts[0])
	e, eOk := parseHHMM(parts[1])
	if !sOk || !eOk {
		return 0, 0, false
	}
	return s, e, true
}

func parseHHMM(s string) (int, bool) {
	parts := strings.SplitN(s, ":", 2)
	if len(parts) != 2 {
		return 0, false
	}
	var h, m int
	if _, err := fmt.Sscanf(parts[0], "%d", &h); err != nil || h < 0 || h > 23 {
		return 0, false
	}
	if _, err := fmt.Sscanf(parts[1], "%d", &m); err != nil || m < 0 || m > 59 {
		return 0, false
	}
	return h*60 + m, true
}
