// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"encoding/json"
	"sync"
	"time"

	"github.com/Azure/dovetail/backend/postgres"
	"github.com/Azure/dovetail/pkg/adminstore"
	"github.com/Azure/dovetail/pkg/logger"
)

// Tier intervals for the PG health collector. Fast = lightweight cluster
// activity views (pg_stat_database, pg_stat_activity, pg_locks). Slow =
// heavier catalogs (pg_class size scans, pg_stat_statements top-N).
const (
	pgHealthFastInterval = 5 * time.Second
	pgHealthSlowInterval = 30 * time.Second
)

// Admin store category names for PG health snapshots. The handler exposes
// these directly so any new category is automatically queryable via the
// generic /admin/api/metrics endpoint.
const (
	categoryPGOverview        = "pg_overview"
	categoryPGLocks           = "pg_locks"
	categoryPGSizes           = "pg_sizes"
	categoryPGVacuum          = "pg_vacuum"
	categoryPGIndexes         = "pg_indexes"
	categoryPGSlowQueries     = "pg_slow_queries"
	categoryPGBGWriterWAL     = "pg_bgwriter_wal"
	categoryPGReplication     = "pg_replication"
	categoryPGIO              = "pg_io"
	categoryPGHost            = "pg_host"
	categoryPGSettings        = "pg_settings"
	categoryPGBloat           = "pg_bloat"
	categoryPGRecommendations = "pg_recommendations"
	categoryPGFeatures        = "pg_features"
)

// pgPoolStat captures a point-in-time snapshot of one dovetail connection pool.
// Used by the recommender to detect pool saturation and acquire-wait latency.
type pgPoolStat struct {
	Name            string        `json:"name"`
	TotalConns      int32         `json:"total_conns"`
	MaxConns        int32         `json:"max_conns"`
	AcquiredConns   int32         `json:"acquired_conns"`
	AcquireCount    int64         `json:"acquire_count"`
	AcquireDuration time.Duration `json:"acquire_duration"`
}

// pgPoolStats is the set of all dovetail pools.
type pgPoolStats struct {
	Pools []pgPoolStat `json:"pools"`
}

// PGHealthCollector runs a background goroutine that periodically polls the
// PostgreSQL backend for cluster-health snapshots (overview, sizes, vacuum,
// slow queries, etc.) and writes them to the adminstore for the dashboard's
// Database tab. It mirrors the AdminCollector structure: two tickers, one
// done channel, shutdown via Stop().
type PGHealthCollector struct {
	store   *adminstore.Store
	backend *postgres.Backend

	// recommender holds the rule-engine state (sustain-window counters).
	// Nil-safe: zero value means "no recommendations have been produced yet".
	recommender *pgRecommender

	// Previous samples for rate computation. Disk/network counters from
	// system_stats are cumulative since boot; pg_stat_database/pg_stat_wal
	// counters are cumulative since stats reset. We convert to per-second
	// rates by diffing successive samples in the collector layer (rather
	// than the backend) so backend methods remain pure SQL.
	mu           sync.Mutex
	prevIO       *postgres.PGIO
	prevHostDisk *postgres.PGHostDisk
	prevHostNet  *postgres.PGHostNetwork
	prevHostAt   time.Time

	// hostMetricsEnabled gates the Layer-2 system_stats host collection.
	// When false, collectFast skips CollectHost entirely and pg_host is
	// not written to the adminstore.
	hostMetricsEnabled bool

	// slowTickCount tracks slow-tier invocations so expensive probes
	// (e.g. pgstattuple bloat) run only every Nth tick.
	slowTickCount int

	wg   sync.WaitGroup
	done chan struct{}
}

// NewPGHealthCollector constructs a collector. The backend argument may be nil
// (non-postgres backends), in which case Start is a no-op.
func NewPGHealthCollector(store *adminstore.Store, backend *postgres.Backend) *PGHealthCollector {
	return &PGHealthCollector{
		store:              store,
		backend:            backend,
		recommender:        newPGRecommender(),
		hostMetricsEnabled: true,
		done:               make(chan struct{}),
	}
}

// SetHostMetricsEnabled toggles Layer-2 host metric collection. Must be called
// before Start.
func (c *PGHealthCollector) SetHostMetricsEnabled(enabled bool) {
	c.hostMetricsEnabled = enabled
}

// Start begins the background polling goroutine. Safe to call only once.
func (c *PGHealthCollector) Start(ctx context.Context) {
	if c.backend == nil || c.store == nil {
		return
	}
	c.wg.Add(1)
	go c.loop(ctx)
}

// Stop signals the polling goroutine to stop and waits for it to drain.
func (c *PGHealthCollector) Stop() {
	if c.backend == nil || c.store == nil {
		return
	}
	close(c.done)
	c.wg.Wait()
}

func (c *PGHealthCollector) loop(ctx context.Context) {
	defer c.wg.Done()

	// Persist detected features once on startup so the UI can render a flavor
	// banner immediately on first load without waiting for a slow tick.
	c.writeFeatures(ctx)

	// Prime both tiers so the first dashboard load has data without waiting
	// for the first ticker fire.
	c.collectFast(ctx)
	c.collectSlow(ctx)

	fast := time.NewTicker(pgHealthFastInterval)
	defer fast.Stop()
	slow := time.NewTicker(pgHealthSlowInterval)
	defer slow.Stop()

	for {
		select {
		case <-c.done:
			return
		case <-ctx.Done():
			return
		case <-fast.C:
			c.collectFast(ctx)
		case <-slow.C:
			c.collectSlow(ctx)
		}
	}
}

func (c *PGHealthCollector) writeFeatures(ctx context.Context) {
	feats := c.backend.Features(ctx)
	c.writeJSON(categoryPGFeatures, feats)
}

func (c *PGHealthCollector) collectFast(ctx context.Context) {
	overview := c.backend.CollectOverview(ctx)
	locks := c.backend.CollectLocks(ctx)

	c.writeJSON(categoryPGOverview, withTimestamp(overview))
	c.writeJSON(categoryPGLocks, withTimestamp(locks))

	if c.hostMetricsEnabled {
		feats := c.backend.Features(ctx)
		host := c.backend.CollectHost(ctx, feats)
		host = c.computeHostRates(host)
		c.writeJSON(categoryPGHost, withTimestamp(host))
		c.recommender.UpdateHost(&host)
	}

	// Recommendations are recomputed on every fast tick so pool-saturation
	// or lock-contention spikes show up promptly. The slow snapshots fall
	// through from their last evaluation.
	c.recompute(ctx, &overview, &locks, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
}

func (c *PGHealthCollector) collectSlow(ctx context.Context) {
	feats := c.backend.Features(ctx)
	sizes := c.backend.CollectSizes(ctx)
	vacuum := c.backend.CollectVacuum(ctx)
	indexes := c.backend.CollectIndexes(ctx, feats)
	slowQ := c.backend.CollectSlowQueries(ctx, feats)
	bgw := c.backend.CollectBGWriterWAL(ctx, feats)
	repl := c.backend.CollectReplication(ctx)
	io := c.backend.CollectIO(ctx, feats)
	io = c.computeIORates(io)
	settings := c.backend.CollectSettings(ctx)
	pools := c.collectPoolStats()

	// Collect bloat every 4th slow tick (~2 min) since pgstattuple is expensive.
	// Skip on the first tick (startup priming) to avoid blocking the collector
	// goroutine before the ticker loop begins.
	c.slowTickCount++
	var bloat []postgres.PGTableBloat
	if c.slowTickCount > 1 && c.slowTickCount%4 == 1 {
		logger.Info("collecting table bloat via pgstattuple", "has_pgstattuple", feats.HasPgstattuple)
		bloat = c.backend.CollectTableBloat(ctx, feats, []string{"kv_events", "kv_latest", "kv_watch_index"})
		if bloat != nil {
			c.writeJSON(categoryPGBloat, withTimestamp(bloat))
		}
	}

	c.writeJSON(categoryPGSizes, withTimestamp(sizes))
	c.writeJSON(categoryPGVacuum, withTimestamp(vacuum))
	c.writeJSON(categoryPGIndexes, withTimestamp(indexes))
	c.writeJSON(categoryPGSlowQueries, withTimestamp(slowQ))
	c.writeJSON(categoryPGBGWriterWAL, withTimestamp(bgw))
	c.writeJSON(categoryPGReplication, withTimestamp(repl))
	c.writeJSON(categoryPGIO, withTimestamp(io))
	c.writeJSON(categoryPGSettings, withTimestamp(settings))

	c.recompute(ctx, nil, nil, &sizes, &vacuum, &indexes, &slowQ, &bgw, &repl, &io, &settings, &pools, bloat)
}

// computeHostRates fills in disk/network per-second rates by diffing against
// the previous sample. The first call records baselines and emits zero rates.
// Counter-reset guard: when the current cumulative value is less than the
// previous (extension restarted, host rebooted) we rebase and emit zero.
func (c *PGHealthCollector) computeHostRates(h postgres.PGHost) postgres.PGHost {
	if !h.Available {
		return h
	}
	c.mu.Lock()
	defer c.mu.Unlock()

	now := h.SampledAt
	if c.prevHostAt.IsZero() {
		c.prevHostAt = now
		d := h.Disk
		n := h.Network
		c.prevHostDisk = &d
		c.prevHostNet = &n
		return h
	}

	elapsed := now.Sub(c.prevHostAt).Seconds()
	if elapsed <= 0 {
		return h
	}

	// Linux kernels report disk activity in 512-byte sectors regardless of
	// underlying device sector size; system_stats follows the same convention.
	const sectorBytes = 512
	if c.prevHostDisk != nil {
		readSectorsΔ := h.Disk.ReadSectors - c.prevHostDisk.ReadSectors
		writeSectorsΔ := h.Disk.WriteSectors - c.prevHostDisk.WriteSectors
		readOpsΔ := h.Disk.ReadOps - c.prevHostDisk.ReadOps
		writeOpsΔ := h.Disk.WriteOps - c.prevHostDisk.WriteOps
		if readSectorsΔ < 0 || writeSectorsΔ < 0 || readOpsΔ < 0 || writeOpsΔ < 0 {
			// counter reset: emit zero, rebase below
			h.Disk.ReadBytesPerSec = 0
			h.Disk.WriteBytesPerSec = 0
			h.Disk.ReadIOPS = 0
			h.Disk.WriteIOPS = 0
		} else {
			h.Disk.ReadBytesPerSec = float64(readSectorsΔ*sectorBytes) / elapsed
			h.Disk.WriteBytesPerSec = float64(writeSectorsΔ*sectorBytes) / elapsed
			h.Disk.ReadIOPS = float64(readOpsΔ) / elapsed
			h.Disk.WriteIOPS = float64(writeOpsΔ) / elapsed
		}
	}
	if c.prevHostNet != nil {
		rxΔ := h.Network.RXBytes - c.prevHostNet.RXBytes
		txΔ := h.Network.TXBytes - c.prevHostNet.TXBytes
		if rxΔ < 0 || txΔ < 0 {
			h.Network.RXBytesPerSec = 0
			h.Network.TXBytesPerSec = 0
		} else {
			h.Network.RXBytesPerSec = float64(rxΔ) / elapsed
			h.Network.TXBytesPerSec = float64(txΔ) / elapsed
		}
	}

	d := h.Disk
	n := h.Network
	c.prevHostDisk = &d
	c.prevHostNet = &n
	c.prevHostAt = now
	return h
}

// computeIORates leaves the cumulative fields untouched (the UI reuses
// /admin/api/metrics/history to derive rates from successive samples) but
// updates the in-memory previous-sample baseline so the recommender can read
// a rate via its own helpers in future. Today it primarily exists for
// counter-reset detection consistency with computeHostRates.
func (c *PGHealthCollector) computeIORates(io postgres.PGIO) postgres.PGIO {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.prevIO == nil {
		cp := io
		c.prevIO = &cp
		return io
	}
	// Counter reset: rebase silently. We do not mutate io fields - the UI
	// computes rates from history samples.
	if io.DatabaseHit < c.prevIO.DatabaseHit || io.DatabaseRead < c.prevIO.DatabaseRead {
		cp := io
		c.prevIO = &cp
		return io
	}
	cp := io
	c.prevIO = &cp
	return io
}

// collectPoolStats snapshots all dovetail connection pools.
func (c *PGHealthCollector) collectPoolStats() pgPoolStats {
	var ps pgPoolStats
	write, read := c.backend.PoolStats()
	if write != nil {
		ps.Pools = append(ps.Pools, pgPoolStat{
			Name: "write", TotalConns: write.TotalConns(), MaxConns: write.MaxConns(),
			AcquiredConns: write.AcquiredConns(), AcquireCount: write.AcquireCount(),
			AcquireDuration: write.AcquireDuration(),
		})
	}
	if read != nil {
		ps.Pools = append(ps.Pools, pgPoolStat{
			Name: "read", TotalConns: read.TotalConns(), MaxConns: read.MaxConns(),
			AcquiredConns: read.AcquiredConns(), AcquireCount: read.AcquireCount(),
			AcquireDuration: read.AcquireDuration(),
		})
	}
	if lp := c.backend.LivePollPoolStats(); lp != nil {
		ps.Pools = append(ps.Pools, pgPoolStat{
			Name: "live_poll", TotalConns: lp.TotalConns(), MaxConns: lp.MaxConns(),
			AcquiredConns: lp.AcquiredConns(), AcquireCount: lp.AcquireCount(),
			AcquireDuration: lp.AcquireDuration(),
		})
	}
	if ls := c.backend.LeasePoolStats(); ls != nil {
		ps.Pools = append(ps.Pools, pgPoolStat{
			Name: "lease", TotalConns: ls.TotalConns(), MaxConns: ls.MaxConns(),
			AcquiredConns: ls.AcquiredConns(), AcquireCount: ls.AcquireCount(),
			AcquireDuration: ls.AcquireDuration(),
		})
	}
	return ps
}

// recompute snapshots the latest set of inputs known to the recommender and
// writes the resulting Advisory slice to the admin store. Pointer arguments
// allow either tier to provide only the slices it just refreshed; the
// recommender retains the most-recent of each kind.
func (c *PGHealthCollector) recompute(
	ctx context.Context,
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
) {
	feats := c.backend.Features(ctx)
	advisories := c.recommender.Evaluate(feats, overview, locks, sizes, vacuum, indexes, slowQ, bgw, repl, io, settings, pools, bloat)
	c.writeJSON(categoryPGRecommendations, recommendationsPayload{
		Timestamp:  time.Now(),
		Suppressed: !feats.IsVanilla(),
		Flavor:     string(feats.Flavor),
		Advisories: advisories,
	})
}

func (c *PGHealthCollector) writeJSON(category string, payload any) {
	b, err := json.Marshal(payload)
	if err != nil {
		logger.Debug("pg_health collector: marshal failed", "category", category, "error", err)
		return
	}
	if err := c.store.WriteSnapshot(category, b); err != nil {
		logger.Debug("pg_health collector: write failed", "category", category, "error", err)
	}
}

// recommendationsPayload is the JSON envelope written to the
// pg_recommendations category. Suppressed=true means the recommender was
// skipped entirely (non-vanilla flavor) and the UI should show a banner
// instead of an empty state.
type recommendationsPayload struct {
	Timestamp  time.Time  `json:"ts"`
	Suppressed bool       `json:"suppressed"`
	Flavor     string     `json:"flavor"`
	Advisories []Advisory `json:"advisories"`
}

// withTimestamp wraps any snapshot value with a server-side timestamp so the
// UI can render "last updated N seconds ago" hints uniformly. We re-marshal
// into a thin envelope rather than mutating the typed structs.
type timestamped struct {
	Timestamp time.Time `json:"ts"`
	Snapshot  any       `json:"snapshot"`
}

func withTimestamp(snapshot any) timestamped {
	return timestamped{Timestamp: time.Now(), Snapshot: snapshot}
}
