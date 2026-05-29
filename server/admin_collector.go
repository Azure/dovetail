// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/shirou/gopsutil/v4/process"

	"github.com/Azure/dovetail/backend/postgres"
	"github.com/Azure/dovetail/pkg/adminstore"
	"github.com/Azure/dovetail/pkg/logger"
)

const (
	// metricsCollectInterval is how often the admin collector gathers and
	// writes metrics to the admin store.
	metricsCollectInterval = 5 * time.Second

	// keySpaceCollectInterval is how often key-space analysis runs.
	// More expensive than other metrics since it queries kv_latest.
	keySpaceCollectInterval = 30 * time.Second

	// Category names used as adminstore key prefixes.
	categoryRPC          = "rpc"
	categoryCommandQ     = "cmdq"
	categoryPool         = "pool"
	categoryWatch        = "watch"
	categoryCache        = "cache"
	categoryRevision     = "revision"
	categoryKeySpace     = "keyspace"
	categoryReadPipeline = "readpipeline"
	categoryGRPCConn     = "grpcconn"
)

// AdminCollector runs a background goroutine that periodically gathers server
// metrics (RPC latencies, command queue, pool stats, watch registry, cache,
// compaction, key space) and writes them to the adminstore for consumption by
// the admin dashboard.
type AdminCollector struct {
	store    *adminstore.Store
	server   *Server
	recorder *MetricsRecorder

	// proc is a gopsutil handle for RSS/CPU/disk stats; nil = graceful no-op.
	proc *process.Process

	// prevNumGC tracks the last-seen NumGC to extract new GC timestamps.
	prevNumGC  uint32
	memCeiling uint64

	// storageMu guards the storage fields below, which are written by
	storageMu             sync.RWMutex
	storageActiveKeys     int64
	storageDataSize       int64
	storageTotalRevisions int64
	compactionPendingRows int64

	wg   sync.WaitGroup
	done chan struct{}
}

// NewAdminCollector creates a new AdminCollector.
func NewAdminCollector(store *adminstore.Store, server *Server, recorder *MetricsRecorder) *AdminCollector {
	return &AdminCollector{
		store:      store,
		server:     server,
		recorder:   recorder,
		proc:       initProcHandle(),
		memCeiling: getMemCeiling(),
		done:       make(chan struct{}),
	}
}

// Start begins the background collection goroutine.
func (c *AdminCollector) Start(ctx context.Context) {
	c.wg.Add(1)
	go c.collectLoop(ctx)
}

// Stop signals the collection goroutine to stop and waits for it to finish.
func (c *AdminCollector) Stop() {
	close(c.done)
	c.wg.Wait()
}

// collectLoop is the main background loop that collects metrics at regular intervals.
func (c *AdminCollector) collectLoop(ctx context.Context) {
	defer c.wg.Done()

	metricsTicker := time.NewTicker(metricsCollectInterval)
	defer metricsTicker.Stop()

	keySpaceTicker := time.NewTicker(keySpaceCollectInterval)
	defer keySpaceTicker.Stop()

	for {
		select {
		case <-c.done:
			return
		case <-ctx.Done():
			return
		case <-metricsTicker.C:
			c.collectMetrics(ctx)
		case <-keySpaceTicker.C:
			c.collectKeySpace(ctx)
		}
	}
}

// collectMetrics gathers all fast metrics and writes them to the admin store.
func (c *AdminCollector) collectMetrics(ctx context.Context) {
	c.collectRPCMetrics()
	c.collectCommandQueueMetrics()
	c.collectPoolStats()
	c.collectWatchStats()
	c.collectCacheStats()
	c.collectRevisionStats(ctx)
	c.collectReadPipelineStats()
	c.collectProcessStats()
	c.collectGRPCConnStats()
}

// ---------- RPC metrics ----------

// RPCSnapshot is the JSON-serializable RPC metrics written to the admin store.
type RPCSnapshot struct {
	Timestamp        time.Time        `json:"ts"`
	Methods          []MethodSnapshot `json:"methods"`
	HistogramBuckets []float64        `json:"histogram_buckets,omitempty"`
}

func (c *AdminCollector) collectRPCMetrics() {
	if c.recorder == nil {
		return
	}

	methods := c.recorder.Snapshot()
	// Skip writes when the recorder has no methods registered yet. Otherwise we
	// would overwrite a meaningful pre-restart snapshot in the same time bucket
	// with an empty one, breaking Seed on the next restart (which reads the most
	// recent entry and skips when methods is empty).
	if len(methods) == 0 {
		return
	}

	snap := RPCSnapshot{
		Timestamp:        time.Now(),
		Methods:          methods,
		HistogramBuckets: HistogramBucketsMs(),
	}

	data, err := json.Marshal(snap)
	if err != nil {
		logger.Debug("admin collector: failed to marshal RPC metrics", "error", err)
		return
	}

	if err := c.store.WriteSnapshot(categoryRPC, data); err != nil {
		logger.Debug("admin collector: failed to write RPC metrics", "error", err)
	}
}

// ---------- Command queue metrics ----------

// CommandQueueSnapshot is the JSON-serializable command queue metrics.
type CommandQueueSnapshot struct {
	Timestamp         time.Time `json:"ts"`
	BatchesExecuted   int64     `json:"batches_executed"`
	CommandsProcessed int64     `json:"commands_processed"`
	KeyOverlapWaits   int64     `json:"key_overlap_waits"`
	SemaphoreWaits    int64     `json:"semaphore_waits"`
	TotalSemWaitNs    int64     `json:"total_sem_wait_ns"`
	TotalExecTimeNs   int64     `json:"total_exec_time_ns"`
}

func (c *AdminCollector) collectCommandQueueMetrics() {
	cq := c.server.commandQueue
	if cq == nil {
		return
	}

	m := cq.metrics
	snap := CommandQueueSnapshot{
		Timestamp:         time.Now(),
		BatchesExecuted:   m.batchesExecuted.Load(),
		CommandsProcessed: m.commandsProcessed.Load(),
		KeyOverlapWaits:   m.keyOverlapWaits.Load(),
		SemaphoreWaits:    m.semaphoreWaits.Load(),
		TotalSemWaitNs:    m.totalSemWaitNs.Load(),
		TotalExecTimeNs:   m.totalExecTimeNs.Load(),
	}

	data, err := json.Marshal(snap)
	if err != nil {
		return
	}

	if err := c.store.WriteSnapshot(categoryCommandQ, data); err != nil {
		logger.Debug("admin collector: failed to write command queue metrics", "error", err)
	}
}

// ---------- Pool stats ----------

// PoolSnapshot is the JSON-serializable connection pool metrics.
type PoolSnapshot struct {
	Timestamp time.Time      `json:"ts"`
	Write     PoolStatEntry  `json:"write"`
	Read      PoolStatEntry  `json:"read"`
	Watch     *PoolStatEntry `json:"watch,omitempty"`
	Lease     *PoolStatEntry `json:"lease,omitempty"`
}

// PoolStatEntry represents a single connection pool's statistics.
type PoolStatEntry struct {
	TotalConns      int32         `json:"total_conns"`
	AcquiredConns   int32         `json:"acquired_conns"`
	IdleConns       int32         `json:"idle_conns"`
	MaxConns        int32         `json:"max_conns"`
	MinConns        int32         `json:"min_conns"`
	AcquireCount    int64         `json:"acquire_count"`
	AcquireDuration time.Duration `json:"acquire_duration_ns"`
}

func poolStatToEntry(s *pgxpool.Stat) PoolStatEntry {
	return PoolStatEntry{
		TotalConns:      s.TotalConns(),
		AcquiredConns:   s.AcquiredConns(),
		IdleConns:       s.IdleConns(),
		MaxConns:        s.MaxConns(),
		AcquireCount:    s.AcquireCount(),
		AcquireDuration: s.AcquireDuration(),
	}
}

func (c *AdminCollector) collectPoolStats() {
	store, ok := c.server.store.(*Store)
	if !ok {
		return
	}

	pgBackend, ok := store.backend.(*postgres.Backend)
	if !ok {
		return
	}

	writeStats, readStats := pgBackend.PoolStats()
	writeMin, readMin, watchMin, leaseMin := pgBackend.PoolMinConns()

	snap := PoolSnapshot{
		Timestamp: time.Now(),
		Write:     poolStatToEntry(writeStats),
		Read:      poolStatToEntry(readStats),
	}
	snap.Write.MinConns = writeMin
	snap.Read.MinConns = readMin

	if watchStats := pgBackend.WatchPoolStats(); watchStats != nil {
		entry := poolStatToEntry(watchStats)
		entry.MinConns = watchMin
		snap.Watch = &entry
	}

	if leaseStats := pgBackend.LeasePoolStats(); leaseStats != nil {
		entry := poolStatToEntry(leaseStats)
		entry.MinConns = leaseMin
		snap.Lease = &entry
	}

	data, err := json.Marshal(snap)
	if err != nil {
		return
	}

	if err := c.store.WriteSnapshot(categoryPool, data); err != nil {
		logger.Debug("admin collector: failed to write pool stats", "error", err)
	}
}

// ---------- Watch registry stats ----------

// WatchSnapshot is the JSON-serializable watch registry metrics.
type WatchSnapshot struct {
	Timestamp     time.Time `json:"ts"`
	ExactWatches  int       `json:"exact_watches"`
	PrefixWatches int       `json:"prefix_watches"`
	RangeWatches  int       `json:"range_watches"`
	TotalWatches  int       `json:"total_watches"`
	// ActiveStreams is the count of active gRPC Watch streams.
	ActiveStreams int `json:"active_streams"`
	// ActiveWatchers is the total count of registered watchers across all streams.
	ActiveWatchers int `json:"active_watchers"`
	// EventsDelivered is the cumulative count of events sent to gRPC clients.
	EventsDelivered int64 `json:"events_delivered"`
	// DeliveryErrors is the cumulative count of w.Send() failures.
	DeliveryErrors int64 `json:"delivery_errors"`
	// ReplayErrors is reserved for future use; always 0 in this version.
	ReplayErrors int64 `json:"replay_errors"`
	// EventsDropped is the cumulative count of events filtered by stream().
	EventsDropped int64              `json:"events_dropped"`
	Patterns      []WatchPatternSnap `json:"patterns,omitempty"`
	// Watchers contains per-watcher health snapshots for all registered watchers.
	// Empty on a cluster with no active watchers.
	Watchers []WatcherHealthSnap `json:"watchers,omitempty"`
}

// WatchPatternSnap is a single watch pattern for the admin API.
type WatchPatternSnap struct {
	Type         string `json:"type"`
	Key          string `json:"key"`
	Count        int    `json:"count"`
	ResourceType string `json:"resource_type"`
}

func (c *AdminCollector) collectWatchStats() {
	stats := c.server.store.WatchRegistryStats()

	snap := WatchSnapshot{
		Timestamp:     time.Now(),
		ExactWatches:  stats.ExactWatches,
		PrefixWatches: stats.PrefixWatches,
		RangeWatches:  stats.RangeWatches,
		TotalWatches:  stats.TotalWatches,
		ActiveStreams: int(c.server.activeWatchStreams.Load()),
	}

	// Collect per-pattern detail
	patterns := c.server.store.WatchRegistryPatternStats()
	if len(patterns) > 0 {
		snap.Patterns = make([]WatchPatternSnap, len(patterns))
		for i, p := range patterns {
			snap.Patterns[i] = WatchPatternSnap{
				Type:         watchPatternTypeName(p.Type),
				Key:          p.Key,
				Count:        p.Count,
				ResourceType: extractResourceType(p.Key),
			}
		}
	}

	// Collect per-watcher health and compute aggregate counters.
	// Guard against broadcaster not yet initialised (possible during slow startup).
	if c.server.broadcaster != nil {
		all := c.server.broadcaster.WatcherHealthStats()
		snap.ActiveWatchers = len(all)
		for _, h := range all {
			snap.EventsDelivered += h.EventsDelivered
			snap.DeliveryErrors += h.DeliveryErrors
			snap.EventsDropped += h.EventsDropped
		}
		if len(all) > 0 {
			snap.Watchers = all
		}
	}

	data, err := json.Marshal(snap)
	if err != nil {
		return
	}

	if err := c.store.WriteSnapshot(categoryWatch, data); err != nil {
		logger.Debug("admin collector: failed to write watch stats", "error", err)
	}
}

// watchPatternTypeName returns a human-readable name for the pattern type.
func watchPatternTypeName(t WatchPatternType) string {
	switch t {
	case WatchPatternExact:
		return "exact"
	case WatchPatternPrefix:
		return "prefix"
	case WatchPatternRange:
		return "range"
	default:
		return "unknown"
	}
}

// extractResourceType extracts the Kubernetes resource type from an etcd key path.
// For keys like "/registry/pods/default/nginx", it returns "pods".
// For range keys like "/registry/pods/ → /registry/pods0", it uses the first segment.
func extractResourceType(key string) string {
	// Handle range display keys (contain " → ")
	if idx := strings.Index(key, " → "); idx >= 0 {
		key = key[:idx]
	}

	if strings.HasPrefix(key, "/registry/") {
		parts := strings.SplitN(key, "/", 4) // ["", "registry", "pods", ...]
		if len(parts) >= 3 && parts[2] != "" {
			return parts[2]
		}
	}

	return "(other)"
}

// ---------- Cache stats ----------

// CacheSnapshot is the JSON-serializable cache metrics.
type CacheSnapshot struct {
	Timestamp time.Time `json:"ts"`
	Enabled   bool      `json:"enabled"`
	// Disk layer stats (from bitcache.Stats)
	Keys      int64 `json:"keys"`
	DataSize  int64 `json:"data_size"`
	IndexSize int64 `json:"index_size"`
	Reads     int64 `json:"reads"`
	Writes    int64 `json:"writes"`
	Deletes   int64 `json:"deletes"`
	Segments  int64 `json:"segments"`
	// Memory layer stats (from bitcache.MemStats)
	Entries         int64   `json:"entries"`
	MemoryUsed      int64   `json:"memory_used"`
	MemoryLimit     int64   `json:"memory_limit"`
	Hits            int64   `json:"hits"`
	Misses          int64   `json:"misses"`
	HitRate         float64 `json:"hit_rate"`
	Utilization     float64 `json:"utilization"`
	ForcedEvictions int64   `json:"forced_evictions"`
	SkippedWrites   int64   `json:"skipped_writes"`
	FlushedEntries  int64   `json:"flushed_entries"`
	FlushErrors     int64   `json:"flush_errors"`
	PendingFlushes  int64   `json:"pending_flushes"`
	// AdminStore disk usage
	AdminStoreDiskSize int64 `json:"adminstore_disk_size"`
}

func (c *AdminCollector) collectCacheStats() {
	store, ok := c.server.store.(*Store)
	if !ok {
		return
	}

	snap := CacheSnapshot{
		Timestamp: time.Now(),
		Enabled:   store.cacheManager.IsEnabled(),
	}

	if store.cacheManager.IsOpen() {
		ds := store.cacheManager.Stats()
		snap.Keys = ds.Keys
		snap.DataSize = ds.DataSize
		snap.IndexSize = ds.IndexSize
		snap.Reads = ds.Reads
		snap.Writes = ds.Writes
		snap.Deletes = ds.Deletes
		snap.Segments = ds.Segments

		ms := store.cacheManager.MemStats()
		snap.Entries = ms.Entries
		snap.MemoryUsed = ms.MemoryUsed
		snap.MemoryLimit = ms.MemoryLimit
		snap.Hits = ms.Hits
		snap.Misses = ms.Misses
		snap.HitRate = ms.HitRate
		snap.Utilization = ms.Utilization
		snap.ForcedEvictions = ms.ForcedEvictions
		snap.SkippedWrites = ms.SkippedWrites
		snap.FlushedEntries = ms.FlushedEntries
		snap.FlushErrors = ms.FlushErrors
		snap.PendingFlushes = ms.PendingFlushes
	}

	snap.AdminStoreDiskSize = c.store.DiskUsage()

	data, err := json.Marshal(snap)
	if err != nil {
		return
	}

	if err := c.store.WriteSnapshot(categoryCache, data); err != nil {
		logger.Debug("admin collector: failed to write cache stats", "error", err)
	}
}

// ---------- Read pipeline stats ----------

// ReadPipelineSnapshot is the combined JSON-serializable snapshot for the full
// read pipeline: KeyLookupBatcher (klb), ReadBatcher (rb), RangeQueryMultiplexer (rm),
// and EventFetchBatcher (efb).
type ReadPipelineSnapshot struct {
	Timestamp time.Time `json:"ts"`
	// KeyLookupBatcher counters
	KlbBatchesExecuted int64 `json:"klb_batches_executed"`
	KlbKeysProcessed   int64 `json:"klb_keys_processed"`
	KlbTotalQueryNs    int64 `json:"klb_total_query_ns"`
	KlbErrors          int64 `json:"klb_errors"`
	// ReadBatcher counters
	RbBatchesExecuted  int64 `json:"rb_batches_executed"`
	RbQueriesProcessed int64 `json:"rb_queries_processed"`
	RbTotalQueryNs     int64 `json:"rb_total_query_ns"`
	RbErrors           int64 `json:"rb_errors"`
	// RangeQueryMultiplexer counters
	RmBatchesExecuted  int64 `json:"rm_batches_executed"`
	RmQueriesProcessed int64 `json:"rm_queries_processed"`
	RmTotalQueryNs     int64 `json:"rm_total_query_ns"`
	RmErrors           int64 `json:"rm_errors"`
	RmReconnects       int64 `json:"rm_reconnects"`
	// EventFetchBatcher counters
	EfbBatchesExecuted   int64 `json:"efb_batches_executed"`
	EfbEventIDsProcessed int64 `json:"efb_event_ids_processed"`
	EfbTotalQueryNs      int64 `json:"efb_total_query_ns"`
	EfbErrors            int64 `json:"efb_errors"`
}

func (c *AdminCollector) collectReadPipelineStats() {
	store, ok := c.server.store.(*Store)
	if !ok {
		return
	}

	pgBackend, ok := store.backend.(*postgres.Backend)
	if !ok {
		return
	}

	klb := pgBackend.KeyLookupBatcherStats()
	var rb ReadBatcherStats
	if store.readBatcher != nil {
		rb = store.readBatcher.Stats()
	}
	rm := pgBackend.RangeMultiplexerStats()
	efb := pgBackend.EventFetchBatcherStats()

	snap := ReadPipelineSnapshot{
		Timestamp:            time.Now(),
		KlbBatchesExecuted:   klb.BatchesExecuted,
		KlbKeysProcessed:     klb.KeysProcessed,
		KlbTotalQueryNs:      klb.TotalQueryNs,
		KlbErrors:            klb.Errors,
		RbBatchesExecuted:    rb.BatchesExecuted,
		RbQueriesProcessed:   rb.QueriesProcessed,
		RbTotalQueryNs:       rb.TotalQueryNs,
		RbErrors:             rb.Errors,
		RmBatchesExecuted:    rm.BatchesExecuted,
		RmQueriesProcessed:   rm.QueriesProcessed,
		RmTotalQueryNs:       rm.TotalQueryNs,
		RmErrors:             rm.Errors,
		RmReconnects:         rm.Reconnects,
		EfbBatchesExecuted:   efb.BatchesExecuted,
		EfbEventIDsProcessed: efb.EventIDsProcessed,
		EfbTotalQueryNs:      efb.TotalQueryNs,
		EfbErrors:            efb.Errors,
	}

	data, err := json.Marshal(snap)
	if err != nil {
		return
	}

	if err := c.store.WriteSnapshot(categoryReadPipeline, data); err != nil {
		logger.Debug("admin collector: failed to write read pipeline stats", "error", err)
	}
}

// ---------- Revision stats ----------

// RevisionSnapshot is the JSON-serializable revision metrics.
type RevisionSnapshot struct {
	Timestamp            time.Time `json:"ts"`
	Revision             int64     `json:"revision"`
	CompactedRevision    int64     `json:"compacted_revision"`
	MaxCommittedRevision int64     `json:"max_committed_revision"`
	// Sequencer fields (populated when revisionSequencer is available)
	VisibleRevision    int64 `json:"visible_revision"`
	NextRevision       int64 `json:"next_revision"`
	AllocationHeadroom int64 `json:"allocation_headroom"`
	InFlightEstimate   int64 `json:"in_flight_estimate"`
	WatermarkGap       int64 `json:"watermark_gap"`
	// Storage fields (populated by collectKeySpace on 30s ticker)
	ActiveKeys     int64 `json:"active_keys"`
	TotalRevisions int64 `json:"total_revisions"`
	DataSize       int64 `json:"data_size"`
	// Compaction fields
	LastCleanedRevision   int64 `json:"last_cleaned_revision"`
	WatcherCapRevision    int64 `json:"watcher_cap_revision"`
	CompactionPending     int64 `json:"compaction_pending"`
	CompactionPendingRows int64 `json:"compaction_pending_rows"`
	CompactionPhase       int64 `json:"compaction_phase"`
	CompactionDeleted     int64 `json:"compaction_deleted"`
}

func (c *AdminCollector) collectRevisionStats(_ context.Context) {
	snap := RevisionSnapshot{
		Timestamp:            time.Now(),
		Revision:             c.server.store.Revision(),
		CompactedRevision:    c.server.store.CompactedRevision(),
		MaxCommittedRevision: c.server.store.MaxCommittedRevision(),
	}

	// Populate sequencer fields when available (Store type with revisionSequencer).
	if concreteStore, ok := c.server.store.(*Store); ok && concreteStore.revisionSequencer != nil {
		seq := concreteStore.revisionSequencer.Snapshot()
		snap.VisibleRevision = seq.VisibleRevision
		snap.NextRevision = seq.NextRevision
		snap.AllocationHeadroom = seq.AllocationHeadroom
		snap.InFlightEstimate = seq.InFlightEstimate
		snap.WatermarkGap = seq.WatermarkGap
	}

	// Carry forward storage fields written by collectKeySpace (30s ticker).
	c.storageMu.RLock()
	snap.ActiveKeys = c.storageActiveKeys
	snap.TotalRevisions = c.storageTotalRevisions
	snap.DataSize = c.storageDataSize
	snap.CompactionPendingRows = c.compactionPendingRows
	c.storageMu.RUnlock()

	// Populate compaction fields from concrete Store.
	if concreteStore, ok := c.server.store.(*Store); ok {
		lastCleaned := atomic.LoadInt64(&concreteStore.lastCleanedRevision)
		snap.LastCleanedRevision = lastCleaned
		snap.CompactionPending = snap.CompactedRevision - lastCleaned
		if snap.CompactionPending < 0 {
			snap.CompactionPending = 0
		}
		snap.CompactionPhase = atomic.LoadInt64(&concreteStore.compactionPhase)
		snap.CompactionDeleted = atomic.LoadInt64(&concreteStore.compactionDeletedTotal)
		if concreteStore.minActiveRevisionFn != nil {
			if minRev := concreteStore.minActiveRevisionFn(); minRev > 0 {
				snap.WatcherCapRevision = minRev
			}
		}
	}

	data, err := json.Marshal(snap)
	if err != nil {
		return
	}

	if err := c.store.WriteSnapshot(categoryRevision, data); err != nil {
		logger.Debug("admin collector: failed to write revision stats", "error", err)
	}
}

// ---------- Key space analysis ----------

// KeySpaceSnapshot is the JSON-serializable key space breakdown.
type KeySpaceSnapshot struct {
	Timestamp     time.Time          `json:"ts"`
	TotalKeys     int64              `json:"total_keys"`
	ResourceTypes []ResourceTypeInfo `json:"resource_types"`
}

// ResourceTypeInfo represents a Kubernetes resource type in the key space.
type ResourceTypeInfo struct {
	ResourceType string `json:"resource_type"`
	Count        int64  `json:"count"`
}

func (c *AdminCollector) collectKeySpace(ctx context.Context) {
	store, ok := c.server.store.(*Store)
	if !ok {
		return
	}

	pgBackend, ok := store.backend.(*postgres.Backend)
	if !ok {
		return
	}

	pool := pgBackend.GetReadPool()

	// Query kv_latest for key prefix distribution.
	// Uses a bytea prefix check to avoid calling encode() on every row —
	// only rows matching /registry/ are decoded via encode()+split_part().
	// The CTE ensures the expensive text conversion runs only on matching keys.
	rows, err := pool.Query(ctx, `
		WITH classified AS (
			SELECT
				CASE
					WHEN position(decode('2f72656769737472792f', 'hex') in key) = 1
					THEN split_part(encode(key, 'escape'), '/', 3)
					ELSE '(other)'
				END AS resource_type
			FROM kv_latest
			WHERE event_type = 0
		)
		SELECT resource_type, count(*) AS cnt
		FROM classified
		GROUP BY resource_type
		ORDER BY cnt DESC
	`)
	if err != nil {
		logger.Debug("admin collector: failed to query key space", "error", err)
		return
	}
	defer rows.Close()

	var totalKeys int64
	var types []ResourceTypeInfo

	for rows.Next() {
		var rt string
		var count int64
		if err := rows.Scan(&rt, &count); err != nil {
			logger.Debug("admin collector: failed to scan key space row", "error", err)
			return
		}
		// Normalize the resource type name (trim whitespace, lowercase)
		rt = strings.TrimSpace(rt)
		totalKeys += count
		types = append(types, ResourceTypeInfo{
			ResourceType: rt,
			Count:        count,
		})
	}

	if err := rows.Err(); err != nil {
		logger.Debug("admin collector: error iterating key space rows", "error", err)
		return
	}

	// Query active key count (event_type=0 means live/put, not deleted).
	// kv_latest already filters to the latest event per key, so this is a cheap count.
	var activeKeys int64
	if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM kv_latest WHERE event_type = 0`).Scan(&activeKeys); err != nil {
		logger.Debug("admin collector: failed to query active keys", "error", err)
	}

	// Query database size — used in the Revision card Storage section.
	dataSize, err := pgBackend.DatabaseSize(ctx)
	if err != nil {
		logger.Debug("admin collector: failed to query database size", "error", err)
	}

	// Query rows pending compaction deletion.
	var pendingRows int64
	compactedRev := c.server.store.CompactedRevision()
	if compactedRev > 0 {
		_ = pool.QueryRow(ctx, `/* dovetail:pg_health */ SELECT count(*) FROM kv_events WHERE revision < $1`, compactedRev).Scan(&pendingRows)
	}

	// Query total kv_events rows.
	var totalRevisions int64
	_ = pool.QueryRow(ctx, `/* dovetail:pg_health */ SELECT count(*) FROM kv_events`).Scan(&totalRevisions)

	// Persist storage fields so collectRevisionStats can embed them.
	c.storageMu.Lock()
	c.storageActiveKeys = activeKeys
	c.storageDataSize = dataSize
	c.storageTotalRevisions = totalRevisions
	c.compactionPendingRows = pendingRows
	c.storageMu.Unlock()

	snap := KeySpaceSnapshot{
		Timestamp:     time.Now(),
		TotalKeys:     totalKeys,
		ResourceTypes: types,
	}

	data, err := json.Marshal(snap)
	if err != nil {
		return
	}

	if err := c.store.WriteSnapshot(categoryKeySpace, data); err != nil {
		logger.Debug("admin collector: failed to write key space metrics", "error", err)
	}
}

// ---------- gRPC connection stats ----------

// GRPCConnSnapshot is the JSON-serializable gRPC connection metrics.
type GRPCConnSnapshot struct {
	Timestamp    time.Time `json:"ts"`
	ActiveConns  int64     `json:"active_conns"`
	TotalAccepts int64     `json:"total_accepts"`
	TotalCloses  int64     `json:"total_closes"`
	WatchStreams int64     `json:"watch_streams"`
}

func (c *AdminCollector) collectGRPCConnStats() {
	if c.server.grpcConnStats == nil {
		return
	}

	snap := GRPCConnSnapshot{
		Timestamp:    time.Now(),
		ActiveConns:  c.server.grpcConnStats.ActiveConns(),
		TotalAccepts: c.server.grpcConnStats.TotalAccepts(),
		TotalCloses:  c.server.grpcConnStats.TotalCloses(),
		WatchStreams: c.server.activeWatchStreams.Load(),
	}

	data, err := json.Marshal(snap)
	if err != nil {
		return
	}

	if err := c.store.WriteSnapshot(categoryGRPCConn, data); err != nil {
		logger.Debug("admin collector: failed to write gRPC conn stats", "error", err)
	}
}
