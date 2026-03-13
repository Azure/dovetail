package server

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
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
	categoryRPC       = "rpc"
	categoryCommandQ  = "cmdq"
	categoryPool      = "pool"
	categoryWatch     = "watch"
	categoryCache     = "cache"
	categoryRevision  = "revision"
	categoryKeySpace  = "keyspace"
	categoryKeyLookup = "keylookup"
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

	wg   sync.WaitGroup
	done chan struct{}
}

// NewAdminCollector creates a new AdminCollector.
func NewAdminCollector(store *adminstore.Store, server *Server, recorder *MetricsRecorder) *AdminCollector {
	return &AdminCollector{
		store:    store,
		server:   server,
		recorder: recorder,
		proc:     initProcHandle(),
		done:     make(chan struct{}),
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
	c.collectKeyLookupBatcherStats()
	c.collectProcessStats()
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

	snap := RPCSnapshot{
		Timestamp:        time.Now(),
		Methods:          c.recorder.Snapshot(),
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
	Timestamp time.Time     `json:"ts"`
	Write     PoolStatEntry `json:"write"`
	Read      PoolStatEntry `json:"read"`
}

// PoolStatEntry represents a single connection pool's statistics.
type PoolStatEntry struct {
	TotalConns      int32         `json:"total_conns"`
	AcquiredConns   int32         `json:"acquired_conns"`
	IdleConns       int32         `json:"idle_conns"`
	AcquireCount    int64         `json:"acquire_count"`
	AcquireDuration time.Duration `json:"acquire_duration_ns"`
}

func poolStatToEntry(s *pgxpool.Stat) PoolStatEntry {
	return PoolStatEntry{
		TotalConns:      s.TotalConns(),
		AcquiredConns:   s.AcquiredConns(),
		IdleConns:       s.IdleConns(),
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

	snap := PoolSnapshot{
		Timestamp: time.Now(),
		Write:     poolStatToEntry(writeStats),
		Read:      poolStatToEntry(readStats),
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
	Keys      int64     `json:"keys"`
	DataSize  int64     `json:"data_size"`
	IndexSize int64     `json:"index_size"`
	Reads     int64     `json:"reads"`
	Writes    int64     `json:"writes"`
	Deletes   int64     `json:"deletes"`
	Segments  int64     `json:"segments"`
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
		stats := store.cacheManager.Stats()
		snap.Keys = stats.Keys
		snap.DataSize = stats.DataSize
		snap.IndexSize = stats.IndexSize
		snap.Reads = stats.Reads
		snap.Writes = stats.Writes
		snap.Deletes = stats.Deletes
		snap.Segments = stats.Segments
	}

	data, err := json.Marshal(snap)
	if err != nil {
		return
	}

	if err := c.store.WriteSnapshot(categoryCache, data); err != nil {
		logger.Debug("admin collector: failed to write cache stats", "error", err)
	}
}

// ---------- Key lookup batcher stats ----------

// KeyLookupBatcherSnapshot is the JSON-serializable key lookup batcher metrics.
type KeyLookupBatcherSnapshot struct {
	Timestamp       time.Time `json:"ts"`
	BatchesExecuted int64     `json:"batches_executed"`
	KeysProcessed   int64     `json:"keys_processed"`
	RequestsCulled  int64     `json:"requests_culled"`
	Errors          int64     `json:"errors"`
	DrainFlushes    int64     `json:"drain_flushes"`
	TimerFlushes    int64     `json:"timer_flushes"`
	SizeFlushes     int64     `json:"size_flushes"`
	TotalQueryNs    int64     `json:"total_query_ns"`
}

func (c *AdminCollector) collectKeyLookupBatcherStats() {
	store, ok := c.server.store.(*Store)
	if !ok {
		return
	}

	pgBackend, ok := store.backend.(*postgres.Backend)
	if !ok {
		return
	}

	stats := pgBackend.KeyLookupBatcherStats()
	snap := KeyLookupBatcherSnapshot{
		Timestamp:       time.Now(),
		BatchesExecuted: stats.BatchesExecuted,
		KeysProcessed:   stats.KeysProcessed,
		RequestsCulled:  stats.RequestsCulled,
		Errors:          stats.Errors,
		DrainFlushes:    stats.DrainFlushes,
		TimerFlushes:    stats.TimerFlushes,
		SizeFlushes:     stats.SizeFlushes,
		TotalQueryNs:    stats.TotalQueryNs,
	}

	data, err := json.Marshal(snap)
	if err != nil {
		return
	}

	if err := c.store.WriteSnapshot(categoryKeyLookup, data); err != nil {
		logger.Debug("admin collector: failed to write key lookup batcher stats", "error", err)
	}
}

// ---------- Revision stats ----------

// RevisionSnapshot is the JSON-serializable revision metrics.
type RevisionSnapshot struct {
	Timestamp            time.Time `json:"ts"`
	Revision             int64     `json:"revision"`
	CompactedRevision    int64     `json:"compacted_revision"`
	MaxCommittedRevision int64     `json:"max_committed_revision"`
}

func (c *AdminCollector) collectRevisionStats(_ context.Context) {
	snap := RevisionSnapshot{
		Timestamp:            time.Now(),
		Revision:             c.server.store.Revision(),
		CompactedRevision:    c.server.store.CompactedRevision(),
		MaxCommittedRevision: c.server.store.MaxCommittedRevision(),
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
	// Uses encode(key, 'escape') instead of convert_from(key, 'UTF8') to safely
	// handle keys that may contain non-UTF8 binary data (e.g. lease keys with
	// binary-encoded lease IDs). The escape encoding produces a text
	// representation that preserves ASCII characters while escaping non-ASCII
	// bytes, allowing LIKE and split_part to work on all keys without error.
	rows, err := pool.Query(ctx, `
		SELECT
			CASE
				WHEN encode(key, 'escape') LIKE '/registry/%'
				THEN split_part(encode(key, 'escape'), '/', 3)
				ELSE '(other)'
			END AS resource_type,
			count(*) AS cnt
		FROM kv_latest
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
