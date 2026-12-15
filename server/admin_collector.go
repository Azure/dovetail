// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"time"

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
	categoryRevision     = "revision"
	categoryKeySpace     = "keyspace"
	categoryReadPipeline = "readpipeline"
	categoryGRPCConn     = "grpcconn"
)

// AdminCollector runs a background goroutine that periodically gathers server
// metrics (RPC latencies, command queue, pool stats, watches, cache,
// compaction, key space) and writes them to the adminstore for consumption by
// the admin dashboard.
type AdminCollector struct {
	metrics  prometheusSnapshots
	store    *adminstore.Store
	server   *Server
	recorder *MetricsRecorder

	// proc is a gopsutil handle for RSS/CPU/disk stats; nil = graceful no-op.
	proc *process.Process

	// prevNumGC tracks the last-seen NumGC to extract new GC timestamps.
	prevNumGC uint32

	// storageMu guards the storage fields below, which are written by
	storageMu                 sync.RWMutex
	storageActiveKeys         int64
	storageActiveAvailable    bool
	storageDataSize           int64
	storageTotalRevisions     int64
	storageRevisionsAvailable bool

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
	c.wg.Go(func() {
		c.collectLoop(ctx)
	})
}

// Stop signals the collection goroutine to stop and waits for it to finish.
func (c *AdminCollector) Stop() {
	close(c.done)
	c.wg.Wait()
}

// collectLoop is the main background loop that collects metrics at regular intervals.
func (c *AdminCollector) collectLoop(ctx context.Context) {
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

	c.metrics.publish(categoryRPC, snap.Timestamp, snap)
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

	c.metrics.publish(categoryCommandQ, snap.Timestamp, snap)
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
	// EmptyAcquireCount counts acquires that waited because no connection was idle.
	EmptyAcquireCount int64 `json:"empty_acquire_count"`
	// CanceledAcquireCount counts acquires abandoned because their context ended.
	CanceledAcquireCount int64 `json:"canceled_acquire_count"`
}

// poolStat is satisfied by *pgxpool.Stat and by postgres.PoolStat, which sums
// the read pool's shards.
type poolStat interface {
	TotalConns() int32
	AcquiredConns() int32
	IdleConns() int32
	MaxConns() int32
	AcquireCount() int64
	AcquireDuration() time.Duration
	EmptyAcquireCount() int64
	CanceledAcquireCount() int64
}

func poolStatToEntry(s poolStat) PoolStatEntry {
	return PoolStatEntry{
		TotalConns:      s.TotalConns(),
		AcquiredConns:   s.AcquiredConns(),
		IdleConns:       s.IdleConns(),
		MaxConns:        s.MaxConns(),
		AcquireCount:    s.AcquireCount(),
		AcquireDuration: s.AcquireDuration(),

		EmptyAcquireCount:    s.EmptyAcquireCount(),
		CanceledAcquireCount: s.CanceledAcquireCount(),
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

	c.metrics.publish(categoryPool, snap.Timestamp, snap)
	if err := c.store.WriteSnapshot(categoryPool, data); err != nil {
		logger.Debug("admin collector: failed to write pool stats", "error", err)
	}
}

// ---------- Watch stats ----------

// WatchSnapshot is the JSON-serializable watch metrics.
type WatchSnapshot struct {
	Timestamp time.Time `json:"ts"`
	// ActiveStreams counts open gRPC Watch handlers, including streams with no watches.
	ActiveStreams int `json:"active_streams"`
	// ActiveWatchers is the total count of registered watchers across all streams.
	ActiveWatchers int `json:"active_watchers"`
	// WatchersPerStream is ActiveWatchers / ActiveStreams, or zero with no streams.
	// This sampled logical-subscription ratio does not measure client receipt.
	WatchersPerStream float64 `json:"watchers_per_stream"`
	// EventsDelivered sums successful send event counts for currently registered
	// watchers, not client receipts. It can decrease when watchers unregister.
	EventsDelivered int64 `json:"events_delivered"`
	// DeliveryErrors sums delivery failures for currently registered watchers;
	// it is not a lifetime counter or a count of distinct failed streams.
	DeliveryErrors int64 `json:"delivery_errors"`
	// ChannelFullEpisodes counts broadcaster-lifetime transitions into blocked episodes.
	ChannelFullEpisodes int64 `json:"channel_full_episodes"`
	// ChannelRecovered counts broadcaster-lifetime episodes ended by a drain
	// before terminal cancellation, not client reconnects.
	ChannelRecovered int64 `json:"channel_recovered"`
	// BlockedWatchers is the current gauge of episodes not yet cleared by a drain or cancellation.
	BlockedWatchers int64 `json:"blocked_watchers"`
	// DeliveryStalls counts broadcaster-lifetime terminal live stalls, once per
	// watch whose stall signal wins, not once per failed RPC stream.
	DeliveryStalls int64 `json:"delivery_stalls"`
	// Stream failure counters count only the winning terminal cause per RPC over
	// the Server lifetime, independently of broadcaster or watcher removal.
	StreamFailureDeliveryStall int64 `json:"stream_failure_delivery_stall"`
	StreamFailureSendTimeout   int64 `json:"stream_failure_send_timeout"`
	// StreamFailureSendError includes winning SendMsg errors, including transport
	// cancellation, but excludes losing cleanup errors after a stall or timeout.
	StreamFailureSendError int64 `json:"stream_failure_send_error"`
	// ReplayErrors is the broadcaster-lifetime count of non-timeout historical replay failures.
	ReplayErrors int64 `json:"replay_errors"`
	// ReplayDeliveryTimeouts is the broadcaster-lifetime count of stalled replay deliveries.
	ReplayDeliveryTimeouts int64 `json:"replay_delivery_timeouts"`
	// EventsDropped sums filtered events for currently registered watchers,
	// not transport loss. It can decrease when watchers unregister.
	EventsDropped int64 `json:"events_dropped"`
	// Watchers contains per-watcher health snapshots for all registered watchers.
	// Empty on a cluster with no active watchers.
	Watchers []WatcherHealthSnap `json:"watchers,omitempty"`
}

func (c *AdminCollector) collectWatchStats() {
	streamFailures := c.server.watchStreamFailureStats()

	snap := WatchSnapshot{
		Timestamp:                  time.Now(),
		ActiveStreams:              int(c.server.activeWatchStreams.Load()),
		StreamFailureDeliveryStall: streamFailures.DeliveryStalls,
		StreamFailureSendTimeout:   streamFailures.SendTimeouts,
		StreamFailureSendError:     streamFailures.SendErrors,
	}

	// Sum current watchers' counters; removed watchers no longer contribute.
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
		if provider, ok := c.server.broadcaster.(ReplayStatsProvider); ok {
			replayStats := provider.ReplayStats()
			snap.ReplayErrors = replayStats.ReplayErrors
			snap.ReplayDeliveryTimeouts = replayStats.ReplayDeliveryTimeouts
		}
		if provider, ok := c.server.broadcaster.(WatchDeliveryStatsProvider); ok {
			deliveryStats := provider.WatchDeliveryStats()
			snap.ChannelFullEpisodes = deliveryStats.ChannelFullEpisodes
			snap.ChannelRecovered = deliveryStats.ChannelRecovered
			snap.BlockedWatchers = deliveryStats.CurrentBlocked
			snap.DeliveryStalls = deliveryStats.DeliveryStalls
		}
	}
	if snap.ActiveStreams > 0 {
		snap.WatchersPerStream = float64(snap.ActiveWatchers) / float64(snap.ActiveStreams)
	}

	data, err := json.Marshal(snap)
	if err != nil {
		return
	}

	c.metrics.publish(categoryWatch, snap.Timestamp, snap)
	if err := c.store.WriteSnapshot(categoryWatch, data); err != nil {
		logger.Debug("admin collector: failed to write watch stats", "error", err)
	}
}

// ---------- Read pipeline stats ----------

// ReadPipelineSnapshot is the JSON-serializable snapshot for the read pipeline.
// Latest reads are served directly from kv_latest through the read pool. This
// snapshot reports the optional Range encoding admission state while retaining
// the existing dashboard category.
type ReadPipelineSnapshot struct {
	Timestamp                            time.Time `json:"ts"`
	RangeLifecycleActive                 int64     `json:"range_lifecycle_active"`
	RangeLifecycleWaiters                int64     `json:"range_lifecycle_waiters"`
	RangeEncodedBytes                    int64     `json:"range_encoded_bytes"`
	RangeReservedBytes                   int64     `json:"range_reserved_bytes"`
	RangeEncodedWaiters                  int64     `json:"range_encoded_waiters"`
	RangeEncodingBudgetRetries           uint64    `json:"range_encoding_budget_retries"`
	RangeEncodingCancellations           uint64    `json:"range_encoding_cancellations"`
	RangeEncodingFailures                uint64    `json:"range_encoding_failures"`
	RangeEncodingAttempts                uint64    `json:"range_encoding_attempts"`
	RangeEncodingSuccesses               uint64    `json:"range_encoding_successes"`
	RangeEncodingFallbacks               uint64    `json:"range_encoding_fallbacks"`
	RangeEncodingLogicalBytes            uint64    `json:"range_encoding_logical_bytes"`
	RangeEncodingFinalReleases           uint64    `json:"range_encoding_final_releases"`
	RangeCountCanonicalCalls             uint64    `json:"range_count_canonical_calls"`
	RangeCountCanonicalFailures          uint64    `json:"range_count_canonical_failures"`
	RangeCountCanonicalDurationNanos     uint64    `json:"range_count_canonical_duration_ns"`
	RangeCountCanonicalResultTotal       uint64    `json:"range_count_canonical_result_total"`
	RangeCountOtherCalls                 uint64    `json:"range_count_other_calls"`
	RangeCountOtherFailures              uint64    `json:"range_count_other_failures"`
	RangeCountOtherDurationNanos         uint64    `json:"range_count_other_duration_ns"`
	RangeCountOtherResultTotal           uint64    `json:"range_count_other_result_total"`
	CanonicalShadowEnabled               bool      `json:"canonical_shadow_enabled"`
	CanonicalShadowReady                 bool      `json:"canonical_shadow_ready"`
	CanonicalShadowGeneration            uint64    `json:"canonical_shadow_generation"`
	CanonicalShadowIndexedRevision       int64     `json:"canonical_shadow_indexed_revision"`
	CanonicalShadowTargetRevision        int64     `json:"canonical_shadow_target_revision"`
	CanonicalShadowEntries               int64     `json:"canonical_shadow_entries"`
	CanonicalShadowModeledBytes          uint64    `json:"canonical_shadow_modeled_bytes"`
	CanonicalShadowPrimeAttempts         uint64    `json:"canonical_shadow_prime_attempts"`
	CanonicalShadowPrimeSuccesses        uint64    `json:"canonical_shadow_prime_successes"`
	CanonicalShadowPrimeFailures         uint64    `json:"canonical_shadow_prime_failures"`
	CanonicalShadowPrimeDurationNS       uint64    `json:"canonical_shadow_prime_duration_ns"`
	CanonicalShadowCommittedTransitions  uint64    `json:"canonical_shadow_committed_transitions"`
	CanonicalShadowStagedRevisions       uint64    `json:"canonical_shadow_staged_revisions"`
	CanonicalShadowZeroDeltaRevisions    uint64    `json:"canonical_shadow_zero_delta_revisions"`
	CanonicalShadowPublications          uint64    `json:"canonical_shadow_publications"`
	CanonicalShadowPendingRevisions      int64     `json:"canonical_shadow_pending_revisions"`
	CanonicalShadowLateOutcomes          uint64    `json:"canonical_shadow_late_outcomes"`
	CanonicalShadowConflictingOutcomes   uint64    `json:"canonical_shadow_conflicting_outcomes"`
	CanonicalShadowPoisonEvents          uint64    `json:"canonical_shadow_poison_events"`
	CanonicalShadowVerifyAttempts        uint64    `json:"canonical_shadow_verify_attempts"`
	CanonicalShadowVerifyMatches         uint64    `json:"canonical_shadow_verify_matches"`
	CanonicalShadowVerifyMismatches      uint64    `json:"canonical_shadow_verify_mismatches"`
	CanonicalShadowVerifyFailures        uint64    `json:"canonical_shadow_verify_failures"`
	CanonicalShadowVerifyDurationNS      uint64    `json:"canonical_shadow_verify_duration_ns"`
	CanonicalShadowVerifyRevision        int64     `json:"canonical_shadow_verify_revision"`
	CanonicalShadowVerifySuccessUnix     int64     `json:"canonical_shadow_verify_success_unix_ns"`
	CanonicalShadowServingCountOnlyHits  uint64    `json:"canonical_shadow_serving_count_only_hits"`
	CanonicalShadowServingListTotalHits  uint64    `json:"canonical_shadow_serving_list_total_hits"`
	CanonicalShadowServingMissNil        uint64    `json:"canonical_shadow_serving_miss_nil"`
	CanonicalShadowServingMissRevision   uint64    `json:"canonical_shadow_serving_miss_revision"`
	CanonicalShadowServingMissIneligible uint64    `json:"canonical_shadow_serving_miss_ineligible"`
	CanonicalShadowServingHitRate        float64   `json:"canonical_shadow_serving_hit_rate"`
}

func (c *AdminCollector) collectReadPipelineStats() {
	snap := ReadPipelineSnapshot{
		Timestamp:                  time.Now(),
		RangeLifecycleActive:       c.server.rangeEncodingMetrics.lifecycleActive.Load(),
		RangeLifecycleWaiters:      c.server.rangeEncodingMetrics.lifecycleWaiters.Load(),
		RangeEncodedBytes:          c.server.rangeEncodingMetrics.publishedBytes.Load(),
		RangeReservedBytes:         c.server.rangeEncodingMetrics.reservedBytes.Load(),
		RangeEncodedWaiters:        c.server.rangeEncodingMetrics.encodedWaiters.Load(),
		RangeEncodingBudgetRetries: c.server.rangeEncodingMetrics.budgetRetries.Load(),
		RangeEncodingCancellations: c.server.rangeEncodingMetrics.cancellations.Load(),
		RangeEncodingFailures:      c.server.rangeEncodingMetrics.encodingFailures.Load(),
		RangeEncodingAttempts:      c.server.rangeEncodingMetrics.attempts.Load(),
		RangeEncodingSuccesses:     c.server.rangeEncodingMetrics.successes.Load(),
		RangeEncodingFallbacks:     c.server.rangeEncodingMetrics.fallbacks.Load(),
		RangeEncodingLogicalBytes:  c.server.rangeEncodingMetrics.logicalBytes.Load(),
		RangeEncodingFinalReleases: c.server.rangeEncodingMetrics.finalReleases.Load(),
	}
	if store, ok := c.server.store.(*Store); ok {
		if shadow := store.canonicalPrefixShadow; shadow != nil {
			metrics := &shadow.metrics
			snap.CanonicalShadowEnabled = metrics.enabled.Load()
			snap.CanonicalShadowReady = metrics.ready.Load()
			snap.CanonicalShadowGeneration = metrics.generation.Load()
			snap.CanonicalShadowIndexedRevision = metrics.indexedRevision.Load()
			snap.CanonicalShadowTargetRevision = metrics.targetRevision.Load()
			snap.CanonicalShadowEntries = metrics.entries.Load()
			snap.CanonicalShadowModeledBytes = metrics.modeledBytes.Load()
			snap.CanonicalShadowPrimeAttempts = metrics.primeAttempts.Load()
			snap.CanonicalShadowPrimeSuccesses = metrics.primeSuccesses.Load()
			snap.CanonicalShadowPrimeFailures = metrics.primeFailures.Load()
			snap.CanonicalShadowPrimeDurationNS = metrics.primeDurationNanos.Load()
			snap.CanonicalShadowCommittedTransitions = metrics.committedTransitions.Load()
			snap.CanonicalShadowStagedRevisions = metrics.stagedRevisions.Load()
			snap.CanonicalShadowZeroDeltaRevisions = metrics.zeroDeltaRevisions.Load()
			snap.CanonicalShadowPublications = metrics.publications.Load()
			snap.CanonicalShadowPendingRevisions = metrics.pendingRevisions.Load()
			snap.CanonicalShadowLateOutcomes = metrics.lateOutcomes.Load()
			snap.CanonicalShadowConflictingOutcomes = metrics.conflictingOutcomes.Load()
			snap.CanonicalShadowPoisonEvents = metrics.poisonEvents.Load()
			snap.CanonicalShadowVerifyAttempts = metrics.verificationAttempts.Load()
			snap.CanonicalShadowVerifyMatches = metrics.verificationMatches.Load()
			snap.CanonicalShadowVerifyMismatches = metrics.verificationMismatches.Load()
			snap.CanonicalShadowVerifyFailures = metrics.verificationFailures.Load()
			snap.CanonicalShadowVerifyDurationNS = metrics.verificationDurationNS.Load()
			snap.CanonicalShadowVerifyRevision = metrics.verificationRevision.Load()
			snap.CanonicalShadowVerifySuccessUnix = metrics.verificationSuccessUnix.Load()
			countOnlyHits := metrics.servingCountOnlyHits.Load()
			listTotalHits := metrics.servingListTotalHits.Load()
			missNil := metrics.servingMissNil.Load()
			missRevision := metrics.servingMissRevision.Load()
			missIneligible := metrics.servingMissIneligible.Load()
			snap.CanonicalShadowServingCountOnlyHits = countOnlyHits
			snap.CanonicalShadowServingListTotalHits = listTotalHits
			snap.CanonicalShadowServingMissNil = missNil
			snap.CanonicalShadowServingMissRevision = missRevision
			snap.CanonicalShadowServingMissIneligible = missIneligible
			hits := countOnlyHits + listTotalHits
			total := hits + missNil + missRevision + missIneligible
			if total > 0 {
				snap.CanonicalShadowServingHitRate = float64(hits) / float64(total)
			}
		}
		if pgBackend, ok := store.backend.(*postgres.Backend); ok {
			canonical, other := pgBackend.RangeCountMetrics()
			snap.RangeCountCanonicalCalls = canonical.Calls
			snap.RangeCountCanonicalFailures = canonical.Failures
			snap.RangeCountCanonicalDurationNanos = canonical.DurationNanos
			snap.RangeCountCanonicalResultTotal = canonical.ResultTotal
			snap.RangeCountOtherCalls = other.Calls
			snap.RangeCountOtherFailures = other.Failures
			snap.RangeCountOtherDurationNanos = other.DurationNanos
			snap.RangeCountOtherResultTotal = other.ResultTotal
		}
	}
	data, err := json.Marshal(snap)
	if err != nil {
		return
	}
	c.metrics.publish(categoryReadPipeline, snap.Timestamp, snap)
	if err := c.store.WriteSnapshot(categoryReadPipeline, data); err != nil {
		logger.Debug("admin collector: failed to write read pipeline stats", "error", err)
	}
}

// ---------- Revision stats ----------

// RevisionSnapshot is the JSON-serializable revision metrics.
type RevisionSnapshot struct {
	rangePartitioned     bool
	watcherCapPresent    bool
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
	ActiveKeys              int64 `json:"active_keys"`
	TotalRevisions          int64 `json:"total_revisions"`
	DataSize                int64 `json:"data_size"`
	ActiveKeysAvailable     bool  `json:"active_keys_available"`
	ActiveKeysEstimated     bool  `json:"active_keys_estimated"`
	TotalRevisionsAvailable bool  `json:"total_revisions_available"`
	TotalRevisionsEstimated bool  `json:"total_revisions_estimated"`
	// Compaction fields
	LastCleanedRevision int64 `json:"last_cleaned_revision"`
	// WatcherCapRevision is the effective inclusive local automatic cap, not an
	// enqueue cursor. Zero means either an active zero bound or no known cap.
	WatcherCapRevision             int64 `json:"watcher_cap_revision"`
	CompactionPending              int64 `json:"compaction_pending"`
	CompactionPendingRows          int64 `json:"compaction_pending_rows"`
	CompactionPendingRowsAvailable bool  `json:"compaction_pending_rows_available"`
	CompactionPendingRowsExact     bool  `json:"compaction_pending_rows_exact"`
	CompactionPhase                int64 `json:"compaction_phase"`
	CompactionDeleted              int64 `json:"compaction_deleted"`
	CompactionLastBatchMs          int64 `json:"compaction_last_batch_ms"`
	CompactionSelectionBatch       int64 `json:"compaction_selection_batch"`
	CompactionSelectionTimeouts    int64 `json:"compaction_selection_timeouts"`
	CompactionMapFallbacks         int64 `json:"compaction_map_fallbacks"`
	// kv_events partition maintainer (range-partitioned layout only)
	KVEventsLivePartitions  int64 `json:"kv_events_live_partitions"`
	KVEventsHorizonHeadroom int64 `json:"kv_events_horizon_headroom"`
	KVEventsFilledParts     int64 `json:"kv_events_filled_partitions"`
	KVEventsBacklogParts    int64 `json:"kv_events_backlog_partitions"`
	KVEventsHorizonStalls   int64 `json:"kv_events_horizon_stalls"`
	KVEventsPartitionsMade  int64 `json:"kv_events_partitions_created"`
	KVEventsPartitionErrors int64 `json:"kv_events_partition_failures"`
	KVEventsPartitionStreak int64 `json:"kv_events_partition_consecutive_failures"`
	KVEventsMoved           int64 `json:"kv_events_partitions_moved"`
	KVEventsRowsMoved       int64 `json:"kv_events_survivors_moved"`
	KVEventsSurvivorPermill int64 `json:"kv_events_survivor_fraction_permille"`
	KVEventsMoveMs          int64 `json:"kv_events_survivor_move_ms"`
	KVEventsRetired         int64 `json:"kv_events_partitions_retired"`
	KVEventsRetireMs        int64 `json:"kv_events_retirement_ms"`
	KVEventsDetachWaitMs    int64 `json:"kv_events_detach_wait_ms"`
	KVEventsRetireErrors    int64 `json:"kv_events_retirement_failures"`
	KVEventsMoveChunkKeys   int64 `json:"kv_events_survivor_move_chunk_keys"`
	KVEventsMoveTimeouts    int64 `json:"kv_events_survivor_move_chunk_timeouts"`
}

func (c *AdminCollector) collectRevisionStats(_ context.Context) {
	snap := RevisionSnapshot{
		Timestamp:            time.Now(),
		Revision:             c.server.store.Revision(),
		CompactedRevision:    c.server.store.CompactedRevision(),
		MaxCommittedRevision: c.server.store.MaxCommittedRevision(),
	}
	if concreteStore, ok := c.server.store.(*Store); ok && concreteStore.revisionObserver != nil {
		snap.VisibleRevision = concreteStore.revisionObserver.VisibleRevision()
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
	snap.ActiveKeysAvailable = c.storageActiveAvailable
	snap.TotalRevisions = c.storageTotalRevisions
	snap.TotalRevisionsAvailable = c.storageRevisionsAvailable
	snap.TotalRevisionsEstimated = c.storageRevisionsAvailable
	snap.DataSize = c.storageDataSize
	snap.CompactionPendingRowsAvailable = false
	snap.CompactionPendingRowsExact = true
	c.storageMu.RUnlock()

	// Populate compaction fields from concrete Store.
	if concreteStore, ok := c.server.store.(*Store); ok {
		if pg, ok := concreteStore.backend.(*postgres.Backend); ok {
			snap.rangePartitioned = pg.KVEventsRangePartitioned()
		}
		lastCleaned := concreteStore.lastCleanedRevision.Load()
		snap.LastCleanedRevision = lastCleaned
		snap.CompactionPending = max(snap.CompactedRevision-lastCleaned, 0)
		snap.CompactionPhase = concreteStore.compactionPhase.Load()
		snap.CompactionDeleted = concreteStore.compactionDeletedTotal.Load()
		snap.CompactionLastBatchMs = concreteStore.compactionLastBatchMs.Load()
		snap.CompactionSelectionBatch = concreteStore.compactionSelectionBatch.Load()
		snap.CompactionSelectionTimeouts = concreteStore.compactionSelectionTimeouts.Load()
		snap.CompactionMapFallbacks = concreteStore.compactionMapFallbacks.Load()
		snap.KVEventsLivePartitions = concreteStore.partitions.live.Load()
		snap.KVEventsHorizonHeadroom = concreteStore.partitions.headroom.Load()
		snap.KVEventsFilledParts = concreteStore.partitions.filled.Load()
		snap.KVEventsBacklogParts = concreteStore.partitions.backlog.Load()
		snap.KVEventsHorizonStalls = concreteStore.partitions.stalls.Load()
		snap.KVEventsPartitionsMade = concreteStore.partitions.created.Load()
		snap.KVEventsPartitionErrors = concreteStore.partitions.failures.Load()
		snap.KVEventsPartitionStreak = concreteStore.partitions.consecutiveFailures.Load()
		retirement := &concreteStore.partitions.retirement
		snap.KVEventsMoved = retirement.moved.Load()
		snap.KVEventsRowsMoved = retirement.rows.Load()
		snap.KVEventsSurvivorPermill = retirement.survivorPermille.Load()
		snap.KVEventsMoveMs = retirement.moveMillis.Load()
		snap.KVEventsRetired = retirement.retired.Load()
		snap.KVEventsRetireMs = retirement.retireMillis.Load()
		snap.KVEventsDetachWaitMs = retirement.detachMillis.Load()
		snap.KVEventsRetireErrors = retirement.failures.Load()
		snap.KVEventsMoveChunkKeys = retirement.chunkKeys.Load()
		snap.KVEventsMoveTimeouts = retirement.chunkTimeouts.Load()
		if bound, present := concreteStore.activeCompactionBound(); present {
			snap.watcherCapPresent = true
			snap.WatcherCapRevision = bound
		}
	}

	data, err := json.Marshal(snap)
	if err != nil {
		return
	}

	c.metrics.publish(categoryRevision, snap.Timestamp, snap)
	if err := c.store.WriteSnapshot(categoryRevision, data); err != nil {
		logger.Debug("admin collector: failed to write revision stats", "error", err)
	}
}

// ---------- Key space analysis ----------

// KeySpaceSnapshot is the JSON-serializable key space breakdown.
type KeySpaceSnapshot struct {
	estimatedEvents int64
	eventsAvailable bool
	Timestamp       time.Time          `json:"ts"`
	TotalKeys       int64              `json:"total_keys"`
	ResourceTypes   []ResourceTypeInfo `json:"resource_types"`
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

	activeKeys := totalKeys

	// Query database size — used in the Revision card Storage section.
	dataSize, err := pgBackend.DatabaseSize(ctx)
	if err != nil {
		logger.Debug("admin collector: failed to query database size", "error", err)
	}

	countCtx, countCancel := context.WithTimeout(ctx, 5*time.Second)
	totalRevisions, countErr := pgBackend.EstimateLogicalTableRows(countCtx, "kv_events")
	countCancel()
	if countErr != nil {
		logger.Debug("admin collector: failed to estimate event rows", "error", countErr)
	}

	// Persist storage fields so collectRevisionStats can embed them.
	c.storageMu.Lock()
	c.storageActiveKeys = activeKeys
	c.storageActiveAvailable = true
	if err == nil {
		c.storageDataSize = dataSize
	}
	if countErr == nil {
		c.storageTotalRevisions = totalRevisions
		c.storageRevisionsAvailable = true
	} else {
		c.storageRevisionsAvailable = false
	}
	c.storageMu.Unlock()

	snap := KeySpaceSnapshot{
		Timestamp:       time.Now(),
		TotalKeys:       totalKeys,
		estimatedEvents: totalRevisions,
		eventsAvailable: countErr == nil,
		ResourceTypes:   types,
	}

	data, err := json.Marshal(snap)
	if err != nil {
		return
	}

	c.metrics.publish(categoryKeySpace, snap.Timestamp, snap)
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

	c.metrics.publish(categoryGRPCConn, snap.Timestamp, snap)
	if err := c.store.WriteSnapshot(categoryGRPCConn, data); err != nil {
		logger.Debug("admin collector: failed to write gRPC conn stats", "error", err)
	}
}
