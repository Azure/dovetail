// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Azure/dovetail/pkg/logger"
)

// Query tag prefixed to every PG health query so operators can identify and
// exclude these queries in pg_stat_statements output.
const pgHealthQueryTag = "/* dovetail:pg_health */ "

// Per-query timeouts. Fast queries hit small in-memory views; slow queries can
// scan moderately sized statistics catalogs.
const (
	pgHealthFastQueryTimeout = 2 * time.Second
	pgHealthSlowQueryTimeout = 5 * time.Second
)

// Default top-N slow queries returned.
const pgHealthTopSlowQueries = 10

// Default number of physical leaves inspected by CollectTableBloat.
const pgHealthDefaultBloatLeafBudget = 3

// Truncation length for normalized query text returned to the admin UI.
const pgHealthQueryTextMaxLen = 200

type pgHealthQueryRower interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

// PGFlavor identifies the variety of Postgres-compatible database in use.
// Most rule-based recommendations apply only to vanilla Postgres because
// thresholds and view semantics differ on distributed forks.
type PGFlavor string

const (
	PGFlavorVanilla   PGFlavor = "vanilla"
	PGFlavorCitus     PGFlavor = "citus"
	PGFlavorCockroach PGFlavor = "cockroach"
	PGFlavorYugabyte  PGFlavor = "yugabyte"
	PGFlavorUnknown   PGFlavor = "unknown"
)

type pgStatWALSchema uint8

const (
	pgStatWALSchemaUnknown pgStatWALSchema = iota
	pgStatWALSchemaLegacy
	pgStatWALSchemaModern
)

func (schema pgStatWALSchema) String() string {
	switch schema {
	case pgStatWALSchemaLegacy:
		return "legacy"
	case pgStatWALSchemaModern:
		return "modern"
	default:
		return "unknown"
	}
}

// classifyPGFlavor classifies a Postgres-compatible backend from its version
// string and the optional Citus extension probe. Keep this pure so schema
// bootstrap and health collection use exactly the same flavor policy.
func classifyPGFlavor(serverVersion string, hasCitus bool) PGFlavor {
	v := strings.ToLower(serverVersion)
	switch {
	case strings.Contains(v, "cockroach"):
		return PGFlavorCockroach
	case strings.Contains(v, "yugabyte") || strings.Contains(v, "yb-"):
		return PGFlavorYugabyte
	case strings.Contains(v, "citus") || hasCitus:
		return PGFlavorCitus
	case strings.HasPrefix(v, "postgresql "):
		return PGFlavorVanilla
	default:
		return PGFlavorUnknown
	}
}

// detectPGFlavor performs the lightweight subset of feature detection needed
// before schema creation. In particular, CockroachDB must be identified before
// issuing PostgreSQL-specific partition DDL.
func detectPGFlavor(ctx context.Context, pool *pgxpool.Pool) (PGFlavor, string) {
	ctx, cancel := context.WithTimeout(ctx, pgHealthFastQueryTimeout)
	defer cancel()

	var serverVersion string
	if err := pool.QueryRow(ctx, pgHealthQueryTag+"SELECT version()").Scan(&serverVersion); err != nil {
		return PGFlavorUnknown, ""
	}

	flavor := classifyPGFlavor(serverVersion, false)
	if flavor != PGFlavorVanilla {
		return flavor, serverVersion
	}

	// Citus version() does not always identify itself, so probe the extension.
	var hasCitus bool
	_ = pool.QueryRow(ctx, pgHealthQueryTag+
		"SELECT EXISTS(SELECT 1 FROM pg_extension WHERE extname = 'citus')").Scan(&hasCitus)
	return classifyPGFlavor(serverVersion, hasCitus), serverVersion
}

// PGFeatures captures one-shot probes of server version, extensions, and
// flavor. The values are cached for the lifetime of the Backend.
type PGFeatures struct {
	ServerVersionNum     int      `json:"server_version_num"`
	ServerVersionString  string   `json:"server_version_string"`
	Flavor               PGFlavor `json:"flavor"`
	HasPgStatStatements  bool     `json:"has_pg_stat_statements"`
	HasPgStatIO          bool     `json:"has_pg_stat_io"`           // PG16+
	HasPgStatCheckpoint  bool     `json:"has_pg_stat_checkpointer"` // PG17+
	HasPgstattuple       bool     `json:"has_pgstattuple"`          // Both bloat functions are executable.
	HasPgstatindex       bool     `json:"has_pgstatindex"`
	HasPgstattupleApprox bool     `json:"has_pgstattuple_approx"`
	HasSystemStats       bool     `json:"has_system_stats"`
	HasPgRepack          bool     `json:"has_pg_repack"`
	HasReadAllStats      bool     `json:"has_read_all_stats"`
	statWALSchema        pgStatWALSchema
}

// IsVanilla reports whether the engine is plain Postgres (not Citus/CRDB/YB).
func (f PGFeatures) IsVanilla() bool {
	return f.Flavor == PGFlavorVanilla
}

// PGOverview is the lightweight 5s snapshot of cluster-wide activity.
type PGOverview struct {
	DatabaseSizeBytes int64   `json:"database_size_bytes"`
	TotalConnections  int64   `json:"total_connections"`
	ActiveConnections int64   `json:"active_connections"`
	IdleConnections   int64   `json:"idle_connections"`
	IdleInTxn         int64   `json:"idle_in_txn"`
	Waiting           int64   `json:"waiting"`
	MaxConnections    int64   `json:"max_connections"`
	CacheHitRatio     float64 `json:"cache_hit_ratio"` // 0..1
	BlksHit           int64   `json:"blks_hit"`
	BlksRead          int64   `json:"blks_read"`
	XactCommit        int64   `json:"xact_commit"`
	XactRollback      int64   `json:"xact_rollback"`
	Deadlocks         int64   `json:"deadlocks"`
	TempFiles         int64   `json:"temp_files"`
	TempBytes         int64   `json:"temp_bytes"`
	NumBackends       int64   `json:"num_backends"`
}

// PGLocks is the 5s snapshot of lock waits.
type PGLocks struct {
	WaitingBackends    int64         `json:"waiting_backends"`
	LongestWait        time.Duration `json:"longest_wait_ns"`
	Deadlocks          int64         `json:"deadlocks"`
	BlockedQuerySample string        `json:"blocked_query_sample,omitempty"`
}

// PGTableSize is one row in the per-table size table.
type PGTableSize struct {
	TableName    string `json:"table_name"`
	TotalBytes   int64  `json:"total_bytes"`
	HeapBytes    int64  `json:"heap_bytes"`
	IndexesBytes int64  `json:"index_bytes"`
	ToastBytes   int64  `json:"toast_bytes"`
	RowEstimate  int64  `json:"row_estimate"`
	Available    bool   `json:"available"`
	Estimated    bool   `json:"estimated"`
	LeafCount    int    `json:"leaf_count"`
}

// PGIndexSize is one row in the per-index size table.
type PGIndexSize struct {
	IndexName string `json:"index_name"`
	TableName string `json:"table_name"`
	SizeBytes int64  `json:"size_bytes"`
}

// PGSizes is the 30s snapshot of per-relation sizes.
type PGSizes struct {
	DatabaseSizeBytes int64         `json:"database_size_bytes"`
	Tables            []PGTableSize `json:"tables"`
	Indexes           []PGIndexSize `json:"indexes"`
}

// PGVacuumRow is one row in the per-table vacuum/analyze table.
type PGVacuumRow struct {
	TableName       string    `json:"table_name"`
	LiveTuples      int64     `json:"live_tuples"`
	DeadTuples      int64     `json:"dead_tuples"`
	DeadTupleRatio  float64   `json:"dead_tuple_ratio"`
	LastVacuum      time.Time `json:"last_vacuum,omitempty"`
	LastAutoVacuum  time.Time `json:"last_autovacuum,omitempty"`
	LastAnalyze     time.Time `json:"last_analyze,omitempty"`
	LastAutoAnalyze time.Time `json:"last_autoanalyze,omitempty"`
	XidAge          int64     `json:"xid_age"`
	Available       bool      `json:"available"`
	Estimated       bool      `json:"estimated"`
	LeafCount       int       `json:"leaf_count"`
}

// PGVacuum is the 30s snapshot of vacuum/analyze state.
type PGVacuum struct {
	Tables          []PGVacuumRow `json:"tables"`
	DatabaseXidAge  int64         `json:"database_xid_age"`
	WraparoundLimit int64         `json:"wraparound_limit"` // 2^31 by default
}

// PGIndexHealth is one row in the index health table.
type PGIndexHealth struct {
	IndexName     string  `json:"index_name"`
	TableName     string  `json:"table_name"`
	SizeBytes     int64   `json:"size_bytes"`
	IndexScans    int64   `json:"index_scans"`
	BloatEstimate float64 `json:"bloat_estimate"` // 0..1
	IsValid       bool    `json:"is_valid"`
}

// PGIndexes is the 30s snapshot of index health.
type PGIndexes struct {
	Indexes []PGIndexHealth `json:"indexes"`
}

// PGTableBloat represents measured or estimated bloat for a logical table.
type PGTableBloat struct {
	TableName        string  `json:"table_name"`
	TotalBytes       int64   `json:"total_bytes"`
	ReclaimableBytes int64   `json:"reclaimable_bytes"`
	BloatRatio       float64 `json:"bloat_ratio"` // 0..1
	Available        bool    `json:"available"`
	Estimated        bool    `json:"estimated"`
	Method           string  `json:"method"`
	LeafCount        int     `json:"leaf_count"`
	SampledLeafCount int     `json:"sampled_leaf_count"`
}

// PGSlowQuery is one row from pg_stat_statements top-N.
type PGSlowQuery struct {
	QueryID         int64   `json:"query_id"`
	QueryText       string  `json:"query_text"`
	Calls           int64   `json:"calls"`
	TotalExecTimeMs float64 `json:"total_exec_time_ms"`
	MeanExecTimeMs  float64 `json:"mean_exec_time_ms"`
	Rows            int64   `json:"rows"`
	SharedHitPct    float64 `json:"shared_hit_pct"`
}

// PGTempSpiller is one row from pg_stat_statements ordered by temp_blks_written.
type PGTempSpiller struct {
	QueryID          int64  `json:"query_id"`
	QueryText        string `json:"query_text"`
	Calls            int64  `json:"calls"`
	TempBytesWritten int64  `json:"temp_bytes_written"`
	TempBytesPerCall int64  `json:"temp_bytes_per_call"`
}

// PGSlowQueries is the 30s snapshot of slow query data.
type PGSlowQueries struct {
	Available             bool            `json:"available"`
	FeatureHint           string          `json:"feature_hint,omitempty"`
	Queries               []PGSlowQuery   `json:"queries"`
	TopCalls              []PGSlowQuery   `json:"top_calls"`
	TempSpillers          []PGTempSpiller `json:"temp_spillers"`
	WorkMemBytes          int64           `json:"work_mem_bytes"`
	SharedBuffersBytes    int64           `json:"shared_buffers_bytes"`
	SuggestedWorkMemBytes int64           `json:"suggested_work_mem_bytes"`
}

// PGBGWriterWAL is the 30s snapshot of bgwriter/checkpointer/WAL counters.
// Schema differences across PG14+ are normalized here; missing fields are
// left at zero.
type PGBGWriterWAL struct {
	// Checkpoint counters
	CheckpointsTimed      int64   `json:"checkpoints_timed"`
	CheckpointsReq        int64   `json:"checkpoints_req"`
	CheckpointWriteTimeMs float64 `json:"checkpoint_write_time_ms"`
	CheckpointSyncTimeMs  float64 `json:"checkpoint_sync_time_ms"`
	BuffersCheckpoint     int64   `json:"buffers_checkpoint"`

	// BGWriter
	BuffersClean        int64 `json:"buffers_clean"`
	MaxwrittenClean     int64 `json:"maxwritten_clean"`
	BuffersBackend      int64 `json:"buffers_backend"`
	BuffersBackendFsync int64 `json:"buffers_backend_fsync"`
	BuffersAlloc        int64 `json:"buffers_alloc"`

	// WAL (pg_stat_wal)
	WalRecords     int64   `json:"wal_records"`
	WalFpi         int64   `json:"wal_fpi"`
	WalBytes       int64   `json:"wal_bytes"`
	WalBuffersFull int64   `json:"wal_buffers_full"`
	WalWrite       int64   `json:"wal_write"`
	WalSync        int64   `json:"wal_sync"`
	WalWriteTimeMs float64 `json:"wal_write_time_ms"`
	WalSyncTimeMs  float64 `json:"wal_sync_time_ms"`
}

// PGReplica is one row in the replication snapshot.
type PGReplica struct {
	ClientAddr     string  `json:"client_addr"`
	State          string  `json:"state"`
	SyncState      string  `json:"sync_state"`
	WriteLagBytes  int64   `json:"write_lag_bytes"`
	FlushLagBytes  int64   `json:"flush_lag_bytes"`
	ReplayLagBytes int64   `json:"replay_lag_bytes"`
	WriteLagSec    float64 `json:"write_lag_seconds"`
	FlushLagSec    float64 `json:"flush_lag_seconds"`
	ReplayLagSec   float64 `json:"replay_lag_seconds"`
}

// PGReplication is the 30s snapshot of replication state. Empty Replicas slice
// means no standbys are connected.
type PGReplication struct {
	Replicas []PGReplica `json:"replicas"`
}

// PGIOByBackend is a per-backend-type slice of pg_stat_io. Only emitted when
// HasPgStatIO is true.
type PGIOByBackend struct {
	BackendType string `json:"backend_type"`
	Reads       int64  `json:"reads"`
	Writes      int64  `json:"writes"`
	Extends     int64  `json:"extends"`
	Hits        int64  `json:"hits"`
	ReadBytes   int64  `json:"read_bytes"`
	WriteBytes  int64  `json:"write_bytes"`
}

// PGIO is the database-side I/O snapshot. Cumulative counters; the collector
// converts them into per-second rates.
type PGIO struct {
	SampledAt      time.Time       `json:"sampled_at"`
	DatabaseHit    int64           `json:"database_hit"`
	DatabaseRead   int64           `json:"database_read"`
	TempBytes      int64           `json:"temp_bytes"`
	Deadlocks      int64           `json:"deadlocks"`
	XactCommit     int64           `json:"xact_commit"`
	XactRollback   int64           `json:"xact_rollback"`
	WALBytes       int64           `json:"wal_bytes"`
	WALBuffersFull int64           `json:"wal_buffers_full"`
	WALWriteTimeMs float64         `json:"wal_write_time_ms"`
	WALSyncTimeMs  float64         `json:"wal_sync_time_ms"`
	ByBackend      []PGIOByBackend `json:"by_backend,omitempty"`
}

// PGHostCPU is the host-side CPU breakdown as percentages summing to ~100.
type PGHostCPU struct {
	UsrPct    float64 `json:"usr_pct"`
	SysPct    float64 `json:"sys_pct"`
	IdlePct   float64 `json:"idle_pct"`
	IOWaitPct float64 `json:"iowait_pct"`
}

// PGHostMemory is the host-side memory breakdown.
type PGHostMemory struct {
	TotalBytes     int64 `json:"total_bytes"`
	UsedBytes      int64 `json:"used_bytes"`
	FreeBytes      int64 `json:"free_bytes"`
	BuffersBytes   int64 `json:"buffers_bytes"`
	CachedBytes    int64 `json:"cached_bytes"`
	SwapTotalBytes int64 `json:"swap_total_bytes"`
	SwapUsedBytes  int64 `json:"swap_used_bytes"`
}

// PGHostDisk holds aggregate disk activity for non-removable block devices.
// Cumulative byte/op counters are preserved so the collector can compute rates.
type PGHostDisk struct {
	ReadBytesPerSec  float64 `json:"read_bytes_per_sec"`
	WriteBytesPerSec float64 `json:"write_bytes_per_sec"`
	ReadIOPS         float64 `json:"read_iops"`
	WriteIOPS        float64 `json:"write_iops"`
	ReadSectors      int64   `json:"read_sectors"`
	WriteSectors     int64   `json:"write_sectors"`
	ReadOps          int64   `json:"read_ops"`
	WriteOps         int64   `json:"write_ops"`
}

// PGHostNetwork holds aggregate non-loopback NIC counters.
type PGHostNetwork struct {
	RXBytesPerSec float64 `json:"rx_bytes_per_sec"`
	TXBytesPerSec float64 `json:"tx_bytes_per_sec"`
	RXBytes       int64   `json:"rx_bytes"`
	TXBytes       int64   `json:"tx_bytes"`
	RXPackets     int64   `json:"rx_packets"`
	TXPackets     int64   `json:"tx_packets"`
}

// PGHost is the host-side snapshot driven by the system_stats extension. When
// the extension is unavailable Available is false and Hint contains operator
// guidance; all other fields are zero.
type PGHost struct {
	SampledAt time.Time     `json:"sampled_at"`
	Available bool          `json:"available"`
	Hint      string        `json:"hint,omitempty"`
	CPU       PGHostCPU     `json:"cpu"`
	Memory    PGHostMemory  `json:"memory"`
	Disk      PGHostDisk    `json:"disk"`
	Network   PGHostNetwork `json:"network"`
	LoadAvg1  float64       `json:"load_avg_1"`
	LoadAvg5  float64       `json:"load_avg_5"`
	LoadAvg15 float64       `json:"load_avg_15"`
}

// PGHealthSnapshot is the composite returned by the high-level PGHealth method.
// Callers may also use the per-section helpers when they only need part of the
// data (the collector does this to apply different timeouts).
type PGHealthSnapshot struct {
	Features    PGFeatures    `json:"features"`
	Overview    PGOverview    `json:"overview"`
	Locks       PGLocks       `json:"locks"`
	Sizes       PGSizes       `json:"sizes"`
	Vacuum      PGVacuum      `json:"vacuum"`
	Indexes     PGIndexes     `json:"indexes"`
	SlowQueries PGSlowQueries `json:"slow_queries"`
	BGWriterWAL PGBGWriterWAL `json:"bgwriter_wal"`
	Replication PGReplication `json:"replication"`
	IO          PGIO          `json:"io"`
	Host        PGHost        `json:"host"`
}

// pgHealthFeatureCache holds the one-shot feature detection result.
type pgHealthFeatureCache struct {
	once                      sync.Once
	features                  PGFeatures
	pgstattupleSchema         string
	pgstatindexDisabled       atomic.Bool
	pgstattupleApproxDisabled atomic.Bool
}

type pgstattupleCapabilities struct {
	schema               string
	hasPgstatindex       bool
	hasPgstattupleApprox bool
}

// Package-level cache keyed by pool pointer is unnecessary; the Backend struct
// already provides a stable lifetime. We attach the cache via a struct field
// in backend.go would be ideal, but to avoid touching unrelated state we use a
// module-private map keyed by pool pointer.
//
// (Note: in practice every process has exactly one Backend, so contention here
// is trivial. The mutex still serializes the one-time probe.)
var (
	pgFeatureCacheMu sync.Mutex
	pgFeatureCaches  = make(map[*pgxpool.Pool]*pgHealthFeatureCache)
)

// Features returns cached, one-shot feature detection results. Safe for
// concurrent use.
func (b *Backend) Features(ctx context.Context) PGFeatures {
	return b.loadFeatureCache(ctx).effectiveFeatures()
}

func (b *Backend) loadFeatureCache(ctx context.Context) *pgHealthFeatureCache {
	cache := getFeatureCache(b.readPool)
	cache.once.Do(func() {
		var capabilities pgstattupleCapabilities
		cache.features, capabilities = detectFeatures(ctx, b.readPool)
		cache.pgstattupleSchema = capabilities.schema
		logger.InfoContext(ctx, "PG health: detected features",
			"flavor", cache.features.Flavor,
			"version", cache.features.ServerVersionString,
			"pg_stat_wal_schema", cache.features.statWALSchema.String(),
			"pg_stat_statements", cache.features.HasPgStatStatements,
			"pg_stat_io", cache.features.HasPgStatIO,
			"pg_stat_checkpointer", cache.features.HasPgStatCheckpoint,
			"pgstattuple", cache.features.HasPgstattuple,
			"pgstatindex", cache.features.HasPgstatindex,
			"pgstattuple_approx", cache.features.HasPgstattupleApprox,
			"pg_repack", cache.features.HasPgRepack,
			"system_stats", cache.features.HasSystemStats,
			"read_all_stats", cache.features.HasReadAllStats,
		)
	})
	return cache
}

func (c *pgHealthFeatureCache) effectiveFeatures() PGFeatures {
	features := c.features
	if c.pgstatindexDisabled.Load() {
		features.HasPgstatindex = false
	}
	if c.pgstattupleApproxDisabled.Load() {
		features.HasPgstattupleApprox = false
	}
	features.HasPgstattuple = features.HasPgstatindex && features.HasPgstattupleApprox
	return features
}

func getFeatureCache(pool *pgxpool.Pool) *pgHealthFeatureCache {
	pgFeatureCacheMu.Lock()
	defer pgFeatureCacheMu.Unlock()
	if c, ok := pgFeatureCaches[pool]; ok {
		return c
	}
	c := &pgHealthFeatureCache{}
	pgFeatureCaches[pool] = c
	return c
}

// ResetFeatureCache clears the cached feature detection for the given pool.
// Test-only helper.
func ResetFeatureCache(pool *pgxpool.Pool) {
	pgFeatureCacheMu.Lock()
	defer pgFeatureCacheMu.Unlock()
	delete(pgFeatureCaches, pool)
}

const pgStatWALSchemaProbeQuery = `
	SELECT COUNT(*)
	FROM pg_catalog.pg_attribute
	WHERE attrelid = pg_catalog.to_regclass('pg_catalog.pg_stat_wal')
	  AND attnum > 0
	  AND NOT attisdropped
	  AND attname IN ('wal_write', 'wal_sync', 'wal_write_time', 'wal_sync_time')`

func detectPGStatWALSchema(ctx context.Context, queryer pgHealthQueryRower, serverVersionNum int) pgStatWALSchema {
	var legacyColumnCount int64
	if err := queryer.QueryRow(ctx, pgHealthQueryTag+pgStatWALSchemaProbeQuery).Scan(&legacyColumnCount); err == nil {
		switch legacyColumnCount {
		case 4:
			return pgStatWALSchemaLegacy
		case 0:
			return pgStatWALSchemaModern
		default:
			return pgStatWALSchemaUnknown
		}
	}

	switch {
	case serverVersionNum >= 140000 && serverVersionNum < 180000:
		return pgStatWALSchemaLegacy
	case serverVersionNum >= 180000:
		return pgStatWALSchemaModern
	default:
		return pgStatWALSchemaUnknown
	}
}

func detectFeatures(ctx context.Context, pool *pgxpool.Pool) (PGFeatures, pgstattupleCapabilities) {
	featureCtx, cancel := context.WithTimeout(ctx, pgHealthFastQueryTimeout)
	defer cancel()

	var f PGFeatures
	f.Flavor = PGFlavorUnknown

	// server_version_num and version() — also use the version() string to sniff
	// non-vanilla flavors.
	var versionStr string
	if err := pool.QueryRow(featureCtx, pgHealthQueryTag+"SHOW server_version_num").Scan(&versionStr); err == nil {
		fmt.Sscanf(versionStr, "%d", &f.ServerVersionNum)
	}
	f.Flavor, f.ServerVersionString = detectPGFlavor(featureCtx, pool)
	f.statWALSchema = detectPGStatWALSchema(featureCtx, pool, f.ServerVersionNum)

	// Extension presence — fail silently on each probe.
	// First, attempt to auto-install extensions that are available (present in
	// shared_preload_libraries or as loadable modules) but not yet created.
	// This is best-effort: if the role lacks CREATE privileges or the extension
	// is not in shared_preload_libraries, the CREATE will fail silently.
	for _, ext := range []string{"pg_stat_statements", "pgstattuple", "system_stats", "pg_repack"} {
		var available bool
		_ = pool.QueryRow(featureCtx, pgHealthQueryTag+
			"SELECT EXISTS(SELECT 1 FROM pg_available_extensions WHERE name = $1) "+
			"AND NOT EXISTS(SELECT 1 FROM pg_extension WHERE extname = $1)", ext).Scan(&available)
		if available {
			_, _ = pool.Exec(featureCtx, pgHealthQueryTag+"CREATE EXTENSION IF NOT EXISTS "+ext)
		}
	}

	_ = pool.QueryRow(featureCtx, pgHealthQueryTag+
		"SELECT EXISTS(SELECT 1 FROM pg_extension WHERE extname = 'pg_stat_statements')").Scan(&f.HasPgStatStatements)
	_ = pool.QueryRow(featureCtx, pgHealthQueryTag+
		"SELECT EXISTS(SELECT 1 FROM pg_extension WHERE extname = 'system_stats')").Scan(&f.HasSystemStats)
	_ = pool.QueryRow(featureCtx, pgHealthQueryTag+
		"SELECT EXISTS(SELECT 1 FROM pg_extension WHERE extname = 'pg_repack')").Scan(&f.HasPgRepack)

	// pg_stat_io is PG16+ — check by class catalog rather than version so we
	// also handle backports.
	_ = pool.QueryRow(featureCtx, pgHealthQueryTag+
		"SELECT EXISTS(SELECT 1 FROM pg_class WHERE relname = 'pg_stat_io')").Scan(&f.HasPgStatIO)
	_ = pool.QueryRow(featureCtx, pgHealthQueryTag+
		"SELECT EXISTS(SELECT 1 FROM pg_class WHERE relname = 'pg_stat_checkpointer')").Scan(&f.HasPgStatCheckpoint)

	// pg_read_all_stats role-membership check — a missing membership only
	// affects pg_stat_activity visibility, not correctness.
	_ = pool.QueryRow(featureCtx, pgHealthQueryTag+
		"SELECT pg_has_role(current_user, 'pg_read_all_stats', 'MEMBER')").Scan(&f.HasReadAllStats)

	capabilities := detectPgstattupleCapabilitiesWithRetry(ctx, pool)
	f.HasPgstatindex = capabilities.hasPgstatindex
	f.HasPgstattupleApprox = capabilities.hasPgstattupleApprox
	f.HasPgstattuple = f.HasPgstatindex && f.HasPgstattupleApprox

	return f, capabilities
}

func detectPgstattupleCapabilitiesWithRetry(ctx context.Context, queryer pgHealthQueryRower) pgstattupleCapabilities {
	for range 2 {
		probeCtx, cancel := context.WithTimeout(ctx, pgHealthFastQueryTimeout)
		capabilities, err := detectPgstattupleCapabilities(probeCtx, queryer)
		cancel()
		if err == nil {
			return capabilities
		}
		if ctx.Err() != nil {
			break
		}
	}
	return pgstattupleCapabilities{}
}

func detectPgstattupleCapabilities(ctx context.Context, queryer pgHealthQueryRower) (pgstattupleCapabilities, error) {
	var capabilities pgstattupleCapabilities
	err := queryer.QueryRow(ctx, pgHealthQueryTag+`
		SELECT n.nspname,
		       COALESCE(bool_or(
		           has_schema_privilege(n.oid, 'USAGE')
		           AND has_function_privilege(p.oid, 'EXECUTE')
		       ) FILTER (
		           WHERE p.proname = 'pgstatindex' AND p.prokind = 'f'
		             AND p.pronargs = 1 AND p.proargtypes[0] = 'regclass'::regtype
		       ), false),
		       COALESCE(bool_or(
		           has_schema_privilege(n.oid, 'USAGE')
		           AND has_function_privilege(p.oid, 'EXECUTE')
		       ) FILTER (
		           WHERE p.proname = 'pgstattuple_approx' AND p.prokind = 'f'
		             AND p.pronargs = 1 AND p.proargtypes[0] = 'regclass'::regtype
		       ), false)
		FROM pg_extension e
		JOIN pg_namespace n ON n.oid = e.extnamespace
		LEFT JOIN pg_depend d
		  ON d.refclassid = 'pg_extension'::regclass
		 AND d.refobjid = e.oid
		 AND d.classid = 'pg_proc'::regclass
		 AND d.deptype = 'e'
		LEFT JOIN pg_proc p
		  ON p.oid = d.objid
		 AND p.pronamespace = e.extnamespace
		WHERE e.extname = 'pgstattuple'
		GROUP BY n.nspname`).Scan(
		&capabilities.schema,
		&capabilities.hasPgstatindex,
		&capabilities.hasPgstattupleApprox,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return pgstattupleCapabilities{}, nil
	}
	return capabilities, err
}

func isPgstattupleCapabilityError(err error) bool {
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) {
		return false
	}
	return pgErr.Code == "42501" || pgErr.Code == "42883"
}

func (c *pgHealthFeatureCache) disablePgstatindex(ctx context.Context, err error) {
	if c.pgstatindexDisabled.CompareAndSwap(false, true) {
		logger.WarnContext(ctx, "pg_health: pgstatindex unavailable; using heuristic index bloat", "error", err)
	}
}

func (c *pgHealthFeatureCache) disablePgstattupleApprox(ctx context.Context, err error) {
	if c.pgstattupleApproxDisabled.CompareAndSwap(false, true) {
		logger.WarnContext(ctx, "pg_health: pgstattuple_approx unavailable; using heuristic table bloat", "error", err)
	}
}

// PGHealth gathers a full snapshot. Callers that only need a section may use
// the per-section helpers directly.
func (b *Backend) PGHealth(ctx context.Context) PGHealthSnapshot {
	feats := b.Features(ctx)
	snap := PGHealthSnapshot{Features: feats}
	snap.Overview = b.collectOverview(ctx)
	snap.Locks = b.collectLocks(ctx)
	snap.Sizes = b.collectSizes(ctx)
	snap.Vacuum = b.collectVacuum(ctx)
	snap.Indexes = b.collectIndexes(ctx, feats)
	snap.SlowQueries = b.collectSlowQueries(ctx, feats)
	snap.BGWriterWAL = b.collectBGWriterWAL(ctx, feats)
	snap.Replication = b.collectReplication(ctx)
	snap.IO = b.collectIO(ctx, feats)
	snap.Host = b.collectHost(ctx, feats)
	snap.Features = b.Features(ctx)
	return snap
}

// CollectOverview is exported for the AdminCollector fast-tick path.
func (b *Backend) CollectOverview(ctx context.Context) PGOverview {
	return b.collectOverview(ctx)
}

// CollectLocks is exported for the AdminCollector fast-tick path.
func (b *Backend) CollectLocks(ctx context.Context) PGLocks {
	return b.collectLocks(ctx)
}

// CollectSizes is exported for the AdminCollector slow-tick path.
func (b *Backend) CollectSizes(ctx context.Context) PGSizes {
	return b.collectSizes(ctx)
}

// CollectVacuum is exported for the AdminCollector slow-tick path.
func (b *Backend) CollectVacuum(ctx context.Context) PGVacuum {
	return b.collectVacuum(ctx)
}

// CollectIndexes is exported for the AdminCollector slow-tick path.
func (b *Backend) CollectIndexes(ctx context.Context, feats PGFeatures) PGIndexes {
	return b.collectIndexes(ctx, feats)
}

// CollectSlowQueries is exported for the AdminCollector slow-tick path.
func (b *Backend) CollectSlowQueries(ctx context.Context, feats PGFeatures) PGSlowQueries {
	return b.collectSlowQueries(ctx, feats)
}

// CollectBGWriterWAL is exported for the AdminCollector slow-tick path.
func (b *Backend) CollectBGWriterWAL(ctx context.Context, feats PGFeatures) PGBGWriterWAL {
	return b.collectBGWriterWAL(ctx, feats)
}

// CollectReplication is exported for the AdminCollector slow-tick path.
func (b *Backend) CollectReplication(ctx context.Context) PGReplication {
	return b.collectReplication(ctx)
}

// CollectIO is exported for the AdminCollector slow-tick path.
func (b *Backend) CollectIO(ctx context.Context, feats PGFeatures) PGIO {
	return b.collectIO(ctx, feats)
}

// CollectHost is exported for the AdminCollector fast-tick path.
func (b *Backend) CollectHost(ctx context.Context, feats PGFeatures) PGHost {
	return b.collectHost(ctx, feats)
}

// ---- collectors ----

func (b *Backend) collectOverview(ctx context.Context) PGOverview {
	ctx, cancel := context.WithTimeout(ctx, pgHealthFastQueryTimeout)
	defer cancel()

	var o PGOverview

	// pg_stat_database row for current DB (also gives blks_hit/read, deadlocks,
	// temp_files, temp_bytes, xact_commit/rollback, numbackends).
	err := b.readPool.QueryRow(ctx, pgHealthQueryTag+`
		SELECT
			COALESCE(numbackends, 0),
			COALESCE(xact_commit, 0),
			COALESCE(xact_rollback, 0),
			COALESCE(blks_read, 0),
			COALESCE(blks_hit, 0),
			COALESCE(deadlocks, 0),
			COALESCE(temp_files, 0),
			COALESCE(temp_bytes, 0)
		FROM pg_stat_database
		WHERE datname = current_database()`).Scan(
		&o.NumBackends, &o.XactCommit, &o.XactRollback,
		&o.BlksRead, &o.BlksHit, &o.Deadlocks, &o.TempFiles, &o.TempBytes,
	)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		logger.DebugContext(ctx, "pg_health: pg_stat_database query failed", "error", err)
	}
	if total := o.BlksHit + o.BlksRead; total > 0 {
		o.CacheHitRatio = float64(o.BlksHit) / float64(total)
	}

	// pg_database_size
	_ = b.readPool.QueryRow(ctx, pgHealthQueryTag+
		"SELECT pg_database_size(current_database())").Scan(&o.DatabaseSizeBytes)

	// max_connections
	var maxConnStr string
	if err := b.readPool.QueryRow(ctx, pgHealthQueryTag+"SHOW max_connections").Scan(&maxConnStr); err == nil {
		fmt.Sscanf(maxConnStr, "%d", &o.MaxConnections)
	}

	// Activity breakdown
	rows, err := b.readPool.Query(ctx, pgHealthQueryTag+`
		SELECT COALESCE(state, 'unknown'), COUNT(*)
		FROM pg_stat_activity
		WHERE datname = current_database()
		GROUP BY state`)
	if err != nil {
		logger.DebugContext(ctx, "pg_health: pg_stat_activity query failed", "error", err)
		return o
	}
	defer rows.Close()
	for rows.Next() {
		var state string
		var count int64
		if err := rows.Scan(&state, &count); err != nil {
			continue
		}
		o.TotalConnections += count
		switch state {
		case "active":
			o.ActiveConnections += count
		case "idle":
			o.IdleConnections += count
		case "idle in transaction", "idle in transaction (aborted)":
			o.IdleInTxn += count
		}
	}

	// Waiting backends (wait_event_type IS NOT NULL means blocked on something).
	_ = b.readPool.QueryRow(ctx, pgHealthQueryTag+`
		SELECT COUNT(*) FROM pg_stat_activity
		WHERE datname = current_database()
		  AND wait_event_type IS NOT NULL
		  AND state = 'active'`).Scan(&o.Waiting)

	return o
}

func (b *Backend) collectLocks(ctx context.Context) PGLocks {
	ctx, cancel := context.WithTimeout(ctx, pgHealthFastQueryTimeout)
	defer cancel()

	var l PGLocks
	_ = b.readPool.QueryRow(ctx, pgHealthQueryTag+`
		SELECT COUNT(*) FROM pg_locks WHERE NOT granted`).Scan(&l.WaitingBackends)

	// Longest active query age — heuristic for "stuck" sessions.
	var longestSec float64
	_ = b.readPool.QueryRow(ctx, pgHealthQueryTag+`
		SELECT COALESCE(EXTRACT(EPOCH FROM (now() - MIN(query_start))), 0)
		FROM pg_stat_activity
		WHERE state = 'active'
		  AND datname = current_database()`).Scan(&longestSec)
	if longestSec > 0 {
		l.LongestWait = time.Duration(longestSec * float64(time.Second))
	}

	// Deadlocks (cumulative)
	_ = b.readPool.QueryRow(ctx, pgHealthQueryTag+`
		SELECT COALESCE(deadlocks, 0) FROM pg_stat_database
		WHERE datname = current_database()`).Scan(&l.Deadlocks)

	// A representative blocked query (best effort).
	var sample string
	err := b.readPool.QueryRow(ctx, pgHealthQueryTag+`
		SELECT COALESCE(query, '')
		FROM pg_stat_activity
		WHERE wait_event_type IS NOT NULL
		  AND state = 'active'
		  AND datname = current_database()
		ORDER BY query_start ASC
		LIMIT 1`).Scan(&sample)
	if err == nil {
		l.BlockedQuerySample = truncate(sample, pgHealthQueryTextMaxLen)
	}

	return l
}

func (b *Backend) collectSizes(ctx context.Context) PGSizes {
	ctx, cancel := context.WithTimeout(ctx, pgHealthSlowQueryTimeout)
	defer cancel()

	var s PGSizes

	_ = b.readPool.QueryRow(ctx, pgHealthQueryTag+
		"SELECT pg_database_size(current_database())").Scan(&s.DatabaseSizeBytes)

	rows, err := b.readPool.Query(ctx, pgHealthQueryTag+`
		SELECT
			c.relname,
			COALESCE(SUM(pg_total_relation_size(leaf.oid)), 0)::bigint,
			COALESCE(SUM(pg_relation_size(leaf.oid)), 0)::bigint,
			COALESCE(SUM(pg_indexes_size(leaf.oid)), 0)::bigint,
			COALESCE(SUM(CASE WHEN leaf.reltoastrelid = 0 THEN 0 ELSE pg_total_relation_size(leaf.reltoastrelid) END), 0)::bigint,
			COALESCE(SUM(GREATEST(leaf.reltuples, 0)), 0)::bigint,
			COUNT(*)::int
		FROM pg_class c
		JOIN pg_namespace n ON n.oid = c.relnamespace
		JOIN LATERAL (
			SELECT relid FROM pg_partition_tree(c.oid) WHERE isleaf
			UNION
			SELECT c.oid WHERE c.relkind = 'r'
		) tree ON true
		JOIN pg_class leaf ON leaf.oid = tree.relid
		WHERE c.relkind IN ('r', 'p') AND n.nspname = 'public'
		  AND NOT EXISTS (SELECT 1 FROM pg_inherits WHERE inhrelid = c.oid)
		GROUP BY c.oid, c.relname
		ORDER BY COALESCE(SUM(pg_total_relation_size(leaf.oid)), 0) DESC`)
	if err == nil {
		defer rows.Close()
		for rows.Next() {
			var t PGTableSize
			if err := rows.Scan(&t.TableName, &t.TotalBytes, &t.HeapBytes, &t.IndexesBytes, &t.ToastBytes, &t.RowEstimate, &t.LeafCount); err != nil {
				continue
			}
			t.Available = true
			t.Estimated = true
			s.Tables = append(s.Tables, t)
		}
	}

	irows, err := b.readPool.Query(ctx, pgHealthQueryTag+`
		SELECT
			c.relname AS index_name,
			t.relname AS table_name,
			pg_relation_size(c.oid)
		FROM pg_class c
		JOIN pg_index i ON c.oid = i.indexrelid
		JOIN pg_class t ON t.oid = i.indrelid
		JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = 'public' AND c.relkind = 'i'
		ORDER BY pg_relation_size(c.oid) DESC`)
	if err == nil {
		defer irows.Close()
		for irows.Next() {
			var ix PGIndexSize
			if err := irows.Scan(&ix.IndexName, &ix.TableName, &ix.SizeBytes); err != nil {
				continue
			}
			s.Indexes = append(s.Indexes, ix)
		}
	}

	return s
}

func (b *Backend) collectVacuum(ctx context.Context) PGVacuum {
	ctx, cancel := context.WithTimeout(ctx, pgHealthSlowQueryTimeout)
	defer cancel()

	var v PGVacuum
	v.WraparoundLimit = 2_147_483_648 // 2^31

	rows, err := b.readPool.Query(ctx, pgHealthQueryTag+`
		SELECT
			root.relname,
			COALESCE(SUM(s.n_live_tup), 0)::bigint,
			COALESCE(SUM(s.n_dead_tup), 0)::bigint,
			MAX(s.last_vacuum),
			MAX(s.last_autovacuum),
			MAX(s.last_analyze),
			MAX(s.last_autoanalyze),
			COALESCE(MAX(age(leaf.relfrozenxid)), 0)::bigint,
			COUNT(*)::int
		FROM pg_class root
		JOIN pg_namespace n ON n.oid = root.relnamespace
		JOIN LATERAL (
			SELECT relid FROM pg_partition_tree(root.oid) WHERE isleaf
			UNION
			SELECT root.oid WHERE root.relkind = 'r'
		) tree ON true
		JOIN pg_class leaf ON leaf.oid = tree.relid
		LEFT JOIN pg_stat_user_tables s ON s.relid = leaf.oid
		WHERE root.relkind IN ('r', 'p') AND n.nspname = 'public'
		  AND NOT EXISTS (SELECT 1 FROM pg_inherits WHERE inhrelid = root.oid)
		GROUP BY root.oid, root.relname
		ORDER BY root.relname`)
	if err == nil {
		defer rows.Close()
		for rows.Next() {
			var r PGVacuumRow
			var lastVac, lastAutoVac, lastAna, lastAutoAna *time.Time
			if err := rows.Scan(&r.TableName, &r.LiveTuples, &r.DeadTuples,
				&lastVac, &lastAutoVac, &lastAna, &lastAutoAna, &r.XidAge, &r.LeafCount); err != nil {
				continue
			}
			r.Available = true
			r.Estimated = true
			if lastVac != nil {
				r.LastVacuum = *lastVac
			}
			if lastAutoVac != nil {
				r.LastAutoVacuum = *lastAutoVac
			}
			if lastAna != nil {
				r.LastAnalyze = *lastAna
			}
			if lastAutoAna != nil {
				r.LastAutoAnalyze = *lastAutoAna
			}
			if r.LiveTuples+r.DeadTuples > 0 {
				r.DeadTupleRatio = float64(r.DeadTuples) / float64(r.LiveTuples+r.DeadTuples)
			}
			v.Tables = append(v.Tables, r)
		}
	}

	_ = b.readPool.QueryRow(ctx, pgHealthQueryTag+`
		SELECT COALESCE(age(datfrozenxid), 0)
		FROM pg_database WHERE datname = current_database()`).Scan(&v.DatabaseXidAge)

	return v
}

func (b *Backend) collectIndexes(ctx context.Context, feats PGFeatures) PGIndexes {
	ctx, cancel := context.WithTimeout(ctx, pgHealthSlowQueryTimeout)
	defer cancel()
	cache := b.loadFeatureCache(ctx)

	var out PGIndexes
	rows, err := b.readPool.Query(ctx, pgHealthQueryTag+`
		SELECT
			c.relname,
			t.relname,
			pg_relation_size(c.oid),
			COALESCE(s.idx_scan, 0),
			i.indisvalid
		FROM pg_class c
		JOIN pg_index i ON c.oid = i.indexrelid
		JOIN pg_class t ON t.oid = i.indrelid
		JOIN pg_namespace n ON n.oid = c.relnamespace
		LEFT JOIN pg_stat_user_indexes s ON s.indexrelid = c.oid
		WHERE n.nspname = 'public' AND c.relkind = 'i'
		ORDER BY pg_relation_size(c.oid) DESC`)
	if err != nil {
		logger.DebugContext(ctx, "pg_health: index query failed", "error", err)
		return out
	}
	defer rows.Close()
	for rows.Next() {
		var ih PGIndexHealth
		if err := rows.Scan(&ih.IndexName, &ih.TableName, &ih.SizeBytes, &ih.IndexScans, &ih.IsValid); err != nil {
			continue
		}
		ih.BloatEstimate = estimateIndexBloat(ctx, b.readPool, cache, feats, ih.IndexName)
		out.Indexes = append(out.Indexes, ih)
	}
	return out
}

// EstimateIndexBloat estimates bloat for one public index using pgstatindex
// when available and the pg_class heuristic otherwise.
func (b *Backend) EstimateIndexBloat(ctx context.Context, indexName string) float64 {
	feats := b.Features(ctx)
	return estimateIndexBloat(ctx, b.readPool, getFeatureCache(b.readPool), feats, indexName)
}

func estimateIndexBloat(ctx context.Context, queryer pgHealthQueryRower, cache *pgHealthFeatureCache, feats PGFeatures, indexName string) float64 {
	effective := cache.effectiveFeatures()
	if !feats.HasPgstatindex || !effective.HasPgstatindex || cache.pgstattupleSchema == "" {
		return heuristicIndexBloat(ctx, queryer, indexName)
	}

	function := pgx.Identifier{cache.pgstattupleSchema, "pgstatindex"}.Sanitize()
	bloat, err := pgstattupleIndexBloat(ctx, queryer, function, indexName)
	if err == nil {
		return bloat
	}
	if isPgstattupleCapabilityError(err) {
		cache.disablePgstatindex(ctx, err)
		return heuristicIndexBloat(ctx, queryer, indexName)
	}
	return 0
}

func pgstattupleIndexBloat(ctx context.Context, queryer pgHealthQueryRower, function, indexName string) (float64, error) {
	var leafFrag float64
	indexRegclass := pgx.Identifier{"public", indexName}.Sanitize()
	err := queryer.QueryRow(ctx, pgHealthQueryTag+
		"SELECT leaf_fragmentation FROM "+function+"($1::regclass)", indexRegclass).Scan(&leafFrag)
	if err != nil {
		return 0, err
	}
	return leafFrag / 100.0, nil
}

func heuristicIndexBloat(ctx context.Context, queryer pgHealthQueryRower, indexName string) float64 {
	var actualSize int64
	var reltuples float64
	err := queryer.QueryRow(ctx, pgHealthQueryTag+`
		SELECT pg_relation_size(c.oid), c.reltuples
		FROM pg_class c
		JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = 'public' AND c.relname = $1`, indexName).Scan(&actualSize, &reltuples)
	if err != nil || actualSize == 0 || reltuples <= 0 {
		return 0
	}
	estMin := int64(reltuples * 8)
	bloat := 1.0 - float64(estMin)/float64(actualSize)
	if bloat < 0 {
		return 0
	}
	if bloat > 1 {
		return 1
	}
	return bloat
}

func (b *Backend) collectSlowQueries(ctx context.Context, feats PGFeatures) PGSlowQueries {
	ctx, cancel := context.WithTimeout(ctx, pgHealthSlowQueryTimeout)
	defer cancel()

	out := PGSlowQueries{}

	// Always collect work_mem and shared_buffers — independent of pg_stat_statements.
	if b.readPool != nil {
		var workMemSetting string
		if err := b.readPool.QueryRow(ctx, pgHealthQueryTag+
			"SELECT current_setting('work_mem')").Scan(&workMemSetting); err == nil {
			out.WorkMemBytes = parsePGMemSetting(workMemSetting)
		}

		var sharedBufPages int64
		var blockSize int64
		if err := b.readPool.QueryRow(ctx, pgHealthQueryTag+
			"SELECT setting::bigint FROM pg_settings WHERE name = 'shared_buffers'").Scan(&sharedBufPages); err == nil {
			if err2 := b.readPool.QueryRow(ctx, pgHealthQueryTag+
				"SELECT setting::bigint FROM pg_settings WHERE name = 'block_size'").Scan(&blockSize); err2 == nil {
				out.SharedBuffersBytes = sharedBufPages * blockSize
			}
		}
	}

	if !feats.HasPgStatStatements {
		out.Available = false
		out.FeatureHint = "pg_stat_statements extension is not installed; add it to shared_preload_libraries and run CREATE EXTENSION pg_stat_statements"
		return out
	}

	out.Available = true

	// Check if pg_stat_statements is actually tracking (library loaded).
	// The extension may exist but produce no data if not in shared_preload_libraries.
	var totalRows int64
	_ = b.readPool.QueryRow(ctx, pgHealthQueryTag+
		"SELECT count(*) FROM pg_stat_statements WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database()) AND query NOT LIKE '%dovetail:pg_health%'").Scan(&totalRows)
	if totalRows == 0 {
		// Extension exists but no data — likely not in shared_preload_libraries.
		var loaded bool
		_ = b.readPool.QueryRow(ctx, pgHealthQueryTag+
			"SELECT EXISTS(SELECT 1 FROM pg_settings WHERE name = 'shared_preload_libraries' AND setting LIKE '%pg_stat_statements%')").Scan(&loaded)
		if !loaded {
			out.FeatureHint = "pg_stat_statements is installed but not loaded. Add it to shared_preload_libraries in postgresql.conf and restart PostgreSQL."
			return out
		}
		// Check if tracking is disabled.
		var track string
		_ = b.readPool.QueryRow(ctx, pgHealthQueryTag+
			"SELECT current_setting('pg_stat_statements.track', true)").Scan(&track)
		if track == "none" {
			out.Available = false
			out.FeatureHint = "pg_stat_statements is loaded but pg_stat_statements.track is set to 'none'. " +
				"Set it to 'top' (recommended) or 'all' in your server parameters and restart PostgreSQL."
			return out
		}
		// Library loaded, tracking enabled, but no statements yet — give it time.
		return out
	}

	rows, err := b.readPool.Query(ctx, pgHealthQueryTag+fmt.Sprintf(`
		SELECT
			queryid,
			COALESCE(query, ''),
			COALESCE(calls, 0),
			COALESCE(total_exec_time, 0),
			COALESCE(mean_exec_time, 0),
			COALESCE(rows, 0),
			CASE
				WHEN COALESCE(shared_blks_hit, 0) + COALESCE(shared_blks_read, 0) > 0
				THEN COALESCE(shared_blks_hit, 0)::float8 / (COALESCE(shared_blks_hit, 0) + COALESCE(shared_blks_read, 0))
				ELSE 0
			END AS shared_hit_pct
		FROM pg_stat_statements
		WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())
		  AND query NOT LIKE '%%dovetail:pg_health%%'
		ORDER BY mean_exec_time DESC
		LIMIT %d`, pgHealthTopSlowQueries))
	if err != nil {
		out.Available = false
		out.FeatureHint = "pg_stat_statements query failed: " + err.Error()
		return out
	}
	defer rows.Close()
	for rows.Next() {
		var q PGSlowQuery
		if err := rows.Scan(&q.QueryID, &q.QueryText, &q.Calls,
			&q.TotalExecTimeMs, &q.MeanExecTimeMs, &q.Rows, &q.SharedHitPct); err != nil {
			continue
		}
		// Skip our own probes — look for the tag in the raw text, and also
		// for the normalized form which drops the comment but retains the
		// query structure (pg_stat_statements, pg_sys_*, etc.).
		if strings.Contains(q.QueryText, "dovetail:pg_health") {
			continue
		}
		q.QueryText = truncate(q.QueryText, pgHealthQueryTextMaxLen)
		out.Queries = append(out.Queries, q)
	}

	// Top-N by call frequency — gives workload overview.
	crows, err := b.readPool.Query(ctx, pgHealthQueryTag+fmt.Sprintf(`
		SELECT
			queryid,
			COALESCE(query, ''),
			COALESCE(calls, 0),
			COALESCE(total_exec_time, 0),
			COALESCE(mean_exec_time, 0),
			COALESCE(rows, 0),
			CASE
				WHEN COALESCE(shared_blks_hit, 0) + COALESCE(shared_blks_read, 0) > 0
				THEN COALESCE(shared_blks_hit, 0)::float8 / (COALESCE(shared_blks_hit, 0) + COALESCE(shared_blks_read, 0))
				ELSE 0
			END AS shared_hit_pct
		FROM pg_stat_statements
		WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())
		  AND query NOT LIKE '%%dovetail:pg_health%%'
		ORDER BY calls DESC
		LIMIT %d`, pgHealthTopSlowQueries))
	if err == nil {
		defer crows.Close()
		for crows.Next() {
			var q PGSlowQuery
			if err := crows.Scan(&q.QueryID, &q.QueryText, &q.Calls,
				&q.TotalExecTimeMs, &q.MeanExecTimeMs, &q.Rows, &q.SharedHitPct); err != nil {
				continue
			}
			if strings.Contains(q.QueryText, "dovetail:pg_health") {
				continue
			}
			q.QueryText = truncate(q.QueryText, pgHealthQueryTextMaxLen)
			out.TopCalls = append(out.TopCalls, q)
		}
	}

	// Top 5 temp-spilling queries.
	trows, terr := b.readPool.Query(ctx, pgHealthQueryTag+`
		SELECT
			queryid,
			COALESCE(query, ''),
			COALESCE(calls, 0),
			temp_blks_written * 8192,
			CASE WHEN calls > 0 THEN (temp_blks_written * 8192) / calls ELSE 0 END
		FROM pg_stat_statements
		WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())
		  AND temp_blks_written > 0
		  AND query NOT LIKE '%dovetail:pg_health%'
		ORDER BY temp_blks_written DESC
		LIMIT 5`)
	if terr == nil {
		defer trows.Close()
		for trows.Next() {
			var t PGTempSpiller
			if err := trows.Scan(&t.QueryID, &t.QueryText, &t.Calls,
				&t.TempBytesWritten, &t.TempBytesPerCall); err != nil {
				continue
			}
			if strings.Contains(t.QueryText, "dovetail:pg_health") {
				continue
			}
			t.QueryText = truncate(t.QueryText, pgHealthQueryTextMaxLen)
			out.TempSpillers = append(out.TempSpillers, t)
		}
	}

	return out
}

type pgStatWALStats struct {
	records      int64
	fullPageImgs int64
	bytes        int64
	buffersFull  int64
	writes       int64
	syncs        int64
	writeTimeMs  float64
	syncTimeMs   float64
}

const pgStatWALLegacyQuery = `
	SELECT
		COALESCE(wal_records, 0),
		COALESCE(wal_fpi, 0),
		COALESCE(wal_bytes::bigint, 0),
		COALESCE(wal_buffers_full, 0),
		COALESCE(wal_write, 0),
		COALESCE(wal_sync, 0),
		COALESCE(wal_write_time, 0),
		COALESCE(wal_sync_time, 0)
	FROM pg_catalog.pg_stat_wal`

// PostgreSQL 18 moved WAL write/fsync statistics to pg_stat_io. The operation
// semantics match the legacy fields, but the counters use the I/O reset epoch.
const pgStatWALModernQuery = `
	SELECT
		COALESCE(wal.wal_records, 0),
		COALESCE(wal.wal_fpi, 0),
		COALESCE(wal.wal_bytes::bigint, 0),
		COALESCE(wal.wal_buffers_full, 0),
		wal_io.writes,
		wal_io.syncs,
		wal_io.write_time,
		wal_io.sync_time
	FROM pg_catalog.pg_stat_wal AS wal
	CROSS JOIN (
		SELECT
			COALESCE(SUM(writes), 0)::bigint AS writes,
			COALESCE(SUM(fsyncs), 0)::bigint AS syncs,
			COALESCE(SUM(write_time), 0::double precision) AS write_time,
			COALESCE(SUM(fsync_time), 0::double precision) AS sync_time
		FROM pg_catalog.pg_stat_io
		WHERE object = 'wal'
	) AS wal_io`

const pgStatWALCoreQuery = `
	SELECT
		COALESCE(wal_records, 0),
		COALESCE(wal_fpi, 0),
		COALESCE(wal_bytes::bigint, 0),
		COALESCE(wal_buffers_full, 0),
		0::bigint,
		0::bigint,
		0::double precision,
		0::double precision
	FROM pg_catalog.pg_stat_wal`

const pgStatIOByBackendQuery = `
	SELECT
		backend_type,
		COALESCE(SUM(reads), 0),
		COALESCE(SUM(writes), 0),
		COALESCE(SUM(extends), 0),
		COALESCE(SUM(hits), 0),
		COALESCE(SUM(reads), 0) * current_setting('block_size')::bigint AS read_bytes,
		COALESCE(SUM(writes), 0) * current_setting('block_size')::bigint AS write_bytes
	FROM pg_stat_io
	WHERE object IS DISTINCT FROM 'wal'
	GROUP BY backend_type
	ORDER BY backend_type`

func pgStatWALQuery(feats PGFeatures) string {
	switch feats.statWALSchema {
	case pgStatWALSchemaLegacy:
		return pgStatWALLegacyQuery
	case pgStatWALSchemaModern:
		if feats.HasPgStatIO {
			return pgStatWALModernQuery
		}
	}
	return pgStatWALCoreQuery
}

func collectPGStatWAL(ctx context.Context, queryer pgHealthQueryRower, feats PGFeatures) (pgStatWALStats, error) {
	var stats pgStatWALStats
	if err := queryer.QueryRow(ctx, pgHealthQueryTag+pgStatWALQuery(feats)).Scan(
		&stats.records,
		&stats.fullPageImgs,
		&stats.bytes,
		&stats.buffersFull,
		&stats.writes,
		&stats.syncs,
		&stats.writeTimeMs,
		&stats.syncTimeMs,
	); err != nil {
		return pgStatWALStats{}, fmt.Errorf("query pg_stat_wal: %w", err)
	}
	return stats, nil
}

func (b *Backend) collectBGWriterWAL(ctx context.Context, feats PGFeatures) PGBGWriterWAL {
	ctx, cancel := context.WithTimeout(ctx, pgHealthSlowQueryTimeout)
	defer cancel()

	var w PGBGWriterWAL

	// pg_stat_bgwriter: pre-PG17 includes checkpoint and buffer-write columns.
	// PG17 splits checkpoint fields into pg_stat_checkpointer; we read both
	// when available and overlay.
	_ = b.readPool.QueryRow(ctx, pgHealthQueryTag+`
		SELECT
			COALESCE(buffers_clean, 0),
			COALESCE(maxwritten_clean, 0),
			COALESCE(buffers_alloc, 0)
		FROM pg_stat_bgwriter`).Scan(&w.BuffersClean, &w.MaxwrittenClean, &w.BuffersAlloc)

	if feats.HasPgStatCheckpoint {
		// PG17+
		_ = b.readPool.QueryRow(ctx, pgHealthQueryTag+`
			SELECT
				COALESCE(num_timed, 0),
				COALESCE(num_requested, 0),
				COALESCE(write_time, 0),
				COALESCE(sync_time, 0),
				COALESCE(buffers_written, 0)
			FROM pg_stat_checkpointer`).Scan(&w.CheckpointsTimed, &w.CheckpointsReq,
			&w.CheckpointWriteTimeMs, &w.CheckpointSyncTimeMs, &w.BuffersCheckpoint)
	} else {
		_ = b.readPool.QueryRow(ctx, pgHealthQueryTag+`
			SELECT
				COALESCE(checkpoints_timed, 0),
				COALESCE(checkpoints_req, 0),
				COALESCE(checkpoint_write_time, 0),
				COALESCE(checkpoint_sync_time, 0),
				COALESCE(buffers_checkpoint, 0),
				COALESCE(buffers_backend, 0),
				COALESCE(buffers_backend_fsync, 0)
			FROM pg_stat_bgwriter`).Scan(&w.CheckpointsTimed, &w.CheckpointsReq,
			&w.CheckpointWriteTimeMs, &w.CheckpointSyncTimeMs, &w.BuffersCheckpoint,
			&w.BuffersBackend, &w.BuffersBackendFsync)
	}

	if wal, err := collectPGStatWAL(ctx, b.readPool, feats); err == nil {
		w.WalRecords = wal.records
		w.WalFpi = wal.fullPageImgs
		w.WalBytes = wal.bytes
		w.WalBuffersFull = wal.buffersFull
		w.WalWrite = wal.writes
		w.WalSync = wal.syncs
		w.WalWriteTimeMs = wal.writeTimeMs
		w.WalSyncTimeMs = wal.syncTimeMs
	}

	return w
}

func (b *Backend) collectReplication(ctx context.Context) PGReplication {
	ctx, cancel := context.WithTimeout(ctx, pgHealthSlowQueryTimeout)
	defer cancel()

	var r PGReplication
	rows, err := b.readPool.Query(ctx, pgHealthQueryTag+`
		SELECT
			COALESCE(client_addr::text, ''),
			COALESCE(state, ''),
			COALESCE(sync_state, ''),
			COALESCE(pg_wal_lsn_diff(sent_lsn, write_lsn), 0),
			COALESCE(pg_wal_lsn_diff(sent_lsn, flush_lsn), 0),
			COALESCE(pg_wal_lsn_diff(sent_lsn, replay_lsn), 0),
			COALESCE(EXTRACT(EPOCH FROM write_lag), 0),
			COALESCE(EXTRACT(EPOCH FROM flush_lag), 0),
			COALESCE(EXTRACT(EPOCH FROM replay_lag), 0)
		FROM pg_stat_replication`)
	if err != nil {
		return r
	}
	defer rows.Close()
	for rows.Next() {
		var rep PGReplica
		if err := rows.Scan(&rep.ClientAddr, &rep.State, &rep.SyncState,
			&rep.WriteLagBytes, &rep.FlushLagBytes, &rep.ReplayLagBytes,
			&rep.WriteLagSec, &rep.FlushLagSec, &rep.ReplayLagSec); err != nil {
			continue
		}
		r.Replicas = append(r.Replicas, rep)
	}
	return r
}

// collectIO returns the database-side I/O snapshot.
//
// pg_stat_database supplies blocks-hit, blocks-read, temp_bytes, deadlocks, and
// transaction counters across every release we support. pg_stat_wal (PG14+)
// supplies WAL volume counters; PG18 supplies WAL write/fsync counters through
// pg_stat_io. pg_stat_io (PG16+) also supplies per-backend-type relation I/O,
// which we expose only when present so callers can render a breakdown.
//
// All counters are cumulative; the collector layer turns them into rates.
func (b *Backend) collectIO(ctx context.Context, feats PGFeatures) PGIO {
	ctx, cancel := context.WithTimeout(ctx, pgHealthSlowQueryTimeout)
	defer cancel()

	io := PGIO{SampledAt: time.Now()}

	// Sum across all databases so the chart reflects the whole cluster's I/O
	// pressure (not just the current DB).
	if err := b.readPool.QueryRow(ctx, pgHealthQueryTag+`
		SELECT
			COALESCE(SUM(blks_hit), 0),
			COALESCE(SUM(blks_read), 0),
			COALESCE(SUM(temp_bytes), 0),
			COALESCE(SUM(deadlocks), 0),
			COALESCE(SUM(xact_commit), 0),
			COALESCE(SUM(xact_rollback), 0)
		FROM pg_stat_database`).Scan(
		&io.DatabaseHit, &io.DatabaseRead, &io.TempBytes,
		&io.Deadlocks, &io.XactCommit, &io.XactRollback,
	); err != nil {
		logger.DebugContext(ctx, "pg_health: pg_stat_database (io) query failed", "error", err)
	}

	wal, err := collectPGStatWAL(ctx, b.readPool, feats)
	if err != nil {
		logger.DebugContext(ctx, "pg_health: pg_stat_wal (io) query failed", "error", err)
	} else {
		io.WALBytes = wal.bytes
		io.WALBuffersFull = wal.buffersFull
		io.WALWriteTimeMs = wal.writeTimeMs
		io.WALSyncTimeMs = wal.syncTimeMs
	}

	if feats.HasPgStatIO {
		// Multiply relation ops by the cluster block size so the UI can show
		// byte rates. PG18 WAL objects are collected separately above.
		rows, err := b.readPool.Query(ctx, pgHealthQueryTag+pgStatIOByBackendQuery)
		if err != nil {
			logger.DebugContext(ctx, "pg_health: pg_stat_io query failed", "error", err)
		} else {
			defer rows.Close()
			for rows.Next() {
				var r PGIOByBackend
				if err := rows.Scan(&r.BackendType, &r.Reads, &r.Writes, &r.Extends,
					&r.Hits, &r.ReadBytes, &r.WriteBytes); err != nil {
					continue
				}
				io.ByBackend = append(io.ByBackend, r)
			}
		}
	}

	return io
}

// collectHost returns host-level CPU/memory/disk/network metrics via the
// system_stats extension. When the extension is missing Available is false and
// Hint instructs the operator how to install it.
//
// Device-filter policy: pg_sys_io_analysis_info already aggregates across all
// block devices on Linux; we exclude removable media on the SQL side by
// filtering rows where the device name does not start with 'sr', 'loop' or
// 'ram'. pg_sys_network_info similarly filters loopback ("lo") and "docker0".
//
// Disk byte/IOPS rates here are zero; the collector computes them from the
// cumulative ops/sectors fields between successive samples.
func (b *Backend) collectHost(ctx context.Context, feats PGFeatures) PGHost {
	h := PGHost{SampledAt: time.Now()}
	if !feats.HasSystemStats {
		h.Available = false
		h.Hint = "Install the system_stats extension on the Postgres host to expose CPU/memory/disk/network metrics."
		return h
	}

	ctx, cancel := context.WithTimeout(ctx, pgHealthFastQueryTimeout)
	defer cancel()

	h.Available = true

	if err := b.readPool.QueryRow(ctx, pgHealthQueryTag+`
		SELECT
			COALESCE(usermode_normal_process_percent, 0)
				+ COALESCE(usermode_niced_process_percent, 0),
			COALESCE(kernelmode_process_percent, 0),
			COALESCE(idle_mode_percent, 0),
			COALESCE(io_completion_percent, 0)
		FROM pg_sys_cpu_usage_info()`).Scan(
		&h.CPU.UsrPct, &h.CPU.SysPct, &h.CPU.IdlePct, &h.CPU.IOWaitPct,
	); err != nil {
		logger.DebugContext(ctx, "pg_health: pg_sys_cpu_usage_info failed", "error", err)
	}

	if err := b.readPool.QueryRow(ctx, pgHealthQueryTag+`
		SELECT
			COALESCE(total_memory, 0),
			COALESCE(used_memory, 0),
			COALESCE(free_memory, 0),
			COALESCE(buffers_memory, 0),
			COALESCE(cached_memory, 0),
			COALESCE(total_swap, 0),
			COALESCE(used_swap, 0)
		FROM pg_sys_memory_info()`).Scan(
		&h.Memory.TotalBytes, &h.Memory.UsedBytes, &h.Memory.FreeBytes,
		&h.Memory.BuffersBytes, &h.Memory.CachedBytes,
		&h.Memory.SwapTotalBytes, &h.Memory.SwapUsedBytes,
	); err != nil {
		logger.DebugContext(ctx, "pg_health: pg_sys_memory_info failed", "error", err)
	}

	// Disk: aggregate across all non-removable block devices. The view exposes
	// per-device rows with cumulative sector/operation counters.
	if err := b.readPool.QueryRow(ctx, pgHealthQueryTag+`
		SELECT
			COALESCE(SUM(sectors_read), 0),
			COALESCE(SUM(sectors_written), 0),
			COALESCE(SUM(read_operations_count), 0),
			COALESCE(SUM(write_operations_count), 0)
		FROM pg_sys_io_analysis_info()
		WHERE device_name NOT LIKE 'sr%'
		  AND device_name NOT LIKE 'loop%'
		  AND device_name NOT LIKE 'ram%'`).Scan(
		&h.Disk.ReadSectors, &h.Disk.WriteSectors,
		&h.Disk.ReadOps, &h.Disk.WriteOps,
	); err != nil {
		logger.DebugContext(ctx, "pg_health: pg_sys_io_analysis_info failed", "error", err)
	}

	// Network: sum across non-loopback NICs.
	if err := b.readPool.QueryRow(ctx, pgHealthQueryTag+`
		SELECT
			COALESCE(SUM(total_bytes_received), 0),
			COALESCE(SUM(total_bytes_sent), 0),
			COALESCE(SUM(total_packets_received), 0),
			COALESCE(SUM(total_packets_sent), 0)
		FROM pg_sys_network_info()
		WHERE interface_name <> 'lo'`).Scan(
		&h.Network.RXBytes, &h.Network.TXBytes,
		&h.Network.RXPackets, &h.Network.TXPackets,
	); err != nil {
		logger.DebugContext(ctx, "pg_health: pg_sys_network_info failed", "error", err)
	}

	if err := b.readPool.QueryRow(ctx, pgHealthQueryTag+`
		SELECT
			COALESCE(load_avg_one_minute, 0),
			COALESCE(load_avg_five_minutes, 0),
			COALESCE(load_avg_fifteen_minutes, 0)
		FROM pg_sys_load_avg_info()`).Scan(
		&h.LoadAvg1, &h.LoadAvg5, &h.LoadAvg15,
	); err != nil {
		logger.DebugContext(ctx, "pg_health: pg_sys_load_avg_info failed", "error", err)
	}

	return h
}

// truncate shortens s to at most n runes, appending "…" when truncated. Newlines
// are collapsed to single spaces to keep the slow-query panel readable.
func truncate(s string, n int) string {
	s = strings.Join(strings.Fields(s), " ")
	if len(s) <= n {
		return s
	}
	if n <= 1 {
		return "…"
	}
	return s[:n-1] + "…"
}

// parsePGMemSetting parses a PostgreSQL memory setting string like "4MB", "512kB", "1GB"
// into bytes. Falls back to 0 on unrecognized format.
func parsePGMemSetting(s string) int64 {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0
	}
	var numStr string
	var unit string
	for i, c := range s {
		if (c >= '0' && c <= '9') || c == '.' {
			continue
		}
		numStr = s[:i]
		unit = strings.ToLower(strings.TrimSpace(s[i:]))
		break
	}
	if numStr == "" {
		numStr = s
	}
	val := 0.0
	if _, err := fmt.Sscanf(numStr, "%f", &val); err != nil {
		return 0
	}
	switch unit {
	case "kb":
		return int64(val * 1024)
	case "mb":
		return int64(val * 1024 * 1024)
	case "gb":
		return int64(val * 1024 * 1024 * 1024)
	case "tb":
		return int64(val * 1024 * 1024 * 1024 * 1024)
	case "b", "bytes", "":
		return int64(val)
	default:
		return int64(val)
	}
}

// nextPow2MB rounds up bytes to the next power-of-2 in megabytes.
func nextPow2MB(bytes int64) int64 {
	mb := (bytes + 1024*1024 - 1) / (1024 * 1024) // ceil to MB
	if mb <= 0 {
		mb = 1
	}
	// Round up to next power of 2.
	p := int64(1)
	for p < mb {
		p *= 2
	}
	return p * 1024 * 1024
}

// EstimateLogicalTableRows sums planner row estimates across a table's leaves.
func (b *Backend) EstimateLogicalTableRows(ctx context.Context, table string) (int64, error) {
	queryCtx, cancel := context.WithTimeout(ctx, pgHealthSlowQueryTimeout)
	defer cancel()

	var rows int64
	err := b.readPool.QueryRow(queryCtx, pgHealthQueryTag+`
		SELECT COALESCE(SUM(GREATEST(c.reltuples, 0)), 0)::bigint
		FROM (
			SELECT relid FROM pg_partition_tree(to_regclass(format('%I.%I', 'public', $1::text))) WHERE isleaf
			UNION
			SELECT oid FROM pg_class WHERE oid = to_regclass(format('%I.%I', 'public', $1::text)) AND relkind = 'r'
		) tree
		JOIN pg_class c ON c.oid = tree.relid
	`, table).Scan(&rows)
	if err != nil {
		return 0, fmt.Errorf("estimate logical table rows for %q: %w", table, err)
	}
	return rows, nil
}

type pgBloatLeaf struct {
	table      int
	oid        uint32
	totalBytes int64
	heapBytes  int64
	liveTuples int64
	deadTuples int64
}

type pgBloatSample struct {
	table       int
	totalBytes  int64
	reclaimable int64
}

func heuristicBloatSamples(leaves []pgBloatLeaf) []pgBloatSample {
	samples := make([]pgBloatSample, 0, len(leaves))
	for _, leaf := range leaves {
		sample := pgBloatSample{table: leaf.table, totalBytes: leaf.totalBytes}
		if total := leaf.liveTuples + leaf.deadTuples; total > 0 {
			sample.reclaimable = int64(float64(leaf.heapBytes) * float64(leaf.deadTuples) / float64(total))
		}
		samples = append(samples, sample)
	}
	return samples
}

func collectBloatSamples(ctx context.Context, queryer pgHealthQueryRower, cache *pgHealthFeatureCache, feats PGFeatures, leaves []pgBloatLeaf) ([]pgBloatSample, string) {
	effective := cache.effectiveFeatures()
	if !feats.HasPgstattupleApprox || !effective.HasPgstattupleApprox || cache.pgstattupleSchema == "" {
		return heuristicBloatSamples(leaves), "pg_stat_user_tables"
	}

	function := pgx.Identifier{cache.pgstattupleSchema, "pgstattuple_approx"}.Sanitize()
	samples := make([]pgBloatSample, 0, len(leaves))
	for _, leaf := range leaves {
		sample := pgBloatSample{table: leaf.table, totalBytes: leaf.totalBytes}
		queryCtx, cancel := context.WithTimeout(ctx, pgHealthSlowQueryTimeout)
		var dead, free float64
		err := queryer.QueryRow(queryCtx, pgHealthQueryTag+
			"SELECT dead_tuple_len, approx_free_space FROM "+function+"($1::regclass)", leaf.oid).Scan(&dead, &free)
		cancel()
		if err != nil {
			if isPgstattupleCapabilityError(err) {
				cache.disablePgstattupleApprox(ctx, err)
				return heuristicBloatSamples(leaves), "pg_stat_user_tables"
			}
			continue
		}
		sample.reclaimable = int64(dead + free)
		samples = append(samples, sample)
	}
	return samples, "pgstattuple_approx"
}

// selectBloatLeaves chooses physical leaves in stable table/leaf round-robin
// order. The budget is global, including unpartitioned tables.
func selectBloatLeaves(leaves [][]pgBloatLeaf, budget, cursor int) ([]pgBloatLeaf, int) {
	if budget <= 0 {
		return nil, cursor
	}
	var ordered []pgBloatLeaf
	for round := 0; ; round++ {
		added := false
		for _, tableLeaves := range leaves {
			if round < len(tableLeaves) {
				ordered = append(ordered, tableLeaves[round])
				added = true
			}
		}
		if !added {
			break
		}
	}
	if len(ordered) == 0 {
		return nil, cursor
	}
	if cursor < 0 {
		cursor = 0
	}
	count := min(budget, len(ordered))
	selected := make([]pgBloatLeaf, 0, count)
	for i := 0; i < count; i++ {
		selected = append(selected, ordered[(cursor+i)%len(ordered)])
	}
	return selected, (cursor + count) % len(ordered)
}

func summarizeBloat(tableNames []string, leaves [][]pgBloatLeaf, samples []pgBloatSample, method string) []PGTableBloat {
	results := make([]PGTableBloat, len(tableNames))
	for i, table := range tableNames {
		result := &results[i]
		result.TableName = table
		result.Method = method
		result.LeafCount = len(leaves[i])
		for _, leaf := range leaves[i] {
			result.TotalBytes += leaf.totalBytes
		}
		var sampledBytes, sampledReclaimable int64
		for _, sample := range samples {
			if sample.table != i {
				continue
			}
			result.SampledLeafCount++
			sampledBytes += sample.totalBytes
			sampledReclaimable += sample.reclaimable
		}
		result.Available = result.SampledLeafCount > 0
		result.Estimated = result.Available && (method != "pgstattuple_approx" || result.SampledLeafCount < result.LeafCount)
		if sampledBytes > 0 {
			result.BloatRatio = float64(sampledReclaimable) / float64(sampledBytes)
			result.ReclaimableBytes = int64(result.BloatRatio * float64(result.TotalBytes))
		}
	}
	return results
}

// CollectTableBloat retains the maintenance-facing API with a bounded default.
func (b *Backend) CollectTableBloat(ctx context.Context, feats PGFeatures, tables []string) []PGTableBloat {
	results, _ := b.CollectTableBloatRoundRobin(ctx, feats, tables, pgHealthDefaultBloatLeafBudget, 0)
	return results
}

// CollectTableBloatBounded samples at most leafBudget physical leaves across
// logical tables. Leaves are selected deterministically in round-robin order.
func (b *Backend) CollectTableBloatBounded(ctx context.Context, feats PGFeatures, tables []string, leafBudget int) []PGTableBloat {
	results, _ := b.CollectTableBloatRoundRobin(ctx, feats, tables, leafBudget, 0)
	return results
}

// CollectTableBloatRoundRobin always samples unpartitioned tables and samples
// at most partitionLeafBudget leaves from partitioned tables. cursor preserves
// progress between collector cycles.
func (b *Backend) CollectTableBloatRoundRobin(ctx context.Context, feats PGFeatures, tables []string, partitionLeafBudget, cursor int) ([]PGTableBloat, int) {
	ctx, cancelCollection := context.WithTimeout(ctx, pgHealthSlowQueryTimeout)
	defer cancelCollection()

	leaves := make([][]pgBloatLeaf, len(tables))
	for tableIndex, table := range tables {
		queryCtx, cancel := context.WithTimeout(ctx, pgHealthSlowQueryTimeout)
		rows, err := b.readPool.Query(queryCtx, pgHealthQueryTag+`
			SELECT c.oid::bigint, pg_total_relation_size(c.oid), pg_relation_size(c.oid),
			       COALESCE(s.n_live_tup, 0), COALESCE(s.n_dead_tup, 0)
			FROM (
				SELECT relid FROM pg_partition_tree(to_regclass(format('%I.%I', 'public', $1::text))) WHERE isleaf
				UNION
				SELECT oid FROM pg_class WHERE oid = to_regclass(format('%I.%I', 'public', $1::text)) AND relkind = 'r'
			) tree
			JOIN pg_class c ON c.oid = tree.relid
			LEFT JOIN pg_stat_user_tables s ON s.relid = c.oid
			ORDER BY c.oid`, table)
		if err != nil {
			cancel()
			continue
		}
		for rows.Next() {
			leaf := pgBloatLeaf{table: tableIndex}
			var oid int64
			if err := rows.Scan(&oid, &leaf.totalBytes, &leaf.heapBytes, &leaf.liveTuples, &leaf.deadTuples); err == nil {
				leaf.oid = uint32(oid)
				leaves[tableIndex] = append(leaves[tableIndex], leaf)
			}
		}
		if rows.Err() != nil {
			leaves[tableIndex] = nil
		}
		rows.Close()
		cancel()
	}

	selected, nextCursor := selectBloatLeaves(leaves, partitionLeafBudget, cursor)
	cache := b.loadFeatureCache(ctx)
	samples, method := collectBloatSamples(ctx, b.readPool, cache, feats, selected)
	return summarizeBloat(tables, leaves, samples, method), nextCursor
}
