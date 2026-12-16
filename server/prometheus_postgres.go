// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"math"
	"slices"

	"github.com/Azure/dovetail/backend/postgres"
)

// renderPostgres accepts the collector's unwrapped values. Only overview owns
// database counters and size; only the writer snapshot owns WAL counters.
func renderPostgres(w *metricWriter, snapshot any) {
	gauge := func(name, help string, v float64) {
		if v >= 0 && !math.IsInf(v, 1) {
			w.gauge("postgres_"+name, help, v)
		}
	}
	counter := func(name, help string, v float64) {
		if v >= 0 && !math.IsInf(v, 1) {
			w.counter("postgres_"+name+"_total", help, v)
		}
	}
	switch s := snapshot.(type) {
	case postgres.PGOverview:
		gauge("database_size_bytes", "Current database size in bytes.", float64(s.DatabaseSizeBytes))
		gauge("connections", "Connections to the current database.", float64(s.TotalConnections))
		gauge("active_connections", "Active connections.", float64(s.ActiveConnections))
		gauge("idle_connections", "Idle connections.", float64(s.IdleConnections))
		gauge("idle_in_transaction_connections", "Connections idle in a transaction.", float64(s.IdleInTxn))
		gauge("waiting_connections", "Active connections reporting a wait event.", float64(s.Waiting))
		gauge("max_connections", "Configured connection limit.", float64(s.MaxConnections))
		if s.CacheHitRatio <= 1 {
			gauge("cache_hit_ratio", "Fraction of database block accesses served from cache.", s.CacheHitRatio)
		}
		counter("blocks_hit", "Database blocks served from cache.", float64(s.BlksHit))
		counter("blocks_read", "Database blocks read from disk.", float64(s.BlksRead))
		counter("transactions_committed", "Committed transactions.", float64(s.XactCommit))
		counter("transactions_rolled_back", "Rolled back transactions.", float64(s.XactRollback))
		counter("deadlocks", "Deadlocks detected in the database.", float64(s.Deadlocks))
		counter("temp_files", "Temporary files created.", float64(s.TempFiles))
		counter("temp_bytes", "Bytes written to temporary files.", float64(s.TempBytes))
	case postgres.PGLocks:
		gauge("locks_waiting", "Ungranted lock requests.", float64(s.WaitingBackends))
		gauge("longest_lock_wait_seconds", "Oldest active query age in seconds, a proxy for lock wait.", s.LongestWait.Seconds())
	case postgres.PGSizes:
		table := pgTableGauges(w, s.Tables, func(r postgres.PGTableSize) (string, bool) { return r.TableName, r.Available })
		table("size_bytes", "Total table size including indexes and TOAST.", func(r postgres.PGTableSize) float64 { return float64(r.TotalBytes) })
		table("heap_bytes", "Table heap size.", func(r postgres.PGTableSize) float64 { return float64(r.HeapBytes) })
		table("index_bytes", "Combined table index size.", func(r postgres.PGTableSize) float64 { return float64(r.IndexesBytes) })
		table("toast_bytes", "Table TOAST size.", func(r postgres.PGTableSize) float64 { return float64(r.ToastBytes) })
		table("estimated_rows", "Estimated table rows.", func(r postgres.PGTableSize) float64 { return float64(r.RowEstimate) })
		table("leaves", "Leaf relations in the logical table.", func(r postgres.PGTableSize) float64 { return float64(r.LeafCount) })
	case postgres.PGVacuum:
		gauge("database_xid_age", "Age of the database frozen transaction ID.", float64(s.DatabaseXidAge))
		if s.WraparoundLimit > 0 {
			gauge("xid_wraparound_limit", "Transaction ID wraparound limit.", float64(s.WraparoundLimit))
		}
		table := pgTableGauges(w, s.Tables, func(r postgres.PGVacuumRow) (string, bool) { return r.TableName, r.Available })
		table("live_tuples", "Estimated live tuples.", func(r postgres.PGVacuumRow) float64 { return float64(r.LiveTuples) })
		table("dead_tuples", "Estimated dead tuples.", func(r postgres.PGVacuumRow) float64 { return float64(r.DeadTuples) })
		table("dead_tuple_ratio", "Estimated fraction of dead tuples.", func(r postgres.PGVacuumRow) float64 { return r.DeadTupleRatio })
		table("xid_age", "Oldest frozen transaction ID age.", func(r postgres.PGVacuumRow) float64 { return float64(r.XidAge) })
		table("last_vacuum_timestamp_seconds", "Last manual vacuum time.", func(r postgres.PGVacuumRow) float64 { return float64(r.LastVacuum.Unix()) })
		table("last_autovacuum_timestamp_seconds", "Last automatic vacuum time.", func(r postgres.PGVacuumRow) float64 { return float64(r.LastAutoVacuum.Unix()) })
		table("last_analyze_timestamp_seconds", "Last manual analyze time.", func(r postgres.PGVacuumRow) float64 { return float64(r.LastAnalyze.Unix()) })
		table("last_autoanalyze_timestamp_seconds", "Last automatic analyze time.", func(r postgres.PGVacuumRow) float64 { return float64(r.LastAutoAnalyze.Unix()) })
	case []postgres.PGTableBloat:
		table := pgTableGauges(w, s, func(r postgres.PGTableBloat) (string, bool) { return r.TableName, r.Available })
		table("bloat_ratio", "Estimated reclaimable fraction of table size.", func(r postgres.PGTableBloat) float64 { return r.BloatRatio })
		table("reclaimable_bytes", "Estimated reclaimable table bytes.", func(r postgres.PGTableBloat) float64 { return float64(r.ReclaimableBytes) })
		table("bloat_sampled_leaves", "Leaves sampled for table bloat.", func(r postgres.PGTableBloat) float64 { return float64(r.SampledLeafCount) })
	case postgres.PGIndexes:
		if len(s.Indexes) == 0 {
			return
		}
		var invalid int
		for _, index := range s.Indexes {
			if !index.IsValid {
				invalid++
			}
		}
		gauge("indexes", "Physical indexes in the public schema.", float64(len(s.Indexes)))
		gauge("invalid_indexes", "Invalid physical indexes in the public schema.", float64(invalid))
	case postgres.PGSlowQueries:
		// Settings are sampled independently of statement tracking.
		if s.WorkMemBytes > 0 {
			gauge("work_mem_bytes", "Configured work memory per operation.", float64(s.WorkMemBytes))
		}
		if s.SharedBuffersBytes > 0 {
			gauge("shared_buffers_bytes", "Configured shared buffer size.", float64(s.SharedBuffersBytes))
		}
	case postgres.PGBGWriterWAL:
		counter("checkpoints_timed", "Scheduled checkpoints.", float64(s.CheckpointsTimed))
		counter("checkpoints_requested", "Requested checkpoints.", float64(s.CheckpointsReq))
		counter("checkpoint_write_seconds", "Time writing checkpoint buffers.", s.CheckpointWriteTimeMs/1000)
		counter("checkpoint_sync_seconds", "Time syncing checkpoints.", s.CheckpointSyncTimeMs/1000)
		counter("buffers_checkpoint", "Buffers written at checkpoints.", float64(s.BuffersCheckpoint))
		counter("buffers_clean", "Buffers written by the background writer.", float64(s.BuffersClean))
		counter("maxwritten_clean", "Background writer stops at the buffer limit.", float64(s.MaxwrittenClean))
		counter("buffers_allocated", "Buffers allocated.", float64(s.BuffersAlloc))
		// Versions without backend or WAL I/O statistics leave these at zero.
		if s.BuffersBackend > 0 || s.BuffersBackendFsync > 0 {
			counter("buffers_backend", "Buffers written by backends.", float64(s.BuffersBackend))
			counter("buffers_backend_fsync", "Backend fsync calls.", float64(s.BuffersBackendFsync))
		}
		counter("wal_records", "WAL records generated.", float64(s.WalRecords))
		counter("wal_full_page_images", "Full page images written to WAL.", float64(s.WalFpi))
		counter("wal_bytes", "WAL bytes generated.", float64(s.WalBytes))
		counter("wal_buffers_full", "WAL writes caused by full buffers.", float64(s.WalBuffersFull))
		if s.WalWrite > 0 || s.WalSync > 0 || s.WalWriteTimeMs > 0 || s.WalSyncTimeMs > 0 {
			counter("wal_writes", "WAL writes.", float64(s.WalWrite))
			counter("wal_syncs", "WAL syncs.", float64(s.WalSync))
			counter("wal_write_seconds", "Time writing WAL.", s.WalWriteTimeMs/1000)
			counter("wal_sync_seconds", "Time syncing WAL.", s.WalSyncTimeMs/1000)
		}
	case postgres.PGIO:
		if len(s.ByBackend) == 0 {
			return
		}
		var total postgres.PGIOByBackend
		for _, r := range s.ByBackend {
			total.Reads += r.Reads
			total.Writes += r.Writes
			total.Extends += r.Extends
			total.Hits += r.Hits
			total.ReadBytes += r.ReadBytes
			total.WriteBytes += r.WriteBytes
		}
		counter("io_reads", "Relation reads across backends.", float64(total.Reads))
		counter("io_writes", "Relation writes across backends.", float64(total.Writes))
		counter("io_extends", "Relation extensions across backends.", float64(total.Extends))
		counter("io_hits", "Relation cache hits across backends.", float64(total.Hits))
		counter("io_read_bytes", "Relation bytes read across backends.", float64(total.ReadBytes))
		counter("io_write_bytes", "Relation bytes written across backends.", float64(total.WriteBytes))
	case postgres.PGReplication:
		gauge("replicas", "Connected replicas.", float64(len(s.Replicas)))
		if len(s.Replicas) == 0 {
			return
		}
		var lag postgres.PGReplica
		for _, r := range s.Replicas {
			lag.WriteLagBytes = max(lag.WriteLagBytes, r.WriteLagBytes)
			lag.FlushLagBytes = max(lag.FlushLagBytes, r.FlushLagBytes)
			lag.ReplayLagBytes = max(lag.ReplayLagBytes, r.ReplayLagBytes)
			lag.WriteLagSec = max(lag.WriteLagSec, r.WriteLagSec)
			lag.FlushLagSec = max(lag.FlushLagSec, r.FlushLagSec)
			lag.ReplayLagSec = max(lag.ReplayLagSec, r.ReplayLagSec)
		}
		gauge("replication_max_write_lag_bytes", "Maximum replica write lag in bytes.", float64(lag.WriteLagBytes))
		gauge("replication_max_flush_lag_bytes", "Maximum replica flush lag in bytes.", float64(lag.FlushLagBytes))
		gauge("replication_max_replay_lag_bytes", "Maximum replica replay lag in bytes.", float64(lag.ReplayLagBytes))
		gauge("replication_max_write_lag_seconds", "Maximum replica write lag in seconds.", lag.WriteLagSec)
		gauge("replication_max_flush_lag_seconds", "Maximum replica flush lag in seconds.", lag.FlushLagSec)
		gauge("replication_max_replay_lag_seconds", "Maximum replica replay lag in seconds.", lag.ReplayLagSec)
	case postgres.PGHost:
		if !s.Available {
			return
		}
		cpu := func(mode string, pct float64) {
			if pct >= 0 && pct <= 100 {
				w.sample(pct/100, "mode", mode)
			}
		}
		w.family("postgres_host_cpu_ratio", "Host CPU time fraction by mode.", "gauge")
		cpu("user", s.CPU.UsrPct)
		cpu("system", s.CPU.SysPct)
		cpu("idle", s.CPU.IdlePct)
		cpu("iowait", s.CPU.IOWaitPct)
		gauge("host_load1", "One minute load average.", s.LoadAvg1)
		gauge("host_load5", "Five minute load average.", s.LoadAvg5)
		gauge("host_load15", "Fifteen minute load average.", s.LoadAvg15)
		gauge("host_memory_total_bytes", "Total host memory.", float64(s.Memory.TotalBytes))
		gauge("host_memory_used_bytes", "Used host memory.", float64(s.Memory.UsedBytes))
		gauge("host_memory_free_bytes", "Free host memory.", float64(s.Memory.FreeBytes))
		gauge("host_memory_buffers_bytes", "Host buffer memory.", float64(s.Memory.BuffersBytes))
		gauge("host_memory_cached_bytes", "Host cache memory.", float64(s.Memory.CachedBytes))
		gauge("host_swap_total_bytes", "Total host swap.", float64(s.Memory.SwapTotalBytes))
		gauge("host_swap_used_bytes", "Used host swap.", float64(s.Memory.SwapUsedBytes))
		// Export cumulative counters, not collector-computed rates.
		counter("host_disk_read_bytes", "Host disk bytes read.", float64(s.Disk.ReadSectors)*512)
		counter("host_disk_written_bytes", "Host disk bytes written.", float64(s.Disk.WriteSectors)*512)
		counter("host_disk_reads", "Host disk read operations.", float64(s.Disk.ReadOps))
		counter("host_disk_writes", "Host disk write operations.", float64(s.Disk.WriteOps))
		counter("host_network_receive_bytes", "Host network bytes received.", float64(s.Network.RXBytes))
		counter("host_network_transmit_bytes", "Host network bytes sent.", float64(s.Network.TXBytes))
		counter("host_network_receive_packets", "Host network packets received.", float64(s.Network.RXPackets))
		counter("host_network_transmit_packets", "Host network packets sent.", float64(s.Network.TXPackets))
	case postgres.PGFeatures:
		if s.ServerVersionNum > 0 {
			gauge("server_version_num", "Numeric PostgreSQL server version.", float64(s.ServerVersionNum))
		}
		w.family("postgres_feature_available", "Whether a PostgreSQL capability is available.", "gauge")
		feature := func(name string, enabled bool) {
			w.sample(boolFloat(enabled), "feature", name)
		}
		feature("pg_stat_statements", s.HasPgStatStatements)
		feature("pg_stat_io", s.HasPgStatIO)
		feature("pg_stat_checkpointer", s.HasPgStatCheckpoint)
		feature("pgstattuple", s.HasPgstattuple)
		feature("pgstatindex", s.HasPgstatindex)
		feature("pgstattuple_approx", s.HasPgstattupleApprox)
		feature("system_stats", s.HasSystemStats)
		feature("pg_repack", s.HasPgRepack)
		feature("pg_read_all_stats", s.HasReadAllStats)
	}
}

// pgTableGauges selects one available row per logical table, then emits each
// family in full before starting the next. Never publish catalog names verbatim.
func pgTableGauges[T any](w *metricWriter, rows []T, identify func(T) (string, bool)) func(string, string, func(T) float64) {
	tables := [...]string{"kv_events", "kv_latest", "kv_leases", "kv_key_leases", "kv_compaction", "cluster_metadata", "revision_watermark", "cluster_leader", "watch_registry_ack"}
	var selected [len(tables)]*T
	for i := range rows {
		name, ok := identify(rows[i])
		if j := slices.Index(tables[:], name); ok && j >= 0 && selected[j] == nil {
			selected[j] = &rows[i]
		}
	}
	return func(name, help string, value func(T) float64) {
		started := false
		for i, row := range selected {
			if row == nil {
				continue
			}
			v := value(*row)
			if v < 0 || math.IsNaN(v) || math.IsInf(v, 1) || ((name == "dead_tuple_ratio" || name == "bloat_ratio") && v > 1) {
				continue
			}
			if !started {
				w.family("postgres_table_"+name, help, "gauge")
				started = true
			}
			w.sample(v, "table", tables[i])
		}
	}
}
