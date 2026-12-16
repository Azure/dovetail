// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"math"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend/postgres"
)

func TestRenderPostgres(t *testing.T) {
	t.Parallel()
	var w metricWriter
	for _, snapshot := range []any{
		postgres.PGOverview{DatabaseSizeBytes: 42, Deadlocks: 2, XactCommit: 7, CacheHitRatio: .75},
		postgres.PGLocks{Deadlocks: 3, LongestWait: 1500 * time.Millisecond, BlockedQuerySample: "private SQL"},
		postgres.PGSizes{DatabaseSizeBytes: 43, Tables: []postgres.PGTableSize{
			{TableName: "kv_latest", Available: true, TotalBytes: 12},
			{TableName: "kv_latest", Available: true, TotalBytes: 13},
			{TableName: "kv_events", Available: true, TotalBytes: 14},
			{TableName: "kv_events_p01", Available: true},
			{TableName: "private", Available: true},
			{TableName: "kv_leases"},
		}},
		postgres.PGVacuum{Tables: []postgres.PGVacuumRow{{TableName: "kv_latest", Available: true, LastAnalyze: time.Unix(123, 0)}}},
		[]postgres.PGTableBloat{{TableName: "kv_latest", Available: true, BloatRatio: .25, Method: "private"}},
		postgres.PGIndexes{Indexes: []postgres.PGIndexHealth{{IndexName: "private"}}},
		postgres.PGSlowQueries{WorkMemBytes: 64, Queries: []postgres.PGSlowQuery{{QueryText: "private"}}},
		postgres.PGBGWriterWAL{WalBytes: 51, WalSyncTimeMs: 250},
		postgres.PGIO{WALBytes: 52, Deadlocks: 4, ByBackend: []postgres.PGIOByBackend{{BackendType: "private", Reads: 3}, {Reads: 5}}},
		postgres.PGReplication{Replicas: []postgres.PGReplica{{ClientAddr: "private", ReplayLagSec: 4}, {ReplayLagSec: 2}}},
		postgres.PGHost{Available: true, CPU: postgres.PGHostCPU{UsrPct: 25}, Disk: postgres.PGHostDisk{ReadSectors: 3}},
		postgres.PGFeatures{ServerVersionString: "private", HasPgStatIO: true},
	} {
		renderPostgres(&w, snapshot)
	}
	out := string(w.buf)
	for _, sample := range []string{
		"database_size_bytes 42", "deadlocks_total 2", "transactions_committed_total 7", "cache_hit_ratio 0.75",
		"longest_lock_wait_seconds 1.5", `table_last_analyze_timestamp_seconds{table="kv_latest"} 123`,
		`table_bloat_ratio{table="kv_latest"} 0.25`, "invalid_indexes 1", "work_mem_bytes 64",
		"wal_bytes_total 51", "wal_sync_seconds_total 0.25", "io_reads_total 8", "replicas 2",
		"replication_max_replay_lag_seconds 4", `host_cpu_ratio{mode="user"} 0.25`,
		"host_disk_read_bytes_total 1536", `feature_available{feature="pg_stat_io"} 1`,
	} {
		require.Contains(t, out, "\ndovetail_postgres_"+sample+"\n")
	}
	require.Contains(t, out, "# TYPE dovetail_postgres_deadlocks_total counter\n")
	require.Contains(t, out, "# TYPE dovetail_postgres_table_size_bytes gauge\n"+
		"dovetail_postgres_table_size_bytes{table=\"kv_events\"} 14\n"+
		"dovetail_postgres_table_size_bytes{table=\"kv_latest\"} 12\n")
	for _, forbidden := range []string{"private", "kv_events_p01", "kv_leases", "last_vacuum_timestamp_seconds"} {
		require.NotContains(t, out, forbidden)
	}
	seen := make(map[string]bool)
	for line := range strings.Lines(out) {
		if strings.HasPrefix(line, "dovetail_") || strings.HasPrefix(line, "# TYPE ") {
			key := line[:strings.LastIndexByte(line, ' ')]
			require.False(t, seen[key], "duplicate: %s", key)
			seen[key] = true
		}
	}
}

func TestRenderPostgresUnavailable(t *testing.T) {
	t.Parallel()
	var w metricWriter
	renderPostgres(&w, nil)
	renderPostgres(&w, postgres.PGHost{Hint: "private"})
	renderPostgres(&w, postgres.PGIO{WALBytes: 12})
	renderPostgres(&w, []postgres.PGTableBloat{{TableName: "kv_latest"}})
	require.Empty(t, w.buf)
	renderPostgres(&w, postgres.PGOverview{CacheHitRatio: math.NaN(), TempBytes: -1})
	renderPostgres(&w, postgres.PGReplication{})
	out := string(w.buf)
	require.NotContains(t, out, "cache_hit_ratio")
	require.NotContains(t, out, "temp_bytes_total")
	require.NotContains(t, out, "lag_seconds")
	require.Contains(t, out, "dovetail_postgres_replicas 0\n")
}
