package main

import (
	"context"
	"fmt"

	"github.com/spf13/cobra"
)

// DBStats holds comprehensive database statistics
type DBStats struct {
	ClusterID         uint64           `json:"cluster_id"`
	KeyCount          int64            `json:"key_count"`
	TombstoneCount    int64            `json:"tombstone_count"`
	EventCount        int64            `json:"event_count"`
	MinRevision       int64            `json:"min_revision"`
	MaxRevision       int64            `json:"max_revision"`
	VisibleRevision   int64            `json:"visible_revision"`
	CompactedRevision int64            `json:"compacted_revision"`
	PartitionCount    int              `json:"partition_count"`
	ActiveLeaseCount  int64            `json:"active_lease_count"`
	TotalLeaseCount   int64            `json:"total_lease_count"`
	TableSizes        map[string]int64 `json:"table_sizes"`
}

// DBInfo holds cluster identity information
type DBInfo struct {
	ClusterID        uint64 `json:"cluster_id"`
	RevisionSequence int64  `json:"revision_sequence"`
	VisibleRevision  int64  `json:"visible_revision"`
}

// NewDBStatsCommand creates the db stats command
func NewDBStatsCommand() *cobra.Command {
	var flags dbFlags

	cmd := &cobra.Command{
		Use:   "stats",
		Short: "Show comprehensive database statistics",
		Long: `Display overall database statistics including:
- Cluster identity
- Key counts (live and tombstones)
- Event count and revision range
- Table sizes
- Partition count
- Active leases

Examples:
  dovetail-ctl db stats --dsn="postgres://user:pass@host/db"
  dovetail-ctl db stats --dsn="postgres://user:pass@host/db" --json`,
		RunE: func(cmd *cobra.Command, args []string) error {
			return runDBStats(flags)
		},
	}

	addCommonFlags(cmd, &flags)
	return cmd
}

// NewDBInfoCommand creates the db info command
func NewDBInfoCommand() *cobra.Command {
	var flags dbFlags

	cmd := &cobra.Command{
		Use:   "info",
		Short: "Show cluster metadata and identity",
		Long: `Display cluster identity information:
- Cluster ID
- Revision sequence position
- Visible revision watermark

Examples:
  dovetail-ctl db info --dsn="postgres://user:pass@host/db"`,
		RunE: func(cmd *cobra.Command, args []string) error {
			return runDBInfo(flags)
		},
	}

	addCommonFlags(cmd, &flags)
	return cmd
}

func runDBStats(flags dbFlags) error {
	ctx, cancel := context.WithTimeout(context.Background(), flags.timeout)
	defer cancel()

	backend, err := connectDB(ctx, flags.dsn)
	if err != nil {
		return err
	}
	defer backend.Close()

	pool := backend.GetPool()
	stats := DBStats{
		ClusterID:  backend.GetClusterID(),
		TableSizes: make(map[string]int64),
	}

	// Get key counts (live vs tombstones)
	err = pool.QueryRow(ctx, `
		SELECT
			COUNT(*) FILTER (WHERE event_type = 0),
			COUNT(*) FILTER (WHERE event_type = 1)
		FROM kv_latest
	`).Scan(&stats.KeyCount, &stats.TombstoneCount)
	if err != nil {
		return fmt.Errorf("failed to get key counts: %w", err)
	}

	// Get event count
	err = pool.QueryRow(ctx, `SELECT COUNT(*) FROM kv_events`).Scan(&stats.EventCount)
	if err != nil {
		return fmt.Errorf("failed to get event count: %w", err)
	}

	// Get revision range
	err = pool.QueryRow(ctx, `
		SELECT COALESCE(MIN(revision), 0), COALESCE(MAX(revision), 0) FROM kv_events
	`).Scan(&stats.MinRevision, &stats.MaxRevision)
	if err != nil {
		return fmt.Errorf("failed to get revision range: %w", err)
	}

	// Get visible revision
	err = pool.QueryRow(ctx, `
		SELECT COALESCE(visible_revision, 0) FROM revision_watermark WHERE id = true
	`).Scan(&stats.VisibleRevision)
	if err != nil {
		return fmt.Errorf("failed to get visible revision: %w", err)
	}

	// Get compaction state
	stats.CompactedRevision, err = backend.GetCompactedRevision(ctx)
	if err != nil {
		return fmt.Errorf("failed to get compaction state: %w", err)
	}

	// Get partition count
	partitions, err := backend.GetPartitions(ctx)
	if err != nil {
		return fmt.Errorf("failed to get partitions: %w", err)
	}
	stats.PartitionCount = len(partitions)

	// Get lease counts
	err = pool.QueryRow(ctx, `
		SELECT
			COUNT(*) FILTER (WHERE expires_at > now()),
			COUNT(*)
		FROM kv_leases
	`).Scan(&stats.ActiveLeaseCount, &stats.TotalLeaseCount)
	if err != nil {
		return fmt.Errorf("failed to get lease counts: %w", err)
	}

	// Get table sizes
	tables := []string{"kv_events", "kv_latest", "kv_leases", "kv_key_leases", "kv_watch_index", "kv_watch_registry"}
	for _, table := range tables {
		var size int64
		err = pool.QueryRow(ctx, fmt.Sprintf(`SELECT pg_total_relation_size('%s')`, table)).Scan(&size)
		if err == nil {
			stats.TableSizes[table] = size
		}
	}

	outputResult(flags.jsonOut, stats, func() {
		fmt.Printf("Database Statistics\n")
		fmt.Printf("===================\n")
		fmt.Printf("Cluster ID:          %d\n", stats.ClusterID)
		fmt.Printf("\nKeys:\n")
		fmt.Printf("  Live keys:         %d\n", stats.KeyCount)
		fmt.Printf("  Tombstones:        %d\n", stats.TombstoneCount)
		fmt.Printf("\nEvents:\n")
		fmt.Printf("  Total events:      %d\n", stats.EventCount)
		fmt.Printf("  Min revision:      %d\n", stats.MinRevision)
		fmt.Printf("  Max revision:      %d\n", stats.MaxRevision)
		fmt.Printf("  Visible revision:  %d\n", stats.VisibleRevision)
		fmt.Printf("\nCompaction:\n")
		fmt.Printf("  Compacted rev:     %d\n", stats.CompactedRevision)
		fmt.Printf("  Compacted:         %d\n", stats.CompactedRevision)
		fmt.Printf("\nPartitions:          %d\n", stats.PartitionCount)
		fmt.Printf("\nLeases:\n")
		fmt.Printf("  Active:            %d\n", stats.ActiveLeaseCount)
		fmt.Printf("  Total:             %d\n", stats.TotalLeaseCount)
		fmt.Printf("\nTable Sizes:\n")
		for table, size := range stats.TableSizes {
			fmt.Printf("  %-18s %s\n", table+":", formatBytes(size))
		}
	})

	return nil
}

func runDBInfo(flags dbFlags) error {
	ctx, cancel := context.WithTimeout(context.Background(), flags.timeout)
	defer cancel()

	backend, err := connectDB(ctx, flags.dsn)
	if err != nil {
		return err
	}
	defer backend.Close()

	pool := backend.GetPool()
	info := DBInfo{
		ClusterID: backend.GetClusterID(),
	}

	// Get revision sequence position
	err = pool.QueryRow(ctx, `
		SELECT last_value FROM revision_seq
	`).Scan(&info.RevisionSequence)
	if err != nil {
		return fmt.Errorf("failed to get revision sequence: %w", err)
	}

	// Get visible revision
	err = pool.QueryRow(ctx, `
		SELECT COALESCE(visible_revision, 0) FROM revision_watermark WHERE id = true
	`).Scan(&info.VisibleRevision)
	if err != nil {
		return fmt.Errorf("failed to get visible revision: %w", err)
	}

	outputResult(flags.jsonOut, info, func() {
		fmt.Printf("Cluster Information\n")
		fmt.Printf("===================\n")
		fmt.Printf("Cluster ID:          %d\n", info.ClusterID)
		fmt.Printf("Revision sequence:   %d\n", info.RevisionSequence)
		fmt.Printf("Visible revision:    %d\n", info.VisibleRevision)
	})

	return nil
}
