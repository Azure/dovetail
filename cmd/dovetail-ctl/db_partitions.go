package main

import (
	"context"
	"fmt"

	"github.com/spf13/cobra"
)

// PartitionInfo holds partition information
type PartitionInfo struct {
	Name         string `json:"name"`
	MinRevision  int64  `json:"min_revision"`
	MaxRevision  int64  `json:"max_revision"`
	Size         int64  `json:"size"`
	RowCount     int64  `json:"row_count"`
	Unreferenced bool   `json:"unreferenced"`
}

// PartitionListResult holds the list of partitions
type PartitionListResult struct {
	Partitions []PartitionInfo `json:"partitions"`
	Count      int             `json:"count"`
	TotalSize  int64           `json:"total_size"`
}

// PartitionStatusResult holds partition health status
type PartitionStatusResult struct {
	Healthy                bool     `json:"healthy"`
	PartitionCount         int      `json:"partition_count"`
	MetadataSynced         bool     `json:"metadata_synced"`
	GapsDetected           bool     `json:"gaps_detected"`
	Gaps                   []string `json:"gaps,omitempty"`
	UnreferencedCount      int      `json:"unreferenced_count"`
	UnreferencedPartitions []string `json:"unreferenced_partitions,omitempty"`
}

// NewDBPartitionsCommand creates the db partitions command
func NewDBPartitionsCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "partitions",
		Short: "Partition inspection commands",
		Long:  "Commands for inspecting kv_events table partitions",
	}

	cmd.AddCommand(NewDBPartitionsListCommand())
	cmd.AddCommand(NewDBPartitionsStatusCommand())

	return cmd
}

// NewDBPartitionsListCommand creates the db partitions list command
func NewDBPartitionsListCommand() *cobra.Command {
	var flags dbFlags

	cmd := &cobra.Command{
		Use:   "list",
		Short: "List partitions with sizes",
		Long: `List all kv_events partitions with their boundaries, sizes, and reference status.

Examples:
  dovetail-ctl db partitions list --dsn="..."`,
		RunE: func(cmd *cobra.Command, args []string) error {
			return runPartitionsList(flags)
		},
	}

	addCommonFlags(cmd, &flags)
	return cmd
}

// NewDBPartitionsStatusCommand creates the db partitions status command
func NewDBPartitionsStatusCommand() *cobra.Command {
	var flags dbFlags

	cmd := &cobra.Command{
		Use:   "status",
		Short: "Check partition health",
		Long: `Check partition health including:
- Gap detection between partitions
- Metadata synchronization status
- Unreferenced partitions (safe to drop)

Examples:
  dovetail-ctl db partitions status --dsn="..."`,
		RunE: func(cmd *cobra.Command, args []string) error {
			return runPartitionsStatus(flags)
		},
	}

	addCommonFlags(cmd, &flags)
	return cmd
}

func runPartitionsList(flags dbFlags) error {
	ctx, cancel := context.WithTimeout(context.Background(), flags.timeout)
	defer cancel()

	backend, err := connectDB(ctx, flags.dsn)
	if err != nil {
		return err
	}
	defer backend.Close()

	pool := backend.GetPool()

	// Get actual partition boundaries from PostgreSQL system catalog
	partitions, err := backend.GetActualPartitionBoundaries(ctx)
	if err != nil {
		return fmt.Errorf("failed to get partitions: %w", err)
	}

	result := PartitionListResult{
		Partitions: make([]PartitionInfo, 0, len(partitions)),
	}

	for _, p := range partitions {
		info := PartitionInfo{
			Name:        p.Name,
			MinRevision: p.MinRevision,
			MaxRevision: p.MaxRevision,
		}

		// Get partition size
		err = pool.QueryRow(ctx, fmt.Sprintf(`SELECT pg_total_relation_size('%s')`, p.Name)).Scan(&info.Size)
		if err != nil {
			// Partition might not exist, skip size
			info.Size = 0
		}

		// Get row count (estimated for performance)
		err = pool.QueryRow(ctx, fmt.Sprintf(`
			SELECT reltuples::bigint FROM pg_class WHERE relname = '%s'
		`, p.Name)).Scan(&info.RowCount)
		if err != nil {
			info.RowCount = 0
		}

		// Check if unreferenced
		info.Unreferenced, err = backend.IsPartitionUnreferenced(ctx, p.MinRevision, p.MaxRevision)
		if err != nil {
			info.Unreferenced = false
		}

		result.Partitions = append(result.Partitions, info)
		result.TotalSize += info.Size
	}
	result.Count = len(result.Partitions)

	outputResult(flags.jsonOut, result, func() {
		fmt.Printf("Partitions (%d)\n", result.Count)
		fmt.Printf("===============\n")
		fmt.Printf("%-25s %15s %15s %12s %10s %s\n", "Name", "Min Rev", "Max Rev", "Size", "Rows", "Status")
		fmt.Printf("%-25s %15s %15s %12s %10s %s\n", "----", "-------", "-------", "----", "----", "------")
		for _, p := range result.Partitions {
			status := "active"
			if p.Unreferenced {
				status = "unreferenced"
			}
			fmt.Printf("%-25s %15d %15d %12s %10d %s\n",
				p.Name, p.MinRevision, p.MaxRevision, formatBytes(p.Size), p.RowCount, status)
		}
		fmt.Printf("\nTotal size: %s\n", formatBytes(result.TotalSize))
	})

	return nil
}

func runPartitionsStatus(flags dbFlags) error {
	ctx, cancel := context.WithTimeout(context.Background(), flags.timeout)
	defer cancel()

	backend, err := connectDB(ctx, flags.dsn)
	if err != nil {
		return err
	}
	defer backend.Close()

	// Get actual partitions
	actualPartitions, err := backend.GetActualPartitionBoundaries(ctx)
	if err != nil {
		return fmt.Errorf("failed to get actual partitions: %w", err)
	}

	// Get metadata partitions
	metadataPartitions, err := backend.GetPartitions(ctx)
	if err != nil {
		return fmt.Errorf("failed to get metadata partitions: %w", err)
	}

	result := PartitionStatusResult{
		Healthy:        true,
		PartitionCount: len(actualPartitions),
		MetadataSynced: len(actualPartitions) == len(metadataPartitions),
	}

	// Check for metadata sync
	if !result.MetadataSynced {
		result.Healthy = false
	}

	// Check for gaps
	for i := 1; i < len(actualPartitions); i++ {
		expectedMin := actualPartitions[i-1].MaxRevision + 1
		if actualPartitions[i].MinRevision != expectedMin {
			result.GapsDetected = true
			result.Healthy = false
			gap := fmt.Sprintf("gap from revision %d to %d (between %s and %s)",
				expectedMin, actualPartitions[i].MinRevision-1,
				actualPartitions[i-1].Name, actualPartitions[i].Name)
			result.Gaps = append(result.Gaps, gap)
		}
	}

	// Check for unreferenced partitions
	for _, p := range actualPartitions {
		unreferenced, err := backend.IsPartitionUnreferenced(ctx, p.MinRevision, p.MaxRevision)
		if err != nil {
			continue
		}
		if unreferenced {
			result.UnreferencedCount++
			result.UnreferencedPartitions = append(result.UnreferencedPartitions, p.Name)
		}
	}

	outputResult(flags.jsonOut, result, func() {
		fmt.Printf("Partition Status\n")
		fmt.Printf("================\n")
		healthStr := "HEALTHY"
		if !result.Healthy {
			healthStr = "UNHEALTHY"
		}
		fmt.Printf("Status:           %s\n", healthStr)
		fmt.Printf("Partition count:  %d\n", result.PartitionCount)

		syncStr := "yes"
		if !result.MetadataSynced {
			syncStr = "NO (run server with DOVETAIL_SYNC_PARTITIONS=1 to fix)"
		}
		fmt.Printf("Metadata synced:  %s\n", syncStr)

		gapsStr := "none"
		if result.GapsDetected {
			gapsStr = fmt.Sprintf("DETECTED (%d)", len(result.Gaps))
		}
		fmt.Printf("Gaps:             %s\n", gapsStr)
		for _, gap := range result.Gaps {
			fmt.Printf("  - %s\n", gap)
		}

		fmt.Printf("Unreferenced:     %d\n", result.UnreferencedCount)
		if len(result.UnreferencedPartitions) > 0 {
			fmt.Printf("  Partitions safe to drop:\n")
			for _, name := range result.UnreferencedPartitions {
				fmt.Printf("    - %s\n", name)
			}
		}
	})

	return nil
}
