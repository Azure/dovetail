package main

import (
	"context"
	"fmt"
	"time"

	"github.com/spf13/cobra"
)

// CompactionStatus holds compaction state
type CompactionStatus struct {
	CompactedRevision      int64     `json:"compacted_revision"`
	UpdatedAt              time.Time `json:"updated_at"`
	UnreferencedCount      int       `json:"unreferenced_partition_count"`
	UnreferencedPartitions []string  `json:"unreferenced_partitions,omitempty"`
	MaxRevision            int64     `json:"max_revision"`
	RevisionsToCompact     int64     `json:"revisions_to_compact"`
}

// NewDBCompactionCommand creates the db compaction command
func NewDBCompactionCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "compaction",
		Short: "Compaction inspection commands",
		Long:  "Commands for inspecting compaction state",
	}

	cmd.AddCommand(NewDBCompactionStatusCommand())

	return cmd
}

// NewDBCompactionStatusCommand creates the db compaction status command
func NewDBCompactionStatusCommand() *cobra.Command {
	var flags dbFlags

	cmd := &cobra.Command{
		Use:   "status",
		Short: "Show compaction state",
		Long: `Show current compaction state including:
- Compacted revision and event ID
- Unreferenced partitions (safe to drop)
- Events available for compaction

Examples:
  dovetail-ctl db compaction status --dsn="..."`,
		RunE: func(cmd *cobra.Command, args []string) error {
			return runCompactionStatus(flags)
		},
	}

	addCommonFlags(cmd, &flags)
	return cmd
}

func runCompactionStatus(flags dbFlags) error {
	ctx, cancel := context.WithTimeout(context.Background(), flags.timeout)
	defer cancel()

	backend, err := connectDB(ctx, flags.dsn)
	if err != nil {
		return err
	}
	defer backend.Close()

	pool := backend.GetPool()
	status := CompactionStatus{}

	// Get compaction state
	err = pool.QueryRow(ctx, `
		SELECT compacted_revision, updated_at
		FROM kv_compaction WHERE id = 1
	`).Scan(&status.CompactedRevision, &status.UpdatedAt)
	if err != nil {
		return fmt.Errorf("failed to get compaction state: %w", err)
	}

	// Get max revision
	status.MaxRevision, err = backend.GetMaxRevision(ctx)
	if err != nil {
		return fmt.Errorf("failed to get max revision: %w", err)
	}

	// Calculate revisions available for compaction
	if status.MaxRevision > status.CompactedRevision {
		status.RevisionsToCompact = status.MaxRevision - status.CompactedRevision
	}

	// Get unreferenced partitions
	partitions, err := backend.GetActualPartitionBoundaries(ctx)
	if err != nil {
		return fmt.Errorf("failed to get partitions: %w", err)
	}

	for _, p := range partitions {
		unreferenced, err := backend.IsPartitionUnreferenced(ctx, p.MinRevision, p.MaxRevision)
		if err != nil {
			continue
		}
		if unreferenced {
			status.UnreferencedCount++
			status.UnreferencedPartitions = append(status.UnreferencedPartitions, p.Name)
		}
	}

	outputResult(flags.jsonOut, status, func() {
		fmt.Printf("Compaction Status\n")
		fmt.Printf("=================\n")
		fmt.Printf("Compacted revision:  %d\n", status.CompactedRevision)
		fmt.Printf("Last updated:        %s\n", status.UpdatedAt.Format(time.RFC3339))
		fmt.Printf("\nMax revision:        %d\n", status.MaxRevision)
		fmt.Printf("Revisions to compact: %d\n", status.RevisionsToCompact)
		fmt.Printf("\nUnreferenced partitions: %d\n", status.UnreferencedCount)
		if len(status.UnreferencedPartitions) > 0 {
			fmt.Printf("  Partitions safe to drop:\n")
			for _, name := range status.UnreferencedPartitions {
				fmt.Printf("    - %s\n", name)
			}
		}
	})

	return nil
}
