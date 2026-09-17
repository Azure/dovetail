// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	backendapi "github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/backend/postgres"
	"github.com/jackc/pgx/v5"

	"github.com/spf13/cobra"
)

// ResetResult holds reset operation result
type ResetResult struct {
	Success   bool   `json:"success"`
	ClusterID uint64 `json:"cluster_id"`
	Message   string `json:"message"`
}

// NewDBResetCommand creates the db reset command
func NewDBResetCommand() *cobra.Command {
	var flags dbFlags
	var force bool
	var confirmOffline, dryRun bool
	var confirmClusterID uint64

	cmd := &cobra.Command{
		Use:   "reset",
		Short: "Reset database to empty state (DANGEROUS)",
		Long: `Reset the database to a clean empty state.

WARNING: This is a DESTRUCTIVE operation that will:
- Delete ALL keys and events
- Delete ALL leases
- Preserve monotonic revision fencing history on initialized databases
- Preserve the cluster ID

This operation requires both --force AND --confirm-cluster-id flags.
ALL dovetail processes and other database writers must be stopped before running
this command. Fenced databases also require --confirm-offline, an operator
attestation rather than an automated proof of quiescence.

Examples:
  # First, get the cluster ID
  dovetail-ctl db info --dsn="..."

  # Then reset with confirmation
  dovetail-ctl db reset --dsn="..." --force --confirm-cluster-id=1234567890`,
		RunE: func(cmd *cobra.Command, args []string) error {
			if !force {
				return errors.New("--force flag is required for database reset")
			}
			if confirmClusterID == 0 {
				return errors.New("--confirm-cluster-id flag is required for database reset")
			}
			if dryRun {
				cmd.Println("Dry-run: no connection or data changes.")
				return nil
			}
			return runDBReset(flags, confirmClusterID, confirmOffline)
		},
	}

	addCommonFlags(cmd, &flags)
	cmd.Flags().BoolVar(&force, "force", false, "Required flag to confirm destructive operation")
	cmd.Flags().BoolVar(&confirmOffline, "confirm-offline", false, "Attest all processes and writers are stopped (required for fenced databases)")
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "Report intent without connecting or changing data")
	cmd.Flags().Uint64Var(&confirmClusterID, "confirm-cluster-id", 0, "Cluster ID to confirm reset (required)")

	return cmd
}

func runDBReset(flags dbFlags, confirmClusterID uint64, confirmOffline bool) error {
	ctx, cancel := context.WithTimeout(context.Background(), flags.timeout)
	defer cancel()

	backend, err := connectDB(ctx, flags.dsn)
	if err != nil {
		return err
	}
	defer backend.Close()

	// Verify cluster ID matches
	actualClusterID := backend.GetClusterID()
	if actualClusterID != confirmClusterID {
		return fmt.Errorf("cluster ID mismatch: expected %d, got %d", confirmClusterID, actualClusterID)
	}

	pool := backend.GetPool()
	state, err := backend.RevisionManager().LoadRevisionState(ctx)
	if err != nil {
		return err
	}
	if state.Active {
		if !confirmOffline {
			return backendapi.ErrRevisionOfflineRequired
		}
		manager := backend.RevisionManager().(*postgres.RevisionCoordinator)
		if err := manager.RunOfflineRevisionMaintenance(ctx, true, func(tx pgx.Tx) (int64, error) {
			_, err := tx.Exec(ctx, `TRUNCATE kv_key_leases,kv_leases,kv_latest,kv_watch_index,kv_watch_sequences,kv_watch_registry,kv_events,watch_registry_ack`)
			if err != nil {
				return 0, err
			}
			_, err = tx.Exec(ctx, `UPDATE kv_compaction SET compacted_revision=0,updated_at=now() WHERE id=1`)
			return state.ReservedThrough, err
		}); err != nil {
			return err
		}
		fmt.Println("Database reset complete. Cluster ID and monotonic revision floor preserved; admission remains closed until fenced startup.")
		return nil
	}

	// Warning and countdown
	fmt.Printf("\n")
	fmt.Printf("╔════════════════════════════════════════════════════════════╗\n")
	fmt.Printf("║                        WARNING                             ║\n")
	fmt.Printf("╠════════════════════════════════════════════════════════════╣\n")
	fmt.Printf("║  This will DELETE ALL DATA from the database!              ║\n")
	fmt.Printf("║                                                            ║\n")
	fmt.Printf("║  Cluster ID: %-45d ║\n", actualClusterID)
	fmt.Printf("╚════════════════════════════════════════════════════════════╝\n")
	fmt.Printf("\n")
	fmt.Printf("Starting in 5 seconds (Ctrl+C to abort)...\n")

	for i := 5; i > 0; i-- {
		fmt.Printf("  %d...\n", i)
		time.Sleep(1 * time.Second)
	}

	fmt.Printf("\nResetting database...\n")

	// Perform reset in a transaction
	tx, err := pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("failed to begin transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	// Truncate data tables
	tables := []string{
		"kv_key_leases",
		"kv_leases",
		"kv_latest",
		"kv_watch_index",
		"kv_watch_sequences",
		"kv_watch_registry",
	}

	for _, table := range tables {
		_, err = tx.Exec(ctx, fmt.Sprintf("TRUNCATE TABLE %s", table)) //nolint:perfsprint
		if err != nil {
			fmt.Printf("  Warning: failed to truncate %s: %v\n", table, err)
		} else {
			fmt.Printf("  Truncated %s\n", table)
		}
	}

	// kv_events uses CASCADE for safety (e.g., dependent indexes)
	_, err = tx.Exec(ctx, "TRUNCATE TABLE kv_events RESTART IDENTITY CASCADE")
	if err != nil {
		return fmt.Errorf("failed to truncate kv_events: %w", err)
	}
	fmt.Printf("  Truncated kv_events\n")

	// Reset compaction metadata
	_, err = tx.Exec(ctx, `
		UPDATE kv_compaction SET compacted_revision = 0, compacted_event_id = 0, updated_at = now()
		WHERE id = 1
	`)
	if err != nil {
		return fmt.Errorf("failed to reset compaction: %w", err)
	}
	fmt.Printf("  Reset compaction metadata\n")

	// Reset revision sequence
	_, err = tx.Exec(ctx, "SELECT setval('revision_seq', 0, false)")
	if err != nil {
		return fmt.Errorf("failed to reset revision sequence: %w", err)
	}
	fmt.Printf("  Reset revision sequence\n")

	// Reset visible revision watermark
	_, err = tx.Exec(ctx, `
		UPDATE revision_watermark SET visible_revision = 0, updated_at = now()
		WHERE id = true
	`)
	if err != nil {
		return fmt.Errorf("failed to reset watermark: %w", err)
	}
	fmt.Printf("  Reset revision watermark\n")

	// Drop all dovetail sequences
	_, err = tx.Exec(ctx, `
		DO $$
		DECLARE
			seq_name TEXT;
		BEGIN
			FOR seq_name IN
				SELECT sequencename FROM pg_sequences
				WHERE sequencename LIKE 'dovetail_seq_%'
			LOOP
				EXECUTE 'DROP SEQUENCE IF EXISTS ' || seq_name;
			END LOOP;
		END $$
	`)
	if err != nil {
		fmt.Printf("  Warning: failed to drop dovetail sequences: %v\n", err)
	} else {
		fmt.Printf("  Dropped dovetail sequences\n")
	}

	// Commit transaction
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("failed to commit reset: %w", err)
	}

	result := ResetResult{
		Success:   true,
		ClusterID: actualClusterID,
		Message:   "Database reset successfully",
	}

	outputResult(flags.jsonOut, result, func() {
		fmt.Printf("\n")
		fmt.Printf("Database reset complete.\n")
		fmt.Printf("Cluster ID %d preserved.\n", actualClusterID)
	})

	return nil
}
