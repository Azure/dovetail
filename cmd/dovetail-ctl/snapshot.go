// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package main

import (
	"context"
	"fmt"
	"time"

	"github.com/Azure/dovetail/backend/postgres"
	"github.com/Azure/dovetail/pkg/snapshot"

	"github.com/spf13/cobra"
)

// NewSnapshotCommand creates the snapshot management command
func NewSnapshotCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "snapshot",
		Short: "Snapshot management commands",
		Long:  "Commands for managing etcd-compatible snapshots (restore, status)",
	}

	cmd.AddCommand(NewSnapshotRestoreCommand())
	cmd.AddCommand(NewSnapshotStatusCommand())

	return cmd
}

// NewSnapshotRestoreCommand creates the snapshot restore command
func NewSnapshotRestoreCommand() *cobra.Command {
	var (
		dsn   string
		force bool
	)

	cmd := &cobra.Command{
		Use:   "restore <snapshot-file>",
		Short: "Restore an etcd snapshot into dovetail",
		Long: `Restore an etcd-compatible bbolt snapshot file into dovetail's PostgreSQL backend.

This command reads a bbolt snapshot file (created by etcdctl snapshot save) and
imports all keys, values, and leases into the PostgreSQL database.

By default, the restore will fail if the database contains existing data.
Use --force to clear existing data before restoring.

Examples:
  # Restore to an empty database
  dovetail-ctl snapshot restore snapshot.db --dsn="postgres://user:pass@host/db"

  # Force restore (clears existing data)
  dovetail-ctl snapshot restore snapshot.db --dsn="postgres://user:pass@host/db" --force`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			snapshotPath := args[0]
			return runSnapshotRestore(snapshotPath, dsn, force)
		},
	}

	cmd.Flags().StringVar(&dsn, "dsn", "", "PostgreSQL connection string (required)")
	cmd.Flags().BoolVar(&force, "force", false, "Clear existing data before restore")
	cmd.MarkFlagRequired("dsn")

	return cmd
}

// NewSnapshotStatusCommand creates the snapshot status command
func NewSnapshotStatusCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "status <snapshot-file>",
		Short: "Display the status of an etcd snapshot file",
		Long: `Display information about an etcd-compatible bbolt snapshot file.

This shows the number of keys, leases, revision range, and metadata
contained in the snapshot.

Examples:
  dovetail-ctl snapshot status snapshot.db`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			snapshotPath := args[0]
			return runSnapshotStatus(snapshotPath)
		},
	}

	return cmd
}

func runSnapshotRestore(snapshotPath, dsn string, force bool) error {
	fmt.Printf("Restoring snapshot from: %s\n", snapshotPath)

	// Create a PostgreSQL connection pool
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	// Create backend with minimal pool config for restore
	backend, err := postgres.NewBackend(dsn, postgres.PoolConfig{
		WriteMaxConns: 4,
		WriteMinConns: 2,
		ReadMaxConns:  4,
		ReadMinConns:  2,
	})
	if err != nil {
		return fmt.Errorf("failed to connect to database: %w", err)
	}
	defer backend.Close()

	// Create restorer
	opts := snapshot.RestoreOptions{
		Force: force,
	}
	restorer := snapshot.NewRestorer(backend.GetPool(), opts)

	// Run the restore
	startTime := time.Now()
	if err := restorer.Restore(ctx, snapshotPath); err != nil {
		return fmt.Errorf("restore failed: %w", err)
	}

	fmt.Printf("Restore completed in %v\n", time.Since(startTime))
	return nil
}

func runSnapshotStatus(snapshotPath string) error {
	reader, err := snapshot.NewReader(snapshotPath)
	if err != nil {
		return fmt.Errorf("failed to open snapshot: %w", err)
	}
	defer reader.Close()

	// Get counts
	keyCount, err := reader.GetKeyCount()
	if err != nil {
		return fmt.Errorf("failed to get key count: %w", err)
	}

	leaseCount, err := reader.GetLeaseCount()
	if err != nil {
		return fmt.Errorf("failed to get lease count: %w", err)
	}

	// Get revision range
	minRev, err := reader.GetMinRevision()
	if err != nil {
		return fmt.Errorf("failed to get min revision: %w", err)
	}

	maxRev, err := reader.GetMaxRevision()
	if err != nil {
		return fmt.Errorf("failed to get max revision: %w", err)
	}

	// Get metadata
	meta, err := reader.GetMetadata()
	if err != nil {
		return fmt.Errorf("failed to get metadata: %w", err)
	}

	// Display status
	fmt.Printf("Snapshot: %s\n", snapshotPath)
	fmt.Printf("  Keys:              %d\n", keyCount)
	fmt.Printf("  Leases:            %d\n", leaseCount)
	fmt.Printf("  Min revision:      %d\n", minRev)
	fmt.Printf("  Max revision:      %d\n", maxRev)
	fmt.Printf("  Consistent index:  %d\n", meta.ConsistentIndex)
	fmt.Printf("  Compacted rev:     %d\n", meta.FinishedCompactRev)
	fmt.Printf("  Term:              %d\n", meta.Term)

	return nil
}
