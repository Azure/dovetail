// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package main

import (
	"context"
	"fmt"
	"time"

	"go.etcd.io/bbolt"
	"go.etcd.io/etcd/server/v3/lease/leasepb"

	"github.com/Azure/dovetail/backend/postgres"
	"github.com/Azure/dovetail/pkg/snapshot"

	"github.com/spf13/cobra"
)

// NewSnapshotCommand creates the snapshot management command
func NewSnapshotCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "snapshot",
		Short: "Snapshot management commands",
		Long:  "Commands for managing etcd-compatible snapshots (save, restore, status, verify)",
	}

	cmd.AddCommand(NewSnapshotRestoreCommand())
	cmd.AddCommand(NewSnapshotSaveCommand())
	cmd.AddCommand(NewSnapshotStatusCommand())
	cmd.AddCommand(NewSnapshotVerifyCommand())

	return cmd
}

// NewSnapshotRestoreCommand creates the snapshot restore command
func NewSnapshotRestoreCommand() *cobra.Command {
	var (
		dsn    string
		force  bool
		dryRun bool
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
			return runSnapshotRestore(snapshotPath, dsn, force, dryRun)
		},
	}

	cmd.Flags().StringVar(&dsn, "dsn", "", "PostgreSQL connection string (required for restore)")
	cmd.Flags().BoolVar(&force, "force", false, "Clear existing data before restore")
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "Report what would be restored without modifying the database")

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

// NewSnapshotSaveCommand creates the snapshot save command
func NewSnapshotSaveCommand() *cobra.Command {
	var dsn string

	cmd := &cobra.Command{
		Use:   "save <snapshot-file>",
		Short: "Save a snapshot from dovetail to a file",
		Long: `Export dovetail's PostgreSQL data to an etcd-compatible bbolt snapshot file.

This connects directly to the PostgreSQL database and exports all keys, values,
and leases to a bbolt file that is compatible with etcdctl snapshot restore.

Examples:
  # Save snapshot
  dovetail-ctl snapshot save snapshot.db --dsn="postgres://user:pass@host/db"`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return runSnapshotSave(args[0], dsn)
		},
	}

	cmd.Flags().StringVar(&dsn, "dsn", "", "PostgreSQL connection string (required)")
	_ = cmd.MarkFlagRequired("dsn")

	return cmd
}

// NewSnapshotVerifyCommand creates the snapshot verify command
func NewSnapshotVerifyCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "verify <snapshot-file>",
		Short: "Verify the integrity of an etcd snapshot file",
		Long: `Validate the structure and data integrity of an etcd-compatible bbolt snapshot file.

This checks that:
  - Required buckets exist (key, meta, lease)
  - All revision keys are correctly encoded
  - All key-value entries are valid protobuf
  - All lease entries are valid protobuf
  - Metadata fields are present and decodable

Examples:
  dovetail-ctl snapshot verify snapshot.db`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return runSnapshotVerify(args[0])
		},
	}

	return cmd
}

func runSnapshotSave(snapshotPath, dsn string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	// Create backend with minimal pool config for export
	be, err := postgres.NewBackend(dsn, postgres.PoolConfig{
		WriteMaxConns: 1,
		WriteMinConns: 1,
		ReadMaxConns:  4,
		ReadMinConns:  2,
	})
	if err != nil {
		return fmt.Errorf("failed to connect to database: %w", err)
	}
	defer be.Close()

	// Get a consistent snapshot
	snap, err := be.GetSnapshot(ctx)
	if err != nil {
		return fmt.Errorf("failed to create snapshot: %w", err)
	}
	defer snap.Close()

	// Verify snapshot supports export
	source, ok := snap.(snapshot.SnapshotSource)
	if !ok {
		return fmt.Errorf("backend does not support snapshot export")
	}

	// Export to bbolt file
	startTime := time.Now()
	result, err := snapshot.Export(ctx, source, snapshotPath, snapshot.ExportOptions{
		MemberID: 1,
		RaftTerm: 1,
	})
	if err != nil {
		return fmt.Errorf("export failed: %w", err)
	}

	fmt.Printf("Snapshot saved to: %s\n", snapshotPath)
	fmt.Printf("  Events:       %d\n", result.EventCount)
	fmt.Printf("  Leases:       %d\n", result.LeaseCount)
	fmt.Printf("  Min revision: %d\n", result.MinRev)
	fmt.Printf("  Max revision: %d\n", result.MaxRev)
	fmt.Printf("  Duration:     %v\n", time.Since(startTime))

	return nil
}

func runSnapshotVerify(snapshotPath string) error {
	// Open with bbolt directly for bucket-level inspection
	db, err := bbolt.Open(snapshotPath, 0600, &bbolt.Options{ReadOnly: true})
	if err != nil {
		return fmt.Errorf("failed to open snapshot file: %w", err)
	}
	defer db.Close()

	var issues []string

	// Check required buckets
	requiredBuckets := []string{snapshot.BucketKey, snapshot.BucketMeta, snapshot.BucketLease}
	err = db.View(func(tx *bbolt.Tx) error {
		for _, name := range requiredBuckets {
			if tx.Bucket([]byte(name)) == nil {
				issues = append(issues, fmt.Sprintf("missing required bucket: %s", name))
			}
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("failed to check buckets: %w", err)
	}

	// Open with reader for data validation
	reader, err := snapshot.NewReader(snapshotPath)
	if err != nil {
		return fmt.Errorf("failed to open snapshot for reading: %w", err)
	}
	defer reader.Close()

	// Validate all key entries
	var keyCount int64
	var tombstoneCount int64
	var prevRev int64
	var revisionOrderIssues int

	err = reader.ForEachKey(func(entry *snapshot.KeyValueEntry) error {
		keyCount++
		if entry.IsTombstone {
			tombstoneCount++
		}

		// Check revision ordering
		if entry.MainRev < prevRev {
			revisionOrderIssues++
		}
		prevRev = entry.MainRev
		return nil
	})
	if err != nil {
		issues = append(issues, fmt.Sprintf("key iteration error: %v", err))
	}

	if revisionOrderIssues > 0 {
		issues = append(issues, fmt.Sprintf("revision ordering issues: %d", revisionOrderIssues))
	}

	// Validate all lease entries
	var leaseCount int64
	err = reader.ForEachLease(func(lease *leasepb.Lease) error {
		leaseCount++
		return nil
	})
	if err != nil {
		issues = append(issues, fmt.Sprintf("lease iteration error: %v", err))
	}

	// Validate metadata
	meta, err := reader.GetMetadata()
	if err != nil {
		issues = append(issues, fmt.Sprintf("metadata read error: %v", err))
	}

	// Print results
	fmt.Printf("Snapshot: %s\n", snapshotPath)
	fmt.Printf("  Keys:        %d (%d tombstones)\n", keyCount, tombstoneCount)
	fmt.Printf("  Leases:      %d\n", leaseCount)
	if meta != nil {
		fmt.Printf("  Metadata:\n")
		fmt.Printf("    Consistent index:  %d\n", meta.ConsistentIndex)
		fmt.Printf("    Compacted rev:     %d\n", meta.FinishedCompactRev)
		fmt.Printf("    Term:              %d\n", meta.Term)
	}

	if len(issues) > 0 {
		fmt.Printf("\nIssues found:\n")
		for _, issue := range issues {
			fmt.Printf("  ✗ %s\n", issue)
		}
		return fmt.Errorf("verification failed: %d issue(s) found", len(issues))
	}

	fmt.Printf("\nVerification: OK\n")
	return nil
}

func runSnapshotRestore(snapshotPath, dsn string, force, dryRun bool) error {
	fmt.Printf("Restoring snapshot from: %s\n", snapshotPath)

	// Dry-run only needs the snapshot file, not a database connection
	if dryRun {
		opts := snapshot.RestoreOptions{DryRun: true}
		restorer := snapshot.NewRestorer(nil, opts)
		return restorer.Restore(context.Background(), snapshotPath)
	}

	if dsn == "" {
		return fmt.Errorf("--dsn is required for restore (omit for --dry-run)")
	}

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
		Force:  force,
		DryRun: dryRun,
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
