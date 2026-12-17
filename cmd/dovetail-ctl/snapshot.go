// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/url"
	"os"
	"path"
	"strings"
	"time"

	"github.com/spf13/cobra"
	"go.etcd.io/bbolt"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/resolver"
	"google.golang.org/grpc/resolver/manual"

	"github.com/Azure/dovetail/backend/postgres"
	"github.com/Azure/dovetail/pkg/snapshot"
	pb "github.com/Azure/dovetail/proto"
	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
	"github.com/Azure/dovetail/proto/etcd/leasepb"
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
		dsn            string
		endpoints      []string
		force          bool
		dryRun         bool
		confirmOffline bool
		timeout        time.Duration
	)

	cmd := &cobra.Command{
		Use:   "restore <snapshot-file>",
		Short: "Restore an etcd snapshot into dovetail",
		Long: `Restore an etcd-compatible bbolt snapshot file into dovetail's PostgreSQL backend.

This command reads a bbolt snapshot file (created by etcdctl snapshot save) and
imports all keys, values, and leases into the PostgreSQL database.

Two modes are supported:
  --endpoints: Legacy gRPC restore (rejected by revision-fenced servers)
  --dsn: Offline restore; stop ALL processes and writers, then use --confirm-offline

By default, the restore will fail if the database contains existing data.
Use --force to clear existing data before restoring.

Examples:
  # Restore via gRPC to a running server
  dovetail-ctl snapshot restore snapshot.db --endpoints=localhost:3379 --force

  # Restore directly to PostgreSQL (server must be stopped)
  dovetail-ctl snapshot restore snapshot.db --dsn="postgres://user:pass@host/db" --force

  # Dry-run (no connection needed)
  dovetail-ctl snapshot restore snapshot.db --dry-run`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			snapshotPath := args[0]
			if dryRun {
				return runSnapshotRestore(snapshotPath, dsn, force, true, timeout, confirmOffline)
			}
			if len(endpoints) > 0 {
				return runSnapshotRestoreGRPC(snapshotPath, endpoints, force, timeout)
			}
			return runSnapshotRestore(snapshotPath, dsn, force, dryRun, timeout, confirmOffline)
		},
	}

	cmd.Flags().StringVar(&dsn, "dsn", "", "PostgreSQL connection string (for direct restore)")
	cmd.Flags().StringSliceVar(&endpoints, "endpoints", nil, "Dovetail server endpoints (for gRPC restore)")
	cmd.Flags().BoolVar(&force, "force", false, "Clear existing data before restore")
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "Report what would be restored without modifying the database")
	cmd.Flags().BoolVar(&confirmOffline, "confirm-offline", false, "Attest all processes and writers are stopped (required for fenced databases)")
	cmd.Flags().DurationVar(&timeout, "timeout", 5*time.Minute, "Timeout for the restore operation")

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
	var (
		dsn       string
		endpoints []string
		timeout   time.Duration
	)

	cmd := &cobra.Command{
		Use:   "save <snapshot-file>",
		Short: "Save a snapshot from dovetail to a file",
		Long: `Export dovetail's data to an etcd-compatible bbolt snapshot file.

Two modes are supported:
  --endpoints: Use the etcd Maintenance.Snapshot gRPC API (preferred, works with running server)
  --dsn: Connect directly to PostgreSQL (offline export)

Examples:
  # Save via gRPC from running server
  dovetail-ctl snapshot save snapshot.db --endpoints=localhost:3379

  # Save directly from PostgreSQL
  dovetail-ctl snapshot save snapshot.db --dsn="postgres://user:pass@host/db"`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if len(endpoints) > 0 {
				return runSnapshotSaveGRPC(args[0], endpoints, timeout)
			}
			if dsn == "" {
				return errors.New("either --endpoints or --dsn is required")
			}
			return runSnapshotSave(args[0], dsn, timeout)
		},
	}

	cmd.Flags().StringVar(&dsn, "dsn", "", "PostgreSQL connection string (for direct export)")
	cmd.Flags().StringSliceVar(&endpoints, "endpoints", nil, "Dovetail server endpoints (for gRPC export)")
	cmd.Flags().DurationVar(&timeout, "timeout", 5*time.Minute, "Timeout for the save operation")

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

// Use the local Maintenance stub: importing clientv3 here also registers a
// second copy of the etcd protobufs used by the offline snapshot reader.
func snapshotConnection(endpoints []string) (*grpc.ClientConn, error) {
	if len(endpoints) == 0 {
		return nil, errors.New("missing snapshot endpoint")
	}
	addresses := make([]resolver.Address, 0, len(endpoints))
	var secure bool
	for _, endpoint := range endpoints {
		addr := resolver.Address{Addr: endpoint, ServerName: endpoint}
		var useTLS bool
		switch {
		case strings.HasPrefix(endpoint, "unix:"), strings.HasPrefix(endpoint, "unixs:"):
			scheme, socket, _ := strings.Cut(endpoint, ":")
			useTLS = scheme == "unixs"
			socket = strings.TrimPrefix(socket, "//")
			if socket == "" {
				return nil, errors.New("missing snapshot socket path")
			}
			addr = resolver.Address{Addr: "unix:" + socket, ServerName: path.Base(socket)}
		case strings.Contains(endpoint, "://"):
			u, err := url.Parse(endpoint)
			if err != nil {
				return nil, fmt.Errorf("failed to parse snapshot endpoint: %w", err)
			}
			if (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" {
				return nil, errors.New("expected an HTTP or HTTPS snapshot endpoint with a host")
			}
			useTLS = u.Scheme == "https"
			addr = resolver.Address{Addr: u.Host, ServerName: u.Host}
		case endpoint == "":
			return nil, errors.New("empty snapshot endpoint")
		}
		if len(addresses) > 0 && secure != useTLS {
			return nil, errors.New("snapshot endpoints must use the same transport security")
		}
		secure = useTLS
		addresses = append(addresses, addr)
	}
	creds := insecure.NewCredentials()
	if secure {
		creds = credentials.NewTLS(nil)
	}
	// Let gRPC select a reachable endpoint before opening the single stream.
	r := manual.NewBuilderWithScheme("snapshot")
	r.InitialState(resolver.State{Addresses: addresses})
	return grpc.NewClient("snapshot:///dovetail", grpc.WithResolvers(r), grpc.WithTransportCredentials(creds))
}

func runSnapshotSaveGRPC(snapshotPath string, endpoints []string, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	conn, err := snapshotConnection(endpoints)
	if err != nil {
		return fmt.Errorf("failed to connect to dovetail: %w", err)
	}
	defer conn.Close()

	startTime := time.Now()

	stream, err := etcdserverpb.NewMaintenanceClient(conn).Snapshot(ctx, &etcdserverpb.SnapshotRequest{}, grpc.MaxCallRecvMsgSize(math.MaxInt32))
	if err != nil {
		return fmt.Errorf("failed to start snapshot: %w", err)
	}
	resp, err := stream.Recv()
	if err != nil {
		return fmt.Errorf("failed to read snapshot stream: %w", err)
	}

	f, err := os.Create(snapshotPath)
	if err != nil {
		return fmt.Errorf("failed to create output file: %w", err)
	}
	var totalBytes int64
	// The checksum is a separate blob following the last data chunk, so
	// RemainingBytes == 0 is not the end of the stream.
	for {
		n, err := f.Write(resp.Blob)
		if err != nil {
			_ = f.Close()
			return fmt.Errorf("failed to write snapshot file: %w", err)
		}
		totalBytes += int64(n)
		resp, err = stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			_ = f.Close()
			return fmt.Errorf("failed to read snapshot stream: %w", err)
		}
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("failed to close snapshot file: %w", err)
	}

	fmt.Printf("Snapshot saved to: %s\n", snapshotPath)
	fmt.Printf("  Size:     %d bytes\n", totalBytes)
	fmt.Printf("  Duration: %v\n", time.Since(startTime))

	return nil
}

func runSnapshotSave(snapshotPath, dsn string, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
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
	source, ok := snap.(snapshot.Source)
	if !ok {
		return errors.New("backend does not support snapshot export")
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

func runSnapshotRestoreGRPC(snapshotPath string, endpoints []string, force bool, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	// Open the snapshot file
	f, err := os.Open(snapshotPath)
	if err != nil {
		return fmt.Errorf("failed to open snapshot file: %w", err)
	}
	defer f.Close()

	stat, err := f.Stat()
	if err != nil {
		return fmt.Errorf("failed to stat snapshot file: %w", err)
	}

	fmt.Printf("Restoring snapshot: %s (%d bytes)\n", snapshotPath, stat.Size())

	// Connect to the dovetail server
	endpoint := strings.TrimPrefix(strings.TrimPrefix(endpoints[0], "http://"), "https://")
	conn, err := grpc.NewClient(endpoint,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		return fmt.Errorf("failed to connect to dovetail: %w", err)
	}
	defer conn.Close()

	client := pb.NewRestoreServiceClient(conn)
	stream, err := client.Restore(ctx)
	if err != nil {
		return fmt.Errorf("failed to start restore stream: %w", err)
	}

	// Send metadata first
	if err := stream.Send(&pb.RestoreRequest{
		Payload: &pb.RestoreRequest_Metadata{
			Metadata: &pb.RestoreMetadata{Force: force},
		},
	}); err != nil {
		return fmt.Errorf("failed to send metadata: %w", err)
	}

	// Stream the file in chunks
	startTime := time.Now()
	buf := make([]byte, 64*1024)
	var totalSent int64
	for {
		n, readErr := f.Read(buf)
		if n > 0 {
			if err := stream.Send(&pb.RestoreRequest{
				Payload: &pb.RestoreRequest_Chunk{Chunk: buf[:n]},
			}); err != nil {
				return fmt.Errorf("failed to send chunk: %w", err)
			}
			totalSent += int64(n)
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return fmt.Errorf("failed to read snapshot file: %w", readErr)
		}
	}

	// Close send and get response
	resp, err := stream.CloseAndRecv()
	if err != nil {
		return fmt.Errorf("restore failed: %w", err)
	}

	fmt.Printf("Restore complete:\n")
	fmt.Printf("  Keys:         %d\n", resp.KeyCount)
	fmt.Printf("  Leases:       %d\n", resp.LeaseCount)
	fmt.Printf("  Min revision: %d\n", resp.MinRevision)
	fmt.Printf("  Max revision: %d\n", resp.MaxRevision)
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
				issues = append(issues, "missing required bucket: "+name)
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
			fmt.Printf("  - %s\n", issue)
		}
		return fmt.Errorf("verification failed: %d issue(s) found", len(issues))
	}

	fmt.Printf("\nVerification: OK\n")
	return nil
}

func runSnapshotRestore(snapshotPath, dsn string, force, dryRun bool, timeout time.Duration, confirmOffline bool) error {
	fmt.Printf("Restoring snapshot from: %s\n", snapshotPath)

	// Dry-run only needs the snapshot file, not a database connection
	if dryRun {
		opts := snapshot.RestoreOptions{DryRun: true}
		restorer := snapshot.NewRestorer(nil, opts)
		return restorer.Restore(context.Background(), snapshotPath)
	}

	if dsn == "" {
		return errors.New("--dsn or --endpoints is required for restore (omit for --dry-run)")
	}

	// Create a PostgreSQL connection pool
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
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
		Force:          force,
		DryRun:         dryRun,
		ConfirmOffline: confirmOffline,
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
