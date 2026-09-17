// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/Azure/dovetail/pkg/logger"
	"github.com/Azure/dovetail/pkg/snapshot"
	pb "github.com/Azure/dovetail/proto"
)

// RestoreResult contains the result of a snapshot restore operation.
type RestoreResult struct {
	KeyCount    int64
	LeaseCount  int64
	MinRevision int64
	MaxRevision int64
}

// Restore restores a snapshot file into the store, reinitializing all in-memory state.
// The store is paused during restore (Begin/BeginLease return UNAVAILABLE).
// If force is false and existing data is present, an error is returned.
// A fresh/initial state (0 rows in kv_events) is treated as empty.
func (s *Store) Restore(ctx context.Context, snapshotPath string, force bool) (*RestoreResult, error) {
	if s.revisionController != nil {
		return nil, status.Error(codes.FailedPrecondition, "revision-fenced restore requires offline maintenance with all writers stopped")
	}
	if s.pool == nil {
		return nil, errors.New("restore requires a PostgreSQL backend")
	}

	// Warn if active watch streams exist
	watchStats := s.watchRegistry.Stats()
	if watchStats.TotalWatches > 0 {
		logger.WarnContext(ctx, "Active watch streams exist during restore; clients will need to reconnect",
			"totalWatches", watchStats.TotalWatches)
	}

	// Set restoring flag — new transactions will be rejected
	s.restoring.Store(true)
	defer func() {
		if s.canonicalPrefixShadow != nil {
			primeCtx := context.Background()
			if s.cancelFn != nil {
				primeCtx = s.revisionSequencer.ctx
			}
			if err := s.canonicalPrefixShadow.PrimeAfterRestore(primeCtx); err != nil {
				logger.Warn("canonical prefix shadow restore prime failed", "error", err)
			}
			s.restoring.Store(false)
			s.canonicalPrefixShadow.Start(primeCtx)
		} else {
			s.restoring.Store(false)
		}
	}()
	if s.canonicalPrefixShadow != nil {
		s.canonicalPrefixShadow.Stop()
	}

	// Brief pause to let in-flight transactions settle
	time.Sleep(100 * time.Millisecond)

	// Perform the restore
	restorer := snapshot.NewRestorer(s.pool, snapshot.RestoreOptions{Force: force})
	if err := restorer.Restore(ctx, snapshotPath); err != nil {
		return nil, fmt.Errorf("restore failed: %w", err)
	}

	// Read result info from the snapshot
	reader, err := snapshot.NewReader(snapshotPath)
	if err != nil {
		return nil, fmt.Errorf("failed to read restored snapshot: %w", err)
	}
	keyCount, _ := reader.GetKeyCount()
	leaseCount, _ := reader.GetLeaseCount()
	minRev, _ := reader.GetMinRevision()
	maxRev, _ := reader.GetMaxRevision()
	reader.Close()

	// Reinitialize in-memory state
	if err := s.reinitializeAfterRestore(ctx, maxRev); err != nil {
		return nil, fmt.Errorf("failed to reinitialize after restore: %w", err)
	}

	logger.InfoContext(ctx, "Snapshot restore complete",
		"keys", keyCount, "leases", leaseCount,
		"minRevision", minRev, "maxRevision", maxRev)

	return &RestoreResult{
		KeyCount:    int64(keyCount),
		LeaseCount:  int64(leaseCount),
		MinRevision: minRev,
		MaxRevision: maxRev,
	}, nil
}

// reinitializeAfterRestore resets all in-memory state to match the restored database.
func (s *Store) reinitializeAfterRestore(ctx context.Context, maxRevision int64) error {
	// 1. Reinitialize revision sequencer (resets watermark, pending heap, DB sequences)
	if s.revisionSequencer != nil {
		if err := s.revisionSequencer.ReInitialize(ctx); err != nil {
			return fmt.Errorf("failed to reinitialize revision sequencer: %w", err)
		}
	}

	// 2. Update maxCommittedRevision
	s.maxCommittedRevision.Store(maxRevision)

	// 3. Update compactedRevision from DB
	var compactedRev int64
	err := s.pool.QueryRow(ctx, `
		SELECT COALESCE(compacted_revision, 0) FROM kv_compaction WHERE id = 1
	`).Scan(&compactedRev)
	if err != nil {
		// Non-fatal: compaction state might not exist
		logger.WarnContext(ctx, "Failed to read compacted revision after restore", "error", err)
	} else {
		s.compactedRevision.Store(compactedRev)
	}

	// 4. Reset watch registry (clear all in-memory patterns)
	if s.watchRegistry != nil {
		s.watchRegistry.Reset()
	}

	// 6. Reset sequence manager (clear cached sequencers)
	if s.sequenceManager != nil {
		s.sequenceManager.Reset()
	}

	return nil
}

// restoreHandler implements the RestoreService gRPC server.
type restoreHandler struct {
	pb.UnimplementedRestoreServiceServer
	store *Store
	pool  *pgxpool.Pool

	// maxBytes is the maximum total upload size in bytes for a single
	// Restore RPC. A value <= 0 means unlimited (legacy behavior). When
	// exceeded, the handler aborts with codes.ResourceExhausted before
	// committing more data to the temp file.
	maxBytes int64

	// tempDir is the directory in which incoming snapshot uploads are
	// staged before being applied. An empty string preserves Go's default
	// (os.TempDir, typically /tmp), which can clash with other tenants
	// and is world-writable on most hosts. Production deployments should
	// set this to a dedicated, mode-0700 directory under the server's
	// cache root.
	tempDir string

	// restoreInProgress serializes Restore RPC invocations. A snapshot restore
	// rewrites the entire database and reinitializes in-memory state; allowing
	// two concurrent restores would race on the temp file pipeline and on the
	// store-level restoring flag set inside (*Store).Restore. We reject the
	// second caller fast with FailedPrecondition rather than blocking it.
	restoreInProgress atomic.Bool
}

// Restore implements the RestoreService.Restore client-streaming RPC.
func (h *restoreHandler) Restore(stream pb.RestoreService_RestoreServer) error {
	if h.store != nil && h.store.revisionController != nil {
		return status.Error(codes.FailedPrecondition, "revision-fenced restore requires offline maintenance with all writers stopped")
	}
	// Reject concurrent restore requests before reading any stream input or
	// allocating temp resources. Cleared on every exit path via defer.
	if !h.restoreInProgress.CompareAndSwap(false, true) {
		return status.Error(codes.FailedPrecondition, "another restore is already in progress")
	}
	defer h.restoreInProgress.Store(false)

	ctx := stream.Context()

	// First message must be metadata
	firstMsg, err := stream.Recv()
	if err != nil {
		return fmt.Errorf("failed to receive metadata: %w", err)
	}

	metadata := firstMsg.GetMetadata()
	if metadata == nil {
		return errors.New("first message must contain restore metadata")
	}

	// Create temp file for the snapshot. We stage uploads under the
	// configured restore tempDir (a subdirectory of --cache-dir) rather
	// than the world-writable /tmp; this keeps the file on the same
	// filesystem as the cache and within a 0700 directory.
	if h.tempDir != "" {
		if err := os.MkdirAll(h.tempDir, 0o700); err != nil {
			return fmt.Errorf("failed to ensure restore temp dir %q: %w", h.tempDir, err)
		}
	}
	tmpFile, err := os.CreateTemp(h.tempDir, "dovetail-restore-*.db")
	if err != nil {
		return fmt.Errorf("failed to create temp file: %w", err)
	}
	tmpPath := tmpFile.Name()
	defer os.Remove(tmpPath)

	// Receive chunks and write to temp file
	var totalBytes int64
	for {
		msg, err := stream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			tmpFile.Close()
			return fmt.Errorf("failed to receive chunk: %w", err)
		}

		chunk := msg.GetChunk()
		if chunk == nil {
			tmpFile.Close()
			return errors.New("expected chunk message after metadata")
		}

		// Enforce the configured upload cap before writing this chunk so that
		// a runaway sender cannot exhaust the host's temp storage.
		if h.maxBytes > 0 && totalBytes+int64(len(chunk)) > h.maxBytes {
			tmpFile.Close()
			return status.Errorf(codes.ResourceExhausted,
				"restore upload exceeds maximum size of %d bytes", h.maxBytes)
		}
		n, err := tmpFile.Write(chunk)
		if err != nil {
			tmpFile.Close()
			return fmt.Errorf("failed to write chunk to temp file: %w", err)
		}
		totalBytes += int64(n)
	}

	if err := tmpFile.Close(); err != nil {
		return fmt.Errorf("failed to close temp file: %w", err)
	}

	logger.InfoContext(ctx, "Snapshot file received for restore",
		"size", totalBytes, "force", metadata.Force)

	// Perform the restore
	result, err := h.store.Restore(ctx, tmpPath, metadata.Force)
	if err != nil {
		return err
	}

	return stream.SendAndClose(&pb.RestoreResponse{
		KeyCount:    result.KeyCount,
		LeaseCount:  result.LeaseCount,
		MinRevision: result.MinRevision,
		MaxRevision: result.MaxRevision,
		Message:     fmt.Sprintf("Restored %d keys and %d leases (revisions %d-%d)", result.KeyCount, result.LeaseCount, result.MinRevision, result.MaxRevision),
	})
}
