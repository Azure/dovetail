package server

import (
	"context"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Azure/dovetail/backend/postgres"
	"github.com/Azure/dovetail/pkg/logger"
)

// CompactEvents updates the compacted revision and returns immediately.
// Actual data cleanup is handled by partition drops in maintainPartitions.
func (s *Store) CompactEvents(ctx context.Context, compactRevision int64) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	return s.SetCompactedRevision(ctx, compactRevision)
}

// backgroundCompactionWorker runs periodic maintenance tasks including
// partition management and auto-compaction revision updates.
func (s *Store) backgroundCompactionWorker(ctx context.Context) {
	defer s.wg.Done()

	// Create local signal channel for USR2 to trigger compaction
	compactionSignal := make(chan os.Signal, 1)
	signal.Notify(compactionSignal, syscall.SIGUSR2)
	defer signal.Stop(compactionSignal)

	t := time.NewTicker(3 * time.Second)
	defer t.Stop()

	logger.InfoContext(ctx, "Background compaction worker started")

	// Log initial partition state at startup (postgres only)
	if pgBackend, ok := s.backend.(*postgres.Backend); ok {
		actualPartitions, err := pgBackend.GetActualPartitionBoundaries(ctx)
		if err != nil {
			logger.WarnContext(ctx, "Failed to get initial partitions", "error", err)
		} else {
			var highestBoundary int64
			for _, p := range actualPartitions {
				if p.MaxEventID > highestBoundary {
					highestBoundary = p.MaxEventID
				}
			}
			nextEventID, _ := pgBackend.GetSequencePosition(ctx)
			headroom := highestBoundary - nextEventID
			metadataPartitions, _ := pgBackend.GetPartitions(ctx)
			logger.InfoContext(ctx, "Initial partition state",
				"next_event_id", nextEventID,
				"highest_partition_boundary", highestBoundary,
				"headroom", headroom,
				"actual_partition_count", len(actualPartitions),
				"metadata_partition_count", len(metadataPartitions))
		}
	}

	for {
		select {
		case <-ctx.Done():
			logger.InfoContext(ctx, "Background compaction worker context cancelled")
			return
		case <-compactionSignal:
			// USR2 signal received, trigger compaction with current revision
			currentRevision := s.Revision()
			logger.InfoContext(ctx, "USR2 signal received, triggering compaction", "revision", currentRevision)

			if err := s.SetCompactedRevision(ctx, currentRevision); err != nil {
				logger.ErrorContext(ctx, "failed to set compacted revision after USR2 signal", "error", err)
			}
		case <-t.C:
			// Run partition maintenance (postgres only)
			s.maintainPartitions(ctx)

			// Auto-advance compacted revision to keep it reasonably current
			newCompactRev := s.Revision() - 100000
			if newCompactRev > s.CompactedRevision() {
				if err := s.SetCompactedRevision(ctx, newCompactRev); err != nil {
					logger.WarnContext(ctx, "Background compaction failed for revision", "revision", newCompactRev, "error", err.Error())
				}
			}
		}
	}
}

// maintainPartitions proactively creates kv_events partitions to prevent exhaustion
// and drops old partitions that no longer have any live data.
// Uses sequence position for accurate prediction and maintains 10 partitions (100M events) of headroom.
// This runs as part of the compaction background worker for postgres backends.
func (s *Store) maintainPartitions(ctx context.Context) {
	// Only postgres backend has partition management
	pgBackend, ok := s.backend.(*postgres.Backend)
	if !ok {
		return
	}

	// Use sequence position for prediction (more accurate than max event_id which lags behind)
	nextEventID, err := pgBackend.GetSequencePosition(ctx)
	if err != nil {
		// Fallback to max event_id if sequence query fails
		nextEventID, err = pgBackend.GetMaxEventID(ctx)
		if err != nil {
			logger.WarnContext(ctx, "Failed to get event position for partition check", "error", err)
			return
		}
	}

	// Target: cover sequence position + 30M headroom (3 partitions)
	targetEventID := nextEventID + postgres.PartitionHeadroom

	// Get ACTUAL partitions from PostgreSQL (not potentially-stale metadata)
	actualPartitions, err := pgBackend.GetActualPartitionBoundaries(ctx)
	if err != nil {
		logger.WarnContext(ctx, "Failed to get actual partitions for status", "error", err)
		return
	}

	// Also get metadata count for comparison
	metadataPartitions, _ := pgBackend.GetPartitions(ctx)

	// Warn if metadata is out of sync with actual PostgreSQL state
	if len(actualPartitions) != len(metadataPartitions) {
		logger.WarnContext(ctx, "Partition count mismatch - metadata out of sync",
			"actual_count", len(actualPartitions),
			"metadata_count", len(metadataPartitions))
	}

	// Proactively sync metadata with actual PostgreSQL state
	if err := pgBackend.SyncPartitionMetadata(ctx); err != nil {
		logger.WarnContext(ctx, "Failed to sync partition metadata", "error", err)
	}

	created, err := pgBackend.EnsurePartitionCoverage(ctx, targetEventID)
	if err != nil {
		logger.ErrorContext(ctx, "Failed to ensure partition coverage", "error", err)
		return
	}

	if created > 0 {
		logger.InfoContext(ctx, "Created partitions proactively",
			"count", created,
			"next_event_id", nextEventID,
			"target_event_id", targetEventID)
	}

	// Drop old partitions that have no live data
	// Re-fetch partitions since EnsurePartitionCoverage may have created new ones
	partitionsForCleanup, err := pgBackend.GetPartitions(ctx)
	if err != nil {
		logger.WarnContext(ctx, "Failed to get partitions for cleanup", "error", err)
		return
	}

	// Safety buffer: don't drop partitions within 30M events of current position
	// This prevents race conditions where sequence advances faster than expected
	const partitionSafetyBuffer = int64(3 * postgres.PartitionSize) // 30M events

	for _, p := range partitionsForCleanup {
		// Skip partitions that are ahead of or within safety buffer of current position
		if p.MaxEventID >= nextEventID-partitionSafetyBuffer {
			continue
		}

		// Check if any kv_latest rows reference events in this partition
		unreferenced, err := pgBackend.IsPartitionUnreferenced(ctx, p.MinEventID, p.MaxEventID)
		if err != nil {
			logger.WarnContext(ctx, "Failed to check partition references",
				"name", p.Name, "error", err)
			continue
		}

		if unreferenced {
			logger.InfoContext(ctx, "Dropping unreferenced partition",
				"name", p.Name,
				"min_event_id", p.MinEventID,
				"max_event_id", p.MaxEventID,
				"next_event_id", nextEventID,
				"gap_to_current", nextEventID-p.MaxEventID)
			if err := pgBackend.DropPartition(ctx, p.Name); err != nil {
				logger.WarnContext(ctx, "Failed to drop partition", "name", p.Name, "error", err)
			}
		}
	}
}
