package server

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Azure/dovetail/backend/postgres"
	"github.com/Azure/dovetail/pkg/logger"
)

const (
	// compactionTimeout is the context timeout for the CompactEvents RPC.
	compactionTimeout = 10 * time.Second

	// compactionTickerInterval is how often the background compaction worker
	// runs partition maintenance and auto-compaction checks.
	compactionTickerInterval = 3 * time.Second

	// autoAdvanceCompactedGap is the number of revisions behind the current
	// revision at which the compacted revision is automatically advanced.
	// Keeping compaction ~100k revisions behind avoids holding old partitions
	// while still allowing reasonable historical queries.
	autoAdvanceCompactedGap = 100000
)

// CompactEvents updates the compacted revision and returns immediately.
// Actual data cleanup is handled by partition drops in maintainPartitions.
func (s *Store) CompactEvents(ctx context.Context, compactRevision int64) error {
	ctx, cancel := context.WithTimeout(ctx, compactionTimeout)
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

	t := time.NewTicker(compactionTickerInterval)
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
				if p.MaxRevision > highestBoundary {
					highestBoundary = p.MaxRevision
				}
			}
			currentRevision, _ := pgBackend.GetMaxRevision(ctx)
			headroom := highestBoundary - currentRevision
			metadataPartitions, _ := pgBackend.GetPartitions(ctx)
			logger.InfoContext(ctx, "Initial partition state",
				"current_revision", currentRevision,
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
			newCompactRev := s.Revision() - autoAdvanceCompactedGap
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
// Uses revision for partition management (not event_id) to avoid PostgreSQL anti-patterns.
// Maintains 10 partitions (1M revisions) of headroom.
// This runs as part of the compaction background worker for postgres backends.
func (s *Store) maintainPartitions(ctx context.Context) {
	logger.InfoContext(ctx, "maintainPartitions called")

	// Only postgres backend has partition management
	pgBackend, ok := s.backend.(*postgres.Backend)
	if !ok {
		logger.WarnContext(ctx, "maintainPartitions: not postgres backend")
		return
	}

	// Get current revision for partition planning
	currentRevision, err := pgBackend.GetRevisionSequencePosition(ctx)
	if err != nil || currentRevision == 0 {
		// Fallback to max revision in events table
		currentRevision, err = pgBackend.GetMaxRevision(ctx)
		if err != nil {
			logger.WarnContext(ctx, "Failed to get revision for partition check", "error", err)
			return
		}
	}
	// Start from at least revision 1
	if currentRevision == 0 {
		currentRevision = 1
	}

	// Target: cover current revision + 1M headroom (10 partitions)
	targetRevision := currentRevision + postgres.PartitionHeadroom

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

	// Ensure minimum partitions ahead of current position (beyond headroom calculation).
	// This provides a hard floor of 3 partitions ahead regardless of headroom settings.
	const minPartitionsAhead = 3

	currentPartNum := int((currentRevision - 1) / postgres.PartitionSize)
	var maxPartitionNum int
	for _, p := range actualPartitions {
		partNum := int((p.MaxRevision - 1) / postgres.PartitionSize)
		if partNum > maxPartitionNum {
			maxPartitionNum = partNum
		}
	}

	partitionsAhead := maxPartitionNum - currentPartNum
	if partitionsAhead < minPartitionsAhead {
		// Force creation of additional partitions to meet minimum
		minTargetRevision := int64(currentPartNum+minPartitionsAhead+1) * postgres.PartitionSize
		if minTargetRevision > targetRevision {
			targetRevision = minTargetRevision
			logger.InfoContext(ctx, "Increasing target for minimum partition guarantee",
				"current_partition", currentPartNum,
				"partitions_ahead", partitionsAhead,
				"min_required", minPartitionsAhead,
				"new_target_revision", targetRevision)
		}
	}

	created, err := pgBackend.EnsurePartitionCoverage(ctx, targetRevision)
	if err != nil {
		logger.ErrorContext(ctx, "Failed to ensure partition coverage", "error", err)
		return
	}

	// Log partition state after maintenance for debugging
	updatedPartitions, _ := pgBackend.GetActualPartitionBoundaries(ctx)
	var maxBoundary int64
	var minBoundary int64 = -1
	for _, p := range updatedPartitions {
		if p.MaxRevision > maxBoundary {
			maxBoundary = p.MaxRevision
		}
		if minBoundary == -1 || p.MinRevision < minBoundary {
			minBoundary = p.MinRevision
		}
	}

	// Check for gaps in partition coverage from current position to max
	checkPartNum := int((currentRevision - 1) / postgres.PartitionSize)
	maxPartNum := int((maxBoundary - 1) / postgres.PartitionSize)
	partitionSet := make(map[int]bool)
	for _, p := range updatedPartitions {
		partNum := int((p.MaxRevision - 1) / postgres.PartitionSize)
		partitionSet[partNum] = true
	}

	var missingPartitions []int
	for pn := checkPartNum; pn <= maxPartNum; pn++ {
		if !partitionSet[pn] {
			missingPartitions = append(missingPartitions, pn)
		}
	}

	if len(missingPartitions) > 0 {
		logger.ErrorContext(ctx, "CRITICAL: Gap in partition coverage detected",
			"missing_partitions", missingPartitions,
			"current_partition", checkPartNum,
			"max_partition", maxPartNum,
			"current_revision", currentRevision)

		// Fill the gaps immediately rather than just logging
		for _, partNum := range missingPartitions {
			minNeeded := int64(partNum)*postgres.PartitionSize + 1
			maxNeeded := int64(partNum+1) * postgres.PartitionSize
			name := fmt.Sprintf("kv_events_r%04d", partNum)
			if err := pgBackend.CreatePartition(ctx, name, minNeeded, maxNeeded); err != nil {
				logger.ErrorContext(ctx, "Failed to fill partition gap",
					"partition", partNum, "name", name, "error", err)
			} else {
				logger.InfoContext(ctx, "Filled partition gap",
					"partition", partNum, "name", name,
					"min_revision", minNeeded, "max_revision", maxNeeded)
			}
		}
	}

	logger.InfoContext(ctx, "Partition maintenance complete",
		"created", created,
		"current_revision", currentRevision,
		"target_revision", targetRevision,
		"min_partition_boundary", minBoundary,
		"max_partition_boundary", maxBoundary,
		"headroom", maxBoundary-currentRevision,
		"partition_count", len(updatedPartitions),
		"current_partition", checkPartNum,
		"max_partition", maxPartNum)

	// Drop old partitions that have no live data
	// Use actual PostgreSQL boundaries (not metadata) to ensure we have accurate
	// boundary values - stale metadata could cause the safety check to fail and
	// incorrectly allow dropping active partitions
	partitionsForCleanup, err := pgBackend.GetActualPartitionBoundaries(ctx)
	if err != nil {
		logger.WarnContext(ctx, "Failed to get partitions for cleanup", "error", err)
		return
	}

	// Safety buffer: don't drop partitions within 300K revisions of current position
	// This prevents race conditions where revision advances faster than expected
	const partitionSafetyBuffer = int64(3 * postgres.PartitionSize) // 300K revisions

	for _, p := range partitionsForCleanup {
		// Skip partitions that are ahead of or within safety buffer of current position
		if p.MaxRevision >= currentRevision-partitionSafetyBuffer {
			continue
		}

		// Check if any kv_latest rows reference revisions in this partition
		unreferenced, err := pgBackend.IsPartitionUnreferenced(ctx, p.MinRevision, p.MaxRevision)
		if err != nil {
			logger.WarnContext(ctx, "Failed to check partition references",
				"name", p.Name, "error", err)
			continue
		}

		if unreferenced {
			logger.InfoContext(ctx, "Dropping unreferenced partition",
				"name", p.Name,
				"min_revision", p.MinRevision,
				"max_revision", p.MaxRevision,
				"current_revision", currentRevision,
				"gap_to_current", currentRevision-p.MaxRevision)
			if err := pgBackend.DropPartition(ctx, p.Name); err != nil {
				logger.WarnContext(ctx, "Failed to drop partition", "name", p.Name, "error", err)
			}
		}
	}
}
