package postgres

import (
	"context"
	"fmt"
	"sort"
	"time"

	"github.com/Azure/dovetail/pkg/logger"
)

// PartitionBoundary represents a partition with its actual PostgreSQL boundaries.
// Partitions are keyed by revision (not event_id) to avoid the PostgreSQL
// anti-pattern of partitioning on identity columns.
type PartitionBoundary struct {
	Name        string
	MinRevision int64
	MaxRevision int64
}

// partitionSpec describes a partition to be created.
type partitionSpec struct {
	name        string
	minRevision int64
	maxRevision int64
}

// GetCompactedRevision retrieves the compacted revision from storage.
func (b *Backend) GetCompactedRevision(ctx context.Context) (int64, error) {
	var revision int64
	err := b.pool.QueryRow(ctx, `
		SELECT compacted_revision FROM kv_compaction WHERE id = 1
	`).Scan(&revision)
	if err != nil {
		return 0, fmt.Errorf("failed to get compacted revision: %w", err)
	}
	return revision, nil
}

// GetPartitions returns the list of partitions from metadata.
func (b *Backend) GetPartitions(ctx context.Context) ([]struct {
	Name        string
	MinRevision int64
	MaxRevision int64
}, error) {
	rows, err := b.pool.Query(ctx, `
		SELECT partition_name, min_revision, max_revision
		FROM kv_partitions
		ORDER BY min_revision
	`)
	if err != nil {
		return nil, fmt.Errorf("failed to query partitions: %w", err)
	}
	defer rows.Close()

	var partitions []struct {
		Name        string
		MinRevision int64
		MaxRevision int64
	}
	for rows.Next() {
		var p struct {
			Name        string
			MinRevision int64
			MaxRevision int64
		}
		if err := rows.Scan(&p.Name, &p.MinRevision, &p.MaxRevision); err != nil {
			return nil, fmt.Errorf("failed to scan partition: %w", err)
		}
		partitions = append(partitions, p)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("partitions iteration error: %w", err)
	}

	return partitions, nil
}

// GetActualPartitionBoundaries queries PostgreSQL system catalog for actual partition boundaries.
// This is more reliable than kv_partitions metadata which can become stale or incorrect.
// Partitions are keyed by revision (not event_id).
func (b *Backend) GetActualPartitionBoundaries(ctx context.Context) ([]PartitionBoundary, error) {
	rows, err := b.pool.Query(ctx, `
		SELECT
			c.relname as partition_name,
			(regexp_matches(pg_get_expr(c.relpartbound, c.oid, true),
				'FOR VALUES FROM \(''?(\d+)''?\) TO \(''?(\d+)''?\)'))[1]::bigint as min_revision,
			(regexp_matches(pg_get_expr(c.relpartbound, c.oid, true),
				'FOR VALUES FROM \(''?(\d+)''?\) TO \(''?(\d+)''?\)'))[2]::bigint - 1 as max_revision
		FROM pg_inherits i
		JOIN pg_class c ON c.oid = i.inhrelid
		WHERE i.inhparent = 'kv_events'::regclass
		ORDER BY min_revision
	`)
	if err != nil {
		return nil, fmt.Errorf("failed to query partition boundaries: %w", err)
	}
	defer rows.Close()

	var partitions []PartitionBoundary
	for rows.Next() {
		var p PartitionBoundary
		if err := rows.Scan(&p.Name, &p.MinRevision, &p.MaxRevision); err != nil {
			return nil, fmt.Errorf("failed to scan partition boundary: %w", err)
		}
		partitions = append(partitions, p)
	}
	return partitions, rows.Err()
}

// CreatePartition creates a new partition for the event table.
// Uses a transaction to ensure partition creation and metadata recording are atomic.
// Partitions are keyed by revision ranges (not event_id).
func (b *Backend) CreatePartition(ctx context.Context, name string, minRevision, maxRevision int64) error {
	tx, err := b.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("failed to begin transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	// Create the partition with revision bounds
	_, err = tx.Exec(ctx, fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s
		PARTITION OF kv_events
		FOR VALUES FROM (%d) TO (%d)
	`, name, minRevision, maxRevision+1))
	if err != nil {
		return fmt.Errorf("failed to create partition %s: %w", name, err)
	}

	// Record partition metadata
	_, err = tx.Exec(ctx, `
		INSERT INTO kv_partitions (partition_name, min_revision, max_revision)
		VALUES ($1, $2, $3)
		ON CONFLICT (partition_name) DO NOTHING
	`, name, minRevision, maxRevision)
	if err != nil {
		return fmt.Errorf("failed to record partition metadata: %w", err)
	}

	return tx.Commit(ctx)
}

// IsPartitionUnreferenced returns true if no kv_latest rows reference events in this partition.
// A partition is safe to drop only when no rows in kv_latest have a revision within its range.
// Uses kv_latest.revision (denormalized column) for efficient lookup.
func (b *Backend) IsPartitionUnreferenced(ctx context.Context, minRevision, maxRevision int64) (bool, error) {
	var exists bool
	err := b.pool.QueryRow(ctx, `
		SELECT EXISTS(
			SELECT 1 FROM kv_latest
			WHERE revision >= $1 AND revision <= $2
		)
	`, minRevision, maxRevision).Scan(&exists)
	if err != nil {
		return false, fmt.Errorf("failed to check partition references: %w", err)
	}
	return !exists, nil // Safe if NOT exists
}

// DropPartition drops an old partition and removes its metadata.
// Uses a transaction to ensure partition drop and metadata removal are atomic.
func (b *Backend) DropPartition(ctx context.Context, name string) error {
	tx, err := b.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("failed to begin transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	// Drop the partition
	_, err = tx.Exec(ctx, fmt.Sprintf(`DROP TABLE IF EXISTS %s`, name))
	if err != nil {
		return fmt.Errorf("failed to drop partition %s: %w", name, err)
	}

	// Remove partition metadata
	_, err = tx.Exec(ctx, `
		DELETE FROM kv_partitions WHERE partition_name = $1
	`, name)
	if err != nil {
		return fmt.Errorf("failed to delete partition metadata: %w", err)
	}

	return tx.Commit(ctx)
}

// GetMaxRevision returns the current maximum revision in kv_events.
func (b *Backend) GetMaxRevision(ctx context.Context) (int64, error) {
	var maxRev int64
	err := b.pool.QueryRow(ctx, `
		SELECT COALESCE(MAX(revision), 0) FROM kv_events
	`).Scan(&maxRev)
	if err != nil {
		return 0, fmt.Errorf("failed to get max revision: %w", err)
	}
	return maxRev, nil
}

// GetRevisionSequencePosition returns the current position of the revision_seq sequence.
// This reflects the highest revision block that has been allocated (not committed).
// Used for partition planning to ensure coverage for upcoming revisions.
func (b *Backend) GetRevisionSequencePosition(ctx context.Context) (int64, error) {
	var lastValue int64
	var isCalled bool
	err := b.pool.QueryRow(ctx, `
		SELECT last_value, is_called FROM revision_seq
	`).Scan(&lastValue, &isCalled)
	if err != nil {
		return 0, fmt.Errorf("failed to read revision_seq: %w", err)
	}
	// If is_called is true, the sequence has been used and last_value is the last returned value.
	// If is_called is false, the sequence has not been used yet and last_value is the initial value.
	if isCalled {
		return lastValue, nil
	}
	return 0, nil
}

// EnsurePartitionCoverage creates partitions to cover from the current revision position
// up to targetRevision. This detects and fills gaps in partition coverage by checking
// actual partition boundaries (not names), avoiding overlap with existing partitions.
// Partitions are created sequentially to ensure the most urgent partition is created first.
// Returns the number of partitions created.
func (b *Backend) EnsurePartitionCoverage(ctx context.Context, targetRevision int64) (int, error) {
	// Get current revision position from sequence or max revision in table
	currentRevision, err := b.GetRevisionSequencePosition(ctx)
	if err != nil || currentRevision == 0 {
		// Fallback to max revision in events table
		currentRevision, err = b.GetMaxRevision(ctx)
		if err != nil {
			return 0, fmt.Errorf("failed to get current revision: %w", err)
		}
	}
	// Start from at least revision 1
	if currentRevision == 0 {
		currentRevision = 1
	}

	// Use actual PostgreSQL boundaries, not potentially-stale metadata
	partitions, err := b.GetActualPartitionBoundaries(ctx)
	if err != nil {
		return 0, fmt.Errorf("failed to get partition boundaries: %w", err)
	}

	// Log actual partition state for visibility
	var highestActualBoundary int64
	for _, p := range partitions {
		if p.MaxRevision > highestActualBoundary {
			highestActualBoundary = p.MaxRevision
		}
	}

	// Build map of existing names and sorted list of covered ranges
	existingNames := make(map[string]struct{ min, max int64 })
	type boundaryRange struct{ min, max int64 }
	var covered []boundaryRange
	for _, p := range partitions {
		existingNames[p.Name] = struct{ min, max int64 }{p.MinRevision, p.MaxRevision}
		covered = append(covered, boundaryRange{p.MinRevision, p.MaxRevision})
	}
	sort.Slice(covered, func(i, j int) bool {
		return covered[i].min < covered[j].min
	})

	// Detect gaps in partition coverage (log for monitoring, but don't fill historical gaps)
	for i := 1; i < len(covered); i++ {
		expectedMin := covered[i-1].max + 1
		if covered[i].min != expectedMin {
			gapStart := expectedMin
			gapEnd := covered[i].min - 1
			// Calculate partition numbers for logging
			gapStartPartNum := int((gapStart - 1) / b.partitionSize)
			gapEndPartNum := int((gapEnd - 1) / b.partitionSize)
			currentPartNum := int((currentRevision - 1) / b.partitionSize)

			// Only log if gap includes current or future partitions - historical gaps are expected
			// and unfillable since revisions have moved past them
			if gapEndPartNum >= currentPartNum {
				// Gap includes current or future partitions - this needs investigation
				logger.ErrorContext(ctx, "Active gap in partition coverage detected",
					"gap_start", gapStart,
					"gap_end", gapEnd,
					"gap_partitions", fmt.Sprintf("%d-%d", gapStartPartNum, gapEndPartNum),
					"current_partition", currentPartNum)
			}
		}
	}

	var toCreate []partitionSpec

	// Only check forward coverage from currentRevision to targetRevision
	startPartNum := int((currentRevision - 1) / b.partitionSize)
	endPartNum := int((targetRevision - 1) / b.partitionSize)

	for partNum := startPartNum; partNum <= endPartNum; partNum++ {
		minNeeded := int64(partNum)*b.partitionSize + 1
		maxNeeded := int64(partNum+1) * b.partitionSize

		// Check if exact partition boundaries exist (not just any covering range)
		// This prevents the bug where a partition with misaligned boundaries
		// incorrectly appears to "cover" multiple logical partition ranges
		exactMatch := false
		for _, c := range covered {
			if c.min == minNeeded && c.max == maxNeeded {
				exactMatch = true
				break
			}
		}
		if exactMatch {
			continue
		}

		// Check for overlap - if overlap exists, we have a data corruption issue
		wouldOverlap := false
		for _, c := range covered {
			if maxNeeded >= c.min && minNeeded <= c.max {
				wouldOverlap = true
				logger.ErrorContext(ctx, "Partition boundary corruption detected - manual intervention required",
					"needed_min", minNeeded, "needed_max", maxNeeded,
					"existing_min", c.min, "existing_max", c.max)
				break
			}
		}
		if wouldOverlap {
			continue
		}

		// Generate partition name with r prefix for revision-based naming
		name := fmt.Sprintf("kv_events_r%04d", partNum)
		if existing, exists := existingNames[name]; exists {
			// Name exists with different boundaries - generate unique name
			name = fmt.Sprintf("kv_events_r%04d_%d", partNum, time.Now().UnixNano())
			logger.WarnContext(ctx, "Partition name collision, using unique name",
				"original_name", fmt.Sprintf("kv_events_r%04d", partNum),
				"new_name", name,
				"existing_min", existing.min, "existing_max", existing.max,
				"needed_min", minNeeded, "needed_max", maxNeeded)
		}

		toCreate = append(toCreate, partitionSpec{
			name:        name,
			minRevision: minNeeded,
			maxRevision: maxNeeded,
		})
	}

	if len(toCreate) == 0 {
		logger.DebugContext(ctx, "EnsurePartitionCoverage found no gaps",
			"checked_range_start", startPartNum,
			"checked_range_end", endPartNum,
			"all_covered", true)
		return 0, nil
	}

	logger.InfoContext(ctx, "EnsurePartitionCoverage creating partitions",
		"count", len(toCreate))

	// Create partitions sequentially, lowest partition number first.
	// This ensures the most urgent partition (the one about to be written to)
	// is created before higher-numbered headroom partitions.
	sort.Slice(toCreate, func(i, j int) bool {
		return toCreate[i].minRevision < toCreate[j].minRevision
	})

	for _, p := range toCreate {
		if err := b.CreatePartition(ctx, p.name, p.minRevision, p.maxRevision); err != nil {
			return 0, fmt.Errorf("failed to create partition %s: %w", p.name, err)
		}
		logger.InfoContext(ctx, "Created partition for coverage",
			"name", p.name, "min_revision", p.minRevision, "max_revision", p.maxRevision)
	}

	return len(toCreate), nil
}

// GetPartitionStatus returns detailed status of a specific partition.
// Returns (exists, isAttached, error) where:
// - exists: true if the table exists in pg_class
// - isAttached: true if the table is attached as a partition to kv_events
func (b *Backend) GetPartitionStatus(ctx context.Context, partitionName string) (exists bool, isAttached bool, err error) {
	// Check if table exists using EXISTS to avoid scanning char type
	err = b.pool.QueryRow(ctx, `
		SELECT EXISTS(
			SELECT 1 FROM pg_class c
			JOIN pg_namespace n ON n.oid = c.relnamespace
			WHERE n.nspname = 'public' AND c.relname = $1
		)
	`, partitionName).Scan(&exists)

	if err != nil {
		return false, false, err
	}
	if !exists {
		return false, false, nil
	}

	// Check if attached to parent via pg_inherits
	var isPartition bool
	err = b.pool.QueryRow(ctx, `
		SELECT EXISTS(
			SELECT 1 FROM pg_inherits i
			JOIN pg_class c ON c.oid = i.inhrelid
			JOIN pg_namespace n ON n.oid = c.relnamespace
			WHERE n.nspname = 'public' AND c.relname = $1
		)
	`, partitionName).Scan(&isPartition)

	return true, isPartition, err
}
