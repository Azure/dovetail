package postgres

import (
	"context"
	"fmt"
	"testing"
)

// testPartitionSetup ensures the required tables exist for partition tests
func testPartitionSetup(t *testing.T, ctx context.Context, b *Backend) {
	t.Helper()

	// Ensure kv_events parent table exists as a partitioned table
	// Partitioned by revision (not event_id) to avoid the PostgreSQL anti-pattern
	_, err := b.pool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS kv_events (
			event_id BIGINT NOT NULL,
			revision BIGINT NOT NULL,
			key BYTEA NOT NULL,
			value BYTEA,
			event_type SMALLINT NOT NULL,
			lease_id BIGINT,
			create_revision BIGINT,
			mod_revision BIGINT,
			version BIGINT,
			prev_event_id BIGINT,
			PRIMARY KEY (revision, event_id)
		) PARTITION BY RANGE (revision)
	`)
	if err != nil {
		// Table may already exist with different schema - that's OK for tests
		t.Logf("Note: kv_events setup returned: %v", err)
	}

	// Ensure kv_partitions metadata table exists (revision-based)
	_, err = b.pool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS kv_partitions (
			partition_name TEXT PRIMARY KEY,
			min_revision BIGINT NOT NULL,
			max_revision BIGINT NOT NULL,
			created_at TIMESTAMPTZ DEFAULT NOW()
		)
	`)
	if err != nil {
		t.Logf("Note: kv_partitions setup returned: %v", err)
	}

	// Ensure revision sequence exists
	_, err = b.pool.Exec(ctx, `
		CREATE SEQUENCE IF NOT EXISTS revision_seq
			INCREMENT BY 1000000
			START WITH 1
			MINVALUE 1
			NO CYCLE
	`)
	if err != nil {
		t.Logf("Note: sequence setup returned: %v", err)
	}
}

// cleanupPartitions removes all test partitions and metadata
func cleanupPartitions(t *testing.T, ctx context.Context, b *Backend) {
	t.Helper()

	// Get all partitions
	partitions, err := b.GetActualPartitionBoundaries(ctx)
	if err != nil {
		t.Logf("Failed to get partitions for cleanup: %v", err)
		return
	}

	// Drop all partitions
	for _, p := range partitions {
		_, err := b.pool.Exec(ctx, fmt.Sprintf(`DROP TABLE IF EXISTS %s`, p.Name))
		if err != nil {
			t.Logf("Failed to drop partition %s: %v", p.Name, err)
		}
	}

	// Truncate metadata table
	_, _ = b.pool.Exec(ctx, `TRUNCATE kv_partitions`)

	// Reset sequence
	_, _ = b.pool.Exec(ctx, `SELECT setval('revision_seq', 0, false)`)
}

// createTestPartition creates a partition with specific boundaries in PostgreSQL and metadata
func createTestPartition(t *testing.T, ctx context.Context, b *Backend, name string, min, max int64) {
	t.Helper()

	// Create PostgreSQL partition
	_, err := b.pool.Exec(ctx, fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s
		PARTITION OF kv_events
		FOR VALUES FROM (%d) TO (%d)
	`, name, min, max+1))
	if err != nil {
		t.Fatalf("Failed to create partition %s: %v", name, err)
	}

	// Insert metadata record
	_, err = b.pool.Exec(ctx, `
		INSERT INTO kv_partitions (partition_name, min_revision, max_revision)
		VALUES ($1, $2, $3)
		ON CONFLICT (partition_name) DO UPDATE SET min_revision = $2, max_revision = $3
	`, name, min, max)
	if err != nil {
		t.Fatalf("Failed to insert metadata for %s: %v", name, err)
	}
}

// createTestPartitionPGOnly creates partition in PG but NOT in metadata
func createTestPartitionPGOnly(t *testing.T, ctx context.Context, b *Backend, name string, min, max int64) {
	t.Helper()

	_, err := b.pool.Exec(ctx, fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s
		PARTITION OF kv_events
		FOR VALUES FROM (%d) TO (%d)
	`, name, min, max+1))
	if err != nil {
		t.Fatalf("Failed to create partition %s: %v", name, err)
	}
}

// createTestPartitionMetadataOnly creates metadata but NOT actual partition
func createTestPartitionMetadataOnly(t *testing.T, ctx context.Context, b *Backend, name string, min, max int64) {
	t.Helper()

	_, err := b.pool.Exec(ctx, `
		INSERT INTO kv_partitions (partition_name, min_revision, max_revision)
		VALUES ($1, $2, $3)
		ON CONFLICT (partition_name) DO UPDATE SET min_revision = $2, max_revision = $3
	`, name, min, max)
	if err != nil {
		t.Fatalf("Failed to insert metadata for %s: %v", name, err)
	}
}

// setRevisionSequencePosition sets the revision_seq sequence to a specific position
func setRevisionSequencePosition(t *testing.T, ctx context.Context, b *Backend, pos int64) {
	t.Helper()

	_, err := b.pool.Exec(ctx, `SELECT setval('revision_seq', $1, true)`, pos)
	if err != nil {
		t.Fatalf("Failed to set sequence position: %v", err)
	}
}

// testBackend creates a minimal Backend for partition testing
func testBackend(t *testing.T) *Backend {
	t.Helper()

	pool := testPool(t)

	b := &Backend{
		pool: pool,
	}

	return b
}

// ============================================================
// GetActualPartitionBoundaries Tests
// ============================================================

func TestGetActualPartitionBoundaries_Empty(t *testing.T) {
	b := testBackend(t)
	defer b.pool.Close()

	ctx := context.Background()
	testPartitionSetup(t, ctx, b)
	cleanupPartitions(t, ctx, b)

	partitions, err := b.GetActualPartitionBoundaries(ctx)
	if err != nil {
		t.Fatalf("GetActualPartitionBoundaries failed: %v", err)
	}

	if len(partitions) != 0 {
		t.Errorf("Expected 0 partitions, got %d", len(partitions))
	}
}

func TestGetActualPartitionBoundaries_ParsesBoundaries(t *testing.T) {
	b := testBackend(t)
	defer b.pool.Close()

	ctx := context.Background()
	testPartitionSetup(t, ctx, b)
	cleanupPartitions(t, ctx, b)

	// Create partitions with specific boundaries (revision-based, 1M each)
	createTestPartitionPGOnly(t, ctx, b, "kv_events_r0000", 1, 1_000_000)
	createTestPartitionPGOnly(t, ctx, b, "kv_events_r0001", 1_000_001, 2_000_000)
	createTestPartitionPGOnly(t, ctx, b, "kv_events_r0002", 2_000_001, 3_000_000)

	partitions, err := b.GetActualPartitionBoundaries(ctx)
	if err != nil {
		t.Fatalf("GetActualPartitionBoundaries failed: %v", err)
	}

	if len(partitions) != 3 {
		t.Fatalf("Expected 3 partitions, got %d", len(partitions))
	}

	// Verify boundaries
	expected := []struct {
		name string
		min  int64
		max  int64
	}{
		{"kv_events_r0000", 1, 1_000_000},
		{"kv_events_r0001", 1_000_001, 2_000_000},
		{"kv_events_r0002", 2_000_001, 3_000_000},
	}

	for i, exp := range expected {
		if partitions[i].Name != exp.name {
			t.Errorf("Partition %d: expected name %s, got %s", i, exp.name, partitions[i].Name)
		}
		if partitions[i].MinRevision != exp.min {
			t.Errorf("Partition %d: expected min %d, got %d", i, exp.min, partitions[i].MinRevision)
		}
		if partitions[i].MaxRevision != exp.max {
			t.Errorf("Partition %d: expected max %d, got %d", i, exp.max, partitions[i].MaxRevision)
		}
	}
}

func TestGetActualPartitionBoundaries_SortedByMin(t *testing.T) {
	b := testBackend(t)
	defer b.pool.Close()

	ctx := context.Background()
	testPartitionSetup(t, ctx, b)
	cleanupPartitions(t, ctx, b)

	// Create partitions in reverse order
	createTestPartitionPGOnly(t, ctx, b, "kv_events_r0002", 2_000_001, 3_000_000)
	createTestPartitionPGOnly(t, ctx, b, "kv_events_r0000", 1, 1_000_000)
	createTestPartitionPGOnly(t, ctx, b, "kv_events_r0001", 1_000_001, 2_000_000)

	partitions, err := b.GetActualPartitionBoundaries(ctx)
	if err != nil {
		t.Fatalf("GetActualPartitionBoundaries failed: %v", err)
	}

	// Verify sorted by min_revision
	for i := 1; i < len(partitions); i++ {
		if partitions[i].MinRevision <= partitions[i-1].MinRevision {
			t.Errorf("Partitions not sorted: %d has min %d but %d has min %d",
				i-1, partitions[i-1].MinRevision, i, partitions[i].MinRevision)
		}
	}
}

// ============================================================
// EnsurePartitionCoverage Tests - Basic Coverage
// ============================================================

func TestEnsurePartitionCoverage_NoExistingPartitions(t *testing.T) {
	b := testBackend(t)
	defer b.pool.Close()

	ctx := context.Background()
	testPartitionSetup(t, ctx, b)
	cleanupPartitions(t, ctx, b)

	// Sequence at 1
	setRevisionSequencePosition(t, ctx, b, 1)

	// Target 1,500,000 - should create partitions 0 and 1
	created, err := b.EnsurePartitionCoverage(ctx, 1_500_000)
	if err != nil {
		t.Fatalf("EnsurePartitionCoverage failed: %v", err)
	}

	if created != 2 {
		t.Errorf("Expected 2 partitions created, got %d", created)
	}

	// Verify partitions exist with correct boundaries
	partitions, _ := b.GetActualPartitionBoundaries(ctx)
	if len(partitions) != 2 {
		t.Fatalf("Expected 2 partitions, got %d", len(partitions))
	}

	// Partition 0: [1, 1,000,000]
	if partitions[0].MinRevision != 1 || partitions[0].MaxRevision != 1_000_000 {
		t.Errorf("Partition 0 has wrong boundaries: [%d, %d]", partitions[0].MinRevision, partitions[0].MaxRevision)
	}

	// Partition 1: [1,000,001, 2,000,000]
	if partitions[1].MinRevision != 1_000_001 || partitions[1].MaxRevision != 2_000_000 {
		t.Errorf("Partition 1 has wrong boundaries: [%d, %d]", partitions[1].MinRevision, partitions[1].MaxRevision)
	}
}

func TestEnsurePartitionCoverage_ExistingCoverage(t *testing.T) {
	b := testBackend(t)
	defer b.pool.Close()

	ctx := context.Background()
	testPartitionSetup(t, ctx, b)
	cleanupPartitions(t, ctx, b)

	// Create partitions 0-2
	createTestPartition(t, ctx, b, "kv_events_r0000", 1, 1_000_000)
	createTestPartition(t, ctx, b, "kv_events_r0001", 1_000_001, 2_000_000)
	createTestPartition(t, ctx, b, "kv_events_r0002", 2_000_001, 3_000_000)

	setRevisionSequencePosition(t, ctx, b, 1)

	// Target 2,500,000 - should create no partitions (already covered)
	created, err := b.EnsurePartitionCoverage(ctx, 2_500_000)
	if err != nil {
		t.Fatalf("EnsurePartitionCoverage failed: %v", err)
	}

	if created != 0 {
		t.Errorf("Expected 0 partitions created, got %d", created)
	}
}

func TestEnsurePartitionCoverage_ExtendCoverage(t *testing.T) {
	b := testBackend(t)
	defer b.pool.Close()

	ctx := context.Background()
	testPartitionSetup(t, ctx, b)
	cleanupPartitions(t, ctx, b)

	// Create partitions 0-2
	createTestPartition(t, ctx, b, "kv_events_r0000", 1, 1_000_000)
	createTestPartition(t, ctx, b, "kv_events_r0001", 1_000_001, 2_000_000)
	createTestPartition(t, ctx, b, "kv_events_r0002", 2_000_001, 3_000_000)

	setRevisionSequencePosition(t, ctx, b, 2_500_000)

	// Target 5,000,000 - should create partitions 3 and 4
	created, err := b.EnsurePartitionCoverage(ctx, 5_000_000)
	if err != nil {
		t.Fatalf("EnsurePartitionCoverage failed: %v", err)
	}

	if created != 2 {
		t.Errorf("Expected 2 partitions created, got %d", created)
	}

	partitions, _ := b.GetActualPartitionBoundaries(ctx)
	if len(partitions) != 5 {
		t.Errorf("Expected 5 partitions total, got %d", len(partitions))
	}
}

// ============================================================
// EnsurePartitionCoverage Tests - Gap Detection
// ============================================================

func TestEnsurePartitionCoverage_GapInMiddle(t *testing.T) {
	b := testBackend(t)
	defer b.pool.Close()

	ctx := context.Background()
	testPartitionSetup(t, ctx, b)
	cleanupPartitions(t, ctx, b)

	// Create partitions 0, 1, 3, 4 (partition 2 missing)
	createTestPartition(t, ctx, b, "kv_events_r0000", 1, 1_000_000)
	createTestPartition(t, ctx, b, "kv_events_r0001", 1_000_001, 2_000_000)
	createTestPartition(t, ctx, b, "kv_events_r0003", 3_000_001, 4_000_000)
	createTestPartition(t, ctx, b, "kv_events_r0004", 4_000_001, 5_000_000)

	setRevisionSequencePosition(t, ctx, b, 1_500_000)

	// Target 4,500,000 - should create partition 2 to fill gap
	created, err := b.EnsurePartitionCoverage(ctx, 4_500_000)
	if err != nil {
		t.Fatalf("EnsurePartitionCoverage failed: %v", err)
	}

	if created != 1 {
		t.Errorf("Expected 1 partition created, got %d", created)
	}

	// Verify partition 2 was created with correct boundaries
	partitions, _ := b.GetActualPartitionBoundaries(ctx)

	found := false
	for _, p := range partitions {
		if p.MinRevision == 2_000_001 && p.MaxRevision == 3_000_000 {
			found = true
			break
		}
	}

	if !found {
		t.Error("Missing partition for range [2,000,001, 3,000,000]")
	}
}

// ============================================================
// SyncPartitionMetadata Tests
// ============================================================

func TestSyncPartitionMetadata_AddsFromActualBoundaries(t *testing.T) {
	b := testBackend(t)
	defer b.pool.Close()

	ctx := context.Background()
	testPartitionSetup(t, ctx, b)
	cleanupPartitions(t, ctx, b)

	// Create partitions in PostgreSQL only
	createTestPartitionPGOnly(t, ctx, b, "kv_events_r0000", 1, 1_000_000)
	createTestPartitionPGOnly(t, ctx, b, "kv_events_r0001", 1_000_001, 2_000_000)

	// Sync metadata
	err := b.SyncPartitionMetadata(ctx)
	if err != nil {
		t.Fatalf("SyncPartitionMetadata failed: %v", err)
	}

	// Verify metadata was created with ACTUAL boundaries
	metadata, _ := b.GetPartitions(ctx)
	if len(metadata) != 2 {
		t.Fatalf("Expected 2 metadata entries, got %d", len(metadata))
	}

	for _, m := range metadata {
		if m.Name == "kv_events_r0000" {
			if m.MinRevision != 1 || m.MaxRevision != 1_000_000 {
				t.Errorf("kv_events_r0000 metadata has wrong boundaries: [%d, %d]", m.MinRevision, m.MaxRevision)
			}
		}
	}
}

func TestSyncPartitionMetadata_RemovesStale(t *testing.T) {
	b := testBackend(t)
	defer b.pool.Close()

	ctx := context.Background()
	testPartitionSetup(t, ctx, b)
	cleanupPartitions(t, ctx, b)

	// Create partition 0 normally
	createTestPartition(t, ctx, b, "kv_events_r0000", 1, 1_000_000)

	// Create stale metadata for partition that doesn't exist
	createTestPartitionMetadataOnly(t, ctx, b, "kv_events_r0099", 99_000_001, 100_000_000)

	// Sync metadata
	err := b.SyncPartitionMetadata(ctx)
	if err != nil {
		t.Fatalf("SyncPartitionMetadata failed: %v", err)
	}

	// Verify stale metadata was removed
	metadata, _ := b.GetPartitions(ctx)
	for _, m := range metadata {
		if m.Name == "kv_events_r0099" {
			t.Error("Stale metadata for kv_events_r0099 was not removed")
		}
	}
}

func TestSyncPartitionMetadata_FixesWrongBoundaries(t *testing.T) {
	b := testBackend(t)
	defer b.pool.Close()

	ctx := context.Background()
	testPartitionSetup(t, ctx, b)
	cleanupPartitions(t, ctx, b)

	// Create partition with correct boundaries
	createTestPartitionPGOnly(t, ctx, b, "kv_events_r0000", 1, 1_000_000)

	// Create metadata with WRONG boundaries
	createTestPartitionMetadataOnly(t, ctx, b, "kv_events_r0000", 999, 999_999)

	// Sync metadata
	err := b.SyncPartitionMetadata(ctx)
	if err != nil {
		t.Fatalf("SyncPartitionMetadata failed: %v", err)
	}

	// Verify metadata was corrected to actual boundaries
	metadata, _ := b.GetPartitions(ctx)
	if len(metadata) != 1 {
		t.Fatalf("Expected 1 metadata entry, got %d", len(metadata))
	}

	if metadata[0].MinRevision != 1 || metadata[0].MaxRevision != 1_000_000 {
		t.Errorf("Metadata not fixed: [%d, %d], expected [1, 1000000]",
			metadata[0].MinRevision, metadata[0].MaxRevision)
	}
}

// ============================================================
// Edge Cases
// ============================================================

func TestEnsurePartitionCoverage_ZeroSequencePosition(t *testing.T) {
	b := testBackend(t)
	defer b.pool.Close()

	ctx := context.Background()
	testPartitionSetup(t, ctx, b)
	cleanupPartitions(t, ctx, b)

	// Reset sequence to start (is_called = false means position is 0)
	_, _ = b.pool.Exec(ctx, `SELECT setval('revision_seq', 0, false)`)

	// Target 1,000,000 - should create partition 0
	created, err := b.EnsurePartitionCoverage(ctx, 1_000_000)
	if err != nil {
		t.Fatalf("EnsurePartitionCoverage failed: %v", err)
	}

	if created != 1 {
		t.Errorf("Expected 1 partition created, got %d", created)
	}
}

func TestEnsurePartitionCoverage_ExactBoundary(t *testing.T) {
	b := testBackend(t)
	defer b.pool.Close()

	ctx := context.Background()
	testPartitionSetup(t, ctx, b)
	cleanupPartitions(t, ctx, b)

	// Create partition 0
	createTestPartition(t, ctx, b, "kv_events_r0000", 1, 1_000_000)

	// Sequence at exactly 1,000,000 (boundary between partitions 0 and 1)
	setRevisionSequencePosition(t, ctx, b, 1_000_000)

	// Target exactly 2,000,000
	created, err := b.EnsurePartitionCoverage(ctx, 2_000_000)
	if err != nil {
		t.Fatalf("EnsurePartitionCoverage failed: %v", err)
	}

	// Should create partition 1
	if created != 1 {
		t.Errorf("Expected 1 partition created, got %d", created)
	}
}

func TestEnsurePartitionCoverage_Idempotent(t *testing.T) {
	b := testBackend(t)
	defer b.pool.Close()

	ctx := context.Background()
	testPartitionSetup(t, ctx, b)
	cleanupPartitions(t, ctx, b)

	setRevisionSequencePosition(t, ctx, b, 1)

	// First call
	created1, err := b.EnsurePartitionCoverage(ctx, 2_500_000)
	if err != nil {
		t.Fatalf("First EnsurePartitionCoverage failed: %v", err)
	}

	// Second call with same target
	created2, err := b.EnsurePartitionCoverage(ctx, 2_500_000)
	if err != nil {
		t.Fatalf("Second EnsurePartitionCoverage failed: %v", err)
	}

	if created2 != 0 {
		t.Errorf("Expected 0 partitions on second call, got %d", created2)
	}

	t.Logf("First call created %d, second call created %d", created1, created2)
}
