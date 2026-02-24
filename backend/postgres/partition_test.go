package postgres

import (
	"context"
	"fmt"
	"testing"
)

// testPartitionSetup ensures the required tables exist for partition tests.
// It drops and recreates kv_events (CASCADE) so each test starts with a
// clean, partitioned parent table and no stale child partitions.
func testPartitionSetup(t *testing.T, ctx context.Context, b *Backend) {
	t.Helper()

	// Drop kv_events (and all child partitions via CASCADE) plus the
	// metadata table, then recreate everything from scratch.  This
	// guarantees a clean slate regardless of what prior tests left behind.
	_, err := b.pool.Exec(ctx, `DROP TABLE IF EXISTS kv_events CASCADE`)
	if err != nil {
		t.Fatalf("testPartitionSetup: failed to drop kv_events: %v", err)
	}

	_, err = b.pool.Exec(ctx, `DROP TABLE IF EXISTS kv_partitions`)
	if err != nil {
		t.Fatalf("testPartitionSetup: failed to drop kv_partitions: %v", err)
	}

	_, err = b.pool.Exec(ctx, `DROP SEQUENCE IF EXISTS kv_events_event_id_seq`)
	if err != nil {
		t.Fatalf("testPartitionSetup: failed to drop sequence: %v", err)
	}

	_, err = b.pool.Exec(ctx, `
		CREATE TABLE kv_events (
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
			PRIMARY KEY (event_id)
		) PARTITION BY RANGE (event_id)
	`)
	if err != nil {
		t.Fatalf("testPartitionSetup: failed to create kv_events: %v", err)
	}

	_, err = b.pool.Exec(ctx, `
		CREATE TABLE kv_partitions (
			partition_name TEXT PRIMARY KEY,
			min_event_id BIGINT NOT NULL,
			max_event_id BIGINT NOT NULL,
			created_at TIMESTAMPTZ DEFAULT NOW()
		)
	`)
	if err != nil {
		t.Fatalf("testPartitionSetup: failed to create kv_partitions: %v", err)
	}

	_, err = b.pool.Exec(ctx, `CREATE SEQUENCE kv_events_event_id_seq START WITH 1`)
	if err != nil {
		t.Fatalf("testPartitionSetup: failed to create sequence: %v", err)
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
	_, _ = b.pool.Exec(ctx, `SELECT setval('kv_events_event_id_seq', 1, false)`)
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
		INSERT INTO kv_partitions (partition_name, min_event_id, max_event_id)
		VALUES ($1, $2, $3)
		ON CONFLICT (partition_name) DO UPDATE SET min_event_id = $2, max_event_id = $3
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
		INSERT INTO kv_partitions (partition_name, min_event_id, max_event_id)
		VALUES ($1, $2, $3)
		ON CONFLICT (partition_name) DO UPDATE SET min_event_id = $2, max_event_id = $3
	`, name, min, max)
	if err != nil {
		t.Fatalf("Failed to insert metadata for %s: %v", name, err)
	}
}

// setSequencePosition sets the event_id sequence to a specific position
func setSequencePosition(t *testing.T, ctx context.Context, b *Backend, pos int64) {
	t.Helper()

	_, err := b.pool.Exec(ctx, `SELECT setval('kv_events_event_id_seq', $1, true)`, pos)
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

	// Create partitions with specific boundaries
	createTestPartitionPGOnly(t, ctx, b, "kv_events_0000", 1, 10_000_000)
	createTestPartitionPGOnly(t, ctx, b, "kv_events_0001", 10_000_001, 20_000_000)
	createTestPartitionPGOnly(t, ctx, b, "kv_events_0002", 20_000_001, 30_000_000)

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
		{"kv_events_0000", 1, 10_000_000},
		{"kv_events_0001", 10_000_001, 20_000_000},
		{"kv_events_0002", 20_000_001, 30_000_000},
	}

	for i, exp := range expected {
		if partitions[i].Name != exp.name {
			t.Errorf("Partition %d: expected name %s, got %s", i, exp.name, partitions[i].Name)
		}
		if partitions[i].MinEventID != exp.min {
			t.Errorf("Partition %d: expected min %d, got %d", i, exp.min, partitions[i].MinEventID)
		}
		if partitions[i].MaxEventID != exp.max {
			t.Errorf("Partition %d: expected max %d, got %d", i, exp.max, partitions[i].MaxEventID)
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
	createTestPartitionPGOnly(t, ctx, b, "kv_events_0002", 20_000_001, 30_000_000)
	createTestPartitionPGOnly(t, ctx, b, "kv_events_0000", 1, 10_000_000)
	createTestPartitionPGOnly(t, ctx, b, "kv_events_0001", 10_000_001, 20_000_000)

	partitions, err := b.GetActualPartitionBoundaries(ctx)
	if err != nil {
		t.Fatalf("GetActualPartitionBoundaries failed: %v", err)
	}

	// Verify sorted by min_event_id
	for i := 1; i < len(partitions); i++ {
		if partitions[i].MinEventID <= partitions[i-1].MinEventID {
			t.Errorf("Partitions not sorted: %d has min %d but %d has min %d",
				i-1, partitions[i-1].MinEventID, i, partitions[i].MinEventID)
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
	setSequencePosition(t, ctx, b, 1)

	// Target 15,000,000 - should create partitions 0 and 1
	created, err := b.EnsurePartitionCoverage(ctx, 15_000_000)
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

	// Partition 0: [1, 10,000,000]
	if partitions[0].MinEventID != 1 || partitions[0].MaxEventID != 10_000_000 {
		t.Errorf("Partition 0 has wrong boundaries: [%d, %d]", partitions[0].MinEventID, partitions[0].MaxEventID)
	}

	// Partition 1: [10,000,001, 20,000,000]
	if partitions[1].MinEventID != 10_000_001 || partitions[1].MaxEventID != 20_000_000 {
		t.Errorf("Partition 1 has wrong boundaries: [%d, %d]", partitions[1].MinEventID, partitions[1].MaxEventID)
	}
}

func TestEnsurePartitionCoverage_ExistingCoverage(t *testing.T) {
	b := testBackend(t)
	defer b.pool.Close()

	ctx := context.Background()
	testPartitionSetup(t, ctx, b)
	cleanupPartitions(t, ctx, b)

	// Create partitions 0-2
	createTestPartition(t, ctx, b, "kv_events_0000", 1, 10_000_000)
	createTestPartition(t, ctx, b, "kv_events_0001", 10_000_001, 20_000_000)
	createTestPartition(t, ctx, b, "kv_events_0002", 20_000_001, 30_000_000)

	setSequencePosition(t, ctx, b, 1)

	// Target 25,000,000 - should create no partitions (already covered)
	created, err := b.EnsurePartitionCoverage(ctx, 25_000_000)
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
	createTestPartition(t, ctx, b, "kv_events_0000", 1, 10_000_000)
	createTestPartition(t, ctx, b, "kv_events_0001", 10_000_001, 20_000_000)
	createTestPartition(t, ctx, b, "kv_events_0002", 20_000_001, 30_000_000)

	setSequencePosition(t, ctx, b, 25_000_000)

	// Target 50,000,000 - should create partitions 3 and 4
	created, err := b.EnsurePartitionCoverage(ctx, 50_000_000)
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
	createTestPartition(t, ctx, b, "kv_events_0000", 1, 10_000_000)
	createTestPartition(t, ctx, b, "kv_events_0001", 10_000_001, 20_000_000)
	createTestPartition(t, ctx, b, "kv_events_0003", 30_000_001, 40_000_000)
	createTestPartition(t, ctx, b, "kv_events_0004", 40_000_001, 50_000_000)

	setSequencePosition(t, ctx, b, 15_000_000)

	// Target 45,000,000 - should create partition 2 to fill gap
	created, err := b.EnsurePartitionCoverage(ctx, 45_000_000)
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
		if p.MinEventID == 20_000_001 && p.MaxEventID == 30_000_000 {
			found = true
			break
		}
	}

	if !found {
		t.Error("Missing partition for range [20,000,001, 30,000,000]")
	}
}

func TestEnsurePartitionCoverage_MultipleGaps(t *testing.T) {
	b := testBackend(t)
	defer b.pool.Close()

	ctx := context.Background()
	testPartitionSetup(t, ctx, b)
	cleanupPartitions(t, ctx, b)

	// Create partitions 0, 2, 5 (gaps at 1, 3, 4)
	createTestPartition(t, ctx, b, "kv_events_0000", 1, 10_000_000)
	createTestPartition(t, ctx, b, "kv_events_0002", 20_000_001, 30_000_000)
	createTestPartition(t, ctx, b, "kv_events_0005", 50_000_001, 60_000_000)

	setSequencePosition(t, ctx, b, 1)

	// Target 60,000,000 - should create partitions 1, 3, 4
	created, err := b.EnsurePartitionCoverage(ctx, 60_000_000)
	if err != nil {
		t.Fatalf("EnsurePartitionCoverage failed: %v", err)
	}

	if created != 3 {
		t.Errorf("Expected 3 partitions created, got %d", created)
	}

	partitions, _ := b.GetActualPartitionBoundaries(ctx)
	if len(partitions) != 6 {
		t.Errorf("Expected 6 partitions total, got %d", len(partitions))
	}
}

func TestEnsurePartitionCoverage_GapAtStart(t *testing.T) {
	b := testBackend(t)
	defer b.pool.Close()

	ctx := context.Background()
	testPartitionSetup(t, ctx, b)
	cleanupPartitions(t, ctx, b)

	// Create partitions 2, 3, 4 (partitions 0, 1 missing)
	createTestPartition(t, ctx, b, "kv_events_0002", 20_000_001, 30_000_000)
	createTestPartition(t, ctx, b, "kv_events_0003", 30_000_001, 40_000_000)
	createTestPartition(t, ctx, b, "kv_events_0004", 40_000_001, 50_000_000)

	setSequencePosition(t, ctx, b, 1)

	// Target 25,000,000 - should create partitions 0 and 1
	created, err := b.EnsurePartitionCoverage(ctx, 25_000_000)
	if err != nil {
		t.Fatalf("EnsurePartitionCoverage failed: %v", err)
	}

	if created != 2 {
		t.Errorf("Expected 2 partitions created, got %d", created)
	}
}

// ============================================================
// EnsurePartitionCoverage Tests - Name/Boundary Mismatch (THE CRITICAL BUG)
// ============================================================

func TestEnsurePartitionCoverage_NameBoundaryMismatch(t *testing.T) {
	b := testBackend(t)
	defer b.pool.Close()

	ctx := context.Background()
	testPartitionSetup(t, ctx, b)
	cleanupPartitions(t, ctx, b)

	// Create partition with mismatched name/boundary:
	// kv_events_0424 exists with boundaries for partition 401
	// Name suggests [4,240,000,001 - 4,250,000,000] but actual is [4,010,000,001 - 4,020,000,000]
	createTestPartitionPGOnly(t, ctx, b, "kv_events_0424", 4_010_000_001, 4_020_000_000)

	// Set sequence to where we need partition 424's boundaries
	setSequencePosition(t, ctx, b, 4_240_000_000)

	// Target 4,250,000,000 - should create new partition with unique name
	// because kv_events_0424 already exists with different boundaries
	created, err := b.EnsurePartitionCoverage(ctx, 4_250_000_000)
	if err != nil {
		t.Fatalf("EnsurePartitionCoverage failed: %v", err)
	}

	if created != 1 {
		t.Errorf("Expected 1 partition created, got %d", created)
	}

	// Verify a partition covering [4,240,000,001 - 4,250,000,000] was created
	partitions, _ := b.GetActualPartitionBoundaries(ctx)

	found := false
	for _, p := range partitions {
		if p.MinEventID == 4_240_000_001 && p.MaxEventID == 4_250_000_000 {
			found = true
			// Verify it has a unique name (not kv_events_0424)
			if p.Name == "kv_events_0424" {
				t.Error("Should have used unique name for collision")
			}
			t.Logf("New partition name: %s", p.Name)
			break
		}
	}

	if !found {
		t.Error("Missing partition for range [4,240,000,001 - 4,250,000,000]")
	}
}

func TestEnsurePartitionCoverage_MultipleNameMismatches(t *testing.T) {
	b := testBackend(t)
	defer b.pool.Close()

	ctx := context.Background()
	testPartitionSetup(t, ctx, b)
	cleanupPartitions(t, ctx, b)

	// Create partitions with misaligned names/boundaries
	createTestPartitionPGOnly(t, ctx, b, "kv_events_0400", 1, 10_000_000)          // correct
	createTestPartitionPGOnly(t, ctx, b, "kv_events_0401", 10_000_001, 20_000_000) // correct
	createTestPartitionPGOnly(t, ctx, b, "kv_events_0424", 20_000_001, 30_000_000) // NAME MISMATCH - should be 0002
	createTestPartitionPGOnly(t, ctx, b, "kv_events_0425", 30_000_001, 40_000_000) // NAME MISMATCH - should be 0003

	setSequencePosition(t, ctx, b, 40_000_001)

	// Target 50,000,000 - need partition 4 covering [40,000,001 - 50,000,000]
	created, err := b.EnsurePartitionCoverage(ctx, 50_000_000)
	if err != nil {
		t.Fatalf("EnsurePartitionCoverage failed: %v", err)
	}

	if created != 1 {
		t.Errorf("Expected 1 partition created, got %d", created)
	}

	// Verify the new partition covers the needed range
	partitions, _ := b.GetActualPartitionBoundaries(ctx)
	found := false
	for _, p := range partitions {
		if p.MinEventID == 40_000_001 && p.MaxEventID == 50_000_000 {
			found = true
			break
		}
	}
	if !found {
		t.Error("Missing partition for range [40,000,001 - 50,000,000]")
	}
}

// ============================================================
// EnsurePartitionCoverage Tests - Metadata vs PostgreSQL Mismatch
// ============================================================

func TestEnsurePartitionCoverage_MetadataWithoutPartition(t *testing.T) {
	b := testBackend(t)
	defer b.pool.Close()

	ctx := context.Background()
	testPartitionSetup(t, ctx, b)
	cleanupPartitions(t, ctx, b)

	// Create partition 0 and 1 normally
	createTestPartition(t, ctx, b, "kv_events_0000", 1, 10_000_000)
	createTestPartition(t, ctx, b, "kv_events_0001", 10_000_001, 20_000_000)

	// Create ONLY metadata for partition 2 (no actual PostgreSQL partition)
	createTestPartitionMetadataOnly(t, ctx, b, "kv_events_0002", 20_000_001, 30_000_000)

	setSequencePosition(t, ctx, b, 25_000_000)

	// Target 35,000,000 - should detect missing partition and create it
	// (EnsurePartitionCoverage uses actual boundaries, not metadata)
	created, err := b.EnsurePartitionCoverage(ctx, 35_000_000)
	if err != nil {
		t.Fatalf("EnsurePartitionCoverage failed: %v", err)
	}

	// Should create partitions 2 and 3
	if created != 2 {
		t.Errorf("Expected 2 partitions created, got %d", created)
	}

	partitions, _ := b.GetActualPartitionBoundaries(ctx)
	if len(partitions) != 4 {
		t.Errorf("Expected 4 actual partitions, got %d", len(partitions))
	}
}

func TestEnsurePartitionCoverage_PartitionWithoutMetadata(t *testing.T) {
	b := testBackend(t)
	defer b.pool.Close()

	ctx := context.Background()
	testPartitionSetup(t, ctx, b)
	cleanupPartitions(t, ctx, b)

	// Create partitions in PostgreSQL only (no metadata)
	createTestPartitionPGOnly(t, ctx, b, "kv_events_0000", 1, 10_000_000)
	createTestPartitionPGOnly(t, ctx, b, "kv_events_0001", 10_000_001, 20_000_000)
	createTestPartitionPGOnly(t, ctx, b, "kv_events_0002", 20_000_001, 30_000_000)

	setSequencePosition(t, ctx, b, 25_000_000)

	// Target 35,000,000 - should use actual partitions (not create duplicates)
	created, err := b.EnsurePartitionCoverage(ctx, 35_000_000)
	if err != nil {
		t.Fatalf("EnsurePartitionCoverage failed: %v", err)
	}

	// Should only create partition 3
	if created != 1 {
		t.Errorf("Expected 1 partition created, got %d", created)
	}
}

func TestEnsurePartitionCoverage_MetadataWrongBoundaries(t *testing.T) {
	b := testBackend(t)
	defer b.pool.Close()

	ctx := context.Background()
	testPartitionSetup(t, ctx, b)
	cleanupPartitions(t, ctx, b)

	// Create partition 0 and 1 normally
	createTestPartition(t, ctx, b, "kv_events_0000", 1, 10_000_000)
	createTestPartition(t, ctx, b, "kv_events_0001", 10_000_001, 20_000_000)

	// Create partition 2 in PostgreSQL with one boundary, metadata with another
	createTestPartitionPGOnly(t, ctx, b, "kv_events_0002", 20_000_001, 30_000_000)       // actual
	createTestPartitionMetadataOnly(t, ctx, b, "kv_events_0002", 15_000_001, 25_000_000) // wrong metadata

	setSequencePosition(t, ctx, b, 25_000_000)

	// EnsurePartitionCoverage should use actual boundaries and see partition 2 covers the range
	created, err := b.EnsurePartitionCoverage(ctx, 35_000_000)
	if err != nil {
		t.Fatalf("EnsurePartitionCoverage failed: %v", err)
	}

	// Should only create partition 3
	if created != 1 {
		t.Errorf("Expected 1 partition created, got %d", created)
	}
}

// ============================================================
// EnsurePartitionCoverage Tests - Overlap Detection
// ============================================================

func TestEnsurePartitionCoverage_PartialOverlapDetected(t *testing.T) {
	b := testBackend(t)
	defer b.pool.Close()

	ctx := context.Background()
	testPartitionSetup(t, ctx, b)
	cleanupPartitions(t, ctx, b)

	// Create a partition that partially overlaps where we need one
	// Partition covers [15,000,001 - 25,000,000] which overlaps partition 2's range [20,000,001 - 30,000,000]
	createTestPartitionPGOnly(t, ctx, b, "kv_events_weird", 15_000_001, 25_000_000)
	createTestPartitionPGOnly(t, ctx, b, "kv_events_0000", 1, 10_000_000)
	createTestPartitionPGOnly(t, ctx, b, "kv_events_0001", 10_000_001, 15_000_000)

	setSequencePosition(t, ctx, b, 27_000_000)

	// Target 35,000,000 - need partition covering [20,000,001 - 30,000,000]
	// But kv_events_weird overlaps this range
	created, err := b.EnsurePartitionCoverage(ctx, 35_000_000)
	if err != nil {
		t.Fatalf("EnsurePartitionCoverage failed: %v", err)
	}

	// Should skip partition 2 due to overlap (logs error), but create partition 3
	t.Logf("Partitions created: %d (expected to skip overlapping range)", created)

	// Verify partition 3 was created
	partitions, _ := b.GetActualPartitionBoundaries(ctx)
	found := false
	for _, p := range partitions {
		if p.MinEventID == 30_000_001 && p.MaxEventID == 40_000_000 {
			found = true
			break
		}
	}
	if !found {
		t.Error("Missing partition for range [30,000,001 - 40,000,000]")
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
	createTestPartitionPGOnly(t, ctx, b, "kv_events_0000", 1, 10_000_000)
	createTestPartitionPGOnly(t, ctx, b, "kv_events_0001", 10_000_001, 20_000_000)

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
		if m.Name == "kv_events_0000" {
			if m.MinEventID != 1 || m.MaxEventID != 10_000_000 {
				t.Errorf("kv_events_0000 metadata has wrong boundaries: [%d, %d]", m.MinEventID, m.MaxEventID)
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
	createTestPartition(t, ctx, b, "kv_events_0000", 1, 10_000_000)

	// Create stale metadata for partition that doesn't exist
	createTestPartitionMetadataOnly(t, ctx, b, "kv_events_0099", 990_000_001, 1_000_000_000)

	// Sync metadata
	err := b.SyncPartitionMetadata(ctx)
	if err != nil {
		t.Fatalf("SyncPartitionMetadata failed: %v", err)
	}

	// Verify stale metadata was removed
	metadata, _ := b.GetPartitions(ctx)
	for _, m := range metadata {
		if m.Name == "kv_events_0099" {
			t.Error("Stale metadata for kv_events_0099 was not removed")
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
	createTestPartitionPGOnly(t, ctx, b, "kv_events_0000", 1, 10_000_000)

	// Create metadata with WRONG boundaries
	createTestPartitionMetadataOnly(t, ctx, b, "kv_events_0000", 999, 9_999_999)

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

	if metadata[0].MinEventID != 1 || metadata[0].MaxEventID != 10_000_000 {
		t.Errorf("Metadata not fixed: [%d, %d], expected [1, 10000000]",
			metadata[0].MinEventID, metadata[0].MaxEventID)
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

	// Reset sequence to start (is_called = false means position is 1)
	_, _ = b.pool.Exec(ctx, `SELECT setval('kv_events_event_id_seq', 1, false)`)

	// Target 10,000,000 - should create partition 0
	created, err := b.EnsurePartitionCoverage(ctx, 10_000_000)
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
	createTestPartition(t, ctx, b, "kv_events_0000", 1, 10_000_000)

	// Sequence at exactly 10,000,000 (boundary between partitions 0 and 1)
	setSequencePosition(t, ctx, b, 10_000_000)

	// Target exactly 20,000,000
	created, err := b.EnsurePartitionCoverage(ctx, 20_000_000)
	if err != nil {
		t.Fatalf("EnsurePartitionCoverage failed: %v", err)
	}

	// Should create partition 1
	if created != 1 {
		t.Errorf("Expected 1 partition created, got %d", created)
	}
}

func TestEnsurePartitionCoverage_LargeGap(t *testing.T) {
	b := testBackend(t)
	defer b.pool.Close()

	ctx := context.Background()
	testPartitionSetup(t, ctx, b)
	cleanupPartitions(t, ctx, b)

	// Create only partition 0
	createTestPartition(t, ctx, b, "kv_events_0000", 1, 10_000_000)

	setSequencePosition(t, ctx, b, 1)

	// Target 100,000,000 - should create partitions 1-9 (9 partitions)
	created, err := b.EnsurePartitionCoverage(ctx, 100_000_000)
	if err != nil {
		t.Fatalf("EnsurePartitionCoverage failed: %v", err)
	}

	if created != 9 {
		t.Errorf("Expected 9 partitions created, got %d", created)
	}

	partitions, _ := b.GetActualPartitionBoundaries(ctx)
	if len(partitions) != 10 {
		t.Errorf("Expected 10 partitions total, got %d", len(partitions))
	}
}

func TestEnsurePartitionCoverage_Idempotent(t *testing.T) {
	b := testBackend(t)
	defer b.pool.Close()

	ctx := context.Background()
	testPartitionSetup(t, ctx, b)
	cleanupPartitions(t, ctx, b)

	setSequencePosition(t, ctx, b, 1)

	// First call
	created1, err := b.EnsurePartitionCoverage(ctx, 25_000_000)
	if err != nil {
		t.Fatalf("First EnsurePartitionCoverage failed: %v", err)
	}

	// Second call with same target
	created2, err := b.EnsurePartitionCoverage(ctx, 25_000_000)
	if err != nil {
		t.Fatalf("Second EnsurePartitionCoverage failed: %v", err)
	}

	if created2 != 0 {
		t.Errorf("Expected 0 partitions on second call, got %d", created2)
	}

	t.Logf("First call created %d, second call created %d", created1, created2)
}
