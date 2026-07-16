// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"encoding/json"
	"os"
	"testing"

	"github.com/Azure/dovetail/backend/postgres"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRevisionSnapshotUsesExplicitStorageEstimates(t *testing.T) {
	t.Parallel()

	payload, err := json.Marshal(RevisionSnapshot{
		TotalEventRowsEstimate:        9000000,
		CompactionPendingRowsEstimate: 8800000,
		StorageEstimateSource:         "postgres_planner",
		StorageEstimateAvailable:      true,
	})
	require.NoError(t, err)

	text := string(payload)
	assert.Contains(t, text, `"total_event_rows_estimate":9000000`)
	assert.Contains(t, text, `"compaction_pending_rows_estimate":8800000`)
	assert.Contains(t, text, `"storage_estimate_available":true`)
	assert.Contains(t, text, `"total_revisions":0`)
	assert.Contains(t, text, `"compaction_pending_rows":0`)
}

func TestEstimateEventRowsUsesPlannerWithoutScanning(t *testing.T) {
	pool := compactTestPool(t)
	dbURL := os.Getenv("TEST_DATABASE_URL")
	if dbURL == "" {
		dbURL = "postgres://postgres:postgres@localhost:5432/dovetail_test?sslmode=disable"
	}
	be, err := postgres.NewBackend(dbURL, postgres.DefaultPoolConfig())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, be.Close()) })

	ctx := context.Background()
	_, err = pool.Exec(ctx, `TRUNCATE kv_events RESTART IDENTITY CASCADE`)
	require.NoError(t, err)
	_, err = pool.Exec(ctx, `
		INSERT INTO kv_events (revision, key, value, event_type)
		SELECT i, ('key-' || i)::bytea, 'value', 0 FROM generate_series(1, 1000) i;
		ANALYZE kv_events
	`)
	require.NoError(t, err)

	allRows, err := estimateEventRows(ctx, pool, `SELECT 1 FROM kv_events`)
	require.NoError(t, err)
	require.InDelta(t, 1000, allRows, 50)

	oldRows, err := estimateEventRows(ctx, pool,
		`SELECT 1 FROM kv_events WHERE revision < $1`, int64(501))
	require.NoError(t, err)
	require.InDelta(t, 500, oldRows, 100)
}
