// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"fmt"
)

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
