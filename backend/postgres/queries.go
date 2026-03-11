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

// GetRevisionSequencePosition returns the current position of the revision_seq sequence.
// This reflects the highest revision block that has been allocated (not committed).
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
