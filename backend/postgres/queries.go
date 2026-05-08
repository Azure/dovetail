// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/Azure/dovetail/backend"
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

// queueWatchIndexUnnest adds a single unnest-based bulk INSERT for all watch index
// entries to the given pgx.Batch. This replaces N individual INSERT statements with
// one INSERT ... SELECT FROM unnest(...) call, reducing parse overhead and network
// round-trips within the batch.
func queueWatchIndexUnnest(batch *pgx.Batch, entries []*backend.WatchIndexEntry) {
	if len(entries) == 0 {
		return
	}

	n := len(entries)
	patternTypes := make([]int16, n)
	patternKeys := make([][]byte, n)
	revisions := make([]int64, n)
	sequences := make([]int64, n)
	eventKeys := make([][]byte, n)
	eventTypes := make([]int16, n)
	eventValues := make([][]byte, n)
	createRevisions := make([]int64, n)
	modRevisions := make([]int64, n)
	versions := make([]int64, n)
	leaseIDs := make([]int64, n)
	eventIDs := make([]int64, n)
	prevEventIDs := make([]int64, n)

	for i, w := range entries {
		patternTypes[i] = int16(w.PatternType)
		patternKeys[i] = w.PatternKey
		revisions[i] = w.Revision
		sequences[i] = w.Sequence
		eventKeys[i] = w.EventKey
		eventTypes[i] = int16(w.EventType)
		eventValues[i] = w.EventValue
		createRevisions[i] = w.CreateRevision
		modRevisions[i] = w.ModRevision
		versions[i] = w.Version
		leaseIDs[i] = w.LeaseID
		eventIDs[i] = w.EventID
		prevEventIDs[i] = w.PrevEventID
	}

	batch.Queue(`
		INSERT INTO kv_watch_index
			(pattern_type, pattern_key, revision, sequence, event_key, event_type,
			 event_value, create_revision, mod_revision, version, lease_id, event_id, prev_event_id)
		SELECT * FROM unnest(
			$1::smallint[], $2::bytea[], $3::bigint[], $4::bigint[], $5::bytea[], $6::smallint[],
			$7::bytea[], $8::bigint[], $9::bigint[], $10::bigint[], $11::bigint[], $12::bigint[], $13::bigint[]
		)
	`, patternTypes, patternKeys, revisions, sequences, eventKeys, eventTypes,
		eventValues, createRevisions, modRevisions, versions, leaseIDs, eventIDs, prevEventIDs)
}
