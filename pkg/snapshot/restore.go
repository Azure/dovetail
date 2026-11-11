// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package snapshot

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/backend/postgres"

	"github.com/Azure/dovetail/proto/etcd/leasepb"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// RestoreOptions contains options for restoring a snapshot.
type RestoreOptions struct {
	// Force clears existing data before restore if true.
	// If false and data exists, restore will fail.
	Force bool

	// DryRun reports what would be restored without modifying the database.
	DryRun         bool
	ConfirmOffline bool
}

// Restorer restores etcd bbolt snapshots into dovetail's PostgreSQL backend.
type Restorer struct {
	pool *pgxpool.Pool
	opts RestoreOptions
}

// NewRestorer creates a new restorer with the given PostgreSQL connection pool.
func NewRestorer(pool *pgxpool.Pool, opts RestoreOptions) *Restorer {
	return &Restorer{
		pool: pool,
		opts: opts,
	}
}

// Restore restores the snapshot file at the given path into the database.
func (r *Restorer) Restore(ctx context.Context, snapshotPath string) error {
	// Open the snapshot for reading
	reader, err := NewReader(snapshotPath)
	if err != nil {
		return fmt.Errorf("failed to open snapshot: %w", err)
	}
	defer reader.Close()

	// Dry-run mode: report snapshot contents without modifying the database
	if r.opts.DryRun {
		return r.dryRun(reader)
	}

	manager, err := postgres.NewRevisionCoordinator(ctx, r.pool, backend.RevisionExecutionLimits{MaxStatements: 16, StatementTimeout: 30 * time.Second, IdleTimeout: 30 * time.Second})
	if err != nil {
		return err
	}
	state, err := manager.LoadRevisionState(ctx)
	if err != nil {
		return err
	}
	if state.Active && !r.opts.ConfirmOffline {
		return backend.ErrRevisionOfflineRequired
	}

	// Check if data exists
	hasData, err := r.hasExistingData(ctx)
	if err != nil {
		return fmt.Errorf("failed to check for existing data: %w", err)
	}

	if hasData {
		if !r.opts.Force {
			return errors.New("database contains existing data; use --force to clear and restore")
		}
	}
	if state.Active {
		return manager.RunOfflineRevisionMaintenance(ctx, r.opts.ConfirmOffline, func(tx pgx.Tx) (int64, error) {
			return r.restoreTransaction(ctx, tx, reader, hasData, true)
		})
	}

	// Begin a transaction for the restore
	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return fmt.Errorf("failed to begin transaction: %w", err)
	}
	defer tx.Rollback(ctx)
	if _, err := r.restoreTransaction(ctx, tx, reader, hasData, false); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (r *Restorer) restoreTransaction(ctx context.Context, tx pgx.Tx, reader *Reader, clear, fenced bool) (int64, error) {
	if clear {
		if err := r.clearData(ctx, tx); err != nil {
			return 0, err
		}
	}
	var err error

	// A range-partitioned kv_events needs partitions for the snapshot's
	// revisions before they are inserted.
	snapshotMin, err := reader.GetMinRevision()
	if err != nil {
		return 0, fmt.Errorf("failed to read snapshot revision range: %w", err)
	}
	snapshotMax, err := reader.GetMaxRevision()
	if err != nil {
		return 0, fmt.Errorf("failed to read snapshot revision range: %w", err)
	}
	if err := postgres.EnsureKVEventsCoverage(ctx, tx, snapshotMin, snapshotMax); err != nil {
		return 0, err
	}

	// Track statistics
	var eventCount, leaseCount int64
	var maxRevision, maxEventID int64

	// Track the latest event per key for kv_latest
	latestEvents := make(map[string]latestEventInfo)

	// Restore all events
	err = reader.ForEachKey(func(entry *KeyValueEntry) error {
		eventCount++
		eventID := eventCount // Use sequential event IDs

		maxRevision = max(maxRevision, entry.MainRev, entry.KV.ModRevision, entry.KV.CreateRevision)
		if eventID > maxEventID {
			maxEventID = eventID
		}

		// Determine event type
		eventType := int16(0) // PUT
		if entry.IsTombstone {
			eventType = 1 // DELETE
		}

		// Get lease ID from the KeyValue
		var leaseID *int64
		if entry.KV.Lease != 0 {
			l := entry.KV.Lease
			leaseID = &l
		}

		// Insert into kv_events
		_, err := tx.Exec(ctx, `
			INSERT INTO kv_events (
				event_id, revision, key, value, event_type,
				lease_id, create_revision, mod_revision, version
			) OVERRIDING SYSTEM VALUE VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
		`,
			eventID,
			entry.MainRev,
			entry.KV.Key,
			entry.KV.Value,
			eventType,
			leaseID,
			entry.KV.CreateRevision,
			entry.KV.ModRevision,
			entry.KV.Version,
		)
		if err != nil {
			return fmt.Errorf("failed to insert event at revision %d: %w", entry.MainRev, err)
		}

		// Track latest event per key
		keyStr := string(entry.KV.Key)
		existing, exists := latestEvents[keyStr]
		var prevEventID int64
		if exists {
			prevEventID = existing.eventID
		}
		if !exists || entry.MainRev > existing.revision {
			var leaseIDVal int64
			if leaseID != nil {
				leaseIDVal = *leaseID
			}
			latestEvents[keyStr] = latestEventInfo{
				eventID:        eventID,
				revision:       entry.MainRev,
				modRevision:    entry.KV.ModRevision,
				createRevision: entry.KV.CreateRevision,
				leaseID:        leaseIDVal,
				version:        entry.KV.Version,
				eventType:      eventType,
				prevEventID:    prevEventID,
			}
		}

		// If key has a lease, record the key-lease mapping
		if leaseID != nil {
			_, err := tx.Exec(ctx, `
				INSERT INTO kv_key_leases (lease_id, key)
				VALUES ($1, $2)
				ON CONFLICT DO NOTHING
			`, *leaseID, entry.KV.Key)
			if err != nil {
				return fmt.Errorf("failed to insert key-lease mapping: %w", err)
			}
		}

		return nil
	})
	if err != nil {
		return 0, fmt.Errorf("failed to restore events: %w", err)
	}

	// Insert kv_latest entries
	for keyStr, info := range latestEvents {
		// kv_latest is metadata-only; the value lives in kv_events and is
		// fetched at read time by joining on event_id.
		_, err := tx.Exec(ctx, `
			INSERT INTO kv_latest (key, event_id, revision, mod_revision, create_revision, lease_id, version, event_type, prev_event_id)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
		`, []byte(keyStr), info.eventID, info.revision, info.modRevision, info.createRevision, info.leaseID, info.version, info.eventType, info.prevEventID)
		if err != nil {
			return 0, fmt.Errorf("failed to insert latest entry for key: %w", err)
		}
	}

	// Restore leases
	err = reader.ForEachLease(func(lease *leasepb.Lease) error {
		leaseCount++

		// Calculate expires_at from TTL
		expiresAt := time.Now().Add(time.Duration(lease.TTL) * time.Second)

		_, err := tx.Exec(ctx, `
			INSERT INTO kv_leases (lease_id, ttl_seconds, expires_at)
			VALUES ($1, $2, $3)
		`, lease.ID, int32(lease.TTL), expiresAt)
		if err != nil {
			return fmt.Errorf("failed to insert lease %d: %w", lease.ID, err)
		}

		return nil
	})
	if err != nil {
		return 0, fmt.Errorf("failed to restore leases: %w", err)
	}

	// Get metadata for compaction info
	meta, err := reader.GetMetadata()
	if err != nil {
		return 0, fmt.Errorf("failed to get snapshot metadata: %w", err)
	}

	// Update compaction state
	_, err = tx.Exec(ctx, `
		INSERT INTO kv_compaction (id, compacted_revision)
		VALUES (1, $1)
		ON CONFLICT (id) DO UPDATE SET compacted_revision = $1
	`, meta.FinishedCompactRev)
	if err != nil {
		return 0, fmt.Errorf("failed to update compaction state: %w", err)
	}

	// Reset the event_id sequence to continue from max
	if maxEventID > 0 {
		_, err = tx.Exec(ctx, `SELECT setval('kv_events_event_id_seq', GREATEST(last_value,$1), true) FROM kv_events_event_id_seq`, maxEventID)
		if err != nil {
			return 0, fmt.Errorf("failed to advance event_id sequence: %w", err)
		}
	}

	// Reset the revision sequence to continue from max revision
	if !fenced && maxRevision > 0 {
		_, err = tx.Exec(ctx, `SELECT setval('revision_seq', $1, true)`, maxRevision)
		if err != nil {
			return 0, fmt.Errorf("failed to reset revision sequence: %w", err)
		}
	}

	if fenced {
		return max(maxRevision, meta.FinishedCompactRev), nil
	}
	// Update revision watermark so the server reports the correct revision
	_, err = tx.Exec(ctx, `
		UPDATE revision_watermark SET visible_revision = $1, updated_at = NOW()
	`, maxRevision)
	if err != nil {
		return 0, fmt.Errorf("failed to update revision watermark: %w", err)
	}

	return maxRevision, nil
}

type latestEventInfo struct {
	eventID        int64
	revision       int64
	modRevision    int64
	createRevision int64
	leaseID        int64
	version        int64
	eventType      int16
	prevEventID    int64
}

// hasExistingData checks if the database contains any existing data.
func (r *Restorer) hasExistingData(ctx context.Context) (bool, error) {
	var exists bool
	err := r.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM kv_events LIMIT 1)`).Scan(&exists)
	if err != nil {
		return false, err
	}
	return exists, nil
}

// clearData removes all existing data from the database.
func (r *Restorer) clearData(ctx context.Context, tx pgx.Tx) error {

	// Clear tables in dependency order
	tables := []string{
		"kv_key_leases",
		"kv_latest",
		"watch_registry_ack",
		"kv_events",
		"kv_leases",
		"kv_compaction",
	}

	for _, table := range tables {
		_, err := tx.Exec(ctx, fmt.Sprintf("TRUNCATE TABLE %s CASCADE", table))
		if err != nil {
			return fmt.Errorf("clear snapshot table %s: %w", table, err)
		}
	}

	return nil
}

// dryRun reports snapshot contents without modifying the database.
func (r *Restorer) dryRun(reader *Reader) error {
	keyCount, err := reader.GetKeyCount()
	if err != nil {
		return fmt.Errorf("failed to get key count: %w", err)
	}

	leaseCount, err := reader.GetLeaseCount()
	if err != nil {
		return fmt.Errorf("failed to get lease count: %w", err)
	}

	minRev, err := reader.GetMinRevision()
	if err != nil {
		return fmt.Errorf("failed to get min revision: %w", err)
	}

	maxRev, err := reader.GetMaxRevision()
	if err != nil {
		return fmt.Errorf("failed to get max revision: %w", err)
	}

	meta, err := reader.GetMetadata()
	if err != nil {
		return fmt.Errorf("failed to get metadata: %w", err)
	}

	fmt.Printf("Dry-run: snapshot contains %d keys, %d leases\n", keyCount, leaseCount)
	fmt.Printf("  Revision range: %d - %d\n", minRev, maxRev)
	fmt.Printf("  Compacted revision: %d\n", meta.FinishedCompactRev)
	fmt.Printf("  Term: %d\n", meta.Term)

	return nil
}
