// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Azure/dovetail/backend/postgres"
	"github.com/Azure/dovetail/pkg/logger"
)

const (
	// compactionTimeout is the context timeout for the CompactEvents RPC.
	compactionTimeout = 10 * time.Second

	// compactionTickerInterval is how often the background compaction worker
	// runs row-level compaction and auto-compaction checks.
	compactionTickerInterval = 1 * time.Second

	// autoAdvanceCompactedGap is the number of revisions behind the current
	// revision at which the compacted revision is automatically advanced.
	// Keeping compaction ~100k revisions behind avoids deleting recent data
	// while still allowing reasonable historical queries.
	autoAdvanceCompactedGap = 100000

	// defaultCompactionBatchSize is the number of rows deleted per batch
	// during background compaction. Small batches avoid long-running transactions
	// that block autovacuum and concurrent queries.
	defaultCompactionBatchSize = 1000

	// defaultCompactionWorkMem is the work_mem setting for Phase 3 anti-join
	// queries. Phase 3 joins kv_events against kv_latest and kv_watch_index;
	// if the hash tables spill to temp files the query slows drastically.
	defaultCompactionWorkMem = "256MB"

	// compactionBatchSleep is the sleep between compaction batches.
	// Prevents compaction from monopolizing I/O and CPU.
	compactionBatchSleep = 10 * time.Millisecond
)

// CompactEvents updates the compacted revision and returns immediately.
// Actual data cleanup is handled by background row-level compaction in compactEventRows.
func (s *Store) CompactEvents(ctx context.Context, compactRevision int64) error {
	ctx, cancel := context.WithTimeout(ctx, compactionTimeout)
	defer cancel()
	return s.SetCompactedRevision(ctx, compactRevision)
}

// backgroundCompactionWorker runs periodic maintenance tasks including
// row-level compaction and auto-compaction revision updates.
func (s *Store) backgroundCompactionWorker(ctx context.Context) {
	defer s.wg.Done()

	// A negative compaction interval disables background compaction entirely.
	// This is useful for diagnostics to confirm whether compaction is causing
	// issues (e.g., PrevKv=nil errors from prematurely deleted events).
	if s.compactionInterval < 0 {
		logger.InfoContext(ctx, "Background compaction disabled (negative compaction interval)")
		return
	}

	interval := compactionTickerInterval
	if s.compactionInterval > 0 {
		interval = s.compactionInterval
	}
	t := time.NewTicker(interval)
	defer t.Stop()

	logger.InfoContext(ctx, "Background compaction worker started")

	for {
		select {
		case <-ctx.Done():
			logger.InfoContext(ctx, "Background compaction worker context cancelled")
			return
		case <-t.C:
			// Run row-level compaction (postgres only)
			s.compactEventRows(ctx)

			// Auto-advance compacted revision to keep it reasonably current
			gap := int64(autoAdvanceCompactedGap)
			if s.compactionGap > 0 {
				gap = s.compactionGap
			}
			newCompactRev := s.Revision() - gap

			// Cap at minimum active watcher cursor to avoid compacting data
			// that watchers still need for PrevKv lookups. Watch index entries
			// and their referenced kv_events rows must survive until all
			// watchers have delivered them.
			if fn := s.minActiveRevisionFn; fn != nil {
				if minRev := fn(); minRev > 0 && newCompactRev >= minRev {
					newCompactRev = minRev - 1
					if logger.IsDebug() {
						logger.DebugContext(ctx, "Compaction auto-advance capped by active watcher",
							"cappedRevision", newCompactRev, "minWatcherRevision", minRev)
					}
				}
			}

			if newCompactRev > s.CompactedRevision() {
				if err := s.SetCompactedRevision(ctx, newCompactRev); err != nil && !errors.Is(err, errAlreadyCompacted) {
					logger.WarnContext(ctx, "Background compaction failed for revision", "revision", newCompactRev, "error", err.Error())
				}
			}
		}
	}
}

// compactEventRows performs background row-level deletion of compacted data.
// It deletes rows in three phases, each in small batches to avoid blocking:
//
//  1. Delete tombstones from kv_latest (event_type=1 below compacted revision)
//  2. Delete old watch index entries below compacted revision (BEFORE Phase 3
//     so that surviving entries bound the Phase 3 anti-join scan)
//  3. Delete old events from kv_events not referenced by kv_latest or surviving
//     kv_watch_index entries. Uses a PK-based anti-join on kv_latest (l.key = e.key)
//     to avoid secondary indexes, enabling HOT updates on kv_latest. Preserves
//     both the current and immediate predecessor event per live key, plus events
//     still needed by surviving watch index entries for PrevKv lookups.
//
// The incremental frontier is supplemented by a bounded orphan sweep that
// revisits rows which were temporarily protected by a reference. Both cursors
// are memory-only and safely restart from zero.
func (s *Store) compactEventRows(ctx context.Context) {
	// Only postgres backend supports row-level compaction
	pgBackend, ok := s.backend.(*postgres.Backend)
	if !ok {
		return
	}

	compactedRev := s.CompactedRevision()
	if compactedRev <= 0 {
		return
	}

	lastCleaned := atomic.LoadInt64(&s.lastCleanedRevision)
	batchSize := s.compactionBatchSize
	if batchSize <= 0 {
		batchSize = defaultCompactionBatchSize
	}

	pool := pgBackend.GetPool()
	if compactedRev > lastCleaned {
		s.compactIncrementalEventRows(ctx, pool, lastCleaned, compactedRev, batchSize)
	}

	if err := s.sweepOrphanEventRows(ctx, pool, productionCompactionTables, compactedRev, batchSize); err != nil && ctx.Err() == nil {
		logger.WarnContext(ctx, "Compaction: failed to sweep orphaned kv_events rows",
			"error", err, "compacted_revision", compactedRev)
	}
}

func (s *Store) compactIncrementalEventRows(ctx context.Context, pool *pgxpool.Pool, lastCleaned, compactedRev int64, batchSize int) {

	// Phase 1: Delete tombstones from kv_latest
	// Tombstones (event_type=1) below compacted revision can be safely removed.
	atomic.StoreInt64(&s.compactionPhase, 1)
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		result, err := pool.Exec(ctx, `
			DELETE FROM kv_latest WHERE ctid IN (
				SELECT ctid FROM kv_latest WHERE event_type = 1 AND revision < $1 LIMIT $2
			)
		`, compactedRev, batchSize)
		if err != nil {
			logger.WarnContext(ctx, "Compaction: failed to delete kv_latest tombstones",
				"error", err, "compacted_revision", compactedRev)
			return
		}

		if result.RowsAffected() < int64(batchSize) {
			atomic.AddInt64(&s.compactionDeletedTotal, result.RowsAffected())
			break // Done with this phase
		}
		atomic.AddInt64(&s.compactionDeletedTotal, result.RowsAffected())
		time.Sleep(compactionBatchSleep)
	}

	// Phase 2: Delete old watch index entries (BEFORE kv_events deletion)
	// Must run before Phase 3 so that surviving watch index entries are bounded
	// and the Phase 3 anti-join against kv_watch_index.prev_event_id is efficient.
	atomic.StoreInt64(&s.compactionPhase, 2)
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		result, err := pool.Exec(ctx, `
			DELETE FROM kv_watch_index WHERE ctid IN (
				SELECT ctid FROM kv_watch_index WHERE revision < $1 LIMIT $2
			)
		`, compactedRev, batchSize)
		if err != nil {
			logger.WarnContext(ctx, "Compaction: failed to delete kv_watch_index rows",
				"error", err, "compacted_revision", compactedRev)
			return
		}

		if result.RowsAffected() < int64(batchSize) {
			atomic.AddInt64(&s.compactionDeletedTotal, result.RowsAffected())
			break // Done with this phase
		}
		atomic.AddInt64(&s.compactionDeletedTotal, result.RowsAffected())
		time.Sleep(compactionBatchSleep)
	}

	// Phase 3: Delete old events from kv_events not referenced by kv_latest
	// or surviving kv_watch_index entries.
	// Uses a PK-based anti-join on kv_latest (l.key = e.key) to avoid secondary
	// indexes, enabling HOT updates on kv_latest (fillfactor=70 leaves room for
	// in-page updates as long as no indexed columns change):
	//
	//   NOT EXISTS (SELECT 1 FROM kv_latest l
	//               WHERE l.key = e.key
	//                 AND (l.event_id = e.event_id OR l.prev_event_id = e.event_id))
	atomic.StoreInt64(&s.compactionPhase, 3)
	//
	// Invariant: prev_event_id in kv_latest always references the same key's prior
	// event (set by the UPSERT: prev_event_id = kv_latest.event_id ON CONFLICT).
	// Therefore joining on l.key = e.key is sufficient to scope the anti-join
	// without needing a separate index on event_id or prev_event_id.
	//
	// A second NOT EXISTS on kv_watch_index preserves events still needed for
	// PrevKv lookups by surviving watch index entries (Phase 2 already removed
	// entries below compactedRev, bounding this scan).
	//
	// We wrap each batch in a transaction with SET LOCAL work_mem so the
	// anti-join can use a larger sort budget without inflating the global setting.
	workMem := s.compactionWorkMem
	if workMem == "" {
		workMem = defaultCompactionWorkMem
	}
	setWorkMemSQL := "SET LOCAL work_mem = '" + workMem + "'"
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		tx, txErr := pool.Begin(ctx)
		if txErr != nil {
			logger.WarnContext(ctx, "Compaction: failed to begin Phase 3 transaction", "error", txErr)
			return
		}
		if _, setErr := tx.Exec(ctx, setWorkMemSQL); setErr != nil {
			logger.WarnContext(ctx, "Compaction: failed to set work_mem", "error", setErr)
			_ = tx.Rollback(ctx)
			return
		}
		result, err := tx.Exec(ctx, `
			DELETE FROM kv_events WHERE (revision, event_id) IN (
				SELECT e.revision, e.event_id FROM kv_events e
				WHERE e.revision >= $1 AND e.revision < $2
				  AND NOT EXISTS (
				      SELECT 1 FROM kv_latest l
				      WHERE l.key = e.key
				        AND (l.event_id = e.event_id OR l.prev_event_id = e.event_id)
				  )
				  AND NOT EXISTS (SELECT 1 FROM kv_watch_index w WHERE w.prev_event_id = e.event_id)
				ORDER BY e.revision LIMIT $3
			)
		`, lastCleaned, compactedRev, batchSize)
		if err != nil {
			_ = tx.Rollback(ctx)
			logger.WarnContext(ctx, "Compaction: failed to delete kv_events rows",
				"error", err, "compacted_revision", compactedRev)
			return
		}
		if commitErr := tx.Commit(ctx); commitErr != nil {
			logger.WarnContext(ctx, "Compaction: failed to commit Phase 3 batch", "error", commitErr)
			return
		}

		if result.RowsAffected() < int64(batchSize) {
			atomic.AddInt64(&s.compactionDeletedTotal, result.RowsAffected())
			break // Done with this phase
		}
		atomic.AddInt64(&s.compactionDeletedTotal, result.RowsAffected())
		time.Sleep(compactionBatchSleep)
	}

	// All phases complete — update last cleaned revision
	atomic.StoreInt64(&s.compactionPhase, 0)
	atomic.StoreInt64(&s.lastCleanedRevision, compactedRev)
}

type compactionTables struct {
	events     string
	latest     string
	watchIndex string
}

var productionCompactionTables = compactionTables{
	events:     "kv_events",
	latest:     "kv_latest",
	watchIndex: "kv_watch_index",
}

type compactionPool interface {
	Begin(context.Context) (pgx.Tx, error)
}

func (s *Store) resetOrphanSweep() {
	s.orphanSweepMu.Lock()
	defer s.orphanSweepMu.Unlock()
	s.orphanSweepRevision = 0
	s.orphanSweepEventID = 0
	s.orphanSweepBoundary = 0
}

// sweepOrphanEventRows scans one bounded candidate page per invocation. Candidate
// selection is independent of whether rows are currently referenced, so the
// cursor always makes progress through protected rows and wraps for another pass.
func (s *Store) sweepOrphanEventRows(ctx context.Context, pool compactionPool, tables compactionTables, compactedRev int64, batchSize int) error {
	s.orphanSweepMu.Lock()
	defer s.orphanSweepMu.Unlock()

	if err := ctx.Err(); err != nil {
		return err
	}
	if s.orphanSweepBoundary == 0 {
		s.orphanSweepBoundary = compactedRev
		s.orphanSweepRevision = 0
		s.orphanSweepEventID = 0
	}

	tx, err := pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("failed to begin orphan sweep transaction: %w", err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck // rollback is a safety net after commit

	workMem := s.compactionWorkMem
	if workMem == "" {
		workMem = defaultCompactionWorkMem
	}
	if _, err := tx.Exec(ctx, "SET LOCAL work_mem = '"+workMem+"'"); err != nil {
		return fmt.Errorf("failed to set orphan sweep work_mem: %w", err)
	}

	query := fmt.Sprintf(`
		WITH candidates AS MATERIALIZED (
			SELECT e.revision, e.event_id
			FROM %s e
			WHERE e.revision < $1
			  AND (e.revision, e.event_id) > ($2, $3)
			ORDER BY e.revision, e.event_id
			LIMIT $4
		), deleted AS (
			DELETE FROM %s e
			USING candidates c
			WHERE e.revision = c.revision
			  AND e.event_id = c.event_id
			  AND NOT EXISTS (
			      SELECT 1 FROM %s l
			      WHERE l.key = e.key
			        AND (l.event_id = e.event_id OR l.prev_event_id = e.event_id)
			  )
			  AND NOT EXISTS (SELECT 1 FROM %s w WHERE w.prev_event_id = e.event_id)
			RETURNING e.revision, e.event_id
		)
		SELECT
			(SELECT revision FROM candidates ORDER BY revision DESC, event_id DESC LIMIT 1),
			(SELECT event_id FROM candidates ORDER BY revision DESC, event_id DESC LIMIT 1),
			(SELECT COUNT(*) FROM candidates),
			(SELECT COUNT(*) FROM deleted)
	`, tables.events, tables.events, tables.latest, tables.watchIndex)

	var lastRevision pgtype.Int8
	var lastEventID pgtype.Int8
	var candidateCount int64
	var deletedCount int64
	if err := tx.QueryRow(ctx, query, s.orphanSweepBoundary, s.orphanSweepRevision, s.orphanSweepEventID, batchSize).Scan(
		&lastRevision, &lastEventID, &candidateCount, &deletedCount,
	); err != nil {
		return fmt.Errorf("failed to scan orphan sweep candidates: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("failed to commit orphan sweep batch: %w", err)
	}

	atomic.AddInt64(&s.compactionDeletedTotal, deletedCount)
	if candidateCount == 0 {
		s.orphanSweepRevision = 0
		s.orphanSweepEventID = 0
		s.orphanSweepBoundary = 0
		return nil
	}
	s.orphanSweepRevision = lastRevision.Int64
	s.orphanSweepEventID = lastEventID.Int64
	return nil
}
