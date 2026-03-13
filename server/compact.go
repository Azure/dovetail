package server

import (
	"context"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/Azure/dovetail/backend/postgres"
	"github.com/Azure/dovetail/pkg/logger"
)

const (
	// compactionTimeout is the context timeout for the CompactEvents RPC.
	compactionTimeout = 10 * time.Second

	// compactionTickerInterval is how often the background compaction worker
	// runs row-level compaction and auto-compaction checks.
	compactionTickerInterval = 3 * time.Second

	// autoAdvanceCompactedGap is the number of revisions behind the current
	// revision at which the compacted revision is automatically advanced.
	// Keeping compaction ~100k revisions behind avoids deleting recent data
	// while still allowing reasonable historical queries.
	autoAdvanceCompactedGap = 100000

	// defaultCompactionBatchSize is the number of rows deleted per batch
	// during background compaction. Small batches avoid long-running transactions
	// that block autovacuum and concurrent queries.
	defaultCompactionBatchSize = 1000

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

	// Create local signal channel for USR2 to trigger compaction
	compactionSignal := make(chan os.Signal, 1)
	signal.Notify(compactionSignal, syscall.SIGUSR2)
	defer signal.Stop(compactionSignal)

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
		case <-compactionSignal:
			// USR2 signal received, trigger compaction with current revision
			currentRevision := s.Revision()
			logger.InfoContext(ctx, "USR2 signal received, triggering compaction", "revision", currentRevision)

			if err := s.SetCompactedRevision(ctx, currentRevision); err != nil {
				logger.ErrorContext(ctx, "failed to set compacted revision after USR2 signal", "error", err)
			}
		case <-t.C:
			// Run row-level compaction (postgres only)
			s.compactEventRows(ctx)

			// Auto-advance compacted revision to keep it reasonably current
			gap := int64(autoAdvanceCompactedGap)
			if s.compactionGap > 0 {
				gap = s.compactionGap
			}
			newCompactRev := s.Revision() - gap
			if newCompactRev > s.CompactedRevision() {
				if err := s.SetCompactedRevision(ctx, newCompactRev); err != nil {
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
//  2. Delete old events from kv_events that are NOT referenced by kv_latest as
//     either the current event (event_id) or the previous event (prev_event_id).
//     Preserving the previous event ensures watch delivery can populate PrevKv.
//  3. Delete old watch index entries below compacted revision
//
// Uses NOT EXISTS anti-joins with batched LIMIT for kv_events deletion.
// The lastCleanedRevision is memory-only; on restart it re-scans from zero (safe but slow once).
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

	// Skip if we've already cleaned up to this revision
	lastCleaned := atomic.LoadInt64(&s.lastCleanedRevision)
	if compactedRev <= lastCleaned {
		return
	}

	batchSize := s.compactionBatchSize
	if batchSize <= 0 {
		batchSize = defaultCompactionBatchSize
	}

	pool := pgBackend.GetPool()

	// Phase 1: Delete tombstones from kv_latest
	// Tombstones (event_type=1) below compacted revision can be safely removed.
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
			break // Done with this phase
		}
		time.Sleep(compactionBatchSleep)
	}

	// Phase 2: Delete old events from kv_events not referenced by kv_latest
	// Uses two NOT EXISTS anti-joins:
	//   1. Preserve the current event for every live key (l.event_id = e.event_id)
	//   2. Preserve the previous event for every live key (l2.prev_event_id = e.event_id)
	//      so that watch event delivery can populate PrevKv via GetEventByID.
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		result, err := pool.Exec(ctx, `
			DELETE FROM kv_events WHERE ctid IN (
				SELECT e.ctid FROM kv_events e
				WHERE e.revision < $1
				  AND NOT EXISTS (SELECT 1 FROM kv_latest l WHERE l.event_id = e.event_id)
				  AND NOT EXISTS (SELECT 1 FROM kv_latest l2 WHERE l2.prev_event_id = e.event_id)
				ORDER BY e.revision LIMIT $2
			)
		`, compactedRev, batchSize)
		if err != nil {
			logger.WarnContext(ctx, "Compaction: failed to delete kv_events rows",
				"error", err, "compacted_revision", compactedRev)
			return
		}

		if result.RowsAffected() < int64(batchSize) {
			break // Done with this phase
		}
		time.Sleep(compactionBatchSleep)
	}

	// Phase 3: Delete old watch index entries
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
			break // Done with this phase
		}
		time.Sleep(compactionBatchSleep)
	}

	// All phases complete — update last cleaned revision
	atomic.StoreInt64(&s.lastCleanedRevision, compactedRev)
}
