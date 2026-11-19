// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Azure/dovetail/backend"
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

	// defaultCompactionWorkMem is the work_mem setting for Phase 2 anti-join
	// queries. Phase 2 joins kv_events against kv_latest and later kv_events;
	// if the hash tables spill to temp files the query slows drastically.
	defaultCompactionWorkMem = "256MB"

	// compactionBatchSleep is the sleep between compaction batches.
	// Prevents compaction from monopolizing I/O and CPU.
	compactionBatchSleep = 10 * time.Millisecond

	// compactionSlowBatchThreshold is the wall-clock duration above which a single
	// compaction batch is considered slow and a WARN is emitted. recordCompactionBatch
	// is called from every compaction phase (Phase 1 kv_latest tombstones, Phase 2
	// kv_events DELETE, and the orphan sweep), so a slow batch is a phase-agnostic signal of lock contention or I/O pressure worth investigating.
	compactionSlowBatchThreshold = 5 * time.Second
)

// CompactEvents updates the compacted revision and returns immediately.
// Actual data cleanup is handled by background row-level compaction in compactEventRows.
func (s *Store) CompactEvents(ctx context.Context, compactRevision int64) error {
	ctx, cancel := context.WithTimeout(ctx, compactionTimeout)
	defer cancel()
	return s.SetCompactedRevision(ctx, compactRevision)
}

// activeCompactionBound returns the effective inclusive local watcher cap.
// Snapshot callbacks under the lock, but never invoke external code with it held.
func (s *Store) activeCompactionBound() (int64, bool) {
	s.compactionGuardMu.RLock()
	boundFn, legacyFn := s.minActiveCompactionBoundFn, s.minActiveRevisionFn
	s.compactionGuardMu.RUnlock()
	if boundFn != nil {
		return boundFn()
	}
	if legacyFn != nil {
		if revision := legacyFn(); revision > 0 {
			return revision - 1, true
		}
	}
	return 0, false
}

// capAutoCompactionRevision only limits a new automatic candidate. It cannot
// undo persisted compaction and does not constrain explicit Compact requests.
func (s *Store) capAutoCompactionRevision(candidate int64) int64 {
	if bound, present := s.activeCompactionBound(); present {
		return min(candidate, bound)
	}
	return candidate
}

// backgroundCompactionWorker runs periodic maintenance tasks including
// row-level compaction and auto-compaction revision updates.
func (s *Store) backgroundCompactionWorker(ctx context.Context) {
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
			candidate := newCompactRev

			if capped := s.capAutoCompactionRevision(newCompactRev); capped < newCompactRev {
				logger.DebugContext(ctx, "Compaction auto-advance capped by active watcher",
					"cappedRevision", capped, "candidateRevision", newCompactRev)
				newCompactRev = capped
			}

			var compactErr error
			if newCompactRev > s.CompactedRevision() {
				if err := s.SetCompactedRevision(ctx, newCompactRev); err != nil && !errors.Is(err, errAlreadyCompacted) {
					logger.WarnContext(ctx, "Background compaction failed for revision", "revision", newCompactRev, "error", err.Error())
					compactErr = err
				}
			}
			if hook := s.autoCompactionHook.Load(); hook != nil {
				(*hook)(candidate, newCompactRev, compactErr)
			}
		}
	}
}

// compactEventRows performs background row-level deletion of compacted data.
// It deletes rows in two phases, each in small batches to avoid blocking:
//
//  1. Delete tombstones from kv_latest (event_type=1 below compacted revision)
//  2. Delete old events from kv_events not referenced by kv_latest and not the
//     previous value of a retained event. Uses a PK-based anti-join on kv_latest
//     (l.key = e.key) to avoid secondary indexes, enabling HOT updates on
//     kv_latest. Preserves both the current and immediate predecessor event per
//     live key, plus each key's last event below the compacted revision when a
//     retained event follows it, so PrevKv survives compaction.
//
// The incremental frontier is supplemented by a bounded orphan sweep that
// revisits rows which were temporarily protected by a reference. Both cursors
// are memory-only and safely restart from zero.
func (s *Store) compactEventRows(ctx context.Context) {
	if s.revisionController != nil {
		if err := s.compactFencedRows(ctx); err != nil && ctx.Err() == nil {
			s.logFencedCompactionFailure(ctx, err)
		}
		return
	}
	// Only postgres backend supports row-level compaction
	pgBackend, ok := s.backend.(*postgres.Backend)
	if !ok {
		return
	}

	compactedRev := s.CompactedRevision()
	if compactedRev <= 0 {
		return
	}

	lastCleaned := s.lastCleanedRevision.Load()
	batchSize := s.compactionBatchSize
	if batchSize <= 0 {
		batchSize = defaultCompactionBatchSize
	}

	pool := pgBackend.GetPool()
	if compactedRev > lastCleaned {
		s.compactIncrementalEventRows(ctx, pool, lastCleaned, compactedRev, batchSize)
	}

	if err := s.sweepOrphanEventRows(ctx, pool, productionCompactionTables, compactedRev, batchSize); err != nil && ctx.Err() == nil {
		if isCompactionTimeoutErr(err) {
			logger.WarnContext(ctx, "Compaction: orphan sweep batch aborted by timeout, will retry",
				"error", err, "compacted_revision", compactedRev)
		} else {
			logger.WarnContext(ctx, "Compaction: failed to sweep orphaned kv_events rows",
				"error", err, "compacted_revision", compactedRev)
		}
	}
}

// logFencedCompactionFailure logs a failed fenced pass. Consecutive selection
// timeouts are logged on the first and every 60th, and as an error once they
// persist at the minimum batch, where event compaction has stopped.
func (s *Store) logFencedCompactionFailure(ctx context.Context, err error) {
	timeouts := s.compactionSelectionTimeouts.Load()
	if !isStatementTimeoutErr(err) || timeouts == 0 {
		logger.WarnContext(ctx, "fenced compaction batch failed", "error", err)
		return
	}
	batch := s.compactionSelectionBatch.Load()
	if timeouts != 1 && timeouts%60 != 0 {
		return
	}
	if batch <= minFencedSelectionBatch && timeouts >= compactionStallTimeouts {
		logger.ErrorContext(ctx, "fenced compaction stalled: event selection keeps timing out at the minimum batch",
			"consecutive_timeouts", timeouts, "selection_batch", batch, "error", err)
		return
	}
	logger.WarnContext(ctx, "fenced compaction selection timed out; retrying with a smaller batch",
		"consecutive_timeouts", timeouts, "selection_batch", batch, "error", err)
}

// compactionTimeoutGUCs returns the SET LOCAL statements that bound a single
// compaction statement, in a deterministic order: lock_timeout then
// statement_timeout. A duration of 0 is omitted so the session default
// (unbounded) is preserved, matching the historical behavior when timeouts are
// disabled. Durations are rendered as integer milliseconds.
func (s *Store) compactionTimeoutGUCs() []string {
	var gucs []string
	if s.compactionLockTimeout > 0 {
		gucs = append(gucs, fmt.Sprintf("SET LOCAL lock_timeout = '%dms'", durationMillisAtLeastOne(s.compactionLockTimeout)))
	}
	if s.compactionStatementTimeout > 0 {
		gucs = append(gucs, fmt.Sprintf("SET LOCAL statement_timeout = '%dms'", durationMillisAtLeastOne(s.compactionStatementTimeout)))
	}
	return gucs
}

// durationMillisAtLeastOne renders a positive duration as whole milliseconds,
// rounding any sub-millisecond value up to 1ms so a small but non-zero timeout is
// never emitted as '0ms' (which PostgreSQL treats as disabled, i.e. no timeout).
func durationMillisAtLeastOne(d time.Duration) int64 {
	ms := d.Milliseconds()
	if ms == 0 && d > 0 {
		ms = 1
	}
	return ms
}

// execCompactionDeleteBatch runs a single compaction DELETE. When any compaction
// timeout is configured it wraps the DELETE in an explicit transaction that first
// applies SET LOCAL lock_timeout/statement_timeout, so a runaway statement cannot
// hold kv_events locks indefinitely. When no timeout is configured it preserves
// the historical autocommit path (pool.Exec) to avoid any behavior change. On
// error the transaction is rolled back and the error is returned to the caller,
// which WARN-logs and returns without advancing any cursors.
func (s *Store) execCompactionDeleteBatch(ctx context.Context, pool *pgxpool.Pool, sql string, args ...any) (pgconn.CommandTag, error) {
	gucs := s.compactionTimeoutGUCs()
	if len(gucs) == 0 {
		return pool.Exec(ctx, sql, args...)
	}

	tx, err := pool.Begin(ctx)
	if err != nil {
		return pgconn.CommandTag{}, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck // rollback is a safety net after commit

	for _, guc := range gucs {
		if _, err := tx.Exec(ctx, guc); err != nil {
			return pgconn.CommandTag{}, err
		}
	}
	tag, err := tx.Exec(ctx, sql, args...)
	if err != nil {
		return pgconn.CommandTag{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return pgconn.CommandTag{}, err
	}
	return tag, nil
}

// isCompactionTimeoutErr reports whether err is a PostgreSQL statement_timeout
// (57014) or lock_timeout (55P03) abort. These are expected, non-fatal outcomes
// when compaction timeouts are configured: the batch rolls back and the next
// tick retries.
func isCompactionTimeoutErr(err error) bool {
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok {
		return pgErr.Code == "57014" || pgErr.Code == "55P03"
	}
	return false
}

// isStatementTimeoutErr reports whether err is a PostgreSQL statement_timeout
// cancellation (57014).
func isStatementTimeoutErr(err error) bool {
	pgErr, ok := errors.AsType[*pgconn.PgError](err)
	return ok && pgErr.Code == "57014"
}

// recordCompactionBatch records the wall-clock duration of a single compaction
// batch and emits a WARN when it exceeds compactionSlowBatchThreshold.
func (s *Store) recordCompactionBatch(ctx context.Context, phase string, elapsed time.Duration, batchSize int, rows, compactedRev int64) {
	s.compactionLastBatchMs.Store(elapsed.Milliseconds())
	if elapsed >= compactionSlowBatchThreshold {
		logger.WarnContext(ctx, "Compaction: slow batch",
			"phase", phase,
			"duration", elapsed,
			"batch_size", batchSize,
			"rows_affected", rows,
			"compacted_revision", compactedRev)
	}
}

// compactLatestTombstones returns complete=false without error when eligible
// rows remain locked. The caller must retry without advancing the frontier.
func (s *Store) compactLatestTombstones(ctx context.Context, pool *pgxpool.Pool, compactedRev int64, batchSize int) (complete bool, err error) {
	// Phase 1: Delete tombstones from kv_latest
	// Tombstones (event_type=1) below compacted revision can be safely removed.
	s.compactionPhase.Store(1)
	for {
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		default:
		}

		start := time.Now()
		result, err := s.execCompactionDeleteBatch(ctx, pool, `
			WITH candidates AS MATERIALIZED (
				SELECT ctid FROM kv_latest
				WHERE event_type = 1 AND revision < $1
				ORDER BY key LIMIT $2
				FOR UPDATE SKIP LOCKED
			)
			DELETE FROM kv_latest AS l USING candidates AS c
			WHERE l.ctid = c.ctid
		`, compactedRev, batchSize)
		elapsed := time.Since(start)
		if err != nil {
			return false, fmt.Errorf("failed to delete kv_latest tombstones: %w", err)
		}
		s.recordCompactionBatch(ctx, "1", elapsed, batchSize, result.RowsAffected(), compactedRev)
		s.compactionDeletedTotal.Add(result.RowsAffected())

		if result.RowsAffected() < int64(batchSize) {
			// SKIP LOCKED can produce a partial (even empty) batch while old
			// tombstones remain. Check a fresh snapshot AFTER committing deletes;
			// this non-locking read also sees writer-held committed tombstones.
			remaining, err := s.latestTombstonesRemain(ctx, pool, compactedRev)
			return !remaining && err == nil, err
		}
		time.Sleep(compactionBatchSleep)
	}
}

func (s *Store) latestTombstonesRemain(ctx context.Context, pool *pgxpool.Pool, compactedRev int64) (bool, error) {
	timeout := s.compactionStatementTimeout
	if timeout <= 0 {
		timeout = time.Minute // The completion probe must never wait indefinitely.
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	tx, err := pool.Begin(ctx)
	if err != nil {
		return false, fmt.Errorf("failed to begin tombstone completion probe: %w", err)
	}
	defer func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanupCancel()
		_ = tx.Rollback(cleanupCtx)
	}()
	for _, guc := range s.compactionTimeoutGUCs() {
		if _, err := tx.Exec(ctx, guc); err != nil {
			return false, fmt.Errorf("failed to configure tombstone completion probe: %w", err)
		}
	}
	var remaining bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS (
		SELECT 1 FROM kv_latest WHERE event_type = 1 AND revision < $1
	)`, compactedRev).Scan(&remaining); err != nil {
		return false, fmt.Errorf("failed to check remaining kv_latest tombstones: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("failed to commit tombstone completion probe: %w", err)
	}
	return remaining, nil
}

func (s *Store) compactIncrementalEventRows(ctx context.Context, pool *pgxpool.Pool, lastCleaned, compactedRev int64, batchSize int) {
	complete, err := s.compactLatestTombstones(ctx, pool, compactedRev, batchSize)
	if err != nil {
		if ctx.Err() == nil {
			logger.WarnContext(ctx, "Compaction: kv_latest tombstone cleanup failed, will retry",
				"error", err, "compacted_revision", compactedRev)
		}
		return
	}
	if !complete {
		logger.DebugContext(ctx, "Compaction: kv_latest tombstones remain, deferring incremental cleanup",
			"compacted_revision", compactedRev)
		return
	}

	// Phase 2: Delete old events from kv_events not referenced by kv_latest
	// and not the previous value of a retained event.
	// Uses a PK-based anti-join on kv_latest (l.key = e.key) to avoid secondary
	// indexes, enabling HOT updates on kv_latest (fillfactor=70 leaves room for
	// in-page updates as long as no indexed columns change):
	//
	//   NOT EXISTS (SELECT 1 FROM kv_latest l
	//               WHERE l.key = e.key
	//                 AND (l.event_id = e.event_id OR l.prev_event_id = e.event_id))
	s.compactionPhase.Store(2)
	//
	// Invariant: prev_event_id in kv_latest always references the same key's prior
	// event (set by the UPSERT: prev_event_id = kv_latest.event_id ON CONFLICT).
	// Therefore joining on l.key = e.key is sufficient to scope the anti-join
	// without needing a separate index on event_id or prev_event_id.
	//
	// A retained event's previous value is below compactedRev only when it is
	// its key's first event at or after compactedRev, so keeping that event's
	// predecessor keeps every PrevKv watch delivery and replay can read; this
	// covers every key, watched or not. firstSuccessorsCTE finds it once per
	// distinct candidate key with a (key, revision) index scan.
	//
	// Batches page through [lastCleaned, compactedRev) by (revision, event_id)
	// cursor with the orphan sweep's query, so a kept event is examined once
	// per pass rather than by every later batch: the successor lookup probes
	// every kv_events partition, and rescanning kept rows made the last
	// batches of a pass slow in proportion to the number of keys kept.
	//
	// We wrap each batch in a transaction with SET LOCAL work_mem so the
	// anti-join can use a larger sort budget without inflating the global setting.
	// The same transaction also applies SET LOCAL lock_timeout/statement_timeout
	// (when configured) so a runaway DELETE cannot hold kv_events locks for long.
	workMem := s.compactionWorkMem
	if workMem == "" {
		workMem = defaultCompactionWorkMem
	}
	sessionGUCs := append([]string{"SET LOCAL work_mem = '" + workMem + "'"}, s.compactionTimeoutGUCs()...)
	cursorRevision, cursorEventID := lastCleaned, int64(0) // event IDs are positive
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		start := time.Now()
		tx, txErr := pool.Begin(ctx)
		if txErr != nil {
			logger.WarnContext(ctx, "Compaction: failed to begin Phase 2 transaction", "error", txErr)
			return
		}
		gucFailed := false
		for _, guc := range sessionGUCs {
			if _, setErr := tx.Exec(ctx, guc); setErr != nil {
				logger.WarnContext(ctx, "Compaction: failed to set Phase 2 session GUC", "error", setErr, "guc", guc)
				_ = tx.Rollback(ctx)
				gucFailed = true
				break
			}
		}
		if gucFailed {
			return
		}
		var lastRevision, lastEventID pgtype.Int8
		var candidates, deleted int64
		err := tx.QueryRow(ctx, buildOrphanSweepQuery(productionCompactionTables), compactedRev, cursorRevision, cursorEventID, batchSize).
			Scan(&lastRevision, &lastEventID, &candidates, &deleted)
		if err != nil {
			_ = tx.Rollback(ctx)
			if isCompactionTimeoutErr(err) {
				logger.WarnContext(ctx, "Compaction: kv_events batch aborted by timeout, will retry",
					"error", err, "compacted_revision", compactedRev, "duration", time.Since(start))
			} else {
				logger.WarnContext(ctx, "Compaction: failed to delete kv_events rows",
					"error", err, "compacted_revision", compactedRev)
			}
			return
		}
		if commitErr := tx.Commit(ctx); commitErr != nil {
			logger.WarnContext(ctx, "Compaction: failed to commit Phase 2 batch", "error", commitErr)
			return
		}
		s.recordCompactionBatch(ctx, "2", time.Since(start), batchSize, deleted, compactedRev)
		s.compactionDeletedTotal.Add(deleted)
		if candidates < int64(batchSize) {
			break // Done with this phase
		}
		cursorRevision, cursorEventID = lastRevision.Int64, lastEventID.Int64
		time.Sleep(compactionBatchSleep)
	}

	// All phases complete — update last cleaned revision
	s.compactionPhase.Store(0)
	s.lastCleanedRevision.Store(compactedRev)
}

type compactionTables struct {
	events string
	latest string
	// candidates is the relation fenced compaction pages candidates from and
	// deletes them in: one kv_events partition, or events when empty.
	candidates string
	// probeTombstoneOrder leaves tombstone order (see tombstoneOrderedCTE)
	// out of the fenced selection and delete statements, for the caller to
	// check with probeTombstoneOrder instead: CockroachDB and YugabyteDB
	// cannot run the statements' per-row lookup as an index probe.
	probeTombstoneOrder bool
}

// retainedCompactionTables is the range layout's only compaction stream:
// row deletes run in kv_events_retained alone, since a tier-0 leaf retires
// whole, and its rows must not be deleted under a survivor move. The
// retained partition gathers the survivors of successive retirements, so a
// key's older put and its later tombstone can both be there; the delete
// keeps tombstone order as every stream does (see tombstoneOrderedCTE).
var retainedCompactionTables = compactionTables{
	events: "kv_events", latest: "kv_latest", candidates: "kv_events_retained",
}

func (t compactionTables) candidateRelation() string {
	if t.candidates == "" {
		return t.events
	}
	return t.candidates
}

var productionCompactionTables = compactionTables{
	events: "kv_events",
	latest: "kv_latest",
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
	s.fencedStreams = nil
	s.fencedLastPassDeleted, s.fencedMap, s.fencedMapC, s.fencedMapBackoff = 0, nil, 0, 0
	s.compactionSelectionBatch.Store(0)
	s.compactionSelectionTimeouts.Store(0)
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

	start := time.Now()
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
	// Bound the sweep DELETE with lock_timeout/statement_timeout (when configured)
	// so a runaway sweep cannot hold kv_events locks for long.
	for _, guc := range s.compactionTimeoutGUCs() {
		if _, err := tx.Exec(ctx, guc); err != nil {
			return fmt.Errorf("failed to set orphan sweep timeout GUC: %w", err)
		}
	}

	query := buildOrphanSweepQuery(tables)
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

	s.recordCompactionBatch(ctx, "orphan-sweep", time.Since(start), batchSize, deletedCount, compactedRev)
	s.compactionDeletedTotal.Add(deletedCount)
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

// buildEventSweepSelectionQuery is the read half of buildOrphanSweepQuery: it
// examines up to $4 events below $1 after the cursor ($2, $3) and returns the
// last examined event (NULL when none), how many it examined, and the
// (revision, event_id) pairs of those eligible for deletion. It takes no
// locks, so fenced compaction runs it outside the epoch guard.
func buildEventSweepSelectionQuery(tables compactionTables) string {
	return fmt.Sprintf(`
		WITH candidates AS MATERIALIZED (
			SELECT e.revision, e.event_id, e.key, e.event_type
			FROM %[4]s e
			WHERE e.revision < $1
			  AND (e.revision, e.event_id) > ($2, $3)
			ORDER BY e.revision, e.event_id
			LIMIT $4
		), %[3]s, %[5]s, eligible AS MATERIALIZED (
			SELECT c.revision, c.event_id FROM ordered c
			WHERE NOT EXISTS (
			      SELECT 1 FROM %[2]s l
			      WHERE l.key = c.key
			        AND (l.event_id = c.event_id OR l.prev_event_id = c.event_id)
			  )
			  AND c.event_id NOT IN (SELECT f.prev_event_id FROM firsts f)
		)
		SELECT
			(SELECT revision FROM candidates ORDER BY revision DESC, event_id DESC LIMIT 1),
			(SELECT event_id FROM candidates ORDER BY revision DESC, event_id DESC LIMIT 1),
			(SELECT COUNT(*) FROM candidates),
			COALESCE((SELECT array_agg(revision ORDER BY revision, event_id) FROM eligible), '{}'::bigint[]),
			COALESCE((SELECT array_agg(event_id ORDER BY revision, event_id) FROM eligible), '{}'::bigint[])
	`, tables.events, tables.latest, firstSuccessorsCTE(tables), tables.candidateRelation(), tombstoneOrderedCTE(tables))
}

// firstSuccessorsCTE is the firsts CTE shared by the compaction selections:
// for each distinct candidate key, the previous value named by the key's
// first event at or after $1. Only that event can name a candidate below $1
// as its previous value, so keeping those candidates keeps every PrevKv a
// retained event needs.
//
// It is resolved once per distinct key, not once per candidate: an unordered
// "EXISTS (... prev_event_id = c.event_id)" per candidate visits every event
// of the key at or after $1 for each candidate, seconds per batch for a hot
// key.
//
// The first revision is the first (key, revision) index entry at or after
// (k.key, $1), found by the row comparison alone, ordered by (key, revision),
// LIMIT 1; it belongs to the key only if its key is k.key (otherwise the key
// has no event at or after $1). The only condition is a row comparison
// leading with key and with no upper bound, so no plan can use the revision,
// (revision, event_id) or event_id indexes for it: other access paths must
// read and sort every event from k.key to the end of the key space, or the
// whole table, except the key-only index with an incremental sort of one
// key's events, which fencedSelectionPlannerGUCs disables where PostgreSQL
// supports it. Forms that let the revision bound reach an index flipped into
// a scan of every event at or after $1 for each key:
//   - "key BETWEEN k.key AND k.key AND revision >= $1" was planned on the
//     revision index once autovacuum had analyzed the partitions mid-load:
//     revision only grows, so a histogram taken earlier estimated a few
//     hundred rows at or after $1 where there were tens of thousands
//     (reproduced by TestEventSweepSelectionStaleStatistics);
//   - "key = k.key AND revision >= $1 ORDER BY revision LIMIT 1" was served
//     from the (revision, event_id) primary key, filtering on the key, on a
//     loaded database whose kv_events statistics had been removed (not
//     reproduced in the small test fixtures).
//
// Eligible candidates are then filtered with NOT IN against the firsts'
// previous values (event IDs are unique, so the key need not match too),
// which PostgreSQL evaluates as one hashed subplan; an anti-join against the
// firsts CTE could be planned as a nested loop over both batches when the
// CTE's row estimate was low, 10000 x 10000 comparisons per batch.
//
// The event at that exact (key, revision) is then read with any index; every
// candidate plan for an exact revision is a handful of rows.
func firstSuccessorsCTE(tables compactionTables) string {
	return "firsts AS MATERIALIZED (" + firstSuccessorsOf("(SELECT DISTINCT key FROM candidates) k", tables) + ")"
}

// firstSuccessorsOf selects (key, prev_event_id) of the first event at or
// after $1 of each key the from clause yields as k.key; see
// firstSuccessorsCTE for why the probe takes this form.
func firstSuccessorsOf(from string, tables compactionTables) string {
	return fmt.Sprintf(`
			SELECT k.key, f.prev_event_id
			FROM %[2]s
			JOIN LATERAL (
			      SELECT n.key, n.revision FROM %[1]s n
			      WHERE (n.key, n.revision) >= (k.key, $1)
			      ORDER BY n.key, n.revision
			      LIMIT 1
			) r ON r.key = k.key
			CROSS JOIN LATERAL (
			      SELECT m.prev_event_id FROM %[1]s m
			      WHERE m.key = k.key AND m.revision = r.revision
			      ORDER BY m.event_id
			      LIMIT 1
			) f`, tables.events, from)
}

// buildFirstSuccessorsQuery returns, for each key in $2, the previous value
// named by the key's first event at or after $1, for keys that have one.
func buildFirstSuccessorsQuery(tables compactionTables) string {
	return firstSuccessorsOf("unnest($2::bytea[]) AS k(key)", tables)
}

// buildFirstSuccessorMapQuery returns, for up to $2 keys with an event at or
// after $1, the previous value named by each key's first such event. It reads each
// event at or after $1 once, so one pass resolves every key's protection with
// one statement instead of index probes per candidate key in every batch.
func buildFirstSuccessorMapQuery(tables compactionTables) string {
	return fmt.Sprintf(`
		SELECT DISTINCT ON (n.key) n.key, n.prev_event_id
		FROM %[1]s n
		WHERE n.revision >= $1
		ORDER BY n.key, n.revision, n.event_id
		LIMIT $2`, tables.events)
}

// buildUnreferencedCandidatesQuery examines up to $4 events of the candidate
// relation below $1 after the cursor ($2, $3). It returns the last examined
// event (NULL when none), how many it examined, and the revision, event_id
// and key of those kv_latest does not reference. Whether one is the previous
// value of its key's first event at or after $1 is decided by the caller.
func buildUnreferencedCandidatesQuery(tables compactionTables) string {
	return fmt.Sprintf(`
		WITH candidates AS MATERIALIZED (
			SELECT e.revision, e.event_id, e.key, e.event_type
			FROM %[1]s e
			WHERE e.revision < $1
			  AND (e.revision, e.event_id) > ($2, $3)
			ORDER BY e.revision, e.event_id
			LIMIT $4
		), %[3]s, unreferenced AS MATERIALIZED (
			SELECT c.* FROM ordered c
			WHERE NOT EXISTS (
			      SELECT 1 FROM %[2]s l
			      WHERE l.key = c.key
			        AND (l.event_id = c.event_id OR l.prev_event_id = c.event_id)
			  )
		)
		SELECT
			(SELECT revision FROM candidates ORDER BY revision DESC, event_id DESC LIMIT 1),
			(SELECT event_id FROM candidates ORDER BY revision DESC, event_id DESC LIMIT 1),
			(SELECT COUNT(*) FROM candidates),
			COALESCE((SELECT array_agg(revision ORDER BY revision, event_id) FROM unreferenced), '{}'::bigint[]),
			COALESCE((SELECT array_agg(event_id ORDER BY revision, event_id) FROM unreferenced), '{}'::bigint[]),
			COALESCE((SELECT array_agg(key ORDER BY revision, event_id) FROM unreferenced), '{}'::bytea[])
	`, tables.candidateRelation(), tables.latest, tombstoneOrderedCTE(tables))
}

// buildEventSweepDeleteQuery deletes the events selected by
// buildEventSweepSelectionQuery ($1 revisions, $2 event IDs) that kv_latest
// still does not reference and that are no tombstone right after a put of
// their key (see tombstoneOrderedCTE). It re-checks both itself, whatever
// the selection, which read an earlier snapshot, chose.
func buildEventSweepDeleteQuery(tables compactionTables) string {
	return fmt.Sprintf(`
		WITH candidates AS (
			SELECT t.revision, t.event_id, t.key, t.event_type
			FROM unnest($1::bigint[], $2::bigint[]) AS d(revision, event_id)
			JOIN %[1]s t ON t.revision = d.revision AND t.event_id = d.event_id
		), %[3]s
		DELETE FROM %[1]s e
		USING ordered c
		WHERE e.revision = c.revision AND e.event_id = c.event_id
		  AND NOT EXISTS (
		      SELECT 1 FROM %[2]s l
		      WHERE l.key = e.key
		        AND (l.event_id = e.event_id OR l.prev_event_id = e.event_id)
		  )
	`, tables.candidateRelation(), tables.latest, tombstoneOrderedCTE(tables))
}

// tombstoneOrderedCTE is the ordered CTE of the compaction queries: the
// rows of their candidates CTE (revision, event_id, key, event_type) that
// may be deleted as far as tombstone order goes, those that are no
// tombstone or whose key's previous remaining event is not a put.
//
// Reads at a revision at or after the compacted one take a key's last
// event at or before that revision from kv_events (the historical range and
// count queries, and kv_latest rows ahead of the revision read). Once
// compaction has removed a deleted key's kv_latest tombstone, nothing else
// keeps the key's tombstone event or the put before it, and deleting the
// tombstone first, for example in another partition's stream or ahead of a
// cursor that already passed the put, let those reads find the put and show
// the deleted key again. A tombstone therefore goes only once the event
// before it is gone or is a tombstone itself, so every such read still finds
// "deleted" or no event; a key deleted many times needs one extra pass, not
// one per tombstone.
//
// The previous event is found like the first successor (see
// firstSuccessorsCTE): the last (key, revision) index entry before the
// tombstone's, by the row comparison alone, which only that index can
// serve; it is the key's own only if its key matches. Events of the key at
// the tombstone's own revision are skipped: txn validation
// (collectTxnWriteIntervals in txn_handlers.go) rejects a put overlapping
// another write of the same key in one revision, so none of them is a put. On PostgreSQL the lookup is a LATERAL join,
// planned as a backward index probe per tombstone. CockroachDB decorrelates
// every such form into a join that reads all of a key's older events, or
// the whole of kv_events, per batch, and YugabyteDB cannot serve the row
// comparison from the index, so there tables.probeTombstoneOrder moves the
// check to probeTombstoneOrder.
func tombstoneOrderedCTE(tables compactionTables) string {
	if tables.probeTombstoneOrder {
		return "ordered AS MATERIALIZED (SELECT c.* FROM candidates c)"
	}
	return fmt.Sprintf(`ordered AS MATERIALIZED (
			SELECT c.* FROM candidates c
			LEFT JOIN LATERAL (
			      SELECT o.key, o.event_type FROM %[1]s o
			      WHERE c.event_type = %[2]d
			        AND (o.key, o.revision) < (c.key, c.revision)
			      ORDER BY o.key DESC, o.revision DESC
			      LIMIT 1
			) p ON true
			WHERE NOT COALESCE(c.event_type = %[2]d AND p.key = c.key AND p.event_type = %[3]d, false)
		)`, tables.events, backend.EventTypeDelete, backend.EventTypePut)
}

// tombstoneProbePool is what probeTombstoneOrder needs of a pool.
type tombstoneProbePool interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
	SendBatch(context.Context, *pgx.Batch) pgx.BatchResults
}

// probeTombstoneOrder drops from the selected events ($1 revisions, $2 event
// IDs, as selected for buildEventSweepDeleteQuery) every tombstone whose
// key's previous remaining event is a put (see tombstoneOrderedCTE), with one
// statement listing the selected tombstones and one single-row index probe
// per tombstone, sent as one batch. Any snapshot will do: events below the
// compacted revision only ever go, and none goes in an order that would put
// a put right before a tombstone, so a tombstone found deletable stays so.
func probeTombstoneOrder(ctx context.Context, pool tombstoneProbePool, tables compactionTables, revisions, eventIDs []int64) ([]int64, []int64, error) {
	if len(revisions) == 0 {
		return revisions, eventIDs, nil
	}
	rows, err := pool.Query(ctx, fmt.Sprintf(`
		SELECT t.revision, t.event_id, t.key
		FROM unnest($1::bigint[], $2::bigint[]) AS d(revision, event_id)
		JOIN %[1]s t ON t.revision = d.revision AND t.event_id = d.event_id
		WHERE t.event_type = %[2]d`, tables.candidateRelation(), backend.EventTypeDelete), revisions, eventIDs)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to list selected tombstones: %w", err)
	}
	type tombstone struct {
		revision, eventID int64
		key               []byte
	}
	tombstones, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (tombstone, error) {
		var t tombstone
		return t, row.Scan(&t.revision, &t.eventID, &t.key)
	})
	if err != nil {
		return nil, nil, fmt.Errorf("failed to list selected tombstones: %w", err)
	}
	if len(tombstones) == 0 {
		return revisions, eventIDs, nil
	}
	// A key and a revision bound: every engine serves it from the (key,
	// revision) index, backwards, one entry. Events of the key at the
	// tombstone's own revision are skipped: txn validation
	// (collectTxnWriteIntervals in txn_handlers.go) rejects a put and a
	// delete of the same key in one revision, so none is a put.
	probe := fmt.Sprintf(`SELECT event_type FROM %s WHERE key = $1 AND revision < $2 ORDER BY revision DESC LIMIT 1`, tables.events)
	batch := &pgx.Batch{}
	for _, t := range tombstones {
		batch.Queue(probe, t.key, t.revision)
	}
	results := pool.SendBatch(ctx, batch)
	keep := make(map[int64]bool, len(tombstones)) // event ID -> kept back
	for _, t := range tombstones {
		var previous int16
		err := results.QueryRow().Scan(&previous)
		switch {
		case errors.Is(err, pgx.ErrNoRows):
		case err != nil:
			_ = results.Close()
			return nil, nil, fmt.Errorf("failed to probe a tombstone's previous event: %w", err)
		case previous == int16(backend.EventTypePut):
			keep[t.eventID] = true
		}
	}
	if err := results.Close(); err != nil {
		return nil, nil, fmt.Errorf("failed to probe tombstones' previous events: %w", err)
	}
	kept := 0
	for i := range revisions {
		if keep[eventIDs[i]] {
			continue
		}
		revisions[kept], eventIDs[kept] = revisions[i], eventIDs[i]
		kept++
	}
	return revisions[:kept], eventIDs[:kept], nil
}

// buildOrphanSweepQuery examines up to $4 events below $1 after the cursor
// ($2, $3) and deletes those kv_latest does not reference and that are not
// the previous value of their key's first event at or after $1. It returns
// the last examined event (NULL when none), how many it examined, and how many
// it deleted. Phase 2 and the orphan sweep share it.
func buildOrphanSweepQuery(tables compactionTables) string {
	// Keep reference filtering on the bounded candidate set before locating
	// DELETE targets. Both materialization boundaries are intentional; cursor
	// progress must include protected candidates, not just eligible/deleted rows.
	return fmt.Sprintf(`
		WITH candidates AS MATERIALIZED (
			SELECT e.revision, e.event_id, e.key, e.event_type
			FROM %[1]s e
			WHERE e.revision < $1
			  AND (e.revision, e.event_id) > ($2, $3)
			ORDER BY e.revision, e.event_id
			LIMIT $4
		), %[3]s, %[4]s, eligible AS MATERIALIZED (
			SELECT c.* FROM ordered c
			WHERE NOT EXISTS (
			      SELECT 1 FROM %[2]s l
			      WHERE l.key = c.key
			        AND (l.event_id = c.event_id OR l.prev_event_id = c.event_id)
			  )
			  AND c.event_id NOT IN (SELECT f.prev_event_id FROM firsts f)
		), deleted AS (
			DELETE FROM %[1]s e
			USING eligible c
			WHERE e.revision = c.revision
			  AND e.event_id = c.event_id
			RETURNING e.revision, e.event_id
		)
		SELECT
			(SELECT revision FROM candidates ORDER BY revision DESC, event_id DESC LIMIT 1),
			(SELECT event_id FROM candidates ORDER BY revision DESC, event_id DESC LIMIT 1),
			(SELECT COUNT(*) FROM candidates),
			(SELECT COUNT(*) FROM deleted)
	`, tables.events, tables.latest, firstSuccessorsCTE(tables), tombstoneOrderedCTE(tables))
}
