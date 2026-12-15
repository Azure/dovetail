// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync/atomic"
	"time"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/backend/postgres"
	"github.com/Azure/dovetail/pkg/logger"
)

// Partition retirement: see postgres.KVEventsSurvivorMoveSQL for the move
// and its safety. The maintainer retires the lowest tier-0 leaf once its
// upper bound is at or below the durable compacted revision and either its
// estimated survivor fraction is at most partitionRetireSurvivorFraction
// (waiting lets hot keys be rewritten, so fewer rows move) or there are more
// than partitionMaxLeaves leaves (forced: every leaf costs locks, see
// partitionMaxLive).
//
// Retirement moves the leaf's survivors, checks the move, records the leaf
// as moved, then detaches and drops it (postgres.RetireKVEventsPartition).
// Leaves retire strictly in order, so a leaf found moved (by an earlier
// pass or term) is detached before anything above it moves.
//
// Retirement runs on its own worker, apart from the maintainer: a move takes
// seconds and a detach waits for every older transaction (up to its 5-minute
// timeout), and neither may delay partition creation, which writes wait on.
// DETACH ... CONCURRENTLY holds no lock on kv_events_live while it waits, so
// an ATTACH proceeds meanwhile.
const (
	partitionRetireSurvivorFraction = 0.25
	// partitionMaxLeaves is the leaf count above which the lowest leaf below
	// compaction retires whatever its survivor fraction: partitionMaxLive
	// filled leaves, the one being filled and two ahead.
	partitionMaxLeaves = partitionMaxLive + 3
	// partitionMoveChunkKeys is how many of a leaf's keys the first survivor
	// move statement covers. Later chunks adapt (moveChunkSizer) between
	// partitionMoveMinChunkKeys and partitionMoveMaxChunkKeys, aiming at
	// partitionMoveChunkTarget per statement: a move runs under the shared
	// epoch guard within backend.RevisionOperationTimeout (5 s), and a COMMIT
	// cut short by that deadline has an unknown outcome, which retires the
	// term, so a chunk must finish well inside it.
	partitionMoveChunkKeys    = 10000
	partitionMoveMinChunkKeys = 16
	partitionMoveMaxChunkKeys = 100000
	partitionMoveChunkTarget  = time.Second
	// partitionMovePasses bounds the passes over a leaf's keys: a pass after
	// which the move check still finds a survivor in the leaf runs again.
	partitionMovePasses = 10
	// partitionRetirePerPass bounds the leaves one retirement pass retires
	// before it rereads the compacted revision.
	partitionRetirePerPass = 4
)

// errMoveIncomplete reports a move check that still found references to the
// leaf; retirement stops and retries later.
var errMoveIncomplete = errors.New("kv_events survivor move incomplete")

// partitionRetirementState is the retirement part of the maintainer's state.
type partitionRetirementState struct {
	// moved counts leaves whose survivors moved, rows the rows moved, and
	// retired the leaves detached and dropped.
	moved, rows, retired atomic.Int64
	// survivorPermille is the last move's estimated survivor fraction,
	// moveMillis its duration, and retireMillis and detachMillis those of
	// the last retirement and its detach.
	survivorPermille, moveMillis, retireMillis, detachMillis atomic.Int64

	// chunk sizes the survivor move's chunks; it carries over between
	// retirement passes, so a chunk size that timed out is not tried again
	// (tests preset it).
	// progress is where a move cut short stopped, for the next attempt at
	// the same leaf to resume from. Only the retirement worker uses them.
	chunk    moveChunkSizer
	progress moveProgress
	// chunkKeys is the current chunk size and chunkTimeouts counts chunks
	// split after a timeout, for metrics.
	chunkKeys, chunkTimeouts atomic.Int64

	// Tests: fraction overrides partitionRetireSurvivorFraction (1 retires
	// whenever allowed), hook runs at retirement steps ("moved-chunk",
	// "checked"; an error stops there), and chunkHook before each survivor
	// move chunk (an error fails the chunk).
	fraction  float64
	hook      func(ctx context.Context, step string, p postgres.KVEventsPartition) error
	chunkHook func(leaf string, after []byte, limit int) error
	// detach bounds the detaches (tests shorten them).
	detach postgres.KVEventsDetachOptions
	// moveTimeout, set by tests, replaces
	// postgres.KVEventsMoveStatementTimeout for the move's statements.
	moveTimeout time.Duration

	// failures counts failed retirement passes, consecutiveFailures those
	// since the last pass that succeeded.
	failures, consecutiveFailures atomic.Int64
}

// partitionRetirementWorker retires leaves below the compacted revision
// until ctx, the term's worker context, ends. It runs only on a
// range-partitioned kv_events. It first finishes what an earlier term left.
func (s *Store) partitionRetirementWorker(ctx context.Context, pg *postgres.Backend) {
	ticker := time.NewTicker(partitionMaintainerInterval)
	defer ticker.Stop()
	s.reconcilePartitions(ctx, pg)
	for {
		if status, err := pg.KVEventsPartitionStatus(ctx); err != nil {
			if ctx.Err() == nil {
				s.retirementFailure(ctx, pg, "status", err)
			}
		} else {
			s.retirePartitions(ctx, pg, status.CompactedRevision)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// retirementFailure counts and logs a failed retirement pass, at most once a
// minute after the first. Persistent failure is logged as an error, naming
// the sessions blocking partition DDL: leaves then accumulate, and each one
// costs every statement on kv_events a lock.
func (s *Store) retirementFailure(ctx context.Context, pg *postgres.Backend, phase string, err error) {
	r := &s.partitions.retirement
	n := r.failures.Add(1)
	consecutive := r.consecutiveFailures.Add(1)
	if consecutive >= partitionEscalation && (consecutive-partitionEscalation)%60 == 0 {
		blockers, _ := pg.KVEventsDDLBlockers(ctx)
		logger.ErrorContext(ctx, "kv_events partition retirement keeps failing; leaves accumulate",
			"phase", phase, "consecutive_failures", consecutive, "blockers", blockers, "error", err)
		return
	}
	if n == 1 || n%60 == 0 {
		logger.WarnContext(ctx, "kv_events partition retirement failed; retrying", "phase", phase, "failures", n, "error", err)
	}
}

// reconcilePartitions finishes retirements a crash or a cancelled detach
// left behind. It runs when a term's retirement worker starts.
func (s *Store) reconcilePartitions(ctx context.Context, pg *postgres.Backend) {
	done, err := pg.ReconcileKVEventsPartitions(ctx)
	if err != nil {
		if ctx.Err() == nil && !errors.Is(err, postgres.ErrKVEventsPartitionBusy) {
			s.retirementFailure(ctx, pg, "reconcile", err)
		}
		return
	}
	if len(done.Finalized)+len(done.Dropped) > 0 {
		logger.InfoContext(ctx, "kv_events partitions reconciled", "finalized", done.Finalized, "dropped", done.Dropped)
	}
}

// retirePartitions retires the lowest tier-0 leaves the policy allows,
// strictly in order, at most partitionRetirePerPass of them.
func (s *Store) retirePartitions(ctx context.Context, pg *postgres.Backend, compacted int64) {
	for range partitionRetirePerPass {
		retired, err := s.retireLowestPartition(ctx, pg, compacted)
		if err != nil {
			if ctx.Err() == nil {
				s.retirementFailure(ctx, pg, "retire", err)
			}
			return
		}
		s.partitions.retirement.consecutiveFailures.Store(0)
		if !retired {
			return
		}
	}
}

// retireLowestPartition retires the lowest tier-0 leaf if the policy allows
// it, and reports whether it did.
func (s *Store) retireLowestPartition(ctx context.Context, pg *postgres.Backend, compacted int64) (bool, error) {
	r := &s.partitions.retirement
	partitions, err := pg.KVEventsTierZeroPartitions(ctx)
	if err != nil {
		return false, err
	}
	if len(partitions) < 2 {
		return false, nil
	}
	p := partitions[0]
	if p.Pending {
		// A detach was cut short: finish it first.
		s.reconcilePartitions(ctx, pg)
		return false, nil
	}
	if p.Hi > compacted {
		return false, nil
	}
	if p.Rows < 0 {
		// Never analyzed or vacuumed: without a row estimate, the survivor
		// fraction would count every row of the leaf, so take a sample.
		// The move and its check do not depend on the leaf's statistics.
		if rows, err := pg.AnalyzeKVEventsPartition(ctx, p); err != nil {
			logger.WarnContext(ctx, "kv_events partition analyze failed; counting its rows instead", "partition", p.Name, "error", err)
		} else {
			p.Rows = rows
		}
	}
	started := time.Now()
	if p.State == postgres.KVEventsPartitionMoved || p.State == postgres.KVEventsPartitionDetaching {
		// Its survivors moved before (detaching: a detach that never
		// started its first phase): check again and detach.
		return s.detachPartition(ctx, pg, p, compacted, started, false)
	}
	forced := len(partitions) > partitionMaxLeaves
	fraction, err := s.survivorFraction(ctx, pg, p)
	if err != nil {
		return false, err
	}
	threshold := partitionRetireSurvivorFraction
	if r.fraction > 0 {
		threshold = r.fraction
	} else if postgres.KVEventsFixedPartitionWidth() > 0 {
		threshold = 1 // tests and benchmarks: retire as soon as allowed
	}
	if !forced && fraction > threshold {
		return false, nil
	}
	moved, err := s.moveSurvivors(ctx, pg, p, compacted)
	if err != nil {
		return false, err
	}
	if err := pg.SetKVEventsPartitionState(ctx, p.Name, postgres.KVEventsPartitionMoved); err != nil {
		return false, err
	}
	r.moved.Add(1)
	r.survivorPermille.Store(int64(math.Round(fraction * 1000)))
	r.moveMillis.Store(time.Since(started).Milliseconds())
	logger.InfoContext(ctx, "kv_events partition survivors moved", "partition", p.Name, "from", p.Lo, "to", p.Hi,
		"compacted", compacted, "survivors_moved", moved, "survivor_fraction", fraction, "forced", forced, "duration", time.Since(started))
	if err := s.retirementHook(ctx, "checked", p); err != nil {
		return false, err
	}
	return s.detachPartition(ctx, pg, p, compacted, started, true)
}

// detachPartition checks that no survivor is left in moved leaf p, below
// the durable compacted revision the check reads (at least compacted),
// unless the move just checked it, then detaches and drops it.
// Detach and drop run outside the epoch guard: they depend only on the
// durable compacted revision, the order of retirement and the move check,
// which a later term cannot undo.
func (s *Store) detachPartition(ctx context.Context, pg *postgres.Backend, p postgres.KVEventsPartition, compacted int64, started time.Time, checked bool) (bool, error) {
	r := &s.partitions.retirement
	if !checked {
		refs, err := pg.KVEventsMoveCheck(ctx, p, compacted)
		if err != nil {
			return false, err
		}
		if refs != 0 {
			return false, fmt.Errorf("%w: %d survivors remain in %s", errMoveIncomplete, refs, p.Name)
		}
	}
	waited, err := pg.RetireKVEventsPartition(ctx, p, r.detach)
	if err != nil {
		return false, err
	}
	elapsed := time.Since(started)
	r.retired.Add(1)
	r.retireMillis.Store(elapsed.Milliseconds())
	r.detachMillis.Store(waited.Milliseconds())
	logger.InfoContext(ctx, "kv_events partition retired", "partition", p.Name, "from", p.Lo, "to", p.Hi,
		"duration", elapsed, "detach_wait", waited)
	return true, nil
}

// survivorFraction estimates the share of p's rows that would move: its
// kv_latest rows over its rows.
func (s *Store) survivorFraction(ctx context.Context, pg *postgres.Backend, p postgres.KVEventsPartition) (float64, error) {
	survivors, err := pg.KVEventsSurvivorEstimate(ctx, p)
	if err != nil {
		return 0, err
	}
	rows := p.Rows
	if rows <= 0 {
		n, err := pg.KVEventsPartitionRows(ctx, p)
		if err != nil {
			return 0, err
		}
		rows = float64(n)
	}
	if rows <= 0 {
		return 0, nil
	}
	return min(1, float64(survivors)/rows), nil
}

// moveSurvivors moves p's survivors to the retained partition, one chunk of
// the leaf's keys per statement under the shared epoch guard, then checks
// the move (postgres.KVEventsMoveCheck), and runs another pass while the
// check finds a survivor left. The move is idempotent (it moves tier-0 rows
// only), so chunks can be retried. A move cut short resumes, at the next
// attempt at the same leaf, after the last chunk that committed.
//
// Each pass moves below the durable compacted revision read as it starts
// (at least compacted, which p lies below), and the check reads it again in
// its own snapshot. Compaction keeps advancing meanwhile, and row
// compaction of the retained partition deletes moved survivors a newer
// event below its revision made unnecessary; a move and check pinned to the
// revision of the attempt's start would then find, move and lose the
// key's next older row of the leaf on every pass, and never converge (see
// postgres.KVEventsMoveCheckSQL). A newer revision is safe: it only grows,
// and reads below it are refused.
func (s *Store) moveSurvivors(ctx context.Context, pg *postgres.Backend, p postgres.KVEventsPartition, compacted int64) (int64, error) {
	r := &s.partitions.retirement
	if err := pg.SetKVEventsPartitionState(ctx, p.Name, postgres.KVEventsPartitionMoving); err != nil {
		return 0, err
	}
	var after []byte
	if r.progress.leaf == p.Name {
		after = r.progress.after
	}
	var total int64
	for range partitionMovePasses {
		durable, err := pg.GetCompactedRevision(ctx)
		if err != nil {
			return total, err
		}
		compacted = max(compacted, durable)
		moved, err := s.movePass(ctx, p, compacted, after)
		total += moved
		if err != nil {
			return total, err
		}
		after = nil
		refs, err := pg.KVEventsMoveCheck(ctx, p, compacted)
		if err != nil {
			return total, err
		}
		if refs == 0 {
			return total, nil
		}
		logger.WarnContext(ctx, "kv_events survivor move left survivors; moving again", "partition", p.Name, "survivors", refs)
	}
	return total, fmt.Errorf("%w: survivors still in %s after %d passes", errMoveIncomplete, p.Name, partitionMovePasses)
}

// movePass moves the survivors of p's keys after key after (nil: all of
// them), one chunk per statement. A chunk cut short by its deadline is split
// (moveChunkSizer.split) and run again from the same key; one that times out
// at the smallest size fails the pass. Each chunk that commits records the
// progress, so a failed pass resumes after it.
func (s *Store) movePass(ctx context.Context, p postgres.KVEventsPartition, compacted int64, after []byte) (int64, error) {
	r := &s.partitions.retirement
	sizer := &r.chunk
	var moved int64
	for {
		limit := sizer.size()
		started := time.Now()
		res, err := s.moveChunk(ctx, p, compacted, after, limit)
		elapsed := time.Since(started)
		if err != nil {
			r.progress = moveProgress{leaf: p.Name, after: after}
			if ctx.Err() != nil || !postgres.IsKVEventsMoveTimeout(err) || revisionOutcomeUnknown(err) {
				// An unknown outcome (a COMMIT the deadline cut short) has
				// retired the term: nothing to split, stop here.
				return moved, err
			}
			r.chunkTimeouts.Add(1)
			if !sizer.split() {
				return moved, fmt.Errorf("survivor move of %s timed out at the smallest chunk, %d keys after key %s, after %s: %w",
					p.Name, limit, logKey(after), elapsed.Round(time.Millisecond), err)
			}
			r.chunkKeys.Store(int64(sizer.size()))
			logger.WarnContext(ctx, "kv_events survivor move chunk timed out; splitting it", "partition", p.Name,
				"after_key", logKey(after), "chunk_keys", limit, "next_chunk_keys", sizer.size(), "elapsed", elapsed, "error", err)
			continue
		}
		sizer.observe(res.Keys, elapsed)
		r.chunkKeys.Store(int64(sizer.size()))
		moved += res.Rows
		r.rows.Add(res.Rows)
		if res.Done(limit) {
			r.progress = moveProgress{}
			return moved, nil
		}
		after = res.Last
		r.progress = moveProgress{leaf: p.Name, after: after}
		if err := s.retirementHook(ctx, "moved-chunk", p); err != nil {
			return moved, err
		}
	}
}

// moveChunk runs the survivor move for the next limit keys of p after key
// after. A chunk that loses a race with another move of the same rows
// (SQLSTATE 40001) is retried; aborted attempts in general are retried
// within the operation's deadline by the revision runtime. The move
// statement runs under postgres.KVEventsMoveStatementTimeout on the server,
// inside that deadline (backend.RevisionOperationTimeout) on the client:
// whichever cuts it short aborts the chunk (IsKVEventsMoveTimeout) and makes
// movePass split it, and the server-side bound also stops the statement on
// the server, which a client that gave up does not. A COMMIT the deadline
// cuts short has an unknown outcome and retires the term, which is why
// chunks aim well inside it.
func (s *Store) moveChunk(ctx context.Context, p postgres.KVEventsPartition, compacted int64, after []byte, limit int) (postgres.KVEventsMoveChunkResult, error) {
	if hook := s.partitions.retirement.chunkHook; hook != nil {
		if err := hook(p.Name, after, limit); err != nil {
			return postgres.KVEventsMoveChunkResult{}, fmt.Errorf("failed to move survivors of %s: %w", p.Name, err)
		}
	}
	timeout := postgres.KVEventsMoveStatementTimeout
	if t := s.partitions.retirement.moveTimeout; t > 0 {
		timeout = t
	}
	for attempt := 0; ; attempt++ {
		var res postgres.KVEventsMoveChunkResult
		// Four statements: the move, and reading, lowering and restoring
		// statement_timeout around it.
		err := s.withSharedRevisionMetadata(ctx, "move_partition_survivors", 4, func(tx postgres.RevisionMetadataSQL) error {
			var err error
			res, err = postgres.KVEventsMoveChunk(ctx, tx, postgres.KVEventsSurvivorMoveSQL, p, compacted, after, limit, timeout)
			return err
		})
		if err == nil {
			return res, nil
		}
		if !postgres.IsKVEventsMoveConflict(err) || attempt >= 5 {
			return res, fmt.Errorf("failed to move survivors of %s: %w", p.Name, err)
		}
	}
}

// revisionOutcomeUnknown reports whether err is a revision operation whose
// COMMIT may or may not have taken effect.
func revisionOutcomeUnknown(err error) bool {
	outcome, ok := errors.AsType[*backend.RevisionOutcomeError](err)
	return ok && outcome.Outcome == backend.RevisionOutcomeUnknown
}

// moveProgress is where a survivor move cut short stopped: the last key of
// leaf whose chunk committed.
type moveProgress struct {
	leaf  string
	after []byte
}

// moveChunkSizer adapts the survivor move's chunk size, in keys, to how
// long chunks take: a chunk's cost follows its keys (a few index probes
// each), so the size scales towards partitionMoveChunkTarget per chunk. A
// chunk cut short by its deadline is split: the next try covers a quarter of
// its keys, down to the minimum. The zero value starts at
// partitionMoveChunkKeys within [partitionMoveMinChunkKeys,
// partitionMoveMaxChunkKeys].
type moveChunkSizer struct {
	keys, minKeys, maxKeys int
	target                 time.Duration
}

func (c *moveChunkSizer) init() {
	if c.minKeys <= 0 {
		c.minKeys = partitionMoveMinChunkKeys
	}
	if c.maxKeys < c.minKeys {
		c.maxKeys = max(c.minKeys, partitionMoveMaxChunkKeys)
	}
	if c.target <= 0 {
		c.target = partitionMoveChunkTarget
	}
	if c.keys <= 0 {
		c.keys = partitionMoveChunkKeys
	}
	c.keys = min(max(c.keys, c.minKeys), c.maxKeys)
}

// size returns the next chunk's size.
func (c *moveChunkSizer) size() int {
	c.init()
	return c.keys
}

// observe adjusts the size after a chunk that covered keys keys in elapsed:
// towards the target duration, by at most a factor of two either way. A
// short last chunk only lowers the size.
func (c *moveChunkSizer) observe(keys int, elapsed time.Duration) {
	c.init()
	if keys <= 0 {
		return
	}
	want := 2 * keys
	if elapsed > 0 {
		want = int(float64(keys) * float64(c.target) / float64(elapsed))
	}
	if keys < c.keys {
		want = min(want, c.keys) // a short chunk says little about a full one
	}
	c.keys = min(max(want, c.keys/2, c.minKeys), 2*c.keys, c.maxKeys)
}

// split shrinks the size after a chunk timed out, and reports false when
// it was already the smallest.
func (c *moveChunkSizer) split() bool {
	c.init()
	if c.keys <= c.minKeys {
		return false
	}
	c.keys = max(c.keys/4, c.minKeys)
	return true
}

// logKey renders a key for a log line: quoted, truncated to 64 bytes.
func logKey(key []byte) string {
	if key == nil {
		return "(start)"
	}
	const limit = 64
	if len(key) > limit {
		return fmt.Sprintf("%q...", key[:limit])
	}
	return fmt.Sprintf("%q", key)
}

func (s *Store) retirementHook(ctx context.Context, step string, p postgres.KVEventsPartition) error {
	if hook := s.partitions.retirement.hook; hook != nil {
		return hook(ctx, step, p)
	}
	return nil
}
