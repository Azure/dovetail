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

	"github.com/jackc/pgx/v5"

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
	// partitionMoveChunkKeys is about how many kv_latest keys one survivor
	// move statement covers, to keep each guarded statement short.
	partitionMoveChunkKeys = 10000
	// partitionMovePasses bounds the passes over a leaf's chunks: a pass
	// after the survivors moved moves nothing.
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

	// Tests: fraction overrides partitionRetireSurvivorFraction (1 retires
	// whenever allowed), chunkKeys partitionMoveChunkKeys, and hook runs at
	// retirement steps ("moved-chunk", "checked"); an error stops there.
	fraction  float64
	chunkKeys int
	hook      func(ctx context.Context, step string, p postgres.KVEventsPartition) error
	// detach bounds the detaches (tests shorten them).
	detach postgres.KVEventsDetachOptions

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
	started := time.Now()
	if p.State == postgres.KVEventsPartitionMoved || p.State == postgres.KVEventsPartitionDetaching {
		// Its survivors moved before (detaching: a detach that never
		// started its first phase): check again and detach.
		return s.detachPartition(ctx, pg, p, compacted, started)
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
	var refs int64
	if err := pg.GetPool().QueryRow(ctx, postgres.KVEventsMoveCheckSQL, pgx.QueryExecModeSimpleProtocol, p.Lo, p.Hi, compacted).Scan(&refs); err != nil {
		return false, fmt.Errorf("failed to check the survivor move of %s: %w", p.Name, err)
	}
	if refs != 0 {
		return false, fmt.Errorf("%w: %d survivors remain in %s", errMoveIncomplete, refs, p.Name)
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
	return s.detachPartition(ctx, pg, p, compacted, started)
}

// detachPartition checks that no survivor below compacted is left in moved
// leaf p, then detaches and drops it. Detach and drop run outside the epoch guard:
// they depend only on the durable compacted revision, the order of
// retirement and the move check, which a later term cannot undo.
func (s *Store) detachPartition(ctx context.Context, pg *postgres.Backend, p postgres.KVEventsPartition, compacted int64, started time.Time) (bool, error) {
	r := &s.partitions.retirement
	var refs int64
	if err := pg.GetPool().QueryRow(ctx, postgres.KVEventsMoveCheckSQL, pgx.QueryExecModeSimpleProtocol, p.Lo, p.Hi, compacted).Scan(&refs); err != nil {
		return false, fmt.Errorf("failed to check the survivor move of %s: %w", p.Name, err)
	}
	if refs != 0 {
		return false, fmt.Errorf("%w: %d survivors remain in %s", errMoveIncomplete, refs, p.Name)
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

// moveSurvivors moves p's survivors below compacted to the retained
// partition, one key-range chunk per statement under the shared epoch
// guard, until a full pass moves nothing. A chunk that loses a race with
// another move of the same rows (SQLSTATE 40001) is retried, as are aborted
// attempts in general; the move is idempotent (it moves tier-0 rows only).
func (s *Store) moveSurvivors(ctx context.Context, pg *postgres.Backend, p postgres.KVEventsPartition, compacted int64) (int64, error) {
	r := &s.partitions.retirement
	if err := pg.SetKVEventsPartitionState(ctx, p.Name, postgres.KVEventsPartitionMoving); err != nil {
		return 0, err
	}
	chunkKeys := partitionMoveChunkKeys
	if r.chunkKeys > 0 {
		chunkKeys = r.chunkKeys
	}
	var total int64
	for range partitionMovePasses {
		bounds, err := pg.KVEventsChunkBounds(ctx, chunkKeys)
		if err != nil {
			return total, err
		}
		var passMoved int64
		for i := 0; i <= len(bounds); i++ {
			var k0, k1 []byte
			if i > 0 {
				k0 = bounds[i-1]
			}
			if i < len(bounds) {
				k1 = bounds[i]
			}
			n, err := s.moveChunk(ctx, p, compacted, k0, k1)
			if err != nil {
				return total, err
			}
			passMoved += n
			if err := s.retirementHook(ctx, "moved-chunk", p); err != nil {
				return total, err
			}
		}
		total += passMoved
		r.rows.Add(passMoved)
		if passMoved == 0 {
			return total, nil
		}
	}
	return total, fmt.Errorf("%w: %s still moved rows after %d passes", errMoveIncomplete, p.Name, partitionMovePasses)
}

// moveChunk runs the survivor move for one key range and returns how many
// rows it moved. In-flight guarded statements are not cancelled: a cancelled
// COMMIT has an unknown outcome, which retires the term.
func (s *Store) moveChunk(ctx context.Context, p postgres.KVEventsPartition, compacted int64, k0, k1 []byte) (int64, error) {
	for attempt := 0; ; attempt++ {
		var moved int64
		err := s.withSharedRevisionMetadata(ctx, 1, func(tx postgres.RevisionMetadataSQL) error {
			tag, err := tx.Exec(ctx, postgres.KVEventsSurvivorMoveSQL, pgx.QueryExecModeSimpleProtocol, p.Lo, p.Hi, compacted, k0, k1)
			moved = tag.RowsAffected()
			return err
		})
		if err == nil {
			return moved, nil
		}
		if !postgres.IsKVEventsMoveConflict(err) || attempt >= 5 {
			return 0, fmt.Errorf("failed to move survivors of %s: %w", p.Name, err)
		}
	}
}

func (s *Store) retirementHook(ctx context.Context, step string, p postgres.KVEventsPartition) error {
	if hook := s.partitions.retirement.hook; hook != nil {
		return hook(ctx, step, p)
	}
	return nil
}
