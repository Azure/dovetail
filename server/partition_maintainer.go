// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"math"
	"sync/atomic"
	"time"

	"github.com/Azure/dovetail/backend/postgres"
	"github.com/Azure/dovetail/pkg/logger"
)

// The kv_events partition maintainer keeps the range layout's horizon (the
// exclusive upper bound of its tier-0 partitions) ahead of reservations.
// One runs per revision term on the leader, next to the background
// compaction worker. It creates partitions only; partition retirement
// (partition_retirement.go) removes them once compaction has passed them.
//
// Reservations never reach past the horizon (ReserveRevisions refuses with
// ErrRevisionHorizon and the sequencer waits), so a maintainer that falls
// behind stalls writes rather than failing their inserts.
const (
	// partitionMaintainerInterval is how often the maintainer checks the
	// horizon when nothing wakes it.
	partitionMaintainerInterval = time.Second
	// partitionMinWidth and partitionMaxWidth bound a new partition's width
	// in revisions; partitionWidthWindow is how long one should last at the
	// measured write rate.
	partitionMinWidth    int64 = 1 << 20
	partitionMaxWidth    int64 = 1 << 31
	partitionWidthWindow       = 150 * time.Second
	// partitionLeadWindow is how long the horizon should last ahead of
	// reservations at the measured write rate; the lead is also at least
	// two minimum widths.
	partitionLeadWindow = 300 * time.Second
	// partitionMaxLive is the number of filled tier-0 partitions (those at
	// or below the highest reserved revision) above which new partitions get
	// wider instead of more numerous. Empty partitions ahead of writes do not
	// count: they are what the lead consists of (about two, with the windows
	// above).
	//
	// Every leaf costs locks: a lookup whose revision is known only at run
	// time (kv_latest's, a previous value's) cannot be pruned at planning, so
	// its plan locks every leaf and its indexes, about 7 + 4 per leaf for a
	// point read and the tailer. PostgreSQL's 64 fast-path lock slots hold
	// that up to about 11 leaves, measured on PostgreSQL 18: 47 locks at 8,
	// 79 (15 of them in the shared lock table) at 16. Six filled partitions,
	// the current one and two ahead stay within it.
	//
	// Filled leaves are of two kinds. Those above the compacted revision C
	// are held by compaction's lag; their count is the lag over the width,
	// and widening new leaves is what keeps it down. Those wholly below C are
	// retirement's backlog: retirement can take them now and drains them at
	// up to partitionRetirePerPass a pass once it works, and a wider new leaf
	// does not shrink that backlog. It only holds its own rows longer once
	// retirement recovers, since a leaf retires only when C passes its upper
	// bound: with unbounded doubling, an hour's stall left leaves 64 times
	// the base width, hours of writes each, filling and kept long after the
	// stall. So the backlog doubles widths at most
	// partitionMaxBacklogDoublings times: while retirement fails, the leaf
	// count first grows linearly, at an eighth of the base rate (a leaf per
	// 20 minutes of writes), and each leaf created then holds at most 20
	// minutes of writes past recovery.
	//
	// That growth must stop before the shared lock table runs out: it holds
	// max_locks_per_transaction x (max_connections + max_prepared_transactions)
	// locks, 6,400 by default, and a full table fails every session, writers
	// included ("out of shared memory"). At 7 + 4 per leaf, 80 leaves would
	// cost a point read about 330 locks, and some 20 concurrent reads would
	// exhaust the defaults, a day or two into a stalled retirement (a long
	// transaction blocking DETACH CONCURRENTLY is enough). So beyond
	// partitionLockBudget filled leaves every further filled leaf doubles
	// the width, whatever holds it, up to partitionBudgetMaxWidth: the leaf
	// count then grows only logarithmically in the stall's length (about 25
	// leaves after a week at 200k/s), at the price of disk, since the leaves
	// created then are hours to days of writes wide and stay until C passes
	// them after recovery. Running out of disk is slower and more visible
	// than running out of lock slots; the maintainer warns when the budget
	// is reached (kv_events_filled_partitions and
	// kv_events_backlog_partitions show it), and retirement failure is
	// logged as an error.
	partitionMaxLive = 6
	// partitionMaxBacklogDoublings caps the doublings the retirement backlog
	// (filled leaves below the compacted revision) causes within the lock
	// budget; see partitionMaxLive.
	partitionMaxBacklogDoublings = 3
	// partitionLockBudget is the number of filled leaves beyond which every
	// further filled leaf doubles the width: with the current leaf and two
	// ahead, 19 leaves and about 83 locks per point read, so that some 75
	// concurrent unpruned reads fit the default shared lock table. See
	// partitionMaxLive.
	partitionLockBudget = 16
	// partitionBudgetMaxWidth caps widths beyond the lock budget: 2^44
	// revisions, about 2.8 years at 200k/s, so the doubling, not the cap,
	// bounds the leaf count.
	partitionBudgetMaxWidth int64 = 1 << 44
	// partitionRateHalfLife is the half-life of the write-rate estimate.
	partitionRateHalfLife = 30 * time.Second
)

// partitionRate estimates the revision rate from samples of the revision.
type partitionRate struct {
	at       time.Time
	revision int64
	perSec   float64
}

// observe adds a sample and returns the estimated revisions per second.
func (r *partitionRate) observe(now time.Time, revision int64) float64 {
	if r.at.IsZero() || revision < r.revision {
		r.at, r.revision = now, revision
		return r.perSec
	}
	elapsed := now.Sub(r.at)
	if elapsed < time.Second {
		return r.perSec
	}
	sample := float64(revision-r.revision) / elapsed.Seconds()
	// An exponential moving average with a half-life in wall time.
	weight := 1 - math.Exp2(-elapsed.Seconds()/partitionRateHalfLife.Seconds())
	if r.perSec == 0 {
		weight = 1
	}
	r.perSec += weight * (sample - r.perSec)
	r.at, r.revision = now, revision
	return r.perSec
}

// partitionWidth returns the width of the next partition at rate revisions
// per second with filled tier-0 partitions, backlog of them wholly below the
// compacted revision: about partitionWidthWindow of writes, doubled for each
// filled partition beyond two below partitionMaxLive, so that while
// compaction holds partitions their count grows only logarithmically once
// near the cap. Within the lock budget the backlog's share of the doublings
// is capped at partitionMaxBacklogDoublings; beyond partitionLockBudget
// filled partitions each one more doubles the width again, up to
// partitionBudgetMaxWidth (see partitionMaxLive).
func partitionWidth(rate float64, filled, backlog int, minWidth int64) int64 {
	width := max(minWidth, int64(rate*partitionWidthWindow.Seconds()))
	over := max(0, filled-(partitionMaxLive-2))
	held := max(0, filled-backlog-(partitionMaxLive-2)) // beyond the cap without the backlog
	doublings := held + min(over-held, partitionMaxBacklogDoublings)
	maxWidth := partitionMaxWidth
	if filled > partitionLockBudget {
		doublings += filled - partitionLockBudget
		maxWidth = partitionBudgetMaxWidth
	}
	for ; doublings > 0 && width < maxWidth; doublings-- {
		width *= 2
	}
	return min(max(width, minWidth), maxWidth)
}

// partitionLead returns how far the horizon should be ahead of the highest
// reserved revision: partitionLeadWindow of writes, and at least two
// minimum widths. It does not depend on the width, which grows with the
// number of filled partitions.
func partitionLead(rate float64, minWidth int64) int64 {
	return max(2*minWidth, int64(rate*partitionLeadWindow.Seconds()))
}

// partitionMaxExtensionBlock caps the block partitionExtensionBound
// considers, so the lead cannot overflow.
const partitionMaxExtensionBlock int64 = 1 << 36

// partitionExtensionBound is the largest reservation extension a sequencer
// with reservation block bump (Options.SequenceBumpSize; 0 means the
// controller's default) asks for: an adaptive extension grows to
// fencedRevisionMaxBlockFactor blocks.
func partitionExtensionBound(bump int64) int64 {
	if bump <= 0 {
		bump = defaultRevisionReservationBlock
	}
	return min(bump, partitionMaxExtensionBlock) * fencedRevisionMaxBlockFactor
}

// partitionPlan is the maintainer's view of the partitions.
type partitionPlan struct {
	rate                      float64 // revisions per second
	reserved, horizon, demand int64
	filled                    int // partitions starting at or below reserved
	backlog                   int // filled partitions wholly below the compacted revision
	minWidth, leadOverride    int64
	fixedWidth                int64 // tests and benchmarks: every width
	// block is the largest reservation extension the sequencer can ask
	// for (fencedRevisionMaxBlockFactor reservation blocks): the lead never
	// falls below it, so an extension never waits for a new leaf.
	block int64
}

// next returns the width of the next partition to create, or 0 when the
// horizon is far enough ahead: lead past the highest reserved revision and
// covering every refused reservation.
func (p partitionPlan) next() int64 {
	lead := partitionLead(p.rate, p.minWidth)
	if p.leadOverride > 0 {
		lead = p.leadOverride
	}
	lead = max(lead, p.block)
	if p.horizon >= max(p.reserved+1+lead, p.demand) {
		return 0
	}
	if p.fixedWidth > 0 {
		return p.fixedWidth
	}
	return partitionWidth(p.rate, p.filled, p.backlog, p.minWidth)
}

// partitionMaintainerState is the Store's maintainer state and metrics.
type partitionMaintainerState struct {
	// wake is signalled by a reservation the horizon refused.
	wake chan struct{}
	// demand is the highest horizon a refused reservation needed.
	demand atomic.Int64
	// stalls counts reservation attempts the horizon refused.
	stalls atomic.Int64
	// live is the number of tier-0 partitions, headroom the horizon's lead
	// over the highest reserved revision (horizon-1-reserved), and filled
	// and backlog the filled partitions and those of them wholly below the
	// compacted revision, as last seen. overBudget is whether filled was
	// last above partitionLockBudget.
	live, headroom, filled, backlog atomic.Int64
	overBudget                      atomic.Bool
	// created and failures count partitions created and failed attempts;
	// consecutiveFailures the failed attempts since the last success.
	created, failures, consecutiveFailures atomic.Int64

	// Tests: minWidth overrides partitionMinWidth, lead the lead, fixedWidth
	// fixes every width, and while hold is non-nil the maintainer creates
	// nothing until it is closed.
	minWidth, lead, fixedWidth int64
	hold                       atomic.Pointer[chan struct{}]

	retirement partitionRetirementState
}

// onHorizonStall records a reservation refused by the horizon and wakes the
// maintainer. It never blocks.
func (s *Store) onHorizonStall(need int64) {
	p := &s.partitions
	p.stalls.Add(1)
	for {
		current := p.demand.Load()
		if need <= current || p.demand.CompareAndSwap(current, need) {
			break
		}
	}
	select {
	case p.wake <- struct{}{}:
	default:
	}
}

// partitionMaintainerWorker keeps the horizon ahead of reservations until
// ctx, the term's worker context, ends. It runs only on a range-partitioned
// kv_events.
func (s *Store) partitionMaintainerWorker(ctx context.Context, pg *postgres.Backend) {
	logger.InfoContext(ctx, "kv_events partition maintainer started")
	defer logger.InfoContext(ctx, "kv_events partition maintainer stopped")
	ticker := time.NewTicker(partitionMaintainerInterval)
	defer ticker.Stop()
	var rate partitionRate
	for {
		s.maintainPartitions(ctx, pg, &rate)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		case <-s.partitions.wake:
		}
	}
}

// maintainPartitions creates partitions until the horizon is at least the
// lead ahead of the highest reserved revision and covers every refused
// reservation. A failure is logged and retried on the next pass.
func (s *Store) maintainPartitions(ctx context.Context, pg *postgres.Backend, rate *partitionRate) {
	p := &s.partitions
	h, err := s.captureRevisionRuntime(ctx)
	if err != nil {
		return
	}
	status, err := pg.KVEventsPartitionStatus(ctx)
	if err != nil {
		s.partitionFailure(ctx, pg, "status", err)
		return
	}
	minWidth := partitionMinWidth
	if p.minWidth > 0 {
		minWidth = p.minWidth
	}
	perSec := rate.observe(time.Now(), status.ReservedThrough)
	plan := partitionPlan{rate: perSec, reserved: status.ReservedThrough, horizon: status.Horizon, demand: p.demand.Load(),
		filled: status.FilledPartitions, backlog: status.BacklogPartitions, minWidth: minWidth, leadOverride: p.lead, block: partitionExtensionBound(s.sequenceBumpSize)}
	if fixed := max(postgres.KVEventsFixedPartitionWidth(), p.fixedWidth); fixed > 0 {
		// Tests and benchmarks: every leaf this wide, two of them ahead.
		plan.fixedWidth, plan.leadOverride = fixed, max(p.lead, 2*fixed)
	}
	p.live.Store(int64(status.LivePartitions))
	p.headroom.Store(status.Horizon - 1 - status.ReservedThrough)
	s.observeLockBudget(ctx, status)
	for width := plan.next(); width > 0 && ctx.Err() == nil; width = plan.next() {
		if hold := p.hold.Load(); hold != nil {
			select {
			case <-*hold:
			case <-ctx.Done():
				return
			}
			continue
		}
		horizon, err := pg.ExtendKVEventsHorizon(ctx, h.Token, width)
		if err != nil {
			if ctx.Err() == nil {
				s.partitionFailure(ctx, pg, "extend", err)
			}
			return
		}
		logger.InfoContext(ctx, "kv_events partition created", "from", status.Horizon, "to", horizon,
			"width", width, "reserved_through", status.ReservedThrough, "rate_per_sec", int64(perSec))
		if plan.horizon <= plan.reserved {
			plan.filled++ // created below a reservation: already filling
		}
		status.Horizon, plan.horizon = horizon, horizon
		status.LivePartitions++
		p.created.Add(1)
		p.consecutiveFailures.Store(0)
		p.live.Store(int64(status.LivePartitions))
		p.headroom.Store(status.Horizon - 1 - status.ReservedThrough)
	}
}

// observeLockBudget records the filled and backlog partition counts and
// warns when the filled ones exceed partitionLockBudget, from where on each
// new partition is twice as wide as the last (see partitionMaxLive), and
// again once they are back within it.
func (s *Store) observeLockBudget(ctx context.Context, status postgres.KVEventsPartitionStatus) {
	p := &s.partitions
	p.filled.Store(int64(status.FilledPartitions))
	p.backlog.Store(int64(status.BacklogPartitions))
	over := status.FilledPartitions > partitionLockBudget
	if over == p.overBudget.Swap(over) {
		return
	}
	if over {
		logger.WarnContext(ctx, "kv_events filled partitions exceed the lock budget; new partitions double in width until retirement catches up",
			"filled", status.FilledPartitions, "backlog", status.BacklogPartitions, "budget", partitionLockBudget,
			"compacted", status.CompactedRevision, "reserved_through", status.ReservedThrough)
		return
	}
	logger.InfoContext(ctx, "kv_events filled partitions back within the lock budget",
		"filled", status.FilledPartitions, "backlog", status.BacklogPartitions, "budget", partitionLockBudget)
}

// partitionEscalation is how many consecutive failed passes make the
// maintainer report an error, with the sessions blocking its DDL.
const partitionEscalation = 10

// partitionFailure counts and logs a failed maintainer pass, at most once a
// minute after the first. Persistent failure (partitionEscalation passes in
// a row, about as many seconds) is logged as an error, naming the sessions
// whose locks on kv_events block partition DDL, since the horizon's lead
// then runs down and writes will stall.
func (s *Store) partitionFailure(ctx context.Context, pg *postgres.Backend, phase string, err error) {
	p := &s.partitions
	n := p.failures.Add(1)
	consecutive := p.consecutiveFailures.Add(1)
	if consecutive >= partitionEscalation && (consecutive-partitionEscalation)%60 == 0 {
		var blockers []string
		if pg != nil {
			blockers, _ = pg.KVEventsDDLBlockers(ctx)
		}
		logger.ErrorContext(ctx, "kv_events partition maintainer keeps failing; writes stall once the horizon is reached",
			"phase", phase, "consecutive_failures", consecutive, "headroom", p.headroom.Load(), "blockers", blockers, "error", err)
		return
	}
	if n == 1 || n%60 == 0 {
		logger.WarnContext(ctx, "kv_events partition maintainer failed; retrying", "phase", phase, "failures", n, "error", err)
	}
}
