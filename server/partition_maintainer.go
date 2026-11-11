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
	partitionMaxLive = 6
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
// per second with filled tier-0 partitions: about partitionWidthWindow of
// writes, doubled for each filled partition beyond two below
// partitionMaxLive, so that while partitions are not retired their count
// grows only logarithmically once near the cap.
func partitionWidth(rate float64, filled int, minWidth int64) int64 {
	width := max(minWidth, int64(rate*partitionWidthWindow.Seconds()))
	for over := filled - (partitionMaxLive - 2); over > 0 && width < partitionMaxWidth; over-- {
		width *= 2
	}
	return min(max(width, minWidth), partitionMaxWidth)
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
	return partitionWidth(p.rate, p.filled, p.minWidth)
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
	// over the highest reserved revision (horizon-1-reserved), as last seen.
	live, headroom atomic.Int64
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
		filled: status.FilledPartitions, minWidth: minWidth, leadOverride: p.lead, block: partitionExtensionBound(s.sequenceBumpSize)}
	if fixed := max(postgres.KVEventsFixedPartitionWidth(), p.fixedWidth); fixed > 0 {
		// Tests and benchmarks: every leaf this wide, two of them ahead.
		plan.fixedWidth, plan.leadOverride = fixed, max(p.lead, 2*fixed)
	}
	p.live.Store(int64(status.LivePartitions))
	p.headroom.Store(status.Horizon - 1 - status.ReservedThrough)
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
