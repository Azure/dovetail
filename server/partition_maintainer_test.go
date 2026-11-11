// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"
)

func TestPartitionWidth(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name          string
		rate          float64
		live, backlog int
		want          int64
	}{
		{name: "idle", rate: 0, live: 3, want: partitionMinWidth},
		{name: "slow", rate: 100, live: 3, want: partitionMinWidth},
		{name: "150s of writes", rate: 200_000, live: 3, want: 30_000_000},
		{name: "near the cap doubles", rate: 200_000, live: partitionMaxLive - 1, want: 60_000_000},
		{name: "past the cap doubles again", rate: 200_000, live: partitionMaxLive, want: 120_000_000},
		{name: "never wider than the maximum", rate: 1e9, live: 3, want: partitionMaxWidth},
		{name: "never wider than the maximum within the lock budget", rate: 200_000, live: partitionLockBudget, want: partitionMaxWidth},
		{name: "a backlog below the cap changes nothing", rate: 200_000, live: 3, backlog: 2, want: 30_000_000},
		{name: "a backlog doubles like held leaves at first", rate: 200_000, live: partitionMaxLive, backlog: 2, want: 120_000_000},
		{name: "a backlog doubles at most three times within the lock budget", rate: 200_000, live: partitionLockBudget, backlog: partitionLockBudget - 2, want: 240_000_000},
		{name: "a stuck retirement with compaction caught up", rate: 194_000, live: 10, backlog: 9, want: 8 * 29_100_000},
		{name: "held leaves still double past a backlog", rate: 200_000, live: 12, backlog: 5, want: 30_000_000 << 6},
		{name: "a backlog never narrows held leaves", rate: 200_000, live: partitionLockBudget, backlog: 1, want: partitionMaxWidth},
		{name: "past the lock budget each leaf doubles again", rate: 200_000, live: partitionLockBudget + 1, backlog: partitionLockBudget - 1, want: 480_000_000},
		{name: "past the lock budget widths pass the usual maximum", rate: 200_000, live: partitionLockBudget + 4, backlog: partitionLockBudget + 2, want: 3_840_000_000},
		{name: "past the lock budget widths stop at the budget maximum", rate: 200_000, live: 100, backlog: 98, want: partitionBudgetMaxWidth},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.want, partitionWidth(tt.rate, tt.live, tt.backlog, partitionMinWidth))
		})
	}
	assert.Equal(t, int64(1000), partitionWidth(0, 1, 0, 1000), "a test minimum width")
}

func TestPartitionLead(t *testing.T) {
	t.Parallel()
	assert.Equal(t, 2*partitionMinWidth, partitionLead(0, partitionMinWidth))
	assert.Equal(t, int64(60_000_000), partitionLead(200_000, partitionMinWidth), "five minutes of writes")
	assert.Equal(t, int64(200), partitionLead(0, 100), "a test minimum width")
}

// TestPartitionLeadCoversExtensions checks that the lead never falls below
// a fully grown reservation extension, fixed widths included.
func TestPartitionLeadCoversExtensions(t *testing.T) {
	t.Parallel()
	assert.Equal(t, int64(defaultRevisionReservationBlock*fencedRevisionMaxBlockFactor), partitionExtensionBound(0))
	assert.Equal(t, int64(DefaultBumpSize*fencedRevisionMaxBlockFactor), partitionExtensionBound(DefaultBumpSize))
	assert.Equal(t, int64(320), partitionExtensionBound(20))
	assert.Equal(t, partitionMaxExtensionBlock*fencedRevisionMaxBlockFactor, partitionExtensionBound(1<<62), "capped")
	plan := partitionPlan{reserved: 1000, horizon: 1000 + 1 + 100, fixedWidth: 50, leadOverride: 100, block: partitionExtensionBound(20)}
	assert.Equal(t, int64(50), plan.next(), "a 100 lead is below a 320-revision extension")
	plan.horizon = 1000 + 1 + 320
	assert.Zero(t, plan.next())
	big := partitionPlan{reserved: 1, horizon: 2 + 2*partitionMinWidth, minWidth: partitionMinWidth, block: partitionExtensionBound(1 << 20)}
	assert.Positive(t, big.next(), "a 16Mi extension needs more than two minimum widths")
}

// partitionSimulation is the outcome of simulatePartitions.
type partitionSimulation struct {
	maxAhead, maxLeaves, leavesAtEnd, created, maxFilled int
	maxWidth, maxLead                                    int64
}

// simulatePartitions runs the maintainer's plan once a second for a
// duration at a steady rate, from a new database's three minimum-width
// partitions. With compacting, the compacted revision trails the
// reservations by partitionLeadWindow of writes; without it, it stays at 0.
// With retire (which implies compacting), a leaf retires once the compacted
// revision has passed its upper bound; without it, leaves below the
// compacted revision are retirement's backlog.
func simulatePartitions(rate float64, duration time.Duration, retire, compacting bool) partitionSimulation {
	type leaf struct{ lo, hi int64 }
	leaves := []leaf{{0, partitionMinWidth}, {partitionMinWidth, 2 * partitionMinWidth}, {2 * partitionMinWidth, 3 * partitionMinWidth}}
	horizon := 3 * partitionMinWidth
	var reserved int64 = 1
	var sim partitionSimulation
	for second := 0; second < int(duration.Seconds()); second++ {
		reserved += int64(rate)
		var compacted int64
		if retire || compacting {
			compacted = reserved - int64(rate*partitionLeadWindow.Seconds())
		}
		if retire {
			for len(leaves) > 1 && leaves[0].hi <= compacted {
				leaves = leaves[1:]
			}
		}
		filled, backlog := 0, 0
		for _, l := range leaves {
			if l.lo <= reserved {
				filled++
			}
			if l.hi <= compacted {
				backlog++
			}
		}
		plan := partitionPlan{rate: rate, reserved: reserved, horizon: horizon, filled: filled, backlog: backlog, minWidth: partitionMinWidth}
		for width := plan.next(); width > 0; width = plan.next() {
			leaves = append(leaves, leaf{horizon, horizon + width})
			horizon += width
			plan.horizon = horizon
			sim.created++
			sim.maxWidth = max(sim.maxWidth, width)
		}
		sim.maxAhead = max(sim.maxAhead, len(leaves)-filled)
		sim.maxFilled = max(sim.maxFilled, filled)
		sim.maxLeaves = max(sim.maxLeaves, len(leaves))
		sim.maxLead = max(sim.maxLead, horizon-reserved)
	}
	sim.leavesAtEnd = len(leaves)
	return sim
}

// TestPartitionPolicySimulation checks that the width and the lead do not
// run away: the empty partitions ahead of writes stay few, the lead stays
// near its window, widths only grow once many partitions have filled, and
// the leaf count stays bounded: about ten with retirement, which the lock
// budget needs, and growing slowly while compaction is stopped. While
// retirement is stuck behind a compaction that keeps up, widths stop
// growing at eight times the base and the leaf count grows linearly.
func TestPartitionPolicySimulation(t *testing.T) {
	t.Parallel()
	tests := []struct {
		rate       float64
		duration   time.Duration
		retire     bool
		compacting bool
		maxLeaves  int
	}{
		{rate: 200_000, duration: 10 * time.Second, maxLeaves: 6},
		{rate: 100, duration: 24 * time.Hour, maxLeaves: 10},
		{rate: 5_000, duration: 24 * time.Hour, maxLeaves: 15},
		{rate: 10_000, duration: 6 * time.Hour, maxLeaves: 15},
		{rate: 200_000, duration: time.Hour, maxLeaves: 15},
		{rate: 200_000, duration: 24 * time.Hour, maxLeaves: 20},
		{rate: 100, duration: 24 * time.Hour, retire: true, maxLeaves: 10},
		{rate: 5_000, duration: 24 * time.Hour, retire: true, maxLeaves: 10},
		{rate: 200_000, duration: 24 * time.Hour, retire: true, maxLeaves: 10},
		// Retirement stuck, compaction caught up: the failure that made
		// widths run away. A leaf per 8 base widths (20 minutes of writes).
		// Then, past the lock budget, widths double again so that the leaf
		// count stays bounded however long retirement stays stuck.
		{rate: 194_000, duration: time.Hour, compacting: true, maxLeaves: 12},
		{rate: 194_000, duration: 24 * time.Hour, compacting: true, maxLeaves: 30},
		{rate: 194_000, duration: 7 * 24 * time.Hour, compacting: true, maxLeaves: 30},
		{rate: 5_000, duration: 7 * 24 * time.Hour, compacting: true, maxLeaves: 30},
		{rate: 200_000, duration: 7 * 24 * time.Hour, maxLeaves: 30},
	}
	for _, tt := range tests {
		t.Run(fmt.Sprintf("%.0f/s for %s retire %v compacting %v", tt.rate, tt.duration, tt.retire, tt.compacting), func(t *testing.T) {
			t.Parallel()
			sim := simulatePartitions(tt.rate, tt.duration, tt.retire, tt.compacting)
			t.Logf("leaves at most %d (filled %d), at the end %d, ahead %d, widest %d, lead %d (%.0fs of writes), created %d",
				sim.maxLeaves, sim.maxFilled, sim.leavesAtEnd, sim.maxAhead, sim.maxWidth, sim.maxLead, float64(sim.maxLead)/tt.rate, sim.created)
			lead := partitionLead(tt.rate, partitionMinWidth)
			base := partitionWidth(tt.rate, 0, 0, partitionMinWidth)
			assert.LessOrEqual(t, sim.maxAhead, 4, "few empty partitions ahead of writes")
			assert.LessOrEqual(t, sim.maxLead, lead+sim.maxWidth+int64(tt.rate), "the lead stays within one width of its target")
			assert.LessOrEqual(t, sim.maxLeaves, tt.maxLeaves, "the leaf count stays bounded")
			if tt.duration <= time.Minute {
				// At start the lead is in partitions of the base width.
				assert.LessOrEqual(t, sim.created, int(lead/base)+1, "no burst of partitions at start")
				assert.Equal(t, base, sim.maxWidth, "no doubling before partitions fill")
			}
			if tt.retire {
				// Compaction's lag can leave a fifth filled partition now and
				// then, which doubles one width; never more.
				assert.LessOrEqual(t, sim.maxWidth, 2*base, "with retirement, widths double at most once")
			} else if tt.compacting && tt.duration <= time.Hour {
				assert.LessOrEqual(t, sim.maxWidth, base<<partitionMaxBacklogDoublings,
					"within the lock budget, a retirement backlog doubles widths at most partitionMaxBacklogDoublings times")
			}
			assert.LessOrEqual(t, sim.maxFilled, partitionLockBudget+10, "filled leaves stay within a few doublings of the lock budget")
		})
	}
}

func TestPartitionRate(t *testing.T) {
	t.Parallel()
	var r partitionRate
	start := time.Unix(1000, 0)
	assert.Zero(t, r.observe(start, 100))
	assert.Zero(t, r.observe(start.Add(500*time.Millisecond), 200), "samples closer than a second are ignored")
	assert.InDelta(t, 1000, r.observe(start.Add(time.Second), 1100), 1e-9, "the first rate is taken as is")
	// A long gap at a new rate mostly replaces the old one.
	got := r.observe(start.Add(301*time.Second), 1100+300*2000)
	assert.InDelta(t, 2000, got, 2)
	// A revision that goes backwards (a new database) restarts the estimate.
	assert.InDelta(t, got, r.observe(start.Add(302*time.Second), 5), 1e-9)
}

// horizonTestManager refuses reservations with ErrRevisionHorizon while
// blocked, reserving nothing.
type horizonTestManager struct {
	*fencedTestManager
	blocked atomic.Bool
	refused atomic.Int64
}

func (m *horizonTestManager) ReserveRevisions(ctx context.Context, token backend.RevisionToken, count int64) (backend.RevisionReservation, error) {
	if m.blocked.Load() {
		m.refused.Add(1)
		return backend.RevisionReservation{}, backend.ErrRevisionHorizon
	}
	return m.fencedTestManager.ReserveRevisions(ctx, token, count)
}

// TestFencedRevisionSequencerWaitsForHorizon checks that an extension the
// horizon refuses neither fails an allocation for good nor retires the term:
// while it retries, allocations it would serve are refused at once with
// ErrRevisionHorizon (their callers may hold a transaction open), and they
// succeed once the horizon moves.
func TestFencedRevisionSequencerWaitsForHorizon(t *testing.T) {
	t.Parallel()
	state, r := fencedTestActivation(1, 100, 10)
	m := &horizonTestManager{fencedTestManager: &fencedTestManager{state: state}}
	m.blocked.Store(true)
	events := make(chan FencedRevisionRecoveryRequest, 16)
	var need atomic.Int64
	s, err := NewFencedRevisionSequencer(m, FencedRevisionSequencerOptions{StuckWatermarkTimeout: time.Hour,
		OnRecoveryRequest: func(event FencedRevisionRecoveryRequest) { events <- event },
		OnHorizonStall:    func(n int64) { need.Store(n) }})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	require.NoError(t, s.InstallTerm(t.Context(), state, r))
	require.NoError(t, s.MarkReady(t.Context(), state.Claim, state.Token))

	// The activation reservation covers 101..110; 111.. needs an extension.
	first, err := s.Allocate(t.Context(), state.Token, 10)
	require.NoError(t, err)
	require.Equal(t, int64(101), first.Start)
	started := time.Now()
	_, err = s.Allocate(t.Context(), state.Token, 5)
	require.ErrorIs(t, err, backend.ErrRevisionHorizon, "a stalled allocation is refused")
	require.Less(t, time.Since(started), 2*time.Second, "and refused promptly")
	require.Eventually(t, func() bool { return m.refused.Load() >= 3 }, 5*time.Second, time.Millisecond, "the extension retries")
	require.Equal(t, int64(116), need.Load(), "the stall reports the horizon it needs")
	_, err = s.Allocate(t.Context(), state.Token, 1)
	require.ErrorIs(t, err, backend.ErrRevisionHorizon)
	current, err := s.State(t.Context())
	require.NoError(t, err)
	require.True(t, current.Ready, "a horizon stall must not retire the term")

	m.blocked.Store(false)
	require.Eventually(t, func() bool {
		got, err := s.Allocate(t.Context(), state.Token, 5)
		return err == nil && got.Start == 111
	}, 5*time.Second, 5*time.Millisecond, "allocation resumes once the horizon moves")
	select {
	case event := <-events:
		t.Fatalf("unexpected recovery request %+v", event)
	default:
	}
}

func TestOnHorizonStallRecordsDemand(t *testing.T) {
	t.Parallel()
	s := &Store{}
	s.partitions.wake = make(chan struct{}, 1)
	s.onHorizonStall(500)
	s.onHorizonStall(300)
	s.onHorizonStall(700)
	assert.Equal(t, int64(700), s.partitions.demand.Load())
	assert.Equal(t, int64(3), s.partitions.stalls.Load())
	assert.Len(t, s.partitions.wake, 1, "wakes coalesce and never block")
	(&Store{}).onHorizonStall(1) // a nil wake channel never blocks either
}
