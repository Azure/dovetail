// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sort"
	"sync"
	"time"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/pkg/logger"
)

const (
	// FencedRevisionCompletionLimit is a per-call protocol limit, not an etcd
	// transaction-size limit. Callers must not silently split completion batches.
	FencedRevisionCompletionLimit = 4096
	fencedRevisionWindow          = int64(1 << 20)
)

type FencedRevisionRecoveryReason uint8

const (
	FencedRevisionUnknownOutcome FencedRevisionRecoveryReason = iota + 1
	FencedRevisionStuckAllocation
	FencedRevisionCompletionBudget
	FencedRevisionOperationFailure // internal diagnostic; no wire-protocol change
)

// FencedRevisionRecoveryRequest retains the original claim, including after a
// replacement term is installed. Recovery must close admission using this claim.
type FencedRevisionRecoveryRequest struct {
	Claim  backend.RevisionClaim
	Token  backend.RevisionToken
	Reason FencedRevisionRecoveryReason
}

type FencedRevisionSequencerOptions struct {
	StuckWatermarkTimeout time.Duration
	// OnRecoveryRequest must be a nonblocking notification to the parent's
	// recovery controller. It must not perform SQL or call Close (which joins
	// this callback worker). The parent owns recovery and durable admission.
	OnRecoveryRequest func(FencedRevisionRecoveryRequest)
	// ReservationBlock is the minimum size of a reservation extension. Zero
	// reserves only the shortfall, which costs a durable round trip per
	// allocation once the activation reservation is spent. A block never
	// exceeds what activation already reserves, so failover gaps keep their
	// existing bound.
	ReservationBlock int64
}

type fencedRevisionInterval struct{ start, end int64 } // end is exclusive
type fencedRevisionAllocation struct {
	fencedRevisionInterval
	issued time.Time
}

type fencedRevisionTerm struct {
	publication         *fencedRevisionPublication
	publicationTarget   int64
	publicationBusy     bool
	state               backend.RevisionState
	ctx                 context.Context
	cancel              context.CancelFunc
	next, end           int64
	pending             []fencedRevisionAllocation
	completed           []fencedRevisionInterval
	publishWaiters      int // MarkComplete callers with accepted, unpublished completions
	wake                chan struct{}
	announcementClaimed bool // one shot for this term; MarkReady never resets it
}

type fencedRevisionPublication struct {
	ctx               context.Context
	cancel            context.CancelFunc
	started, deadline time.Time
	target            int64
	active            bool
	stop              func() bool
	release           func()
}

// Stop is nonblocking: if the callback has started, it alone releases its
// WaitGroup ownership on exit. Never join a callback while holding s.mu.
func (s *FencedRevisionSequencer) finishPublicationLocked(t *fencedRevisionTerm) {
	p := t.publication
	if p == nil || !p.active {
		return
	}
	p.active = false
	t.publicationBusy = false
	if p.stop() {
		p.release()
	}
	p.cancel()
}

// FencedRevisionSequencer is dormant: it neither claims leadership nor activates
// epochs. InstallTerm consumes an acknowledged activation, then MarkReady must
// durably publish readiness before any allocation. Only acknowledged watermark
// publications are exposed by State. A retired term can never be reinstalled.
type FencedRevisionSequencer struct {
	manager                    backend.RevisionManager
	options                    FencedRevisionSequencerOptions
	ctx                        context.Context
	cancel                     context.CancelFunc
	wg                         sync.WaitGroup
	mu                         sync.Mutex
	term                       *fencedRevisionTerm
	allocateGate, completeGate chan struct{}
	recovery                   chan FencedRevisionRecoveryRequest
}

func NewFencedRevisionSequencer(manager backend.RevisionManager, options FencedRevisionSequencerOptions) (*FencedRevisionSequencer, error) {
	if manager == nil || options.StuckWatermarkTimeout <= 0 || options.OnRecoveryRequest == nil || options.ReservationBlock < 0 {
		return nil, backend.ErrRevisionLimit
	}
	ctx, cancel := context.WithCancel(context.Background())
	s := &FencedRevisionSequencer{manager: manager, options: options, ctx: ctx, cancel: cancel,
		allocateGate: make(chan struct{}, 1), completeGate: make(chan struct{}, 1),
		recovery: make(chan FencedRevisionRecoveryRequest, FencedRevisionCompletionLimit)}
	s.wg.Add(2)
	// Both workers exit on Close; the callback contract forbids blocking/joining.
	go func() {
		defer s.wg.Done()
		interval := min(options.StuckWatermarkTimeout, WatermarkSyncInterval)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case now := <-ticker.C:
				s.checkStuck(now)
			}
		}
	}()
	go func() {
		defer s.wg.Done()
		for {
			select {
			case <-ctx.Done():
				return
			case event := <-s.recovery:
				options.OnRecoveryRequest(event)
			}
		}
	}()
	return s, nil
}

// Close cancels term operations and joins owned workers. The parent must close
// durable admission separately; Close never runs SQL or waits for caller RPCs.
func (s *FencedRevisionSequencer) Close() error {
	s.mu.Lock()
	s.cancel()
	if s.term != nil {
		s.finishPublicationLocked(s.term)
		s.term.state.Ready = false
		s.term.state.Open = false
		s.term.cancel()
	}
	s.mu.Unlock()
	s.wg.Wait()
	return nil
}

func (s *FencedRevisionSequencer) InstallTerm(ctx context.Context, state backend.RevisionState, reservation backend.RevisionReservation) error {
	if !state.Active || !state.Open || state.Ready || !state.Token.Valid() ||
		state.Claim.ID <= 0 || state.Claim.Owner != state.Token.Owner || state.Floor < 0 ||
		state.VisibleRevision != state.Floor || reservation.Token != state.Token ||
		reservation.Start <= 0 || reservation.Start-1 != state.Floor ||
		reservation.EndExclusive <= reservation.Start || reservation.EndExclusive-1 != state.ReservedThrough {
		return backend.ErrRevisionToken
	}
	loadCtx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(s.ctx, cancel)
	defer stop()
	defer cancel()
	actual, err := s.manager.LoadRevisionState(loadCtx)
	if err != nil {
		return fmt.Errorf("load revision activation: %w", err)
	}
	if actual != state {
		return backend.ErrRevisionAdmissionClosed
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := loadCtx.Err(); err != nil {
		return err
	}
	if s.ctx.Err() != nil || (s.term != nil && (state.Token.Epoch <= s.term.state.Token.Epoch || state.Floor < s.term.state.ReservedThrough)) {
		return backend.ErrRevisionAdmissionClosed
	}
	// Reserve one queue slot for this term's eventual retirement. Only retirement
	// sends, under mu, and each installed term sends at most once. Never drop one.
	if len(s.recovery) == cap(s.recovery) {
		return backend.ErrRevisionLimit
	}
	if s.term != nil {
		s.finishPublicationLocked(s.term)
		s.term.state.Ready, s.term.state.Open = false, false
		s.term.cancel()
	}
	termCtx, termCancel := context.WithCancel(s.ctx)
	s.term = &fencedRevisionTerm{state: state, ctx: termCtx, cancel: termCancel,
		next: reservation.Start, end: reservation.EndExclusive, wake: make(chan struct{})}
	return nil
}

func (s *FencedRevisionSequencer) currentLocked(token backend.RevisionToken, ready bool) (*fencedRevisionTerm, error) {
	if !token.Valid() {
		return nil, backend.ErrRevisionToken
	}
	t := s.term
	if s.ctx.Err() != nil || t == nil || t.ctx.Err() != nil || t.state.Token != token || (ready && !t.state.Ready) {
		return nil, backend.ErrRevisionAdmissionClosed
	}
	return t, nil
}

func (s *FencedRevisionSequencer) retireLocked(t *fencedRevisionTerm, reason FencedRevisionRecoveryReason) {
	if s.term != t || t.ctx.Err() != nil {
		return
	}
	t.state.Ready, t.state.Open = false, false
	t.cancel()
	logger.Warn("revision term retired", "epoch", t.state.Token.Epoch, "claim", t.state.Claim.ID, "reason", reason, "visible_revision", t.state.VisibleRevision, "publication_target", t.publicationTarget, "publication_busy", t.publicationBusy)
	s.finishPublicationLocked(t)
	s.recovery <- FencedRevisionRecoveryRequest{Claim: t.state.Claim, Token: t.state.Token, Reason: reason}
}

func (s *FencedRevisionSequencer) checkStuck(now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	t := s.term
	if t == nil || !t.state.Ready {
		return
	}
	if p := t.publication; p != nil && p.active && (p.ctx.Err() != nil || !now.Before(p.deadline)) {
		s.expirePublicationLocked(t, p, now)
		return
	}
	missing, issued, found := firstIncompleteRevision(t.pending, t.completed, t.state.VisibleRevision)
	if found && now.Sub(issued) > s.options.StuckWatermarkTimeout {
		var publicationElapsed time.Duration
		var publicationDeadline time.Time
		if p := t.publication; p != nil {
			publicationElapsed = now.Sub(p.started)
			publicationDeadline = p.deadline
		}
		logger.Warn("revision allocation stuck", "phase", "allocation", "epoch", t.state.Token.Epoch, "missing_revision", missing, "oldest_age", now.Sub(issued), "visible_revision", t.state.VisibleRevision, "publication_target", t.publicationTarget, "publication_busy", t.publicationBusy, "publication_elapsed", publicationElapsed, "publication_deadline", publicationDeadline, "allocated_through", t.next-1)
		s.retireLocked(t, FencedRevisionStuckAllocation)
		return
	}
	// Completions accepted for a group publish whose waiters all gave up
	// have no publisher. Treat them like an incomplete allocation of the
	// same age, as before group commit.
	if t.publishWaiters > 0 || (t.publication != nil && t.publication.active) {
		return
	}
	target := contiguousCompletionTarget(t.completed, t.state.VisibleRevision)
	if target == t.state.VisibleRevision {
		return
	}
	for _, allocation := range t.pending {
		if allocation.end-1 <= t.state.VisibleRevision {
			continue
		}
		if now.Sub(allocation.issued) > s.options.StuckWatermarkTimeout {
			logger.Warn("revision completion unpublished", "phase", "publication", "epoch", t.state.Token.Epoch, "visible_revision", t.state.VisibleRevision, "completed_through", target, "oldest_age", now.Sub(allocation.issued))
			s.retireLocked(t, FencedRevisionStuckAllocation)
		}
		return
	}
}

// Both lists are ordered. Sweep intervals, never individual revisions, and
// retain the original issue time even for a partially completed allocation.
func firstIncompleteRevision(pending []fencedRevisionAllocation, completed []fencedRevisionInterval, visible int64) (int64, time.Time, bool) {
	j := 0
	for _, allocation := range pending {
		if allocation.end-1 <= visible {
			continue
		}
		candidate := allocation.start
		if candidate <= visible {
			candidate = visible + 1
		} // visible < end-1, so no overflow
		for candidate < allocation.end {
			for j < len(completed) && completed[j].end <= candidate {
				j++
			}
			if j == len(completed) || completed[j].start > candidate {
				return candidate, allocation.issued, true
			}
			candidate = completed[j].end
		}
	}
	return 0, time.Time{}, false
}

func (s *FencedRevisionSequencer) expirePublicationLocked(t *fencedRevisionTerm, p *fencedRevisionPublication, now time.Time) {
	if s.term != t || t.publication != p || !p.active || !t.state.Ready || !t.state.Open || t.ctx.Err() != nil {
		return
	}
	logger.Warn("revision publication expired", "phase", "publication", "epoch", t.state.Token.Epoch, "target", p.target, "elapsed", now.Sub(p.started), "deadline", p.deadline)
	s.retireLocked(t, FencedRevisionUnknownOutcome)
}

// termContext combines request cancellation with replacement/retirement/Close.
func (s *FencedRevisionSequencer) termContext(ctx context.Context, t *fencedRevisionTerm) (context.Context, func()) {
	combined, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(t.ctx, cancel)
	return combined, func() { stop(); cancel() }
}

func (s *FencedRevisionSequencer) MarkReady(ctx context.Context, claim backend.RevisionClaim, token backend.RevisionToken) error {
	s.mu.Lock()
	t, err := s.currentLocked(token, false)
	if err == nil && t.state.Claim != claim {
		err = backend.ErrRevisionClaimLost
	}
	s.mu.Unlock()
	if err != nil {
		return err
	}
	dbCtx, cancel := s.termContext(ctx, t)
	defer cancel()
	if err := dbCtx.Err(); err != nil {
		return err
	}
	err = s.manager.PublishReady(dbCtx, claim, token)
	s.mu.Lock()
	defer s.mu.Unlock()
	if err == nil {
		err = dbCtx.Err()
	}
	if err != nil {
		s.retireLocked(t, revisionOperationFailureReason(err))
		return fmt.Errorf("publish revision readiness: %w", err)
	}
	if s.term != t || t.ctx.Err() != nil || s.ctx.Err() != nil {
		return backend.ErrRevisionAdmissionClosed
	}
	t.state.Ready = true
	return nil
}

// claimAnnouncement linearizes admission with every retirement/replacement
// path under mu. Cancellation after this claim can still precede delivery; the
// returned context never renews the term's authority. The installation request
// context is deliberately not the term lifetime context.
func (s *FencedRevisionSequencer) claimAnnouncement(ctx, parent, controller context.Context, claim backend.RevisionClaim, token backend.RevisionToken) (context.Context, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	t, err := s.currentLocked(token, true)
	if err != nil {
		return nil, err
	}
	if ctx.Err() != nil || parent == nil || parent.Err() != nil || controller.Err() != nil ||
		!t.state.Active || !t.state.Open || t.state.Claim != claim || t.announcementClaimed {
		return nil, backend.ErrRevisionAdmissionClosed
	}
	t.announcementClaimed = true
	return t.ctx, nil
}

func (s *FencedRevisionSequencer) Allocate(ctx context.Context, token backend.RevisionToken, count int64) (backend.RevisionReservation, error) {
	var result backend.RevisionReservation
	if count <= 0 {
		return result, backend.ErrRevisionLimit
	}
	s.mu.Lock()
	t, err := s.currentLocked(token, true)
	s.mu.Unlock()
	if err != nil {
		return result, err
	}
	dbCtx, cancel := s.termContext(ctx, t)
	defer cancel()
	select {
	case s.allocateGate <- struct{}{}:
		defer func() { <-s.allocateGate }()
	case <-dbCtx.Done():
		return result, dbCtx.Err()
	}
	for {
		s.mu.Lock()
		if s.term != t || t.ctx.Err() != nil || !t.state.Ready {
			s.mu.Unlock()
			return result, backend.ErrRevisionAdmissionClosed
		}
		if err := dbCtx.Err(); err != nil {
			s.mu.Unlock()
			return result, err
		}
		if count > math.MaxInt64-t.next {
			s.mu.Unlock()
			return result, backend.ErrRevisionOverflow
		}
		outstanding := t.next - 1 - t.state.VisibleRevision
		if len(t.pending) < FencedRevisionCompletionLimit && (outstanding == 0 || count <= fencedRevisionWindow-outstanding) {
			break // retain mu through the allocation snapshot
		}
		wake := t.wake
		s.mu.Unlock()
		select {
		case <-wake:
		case <-dbCtx.Done():
			return result, dbCtx.Err()
		}
	}
	start, end, reservedEnd := t.next, t.next+count, t.end
	newEnd := max(reservedEnd, end)
	if block := s.options.ReservationBlock; end > reservedEnd && block > end-reservedEnd && block <= math.MaxInt64-reservedEnd {
		newEnd = reservedEnd + block // extend a block at a time, never past MaxInt64
	}
	s.mu.Unlock()
	if end > reservedEnd {
		extension, reserveErr := s.manager.ReserveRevisions(dbCtx, token, newEnd-reservedEnd)
		err = reserveErr
		if err == nil && (extension.Token != token || extension.Start != reservedEnd || extension.EndExclusive != newEnd) {
			err = backend.ErrRevisionToken
		}
		s.mu.Lock()
		if err == nil {
			err = dbCtx.Err()
		}
		if err != nil {
			s.retireLocked(t, revisionOperationFailureReason(err))
			s.mu.Unlock()
			return result, fmt.Errorf("reserve revision extension: %w", err)
		}
	} else {
		s.mu.Lock()
	}
	defer s.mu.Unlock()
	if s.term != t || t.ctx.Err() != nil || !t.state.Ready {
		return result, backend.ErrRevisionAdmissionClosed
	}
	if err := dbCtx.Err(); err != nil {
		if end > reservedEnd {
			s.retireLocked(t, FencedRevisionUnknownOutcome)
		}
		return result, err
	}
	t.end = newEnd
	t.state.ReservedThrough = t.end - 1
	t.next = end
	t.pending = append(t.pending, fencedRevisionAllocation{fencedRevisionInterval{start, end}, time.Now()})
	return backend.RevisionReservation{Token: token, Start: start, EndExclusive: end}, nil
}

// MarkComplete atomically accepts a bounded batch. Out-of-order completion may
// return without publication. A contiguous advance waits for the durable ACK.
// Unknown publication outcomes retire the term, never expose the proposed upper.
func (s *FencedRevisionSequencer) MarkComplete(ctx context.Context, token backend.RevisionToken, revisions []int64) error {
	if len(revisions) > FencedRevisionCompletionLimit {
		return backend.ErrRevisionLimit
	}
	s.mu.Lock()
	t, err := s.currentLocked(token, true)
	s.mu.Unlock()
	if err != nil {
		return err
	}
	dbCtx, cancel := s.termContext(ctx, t)
	defer cancel()
	// Accept completions before queueing for publication, so one publish
	// covers every completion accepted while the previous one was in flight
	// (group commit).
	s.mu.Lock()
	target, err := s.acceptCompletionsLocked(t, dbCtx, revisions)
	s.mu.Unlock()
	if err != nil || target == 0 {
		return err
	}
	// While any waiter remains, accepted completions will be published; the
	// stuck check retires a term whose completions every waiter abandoned.
	s.mu.Lock()
	t.publishWaiters++
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		t.publishWaiters--
		s.mu.Unlock()
	}()
	select {
	case s.completeGate <- struct{}{}:
		defer func() { <-s.completeGate }()
	case <-dbCtx.Done():
		return dbCtx.Err()
	}
	s.mu.Lock()
	if s.term != t || t.ctx.Err() != nil || !t.state.Ready {
		s.mu.Unlock()
		return backend.ErrRevisionAdmissionClosed
	}
	if err := dbCtx.Err(); err != nil {
		s.mu.Unlock()
		return err
	}
	if t.state.VisibleRevision >= target {
		s.mu.Unlock()
		return nil // an earlier publish covered these completions durably
	}
	target = contiguousCompletionTarget(t.completed, t.state.VisibleRevision)
	t.publicationTarget, t.publicationBusy = target, true
	publicationCtx, publicationCancel := context.WithTimeout(dbCtx, backend.RevisionOperationTimeout)
	p := &fencedRevisionPublication{ctx: publicationCtx, cancel: publicationCancel, started: time.Now(), target: target, active: true}
	p.deadline, _ = publicationCtx.Deadline()
	t.publication = p
	// Add under the lifecycle lock before registering the callback. Close
	// cancels and invalidates under the same lock, then joins outside it.
	s.wg.Add(1)
	var releaseOnce sync.Once
	p.release = func() { releaseOnce.Do(s.wg.Done) }
	p.stop = context.AfterFunc(publicationCtx, func() {
		defer p.release()
		s.mu.Lock()
		defer s.mu.Unlock()
		s.expirePublicationLocked(t, p, time.Now())
	})
	s.mu.Unlock()
	err = s.manager.PublishRevisionWatermark(publicationCtx, token, target)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.term != t || t.publication != p || !p.active || t.ctx.Err() != nil || !t.state.Ready || !t.state.Open || s.ctx.Err() != nil {
		return errors.Join(backend.ErrRevisionAdmissionClosed, err, publicationCtx.Err())
	}
	if err != nil {
		s.retireLocked(t, revisionOperationFailureReason(err))
		return fmt.Errorf("publish revision watermark: %w", err)
	}
	if publicationCtx.Err() != nil || !time.Now().Before(p.deadline) {
		s.expirePublicationLocked(t, p, time.Now())
		return errors.Join(backend.ErrRevisionAdmissionClosed, publicationCtx.Err())
	}
	s.finishPublicationLocked(t)
	t.state.VisibleRevision = target
	t.completed = trimCompletedThrough(t.completed, target)
	n := 0
	for n < len(t.pending) && t.pending[n].end-1 <= target {
		n++
	}
	t.pending = t.pending[n:]
	close(t.wake)
	t.wake = make(chan struct{})
	return nil
}

// acceptCompletionsLocked merges revisions into the term's completed set and
// returns the contiguous target they require, or zero when no publication is
// needed (already visible, or not yet contiguous).
func (s *FencedRevisionSequencer) acceptCompletionsLocked(t *fencedRevisionTerm, dbCtx context.Context, revisions []int64) (int64, error) {
	if s.term != t || t.ctx.Err() != nil || !t.state.Ready {
		return 0, backend.ErrRevisionAdmissionClosed
	}
	if err := dbCtx.Err(); err != nil {
		return 0, err
	}
	for _, revision := range revisions {
		if revision <= t.state.Floor || revision >= t.next {
			return 0, backend.ErrRevisionLimit
		}
	}
	// Scratch is bounded at 8192 intervals and cannot mutate accepted state.
	scratch := make([]fencedRevisionInterval, 0, len(t.completed)+len(revisions))
	scratch = append(scratch, t.completed...)
	for _, revision := range revisions {
		if revision > t.state.VisibleRevision {
			scratch = append(scratch, fencedRevisionInterval{revision, revision + 1})
		}
	}
	sort.Slice(scratch, func(i, j int) bool { return scratch[i].start < scratch[j].start })
	merged := scratch[:0]
	for _, interval := range scratch {
		if len(merged) == 0 || interval.start > merged[len(merged)-1].end {
			merged = append(merged, interval)
		} else {
			merged[len(merged)-1].end = max(merged[len(merged)-1].end, interval.end)
		}
	}
	if len(merged) > FencedRevisionCompletionLimit {
		s.retireLocked(t, FencedRevisionCompletionBudget)
		return 0, backend.ErrRevisionLimit
	}
	t.completed = merged
	target := contiguousCompletionTarget(merged, t.state.VisibleRevision)
	if target == t.state.VisibleRevision {
		return 0, nil
	}
	return target, nil
}

// contiguousCompletionTarget returns the highest revision completed without
// a gap above visible.
func contiguousCompletionTarget(completed []fencedRevisionInterval, visible int64) int64 {
	if len(completed) > 0 && completed[0].start == visible+1 {
		return completed[0].end - 1
	}
	return visible
}

// trimCompletedThrough drops completed revisions at or below target, keeping
// any merged past it while the publication was in flight.
func trimCompletedThrough(completed []fencedRevisionInterval, target int64) []fencedRevisionInterval {
	n := 0
	for n < len(completed) && completed[n].end-1 <= target {
		n++
	}
	completed = completed[n:]
	if len(completed) > 0 && completed[0].start <= target {
		completed[0].start = target + 1
	}
	return completed
}

func revisionOperationFailureReason(err error) FencedRevisionRecoveryReason {
	if outcome, ok := errors.AsType[*backend.RevisionOutcomeError](err); ok && outcome.Outcome == backend.RevisionOutcomeAborted {
		return FencedRevisionOperationFailure
	}
	if errors.Is(err, backend.ErrRevisionAdmissionClosed) || errors.Is(err, backend.ErrRevisionClaimLost) || errors.Is(err, backend.ErrRevisionLimit) || errors.Is(err, backend.ErrRevisionOverflow) {
		return FencedRevisionOperationFailure
	}
	return FencedRevisionUnknownOutcome
}

func (s *FencedRevisionSequencer) State(ctx context.Context) (backend.RevisionState, error) {
	if err := ctx.Err(); err != nil {
		return backend.RevisionState{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ctx.Err() != nil || s.term == nil {
		return backend.RevisionState{}, backend.ErrRevisionAdmissionClosed
	}
	return s.term.state, nil
}

func (s *FencedRevisionSequencer) RequestRecovery(ctx context.Context, token backend.RevisionToken, reason FencedRevisionRecoveryReason) error {
	if reason < FencedRevisionUnknownOutcome || reason > FencedRevisionCompletionBudget {
		return backend.ErrRevisionLimit
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	t, err := s.currentLocked(token, false)
	if err != nil {
		return err
	}
	s.retireLocked(t, reason)
	return nil
}
