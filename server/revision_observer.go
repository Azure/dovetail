// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/pkg/logger"
)

var ErrRevisionObserverClosed = errors.New("revision observer closed")

const DefaultRevisionObservationInterval = 20 * time.Millisecond

type RevisionObserverOptions struct {
	Interval         time.Duration
	OperationTimeout time.Duration
	// OnInvalid reports a latched metadata regression. It runs outside locks and
	// must not block or call Close. A new observer requires operator intervention.
	OnInvalid func(error)
}

type revisionObservation struct {
	discovery backend.RevisionDiscovery
	err       error
	fatal     bool
}

// RevisionObserver exposes only the durable contiguous prefix, never MAX(events).
// One process-wide poller serves all subscribers, including followers. Snapshot
// values contain only scalars; callers cannot mutate retained state.
type RevisionObserver struct {
	provider        backend.RevisionDiscoveryProvider
	options         RevisionObserverOptions
	snapshot        atomic.Pointer[revisionObservation]
	refreshGate     chan struct{}
	refreshNotify   chan struct{}
	// loadedVisible is the visible revision of the last accepted load,
	// before any AdvanceVisible. Loads are validated against it, since an
	// advance may run ahead of what the database showed. Guarded by
	// refreshGate.
	loadedVisible int64
	mu              sync.Mutex
	generation      chan struct{}
	subscribers     map[<-chan struct{}]chan struct{}
	ctx             context.Context
	cancel          context.CancelFunc
	started, closed bool
	wg              sync.WaitGroup

	// Barrier rounds: barrierNext collects readers until a round starts, so
	// every round begins after all of its readers arrived.
	barrierMu      sync.Mutex
	barrierRunning bool
	barrierNext    *barrierRound
}

type barrierRound struct {
	done chan struct{}
	err  error
}

func NewRevisionObserver(provider backend.RevisionDiscoveryProvider, options RevisionObserverOptions) (*RevisionObserver, error) {
	if provider == nil || options.Interval < 0 || options.OperationTimeout < 0 {
		return nil, backend.ErrRevisionLimit
	}
	if options.Interval == 0 {
		options.Interval = DefaultRevisionObservationInterval
	}
	if options.OperationTimeout == 0 {
		options.OperationTimeout = 5 * time.Second
	}
	ctx, cancel := context.WithCancel(context.Background())
	o := &RevisionObserver{provider: provider, options: options, refreshGate: make(chan struct{}, 1),
		generation: make(chan struct{}), refreshNotify: make(chan struct{}, 1), subscribers: make(map[<-chan struct{}]chan struct{}), ctx: ctx, cancel: cancel}
	o.snapshot.Store(&revisionObservation{err: backend.ErrRevisionFencingInactive})
	return o, nil
}

func validateRevisionDiscovery(d backend.RevisionDiscovery, previous backend.RevisionDiscovery) error {
	s, p := d.State, previous.State
	if !s.Active {
		return backend.ErrRevisionFencingInactive
	}
	if d.CompactedRevision < 0 || d.CompactedRevision > s.VisibleRevision || (p.Active && d.CompactedRevision < previous.CompactedRevision) {
		return fmt.Errorf("%w: invalid or regressed compaction marker", backend.ErrSchemaIncomplete)
	}
	if s.Token.Epoch < 0 || (s.Token.Epoch == 0 && s.Token.Owner != "") || (s.Token.Epoch > 0 && !s.Token.Valid()) ||
		s.Claim.ID < 0 || (s.Claim.ID == 0 && s.Claim.Owner != "") || s.Floor < 0 ||
		s.VisibleRevision < s.Floor || s.ReservedThrough < s.VisibleRevision || s.ReservedThrough == math.MaxInt64 ||
		(s.Ready && (!s.Open || !s.Token.Valid() || s.Claim.ID == 0 || s.Claim.Owner != s.Token.Owner || d.Address == "")) {
		return backend.ErrSchemaIncomplete
	}
	if p.Active && (s.Token.Epoch < p.Token.Epoch || s.VisibleRevision < p.VisibleRevision || s.Claim.ID < p.Claim.ID ||
		(s.Token.Epoch == p.Token.Epoch && (s.Token != p.Token || s.Floor != p.Floor || s.ReservedThrough < p.ReservedThrough)) ||
		(s.Token.Epoch > p.Token.Epoch && s.Floor < p.ReservedThrough) ||
		(s.Claim.ID == p.Claim.ID && s.Claim.Owner != p.Claim.Owner && s.Claim.Owner != "")) {
		return fmt.Errorf("%w: revision metadata moved backwards or changed identity", backend.ErrSchemaIncomplete)
	}
	return nil
}

// Refresh serializes loads so a delayed earlier query cannot replace a newer
// observation. Invalid metadata latches read-only until this observer is closed.
func (o *RevisionObserver) Refresh(ctx context.Context) error {
	if o.ctx.Err() != nil {
		return ErrRevisionObserverClosed
	}
	loadCtx, cancel := context.WithTimeout(ctx, o.options.OperationTimeout)
	stop := context.AfterFunc(o.ctx, cancel)
	defer stop()
	defer cancel()
	select {
	case o.refreshGate <- struct{}{}:
		defer func() { <-o.refreshGate }()
	case <-loadCtx.Done():
		return loadCtx.Err()
	}
	old := o.snapshot.Load()
	if old.fatal {
		return old.err
	}
	if err := loadCtx.Err(); err != nil {
		return err
	}
	d, err := o.provider.LoadRevisionDiscovery(loadCtx)
	if err == nil {
		err = loadCtx.Err()
	}
	fatal := false
	if err == nil {
		base := old.discovery
		base.State.VisibleRevision = min(base.State.VisibleRevision, o.loadedVisible)
		err = validateRevisionDiscovery(d, base)
		fatal = err != nil
		if err == nil {
			o.loadedVisible = d.State.VisibleRevision
		}
	} else if errors.Is(err, backend.ErrSchemaIncomplete) {
		fatal = true
	}
	if err != nil {
		d = old.discovery
		d.State.Ready = false
	}
	o.mu.Lock()
	if o.closed {
		o.mu.Unlock()
		return ErrRevisionObserverClosed
	}
	// AdvanceVisible may have moved past what this load read while it ran:
	// keep the higher revision within the same term, so it never regresses.
	if cur := o.snapshot.Load(); err == nil && cur.err == nil && cur.discovery.State.Token == d.State.Token &&
		cur.discovery.State.VisibleRevision > d.State.VisibleRevision && cur.discovery.State.VisibleRevision <= d.State.ReservedThrough {
		d.State.VisibleRevision = cur.discovery.State.VisibleRevision
	}
	o.snapshot.Store(&revisionObservation{discovery: d, err: err, fatal: fatal})
	if d != old.discovery || err != nil || old.err != nil {
		o.notifyLocked()
	}
	o.mu.Unlock()
	classification := func(err error) string {
		if err == nil {
			return ""
		}
		if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok {
			return "sqlstate:" + pgErr.Code
		}
		if errors.Is(err, context.Canceled) {
			return "canceled"
		}
		if errors.Is(err, context.DeadlineExceeded) {
			return "deadline"
		}
		if errors.Is(err, backend.ErrSchemaIncomplete) {
			return "schema_invalid"
		}
		if errors.Is(err, backend.ErrRevisionFencingInactive) {
			return "inactive"
		}
		return fmt.Sprintf("%T", err)
	}
	if err != nil && (classification(err) != classification(old.err) || d.State.Token.Epoch != old.discovery.State.Token.Epoch) {
		logger.Warn("revision observer unavailable", "origin", "observer_error", "classification", classification(err), "epoch", d.State.Token.Epoch, "claim", d.State.Claim.ID)
	}
	if err == nil && old.err != nil {
		logger.Info("revision observer recovered", "origin", "observer_recovery", "previous_classification", classification(old.err), "epoch", d.State.Token.Epoch)
	}
	if fatal && o.options.OnInvalid != nil {
		o.options.OnInvalid(err)
	}
	return err
}

// Barrier returns after a load that began after the call, which is what a
// linearizable read needs. Concurrent callers share loads: callers arriving
// while a load runs join the next round, which starts when that load ends,
// so at most one round is in flight and one is gathering. A caller's context
// bounds only its wait; the round's load is bounded by the observer.
func (o *RevisionObserver) Barrier(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	o.barrierMu.Lock()
	round := o.barrierNext
	if round == nil {
		round = &barrierRound{done: make(chan struct{})}
		o.barrierNext = round
	}
	if !o.barrierRunning {
		// Add under the lifecycle lock so Close cannot finish before the runner.
		o.mu.Lock()
		if o.closed {
			o.mu.Unlock()
			o.barrierNext = nil
			o.barrierMu.Unlock()
			return ErrRevisionObserverClosed
		}
		o.wg.Add(1)
		o.mu.Unlock()
		o.barrierRunning = true
		go o.runBarrierRounds()
	}
	o.barrierMu.Unlock()
	select {
	case <-round.done:
		return round.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// runBarrierRounds runs gathered rounds back to back and exits when none is
// waiting. Close cancels o.ctx, which fails any remaining round promptly.
func (o *RevisionObserver) runBarrierRounds() {
	defer o.wg.Done()
	for {
		o.barrierMu.Lock()
		round := o.barrierNext
		if round == nil {
			o.barrierRunning = false
			o.barrierMu.Unlock()
			return
		}
		o.barrierNext = nil
		o.barrierMu.Unlock()
		round.err = o.Refresh(o.ctx)
		close(round.done)
	}
}

func (o *RevisionObserver) notifyLocked() {
	close(o.generation)
	o.generation = make(chan struct{})
	for _, ch := range o.subscribers {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

// AdvanceVisible accepts a watermark this process's sequencer has just
// published durably for token: it raises the visible revision without a
// load, so the leader's writers need not wait for the next one. It changes
// nothing else and only acts within the current, healthy observation of the
// same term, never past its reservation; a new term, a claim or readiness
// change, and every other field still come only from Refresh.
func (o *RevisionObserver) AdvanceVisible(token backend.RevisionToken, revision int64) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.closed {
		return
	}
	cur := o.snapshot.Load()
	s := cur.discovery.State
	if cur.err != nil || cur.fatal || !s.Active || !s.Ready || s.Token != token ||
		revision <= s.VisibleRevision || revision > s.ReservedThrough {
		return
	}
	d := cur.discovery
	d.State.VisibleRevision = revision
	o.snapshot.Store(&revisionObservation{discovery: d})
	o.notifyLocked()
}

// RequestRefresh coalesces notification hints; Refresh accepts all metadata
// other than the leader's own publications (AdvanceVisible).
func (o *RevisionObserver) RequestRefresh() {
	select {
	case <-o.ctx.Done():
	case o.refreshNotify <- struct{}{}:
	default:
	}
}

func (o *RevisionObserver) Start(ctx context.Context) error {
	o.mu.Lock()
	if o.started || o.closed {
		o.mu.Unlock()
		return ErrRevisionObserverClosed
	}
	o.started = true
	// Add under the lifecycle lock so Close cannot finish before this worker.
	o.wg.Add(1)
	o.mu.Unlock()
	stop := context.AfterFunc(ctx, o.cancel)
	if err := o.Refresh(ctx); err != nil {
		stop()
		o.wg.Done()
		_ = o.Close()
		return err
	}
	// Cancellation from either the caller or Close is the worker's shutdown path.
	go func() {
		defer o.wg.Done()
		defer stop()
		defer o.shutdown()
		ticker := time.NewTicker(o.options.Interval)
		defer ticker.Stop()
		for {
			select {
			case <-o.ctx.Done():
				return
			case <-ticker.C:
				_ = o.Refresh(o.ctx)
			case <-o.refreshNotify:
				_ = o.Refresh(o.ctx)
			}
		}
	}()
	return nil
}

func (o *RevisionObserver) shutdown() {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.closed {
		return
	}
	o.closed = true
	o.cancel()
	old := o.snapshot.Load()
	d := old.discovery
	d.State.Ready = false
	err := error(ErrRevisionObserverClosed)
	if old.fatal {
		err = old.err
	}
	o.snapshot.Store(&revisionObservation{discovery: d, err: err, fatal: old.fatal})
	close(o.generation)
	for key, ch := range o.subscribers {
		close(ch)
		delete(o.subscribers, key)
	}
}

func (o *RevisionObserver) Close() error {
	o.shutdown()
	o.wg.Wait()
	return nil
}

func (o *RevisionObserver) Discovery(ctx context.Context) (backend.RevisionDiscovery, error) {
	if err := ctx.Err(); err != nil {
		return backend.RevisionDiscovery{}, err
	}
	s := o.snapshot.Load()
	return s.discovery, s.err
}

func (o *RevisionObserver) State(ctx context.Context) (backend.RevisionState, error) {
	d, err := o.Discovery(ctx)
	return d.State, err
}

// VisibleRevision remains the last safe prefix even after a hard error. Routing
// and admission callers must instead check Discovery's error and Ready flag.
func (o *RevisionObserver) VisibleRevision() int64 {
	return o.snapshot.Load().discovery.State.VisibleRevision
}

func (o *RevisionObserver) Subscribe() <-chan struct{} {
	o.mu.Lock()
	defer o.mu.Unlock()
	ch := make(chan struct{}, 1)
	if o.closed {
		close(ch)
	} else {
		o.subscribers[ch] = ch
	}
	return ch
}

func (o *RevisionObserver) Unsubscribe(ch <-chan struct{}) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if owned, ok := o.subscribers[ch]; ok {
		delete(o.subscribers, ch)
		close(owned)
	}
}

func (o *RevisionObserver) WaitForRevision(ctx context.Context, revision int64) error {
	if revision < 0 {
		return backend.ErrRevisionLimit
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		o.mu.Lock()
		s, wake := o.snapshot.Load(), o.generation
		o.mu.Unlock()
		if s.err != nil {
			return s.err
		}
		if s.discovery.State.VisibleRevision >= revision {
			return nil
		}
		// A waiter's revision is typically already published (writers wait
		// after MarkComplete). Ask the poller for an early load instead of
		// sleeping until the next tick. Requests coalesce into at most one
		// pending load, and only Refresh accepts metadata, so this changes
		// observation latency, not what is accepted.
		o.RequestRefresh()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-o.ctx.Done():
			return ErrRevisionObserverClosed
		case <-wake:
		}
	}
}
