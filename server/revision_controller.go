// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/pkg/logger"
)

// RevisionRuntimeHandle never follows a replacement term. Context is canceled
// on retirement; Client.Close does not close the shared sequencer.
type RevisionRuntimeHandle struct {
	Token   backend.RevisionToken
	Client  FencedRevisionClient
	Context context.Context
}

type RevisionControllerOptions struct {
	// Owner must be a unique process incarnation, not a reusable instance name.
	Owner, Address                                           string
	LeaseTimeout, HeartbeatInterval, OperationTimeout        time.Duration
	ElectionInterval, ObservationInterval, RecoveryDetection time.Duration
	InitialReservation                                       int64
	// PrepareServing runs after installation and before durable readiness. The
	// fenced RPC listener and store facilities must be usable before it returns.
	PrepareServing func(context.Context, RevisionRuntimeHandle) error
	// Callbacks run under the announcement gate, never sequencer.mu or c.mu.
	// They must be short, context-aware and non-reentrant: no SQL, waits, or Close.
	// OnReady only starts term-scoped workers. An admitted callback may receive
	// an already-canceled handle after retirement; delivery never renews authority.
	OnReady   func(RevisionRuntimeHandle)
	OnRetired func(backend.RevisionToken)
	// OnHorizonStall is passed to the sequencer; see
	// FencedRevisionSequencerOptions.OnHorizonStall.
	OnHorizonStall func(need int64)
}

// RevisionController owns activation, recovery and heartbeat, but neither schema
// bootstrap nor pools/listeners. Register Sequencer with the fenced RPC service
// and prepare the store before Start. Followers use Observer for routing/reads;
// Capture deliberately returns no allocation client on a follower.
type RevisionController struct {
	manager          backend.RevisionManager
	options          RevisionControllerOptions
	sequencer        *FencedRevisionSequencer
	observer         *RevisionObserver
	ctx              context.Context
	cancel           context.CancelFunc
	wg               sync.WaitGroup
	mu               sync.Mutex
	claim            backend.RevisionClaim
	renew            bool
	healthGeneration uint64
	started, closed  bool
	relinquished     bool
	// relinquishedFlag mirrors relinquished for Capture, which runs on every
	// request and must not take mu.
	relinquishedFlag atomic.Bool
	reconcileGate    chan struct{}
	startCtx         context.Context // original Start context, protected by mu
	// Lock order: announceMu -> mu -> sequencer.mu. No callbacks hold mu or
	// sequencer.mu; no SQL or worker joins hold announceMu.
	announceMu     sync.Mutex
	stopping       bool
	announced      backend.RevisionToken
	announcedClaim backend.RevisionClaim
	recovery       chan FencedRevisionRecoveryRequest
	closeOnce      sync.Once
	closeErr       error
}

// defaultRevisionReservationBlock is the reservation block when
// RevisionControllerOptions.InitialReservation is 0.
const defaultRevisionReservationBlock = 1024

func NewRevisionController(manager backend.RevisionManager, options RevisionControllerOptions) (*RevisionController, error) {
	provider, ok := manager.(backend.RevisionDiscoveryProvider)
	if manager == nil || !ok || options.Owner == "" || options.Address == "" || options.InitialReservation < 0 ||
		options.LeaseTimeout < 0 || options.HeartbeatInterval < 0 || options.OperationTimeout < 0 ||
		options.ElectionInterval < 0 || options.ObservationInterval < 0 || options.RecoveryDetection < 0 {
		return nil, backend.ErrRevisionLimit
	}
	if options.LeaseTimeout == 0 {
		options.LeaseTimeout = 15 * time.Second
	}
	if options.HeartbeatInterval == 0 {
		options.HeartbeatInterval = 5 * time.Second
	}
	if options.OperationTimeout == 0 {
		options.OperationTimeout = 5 * time.Second
	}
	if options.ElectionInterval == 0 {
		options.ElectionInterval = 100 * time.Millisecond
	}
	if options.RecoveryDetection == 0 {
		options.RecoveryDetection = 5 * time.Second
	}
	if options.InitialReservation == 0 {
		options.InitialReservation = defaultRevisionReservationBlock
	}
	if options.LeaseTimeout < time.Millisecond || options.HeartbeatInterval >= options.LeaseTimeout ||
		options.OperationTimeout >= options.LeaseTimeout-options.HeartbeatInterval {
		return nil, backend.ErrRevisionLimit
	}
	ctx, cancel := context.WithCancel(context.Background())
	c := &RevisionController{manager: manager, options: options, ctx: ctx, cancel: cancel,
		recovery: make(chan FencedRevisionRecoveryRequest, 1), reconcileGate: make(chan struct{}, 1)}
	var err error
	c.observer, err = NewRevisionObserver(provider, RevisionObserverOptions{
		Interval: options.ObservationInterval, OperationTimeout: options.OperationTimeout,
		OnInvalid: func(error) { c.cancel() },
	})
	if err != nil {
		cancel()
		return nil, err
	}
	c.sequencer, err = NewFencedRevisionSequencer(manager, FencedRevisionSequencerOptions{
		StuckWatermarkTimeout: options.RecoveryDetection,
		ReservationBlock:      options.InitialReservation,
		OnHorizonStall:        options.OnHorizonStall,
		OnPublished:           c.observer.AdvanceVisible,
		OnRecoveryRequest: func(event FencedRevisionRecoveryRequest) {
			select {
			case c.recovery <- event:
			default:
			}
		},
	})
	if err != nil {
		cancel()
		_ = c.observer.Close()
		return nil, err
	}
	return c, nil
}

func (c *RevisionController) Sequencer() *FencedRevisionSequencer { return c.sequencer }
func (c *RevisionController) Observer() *RevisionObserver         { return c.observer }

func (c *RevisionController) Start(ctx context.Context) error {
	c.mu.Lock()
	if c.started || c.closed {
		c.mu.Unlock()
		return backend.ErrRevisionAdmissionClosed
	}
	c.started = true
	c.startCtx = ctx
	c.wg.Add(2)
	c.mu.Unlock()
	stop := context.AfterFunc(ctx, c.cancel)
	if err := c.observer.Start(c.ctx); err != nil {
		stop()
		c.wg.Done()
		c.wg.Done()
		_ = c.Close()
		return fmt.Errorf("start revision discovery: %w", err)
	}
	// Both workers exit on controller cancellation. Heartbeat never waits for
	// activation, sequencer allocation/publication, or user callbacks.
	go func() {
		defer c.wg.Done()
		defer stop()
		defer c.sequencer.Close()
		defer c.withdraw()
		ticker := time.NewTicker(c.options.ElectionInterval)
		defer ticker.Stop()
		for {
			if c.ctx.Err() != nil {
				return
			}
			if err := c.reconcile(); err != nil && c.ctx.Err() == nil && !errors.Is(err, backend.ErrRevisionClaimLost) {
				logger.WarnContext(c.ctx, "revision controller reconciliation failed", "error", err)
			}
			select {
			case <-c.ctx.Done():
				return
			case <-ticker.C:
			case event := <-c.recovery:
				logger.Info("revision controller recovery requested", "epoch", event.Token.Epoch, "claim", event.Claim.ID, "reason", event.Reason)
				// Notifications are hints; reconcile checks the current term, so
				// stale or coalesced events cannot retire a replacement claim.
			}
		}
	}()
	go func() {
		defer c.wg.Done()
		ticker := time.NewTicker(c.options.HeartbeatInterval)
		defer ticker.Stop()
		for {
			select {
			case <-c.ctx.Done():
				return
			case <-ticker.C:
				c.mu.Lock()
				claim := c.claim
				disabled := c.relinquished
				c.mu.Unlock()
				if claim.ID == 0 || disabled {
					continue
				}
				ctx, cancel := context.WithTimeout(c.ctx, c.options.OperationTimeout)
				err := c.manager.HeartbeatRevisionLeadership(ctx, claim)
				cancel()
				if err != nil {
					c.mu.Lock()
					if c.claim == claim {
						c.renew = true
						c.healthGeneration++
					}
					c.mu.Unlock()
					c.retireClaim(claim)
					if c.ctx.Err() == nil {
						logger.WarnContext(c.ctx, "revision heartbeat failed", "error", err)
					}
				}
			}
		}
	}()
	return nil
}

func (c *RevisionController) retireClaim(claim backend.RevisionClaim) {
	s, err := c.sequencer.State(context.Background())
	if err == nil && s.Claim == claim {
		_ = c.sequencer.RequestRecovery(context.Background(), s.Token, FencedRevisionUnknownOutcome)
	}
}

func (c *RevisionController) withdraw() {
	c.mu.Lock()
	claim := c.claim
	c.mu.Unlock()
	c.retireClaim(claim)
	c.announceMu.Lock()
	token, announcedClaim := c.announced, c.announcedClaim
	c.announceMu.Unlock()
	if announcedClaim == claim {
		c.unannounce(claim, token)
	}
}

func (c *RevisionController) unannounce(claim backend.RevisionClaim, token backend.RevisionToken) {
	c.announceMu.Lock()
	matched := c.announced == token && c.announcedClaim == claim && token.Valid()
	if matched {
		c.announced, c.announcedClaim = backend.RevisionToken{}, backend.RevisionClaim{}
		if c.options.OnRetired != nil {
			c.options.OnRetired(token)
		}
	}
	c.announceMu.Unlock()
	if matched {
		ctx, cancel := context.WithTimeout(context.Background(), c.options.OperationTimeout)
		err := c.manager.CloseRevisionAdmission(ctx, claim)
		cancel()
		if err != nil && !errors.Is(err, backend.ErrRevisionClaimLost) {
			logger.Warn("close revision admission failed", "error", err)
		}
	}
}

func (c *RevisionController) announce(ctx context.Context, claim backend.RevisionClaim, token backend.RevisionToken, health uint64) error {
	c.announceMu.Lock()
	defer c.announceMu.Unlock()
	if c.stopping {
		return backend.ErrRevisionAdmissionClosed
	}
	c.mu.Lock()
	if c.relinquished || c.healthGeneration != health || c.claim != claim {
		c.mu.Unlock()
		return backend.ErrRevisionClaimLost
	}
	termCtx, err := c.sequencer.claimAnnouncement(ctx, c.startCtx, c.ctx, claim, token)
	if err == nil {
		c.renew = false
	}
	c.mu.Unlock()
	if err != nil {
		return err
	}
	// Construct after releasing sequencer.mu; constructors may inspect state.
	client, err := NewLocalFencedRevisionClient(c.sequencer, token)
	if err != nil {
		return err
	}
	c.announced, c.announcedClaim = token, claim
	if c.options.OnReady != nil {
		c.options.OnReady(RevisionRuntimeHandle{Token: token, Client: client, Context: termCtx})
	}
	return nil
}

func (c *RevisionController) reconcile() error {
	select {
	case c.reconcileGate <- struct{}{}:
	case <-c.ctx.Done():
		return c.ctx.Err()
	}
	defer func() {
		c.mu.Lock()
		disabled, claim := c.relinquished, c.claim
		c.mu.Unlock()
		if disabled && claim.ID != 0 {
			c.withdraw()
			ctx, cancel := context.WithTimeout(context.Background(), c.options.OperationTimeout)
			err := c.manager.ReleaseRevisionLeadership(ctx, claim)
			if err == nil || errors.Is(err, backend.ErrRevisionClaimLost) {
				c.mu.Lock()
				if c.claim == claim {
					c.claim = backend.RevisionClaim{}
				}
				c.mu.Unlock()
			}
			cancel()
		}
		<-c.reconcileGate
	}()
	c.mu.Lock()
	disabled := c.relinquished
	c.mu.Unlock()
	if disabled {
		return nil
	}
	d, err := c.observer.Discovery(c.ctx)
	if err != nil {
		// A failed observation is not evidence that the durable claim was lost.
		// Routing remains unavailable until discovery recovers; heartbeat still
		// checks ownership and retires the term if the claim is no longer live.
		return err
	}
	c.mu.Lock()
	claim, renew := c.claim, c.renew
	c.mu.Unlock()
	s, stateErr := c.sequencer.State(c.ctx)
	if !renew && stateErr == nil && s.Ready && s.Open && d.State.Ready && d.State.Open &&
		s.Claim == claim && d.State.Claim == claim && s.Token == d.State.Token {
		return nil
	}
	c.withdraw()
	var ctx context.Context
	var cancel context.CancelFunc
	// A successful activation is used only in this call. Every subsequent
	// failure forces a fresh claim/epoch, including unknown COMMIT outcomes.
	if stateErr == nil && s.Claim == claim {
		renew = true
	}
	if claim != d.State.Claim {
		claim = backend.RevisionClaim{}
	}
	if claim.ID == 0 || renew {
		ctx, cancel = context.WithTimeout(c.ctx, c.options.OperationTimeout)
		claim, err = c.manager.ClaimRevisionLeadership(ctx, c.options.Owner, c.options.Address, c.options.LeaseTimeout)
		cancel()
		if err != nil {
			return err
		}
		c.mu.Lock()
		c.claim, c.renew = claim, false
		c.mu.Unlock()
	}
	c.mu.Lock()
	health := c.healthGeneration
	c.mu.Unlock()
	ctx, cancel = context.WithTimeout(c.ctx, c.options.OperationTimeout)
	r, err := c.manager.ActivateRevisionEpoch(ctx, claim, c.options.InitialReservation)
	cancel()
	if err != nil {
		if outcome, ok := errors.AsType[*backend.RevisionOutcomeError](err); ok && outcome.Outcome == backend.RevisionOutcomeUnknown {
			c.mu.Lock()
			c.renew = true
			c.mu.Unlock()
		}
		return fmt.Errorf("activate revision epoch: %w", err)
	}
	// Once activation is acknowledged, a failed later step must never retry
	// installation or readiness in the same term.
	c.mu.Lock()
	c.renew = true
	c.mu.Unlock()
	ctx, cancel = context.WithTimeout(c.ctx, c.options.OperationTimeout)
	defer cancel()
	installed := false
	activated := false
	defer func() {
		if activated {
			return
		}
		if installed {
			c.retireClaim(claim)
		}
		closeCtx, closeCancel := context.WithTimeout(context.Background(), c.options.OperationTimeout)
		defer closeCancel()
		if closeErr := c.manager.CloseRevisionAdmission(closeCtx, claim); closeErr != nil && !errors.Is(closeErr, backend.ErrRevisionClaimLost) {
			logger.Warn("close failed revision activation admission", "error", closeErr)
		}
	}()
	s, err = c.manager.LoadRevisionState(ctx)
	if err == nil && (s.Floor < 1 || s.VisibleRevision < 1) {
		return fmt.Errorf("%w: activated revision floor and visible prefix must be positive", backend.ErrSchemaIncomplete)
	}
	if err == nil {
		err = c.sequencer.InstallTerm(ctx, s, r)
	}
	if err != nil {
		return err
	}
	installed = true
	c.mu.Lock()
	unhealthy := health != c.healthGeneration
	c.mu.Unlock()
	if unhealthy {
		c.retireClaim(claim)
		return backend.ErrRevisionClaimLost
	}
	handle, err := c.capture(false)
	if err != nil {
		return err
	}
	if c.options.PrepareServing != nil {
		if err = c.options.PrepareServing(ctx, handle); err != nil {
			c.retireClaim(claim)
			return err
		}
	}
	if err = c.sequencer.MarkReady(ctx, claim, r.Token); err != nil {
		return err
	}
	// Verify durable ownership, then atomically claim local announcement against
	// retirement and cancellation. No SQL runs with a local lock held.
	if err = c.observer.Refresh(ctx); err != nil {
		c.retireClaim(claim)
		return err
	}
	d, err = c.observer.Discovery(ctx)
	if err != nil || d.State.Claim != claim || d.State.Token != r.Token || !d.State.Ready {
		c.retireClaim(claim)
		return backend.ErrRevisionClaimLost
	}
	if err = c.announce(ctx, claim, r.Token, health); err != nil {
		return err
	}
	activated = true
	return nil
}

// capture reads the sequencer's admission snapshot without taking its mutex:
// it runs for every request (IsLeader) and every write batch, and
// sequencer.mu also serializes allocation and completion. A snapshot can be
// stale by the time it is used, as the locked read could be once unlocked;
// Allocate and MarkComplete re-check the term under sequencer.mu, and the
// database fences every write by token.
func (c *RevisionController) capture(ready bool) (RevisionRuntimeHandle, error) {
	token, ctx, ok := c.admittedTerm(ready)
	if !ok {
		return RevisionRuntimeHandle{}, backend.ErrRevisionAdmissionClosed
	}
	return c.handle(token, ctx)
}

func (c *RevisionController) handle(token backend.RevisionToken, ctx context.Context) (RevisionRuntimeHandle, error) {
	client, err := NewLocalFencedRevisionClient(c.sequencer, token)
	if err != nil {
		return RevisionRuntimeHandle{}, err
	}
	return RevisionRuntimeHandle{Token: token, Client: client, Context: ctx}, nil
}

func (c *RevisionController) admittedTerm(ready bool) (backend.RevisionToken, context.Context, bool) {
	if c.ctx.Err() != nil {
		return backend.RevisionToken{}, nil, false
	}
	a, ok := c.sequencer.admitted(ready)
	if !ok {
		return backend.RevisionToken{}, nil, false
	}
	return a.token, a.ctx, true
}

// leaderTerm is the one leadership predicate of Capture and IsLeader: this
// controller has not relinquished, durable discovery shows a ready, open
// term owned by it, and the local ready term is that same term. A local
// term that discovery has superseded, even by a newer term of this owner,
// is not leader.
func (c *RevisionController) leaderTerm() (backend.RevisionToken, context.Context, bool) {
	if c.relinquishedFlag.Load() {
		return backend.RevisionToken{}, nil, false
	}
	d, err := c.observer.Discovery(c.ctx)
	if err != nil || !d.State.Ready || !d.State.Open || d.State.Token.Owner != c.options.Owner {
		return backend.RevisionToken{}, nil, false
	}
	token, ctx, ok := c.admittedTerm(true)
	if !ok || token != d.State.Token {
		return backend.RevisionToken{}, nil, false
	}
	return token, ctx, true
}

func (c *RevisionController) Capture() (RevisionRuntimeHandle, error) {
	token, ctx, ok := c.leaderTerm()
	if !ok {
		return RevisionRuntimeHandle{}, backend.ErrRevisionAdmissionClosed
	}
	return c.handle(token, ctx)
}

// Relinquish permanently disables candidacy but retains discovery for follower
// reads and forwarding. In-flight claim/activation acknowledgments are drained
// and released before returning; no SQL or joins hold the announcement gate.
func (c *RevisionController) Relinquish(ctx context.Context) error {
	c.announceMu.Lock()
	c.mu.Lock()
	c.relinquished = true
	c.relinquishedFlag.Store(true)
	c.healthGeneration++
	c.mu.Unlock()
	c.announceMu.Unlock()
	_ = c.sequencer.Close()
	c.withdraw()
	ctx, cancel := context.WithTimeout(ctx, c.options.OperationTimeout)
	defer cancel()
	select {
	case c.reconcileGate <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { <-c.reconcileGate }()
	c.mu.Lock()
	claim := c.claim
	c.mu.Unlock()
	if claim.ID == 0 {
		return nil
	}
	if err := c.manager.ReleaseRevisionLeadership(ctx, claim); err != nil && !errors.Is(err, backend.ErrRevisionClaimLost) {
		return err
	}
	c.mu.Lock()
	if c.claim == claim {
		c.claim = backend.RevisionClaim{}
	}
	c.mu.Unlock()
	return nil
}

// IsLeader is Capture without building a client; it runs for every request.
func (c *RevisionController) IsLeader() bool {
	_, _, ok := c.leaderTerm()
	return ok
}

// RoutingInfo suppresses stale local readiness immediately on retirement, even
// before the observer sees durable closure. Followers retain the discovered
// leader address but must check both the returned error and State.Ready.
func (c *RevisionController) RoutingInfo(ctx context.Context) (backend.RevisionDiscovery, error) {
	d, err := c.observer.Discovery(ctx)
	if c.ctx.Err() != nil || (d.State.Token.Owner == c.options.Owner && !c.IsLeader()) {
		d.State.Ready = false
	}
	return d, err
}

// Close first cancels workers/term operations, then releases only the captured
// claim using a fresh bounded context. The caller retains ownership of all pools.
func (c *RevisionController) Close() error {
	c.closeOnce.Do(func() {
		c.announceMu.Lock()
		c.stopping = true
		c.mu.Lock()
		c.closed = true
		c.cancel()
		c.mu.Unlock()
		c.announceMu.Unlock()
		_ = c.sequencer.Close()
		_ = c.observer.Close()
		c.wg.Wait()
		c.mu.Lock()
		claim := c.claim
		c.mu.Unlock()
		if claim.ID != 0 {
			ctx, cancel := context.WithTimeout(context.Background(), c.options.OperationTimeout)
			defer cancel()
			if err := c.manager.ReleaseRevisionLeadership(ctx, claim); err != nil && !errors.Is(err, backend.ErrRevisionClaimLost) {
				c.closeErr = fmt.Errorf("release revision leadership: %w", err)
			}
		}
	})
	return c.closeErr
}
