// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"container/list"
	"context"
	"sync"
)

// replayAdmission bounds page memory as well as database work. A dispatched
// waiter owns a reserved slot before it runs, so a new arrival cannot barge.
type replayAdmission struct {
	mu       sync.Mutex
	limit    int
	occupied int
	waiters  list.List
}

type replayAdmissionState uint8

const (
	replayQueued replayAdmissionState = iota
	replayReserved
	replayGranted
	replayCanceled
)

type replayWaiter struct {
	grant chan struct{}
	entry *list.Element
	state replayAdmissionState
}

type replayLease struct {
	admission *replayAdmission
	released  bool // Protected by admission.mu.
}

func newReplayAdmission(limit int) *replayAdmission {
	if limit <= 0 {
		panic("replay admission requires a positive limit")
	}
	return &replayAdmission{limit: limit}
}

func replayContextError(ctx, wctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return wctx.Err()
}

func (a *replayAdmission) acquire(ctx, wctx context.Context) (*replayLease, error) {
	a.mu.Lock()
	if err := replayContextError(ctx, wctx); err != nil {
		a.mu.Unlock()
		return nil, err
	}
	if a.occupied < a.limit && a.waiters.Len() == 0 {
		a.occupied++
		a.mu.Unlock()
		return &replayLease{admission: a}, nil
	}
	w := &replayWaiter{grant: make(chan struct{})}
	w.entry = a.waiters.PushBack(w)
	a.mu.Unlock()

	select {
	case <-w.grant:
	case <-ctx.Done():
	case <-wctx.Done():
	}

	a.mu.Lock()
	defer a.mu.Unlock()
	// Cancellation wins even when the reserved grant and cancellation were
	// both ready. Only reserved (not merely queued) cancellation frees a slot.
	if err := replayContextError(ctx, wctx); err != nil {
		if w.state == replayReserved {
			a.occupied--
		} else {
			a.waiters.Remove(w.entry)
			w.entry = nil
		}
		w.state = replayCanceled
		a.dispatchLocked()
		return nil, err
	}
	w.state = replayGranted
	return &replayLease{admission: a}, nil
}

func (a *replayAdmission) dispatchLocked() {
	for a.occupied < a.limit && a.waiters.Len() > 0 {
		entry := a.waiters.Front()
		w := entry.Value.(*replayWaiter)
		a.waiters.Remove(entry)
		w.entry = nil
		w.state = replayReserved
		a.occupied++
		close(w.grant)
	}
}

func (l *replayLease) release() {
	a := l.admission
	a.mu.Lock()
	defer a.mu.Unlock()
	if l.released {
		return
	}
	l.released = true
	a.occupied--
	a.dispatchLocked()
}
