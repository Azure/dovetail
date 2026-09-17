// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/Azure/dovetail/backend"
)

type fixtureRevisionTxn interface {
	backend.RevisionOutcomeTxn
	Rollback() error
}

// Ownership is installed immediately after allocation. A transferred successful
// allocation must be completed explicitly or retired by the caller's defer.
type fixtureRevisionAllocation struct {
	handle      RevisionRuntimeHandle
	reservation backend.RevisionReservation
	once        sync.Once
	err         error
}

func (a *fixtureRevisionAllocation) retire() {
	a.once.Do(func() {
		a.err = errors.New("fixture allocation retired without completion")
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		a.err = errors.Join(a.err, a.handle.Client.Retire(ctx))
	})
}

func (a *fixtureRevisionAllocation) complete() error {
	a.once.Do(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		a.err = a.handle.Client.Complete(ctx, []int64{a.reservation.Start})
		if a.err != nil {
			recovery, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			a.err = errors.Join(a.err, a.handle.Client.Retire(recovery))
		}
	})
	return a.err
}

// Returns only the successful attempt's response. Unknown outcomes never invent
// completions; definitive aborts are finalized even when not eligible for retry.
func runFixtureRevision(ctx context.Context, h RevisionRuntimeHandle, delayed bool, wait func(context.Context, int64) error,
	begin func(context.Context) (fixtureRevisionTxn, error), execute func(context.Context, fixtureRevisionTxn, int64) (any, error)) (any, *fixtureRevisionAllocation, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	stop := context.AfterFunc(h.Context, cancel)
	defer stop()
	deadline, _ := ctx.Deadline()
	var lastErr error
	for attempt := 0; attempt < 10; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		if !time.Now().Before(deadline) {
			return nil, nil, context.DeadlineExceeded
		}
		if err := h.Context.Err(); err != nil {
			return nil, nil, err
		}
		r, err := h.Client.Allocate(ctx, 1)
		if err != nil {
			retireRevisionRuntime(h)
			return nil, nil, err
		}
		a := &fixtureRevisionAllocation{handle: h, reservation: r}
		response, transferred, retry, err := func() (response any, transferred, retry bool, resultErr error) {
			var tx fixtureRevisionTxn
			outcome := backend.RevisionOutcomePending
			beginCalled := false
			defer func() {
				if tx != nil {
					rollbackErr := tx.Rollback()
					outcome = tx.TransactionOutcome()
					if rollbackErr != nil {
						resultErr = errors.Join(resultErr, rollbackErr)
					}
				} else if !beginCalled {
					outcome = backend.RevisionOutcomeAborted
				}
				if fixtureUnknownReceipt(resultErr) {
					outcome = backend.RevisionOutcomeUnknown
				}
				if transferred && (resultErr != nil || outcome != backend.RevisionOutcomeCommitted) {
					transferred = false
					a.retire()
					resultErr = errors.Join(resultErr, a.err)
					return
				}
				if transferred {
					return
				}
				if outcome == backend.RevisionOutcomeAborted || outcome == backend.RevisionOutcomeCommitted {
					if completionErr := a.complete(); completionErr != nil {
						resultErr = errors.Join(resultErr, completionErr)
						retry = false
						return
					}
					if outcome == backend.RevisionOutcomeAborted {
						retry = runtimeDeleteSetupAbort(resultErr)
					}
				} else {
					a.retire()
					retry = false
					if resultErr == nil {
						resultErr = fmt.Errorf("fixture transaction outcome %d is not final", outcome)
					}
				}
			}()
			if r.Token != h.Token || r.EndExclusive != r.Start+1 || r.Start <= 0 {
				a.retire() // A malformed reservation is not safe completion evidence.
				return nil, false, false, backend.ErrRevisionToken
			}
			beginCalled = true
			tx, resultErr = begin(ctx)
			if resultErr != nil {
				outcome = fixtureBeginOutcome(resultErr)
				return nil, false, false, resultErr
			}
			if tx == nil {
				return nil, false, false, errors.New("fixture begin returned nil transaction")
			}
			response, resultErr = execute(ctx, tx, r.Start)
			outcome = tx.TransactionOutcome()
			if resultErr != nil {
				return nil, false, false, resultErr
			}
			if outcome != backend.RevisionOutcomeCommitted {
				return nil, false, false, fmt.Errorf("fixture expected committed outcome, got %d", outcome)
			}
			if delayed {
				return response, true, false, nil
			}
			if err := a.complete(); err != nil {
				return nil, false, false, err
			}
			if err := wait(ctx, r.Start); err != nil {
				return nil, false, false, err
			}
			return response, false, false, nil
		}()
		if transferred {
			return response, a, nil
		}
		if err == nil {
			return response, nil, nil
		}
		lastErr = err
		if !retry {
			return nil, nil, err
		}
	}
	return nil, nil, fmt.Errorf("fixture exhausted ten attempts: %w", lastErr)
}

func fixtureBeginOutcome(err error) backend.TransactionOutcome {
	outcome := backend.RevisionOutcomePending
	for err != nil {
		if receipt, ok := err.(*backend.RevisionOutcomeError); ok {
			if receipt == nil || (receipt.Outcome != backend.RevisionOutcomeAborted && receipt.Outcome != backend.RevisionOutcomeCommitted) {
				return backend.RevisionOutcomeUnknown
			}
			if outcome != backend.RevisionOutcomePending && outcome != receipt.Outcome {
				return backend.RevisionOutcomeUnknown
			}
			outcome = receipt.Outcome
			err = receipt.Err
			continue
		}
		if _, joined := err.(interface{ Unwrap() []error }); joined {
			return backend.RevisionOutcomeUnknown
		}
		wrapper, ok := err.(interface{ Unwrap() error })
		if !ok {
			break
		}
		err = wrapper.Unwrap()
	}
	if outcome != backend.RevisionOutcomePending {
		return outcome
	}
	return backend.RevisionOutcomeUnknown
}

func fixtureUnknownReceipt(err error) bool {
	if receipt, ok := err.(*backend.RevisionOutcomeError); ok &&
		(receipt == nil || receipt.Outcome == backend.RevisionOutcomeUnknown || receipt.Outcome == backend.RevisionOutcomePending) {
		return true
	}
	switch wrapper := err.(type) {
	case interface{ Unwrap() error }:
		return fixtureUnknownReceipt(wrapper.Unwrap())
	case interface{ Unwrap() []error }:
		for _, cause := range wrapper.Unwrap() {
			if fixtureUnknownReceipt(cause) {
				return true
			}
		}
	}
	return false
}

type fixtureFrontendTxn struct{ *Transaction }

func (t fixtureFrontendTxn) Rollback() error {
	err := t.Transaction.Rollback(context.Background())
	if t.prepared != nil {
		err = errors.Join(err, t.prepared.Rollback())
	}
	return err
}
