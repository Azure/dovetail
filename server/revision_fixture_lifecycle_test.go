// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"errors"
	"io"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"
)

type fixtureLifecycleClient struct {
	FencedRevisionClient
	token                                        backend.RevisionToken
	allocations, retirements, completions, waits int
	completeErr                                  error
	order                                        []string
	deadlines                                    []time.Time
	cleanupBudgets                               []time.Duration
	cleanupErrors                                []error
	completedRevisions                           []int64
}

func (c *fixtureLifecycleClient) Allocate(ctx context.Context, _ int64) (backend.RevisionReservation, error) {
	c.allocations++
	c.order = append(c.order, "allocate")
	deadline, _ := ctx.Deadline()
	c.deadlines = append(c.deadlines, deadline)
	return backend.RevisionReservation{Token: c.token, Start: int64(c.allocations), EndExclusive: int64(c.allocations + 1)}, nil
}
func (c *fixtureLifecycleClient) Complete(ctx context.Context, revisions []int64) error {
	c.completions++
	c.order = append(c.order, "complete")
	deadline, _ := ctx.Deadline()
	c.cleanupBudgets = append(c.cleanupBudgets, time.Until(deadline))
	c.cleanupErrors = append(c.cleanupErrors, ctx.Err())
	c.completedRevisions = append(c.completedRevisions, revisions...)
	return c.completeErr
}
func (c *fixtureLifecycleClient) Retire(context.Context) error {
	c.retirements++
	c.order = append(c.order, "retire")
	return nil
}
func (c *fixtureLifecycleClient) wait(context.Context, int64) error {
	c.waits++
	c.order = append(c.order, "visible")
	return nil
}

type fixtureLifecycleTxn struct {
	outcome backend.TransactionOutcome
	client  *fixtureLifecycleClient
	rolled  bool
}

func (t *fixtureLifecycleTxn) TransactionOutcome() backend.TransactionOutcome { return t.outcome }
func (t *fixtureLifecycleTxn) Rollback() error {
	if !t.rolled {
		t.client.order = append(t.client.order, "rollback")
		t.rolled = true
	}
	if t.outcome == backend.RevisionOutcomePending {
		t.outcome = backend.RevisionOutcomeAborted
	}
	return nil
}

func TestFixtureRevisionLifecycle(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name                          string
		first                         backend.TransactionOutcome
		cause                         error
		beginErr                      bool
		delayed                       bool
		completeErr                   error
		alloc, complete, retire, wait int
	}{
		{name: "success", first: backend.RevisionOutcomeCommitted, alloc: 1, complete: 1, wait: 1},
		{name: "aborted retry", first: backend.RevisionOutcomeAborted, cause: &backend.RevisionOutcomeError{Outcome: backend.RevisionOutcomeAborted, Err: &pgconn.PgError{Code: "40001"}}, alloc: 2, complete: 2, wait: 1},
		{name: "begin aborted retry", first: backend.RevisionOutcomeAborted, cause: &backend.RevisionOutcomeError{Outcome: backend.RevisionOutcomeAborted, Err: &pgconn.PgError{Code: "40001"}}, beginErr: true, alloc: 2, complete: 2, wait: 1},
		{name: "unknown nested40001", first: backend.RevisionOutcomeUnknown, cause: &backend.RevisionOutcomeError{Outcome: backend.RevisionOutcomeUnknown, Err: &pgconn.PgError{Code: "40001"}}, alloc: 1, retire: 1},
		{name: "begin unknown", cause: &backend.RevisionOutcomeError{Outcome: backend.RevisionOutcomeUnknown, Err: io.EOF}, beginErr: true, alloc: 1, retire: 1},
		{name: "unclassified begin", cause: io.EOF, beginErr: true, alloc: 1, retire: 1},
		{name: "begin nested unknown", cause: &backend.RevisionOutcomeError{Outcome: backend.RevisionOutcomeAborted, Err: &backend.RevisionOutcomeError{Outcome: backend.RevisionOutcomeUnknown, Err: &pgconn.PgError{Code: "40001"}}}, beginErr: true, alloc: 1, retire: 1},
		{name: "begin nonretryable abort", cause: &backend.RevisionOutcomeError{Outcome: backend.RevisionOutcomeAborted, Err: io.EOF}, beginErr: true, alloc: 1, complete: 1},
		{name: "nonretryable abort", first: backend.RevisionOutcomeAborted, cause: &backend.RevisionOutcomeError{Outcome: backend.RevisionOutcomeAborted, Err: io.EOF}, alloc: 1, complete: 1},
		{name: "deadlock abort", first: backend.RevisionOutcomeAborted, cause: &backend.RevisionOutcomeError{Outcome: backend.RevisionOutcomeAborted, Err: &pgconn.PgError{Code: "40P01"}}, alloc: 1, complete: 1},
		{name: "joined abort", first: backend.RevisionOutcomeAborted, cause: errors.Join(&backend.RevisionOutcomeError{Outcome: backend.RevisionOutcomeAborted, Err: &pgconn.PgError{Code: "40001"}}, io.EOF), alloc: 1, complete: 1},
		{name: "pending callback failure", first: backend.RevisionOutcomePending, cause: io.EOF, alloc: 1, complete: 1},
		{name: "completion failure", first: backend.RevisionOutcomeAborted, cause: &backend.RevisionOutcomeError{Outcome: backend.RevisionOutcomeAborted, Err: &pgconn.PgError{Code: "40001"}}, completeErr: io.EOF, alloc: 1, complete: 1, retire: 1},
		{name: "committed error", first: backend.RevisionOutcomeCommitted, cause: &pgconn.PgError{Code: "40001"}, alloc: 1, complete: 1},
		{name: "committed receipt error", first: backend.RevisionOutcomeCommitted, cause: &backend.RevisionOutcomeError{Outcome: backend.RevisionOutcomeCommitted, Err: io.EOF}, alloc: 1, complete: 1},
		{name: "delayed", first: backend.RevisionOutcomeCommitted, delayed: true, alloc: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			client := &fixtureLifecycleClient{token: backend.RevisionToken{Epoch: 7, Owner: "original"}, completeErr: tc.completeErr}
			h := RevisionRuntimeHandle{Token: client.token, Client: client, Context: t.Context()}
			begins := 0
			value, ownership, err := runFixtureRevision(t.Context(), h, tc.delayed, client.wait, func(context.Context) (fixtureRevisionTxn, error) {
				begins++
				client.order = append(client.order, "begin")
				if begins == 1 && tc.beginErr {
					return nil, tc.cause
				}
				return &fixtureLifecycleTxn{client: client}, nil
			}, func(_ context.Context, raw fixtureRevisionTxn, revision int64) (any, error) {
				tx := raw.(*fixtureLifecycleTxn)
				if begins == 1 {
					tx.outcome = tc.first
					return "discarded", tc.cause
				}
				tx.outcome = backend.RevisionOutcomeCommitted
				return "fresh", nil
			})
			require.Equal(t, tc.alloc, client.allocations)
			require.Equal(t, tc.complete, client.completions)
			require.Equal(t, tc.retire, client.retirements)
			require.Equal(t, tc.wait, client.waits)
			require.Equal(t, tc.alloc, begins)
			for i, revision := range client.completedRevisions {
				require.Equal(t, int64(i+1), revision)
				require.NoError(t, client.cleanupErrors[i])
				require.Positive(t, client.cleanupBudgets[i])
				require.LessOrEqual(t, client.cleanupBudgets[i], 5*time.Second)
			}
			for _, deadline := range client.deadlines {
				require.Equal(t, client.deadlines[0], deadline)
			}
			if tc.alloc == 2 {
				require.NoError(t, err)
				require.Equal(t, "fresh", value)
				require.Less(t, indexFixtureStep(client.order, "complete"), lastFixtureStep(client.order, "allocate"))
				if !tc.beginErr {
					require.Less(t, indexFixtureStep(client.order, "rollback"), indexFixtureStep(client.order, "complete"))
				}
			}
			if tc.wait > 0 {
				require.NoError(t, err)
				require.Less(t, indexFixtureStep(client.order, "complete"), indexFixtureStep(client.order, "visible"))
			}
			if tc.delayed {
				require.NoError(t, err)
				require.NotNil(t, ownership)
				ownership.retire()
				ownership.retire()
				require.Equal(t, 1, client.retirements)
				require.Zero(t, client.completions)
				require.Equal(t, h, ownership.handle)
				require.Error(t, ownership.complete(), "retirement cannot masquerade as a completion ACK")
			}
			if tc.cause != nil && tc.alloc == 1 {
				require.Error(t, err)
				require.Nil(t, value)
				require.Nil(t, ownership)
			}
		})
	}
}

func indexFixtureStep(order []string, step string) int {
	for i, v := range order {
		if v == step {
			return i
		}
	}
	return -1
}
func lastFixtureStep(order []string, step string) int {
	for i := len(order) - 1; i >= 0; i-- {
		if order[i] == step {
			return i
		}
	}
	return -1
}

func TestFixtureRevisionDeadlineAndTransferredCompletion(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		client := &fixtureLifecycleClient{token: backend.RevisionToken{Epoch: 1, Owner: "owner"}}
		h := RevisionRuntimeHandle{Token: client.token, Client: client, Context: t.Context()}
		abort := &backend.RevisionOutcomeError{Outcome: backend.RevisionOutcomeAborted, Err: &pgconn.PgError{Code: "40001"}}
		_, _, err := runFixtureRevision(t.Context(), h, false, client.wait, func(context.Context) (fixtureRevisionTxn, error) { return &fixtureLifecycleTxn{client: client}, nil }, func(ctx context.Context, raw fixtureRevisionTxn, _ int64) (any, error) {
			time.Sleep(5 * time.Second)
			raw.(*fixtureLifecycleTxn).outcome = backend.RevisionOutcomeAborted
			return nil, abort
		})
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Equal(t, 1, client.allocations)
		require.Equal(t, 1, client.completions)
		require.Equal(t, 5*time.Second, client.cleanupBudgets[0])
		require.NoError(t, client.cleanupErrors[0])
		client.allocations, client.completions = 0, 0
		_, owner, err := runFixtureRevision(t.Context(), h, true, nil, func(context.Context) (fixtureRevisionTxn, error) { return &fixtureLifecycleTxn{client: client}, nil }, func(_ context.Context, raw fixtureRevisionTxn, _ int64) (any, error) {
			raw.(*fixtureLifecycleTxn).outcome = backend.RevisionOutcomeCommitted
			return "value", nil
		})
		require.NoError(t, err)
		require.NoError(t, h.Context.Err(), "setup cancellation must not cancel the captured term")
		require.Zero(t, client.completions)
		require.NoError(t, owner.complete())
		require.NoError(t, owner.complete())
		owner.retire()
		require.Equal(t, 1, client.completions)
		require.Zero(t, client.retirements)
		client.allocations, client.completions = 0, 0
		_, _, err = runFixtureRevision(t.Context(), h, false, client.wait, func(context.Context) (fixtureRevisionTxn, error) { return nil, abort }, func(context.Context, fixtureRevisionTxn, int64) (any, error) {
			return nil, errors.New("must not execute")
		})
		require.Error(t, err)
		require.Equal(t, 10, client.allocations)
		require.Equal(t, 10, client.completions)
	})
}
