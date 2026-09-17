// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"
)

type revisionOrderAttempt struct {
	index                       int
	commitCalls                 int
	prepareToken, requestToken  backend.RevisionToken
	visibleBefore, lastRevision int64
	keys                        []string
	commitEntered, returned     bool
	result                      *backend.CommitBatchResult
	err                         error
	outcome                     backend.TransactionOutcome
}

func revisionOrderSQLState(err error) string {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr != nil {
		return pgErr.Code
	}
	return ""
}

func validateRevisionOrder(attempts []*revisionOrderAttempt, original backend.RevisionToken) error {
	committed := 0
	var firstSegmentRevision, priorVisible int64
	for i, attempt := range attempts {
		fail := func(reason string) error { return fmt.Errorf("order attempt %d: %s", i, reason) }
		if attempt == nil || attempt.index != i || !attempt.returned {
			return fail("missing, duplicate, or unreturned attempt")
		}
		if attempt.prepareToken != original || (attempt.commitEntered && attempt.requestToken != original) {
			return fail("token drift from captured term")
		}
		if (attempt.commitEntered && attempt.commitCalls != 1) || (!attempt.commitEntered && attempt.commitCalls != 0) {
			return fail("preparation reused for multiple commit calls")
		}
		if attempt.visibleBefore < priorVisible || attempt.visibleBefore < firstSegmentRevision {
			return fail("preparation precedes committed segment visibility")
		}
		priorVisible = attempt.visibleBefore
		if len(attempt.keys) > 0 && !slices.Equal(attempt.keys, []string{"order/z", "order/a"}) {
			return fail("nonempty attempt reordered or changed keys")
		}
		switch attempt.outcome {
		case backend.RevisionOutcomeAborted:
			if attempt.result != nil || !runtimeDeleteSetupAbort(attempt.err) {
				return fail("extra attempt lacks definitive retryable abort evidence")
			}
		case backend.RevisionOutcomeCommitted:
			if !attempt.commitEntered || attempt.err != nil || attempt.result == nil {
				return fail("inconsistent committed receipt")
			}
			if committed == 0 {
				if len(attempt.keys) != 2 || attempt.lastRevision <= 0 || attempt.result.MaxRevision != attempt.lastRevision {
					return fail("first committed segment is not the ordered point batch")
				}
				firstSegmentRevision = attempt.lastRevision
			} else if committed == 1 {
				if len(attempt.keys) != 0 || attempt.lastRevision != 0 || attempt.result.MaxRevision != 0 {
					return fail("second committed segment is not the empty read transaction")
				}
			} else {
				return fail("duplicate committed segment")
			}
			committed++
		default:
			return fail("pending or unknown outcome")
		}
	}
	if committed != 2 {
		return fmt.Errorf("expected exactly two committed segments, got %d", committed)
	}
	return nil
}

func TestRevisionOrderRecorderEvidence(t *testing.T) {
	t.Parallel()
	token := backend.RevisionToken{Epoch: 7, Owner: "original"}
	for _, tc := range []struct {
		name   string
		change func([]*revisionOrderAttempt) []*revisionOrderAttempt
		valid  bool
	}{
		{"success", func(a []*revisionOrderAttempt) []*revisionOrderAttempt { return a }, true},
		{"extra aborted empty", func(a []*revisionOrderAttempt) []*revisionOrderAttempt {
			abort := *a[1]
			abort.outcome = backend.RevisionOutcomeAborted
			abort.result = nil
			abort.err = &backend.RevisionOutcomeError{Outcome: backend.RevisionOutcomeAborted, Err: &pgconn.PgError{Code: "40001"}}
			a[1].visibleBefore = 13
			return []*revisionOrderAttempt{a[0], &abort, a[1]}
		}, true},
		{"aborted ordered nonempty", func(a []*revisionOrderAttempt) []*revisionOrderAttempt {
			abort := *a[0]
			abort.outcome, abort.result = backend.RevisionOutcomeAborted, nil
			abort.err = &backend.RevisionOutcomeError{Outcome: backend.RevisionOutcomeAborted, Err: backend.ErrRevisionPreparationChanged}
			return append([]*revisionOrderAttempt{&abort}, a...)
		}, true},
		{"aborted result", func(a []*revisionOrderAttempt) []*revisionOrderAttempt {
			a[1].outcome = backend.RevisionOutcomeAborted
			a[1].err = &backend.RevisionOutcomeError{Outcome: backend.RevisionOutcomeAborted, Err: &pgconn.PgError{Code: "40001"}}
			return a
		}, false},
		{"aborted nil error", func(a []*revisionOrderAttempt) []*revisionOrderAttempt {
			a[1].outcome, a[1].result = backend.RevisionOutcomeAborted, nil
			return a
		}, false},
		{"reused preparation", func(a []*revisionOrderAttempt) []*revisionOrderAttempt {
			a[1].commitCalls = 2
			return a
		}, false},
		{"aborted reordered nonempty", func(a []*revisionOrderAttempt) []*revisionOrderAttempt {
			abort := *a[0]
			abort.keys = []string{"order/a", "order/z"}
			abort.outcome = backend.RevisionOutcomeAborted
			abort.result = nil
			abort.err = &backend.RevisionOutcomeError{Outcome: backend.RevisionOutcomeAborted, Err: &pgconn.PgError{Code: "40001"}}
			return append([]*revisionOrderAttempt{&abort}, a...)
		}, false},
		{"duplicate empty commit", func(a []*revisionOrderAttempt) []*revisionOrderAttempt {
			duplicate := *a[1]
			return append(a, &duplicate)
		}, false},
		{"duplicate nonempty commit", func(a []*revisionOrderAttempt) []*revisionOrderAttempt {
			duplicate := *a[0]
			duplicate.visibleBefore = 12
			return []*revisionOrderAttempt{a[0], &duplicate, a[1]}
		}, false},
		{"prepare drift", func(a []*revisionOrderAttempt) []*revisionOrderAttempt { a[0].prepareToken.Epoch++; return a }, false},
		{"request drift", func(a []*revisionOrderAttempt) []*revisionOrderAttempt {
			a[1].requestToken.Owner = "replacement"
			return a
		}, false},
		{"committed error", func(a []*revisionOrderAttempt) []*revisionOrderAttempt {
			a[1].err = errors.New("commit error")
			return a
		}, false},
		{"committed nil result", func(a []*revisionOrderAttempt) []*revisionOrderAttempt { a[1].result = nil; return a }, false},
		{"pending", func(a []*revisionOrderAttempt) []*revisionOrderAttempt {
			a[1].outcome = backend.RevisionOutcomePending
			return a
		}, false},
		{"unknown40001", func(a []*revisionOrderAttempt) []*revisionOrderAttempt {
			a[1].outcome = backend.RevisionOutcomeUnknown
			a[1].err = &backend.RevisionOutcomeError{Outcome: backend.RevisionOutcomeUnknown, Err: &pgconn.PgError{Code: "40001"}}
			return a
		}, false},
		{"unreturned", func(a []*revisionOrderAttempt) []*revisionOrderAttempt { a[1].returned = false; return a }, false},
		{"not visible", func(a []*revisionOrderAttempt) []*revisionOrderAttempt { a[1].visibleBefore = 11; return a }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			attempts := tc.change([]*revisionOrderAttempt{
				{prepareToken: token, requestToken: token, keys: []string{"order/z", "order/a"}, lastRevision: 12, commitCalls: 1, commitEntered: true, returned: true, result: &backend.CommitBatchResult{MaxRevision: 12}, outcome: backend.RevisionOutcomeCommitted},
				{prepareToken: token, requestToken: token, visibleBefore: 12, commitCalls: 1, commitEntered: true, returned: true, result: &backend.CommitBatchResult{}, outcome: backend.RevisionOutcomeCommitted},
			})
			for i, attempt := range attempts {
				attempt.index = i
			}
			err := validateRevisionOrder(attempts, token)
			if tc.valid {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
		})
	}
}
