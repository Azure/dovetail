// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"io"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
)

type runtimeCleanupClient struct {
	FencedRevisionClient
	completions, retirements int
}

func (c *runtimeCleanupClient) Complete(context.Context, []int64) error { c.completions++; return nil }
func (c *runtimeCleanupClient) Retire(context.Context) error            { c.retirements++; return nil }

type runtimeOutcomePreparation struct {
	backend.PreparedRevisionTxn
	outcome backend.TransactionOutcome
}

type runtimeMetadataOutcome struct{ backend.Txn }

func (runtimeMetadataOutcome) TransactionOutcome() backend.TransactionOutcome {
	return backend.RevisionOutcomeUnknown
}
func (runtimeMetadataOutcome) Commit(context.Context) error {
	return backend.ErrRevisionAdmissionClosed
}
func (runtimeMetadataOutcome) Rollback() error { return nil }

func TestRevisionMetadataUnknownRetiresOnce(t *testing.T) {
	t.Parallel()
	retired := 0
	txn := &revisionMetadataTxn{Txn: runtimeMetadataOutcome{}, retire: func() { retired++ }}
	require.Error(t, txn.Commit(t.Context()))
	require.NoError(t, txn.Rollback())
	require.Equal(t, 1, retired)
}

func (p runtimeOutcomePreparation) TransactionOutcome() backend.TransactionOutcome { return p.outcome }
func (runtimeOutcomePreparation) Rollback() error                                  { return nil }

func TestRevisionRuntimeCleanupOutcome(t *testing.T) {
	t.Parallel()
	for _, outcome := range []backend.TransactionOutcome{backend.RevisionOutcomeCommitted, backend.RevisionOutcomeAborted, backend.RevisionOutcomeUnknown, backend.RevisionOutcomePending} {
		t.Run(string(rune('0'+outcome)), func(t *testing.T) {
			t.Parallel()
			client := &runtimeCleanupClient{}
			txn := &Transaction{prepared: runtimeOutcomePreparation{outcome: outcome}}
			err := completeRevisionAttempt(RevisionRuntimeHandle{Client: client}, txn, []int64{42})
			if outcome == backend.RevisionOutcomeCommitted || outcome == backend.RevisionOutcomeAborted {
				require.NoError(t, err)
				require.Equal(t, 1, client.completions)
				require.Zero(t, client.retirements)
			} else {
				require.Error(t, err)
				require.Zero(t, client.completions)
				require.Equal(t, 1, client.retirements)
			}
		})
	}
}

func TestRevisionRuntimeRetainedContextCannotRebind(t *testing.T) {
	t.Parallel()
	term, cancel := context.WithCancel(t.Context())
	h := RevisionRuntimeHandle{Token: backend.RevisionToken{Epoch: 7, Owner: "old"}, Context: term}
	ctx := context.WithValue(t.Context(), revisionRuntimeContextKey{}, h)
	store := &Store{}
	captured, err := store.captureRevisionRuntime(ctx)
	require.NoError(t, err)
	require.Equal(t, h.Token, captured.Token)
	cancel()
	_, err = store.captureRevisionRuntime(ctx)
	require.ErrorIs(t, err, context.Canceled)
}

func TestPreparationReadBudgetNestedBranches(t *testing.T) {
	t.Parallel()
	req := &etcdserverpb.TxnRequest{Compare: []*etcdserverpb.Compare{{Key: []byte("outer")}},
		Failure: []*etcdserverpb.RequestOp{{Request: &etcdserverpb.RequestOp_RequestTxn{RequestTxn: &etcdserverpb.TxnRequest{
			Compare: []*etcdserverpb.Compare{{Key: []byte("inner")}},
			Success: []*etcdserverpb.RequestOp{{Request: &etcdserverpb.RequestOp_RequestDeleteRange{RequestDeleteRange: &etcdserverpb.DeleteRangeRequest{}}}},
		}}}}}
	reads, err := PreparationReadBudgetForCommands([]Command{&TxnCommand{request: req}})
	require.NoError(t, err)
	require.Equal(t, 5, reads)
}

func TestRevisionRuntimeZeroPrefixDoesNotReadLatest(t *testing.T) {
	t.Parallel()
	s := &Server{revisionController: &RevisionController{}}
	response, err := s.executeRangeInTxn(t.Context(), &etcdserverpb.RangeRequest{Key: []byte("key")}, 0, false)
	require.NoError(t, err)
	require.Empty(t, response.Kvs)
}

type runtimeFailedPreparationBackend struct {
	backend.Backend
	backend.RevisionBackend
}

func (runtimeFailedPreparationBackend) BeginRevisionPreparation(context.Context, backend.RevisionToken, backend.RevisionPreparationLimits) (backend.PreparedRevisionTxn, error) {
	return nil, &backend.RevisionOutcomeError{Outcome: backend.RevisionOutcomeAborted, Err: io.ErrUnexpectedEOF}
}

func TestRevisionRuntimeFailedBeginAllocatesNothing(t *testing.T) {
	t.Parallel()
	manager := newControllerTestManager()
	ready := make(chan RevisionRuntimeHandle, 1)
	opts := controllerTestOptions()
	opts.OnReady = func(h RevisionRuntimeHandle) {
		select {
		case ready <- h:
		default:
		}
	}
	controller, err := NewRevisionController(manager, opts)
	require.NoError(t, err)
	defer controller.Close()
	require.NoError(t, controller.Start(t.Context()))
	h := controllerTestReady(t, ready)
	store := &Store{backend: runtimeFailedPreparationBackend{}, revisionController: controller, revisionObserver: controller.Observer()}
	s := &Server{store: store}
	cq := &CommandQueue{server: s, ctx: t.Context(), batchTimeout: opts.LeaseTimeout, maxRetries: 1}
	result := make(chan CommandResult, 1)
	nextResult := make(chan CommandResult, 1)
	// Both read the same key, so they run as separate segments.
	read := &etcdserverpb.TxnRequest{Success: []*etcdserverpb.RequestOp{{Request: &etcdserverpb.RequestOp_RequestRange{RequestRange: &etcdserverpb.RangeRequest{Key: []byte("k")}}}}}
	qc := &QueuedCommand{Command: &TxnCommand{request: read}, ResultCh: result}
	next := &QueuedCommand{Command: &TxnCommand{request: read}, ResultCh: nextResult}
	require.Equal(t, 1, fencedSegmentLength([]*QueuedCommand{qc, next}))
	cq.executeFencedBatchGroup(&BatchGroup{commands: []*QueuedCommand{qc, next}})
	require.ErrorIs(t, (<-result).Error, io.ErrUnexpectedEOF)
	require.Equal(t, codes.Unavailable, status.Code((<-nextResult).Error))
	state, err := h.Client.State(t.Context())
	require.NoError(t, err)
	require.Equal(t, state.Floor, state.VisibleRevision, "a failed BEGIN allocates nothing, and the failed segment stops the next one")
}
