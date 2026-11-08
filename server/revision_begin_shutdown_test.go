// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"io"
	"testing"
	"time"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

type beginOutcomeBackend struct {
	backend.Backend
	backend.RevisionBackend
	calls   int
	unknown bool
}

func (b *beginOutcomeBackend) BeginRevisionPreparation(context.Context, backend.RevisionToken, backend.RevisionPreparationLimits) (backend.PreparedRevisionTxn, error) {
	b.calls++
	outcome := backend.RevisionOutcomeAborted
	var cause error = &pgconn.PgError{Code: "40001"}
	if b.unknown {
		outcome = backend.RevisionOutcomeUnknown
		cause = io.EOF
	}
	if b.calls > 1 {
		cause = backend.ErrRevisionLimit
	}
	return nil, &backend.RevisionOutcomeError{Outcome: outcome, Err: cause}
}

func TestPreparationBeginOutcomeControlsRetry(t *testing.T) {
	t.Parallel()
	for _, unknown := range []bool{false, true} {
		t.Run(map[bool]string{true: "unknown", false: "aborted"}[unknown], func(t *testing.T) {
			m := newControllerTestManager()
			ready := make(chan RevisionRuntimeHandle, 1)
			opts := controllerTestOptions()
			opts.ElectionInterval = time.Hour
			opts.OnReady = func(h RevisionRuntimeHandle) { ready <- h }
			c, err := NewRevisionController(m, opts)
			require.NoError(t, err)
			defer c.Close()
			require.NoError(t, c.Start(t.Context()))
			h := controllerTestReady(t, ready)
			be := &beginOutcomeBackend{unknown: unknown}
			store := &Store{backend: be, revisionController: c, revisionObserver: c.Observer()}
			q := &CommandQueue{server: &Server{store: store}, ctx: t.Context(), batchTimeout: time.Second, maxRetries: 10}
			result := make(chan CommandResult, 1)
			q.executeFencedBatchGroup(&BatchGroup{commands: []*QueuedCommand{{Command: &TxnCommand{request: &etcdserverpb.TxnRequest{}}, ResultCh: result}}})
			require.Error(t, (<-result).Error)
			if unknown {
				require.Equal(t, 1, be.calls)
				require.ErrorIs(t, h.Context.Err(), context.Canceled)
				m.mu.Lock()
				publications := len(m.publications)
				m.mu.Unlock()
				require.Zero(t, publications, "unknown BEGIN must not complete its allocation")
			} else {
				state, err := h.Client.State(t.Context())
				require.NoError(t, err)
				require.Equal(t, 2, be.calls)
				require.Equal(t, state.Floor+2, state.VisibleRevision)
			}
		})
	}
}

func TestDrainingRejectsAdmissionAndQueuedReady(t *testing.T) {
	t.Parallel()
	s := &Server{store: &Store{}, revisionWorkerRequests: make(chan struct{}, 1), revisionWorkersDone: make(chan struct{})}
	s.closed.Store(true)
	require.False(t, s.admitRequest())
	s.revisionWorkerRequests <- struct{}{}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	s.wg.Add(1)
	go s.revisionLeaderWorkers(ctx)
	cancel() // Draining discards readiness but exits only on explicit worker stop.
	select {
	case <-s.revisionWorkersDone:
	case <-time.After(time.Second):
		t.Fatal("queued readiness was not discarded")
	}
	s.wg.Wait()
}

func TestCompactionAckerCanceledControllerReportsDeferredCleanup(t *testing.T) {
	t.Parallel()
	m := newControllerTestManager()
	c, err := NewRevisionController(m, controllerTestOptions())
	require.NoError(t, err)
	require.NoError(t, c.Close())
	s := &Store{revisionController: c}
	acker := newCompactionAcker(s, &pgxpool.Pool{}, "stopped")
	acker.ctx, acker.cancelFn = context.WithCancel(t.Context())
	err = acker.Stop()
	require.ErrorContains(t, err, "deferred to TTL")
	require.Same(t, err, acker.Stop())
}
