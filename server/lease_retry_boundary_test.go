// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
)

type exhaustedKeepaliveStream struct {
	etcdserverpb.Lease_LeaseKeepAliveServer
	ctx      context.Context
	received bool
	sent     int
}

func (s *exhaustedKeepaliveStream) Context() context.Context { return s.ctx }
func (s *exhaustedKeepaliveStream) Recv() (*etcdserverpb.LeaseKeepAliveRequest, error) {
	if s.received {
		return nil, io.EOF
	}
	s.received = true
	return &etcdserverpb.LeaseKeepAliveRequest{ID: 42}, nil
}
func (s *exhaustedKeepaliveStream) Send(*etcdserverpb.LeaseKeepAliveResponse) error {
	s.sent++
	return nil
}

func TestActivatedKeepaliveDoesNotResubmitExhaustedMetadata(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	worker := &leaseBatchWorker{inputCh: make(chan *leaseRequest, 1)}
	batcher := &leaseBatcher{ctx: ctx, workers: []*leaseBatchWorker{worker}}
	// The real Submit path is used; this worker composes the production retry
	// policy with deterministic transaction-abort receipts, without a database.
	var groups, attempts, loads atomic.Int64
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-ctx.Done():
				return
			case req := <-worker.inputCh:
				groups.Add(1)
				token := backend.RevisionToken{Epoch: 7, Owner: "original"}
				err := backend.RetryRevisionOperation(ctx, token, "metadata", func(context.Context) (backend.RevisionState, error) {
					loads.Add(1)
					return backend.RevisionState{Token: token, Active: true, Open: true, Ready: true}, nil
				}, func(context.Context) error {
					attempts.Add(1)
					return &backend.RevisionOutcomeError{Outcome: backend.RevisionOutcomeAborted, Err: &pgconn.PgError{Code: "40001"}}
				})
				req.resultCh <- leaseResult{err: err}
			}
		}
	}()
	defer func() { cancel(); wg.Wait() }()
	s := &Server{revisionController: &RevisionController{}, leaseBatcher: batcher}
	stream := &exhaustedKeepaliveStream{ctx: ctx}
	err := s.LeaseKeepAlive(stream)
	var exhausted *backend.RevisionRetryError
	require.ErrorAs(t, err, &exhausted)
	require.Equal(t, 10, exhausted.Attempts)
	require.Equal(t, int64(1), groups.Load())
	require.Equal(t, int64(10), attempts.Load())
	require.Equal(t, int64(9), loads.Load())
	require.Equal(t, uint64(1), batcher.nextWorker.Load(), "no second Submit or new routing capture")
	require.Zero(t, stream.sent)
}
