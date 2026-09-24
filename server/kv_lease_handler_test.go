// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/pkg/etcderrors"
	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
)

type absentLeasePreparedTxn struct{ backend.PreparedRevisionTxn }

func (absentLeasePreparedTxn) GetLeaseNew(context.Context, int64) (*backend.LeaseEntry, error) {
	return nil, nil
}

func TestPutWithLockMissingLeaseStatus(t *testing.T) {
	t.Parallel()
	s := &Server{}
	txn := &Transaction{prepared: absentLeasePreparedTxn{}}
	response, err := s.putWithLock(t.Context(), txn, &etcdserverpb.PutRequest{
		Key: []byte("key"), Lease: 99,
	}, 2)
	require.Nil(t, response)
	require.ErrorIs(t, err, etcderrors.ErrGRPCLeaseNotFound)
	require.Equal(t, codes.NotFound, status.Code(err))
}
