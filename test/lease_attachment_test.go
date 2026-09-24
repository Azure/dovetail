// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// TestLeaseAttachmentRejectsMissingLease exercises both Put entry points against
// Dovetail and real etcd. An error must leave no live key behind.
func TestLeaseAttachmentRejectsMissingLease(t *testing.T) {
	// mustSetup owns fixed test ports and container names; do not parallelize.
	cli := mustSetup(t)
	raw := etcdserverpb.NewKVClient(cli.ActiveConnection())
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	for _, tt := range []struct {
		name, operation string
		revoked         bool
	}{
		{name: "unknown direct Put", operation: "put"},
		{name: "unknown Txn Put", operation: "txn"},
		{name: "revoked direct Put", operation: "put", revoked: true},
		{name: "revoked Txn Put", operation: "txn", revoked: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			leaseID := clientv3.LeaseID(999999)
			if tt.revoked {
				grant, err := cli.Grant(ctx, 30)
				require.NoError(t, err)
				leaseID = grant.ID
				_, err = cli.Revoke(ctx, leaseID)
				require.NoError(t, err)
			}
			key := t.Name()
			var err error
			switch tt.operation {
			case "put":
				_, err = cli.Put(ctx, key, "value", clientv3.WithLease(leaseID))
			case "txn":
				_, err = cli.Txn(ctx).Then(clientv3.OpPut(key, "value", clientv3.WithLease(leaseID))).Commit()
			}
			require.ErrorContains(t, err, "lease")
			request := &etcdserverpb.PutRequest{Key: []byte(key), Value: []byte("value"), Lease: int64(leaseID)}
			// clientv3 converts the gRPC status to a client error; use the raw KV
			// method to compare the etcd-visible wire status against real etcd.
			if tt.operation == "put" {
				_, err = raw.Put(ctx, request)
			} else {
				_, err = raw.Txn(ctx, &etcdserverpb.TxnRequest{Success: []*etcdserverpb.RequestOp{{
					Request: &etcdserverpb.RequestOp_RequestPut{RequestPut: request},
				}}})
			}
			require.Equal(t, codes.NotFound, status.Code(err), "match real etcd's missing-lease response")
			require.Equal(t, "etcdserver: requested lease not found", status.Convert(err).Message())
			got, err := cli.Get(ctx, key)
			require.NoError(t, err)
			require.Empty(t, got.Kvs, "failed attachment must not create a live key")
		})
	}
}
