// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// Establish the independent etcd baseline using a fresh embedded store. Dovetail's
// equivalent is TestRevisionRuntimeProduction/InitialRevision, not the reused DB.
func TestEtcdInitialRevisionContract(t *testing.T) {
	if testing.Short() {
		t.Skip("requires embedded etcd")
	}
	if os.Getenv("ETCD") != "1" {
		t.Skip("etcd baseline requires ETCD=1")
	}
	cli := mustSetupEtcd(t)
	t.Cleanup(func() { require.NoError(t, cli.Close()) })
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	for _, opts := range [][]clientv3.OpOption{
		nil,
		{clientv3.WithPrefix()},
		{clientv3.WithPrefix(), clientv3.WithCountOnly()},
	} {
		response, err := cli.Get(ctx, "initial/", opts...)
		require.NoError(t, err)
		require.Equal(t, int64(1), response.Header.Revision)
		require.Empty(t, response.Kvs)
		require.Zero(t, response.Count)
		require.False(t, response.More)
	}
	put, err := cli.Put(ctx, "initial/key", "first")
	require.NoError(t, err)
	require.Equal(t, int64(2), put.Header.Revision)
}
