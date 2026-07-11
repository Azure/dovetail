// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package rangecompat

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// TestRangeSemantics captures externally visible etcd Range behavior used by
// Kubernetes pagination. Set ETCD_ENDPOINTS to run the same oracle against real
// etcd or Dovetail; the default is a local etcd endpoint:
//
//	ETCD_ENDPOINTS=127.0.0.1:2379 go test -v ./cmd/rangecompat
func TestRangeSemantics(t *testing.T) {
	if testing.Short() {
		t.Skip("requires a live etcd-compatible endpoint")
	}

	endpoint := os.Getenv("ETCD_ENDPOINTS")
	if endpoint == "" {
		endpoint = "127.0.0.1:2379"
	}
	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{endpoint},
		DialTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	prefix := fmt.Sprintf("/range-semantics-%d/", time.Now().UnixNano())
	t.Cleanup(func() {
		_, _ = cli.Delete(context.Background(), prefix, clientv3.WithPrefix())
		_ = cli.Close()
	})

	putA, err := cli.Put(ctx, prefix+"a", "charlie")
	require.NoError(t, err)
	_, err = cli.Put(ctx, prefix+"b", "alpha")
	require.NoError(t, err)
	_, err = cli.Put(ctx, prefix+"c", "bravo")
	require.NoError(t, err)
	_, err = cli.Put(ctx, prefix+"d", "delta")
	require.NoError(t, err)
	_, err = cli.Put(ctx, prefix+"b", "alpha-2")
	require.NoError(t, err)
	_, err = cli.Put(ctx, prefix+"deleted", "gone")
	require.NoError(t, err)
	_, err = cli.Delete(ctx, prefix+"deleted")
	require.NoError(t, err)

	t.Run("LimitedCountAndMore", func(t *testing.T) {
		resp, err := cli.Get(ctx, prefix, clientv3.WithPrefix(), clientv3.WithLimit(2))
		require.NoError(t, err)
		require.Len(t, resp.Kvs, 2)
		require.True(t, resp.More)
		require.Equal(t, int64(4), resp.Count)
		require.Equal(t, prefix+"a", string(resp.Kvs[0].Key))
		require.Equal(t, prefix+"b", string(resp.Kvs[1].Key))
	})

	t.Run("FinalPageCount", func(t *testing.T) {
		resp, err := cli.Get(ctx, prefix+"c", clientv3.WithRange(clientv3.GetPrefixRangeEnd(prefix)))
		require.NoError(t, err)
		require.False(t, resp.More)
		require.Equal(t, int64(2), resp.Count)
		require.Len(t, resp.Kvs, 2)
	})

	t.Run("CountOnlyIgnoresLimit", func(t *testing.T) {
		resp, err := cli.Get(ctx, prefix, clientv3.WithPrefix(), clientv3.WithLimit(1), clientv3.WithCountOnly())
		require.NoError(t, err)
		require.Empty(t, resp.Kvs)
		require.False(t, resp.More)
		require.Equal(t, int64(4), resp.Count)
	})

	t.Run("KeysOnlyPreservesMetadata", func(t *testing.T) {
		resp, err := cli.Get(ctx, prefix, clientv3.WithPrefix(), clientv3.WithKeysOnly())
		require.NoError(t, err)
		require.Len(t, resp.Kvs, 4)
		for _, kv := range resp.Kvs {
			require.Empty(t, kv.Value)
			require.Positive(t, kv.CreateRevision)
			require.Positive(t, kv.ModRevision)
			require.Positive(t, kv.Version)
		}
	})

	t.Run("SortValue", func(t *testing.T) {
		resp, err := cli.Get(ctx, prefix, clientv3.WithPrefix(), clientv3.WithSort(clientv3.SortByValue, clientv3.SortAscend))
		require.NoError(t, err)
		require.Len(t, resp.Kvs, 4)
		require.Equal(t, []string{"alpha-2", "bravo", "charlie", "delta"}, responseValues(resp))
	})

	t.Run("RevisionSnapshotExcludesLaterKeys", func(t *testing.T) {
		resp, err := cli.Get(ctx, prefix, clientv3.WithPrefix(), clientv3.WithRev(putA.Header.Revision))
		require.NoError(t, err)
		require.Len(t, resp.Kvs, 1)
		require.Equal(t, prefix+"a", string(resp.Kvs[0].Key))
		require.Equal(t, "charlie", string(resp.Kvs[0].Value))
	})

	t.Run("RevisionFiltersApplyToCurrentVersion", func(t *testing.T) {
		latest, err := cli.Get(ctx, prefix+"b")
		require.NoError(t, err)
		require.Len(t, latest.Kvs, 1)

		resp, err := cli.Get(ctx, prefix, clientv3.WithPrefix(), clientv3.WithMaxModRev(latest.Kvs[0].ModRevision-1))
		require.NoError(t, err)
		for _, kv := range resp.Kvs {
			require.LessOrEqual(t, kv.ModRevision, latest.Kvs[0].ModRevision-1)
			require.NotEqual(t, prefix+"b", string(kv.Key), "must not expose an older version of a currently filtered key")
		}
	})

	t.Run("DeleteIsAbsent", func(t *testing.T) {
		resp, err := cli.Get(ctx, prefix, clientv3.WithPrefix())
		require.NoError(t, err)
		for _, kv := range resp.Kvs {
			require.NotEqual(t, prefix+"deleted", string(kv.Key))
		}
	})
}

func responseValues(resp *clientv3.GetResponse) []string {
	values := make([]string, len(resp.Kvs))
	for i, kv := range resp.Kvs {
		values[i] = string(kv.Value)
	}
	return values
}
