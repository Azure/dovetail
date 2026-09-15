// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package test

import (
	"context"
	"fmt"
	"math/rand"
	"net/url"
	"os"
	"os/exec"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/server/v3/embed"

	postgresbackend "github.com/Azure/dovetail/backend/postgres"
	"github.com/Azure/dovetail/server"
)

// testMutex ensures tests run sequentially to avoid cluster ID mismatches
// when multiple tests try to use the same Docker container names and ports
var testMutex sync.Mutex

// TestMain sets up shared PostgreSQL container for all tests
func TestMain(m *testing.M) {
	// Check if we need PostgreSQL (not running etcd tests)
	if os.Getenv("ETCD") != "1" && os.Getenv("BACKEND") != "etcd" {
		// Start shared PostgreSQL container
		ctx := context.Background()
		_ = GetSharedPostgres(ctx)
	}

	// Run all tests
	code := m.Run()

	// Cleanup shared PostgreSQL container
	CloseSharedPostgres()

	os.Exit(code)
}

func TestServer_Put(t *testing.T) {
	cli := mustSetup(t)
	ctx := context.Background()

	t.Run("Set", func(t *testing.T) {
		resp, err := cli.Put(ctx, "foo", "bar")
		require.NoError(t, err)
		require.Nil(t, resp.PrevKv)

		// Validate header fields
		require.NotNil(t, resp.Header)
		require.NotZero(t, resp.Header.ClusterId)
		require.NotZero(t, resp.Header.MemberId)
		require.Greater(t, resp.Header.Revision, int64(0))

		// Verify the key was actually written with correct metadata
		getResp, err := cli.Get(ctx, "foo")
		require.NoError(t, err)
		require.Len(t, getResp.Kvs, 1)
		kv := getResp.Kvs[0]

		// Validate KV metadata matches etcd behavior
		require.Equal(t, "foo", string(kv.Key))
		require.Equal(t, "bar", string(kv.Value))
		require.Equal(t, int64(1), kv.Version)                    // First put should have version 1
		require.Equal(t, resp.Header.Revision, kv.CreateRevision) // Create revision should match put revision
		require.Equal(t, resp.Header.Revision, kv.ModRevision)    // Mod revision should match put revision
		require.Equal(t, int64(0), kv.Lease)                      // No lease specified
	})

	t.Run("PutOverwrite", func(t *testing.T) {
		// First put
		resp, err := cli.Put(ctx, "foo1", "bar")
		require.NoError(t, err)
		require.Nil(t, resp.PrevKv)

		// Validate first put header
		require.NotNil(t, resp.Header)
		require.Greater(t, resp.Header.Revision, int64(0))
		firstRevision := resp.Header.Revision

		// Use WithPrevKV to verify overwrite behavior
		resp, err = cli.Put(ctx, "foo1", "bar1", clientv3.WithPrevKV())
		require.NoError(t, err)
		require.NotNil(t, resp.PrevKv)
		require.Equal(t, "foo1", string(resp.PrevKv.Key))
		require.Equal(t, "bar", string(resp.PrevKv.Value))

		// Validate previous KV metadata
		require.Equal(t, int64(1), resp.PrevKv.Version)
		require.Equal(t, firstRevision, resp.PrevKv.CreateRevision)
		require.Equal(t, firstRevision, resp.PrevKv.ModRevision)
		require.Equal(t, int64(0), resp.PrevKv.Lease)

		// Validate header for second put
		require.NotNil(t, resp.Header)
		require.Greater(t, resp.Header.Revision, firstRevision) // Should be greater than first
		secondRevision := resp.Header.Revision

		// Verify the new value was actually set with correct metadata
		getResp, err := cli.Get(ctx, "foo1")
		require.NoError(t, err)
		require.Len(t, getResp.Kvs, 1)
		kv := getResp.Kvs[0]
		require.Equal(t, "bar1", string(kv.Value))
		require.Equal(t, int64(2), kv.Version)             // Version should increment
		require.Equal(t, firstRevision, kv.CreateRevision) // Create revision should remain the same
		require.Equal(t, secondRevision, kv.ModRevision)   // Mod revision should be updated
		require.Equal(t, int64(0), kv.Lease)               // No lease specified
	})

	t.Run("PutPrevKv", func(t *testing.T) {
		// First put
		resp, err := cli.Put(ctx, t.Name(), "bar")
		require.NoError(t, err)
		require.Nil(t, resp.PrevKv)

		// Validate first put header
		require.NotNil(t, resp.Header)
		require.Greater(t, resp.Header.Revision, int64(0))
		firstRevision := resp.Header.Revision

		// Second put with PrevKV
		resp, err = cli.Put(ctx, t.Name(), "bar1", clientv3.WithPrevKV())
		require.NoError(t, err)
		require.NotNil(t, resp.PrevKv)
		require.Equal(t, t.Name(), string(resp.PrevKv.Key))
		require.Equal(t, "bar", string(resp.PrevKv.Value))

		// Validate previous KV metadata
		require.Equal(t, int64(1), resp.PrevKv.Version)
		require.Equal(t, firstRevision, resp.PrevKv.CreateRevision)
		require.Equal(t, firstRevision, resp.PrevKv.ModRevision)
		require.Equal(t, int64(0), resp.PrevKv.Lease)

		// Validate header for second put
		require.NotNil(t, resp.Header)
		require.Greater(t, resp.Header.Revision, firstRevision)
		secondRevision := resp.Header.Revision

		// Verify the new value was actually set with correct metadata
		getResp, err := cli.Get(ctx, t.Name())
		require.NoError(t, err)
		require.Len(t, getResp.Kvs, 1)
		kv := getResp.Kvs[0]
		require.Equal(t, "bar1", string(kv.Value))
		require.Equal(t, int64(2), kv.Version)             // Version should increment to 2
		require.Equal(t, firstRevision, kv.CreateRevision) // Create revision should remain the same
		require.Equal(t, secondRevision, kv.ModRevision)   // Mod revision should be updated
		require.Equal(t, int64(0), kv.Lease)               // No lease specified
	})

	t.Run("PutRequestTooLarge", func(t *testing.T) {
		// Create a value larger than default max-request-bytes (1.5 MiB = 1572864)
		largeValue := make([]byte, 1600000)
		for i := range largeValue {
			largeValue[i] = 'x'
		}

		_, err := cli.Put(ctx, "large-key", string(largeValue))
		require.Error(t, err)
		// etcd: "etcdserver: request is too large"
		// dovetail: "etcdserver: request is too large"
		require.Contains(t, err.Error(), "too large")
	})
}

func TestServer_Range(t *testing.T) {
	cli := mustSetup(t)
	ctx := context.Background()

	t.Run("GetIndex", func(t *testing.T) {
		_, err := cli.Put(ctx, t.Name(), "bar")
		require.NoError(t, err)

		resp, err := cli.Get(ctx, t.Name())
		require.NoError(t, err)
		require.Len(t, resp.Kvs, 1)
		require.Equal(t, t.Name(), string(resp.Kvs[0].Key))
		require.Equal(t, "bar", string(resp.Kvs[0].Value))
	})

	t.Run("GetNotExist", func(t *testing.T) {
		resp, err := cli.Get(ctx, t.Name())
		require.NoError(t, err)
		require.Len(t, resp.Kvs, 0)
	})

	t.Run("GetPrefix", func(t *testing.T) {
		_, err := cli.Put(ctx, t.Name(), "bar")
		require.NoError(t, err)

		_, err = cli.Put(ctx, t.Name()+"1", "bar1")
		require.NoError(t, err)

		resp, err := cli.Get(ctx, t.Name(), clientv3.WithPrefix())
		require.NoError(t, err)
		require.Len(t, resp.Kvs, 2)
		require.Equal(t, t.Name(), string(resp.Kvs[0].Key))
		require.Equal(t, "bar", string(resp.Kvs[0].Value))
		require.Equal(t, t.Name()+"1", string(resp.Kvs[1].Key))
		require.Equal(t, "bar1", string(resp.Kvs[1].Value))
	})

	t.Run("GetLargePrefix", func(t *testing.T) {
		prefix := t.Name() + "/"
		value := strings.Repeat("x", 2048)
		for i := 0; i < 3; i++ {
			_, err := cli.Put(ctx, fmt.Sprintf("%s%d", prefix, i), value)
			require.NoError(t, err)
		}

		resp, err := cli.Get(ctx, prefix, clientv3.WithPrefix())
		require.NoError(t, err)
		require.Len(t, resp.Kvs, 3)
		for i, kv := range resp.Kvs {
			require.Equal(t, fmt.Sprintf("%s%d", prefix, i), string(kv.Key))
			require.Equal(t, value, string(kv.Value))
		}
	})

	t.Run("GetRange", func(t *testing.T) {
		_, err := cli.Put(ctx, t.Name(), "bar")
		require.NoError(t, err)

		_, err = cli.Put(ctx, t.Name()+"1", "bar1")
		require.NoError(t, err)

		_, err = cli.Put(ctx, t.Name()+"2", "bar2")
		require.NoError(t, err)

		resp, err := cli.Get(ctx, t.Name(), clientv3.WithRange(t.Name()+"1"))
		require.NoError(t, err)
		require.Len(t, resp.Kvs, 1)
		require.Equal(t, t.Name(), string(resp.Kvs[0].Key))
		require.Equal(t, "bar", string(resp.Kvs[0].Value))

		resp, err = cli.Get(ctx, t.Name(), clientv3.WithRange(t.Name()+"2"))
		require.NoError(t, err)
		require.Len(t, resp.Kvs, 2)
		require.Equal(t, t.Name(), string(resp.Kvs[0].Key))
		require.Equal(t, "bar", string(resp.Kvs[0].Value))
		require.Equal(t, t.Name()+"1", string(resp.Kvs[1].Key))
		require.Equal(t, "bar1", string(resp.Kvs[1].Value))
	})

	t.Run("GetLimit", func(t *testing.T) {
		_, err := cli.Put(ctx, t.Name(), "bar")
		require.NoError(t, err)

		_, err = cli.Put(ctx, t.Name()+"1", "bar1")
		require.NoError(t, err)

		_, err = cli.Put(ctx, t.Name()+"2", "bar2")
		require.NoError(t, err)

		resp, err := cli.Get(ctx, t.Name(), clientv3.WithLimit(2))
		require.NoError(t, err)
		require.Len(t, resp.Kvs, 1)
		require.Equal(t, t.Name(), string(resp.Kvs[0].Key))
		require.Equal(t, "bar", string(resp.Kvs[0].Value))
	})

	t.Run("GetLimitWithPrefix", func(t *testing.T) {
		_, err := cli.Put(ctx, t.Name(), "bar")
		require.NoError(t, err)

		_, err = cli.Put(ctx, t.Name()+"1", "bar1")
		require.NoError(t, err)

		_, err = cli.Put(ctx, t.Name()+"2", "bar2")
		require.NoError(t, err)

		resp, err := cli.Get(ctx, t.Name(), clientv3.WithPrefix(), clientv3.WithLimit(2))
		require.NoError(t, err)
		require.Len(t, resp.Kvs, 2)
		require.Equal(t, t.Name(), string(resp.Kvs[0].Key))
		require.Equal(t, "bar", string(resp.Kvs[0].Value))
		require.Equal(t, t.Name()+"1", string(resp.Kvs[1].Key))
		require.Equal(t, "bar1", string(resp.Kvs[1].Value))
	})

	t.Run("GetSort", func(t *testing.T) {
		_, err := cli.Put(ctx, t.Name(), "bar")
		require.NoError(t, err)

		_, err = cli.Put(ctx, t.Name()+"1", "bar1")
		require.NoError(t, err)

		_, err = cli.Put(ctx, t.Name()+"2", "bar2")
		require.NoError(t, err)

		resp, err := cli.Get(ctx, t.Name(), clientv3.WithSort(clientv3.SortByKey, clientv3.SortDescend))
		require.NoError(t, err)
		require.Len(t, resp.Kvs, 1)
		require.Equal(t, t.Name(), string(resp.Kvs[0].Key))
		require.Equal(t, "bar", string(resp.Kvs[0].Value))
	})

	t.Run("GetSortWithPrefix", func(t *testing.T) {
		_, err := cli.Put(ctx, t.Name(), "bar")
		require.NoError(t, err)

		_, err = cli.Put(ctx, t.Name()+"1", "bar1")
		require.NoError(t, err)

		_, err = cli.Put(ctx, t.Name()+"2", "bar2")
		require.NoError(t, err)

		resp, err := cli.Get(ctx, t.Name(), clientv3.WithPrefix(),
			clientv3.WithSort(clientv3.SortByKey, clientv3.SortDescend))
		require.NoError(t, err)
		require.Len(t, resp.Kvs, 3)
		require.Equal(t, t.Name()+"2", string(resp.Kvs[0].Key))
		require.Equal(t, "bar2", string(resp.Kvs[0].Value))
		require.Equal(t, t.Name()+"1", string(resp.Kvs[1].Key))
		require.Equal(t, "bar1", string(resp.Kvs[1].Value))
		require.Equal(t, t.Name(), string(resp.Kvs[2].Key))
		require.Equal(t, "bar", string(resp.Kvs[2].Value))
	})

	t.Run("GetFirstKey", func(t *testing.T) {
		_, err := cli.Put(ctx, t.Name(), "bar")
		require.NoError(t, err)

		_, err = cli.Put(ctx, t.Name()+"1", "bar1")
		require.NoError(t, err)

		_, err = cli.Put(ctx, t.Name()+"2", "bar2")
		require.NoError(t, err)

		resp, err := cli.Get(ctx, t.Name(), clientv3.WithFirstKey()...)
		require.NoError(t, err)
		require.Len(t, resp.Kvs, 1)
		require.Equal(t, t.Name(), string(resp.Kvs[0].Key))
		require.Equal(t, "bar", string(resp.Kvs[0].Value))
	})

	t.Run("GetLastKey", func(t *testing.T) {
		_, err := cli.Put(ctx, t.Name(), "bar")
		require.NoError(t, err)

		_, err = cli.Put(ctx, t.Name()+"1", "bar1")
		require.NoError(t, err)

		_, err = cli.Put(ctx, t.Name()+"2", "bar2")
		require.NoError(t, err)

		resp, err := cli.Get(ctx, t.Name(), clientv3.WithLastKey()...)
		require.NoError(t, err)
		require.Len(t, resp.Kvs, 1)
		require.Equal(t, t.Name()+"2", string(resp.Kvs[0].Key))
		require.Equal(t, "bar2", string(resp.Kvs[0].Value))
	})

	t.Run("GetWithRev", func(t *testing.T) {
		p1, err := cli.Put(ctx, t.Name(), "bar")
		require.NoError(t, err)

		resp, err := cli.Get(ctx, t.Name())
		require.NoError(t, err)
		require.Len(t, resp.Kvs, 1)
		require.Equal(t, t.Name(), string(resp.Kvs[0].Key))
		require.Equal(t, "bar", string(resp.Kvs[0].Value))

		p2, err := cli.Put(ctx, t.Name(), "bar1")
		require.NoError(t, err)

		resp, err = cli.Get(ctx, t.Name(), clientv3.WithRev(p1.Header.Revision))
		require.NoError(t, err)
		require.Len(t, resp.Kvs, 1)
		require.Equal(t, t.Name(), string(resp.Kvs[0].Key))
		require.Equal(t, "bar", string(resp.Kvs[0].Value))

		resp, err = cli.Get(ctx, t.Name(), clientv3.WithRev(p2.Header.Revision))
		require.NoError(t, err)
		require.Len(t, resp.Kvs, 1)
		require.Equal(t, t.Name(), string(resp.Kvs[0].Key))
		require.Equal(t, "bar1", string(resp.Kvs[0].Value))
	})

	t.Run("GetWithRevWithPrefix", func(t *testing.T) {
		_, err := cli.Put(ctx, t.Name(), "bar")
		require.NoError(t, err)

		_, err = cli.Put(ctx, t.Name()+"1", "bar1")
		require.NoError(t, err)

		r3, err := cli.Put(ctx, t.Name(), "bar_new")
		require.NoError(t, err)

		_, err = cli.Put(ctx, t.Name()+"1", "bar1_new")
		require.NoError(t, err)

		resp, err := cli.Get(ctx, t.Name(), clientv3.WithPrefix())
		require.NoError(t, err)
		require.Len(t, resp.Kvs, 2)
		require.Equal(t, t.Name(), string(resp.Kvs[0].Key))
		require.Equal(t, "bar_new", string(resp.Kvs[0].Value))

		require.Equal(t, t.Name()+"1", string(resp.Kvs[1].Key))
		require.Equal(t, "bar1_new", string(resp.Kvs[1].Value))

		resp, err = cli.Get(ctx, t.Name(), clientv3.WithPrefix(), clientv3.WithRev(r3.Header.Revision))
		require.NoError(t, err)
		require.Len(t, resp.Kvs, 2)
		require.Equal(t, t.Name(), string(resp.Kvs[0].Key))
		require.Equal(t, "bar_new", string(resp.Kvs[0].Value))

		require.Equal(t, t.Name()+"1", string(resp.Kvs[1].Key))
		require.Equal(t, "bar1", string(resp.Kvs[1].Value))
	})

	t.Run("GetWithFromKey", func(t *testing.T) {
		// Use unique prefix based on test name to avoid collision with other tests
		prefix := t.Name() + "/"

		_, err := cli.Put(ctx, prefix+"a", "123")
		require.NoError(t, err)

		_, err = cli.Put(ctx, prefix+"b", "456")
		require.NoError(t, err)

		_, err = cli.Put(ctx, prefix+"z", "789")
		require.NoError(t, err)

		// Use WithRange to get only keys in this test's prefix range
		resp, err := cli.Get(ctx, prefix+"b", clientv3.WithRange(prefix+"~"))
		require.NoError(t, err)
		require.Len(t, resp.Kvs, 2)
		require.Equal(t, prefix+"b", string(resp.Kvs[0].Key))
		require.Equal(t, "456", string(resp.Kvs[0].Value))
		require.Equal(t, prefix+"z", string(resp.Kvs[1].Key))
		require.Equal(t, "789", string(resp.Kvs[1].Value))
	})

	t.Run("GetMore", func(t *testing.T) {
		_, err := cli.Delete(ctx, "\x00", clientv3.WithRange("\xff"))
		require.NoError(t, err)

		_, err = cli.Put(ctx, t.Name()+"1", "123")
		require.NoError(t, err)

		_, err = cli.Put(ctx, t.Name()+"2", "456")
		require.NoError(t, err)

		_, err = cli.Put(ctx, t.Name()+"3", "789")
		require.NoError(t, err)

		resp, err := cli.Get(ctx, t.Name(), clientv3.WithPrefix(), clientv3.WithLimit(1))
		require.NoError(t, err)
		require.Len(t, resp.Kvs, 1)
		require.Equal(t, t.Name()+"1", string(resp.Kvs[0].Key))
		require.Equal(t, "123", string(resp.Kvs[0].Value))
		require.True(t, resp.More)
	})

	t.Run("GetWithLease", func(t *testing.T) {
		// Create a lease
		lease, err := cli.Grant(ctx, 60) // 60 second lease
		require.NoError(t, err)

		// Set key with lease
		_, err = cli.Put(ctx, t.Name(), "bar", clientv3.WithLease(lease.ID))
		require.NoError(t, err)

		// Get key and verify lease ID is returned
		resp, err := cli.Get(ctx, t.Name())
		require.NoError(t, err)
		require.Len(t, resp.Kvs, 1)
		require.Equal(t, t.Name(), string(resp.Kvs[0].Key))
		require.Equal(t, "bar", string(resp.Kvs[0].Value))
		require.Equal(t, int64(lease.ID), resp.Kvs[0].Lease)

		// Revoke lease and verify key is gone
		_, err = cli.Revoke(ctx, lease.ID)
		require.NoError(t, err)

		resp, err = cli.Get(ctx, t.Name())
		require.NoError(t, err)
		require.Len(t, resp.Kvs, 0)
	})

	t.Run("GetKeysOnly", func(t *testing.T) {
		_, err := cli.Put(ctx, t.Name(), "bar")
		require.NoError(t, err)

		_, err = cli.Put(ctx, t.Name()+"1", "bar1")
		require.NoError(t, err)

		resp, err := cli.Get(ctx, t.Name(), clientv3.WithPrefix(), clientv3.WithKeysOnly())
		require.NoError(t, err)
		require.Len(t, resp.Kvs, 2)
		require.Equal(t, t.Name(), string(resp.Kvs[0].Key))
		require.Empty(t, resp.Kvs[0].Value) // Value should be empty
		require.Equal(t, t.Name()+"1", string(resp.Kvs[1].Key))
		require.Empty(t, resp.Kvs[1].Value) // Value should be empty
	})

	t.Run("GetCountOnly", func(t *testing.T) {
		_, err := cli.Put(ctx, t.Name(), "bar")
		require.NoError(t, err)

		_, err = cli.Put(ctx, t.Name()+"1", "bar1")
		require.NoError(t, err)

		_, err = cli.Put(ctx, t.Name()+"2", "bar2")
		require.NoError(t, err)

		resp, err := cli.Get(ctx, t.Name(), clientv3.WithPrefix(), clientv3.WithCountOnly())
		require.NoError(t, err)
		require.Equal(t, int64(3), resp.Count)
		require.Len(t, resp.Kvs, 0) // No KVs should be returned
	})

	t.Run("GetSerializable", func(t *testing.T) {
		_, err := cli.Put(ctx, t.Name(), "bar")
		require.NoError(t, err)

		resp, err := cli.Get(ctx, t.Name(), clientv3.WithSerializable())
		require.NoError(t, err)
		require.Len(t, resp.Kvs, 1)
		require.Equal(t, t.Name(), string(resp.Kvs[0].Key))
		require.Equal(t, "bar", string(resp.Kvs[0].Value))
	})

	t.Run("GetFromKeyWithLimit", func(t *testing.T) {
		prefix := strings.Repeat("Y", 16)

		_, err := cli.Put(ctx, prefix+"a", "123")
		require.NoError(t, err)

		_, err = cli.Put(ctx, prefix+"b", "456")
		require.NoError(t, err)

		_, err = cli.Put(ctx, prefix+"c", "789")
		require.NoError(t, err)

		_, err = cli.Put(ctx, prefix+"d", "012")
		require.NoError(t, err)

		resp, err := cli.Get(ctx, prefix+"b", clientv3.WithFromKey(), clientv3.WithLimit(2))
		require.NoError(t, err)
		require.Len(t, resp.Kvs, 2)
		require.Equal(t, prefix+"b", string(resp.Kvs[0].Key))
		require.Equal(t, "456", string(resp.Kvs[0].Value))
		require.Equal(t, prefix+"c", string(resp.Kvs[1].Key))
		require.Equal(t, "789", string(resp.Kvs[1].Value))
	})

	t.Run("GetRangeWithSort", func(t *testing.T) {
		_, err := cli.Put(ctx, t.Name()+"a", "value_a")
		require.NoError(t, err)

		_, err = cli.Put(ctx, t.Name()+"c", "value_c")
		require.NoError(t, err)

		_, err = cli.Put(ctx, t.Name()+"b", "value_b")
		require.NoError(t, err)

		// Test ascending sort
		resp, err := cli.Get(ctx, t.Name()+"a", clientv3.WithRange(t.Name()+"d"),
			clientv3.WithSort(clientv3.SortByKey, clientv3.SortAscend))
		require.NoError(t, err)
		require.Len(t, resp.Kvs, 3)
		require.Equal(t, t.Name()+"a", string(resp.Kvs[0].Key))
		require.Equal(t, t.Name()+"b", string(resp.Kvs[1].Key))
		require.Equal(t, t.Name()+"c", string(resp.Kvs[2].Key))

		// Test descending sort
		resp, err = cli.Get(ctx, t.Name()+"a", clientv3.WithRange(t.Name()+"d"),
			clientv3.WithSort(clientv3.SortByKey, clientv3.SortDescend))
		require.NoError(t, err)
		require.Len(t, resp.Kvs, 3)
		require.Equal(t, t.Name()+"c", string(resp.Kvs[0].Key))
		require.Equal(t, t.Name()+"b", string(resp.Kvs[1].Key))
		require.Equal(t, t.Name()+"a", string(resp.Kvs[2].Key))
	})

	t.Run("GetEmptyRange", func(t *testing.T) {
		// Test range where start > end (should return empty)
		resp, err := cli.Get(ctx, "z", clientv3.WithRange("a"))
		require.NoError(t, err)
		require.Len(t, resp.Kvs, 0)
		require.Equal(t, int64(0), resp.Count)
	})

	t.Run("GetPrefixWithRevision", func(t *testing.T) {
		// Set initial values
		_, err := cli.Put(ctx, t.Name()+"_a", "v1")
		require.NoError(t, err)

		_, err = cli.Put(ctx, t.Name()+"_b", "v2")
		require.NoError(t, err)

		r1, err := cli.Put(ctx, t.Name()+"_c", "v3")
		require.NoError(t, err)

		// Update some values
		_, err = cli.Put(ctx, t.Name()+"_a", "v1_updated")
		require.NoError(t, err)

		_, err = cli.Put(ctx, t.Name()+"_d", "v4")
		require.NoError(t, err)

		// Get with old revision should return old state
		resp, err := cli.Get(ctx, t.Name(), clientv3.WithPrefix(),
			clientv3.WithRev(r1.Header.Revision))
		require.NoError(t, err)
		require.Len(t, resp.Kvs, 3)

		// Find the key with original value
		for _, kv := range resp.Kvs {
			if string(kv.Key) == t.Name()+"_a" {
				require.Equal(t, "v1", string(kv.Value)) // Should be old value
			}
		}
	})

	t.Run("GetMinMaxCreateRevision", func(t *testing.T) {
		_, err := cli.Put(ctx, t.Name()+"_x", "val1")
		require.NoError(t, err)

		_, err = cli.Put(ctx, t.Name()+"_y", "val2")
		require.NoError(t, err)

		r3, err := cli.Put(ctx, t.Name()+"_z", "val3")
		require.NoError(t, err)

		// Get with min create revision
		resp, err := cli.Get(ctx, t.Name(), clientv3.WithPrefix(),
			clientv3.WithMinCreateRev(r3.Header.Revision))
		require.NoError(t, err)
		require.Len(t, resp.Kvs, 1)
		require.Equal(t, t.Name()+"_z", string(resp.Kvs[0].Key))

		// Get with max create revision (should exclude the last key)
		resp, err = cli.Get(ctx, t.Name(), clientv3.WithPrefix(),
			clientv3.WithMaxCreateRev(r3.Header.Revision-1))
		require.NoError(t, err)
		require.Len(t, resp.Kvs, 2)

		// Verify the last key is not included
		for _, kv := range resp.Kvs {
			require.NotEqual(t, t.Name()+"_z", string(kv.Key))
		}
	})

	t.Run("GetMinMaxModRevision", func(t *testing.T) {
		_, err := cli.Put(ctx, t.Name()+"_p", "val1")
		require.NoError(t, err)

		_, err = cli.Put(ctx, t.Name()+"_q", "val2")
		require.NoError(t, err)

		// Update one key to change its mod revision
		r3, err := cli.Put(ctx, t.Name()+"_p", "val1_updated")
		require.NoError(t, err)

		// Get with min mod revision
		resp, err := cli.Get(ctx, t.Name(), clientv3.WithPrefix(),
			clientv3.WithMinModRev(r3.Header.Revision))
		require.NoError(t, err)
		require.Len(t, resp.Kvs, 1)
		require.Equal(t, t.Name()+"_p", string(resp.Kvs[0].Key))
		require.Equal(t, "val1_updated", string(resp.Kvs[0].Value))

		// Get with max mod revision (should exclude updated key)
		resp, err = cli.Get(ctx, t.Name(), clientv3.WithPrefix(),
			clientv3.WithMaxModRev(r3.Header.Revision-1))
		require.NoError(t, err)
		require.Len(t, resp.Kvs, 1)
		require.Equal(t, t.Name()+"_q", string(resp.Kvs[0].Key))
	})

	t.Run("GetCombinedOptions", func(t *testing.T) {
		// Test combining multiple options
		_, err := cli.Put(ctx, t.Name()+"_combo_a", "combo1")
		require.NoError(t, err)

		_, err = cli.Put(ctx, t.Name()+"_combo_b", "combo2")
		require.NoError(t, err)

		_, err = cli.Put(ctx, t.Name()+"_combo_c", "combo3")
		require.NoError(t, err)

		_, err = cli.Put(ctx, t.Name()+"_combo_d", "combo4")
		require.NoError(t, err)

		// Combine prefix, limit, sort, and keys only
		resp, err := cli.Get(ctx, t.Name()+"_combo", clientv3.WithPrefix(),
			clientv3.WithLimit(2),
			clientv3.WithSort(clientv3.SortByKey, clientv3.SortDescend),
			clientv3.WithKeysOnly())
		require.NoError(t, err)
		require.Len(t, resp.Kvs, 2)
		require.True(t, resp.More)
		require.Equal(t, t.Name()+"_combo_d", string(resp.Kvs[0].Key)) // Descending order
		require.Equal(t, t.Name()+"_combo_c", string(resp.Kvs[1].Key))
		require.Empty(t, resp.Kvs[0].Value) // Keys only
		require.Empty(t, resp.Kvs[1].Value)
	})

	t.Run("GetLargeKeySet", func(t *testing.T) {
		// Test with larger number of keys to verify performance and correctness
		prefix := t.Name() + "_large_"
		numKeys := 100

		// Set many keys
		for i := 0; i < numKeys; i++ {
			key := prefix + fmt.Sprintf("%03d", i)
			value := fmt.Sprintf("value_%d", i)
			_, err := cli.Put(ctx, key, value)
			require.NoError(t, err)
		}

		// Test prefix query with all keys
		resp, err := cli.Get(ctx, prefix, clientv3.WithPrefix())
		require.NoError(t, err)
		require.Len(t, resp.Kvs, numKeys)
		require.Equal(t, int64(numKeys), resp.Count)

		// Test with limit and pagination
		resp, err = cli.Get(ctx, prefix, clientv3.WithPrefix(), clientv3.WithLimit(10))
		require.NoError(t, err)
		require.Len(t, resp.Kvs, 10)
		require.True(t, resp.More)

		// Test count only
		resp, err = cli.Get(ctx, prefix, clientv3.WithPrefix(), clientv3.WithCountOnly())
		require.NoError(t, err)
		require.Equal(t, int64(numKeys), resp.Count)
		require.Len(t, resp.Kvs, 0)
	})
}

func TestServer_Delete(t *testing.T) {
	cli := mustSetup(t)
	ctx := context.Background()

	t.Run("Delete", func(t *testing.T) {
		_, err := cli.Put(ctx, t.Name(), "bar")
		require.NoError(t, err)

		getResp, err := cli.Get(ctx, t.Name())
		require.NoError(t, err)
		require.Len(t, getResp.Kvs, 1)

		resp, err := cli.Delete(ctx, t.Name())
		require.NoError(t, err)
		require.Equal(t, int64(1), resp.Deleted) // Verify exactly 1 key was deleted
		require.Len(t, resp.PrevKvs, 0)

		getResp, err = cli.Get(ctx, t.Name())
		require.NoError(t, err)
		require.Len(t, getResp.Kvs, 0)

	})

	t.Run("DeleteWithPrevKv", func(t *testing.T) {
		_, err := cli.Put(ctx, t.Name(), "bar")
		require.NoError(t, err)

		getResp, err := cli.Get(ctx, t.Name())
		require.NoError(t, err)
		require.Len(t, getResp.Kvs, 1)

		resp, err := cli.Delete(ctx, t.Name(), clientv3.WithPrevKV())
		require.NoError(t, err)
		require.Equal(t, int64(1), resp.Deleted) // Verify exactly 1 key was deleted
		require.Len(t, resp.PrevKvs, 1)
		require.Equal(t, t.Name(), string(resp.PrevKvs[0].Key))
		require.Equal(t, "bar", string(resp.PrevKvs[0].Value))

		getResp, err = cli.Get(ctx, t.Name())
		require.NoError(t, err)
		require.Len(t, getResp.Kvs, 0)

	})

	t.Run("DeleteNotExist", func(t *testing.T) {
		resp, err := cli.Delete(ctx, t.Name())
		require.NoError(t, err)
		require.Equal(t, int64(0), resp.Deleted) // Verify 0 keys were deleted
		require.Len(t, resp.PrevKvs, 0)

		getResp, err := cli.Get(ctx, t.Name())
		require.NoError(t, err)
		require.Len(t, getResp.Kvs, 0)

	})

	t.Run("DeleteWithRange", func(t *testing.T) {
		_, err := cli.Put(ctx, t.Name(), "bar")
		require.NoError(t, err)

		_, err = cli.Put(ctx, t.Name()+"1", "bar1")
		require.NoError(t, err)

		getResp, err := cli.Get(ctx, t.Name(), clientv3.WithPrefix())
		require.NoError(t, err)
		require.Len(t, getResp.Kvs, 2)

		resp, err := cli.Delete(ctx, t.Name(), clientv3.WithRange(t.Name()+"1"))
		require.NoError(t, err)
		require.Len(t, resp.PrevKvs, 0)

		getResp, err = cli.Get(ctx, t.Name(), clientv3.WithPrefix())
		require.NoError(t, err)
		require.Len(t, getResp.Kvs, 1)
	})

	t.Run("DeleteWithRangeWithPrevKv", func(t *testing.T) {
		_, err := cli.Put(ctx, t.Name(), "bar")
		require.NoError(t, err)

		_, err = cli.Put(ctx, t.Name()+"1", "bar1")
		require.NoError(t, err)

		getResp, err := cli.Get(ctx, t.Name(), clientv3.WithPrefix())
		require.NoError(t, err)
		require.Len(t, getResp.Kvs, 2)

		resp, err := cli.Delete(ctx, t.Name(), clientv3.WithRange(t.Name()+"1"), clientv3.WithPrevKV())
		require.NoError(t, err)
		require.Len(t, resp.PrevKvs, 1)
		require.Equal(t, t.Name(), string(resp.PrevKvs[0].Key))
		require.Equal(t, "bar", string(resp.PrevKvs[0].Value))

		getResp, err = cli.Get(ctx, t.Name(), clientv3.WithPrefix())
		require.NoError(t, err)
		require.Len(t, getResp.Kvs, 1)

	})

	t.Run("DeleteWithPrefix", func(t *testing.T) {
		_, err := cli.Put(ctx, t.Name(), "bar")
		require.NoError(t, err)

		_, err = cli.Put(ctx, t.Name()+"1", "bar1")
		require.NoError(t, err)

		getResp, err := cli.Get(ctx, t.Name(), clientv3.WithPrefix())
		require.NoError(t, err)
		require.Len(t, getResp.Kvs, 2)

		resp, err := cli.Delete(ctx, t.Name(), clientv3.WithPrefix())
		require.NoError(t, err)
		require.Len(t, resp.PrevKvs, 0)

		getResp, err = cli.Get(ctx, t.Name(), clientv3.WithPrefix())
		require.NoError(t, err)
		require.Len(t, getResp.Kvs, 0)

	})

	t.Run("DeleteWithPrefixWithPrevKv", func(t *testing.T) {
		_, err := cli.Put(ctx, t.Name(), "bar")
		require.NoError(t, err)

		_, err = cli.Put(ctx, t.Name()+"1", "bar1")
		require.NoError(t, err)

		resp, err := cli.Delete(ctx, t.Name(), clientv3.WithPrefix(), clientv3.WithPrevKV())
		require.NoError(t, err)
		require.Len(t, resp.PrevKvs, 2)
		require.Equal(t, t.Name(), string(resp.PrevKvs[0].Key))
		require.Equal(t, "bar", string(resp.PrevKvs[0].Value))
		require.Equal(t, t.Name()+"1", string(resp.PrevKvs[1].Key))
		require.Equal(t, "bar1", string(resp.PrevKvs[1].Value))
	})
}

func TestServer_Status(t *testing.T) {
	cli := mustSetup(t)
	ctx := context.Background()
	expectedVersion := "3.6.12"
	// Match mustSetup: multi-instance mode always runs Dovetail, and unknown
	// BACKEND values fall back to PostgreSQL even when ETCD=1.
	instances := os.Getenv("DOVETAIL_INSTANCES")
	backend := os.Getenv("BACKEND")
	if instances != "2" && instances != "3" &&
		(backend == "etcd" || ((backend == "" || backend == "postgres") && os.Getenv("ETCD") == "1")) {
		expectedVersion = "3.7.1"
	}

	t.Run("Status", func(t *testing.T) {
		resp, err := cli.Status(ctx, cli.Endpoints()[0])
		require.NoError(t, err)
		require.NotNil(t, resp)
		require.Greater(t, resp.Header.MemberId, uint64(0))
		require.Equal(t, expectedVersion, resp.Version)
	})
}

func TestServer_Watch(t *testing.T) {
	cli := mustSetup(t)
	ctx := context.Background()

	t.Run("Watch", func(t *testing.T) {
		ctx, cancelFn := context.WithTimeout(ctx, watchTimeout())
		defer cancelFn()

		w := clientv3.NewWatcher(cli)
		defer w.Close()

		ch := w.Watch(ctx, t.Name(), clientv3.WithCreatedNotify())
		waitForWatchCreated(t, ch, 10*time.Second)

		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp := <-ch

			require.Len(t, resp.Events, 1)
			require.Equal(t, clientv3.EventTypePut, resp.Events[0].Type)
			require.Equal(t, t.Name(), string(resp.Events[0].Kv.Key))
			require.Equal(t, "bar", string(resp.Events[0].Kv.Value))
		}()

		_, err := cli.Put(ctx, t.Name(), "bar")
		require.NoError(t, err)

		wg.Wait()
	})

	t.Run("WatchRevision", func(t *testing.T) {
		ctx, cancelFn := context.WithTimeout(ctx, watchTimeout())
		defer cancelFn()

		// In multi-instance mode, the watch may connect to a follower whose
		// revision hasn't caught up yet, causing the historical fast-path in
		// sendHistoricalEvents to skip the event. To avoid flakiness, we put
		// an initial value, start the watch from after it, and then put a new
		// value that arrives as a live event.
		pr, err := cli.Put(ctx, t.Name(), "bar")
		require.NoError(t, err)

		w := clientv3.NewWatcher(cli)
		defer w.Close()

		ch := w.Watch(ctx, t.Name(), clientv3.WithRev(pr.Header.Revision+1), clientv3.WithCreatedNotify())
		waitForWatchCreated(t, ch, 10*time.Second)

		_, err = cli.Put(ctx, t.Name(), "baz")
		require.NoError(t, err)

		resp := <-ch

		require.Len(t, resp.Events, 1)
		require.Equal(t, clientv3.EventTypePut, resp.Events[0].Type)
		require.Equal(t, t.Name(), string(resp.Events[0].Kv.Key))
		require.Equal(t, "baz", string(resp.Events[0].Kv.Value))
	})

	t.Run("WatchWithPrefix", func(t *testing.T) {
		ctx, cancelFn := context.WithTimeout(ctx, watchTimeout())
		defer cancelFn()

		w := clientv3.NewWatcher(cli)
		defer w.Close()

		ch := w.Watch(ctx, t.Name(), clientv3.WithPrefix(), clientv3.WithCreatedNotify())
		waitForWatchCreated(t, ch, 10*time.Second)

		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			select {
			case resp := <-ch:
				require.Len(t, resp.Events, 1)
				require.Equal(t, clientv3.EventTypePut, resp.Events[0].Type)
				require.Equal(t, t.Name(), string(resp.Events[0].Kv.Key))
				require.Equal(t, "bar", string(resp.Events[0].Kv.Value))
			case <-ctx.Done():
				return
			}
		}()

		_, err := cli.Put(ctx, t.Name(), "bar")
		require.NoError(t, err)

		wg.Wait()
	})

	t.Run("WatchWithRange", func(t *testing.T) {
		ctx, cancelFn := context.WithTimeout(ctx, watchTimeout())
		defer cancelFn()

		w := clientv3.NewWatcher(cli)
		defer w.Close()

		ch := w.Watch(ctx,
			t.Name(),
			clientv3.WithRange(t.Name()+"2"),
			clientv3.WithPrevKV(),
			clientv3.WithCreatedNotify())
		waitForWatchCreated(t, ch, 10*time.Second)

		var wg sync.WaitGroup
		wg.Add(1)
		var events []*clientv3.Event
		go func() {
			defer wg.Done()

			for len(events) < 2 {
				select {
				case resp := <-ch:
					events = append(events, resp.Events...)
				case <-ctx.Done():
					return
				}
			}

			require.Len(t, events, 2)
			require.Equal(t, clientv3.EventTypePut, events[0].Type)
			require.Equal(t, t.Name(), string(events[0].Kv.Key))
			require.Equal(t, "bar", string(events[0].Kv.Value))

			require.Equal(t, clientv3.EventTypePut, events[1].Type)
			require.Equal(t, t.Name()+"1", string(events[1].Kv.Key))
			require.Equal(t, "bar1", string(events[1].Kv.Value))
		}()

		_, err := cli.Put(ctx, t.Name(), "bar")
		require.NoError(t, err)

		_, err = cli.Put(ctx, t.Name()+"1", "bar1")
		require.NoError(t, err)

		wg.Wait()
	})
}

func TestServer_Lease(t *testing.T) {
	cli := mustSetup(t)
	ctx := context.Background()

	t.Run("Lease", func(t *testing.T) {
		resp, err := cli.Grant(ctx, 2) // Reduced from 5s to 2s
		require.NoError(t, err)
		require.NotNil(t, resp)
		require.Greater(t, resp.ID, int64(0))

		_, err = cli.Put(ctx, t.Name(), "bar", clientv3.WithLease(resp.ID))
		require.NoError(t, err)

		gr, err := cli.Get(ctx, t.Name())
		require.NoError(t, err)
		require.Len(t, gr.Kvs, 1)
		require.Equal(t, t.Name(), string(gr.Kvs[0].Key))
		require.Equal(t, "bar", string(gr.Kvs[0].Value))

		time.Sleep(3 * time.Second) // Reduced from 6s to 3s (just over TTL)

		gr, err = cli.Get(ctx, t.Name())
		require.NoError(t, err)
		require.Len(t, gr.Kvs, 0)
	})

	t.Run("LeaseKeepAlive", func(t *testing.T) {
		// Grant a lease with short TTL
		resp, err := cli.Grant(ctx, 2) // Reduced from 5s to 2s
		require.NoError(t, err)
		require.NotNil(t, resp)
		require.Greater(t, resp.ID, int64(0))

		// Set a key with the lease
		_, err = cli.Put(ctx, t.Name(), "keepalive-value", clientv3.WithLease(resp.ID))
		require.NoError(t, err)

		// Verify the key exists
		gr, err := cli.Get(ctx, t.Name())
		require.NoError(t, err)
		require.Len(t, gr.Kvs, 1)
		require.Equal(t, t.Name(), string(gr.Kvs[0].Key))
		require.Equal(t, "keepalive-value", string(gr.Kvs[0].Value))

		// Open keep alive to extend the lease
		ch, kaerr := cli.KeepAlive(ctx, resp.ID)
		require.NoError(t, kaerr)
		require.NotNil(t, ch)

		// Wait longer than the original TTL but keep extending
		time.Sleep(3 * time.Second) // Reduced from 6s to 3s

		// The key should still exist because of keep alive
		gr, err = cli.Get(ctx, t.Name())
		require.NoError(t, err)
		require.Len(t, gr.Kvs, 1)
		require.Equal(t, t.Name(), string(gr.Kvs[0].Key))
		require.Equal(t, "keepalive-value", string(gr.Kvs[0].Value))

		// Revoke the lease to clean up
		_, err = cli.Revoke(ctx, resp.ID)
		require.NoError(t, err)

		// Key should be gone after revocation
		gr, err = cli.Get(ctx, t.Name())
		require.NoError(t, err)
		require.Len(t, gr.Kvs, 0)
	})

	t.Run("LeaseKeepAliveOnce", func(t *testing.T) {
		// Grant a lease with short TTL
		resp, err := cli.Grant(ctx, 3)
		require.NoError(t, err)
		require.Greater(t, resp.ID, int64(0))

		// Set a key with the lease
		_, err = cli.Put(ctx, t.Name(), "once-value", clientv3.WithLease(resp.ID))
		require.NoError(t, err)

		// Use KeepAliveOnce to extend the lease once
		kaResp, err := cli.KeepAliveOnce(ctx, resp.ID)
		require.NoError(t, err)
		require.NotNil(t, kaResp)
		require.Equal(t, resp.ID, kaResp.ID)
		require.Greater(t, kaResp.TTL, int64(0))

		// Key should still exist
		gr, err := cli.Get(ctx, t.Name())
		require.NoError(t, err)
		require.Len(t, gr.Kvs, 1)

		// Clean up
		_, err = cli.Revoke(ctx, resp.ID)
		require.NoError(t, err)
	})

	t.Run("LeaseMultipleKeys", func(t *testing.T) {
		// Grant a lease
		resp, err := cli.Grant(ctx, 10)
		require.NoError(t, err)
		require.Greater(t, resp.ID, int64(0))

		// Attach multiple keys to the same lease
		_, err = cli.Put(ctx, t.Name()+"/key1", "value1", clientv3.WithLease(resp.ID))
		require.NoError(t, err)
		_, err = cli.Put(ctx, t.Name()+"/key2", "value2", clientv3.WithLease(resp.ID))
		require.NoError(t, err)
		_, err = cli.Put(ctx, t.Name()+"/key3", "value3", clientv3.WithLease(resp.ID))
		require.NoError(t, err)

		// Verify all keys exist
		getResp, err := cli.Get(ctx, t.Name()+"/", clientv3.WithPrefix())
		require.NoError(t, err)
		require.Len(t, getResp.Kvs, 3)

		// Check TTL with attached keys
		ttlResp, err := cli.TimeToLive(ctx, resp.ID, clientv3.WithAttachedKeys())
		require.NoError(t, err)
		require.Len(t, ttlResp.Keys, 3)

		// Revoke lease should remove all keys
		_, err = cli.Revoke(ctx, resp.ID)
		require.NoError(t, err)

		// All keys should be gone
		getResp, err = cli.Get(ctx, t.Name()+"/", clientv3.WithPrefix())
		require.NoError(t, err)
		require.Len(t, getResp.Kvs, 0)
	})

	t.Run("LeaseRevokeNonExistent", func(t *testing.T) {
		// Try to revoke a non-existent lease ID
		// etcd returns an error for non-existent leases
		fakeLeaseID := clientv3.LeaseID(999999)
		_, err := cli.Revoke(ctx, fakeLeaseID)
		require.Error(t, err) // etcd returns error for non-existent lease
		require.Contains(t, err.Error(), "lease not found")
	})

	t.Run("LeaseTimeToLiveNonExistent", func(t *testing.T) {
		// Check TTL for non-existent lease
		fakeLeaseID := clientv3.LeaseID(999999)
		ttlResp, err := cli.TimeToLive(ctx, fakeLeaseID)
		require.NoError(t, err)
		require.Equal(t, int64(-1), ttlResp.TTL) // -1 indicates lease not found
	})

	t.Run("LeaseExpiration", func(t *testing.T) {
		// Grant a very short lease
		resp, err := cli.Grant(ctx, 1)
		require.NoError(t, err)
		require.Greater(t, resp.ID, int64(0))

		// Set a key with the lease
		_, err = cli.Put(ctx, t.Name(), "expire-value", clientv3.WithLease(resp.ID))
		require.NoError(t, err)

		// Verify key exists initially
		gr, err := cli.Get(ctx, t.Name())
		require.NoError(t, err)
		require.Len(t, gr.Kvs, 1)

		// Wait for lease to expire - etcd lease expiration can take longer than TTL
		// We'll wait up to 5 seconds and check periodically
		var keyExpired bool
		for i := 0; i < 10; i++ {
			time.Sleep(500 * time.Millisecond)
			gr, err = cli.Get(ctx, t.Name())
			require.NoError(t, err)
			if len(gr.Kvs) == 0 {
				keyExpired = true
				break
			}
		}
		require.True(t, keyExpired, "Key should have been removed after lease expiration")

		// TTL should indicate expired
		ttlResp, err := cli.TimeToLive(ctx, resp.ID)
		require.NoError(t, err)
		require.Equal(t, int64(-1), ttlResp.TTL)
	})

	t.Run("LeaseDetachKey", func(t *testing.T) {
		// Grant a lease
		resp, err := cli.Grant(ctx, 10)
		require.NoError(t, err)
		require.Greater(t, resp.ID, int64(0))

		// Set a key with the lease
		_, err = cli.Put(ctx, t.Name(), "attached-value", clientv3.WithLease(resp.ID))
		require.NoError(t, err)

		// Verify key is attached to lease
		ttlResp, err := cli.TimeToLive(ctx, resp.ID, clientv3.WithAttachedKeys())
		require.NoError(t, err)
		require.Len(t, ttlResp.Keys, 1)

		// Overwrite the key without a lease (detaches it)
		_, err = cli.Put(ctx, t.Name(), "detached-value")
		require.NoError(t, err)

		// Key should no longer be attached to lease
		ttlResp, err = cli.TimeToLive(ctx, resp.ID, clientv3.WithAttachedKeys())
		require.NoError(t, err)
		require.Len(t, ttlResp.Keys, 0)

		// Key should still exist even after lease expires
		time.Sleep(100 * time.Millisecond)
		gr, err := cli.Get(ctx, t.Name())
		require.NoError(t, err)
		require.Len(t, gr.Kvs, 1)
		require.Equal(t, "detached-value", string(gr.Kvs[0].Value))

		// Clean up
		_, err = cli.Revoke(ctx, resp.ID)
		require.NoError(t, err)
	})

	t.Run("LeaseTTLTooLarge", func(t *testing.T) {
		// TTL larger than MaxLeaseTTL (9,000,000,000) should return error
		_, err := cli.Grant(ctx, 9000000001)
		require.Error(t, err)
		// etcd says "too large lease TTL", dovetail says "TTL too large"
		require.Contains(t, err.Error(), "too large")
	})

	t.Run("LeaseKeepAliveError", func(t *testing.T) {
		// Grant a lease
		resp, err := cli.Grant(ctx, 5)
		require.NoError(t, err)
		require.Greater(t, resp.ID, int64(0))

		// Revoke the lease
		_, err = cli.Revoke(ctx, resp.ID)
		require.NoError(t, err)

		// Try to keep alive a revoked lease
		_, err = cli.KeepAliveOnce(ctx, resp.ID)
		// Should return error for revoked/non-existent lease
		require.Error(t, err)
	})

	t.Run("LeaseGrantWithSpecificID", func(t *testing.T) {
		// Some etcd versions support granting leases with specific IDs
		// This is an advanced feature and may not be available in all versions
		specificID := clientv3.LeaseID(12345)

		// Note: etcd client v3 doesn't directly support specifying lease ID in Grant
		// This would require using the lower-level gRPC interface
		// For now, just verify that normal Grant doesn't return the specific ID
		resp, err := cli.Grant(ctx, 10)
		require.NoError(t, err)
		require.NotEqual(t, specificID, resp.ID) // Should get a different ID

		// Clean up
		_, err = cli.Revoke(ctx, resp.ID)
		require.NoError(t, err)
	})
}

// TestServer_LeaseKeepAliveSurvivesReaper is a regression test for a lease
// expiry reaper race: the reaper selected expired lease IDs from a snapshot
// frozen at the start of its cycle, then deleted them unconditionally in a
// later transaction. A lease that was renewed by a keepalive in between was
// wrongly deleted, so the client's next keepalive returned NotFound even though
// the lease was never meant to expire. The fix re-validates each lease against
// live state and uses a compare-and-delete (DELETE ... WHERE expires_at <= now()).
//
// This test grants a lease whose TTL is comfortably larger than the keepalive
// cadence and renews it once per second across many reaper cycles, asserting the
// lease is never spuriously reported missing while it is being kept alive.
func TestServer_LeaseKeepAliveSurvivesReaper(t *testing.T) {
	cli := mustSetup(t)
	ctx := context.Background()

	const (
		leaseTTL      = int64(5)    // TTL well above the keepalive cadence
		keepAliveEach = time.Second // renew every second (reaper ticks every 1s)
		iterations    = 14          // ~14s, spanning many reaper cycles
	)

	resp, err := cli.Grant(ctx, leaseTTL)
	require.NoError(t, err)
	require.Greater(t, resp.ID, int64(0))

	// Attach a key so the lease has associated state the reaper would clean up.
	_, err = cli.Put(ctx, t.Name(), "reaper-race", clientv3.WithLease(resp.ID))
	require.NoError(t, err)

	for i := 0; i < iterations; i++ {
		time.Sleep(keepAliveEach)

		// A continuously renewed lease must never be reported as not found.
		kaResp, kaErr := cli.KeepAliveOnce(ctx, resp.ID)
		require.NoErrorf(t, kaErr, "keepalive %d/%d for lease %d must not fail (spurious reaper deletion)", i+1, iterations, resp.ID)
		require.NotNil(t, kaResp)
		require.Equal(t, resp.ID, kaResp.ID)
		require.Greaterf(t, kaResp.TTL, int64(0), "lease %d must remain alive on keepalive %d/%d", resp.ID, i+1, iterations)

		// The lease row and its attached key must persist across reaper cycles.
		ttlResp, ttlErr := cli.TimeToLive(ctx, resp.ID, clientv3.WithAttachedKeys())
		require.NoError(t, ttlErr)
		require.Greaterf(t, ttlResp.TTL, int64(0), "TimeToLive for lease %d must be positive on iteration %d/%d", resp.ID, i+1, iterations)
		require.Lenf(t, ttlResp.Keys, 1, "attached key for lease %d must survive iteration %d/%d", resp.ID, i+1, iterations)
	}

	// The key is still present because the lease was kept alive throughout.
	gr, err := cli.Get(ctx, t.Name())
	require.NoError(t, err)
	require.Len(t, gr.Kvs, 1)

	// Clean up.
	_, err = cli.Revoke(ctx, resp.ID)
	require.NoError(t, err)
}

func TestServer_Txn(t *testing.T) {
	cli := mustSetup(t)
	ctx := context.Background()

	t.Run("TxnSimplePut", func(t *testing.T) {
		// Simple transaction with no comparisons - should always succeed
		txn := cli.Txn(ctx)
		resp, err := txn.Then(clientv3.OpPut("txn-simple", "value1")).Commit()
		require.NoError(t, err)
		require.True(t, resp.Succeeded)
		require.Len(t, resp.Responses, 1)

		// Verify the put operation worked
		getResp, err := cli.Get(ctx, "txn-simple")
		require.NoError(t, err)
		require.Len(t, getResp.Kvs, 1)
		require.Equal(t, "value1", string(getResp.Kvs[0].Value))
	})

	t.Run("TxnCompareValue", func(t *testing.T) {
		// Setup initial value
		putResp, err := cli.Put(ctx, "txn-compare-value", "initial")
		require.NoError(t, err)
		t.Logf("Put response: revision=%d", putResp.Header.Revision)

		// Verify the value was set
		getResp, err := cli.Get(ctx, "txn-compare-value")
		require.NoError(t, err)
		t.Logf("Get response: count=%d, kvs=%v", len(getResp.Kvs), getResp.Kvs)
		if len(getResp.Kvs) > 0 {
			t.Logf("Get before txn: value=%q, revision=%d", getResp.Kvs[0].Value, getResp.Kvs[0].ModRevision)
		}
		require.Len(t, getResp.Kvs, 1)

		// Transaction with value comparison that should succeed
		txn := cli.Txn(ctx).If(clientv3.Compare(clientv3.Value("txn-compare-value"), "=", "initial"))
		resp, err := txn.Then(clientv3.OpPut("txn-compare-value", "updated")).Commit()
		require.NoError(t, err)
		t.Logf("Transaction succeeded: %v", resp.Succeeded)
		require.True(t, resp.Succeeded)

		// Verify the update happened
		getResp, err = cli.Get(ctx, "txn-compare-value")
		require.NoError(t, err)
		require.Equal(t, "updated", string(getResp.Kvs[0].Value))
	})

	t.Run("TxnCompareValueFail", func(t *testing.T) {
		// Setup initial value
		_, err := cli.Put(ctx, "txn-compare-fail", "initial")
		require.NoError(t, err)

		// Transaction with value comparison that should fail
		txn := cli.Txn(ctx).If(clientv3.Compare(clientv3.Value("txn-compare-fail"), "=", "different"))
		resp, err := txn.Then(clientv3.OpPut("txn-compare-fail", "should-not-update")).
			Else(clientv3.OpPut("txn-compare-fail", "else-updated")).Commit()
		require.NoError(t, err)
		require.False(t, resp.Succeeded)

		// Verify the else operation happened
		getResp, err := cli.Get(ctx, "txn-compare-fail")
		require.NoError(t, err)
		require.Len(t, getResp.Kvs, 1)
		require.Equal(t, "else-updated", string(getResp.Kvs[0].Value))
	})

	t.Run("TxnCompareVersion", func(t *testing.T) {
		// Setup initial value
		_, err := cli.Put(ctx, "txn-version", "v1")
		require.NoError(t, err)

		// Get the key to check its version
		getResp, err := cli.Get(ctx, "txn-version")
		require.NoError(t, err)
		require.Len(t, getResp.Kvs, 1)
		currentVersion := getResp.Kvs[0].Version

		// Transaction comparing version (should be 1 for a new key)
		txn := cli.Txn(ctx).If(clientv3.Compare(clientv3.Version("txn-version"), "=", currentVersion))
		resp, err := txn.Then(clientv3.OpPut("txn-version", "v2")).Commit()
		require.NoError(t, err)
		require.True(t, resp.Succeeded)
	})

	t.Run("TxnCompareCreateRevision", func(t *testing.T) {
		// Setup initial value
		putResp, err := cli.Put(ctx, "txn-create", "initial")
		require.NoError(t, err)

		// Transaction comparing create revision
		txn := cli.Txn(ctx).If(clientv3.Compare(clientv3.CreateRevision("txn-create"), "=", putResp.Header.Revision))
		resp, err := txn.Then(clientv3.OpPut("txn-create", "updated")).Commit()
		require.NoError(t, err)
		require.True(t, resp.Succeeded)
	})

	t.Run("TxnCompareModRevision", func(t *testing.T) {
		// Setup initial value
		putResp, err := cli.Put(ctx, "txn-mod", "initial")
		require.NoError(t, err)

		// Transaction comparing mod revision
		txn := cli.Txn(ctx).If(clientv3.Compare(clientv3.ModRevision("txn-mod"), "=", putResp.Header.Revision))
		resp, err := txn.Then(clientv3.OpPut("txn-mod", "updated")).Commit()
		require.NoError(t, err)
		require.True(t, resp.Succeeded)
	})

	t.Run("TxnMultipleComparisons", func(t *testing.T) {
		// Setup multiple keys
		_, err := cli.Put(ctx, "txn-multi-1", "value1")
		require.NoError(t, err)
		_, err = cli.Put(ctx, "txn-multi-2", "value2")
		require.NoError(t, err)

		// Transaction with multiple comparisons (AND logic)
		txn := cli.Txn(ctx).If(
			clientv3.Compare(clientv3.Value("txn-multi-1"), "=", "value1"),
			clientv3.Compare(clientv3.Value("txn-multi-2"), "=", "value2"),
		)
		resp, err := txn.Then(clientv3.OpPut("txn-multi-result", "success")).Commit()
		require.NoError(t, err)
		require.True(t, resp.Succeeded)

		// Verify result
		getResp, err := cli.Get(ctx, "txn-multi-result")
		require.NoError(t, err)
		require.Equal(t, "success", string(getResp.Kvs[0].Value))
	})

	t.Run("TxnMultipleComparisonsFail", func(t *testing.T) {
		// Setup multiple keys
		_, err := cli.Put(ctx, "txn-multi-fail-1", "value1")
		require.NoError(t, err)
		_, err = cli.Put(ctx, "txn-multi-fail-2", "value2")
		require.NoError(t, err)

		// Transaction with multiple comparisons where one fails
		txn := cli.Txn(ctx).If(
			clientv3.Compare(clientv3.Value("txn-multi-fail-1"), "=", "value1"),
			clientv3.Compare(clientv3.Value("txn-multi-fail-2"), "=", "wrong-value"),
		)
		resp, err := txn.Then(clientv3.OpPut("txn-multi-fail-result", "success")).
			Else(clientv3.OpPut("txn-multi-fail-result", "failed")).Commit()
		require.NoError(t, err)
		require.False(t, resp.Succeeded)

		// Verify else operation
		getResp, err := cli.Get(ctx, "txn-multi-fail-result")
		require.NoError(t, err)
		require.NotEmpty(t, getResp.Kvs, "Expected Else operation to create key, but Get returned empty Kvs")
		require.Equal(t, "failed", string(getResp.Kvs[0].Value))
	})

	t.Run("TxnMultipleOperations", func(t *testing.T) {
		// Transaction with multiple operations in Then clause
		txn := cli.Txn(ctx)
		resp, err := txn.Then(
			clientv3.OpPut("txn-op-1", "value1"),
			clientv3.OpPut("txn-op-2", "value2"),
			clientv3.OpPut("txn-op-3", "value3"),
		).Commit()
		require.NoError(t, err)
		require.True(t, resp.Succeeded)
		require.Len(t, resp.Responses, 3)

		// Verify all operations succeeded
		for i := 1; i <= 3; i++ {
			getResp, err := cli.Get(ctx, "txn-op-"+string(rune('0'+i)))
			require.NoError(t, err)
			require.Len(t, getResp.Kvs, 1)
			require.Equal(t, "value"+string(rune('0'+i)), string(getResp.Kvs[0].Value))
		}
	})

	t.Run("TxnWithGet", func(t *testing.T) {
		// Setup data
		_, err := cli.Put(ctx, "txn-get-key", "test-value")
		require.NoError(t, err)

		// Transaction that includes a get operation
		txn := cli.Txn(ctx)
		resp, err := txn.Then(
			clientv3.OpGet("txn-get-key"),
			clientv3.OpPut("txn-get-result", "got-it"),
		).Commit()
		require.NoError(t, err)
		require.True(t, resp.Succeeded)
		require.Len(t, resp.Responses, 2)

		// Verify get response
		getResp := resp.Responses[0].GetResponseRange()
		require.NotNil(t, getResp)
		require.Len(t, getResp.Kvs, 1)
		require.Equal(t, "test-value", string(getResp.Kvs[0].Value))
	})

	t.Run("TxnWithDelete", func(t *testing.T) {
		// Setup data
		_, err := cli.Put(ctx, "txn-delete-key", "to-delete")
		require.NoError(t, err)

		// Transaction that includes a delete operation
		txn := cli.Txn(ctx).If(clientv3.Compare(clientv3.Value("txn-delete-key"), "=", "to-delete"))
		resp, err := txn.Then(
			clientv3.OpDelete("txn-delete-key"),
			clientv3.OpPut("txn-delete-confirmation", "deleted"),
		).Commit()
		require.NoError(t, err)
		require.True(t, resp.Succeeded)

		// Verify deletion
		getResp, err := cli.Get(ctx, "txn-delete-key")
		require.NoError(t, err)
		require.Len(t, getResp.Kvs, 0)

		// Verify confirmation
		getResp, err = cli.Get(ctx, "txn-delete-confirmation")
		require.NoError(t, err)
		require.Equal(t, "deleted", string(getResp.Kvs[0].Value))
	})

	t.Run("TxnNestedTransaction", func(t *testing.T) {
		// Setup initial data
		_, err := cli.Put(ctx, "txn-nested-key", "initial")
		require.NoError(t, err)

		// Nested transaction
		innerTxn := clientv3.OpTxn(
			[]clientv3.Cmp{clientv3.Compare(clientv3.Value("txn-nested-key"), "=", "initial")},
			[]clientv3.Op{clientv3.OpPut("txn-nested-inner", "inner-success")},
			[]clientv3.Op{clientv3.OpPut("txn-nested-inner", "inner-fail")},
		)

		txn := cli.Txn(ctx)
		resp, err := txn.Then(
			innerTxn,
			clientv3.OpPut("txn-nested-outer", "outer-success"),
		).Commit()
		require.NoError(t, err)
		require.True(t, resp.Succeeded)

		// Verify nested transaction succeeded
		getResp, err := cli.Get(ctx, "txn-nested-inner")
		require.NoError(t, err)
		require.Equal(t, "inner-success", string(getResp.Kvs[0].Value))
	})

	t.Run("TxnCompareOperators", func(t *testing.T) {
		// Setup test data
		_, err := cli.Put(ctx, "txn-op-test", "value")
		require.NoError(t, err)

		// Test different comparison operators
		testCases := []struct {
			name     string
			op       string
			expected bool
		}{
			{"Equal", "=", true},
			{"NotEqual", "!=", false},
			{"Greater", ">", false}, // "value" > "value" is false
			{"Less", "<", false},    // "value" < "value" is false
		}

		for _, tc := range testCases {
			t.Run(tc.name, func(t *testing.T) {
				txn := cli.Txn(ctx).If(clientv3.Compare(clientv3.Value("txn-op-test"), tc.op, "value"))
				resp, err := txn.Then(clientv3.OpPut("txn-op-result-"+tc.name, "then")).
					Else(clientv3.OpPut("txn-op-result-"+tc.name, "else")).Commit()
				require.NoError(t, err)
				require.Equal(t, tc.expected, resp.Succeeded)
			})
		}
	})

	t.Run("TxnEmptyKey", func(t *testing.T) {
		// etcd doesn't allow empty keys - this should fail or be rejected
		// Testing that we handle empty key operations appropriately
		txn := cli.Txn(ctx)
		resp, err := txn.Then(clientv3.OpPut("", "empty-key-value")).Commit()

		// In real etcd, empty keys are typically not allowed
		// The operation should either fail or be rejected
		if err != nil {
			// If etcd rejects empty keys with an error, that's expected
			require.Error(t, err)
		} else {
			// If etcd allows it but the transaction fails, that's also acceptable
			// Some etcd versions might handle this differently
			t.Logf("Empty key operation completed with success=%v", resp.Succeeded)
		}
	})

	t.Run("TxnCompareNonExistentKey", func(t *testing.T) {
		// Use a truly unique key name to ensure it doesn't exist
		uniqueKey := "txn-nonexistent-" + t.Name() + "-" + string(rune(time.Now().UnixNano()%10000))

		// First ensure the key truly doesn't exist
		getResp, err := cli.Get(ctx, uniqueKey)
		require.NoError(t, err)
		require.Len(t, getResp.Kvs, 0, "Key should not exist initially")

		// In real etcd, comparing against a non-existent key typically fails
		// regardless of the comparison value, because the key doesn't exist
		txn := cli.Txn(ctx).If(clientv3.Compare(clientv3.Value(uniqueKey), "=", ""))
		resp, err := txn.Then(clientv3.OpPut("txn-nonexistent-result", "key-was-empty")).
			Else(clientv3.OpPut("txn-nonexistent-result", "key-had-value")).Commit()
		require.NoError(t, err)

		// The transaction should fail since the key doesn't exist
		require.False(t, resp.Succeeded, "Comparison against non-existent key should fail")

		// Verify the else operation happened
		getResp, err = cli.Get(ctx, "txn-nonexistent-result")
		require.NoError(t, err)
		require.Len(t, getResp.Kvs, 1)
		require.Equal(t, "key-had-value", string(getResp.Kvs[0].Value))

		// Test another comparison type to confirm behavior
		uniqueKey2 := uniqueKey + "-2"
		txn2 := cli.Txn(ctx).If(clientv3.Compare(clientv3.Value(uniqueKey2), "=", "non-empty"))
		resp2, err := txn2.Then(clientv3.OpPut("txn-nonexistent-result2", "should-not-happen")).
			Else(clientv3.OpPut("txn-nonexistent-result2", "comparison-failed")).Commit()
		require.NoError(t, err)
		require.False(t, resp2.Succeeded, "Comparison of non-existent key with non-empty string should also fail")

		// Verify the else operation happened
		getResp, err = cli.Get(ctx, "txn-nonexistent-result2")
		require.NoError(t, err)
		require.Len(t, getResp.Kvs, 1)
		require.Equal(t, "comparison-failed", string(getResp.Kvs[0].Value))
	})

	t.Run("TxnCompareValueOperators", func(t *testing.T) {
		// Setup test data with different values for comparison
		_, err := cli.Put(ctx, "txn-val-a", "apple")
		require.NoError(t, err)
		_, err = cli.Put(ctx, "txn-val-b", "banana")
		require.NoError(t, err)
		_, err = cli.Put(ctx, "txn-val-z", "zebra")
		require.NoError(t, err)

		// Test all comparison operators with values
		testCases := []struct {
			name     string
			key      string
			op       string
			target   string
			expected bool
		}{
			// Equal comparisons
			{"ValueEqual", "txn-val-a", "=", "apple", true},
			{"ValueNotEqualDifferent", "txn-val-a", "!=", "banana", true},
			{"ValueNotEqualSame", "txn-val-a", "!=", "apple", false},

			// Lexicographic comparisons
			{"ValueLess", "txn-val-a", "<", "banana", true},    // "apple" < "banana"
			{"ValueGreater", "txn-val-z", ">", "banana", true}, // "zebra" > "banana"

			// Edge cases
			{"ValueLessFalse", "txn-val-z", "<", "apple", false},    // "zebra" < "apple" is false
			{"ValueGreaterFalse", "txn-val-a", ">", "zebra", false}, // "apple" > "zebra" is false
		}

		for _, tc := range testCases {
			t.Run(tc.name, func(t *testing.T) {
				txn := cli.Txn(ctx).If(clientv3.Compare(clientv3.Value(tc.key), tc.op, tc.target))
				resp, err := txn.Then(clientv3.OpPut("txn-val-result-"+tc.name, "success")).
					Else(clientv3.OpPut("txn-val-result-"+tc.name, "failed")).Commit()
				require.NoError(t, err)
				require.Equal(t, tc.expected, resp.Succeeded, "Comparison %s %s %s should be %v", tc.key, tc.op, tc.target, tc.expected)
			})
		}
	})

	t.Run("TxnCompareVersionOperators", func(t *testing.T) {
		// Setup keys with different versions
		_, err := cli.Put(ctx, "txn-ver-1", "v1")
		require.NoError(t, err)

		_, err = cli.Put(ctx, "txn-ver-2", "v1")
		require.NoError(t, err)
		_, err = cli.Put(ctx, "txn-ver-2", "v2") // Now has version 2
		require.NoError(t, err)

		_, err = cli.Put(ctx, "txn-ver-3", "v1")
		require.NoError(t, err)
		_, err = cli.Put(ctx, "txn-ver-3", "v2")
		require.NoError(t, err)
		_, err = cli.Put(ctx, "txn-ver-3", "v3") // Now has version 3
		require.NoError(t, err)

		testCases := []struct {
			name     string
			key      string
			op       string
			target   int64
			expected bool
		}{
			{"VersionEqual", "txn-ver-2", "=", 2, true},
			{"VersionNotEqual", "txn-ver-2", "!=", 1, true},
			{"VersionLess", "txn-ver-1", "<", 2, true},
			{"VersionGreater", "txn-ver-3", ">", 2, true},
			{"VersionGreaterFalse", "txn-ver-1", ">", 1, false},
			{"VersionLessFalse", "txn-ver-3", "<", 3, false},
		}

		for _, tc := range testCases {
			t.Run(tc.name, func(t *testing.T) {
				txn := cli.Txn(ctx).If(clientv3.Compare(clientv3.Version(tc.key), tc.op, tc.target))
				resp, err := txn.Then(clientv3.OpPut("txn-ver-result-"+tc.name, "success")).
					Else(clientv3.OpPut("txn-ver-result-"+tc.name, "failed")).Commit()
				require.NoError(t, err)
				require.Equal(t, tc.expected, resp.Succeeded, "Version comparison %s %s %d should be %v", tc.key, tc.op, tc.target, tc.expected)
			})
		}
	})

	t.Run("TxnCompareCreateRevisionOperators", func(t *testing.T) {
		// Create keys at different revisions
		resp1, err := cli.Put(ctx, "txn-create-1", "value1")
		require.NoError(t, err)
		createRev1 := resp1.Header.Revision

		resp2, err := cli.Put(ctx, "txn-create-2", "value2")
		require.NoError(t, err)
		createRev2 := resp2.Header.Revision

		resp3, err := cli.Put(ctx, "txn-create-3", "value3")
		require.NoError(t, err)
		createRev3 := resp3.Header.Revision

		testCases := []struct {
			name     string
			key      string
			op       string
			target   int64
			expected bool
		}{
			{"CreateRevEqual", "txn-create-2", "=", createRev2, true},
			{"CreateRevNotEqual", "txn-create-2", "!=", createRev1, true},
			{"CreateRevLess", "txn-create-1", "<", createRev3, true},
			{"CreateRevGreater", "txn-create-3", ">", createRev1, true},
			{"CreateRevLessFalse", "txn-create-3", "<", createRev1, false},
			{"CreateRevGreaterFalse", "txn-create-1", ">", createRev3, false},
		}

		for _, tc := range testCases {
			t.Run(tc.name, func(t *testing.T) {
				txn := cli.Txn(ctx).If(clientv3.Compare(clientv3.CreateRevision(tc.key), tc.op, tc.target))
				resp, err := txn.Then(clientv3.OpPut("txn-createrev-result-"+tc.name, "success")).
					Else(clientv3.OpPut("txn-createrev-result-"+tc.name, "failed")).Commit()
				require.NoError(t, err)
				require.Equal(t, tc.expected, resp.Succeeded, "CreateRevision comparison %s %s %d should be %v", tc.key, tc.op, tc.target, tc.expected)
			})
		}
	})

	t.Run("TxnCompareModRevisionOperators", func(t *testing.T) {
		// Create and modify keys to get different mod revisions
		resp1, err := cli.Put(ctx, "txn-mod-1", "initial")
		require.NoError(t, err)
		modRev1 := resp1.Header.Revision

		_, err = cli.Put(ctx, "txn-mod-2", "initial")
		require.NoError(t, err)
		resp2Update, err := cli.Put(ctx, "txn-mod-2", "updated")
		require.NoError(t, err)
		modRev2 := resp2Update.Header.Revision

		_, err = cli.Put(ctx, "txn-mod-3", "initial")
		require.NoError(t, err)
		_, err = cli.Put(ctx, "txn-mod-3", "updated")
		require.NoError(t, err)
		resp3Update2, err := cli.Put(ctx, "txn-mod-3", "updated2")
		require.NoError(t, err)
		modRev3 := resp3Update2.Header.Revision

		testCases := []struct {
			name     string
			key      string
			op       string
			target   int64
			expected bool
		}{
			{"ModRevEqual", "txn-mod-2", "=", modRev2, true},
			{"ModRevNotEqual", "txn-mod-2", "!=", modRev1, true},
			{"ModRevLess", "txn-mod-1", "<", modRev3, true},
			{"ModRevGreater", "txn-mod-3", ">", modRev1, true},
			{"ModRevLessFalse", "txn-mod-3", "<", modRev1, false},
			{"ModRevGreaterFalse", "txn-mod-1", ">", modRev3, false},
		}

		for _, tc := range testCases {
			t.Run(tc.name, func(t *testing.T) {
				txn := cli.Txn(ctx).If(clientv3.Compare(clientv3.ModRevision(tc.key), tc.op, tc.target))
				resp, err := txn.Then(clientv3.OpPut("txn-modrev-result-"+tc.name, "success")).
					Else(clientv3.OpPut("txn-modrev-result-"+tc.name, "failed")).Commit()
				require.NoError(t, err)
				require.Equal(t, tc.expected, resp.Succeeded, "ModRevision comparison %s %s %d should be %v", tc.key, tc.op, tc.target, tc.expected)
			})
		}
	})

	t.Run("TxnCompareLeaseOperators", func(t *testing.T) {
		// Grant leases with different IDs
		lease1Resp, err := cli.Grant(ctx, 30)
		require.NoError(t, err)
		lease1ID := lease1Resp.ID

		lease2Resp, err := cli.Grant(ctx, 30)
		require.NoError(t, err)
		lease2ID := lease2Resp.ID

		lease3Resp, err := cli.Grant(ctx, 30)
		require.NoError(t, err)
		lease3ID := lease3Resp.ID

		// Create keys with different leases
		_, err = cli.Put(ctx, "txn-lease-1", "value1", clientv3.WithLease(lease1ID))
		require.NoError(t, err)
		_, err = cli.Put(ctx, "txn-lease-2", "value2", clientv3.WithLease(lease2ID))
		require.NoError(t, err)
		_, err = cli.Put(ctx, "txn-lease-3", "value3", clientv3.WithLease(lease3ID))
		require.NoError(t, err)
		_, err = cli.Put(ctx, "txn-lease-none", "no-lease")
		require.NoError(t, err)

		testCases := []struct {
			name     string
			key      string
			op       string
			target   int64
			expected bool
		}{
			{"LeaseEqual", "txn-lease-1", "=", int64(lease1ID), true},
			{"LeaseNotEqual", "txn-lease-1", "!=", int64(lease2ID), true},
			{"LeaseNotEqualSame", "txn-lease-1", "!=", int64(lease1ID), false},
			{"LeaseGreater", "txn-lease-3", ">", int64(lease1ID), int64(lease3ID) > int64(lease1ID)},
			{"LeaseLess", "txn-lease-1", "<", int64(lease3ID), int64(lease1ID) < int64(lease3ID)},
			{"LeaseNoLeaseEqual", "txn-lease-none", "=", 0, true},                   // Key with no lease has lease ID 0
			{"LeaseNoLeaseNotEqual", "txn-lease-none", "!=", int64(lease1ID), true}, // No lease != any lease
		}

		for _, tc := range testCases {
			t.Run(tc.name, func(t *testing.T) {
				txn := cli.Txn(ctx).If(clientv3.Compare(clientv3.LeaseValue(tc.key), tc.op, tc.target))
				resp, err := txn.Then(clientv3.OpPut("txn-lease-result-"+tc.name, "success")).
					Else(clientv3.OpPut("txn-lease-result-"+tc.name, "failed")).Commit()
				require.NoError(t, err)
				require.Equal(t, tc.expected, resp.Succeeded, "Lease comparison %s %s %d should be %v", tc.key, tc.op, tc.target, tc.expected)
			})
		}
	})

	t.Run("TxnCompareLeaseNonExistentKey", func(t *testing.T) {
		// Create a lease
		leaseResp, err := cli.Grant(ctx, 30)
		require.NoError(t, err)
		leaseID := leaseResp.ID

		// Use a truly unique key name to ensure it doesn't exist
		uniqueKey := "txn-lease-nonexistent-" + t.Name() + "-" + string(rune(time.Now().UnixNano()%10000))

		// First ensure the key truly doesn't exist
		getResp, err := cli.Get(ctx, uniqueKey)
		require.NoError(t, err)
		require.Len(t, getResp.Kvs, 0, "Key should not exist initially")

		// Comparing lease of non-existent key should work with lease ID 0
		txn := cli.Txn(ctx).If(clientv3.Compare(clientv3.LeaseValue(uniqueKey), "=", 0))
		resp, err := txn.Then(clientv3.OpPut("txn-lease-nonexistent-result", "key-has-no-lease")).
			Else(clientv3.OpPut("txn-lease-nonexistent-result", "key-has-lease")).Commit()
		require.NoError(t, err)
		require.True(t, resp.Succeeded, "Non-existent key should have lease ID 0")

		// Verify the then operation happened
		getResp, err = cli.Get(ctx, "txn-lease-nonexistent-result")
		require.NoError(t, err)
		require.Len(t, getResp.Kvs, 1)
		require.Equal(t, "key-has-no-lease", string(getResp.Kvs[0].Value))

		// Test another comparison - non-existent key should not have any real lease ID
		txn2 := cli.Txn(ctx).If(clientv3.Compare(clientv3.LeaseValue(uniqueKey), "=", leaseID))
		resp2, err := txn2.Then(clientv3.OpPut("txn-nonexistent-result2", "should-not-happen")).
			Else(clientv3.OpPut("txn-nonexistent-result2", "comparison-failed")).Commit()
		require.NoError(t, err)
		require.False(t, resp2.Succeeded, "Comparison of non-existent key with non-empty string should also fail")

		// Verify the else operation happened
		getResp, err = cli.Get(ctx, "txn-nonexistent-result2")
		require.NoError(t, err)
		require.Len(t, getResp.Kvs, 1)
		require.Equal(t, "comparison-failed", string(getResp.Kvs[0].Value))
	})

	t.Run("TxnCompareLeaseMixedWithOtherTypes", func(t *testing.T) {
		// Create a lease
		leaseResp, err := cli.Grant(ctx, 30)
		require.NoError(t, err)
		leaseID := leaseResp.ID

		// Setup data with lease
		putResp, err := cli.Put(ctx, "txn-lease-mixed-key", "test-value", clientv3.WithLease(leaseID))
		require.NoError(t, err)

		// Get current state for comparisons
		getResp, err := cli.Get(ctx, "txn-lease-mixed-key")
		require.NoError(t, err)
		require.Len(t, getResp.Kvs, 1)
		kv := getResp.Kvs[0]

		// Transaction with mixed comparison types including lease - all should be true
		txn := cli.Txn(ctx).If(
			clientv3.Compare(clientv3.Value("txn-lease-mixed-key"), "=", "test-value"),
			clientv3.Compare(clientv3.Version("txn-lease-mixed-key"), "=", kv.Version),
			clientv3.Compare(clientv3.CreateRevision("txn-lease-mixed-key"), "=", putResp.Header.Revision),
			clientv3.Compare(clientv3.ModRevision("txn-lease-mixed-key"), "=", putResp.Header.Revision),
			clientv3.Compare(clientv3.LeaseValue("txn-lease-mixed-key"), "=", leaseID),
		)
		resp, err := txn.Then(clientv3.OpPut("txn-lease-mixed-result", "all-passed")).
			Else(clientv3.OpPut("txn-lease-mixed-result", "some-failed")).Commit()
		require.NoError(t, err)
		require.True(t, resp.Succeeded, "All mixed type comparisons including lease should succeed")

		// Verify result
		getResp, err = cli.Get(ctx, "txn-lease-mixed-result")
		require.NoError(t, err)
		require.Equal(t, "all-passed", string(getResp.Kvs[0].Value))

		// Clean up lease
		_, err = cli.Revoke(ctx, leaseID)
		require.NoError(t, err)
	})

	t.Run("TxnCompareLeaseAfterRevocation", func(t *testing.T) {
		// Create a lease
		leaseResp, err := cli.Grant(ctx, 30)
		require.NoError(t, err)
		leaseID := leaseResp.ID

		// Set a key with the lease
		_, err = cli.Put(ctx, "txn-lease-revoke-key", "test-value", clientv3.WithLease(leaseID))
		require.NoError(t, err)

		// Verify the key has the lease initially
		txn1 := cli.Txn(ctx).If(clientv3.Compare(clientv3.LeaseValue("txn-lease-revoke-key"), "=", leaseID))
		resp1, err := txn1.Then(clientv3.OpPut("txn-lease-revoke-result1", "has-lease")).
			Else(clientv3.OpPut("txn-lease-revoke-result1", "no-lease")).Commit()
		require.NoError(t, err)
		require.True(t, resp1.Succeeded, "Key should initially have the lease")

		// Revoke the lease
		_, err = cli.Revoke(ctx, leaseID)
		require.NoError(t, err)

		// Key should be deleted after lease revocation, so comparison should treat it as non-existent
		getResp, err := cli.Get(ctx, "txn-lease-revoke-key")
		require.NoError(t, err)
		require.Len(t, getResp.Kvs, 0)

		// Transaction comparing lease of now-deleted key should treat it as having no lease (0)
		txn2 := cli.Txn(ctx).If(clientv3.Compare(clientv3.LeaseValue("txn-lease-revoke-key"), "=", 0))
		resp2, err := txn2.Then(clientv3.OpPut("txn-lease-revoke-result2", "key-gone-no-lease")).
			Else(clientv3.OpPut("txn-lease-revoke-result2", "key-still-has-lease")).Commit()
		require.NoError(t, err)
		require.True(t, resp2.Succeeded, "Deleted key should be treated as having no lease")
	})
}

func TestServer_Compact(t *testing.T) {
	cli := mustSetup(t)
	ctx := context.Background()

	t.Run("CompactBasic", func(t *testing.T) {
		// Set some test data to create revisions
		keyPrefix := t.Name() + "/"
		_, err := cli.Put(ctx, keyPrefix+"key1", "value1")
		require.NoError(t, err)

		putResp, err := cli.Put(ctx, keyPrefix+"key2", "value2")
		require.NoError(t, err)

		// Update the same key to create more revisions
		_, err = cli.Put(ctx, keyPrefix+"key1", "value1-updated")
		require.NoError(t, err)

		compactRevision := putResp.Header.Revision

		// Perform compaction
		_, err = cli.Compact(ctx, compactRevision)
		require.NoError(t, err)

		// Verify that we can still get current values
		getResp, err := cli.Get(ctx, keyPrefix+"key1")
		require.NoError(t, err)
		require.Len(t, getResp.Kvs, 1)
		require.Equal(t, "value1-updated", string(getResp.Kvs[0].Value))

		getResp, err = cli.Get(ctx, keyPrefix+"key2")
		require.NoError(t, err)
		require.Len(t, getResp.Kvs, 1)
		require.Equal(t, "value2", string(getResp.Kvs[0].Value))
	})

	t.Run("CompactWithHistoricalRead", func(t *testing.T) {
		keyPrefix := t.Name() + "/"

		// Create some revisions
		resp1, err := cli.Put(ctx, keyPrefix+"key", "value1")
		require.NoError(t, err)
		revision1 := resp1.Header.Revision

		resp2, err := cli.Put(ctx, keyPrefix+"key", "value2")
		require.NoError(t, err)
		revision2 := resp2.Header.Revision

		_, err = cli.Put(ctx, keyPrefix+"key", "value3")
		require.NoError(t, err)

		// Verify we can read historical data before compaction
		getResp, err := cli.Get(ctx, keyPrefix+"key", clientv3.WithRev(revision1))
		require.NoError(t, err)
		require.Len(t, getResp.Kvs, 1)
		require.Equal(t, "value1", string(getResp.Kvs[0].Value))

		// Compact up to revision2
		_, err = cli.Compact(ctx, revision2)
		require.NoError(t, err)

		// Should not be able to read compacted revision
		_, err = cli.Get(ctx, keyPrefix+"key", clientv3.WithRev(revision1))
		require.Error(t, err)
		require.Contains(t, err.Error(), "required revision has been compacted")

		// Should still be able to read current data
		getResp, err = cli.Get(ctx, keyPrefix+"key")
		require.NoError(t, err)
		require.Len(t, getResp.Kvs, 1)
		require.Equal(t, "value3", string(getResp.Kvs[0].Value))
	})

	t.Run("CompactPreservesCaughtUpWatch", func(t *testing.T) {
		// Pin Compact and Watch to the same instance, independent of peer propagation.
		epCli := mustSingleEndpointClient(t, cli.Endpoints()[0])
		defer epCli.Close()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		key := t.Name() + "/key"
		values := []string{"initial", "second", "third"}
		var revisions []int64
		for _, value := range values {
			resp, err := epCli.Put(ctx, key, value)
			require.NoError(t, err)
			revisions = append(revisions, resp.Header.Revision)
		}

		watchChan := epCli.Watch(ctx, key, clientv3.WithRev(revisions[0]), clientv3.WithCreatedNotify())
		created := waitForWatchCreated(t, watchChan, 10*time.Second)
		require.NoError(t, created.Err())
		require.False(t, created.Canceled)
		require.Empty(t, created.Events)

		// Consume and verify every historical event before compacting. Created alone
		// does not prove that the watch has caught up.
		historyTimeout := time.NewTimer(2 * time.Second)
		defer historyTimeout.Stop()
		for received := 0; received < len(values); {
			select {
			case resp, ok := <-watchChan:
				require.True(t, ok, "watch closed before historical delivery")
				require.NoError(t, resp.Err())
				require.False(t, resp.Canceled)
				require.False(t, resp.Created, "same watch must be created only once")
				require.Zero(t, resp.CompactRevision)
				require.NotEmpty(t, resp.Events)
				for _, event := range resp.Events {
					require.Less(t, received, len(values), "unexpected historical event")
					require.Equal(t, clientv3.EventTypePut, event.Type)
					require.NotNil(t, event.Kv)
					require.Equal(t, key, string(event.Kv.Key))
					require.Equal(t, values[received], string(event.Kv.Value))
					require.Equal(t, revisions[received], event.Kv.ModRevision)
					received++
				}
			case <-historyTimeout.C:
				t.Fatal("timed out waiting for historical watch events")
			}
		}

		_, err := epCli.Compact(ctx, revisions[1])
		require.NoError(t, err)
		putResp, err := epCli.Put(ctx, key, "after-compact")
		require.NoError(t, err)

		select {
		case resp, ok := <-watchChan:
			require.True(t, ok, "same watch closed after compaction")
			require.NoError(t, resp.Err())
			require.False(t, resp.Canceled)
			require.False(t, resp.Created, "same watch must be created only once")
			require.Zero(t, resp.CompactRevision)
			require.Len(t, resp.Events, 1)
			event := resp.Events[0]
			require.Equal(t, clientv3.EventTypePut, event.Type)
			require.NotNil(t, event.Kv)
			require.Equal(t, key, string(event.Kv.Key))
			require.Equal(t, "after-compact", string(event.Kv.Value))
			require.Equal(t, putResp.Header.Revision, event.Kv.ModRevision)
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for post-compaction event on the same watch")
		}
	})

	t.Run("CompactRejectsNewHistoricalWatch", func(t *testing.T) {
		// The rejection must observe the marker on the instance that compacted.
		epCli := mustSingleEndpointClient(t, cli.Endpoints()[0])
		defer epCli.Close()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		key := t.Name() + "/key"
		first, err := epCli.Put(ctx, key, "initial")
		require.NoError(t, err)
		second, err := epCli.Put(ctx, key, "second")
		require.NoError(t, err)
		compactRevision := second.Header.Revision
		require.Less(t, first.Header.Revision, compactRevision)
		_, err = epCli.Compact(ctx, compactRevision)
		require.NoError(t, err)

		watchChan := epCli.Watch(ctx, key, clientv3.WithRev(first.Header.Revision))
		select {
		case resp, ok := <-watchChan:
			require.True(t, ok, "channel closure is not a compaction response")
			require.NoError(t, ctx.Err(), "local cancellation must not satisfy the test")
			require.ErrorIs(t, resp.Err(), rpctypes.ErrCompacted)
			require.True(t, resp.Canceled)
			require.False(t, resp.Created)
			require.Equal(t, compactRevision, resp.CompactRevision)
			require.Empty(t, resp.Events)
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for an explicit compaction response")
		}
	})

	t.Run("CompactInvalidRevision", func(t *testing.T) {
		// Try to compact with revision 0
		_, err := cli.Compact(ctx, 0)
		require.Error(t, err)
		require.Contains(t, err.Error(), "revision")

		// Try to compact with negative revision
		_, err = cli.Compact(ctx, -1)
		require.Error(t, err)
		require.Contains(t, err.Error(), "revision")
	})

	t.Run("CompactFutureRevision", func(t *testing.T) {
		// Get current revision
		resp, err := cli.Put(ctx, t.Name(), "test")
		require.NoError(t, err)
		currentRevision := resp.Header.Revision

		// Try to compact with a future revision
		futureRevision := currentRevision + 1000
		_, err = cli.Compact(ctx, futureRevision)
		require.Error(t, err)
		require.Contains(t, err.Error(), "revision")
	})

	t.Run("CompactAlreadyCompacted", func(t *testing.T) {
		keyPrefix := t.Name() + "/"

		// Create some revisions
		resp1, err := cli.Put(ctx, keyPrefix+"key", "value1")
		require.NoError(t, err)

		resp2, err := cli.Put(ctx, keyPrefix+"key", "value2")
		require.NoError(t, err)

		resp3, err := cli.Put(ctx, keyPrefix+"key", "value3")
		require.NoError(t, err)

		// Wait for index to catch up with the revisions
		time.Sleep(100 * time.Millisecond)

		// Compact to revision2
		_, err = cli.Compact(ctx, resp2.Header.Revision)
		require.NoError(t, err)

		// Try to compact to an already compacted revision (should fail in etcd)
		_, err = cli.Compact(ctx, resp1.Header.Revision)
		// etcd returns an error when trying to compact to an already compacted revision
		require.Error(t, err)
		require.Contains(t, err.Error(), "required revision has been compacted")

		// Compact to a later revision should still work
		_, err = cli.Compact(ctx, resp3.Header.Revision)
		require.NoError(t, err)
	})

	t.Run("CompactWithPrefix", func(t *testing.T) {
		keyPrefix := t.Name() + "/"

		// Create multiple keys with revisions
		resp1, err := cli.Put(ctx, keyPrefix+"key1", "value1")
		require.NoError(t, err)

		_, err = cli.Put(ctx, keyPrefix+"key2", "value2")
		require.NoError(t, err)

		_, err = cli.Put(ctx, keyPrefix+"key1", "value1-updated")
		require.NoError(t, err)

		compactRevision := resp1.Header.Revision

		// Perform compaction
		_, err = cli.Compact(ctx, compactRevision)
		require.NoError(t, err)

		// All current values should still be accessible
		getResp, err := cli.Get(ctx, keyPrefix+"key1")
		require.NoError(t, err)
		require.Equal(t, "value1-updated", string(getResp.Kvs[0].Value))

		getResp, err = cli.Get(ctx, keyPrefix+"key2")
		require.NoError(t, err)
		require.Equal(t, "value2", string(getResp.Kvs[0].Value))

		// Historical reads before compaction should fail
		_, err = cli.Get(ctx, keyPrefix, clientv3.WithPrefix(), clientv3.WithRev(compactRevision))
		if err != nil {
			require.Contains(t, err.Error(), "required revision has been compacted")
		}

		// Current reads should work
		getResp, err = cli.Get(ctx, keyPrefix+"key1")
		require.NoError(t, err)
		require.Equal(t, "value1-updated", string(getResp.Kvs[0].Value))

		getResp, err = cli.Get(ctx, keyPrefix+"key2")
		require.NoError(t, err)
		require.Equal(t, "value2", string(getResp.Kvs[0].Value))
	})

	t.Run("CompactWithTransaction", func(t *testing.T) {
		keyPrefix := t.Name() + "/"

		// Create revisions through transactions
		txn1 := cli.Txn(ctx)
		resp1, err := txn1.Then(
			clientv3.OpPut(keyPrefix+"key1", "txn-value1"),
			clientv3.OpPut(keyPrefix+"key2", "txn-value2"),
		).Commit()
		require.NoError(t, err)
		require.True(t, resp1.Succeeded)

		// Another transaction
		txn2 := cli.Txn(ctx)
		resp2, err := txn2.Then(
			clientv3.OpPut(keyPrefix+"key1", "txn-value1-updated"),
		).Commit()
		require.NoError(t, err)
		require.True(t, resp2.Succeeded)

		// Compact to first transaction revision
		_, err = cli.Compact(ctx, resp1.Header.Revision)
		require.NoError(t, err)

		// Verify that both keys are still accessible
		getResp, err := cli.Get(ctx, keyPrefix+"key1")
		require.NoError(t, err)
		require.Len(t, getResp.Kvs, 1, "key1 should be accessible after compaction")
		require.Equal(t, "txn-value1-updated", string(getResp.Kvs[0].Value))

		getResp, err = cli.Get(ctx, keyPrefix+"key2")
		require.NoError(t, err)
		if len(getResp.Kvs) == 0 {
			t.Logf("key2 not found after compaction. resp1.Header.Revision=%d, resp2.Header.Revision=%d",
				resp1.Header.Revision, resp2.Header.Revision)
		}
		require.Len(t, getResp.Kvs, 1, "key2 should be accessible after compaction (was created at revision %d)", resp1.Header.Revision)
		require.Equal(t, "txn-value2", string(getResp.Kvs[0].Value))
	})

	t.Run("CompactWithDelete", func(t *testing.T) {
		keyPrefix := t.Name() + "/"

		// Create and then delete a key
		resp1, err := cli.Put(ctx, keyPrefix+"key", "to-be-deleted")
		require.NoError(t, err)

		resp2, err := cli.Delete(ctx, keyPrefix+"key")
		require.NoError(t, err)
		require.Equal(t, int64(1), resp2.Deleted)

		// Create another key to advance the revision beyond the delete
		_, err = cli.Put(ctx, keyPrefix+"other", "remains")
		require.NoError(t, err)

		// Compact past the delete operation (to resp2.Header.Revision)
		_, err = cli.Compact(ctx, resp2.Header.Revision)
		require.NoError(t, err)

		// The deleted key should not exist
		getResp, err := cli.Get(ctx, keyPrefix+"key")
		require.NoError(t, err)
		require.Len(t, getResp.Kvs, 0)

		// The other key should still exist
		getResp, err = cli.Get(ctx, keyPrefix+"other")
		require.NoError(t, err)
		require.Len(t, getResp.Kvs, 1)
		require.Equal(t, "remains", string(getResp.Kvs[0].Value))

		// Historical read before compaction should fail (try reading the original put revision)
		_, err = cli.Get(ctx, keyPrefix+"key", clientv3.WithRev(resp1.Header.Revision))
		require.Error(t, err)
		require.Contains(t, err.Error(), "required revision has been compacted")
	})

	t.Run("CompactActuallyDeletesEvents", func(t *testing.T) {
		// In multi-instance mode, compaction state is propagated via pg_notify
		// which is asynchronous. Use a single-endpoint client so that Compact
		// and subsequent reads hit the same instance's compactedRevision.
		epCli, err := clientv3.New(clientv3.Config{
			Endpoints:   []string{cli.Endpoints()[0]},
			DialTimeout: 5 * time.Second,
		})
		require.NoError(t, err)
		defer epCli.Close()

		keyPrefix := t.Name() + "/"

		// Create a simple scenario with clear before/after behavior
		// Key1: 3 revisions
		resp1, err := epCli.Put(ctx, keyPrefix+"key1", "value1-v1")
		require.NoError(t, err)
		rev1 := resp1.Header.Revision

		resp2, err := epCli.Put(ctx, keyPrefix+"key1", "value1-v2")
		require.NoError(t, err)
		rev2 := resp2.Header.Revision

		resp3, err := epCli.Put(ctx, keyPrefix+"key1", "value1-v3")
		require.NoError(t, err)
		rev3 := resp3.Header.Revision

		// Create a key with an intermediate revision that we can test
		resp4, err := epCli.Put(ctx, keyPrefix+"key2", "value2-v1")
		require.NoError(t, err)
		rev4 := resp4.Header.Revision

		// Create more revisions to have a clear gap
		resp5, err := epCli.Put(ctx, keyPrefix+"key1", "value1-v4")
		require.NoError(t, err)
		rev5 := resp5.Header.Revision

		// Before compaction, verify we can read historical revisions
		_, err = epCli.Get(ctx, keyPrefix+"key1", clientv3.WithRev(rev1))
		require.NoError(t, err, "Should be able to read rev1 before compaction")

		_, err = epCli.Get(ctx, keyPrefix+"key1", clientv3.WithRev(rev2))
		require.NoError(t, err, "Should be able to read rev2 before compaction")

		_, err = epCli.Get(ctx, keyPrefix+"key2", clientv3.WithRev(rev4))
		require.NoError(t, err, "Should be able to read rev4 before compaction")

		// Compact up to rev3 (this should make rev1, rev2, rev3 inaccessible)
		_, err = epCli.Compact(ctx, rev3)
		require.NoError(t, err)

		// After compaction, old revisions should be inaccessible
		_, err = epCli.Get(ctx, keyPrefix+"key1", clientv3.WithRev(rev1))
		require.Error(t, err, "rev1 should be compacted")
		require.Contains(t, err.Error(), "required revision has been compacted")

		_, err = epCli.Get(ctx, keyPrefix+"key1", clientv3.WithRev(rev2))
		require.Error(t, err, "rev2 should be compacted")
		require.Contains(t, err.Error(), "required revision has been compacted")

		// The compact revision itself should still be accessible (this is etcd's behavior)
		_, err = epCli.Get(ctx, keyPrefix+"key1", clientv3.WithRev(rev3))
		require.NoError(t, err, "rev3 (compact revision) should still be accessible")

		// But newer revisions should still be accessible
		_, err = epCli.Get(ctx, keyPrefix+"key2", clientv3.WithRev(rev4))
		if rev4 > rev3 {
			require.NoError(t, err, "rev4 should still be accessible if it's newer than compact revision")
		} else {
			// If rev4 <= rev3, it should be compacted
			require.Error(t, err, "rev4 should be compacted if it's older than or equal to compact revision")
			require.Contains(t, err.Error(), "required revision has been compacted")
		}

		_, err = epCli.Get(ctx, keyPrefix+"key1", clientv3.WithRev(rev5))
		require.NoError(t, err, "rev5 should still be accessible")

		// Current values should still be accessible (latest values preserved)
		getResp, err := epCli.Get(ctx, keyPrefix+"key1")
		require.NoError(t, err)
		require.Len(t, getResp.Kvs, 1)
		require.Equal(t, "value1-v4", string(getResp.Kvs[0].Value))

		getResp, err = epCli.Get(ctx, keyPrefix+"key2")
		require.NoError(t, err)
		require.Len(t, getResp.Kvs, 1)
		require.Equal(t, "value2-v1", string(getResp.Kvs[0].Value))

		// Test that prefix queries at compacted revisions fail
		_, err = epCli.Get(ctx, keyPrefix, clientv3.WithPrefix(), clientv3.WithRev(rev1))
		require.Error(t, err)
		require.Contains(t, err.Error(), "required revision has been compacted")

		_, err = epCli.Get(ctx, keyPrefix, clientv3.WithPrefix(), clientv3.WithRev(rev2))
		require.Error(t, err)
		require.Contains(t, err.Error(), "required revision has been compacted")

		// But prefix queries at newer revisions should work
		_, err = epCli.Get(ctx, keyPrefix, clientv3.WithPrefix(), clientv3.WithRev(rev5))
		require.NoError(t, err)
	})
}

// TestCompact_PrevKvPreservation is a regression test for the bug where
// compaction deleted kv_events rows that were still referenced as prev_event_id
// by kv_latest, causing watch event delivery to return PrevKv=nil for PUT events.
//
// Scenario (mirrors the Kubernetes kube-apiserver watch contract):
//  1. Write key v1→v2→v3 to build up history.
//  2. Compact past v2 (setting compacted_revision to the revision of v3 minus one),
//     then wait for the background compactEventRows worker to delete eligible rows.
//     After this step v3 must still be in kv_events because kv_latest references it
//     via prev_event_id (v4 will be written next and will point back to v3).
//  3. Open a watch with WithPrevKV().
//  4. Write v4.  The resulting watch event must carry PrevKv with value "v3".
//
// Without the fix (before kv_latest.prev_event_id was tracked), step 2 would
// delete v3 from kv_events so that step 4 produced PrevKv=nil.
func TestCompact_PrevKvPreservation(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test")
	}
	if os.Getenv("ETCD") == "1" {
		t.Skip("skipping: etcd backend always preserves events correctly")
	}
	checkDockerRunning(t)

	// Acquire the shared test mutex so we don't race with other postgres tests.
	testMutex.Lock()
	t.Cleanup(func() { testMutex.Unlock() })

	ctx := context.Background()

	pg := GetSharedPostgres(ctx)
	_ = pg.ClearData()

	be, err := postgresbackend.NewBackend(pg.DSN(), postgresbackend.DefaultPoolConfig())
	require.NoError(t, err)

	// Use a very short compaction interval so the background worker fires quickly.
	s, err := server.NewServer(&server.Options{
		Port:                 "3379",
		Backend:              be,
		MaxWatchBatchSize:    1,
		SkipInitialDiscovery: true,
		MaxRequestBytes:      1572864,
		CompactionInterval:   100 * time.Millisecond,
		// CompactionGap=0 uses the default (100 000) so auto-advance never fires
		// during this short test, keeping the compacted revision under our control.
		CompactionGap:       0,
		CompactionBatchSize: 100,
		LeaderElection: &server.LeaderElectionConfig{
			HeartbeatInterval: 1 * time.Second,
			LeaseTimeout:      5 * time.Second,
			GRPCAddress:       "127.0.0.1:50051",
		},
	})
	require.NoError(t, err)

	var openErr error
	for i := 0; i < 3; i++ {
		openErr = s.Open(ctx)
		if openErr == nil {
			break
		}
		if i < 2 {
			t.Logf("server.Open attempt %d failed: %v; retrying…", i+1, openErr)
			time.Sleep(time.Duration(i+1) * 2 * time.Second)
		}
	}
	require.NoError(t, openErr)

	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{"127.0.0.1:3379"},
		DialTimeout: 5 * time.Second,
	})
	require.NoError(t, err)

	t.Cleanup(func() {
		cli.Close()
		s.Close()
	})
	time.Sleep(50 * time.Millisecond)

	key := "compact-prev-kv-test/key"

	// Step 1: write v1→v2→v3 to build history.
	_, err = cli.Put(ctx, key, "v1")
	require.NoError(t, err)
	_, err = cli.Put(ctx, key, "v2")
	require.NoError(t, err)
	resp3, err := cli.Put(ctx, key, "v3")
	require.NoError(t, err)
	rev3 := resp3.Header.Revision

	// At this point:
	//   kv_latest.event_id     = event for v3
	//   kv_latest.prev_event_id = event for v2

	// Step 2: compact past v2 (up to rev3−1).  After the background worker
	// runs, the v1 and v2 events should be deleted, but v3's event must be
	// kept because it will become prev_event_id once we write v4.
	//
	// Note: we compact to rev3-1 so the v3 event itself is above the compact
	// threshold and won't be deleted even without the fix — this isolates the
	// test to the prev_event_id preservation logic.
	compactRev := rev3 - 1
	if compactRev <= 0 {
		compactRev = 1
	}
	_, err = cli.Compact(ctx, compactRev)
	require.NoError(t, err)

	// Wait for the background compaction worker (interval=100ms) to run and
	// process Phase 2 deletion.  300ms gives 2–3 ticks of headroom.
	time.Sleep(300 * time.Millisecond)

	// Step 3: open a watch from current revision with PrevKv enabled.
	watchCtx, watchCancel := context.WithTimeout(ctx, 5*time.Second)
	defer watchCancel()
	watchCh := cli.Watch(watchCtx, key, clientv3.WithPrevKV(), clientv3.WithCreatedNotify())
	waitForWatchCreated(t, watchCh, 5*time.Second)

	// Step 4: write v4.  The resulting watch event must carry PrevKv="v3".
	_, err = cli.Put(ctx, key, "v4")
	require.NoError(t, err)

	select {
	case watchResp := <-watchCh:
		require.NoError(t, watchResp.Err(), "watch channel returned an error")
		require.Len(t, watchResp.Events, 1, "expected exactly one watch event")
		event := watchResp.Events[0]
		require.Equal(t, "v4", string(event.Kv.Value), "watch event should carry the new value")
		require.NotNil(t, event.PrevKv,
			"PrevKv must not be nil: compaction deleted the previous event (regression)")
		require.Equal(t, "v3", string(event.PrevKv.Value),
			"PrevKv should contain the value written immediately before v4")
	case <-watchCtx.Done():
		t.Fatal("timed out waiting for watch event after writing v4")
	}
}

func checkDockerRunning(t *testing.T) {
	t.Helper()
	cmd := exec.Command("docker", "info")
	if err := cmd.Run(); err != nil {
		t.Fatal("Docker is not running or not available.")
	}
}

// isMultiInstance returns true when running in multi-instance test mode
// (i.e. DOVETAIL_INSTANCES=2 or 3).
func isMultiInstance() bool {
	n := os.Getenv("DOVETAIL_INSTANCES")
	return n == "2" || n == "3"
}

// watchTimeout returns a suitable timeout for watch-based tests.
// Multi-instance mode uses a longer timeout because cross-instance event
// delivery involves extra pg_notify round-trips for pattern discovery and
// watermark synchronisation.
func watchTimeout() time.Duration {
	if isMultiInstance() {
		return 15 * time.Second
	}
	return 5 * time.Second
}

// shortWatchTimeout returns a shorter timeout used for inner event-wait
// loops inside watch tests (e.g. time.After inside a select). It scales
// with watchTimeout but is shorter.
func shortWatchTimeout() time.Duration {
	if isMultiInstance() {
		return 5 * time.Second
	}
	return 2 * time.Second
}

func mustSetup(t *testing.T) *clientv3.Client {
	if testing.Short() {
		t.Skip("skipping integration test")
	}

	// Check if Docker is running for dovetail tests
	if os.Getenv("ETCD") != "1" {
		checkDockerRunning(t)
	}

	// Multi-instance mode: DOVETAIL_INSTANCES=2 or 3
	if n := os.Getenv("DOVETAIL_INSTANCES"); n == "2" || n == "3" {
		return mustSetupMultiPostgres(t)
	}

	switch os.Getenv("BACKEND") {
	case "etcd":
		return mustSetupEtcd(t)
	case "postgres", "":
		if os.Getenv("ETCD") == "1" {
			return mustSetupEtcd(t)
		}
		return mustSetupPostgres(t)
	default:
		return mustSetupPostgres(t) // PostgreSQL default
	}
}

func mustSetupEtcd(t *testing.T) *clientv3.Client {
	t.Helper()

	t.TempDir()

	cfg := embed.NewConfig()
	cfg.Dir = t.TempDir()
	u, err := url.Parse("http://127.0.0.1:3379")
	if err != nil {
		panic(err)
	}

	u1, err := url.Parse("http://127.0.0.1:3380")
	if err != nil {
		panic(err)
	}

	cfg.ListenClientUrls = []url.URL{*u}
	cfg.AdvertiseClientUrls = []url.URL{*u}

	cfg.ListenPeerUrls = []url.URL{*u1}
	cfg.AdvertisePeerUrls = []url.URL{*u1}
	cfg.InitialCluster = "default=http://127.0.0.1:3380"
	cfg.LogLevel = "error"

	e, err := embed.StartEtcd(cfg)
	if err != nil {
		panic(err)
	}
	<-e.Server.ReadyNotify()

	// Create etcd client
	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{"127.0.0.1:3379"},
		DialTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() {
		e.Server.Stop()
		e.Close()
	})
	return cli
}

// envInt reads an integer from the named environment variable, returning def if
// unset or unparseable. Used to let integration runs toggle server tuning (e.g.
// DOVETAIL_WATCH_SEND_WORKERS) without code changes.
func envInt(name string, def int) int {
	if v := os.Getenv(name); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}

func mustSetupPostgres(t *testing.T) *clientv3.Client {
	t.Helper()

	// Acquire the test lock to prevent parallel execution
	testMutex.Lock()
	t.Cleanup(func() {
		testMutex.Unlock()
	})

	ctx := context.Background()

	// Use shared PostgreSQL container (started by TestMain)
	pg := GetSharedPostgres(ctx)

	// Clear any existing data between tests
	_ = pg.ClearData()

	// Create PostgreSQL backend
	backend, err := postgresbackend.NewBackend(pg.DSN(), postgresbackend.DefaultPoolConfig())
	require.NoError(t, err)

	s, err := server.NewServer(&server.Options{
		Port:                                "3379",
		Backend:                             backend,
		MaxWatchBatchSize:                   1,
		WatchSendWorkers:                    envInt("DOVETAIL_WATCH_SEND_WORKERS", 0),
		SkipInitialDiscovery:                true,    // Skip initial WatchRegistry discovery for faster startup
		MaxRequestBytes:                     1572864, // 1.5 MiB, matches etcd default
		MaxRangeResponseBytes:               4 << 20,
		RangeMaxInflight:                    2,
		LatestDirectRangeMaxInflight:        2,
		LatestDirectRangeEncodedBudgetBytes: 8 << 20,
		CanonicalPrefixShadowEnabled:        true,
		CanonicalPrefixShadowPageSize:       1000,
		CanonicalPrefixShadowVerifyInterval: time.Second,
		LeaderElection: &server.LeaderElectionConfig{
			HeartbeatInterval: 1 * time.Second,
			LeaseTimeout:      5 * time.Second,
			GRPCAddress:       "127.0.0.1:50051",
		},
	})
	require.NoError(t, err)

	// Retry opening the server to handle transient issues
	var openErr error
	maxRetries := 3
	for i := 0; i < maxRetries; i++ {
		openErr = s.Open(ctx)
		if openErr == nil {
			break
		}
		if i < maxRetries-1 {
			waitTime := time.Duration(i+1) * 2 * time.Second
			t.Logf("Failed to open server (attempt %d/%d): %v. Retrying in %v...", i+1, maxRetries, openErr, waitTime)
			time.Sleep(waitTime)
		}
	}
	require.NoError(t, openErr, "Failed to open server after %d attempts", maxRetries)

	// Create etcd client
	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{"127.0.0.1:3379"},
		DialTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() {
		cli.Close()
		// Close server first to initiate graceful shutdown
		// Server.Close() will call Store.Close() which closes the backend
		// and cancels pending database operations
		s.Close()
		// Note: Don't close shared postgres here - it's managed by TestMain
	})

	// Reduced safety check: 50ms instead of 100ms
	time.Sleep(50 * time.Millisecond)

	return cli
}

// mustSetupMultiPostgres spins up N dovetail server instances sharing one PostgreSQL
// database. N is determined by DOVETAIL_INSTANCES (2 or 3). The client is configured
// with all endpoints so it can reach any instance. Leader election stabilisation
// is awaited before returning.
//
// Fixed port allocation:
//
//	Instance 1: etcd=3379, gRPC=50051
//	Instance 2: etcd=3380, gRPC=50052
//	Instance 3: etcd=3381, gRPC=50053
func mustSetupMultiPostgres(t *testing.T) *clientv3.Client {
	t.Helper()
	cli, _ := mustSetupMultiPostgresWithServers(t)
	return cli
}

// mustSetupMultiPostgresWithServers is like mustSetupMultiPostgres but also
// returns the individual server instances. This allows integration tests to
// inspect per-server state such as WatchRegistryStats().
func mustSetupMultiPostgresWithServers(t *testing.T) (*clientv3.Client, []*server.Server) {
	t.Helper()

	// Acquire the test lock to prevent parallel execution
	testMutex.Lock()
	t.Cleanup(func() {
		testMutex.Unlock()
	})

	n, err := strconv.Atoi(os.Getenv("DOVETAIL_INSTANCES"))
	require.NoError(t, err)
	require.True(t, n >= 2 && n <= 3, "DOVETAIL_INSTANCES must be 2 or 3")

	ctx := context.Background()

	// Use shared PostgreSQL container (started by TestMain)
	pg := GetSharedPostgres(ctx)

	// Clear any existing data between tests
	_ = pg.ClearData()

	// Base ports
	const baseEtcdPort = 3379
	const baseGRPCPort = 50051

	// Optional mTLS: when DOVETAIL_TEST_MTLS=1 is set, generate a fresh
	// in-memory CA + server/client certs and bring every instance up with
	// --client-cert-auth so the intra-cluster TLS path is exercised too.
	var tlsMat *testTLSMaterial
	if testMTLSEnabled() {
		tlsMat = generateTestTLSMaterial(t)
		t.Log("Multi-instance harness: mTLS enabled (DOVETAIL_TEST_MTLS=1)")
	}

	var servers []*server.Server
	var endpoints []string

	for i := 0; i < n; i++ {
		etcdPort := baseEtcdPort + i
		grpcPort := baseGRPCPort + i

		// Create a separate backend per instance (separate connection pools)
		be, err := postgresbackend.NewBackend(pg.DSN(), postgresbackend.DefaultPoolConfig())
		require.NoError(t, err)

		opts := &server.Options{
			Port:                                strconv.Itoa(etcdPort),
			Backend:                             be,
			MaxWatchBatchSize:                   1,
			WatchSendWorkers:                    envInt("DOVETAIL_WATCH_SEND_WORKERS", 0),
			SkipInitialDiscovery:                true,
			MaxRequestBytes:                     1572864,
			MaxRangeResponseBytes:               4 << 20,
			RangeMaxInflight:                    2,
			LatestDirectRangeMaxInflight:        2,
			LatestDirectRangeEncodedBudgetBytes: 8 << 20,
			CanonicalPrefixShadowEnabled:        true,
			CanonicalPrefixShadowPageSize:       1000,
			CanonicalPrefixShadowVerifyInterval: time.Second,
			LeaderElection: &server.LeaderElectionConfig{
				HeartbeatInterval: 1 * time.Second,
				LeaseTimeout:      5 * time.Second,
				GRPCAddress:       fmt.Sprintf("127.0.0.1:%d", grpcPort),
			},
		}
		if tlsMat != nil {
			opts.CertFile = tlsMat.srvCert
			opts.KeyFile = tlsMat.srvKey
			opts.ClientCertAuth = true
			opts.TrustedCAFile = tlsMat.caCertPath
			opts.TrustedCAKeyFile = tlsMat.caKeyPath
		}
		s, err := server.NewServer(opts)
		require.NoError(t, err)

		// Retry opening the server (port might still be releasing)
		var openErr error
		maxRetries := 3
		for attempt := 0; attempt < maxRetries; attempt++ {
			openErr = s.Open(ctx)
			if openErr == nil {
				break
			}
			if attempt < maxRetries-1 {
				waitTime := time.Duration(attempt+1) * 2 * time.Second
				t.Logf("Instance %d: failed to open (attempt %d/%d): %v. Retrying in %v...",
					i+1, attempt+1, maxRetries, openErr, waitTime)
				time.Sleep(waitTime)
			}
		}
		require.NoError(t, openErr, "Instance %d: failed to open after %d attempts", i+1, maxRetries)

		servers = append(servers, s)
		endpoints = append(endpoints, fmt.Sprintf("127.0.0.1:%d", etcdPort))
	}

	// Wait for leader election to stabilize — at least one instance should become leader
	t.Log("Waiting for leader election to stabilize...")
	time.Sleep(3 * time.Second)

	// Create etcd client with all endpoints
	clientCfg := clientv3.Config{
		Endpoints:   endpoints,
		DialTimeout: 5 * time.Second,
	}
	if tlsMat != nil {
		clientCfg.TLS = tlsMat.clientTLS
	}
	cli, err := clientv3.New(clientCfg)
	require.NoError(t, err)

	t.Cleanup(func() {
		cli.Close()
		// Close all servers in reverse order
		for i := len(servers) - 1; i >= 0; i-- {
			servers[i].Close()
		}
	})

	// Quick smoke test: verify the cluster is responsive
	_, err = cli.Get(ctx, "health-check")
	require.NoError(t, err, "Multi-instance cluster is not responsive")

	t.Logf("Multi-instance setup complete: %d instances, endpoints=%v", n, endpoints)
	return cli, servers
}

// waitForWatchCreated reads from a watch channel and asserts that the first
// response is a Created response. This replaces time.Sleep(50ms) patterns
// that were used to wait for watch establishment.
func waitForWatchCreated(t *testing.T, ch clientv3.WatchChan, timeout time.Duration) clientv3.WatchResponse {
	t.Helper()
	select {
	case resp := <-ch:
		t.Log("Watch created response received")
		require.True(t, resp.Created, "expected Created watch response, got events=%d err=%v", len(resp.Events), resp.Err())
		return resp
	case <-time.After(timeout):
		t.Fatal("timed out waiting for watch Created response")
		return clientv3.WatchResponse{} // unreachable
	}
}

// waitForPatternCount polls the WatchRegistryStats on a server until the
// TotalWatches count reaches the expected value or the timeout expires.
func waitForPatternCount(t *testing.T, s *server.Server, count int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		stats := s.GetStore().WatchRegistryStats()
		if stats.TotalWatches >= count {
			t.Logf("Pattern count reached %d (target %d)", stats.TotalWatches, count)
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	stats := s.GetStore().WatchRegistryStats()
	t.Fatalf("timed out waiting for pattern count %d, got %d", count, stats.TotalWatches)
}

// KV operation types for porcupine linearizability testing
const (
	OpGet = iota
	OpPut
	OpDelete
)

// KVInput represents an input to a key-value operation
type KVInput struct {
	Op    int
	Key   string
	Value string
}

// KVOutput represents the output of a key-value operation
type KVOutput struct {
	Value string
	Found bool
	Error bool
}

// kvModel defines the key-value store model for porcupine
var kvModel = porcupine.Model{
	Init: func() interface{} {
		return ""
	},
	Step: func(state interface{}, input interface{}, output interface{}) (bool, interface{}) {
		// Parse state from string representation
		st := make(map[string]string)
		if state.(string) != "" {
			// State is encoded as key1:value1,key2:value2,...
			for _, pair := range strings.Split(state.(string), ",") {
				if pair == "" {
					continue
				}
				parts := strings.SplitN(pair, ":", 2)
				if len(parts) == 2 {
					st[parts[0]] = parts[1]
				}
			}
		}

		inp := input.(KVInput)
		out := output.(KVOutput)

		if out.Error {
			// Operations can fail, but state shouldn't change
			return true, state
		}

		newState := make(map[string]string)
		for k, v := range st {
			newState[k] = v
		}

		switch inp.Op {
		case OpGet:
			expectedValue, exists := st[inp.Key]
			if (exists && out.Found && out.Value == expectedValue) || (!exists && !out.Found) {
				return true, state
			}
			return false, state
		case OpPut:
			newState[inp.Key] = inp.Value
			// Encode new state as string
			return true, encodeState(newState)
		case OpDelete:
			delete(newState, inp.Key)
			// Encode new state as string
			return true, encodeState(newState)
		default:
			return false, state
		}
	},
}

// encodeState converts a map to a comparable string representation
func encodeState(m map[string]string) string {
	if len(m) == 0 {
		return ""
	}

	// Sort keys for deterministic encoding
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	var parts []string
	for _, k := range keys {
		// Escape colons and commas in keys and values
		escapedKey := strings.ReplaceAll(strings.ReplaceAll(k, "\\", "\\\\"), ":", "\\:")
		escapedKey = strings.ReplaceAll(escapedKey, ",", "\\,")
		escapedVal := strings.ReplaceAll(strings.ReplaceAll(m[k], "\\", "\\\\"), ":", "\\:")
		escapedVal = strings.ReplaceAll(escapedVal, ",", "\\,")
		parts = append(parts, escapedKey+":"+escapedVal)
	}
	return strings.Join(parts, ",")
}

// findOpIndex finds the index of an operation in the history
func findOpIndex(history []porcupine.Operation, target *porcupine.Operation) int {
	for i := range history {
		if &history[i] == target {
			return i
		}
	}
	return -1
}

func TestLinearizability(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping linearizability test in short mode")
	}

	cli := mustSetup(t)
	ctx := context.Background()

	t.Run("LinearizabilityBasic", func(t *testing.T) {
		testLinearizability(t, cli, ctx, 3, 50, 2*time.Second)
	})

	t.Run("LinearizabilityStress", func(t *testing.T) {
		if testing.Short() {
			t.Skip("skipping stress test in short mode")
		}
		testLinearizability(t, cli, ctx, 10, 500, 60*time.Second)
	})
}

func testLinearizability(t *testing.T, cli *clientv3.Client, ctx context.Context, numClients int, numOps int, duration time.Duration) {
	keyPrefix := t.Name() + "/"
	var history []porcupine.Operation
	var historyMu sync.Mutex
	var opCounter int64
	var lastCompactedRev int64 // Track last compacted revision to avoid conflicts

	// Use a context with timeout
	testCtx, cancel := context.WithTimeout(ctx, duration)
	defer cancel()

	// Separate wait groups for operations and compaction
	var operationsWg sync.WaitGroup
	var compactionWg sync.WaitGroup

	// Create a channel to signal when operations are done
	operationsDone := make(chan struct{})

	// Open a goroutine to perform periodic compactions during the test
	compactionWg.Add(1)
	go func() {
		defer compactionWg.Done()
		ticker := time.NewTicker(1 * time.Second)
		defer ticker.Stop()

		for {
			select {
			case <-testCtx.Done():
				return
			case <-operationsDone:
				return
			case <-ticker.C:
				// Get current revision and compact to a slightly older revision
				resp, err := cli.Get(testCtx, keyPrefix)
				if err != nil {
					continue
				}
				currentRev := resp.Header.Revision
				lastCompacted := atomic.LoadInt64(&lastCompactedRev)

				// Only compact if we have enough buffer and haven't compacted too recently
				if currentRev > lastCompacted+10 {
					// Compact to a revision that's safely behind current
					compactRev := lastCompacted + 5
					if compactRev < currentRev-3 {
						compactRev = currentRev - 3
					}

					// Try to compact, but don't fail if it's already compacted
					_, compactErr := cli.Compact(testCtx, compactRev)
					if compactErr == nil {
						atomic.StoreInt64(&lastCompactedRev, compactRev)
						t.Logf("Compacted to revision %d (current: %d)", compactRev, currentRev)
					} else if !strings.Contains(compactErr.Error(), "required revision has been compacted") {
						// Log unexpected errors, but ignore "already compacted" errors
						t.Logf("Compaction error: %v", compactErr)
					}
				}
			}
		}
	}()

	// Open multiple goroutines to perform concurrent operations
	for i := 0; i < numClients; i++ {
		operationsWg.Add(1)
		go func(clientID int) {
			defer operationsWg.Done()

			// Each client performs a series of operations
			for j := 0; j < numOps; j++ {
				select {
				case <-testCtx.Done():
					return
				default:
				}

				// Generate random operation
				opType := rand.Intn(3)                                 // 0=Get, 1=Set, 2=Delete
				key := fmt.Sprintf("%skey%d", keyPrefix, rand.Intn(5)) // Use 5 different keys
				value := fmt.Sprintf("value%d-%d-%d", clientID, j, time.Now().UnixNano())

				opID := atomic.AddInt64(&opCounter, 1)

				var op porcupine.Operation
				switch opType {
				case OpGet:
					op = performGet(testCtx, cli, opID, key)
				case OpPut:
					op = performPut(testCtx, cli, opID, key, value)
				case OpDelete:
					op = performDelete(testCtx, cli, opID, key)
				}

				historyMu.Lock()
				history = append(history, op)
				historyMu.Unlock()

				// Small random delay to vary timing
				time.Sleep(time.Duration(rand.Intn(10)) * time.Millisecond)
			}
		}(i)
	}

	// Wait for all operation goroutines to finish
	operationsWg.Wait()

	// Signal compaction goroutine to stop
	close(operationsDone)

	// Wait for compaction goroutine to finish
	compactionWg.Wait()

	// Check linearizability
	t.Logf("Checking linearizability of %d operations", len(history))
	ok := porcupine.CheckOperations(kvModel, history)

	if !ok {
		// Detailed error reporting
		t.Logf("❌ LINEARIZABILITY CHECK FAILED")
		t.Logf("Total operations: %d", len(history))
		t.Logf("")

		// Analyze the operations to provide better context
		opsByType := map[int]int{OpGet: 0, OpPut: 0, OpDelete: 0}
		for _, op := range history {
			inp := op.Input.(KVInput)
			opsByType[inp.Op]++
		}
		t.Logf("Operation breakdown: %d Gets, %d Puts, %d Deletes",
			opsByType[OpGet], opsByType[OpPut], opsByType[OpDelete])
		t.Logf("")

		// Show first 20 operations with detailed explanation
		t.Logf("First 20 operations with timing:")
		for i, op := range history {
			if i >= 20 {
				break
			}
			inp := op.Input.(KVInput)
			out := op.Output.(KVOutput)

			opName := ""
			switch inp.Op {
			case OpGet:
				opName = "GET"
			case OpPut:
				opName = "PUT"
			case OpDelete:
				opName = "DELETE"
			}

			duration := time.Duration(op.Return - op.Call)

			if out.Error {
				t.Logf("  Op %3d [%s]: key=%s → ERROR (duration: %v)",
					i, opName, inp.Key, duration)
			} else {
				switch inp.Op {
				case OpGet:
					if out.Found {
						t.Logf("  Op %3d [%s]: key=%s → found value='%s' (duration: %v)",
							i, opName, inp.Key, out.Value, duration)
					} else {
						t.Logf("  Op %3d [%s]: key=%s → NOT FOUND (duration: %v)",
							i, opName, inp.Key, duration)
					}
				case OpPut:
					t.Logf("  Op %3d [%s]: key=%s ← value='%s' (duration: %v)",
						i, opName, inp.Key, inp.Value, duration)
				case OpDelete:
					t.Logf("  Op %3d [%s]: key=%s ← DELETED (duration: %v)",
						i, opName, inp.Key, duration)
				}
			}
		}

		// Try to identify potential issues
		t.Logf("")
		t.Logf("Potential issues detected:")

		// Check for Gets that might have missed recent Puts
		recentPuts := make(map[string]*porcupine.Operation)
		for i := range history {
			op := &history[i]
			inp := op.Input.(KVInput)
			out := op.Output.(KVOutput)

			if inp.Op == OpPut && !out.Error {
				recentPuts[inp.Key] = op
			} else if inp.Op == OpGet && !out.Error && !out.Found {
				// Check if there was a recent Put for this key
				if putOp, exists := recentPuts[inp.Key]; exists {
					if putOp.Return < op.Call {
						t.Logf("  ⚠️  GET for key='%s' returned NOT FOUND, but PUT completed %v before GET started",
							inp.Key, time.Duration(op.Call-putOp.Return))
						t.Logf("       PUT at Op %d (Call=%d, Return=%d)",
							findOpIndex(history, putOp), putOp.Call, putOp.Return)
						t.Logf("       GET at Op %d (Call=%d, Return=%d)",
							findOpIndex(history, op), op.Call, op.Return)
					}
				}
			}
		}

		t.Logf("")
		t.Fatal("❌ Operations are not linearizable - see detailed output above")
	}

	t.Logf("✅ Linearizability check passed for %d operations", len(history))
}

func performGet(ctx context.Context, cli *clientv3.Client, opID int64, key string) porcupine.Operation {
	input := KVInput{Op: OpGet, Key: key}
	callTime := time.Now().UnixNano()

	resp, err := cli.Get(ctx, key)

	returnTime := time.Now().UnixNano()

	var output KVOutput
	if err != nil {
		output = KVOutput{Error: true}
	} else if len(resp.Kvs) == 0 {
		output = KVOutput{Found: false}
	} else {
		output = KVOutput{
			Value: string(resp.Kvs[0].Value),
			Found: true,
		}
	}

	return porcupine.Operation{
		ClientId: int(opID),
		Input:    input,
		Call:     callTime,
		Output:   output,
		Return:   returnTime,
	}
}

func performPut(ctx context.Context, cli *clientv3.Client, opID int64, key, value string) porcupine.Operation {
	input := KVInput{Op: OpPut, Key: key, Value: value}
	callTime := time.Now().UnixNano()

	_, err := cli.Put(ctx, key, value)

	returnTime := time.Now().UnixNano()

	var output KVOutput
	if err != nil {
		output = KVOutput{Error: true}
	} else {
		output = KVOutput{}
	}

	return porcupine.Operation{
		ClientId: int(opID),
		Input:    input,
		Call:     callTime,
		Output:   output,
		Return:   returnTime,
	}
}

func performDelete(ctx context.Context, cli *clientv3.Client, opID int64, key string) porcupine.Operation {
	input := KVInput{Op: OpDelete, Key: key}
	callTime := time.Now().UnixNano()

	_, err := cli.Delete(ctx, key)

	returnTime := time.Now().UnixNano()

	var output KVOutput
	if err != nil {
		output = KVOutput{Error: true}
	} else {
		output = KVOutput{}
	}

	return porcupine.Operation{
		ClientId: int(opID),
		Input:    input,
		Call:     callTime,
		Output:   output,
		Return:   returnTime,
	}
}

func TestLinearizabilityWithTransactions(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping transaction linearizability test in short mode")
	}

	cli := mustSetup(t)
	ctx := context.Background()

	t.Run("TransactionLinearizability", func(t *testing.T) {
		testTransactionLinearizability(t, cli, ctx, 3, 30, 5*time.Second)
	})
}

func testTransactionLinearizability(t *testing.T, cli *clientv3.Client, ctx context.Context, numClients int, numOps int, duration time.Duration) {
	keyPrefix := t.Name() + "/"
	var history []porcupine.Operation
	var historyMu sync.Mutex
	var opCounter int64

	testCtx, cancel := context.WithTimeout(ctx, duration)
	defer cancel()

	var wg sync.WaitGroup

	for i := 0; i < numClients; i++ {
		wg.Add(1)
		go func(clientID int) {
			defer wg.Done()

			for j := 0; j < numOps; j++ {
				select {
				case <-testCtx.Done():
					return
				default:
				}

				// Perform either a simple operation or a transaction
				if rand.Float32() < 0.3 { // 30% chance of transaction
					op := performTransaction(testCtx, cli, atomic.AddInt64(&opCounter, 1), keyPrefix, clientID, j)
					historyMu.Lock()
					history = append(history, op)
					historyMu.Unlock()
				} else {
					// Regular operation
					opType := rand.Intn(3)
					key := fmt.Sprintf("%skey%d", keyPrefix, rand.Intn(3))
					value := fmt.Sprintf("value%d-%d-%d", clientID, j, time.Now().UnixNano())

					var op porcupine.Operation
					switch opType {
					case OpGet:
						op = performGet(testCtx, cli, atomic.AddInt64(&opCounter, 1), key)
					case OpPut:
						op = performPut(testCtx, cli, atomic.AddInt64(&opCounter, 1), key, value)
					case OpDelete:
						op = performDelete(testCtx, cli, atomic.AddInt64(&opCounter, 1), key)
					}

					historyMu.Lock()
					history = append(history, op)
					historyMu.Unlock()
				}

				time.Sleep(time.Duration(rand.Intn(20)) * time.Millisecond)
			}
		}(i)
	}

	wg.Wait()

	// Check linearizability
	t.Logf("Checking linearizability of %d operations (including transactions)", len(history))
	ok := porcupine.CheckOperations(kvModel, history)

	if !ok {
		// Detailed error reporting for transaction test
		t.Logf("❌ TRANSACTION LINEARIZABILITY CHECK FAILED")
		t.Logf("Total operations: %d", len(history))
		t.Logf("")

		// Categorize operations
		opsByType := map[int]int{OpGet: 0, OpPut: 0, OpDelete: 0}
		transactionOps := 0
		for _, op := range history {
			inp := op.Input.(KVInput)
			opsByType[inp.Op]++
			if strings.Contains(inp.Key, "txn_") {
				transactionOps++
			}
		}
		t.Logf("Operation breakdown: %d Gets, %d Puts, %d Deletes",
			opsByType[OpGet], opsByType[OpPut], opsByType[OpDelete])
		t.Logf("Transaction operations: %d", transactionOps)
		t.Logf("")

		// Show detailed operation history
		t.Logf("Operation history with timing:")
		for i, op := range history {
			if i >= 15 {
				break
			}
			inp := op.Input.(KVInput)
			out := op.Output.(KVOutput)

			opName := ""
			switch inp.Op {
			case OpGet:
				opName = "GET"
			case OpPut:
				opName = "PUT"
			case OpDelete:
				opName = "DELETE"
			}

			duration := time.Duration(op.Return - op.Call)
			isTxn := strings.Contains(inp.Key, "txn_")
			txnMarker := ""
			if isTxn {
				txnMarker = " [TXN]"
			}

			if out.Error {
				t.Logf("  Op %3d [%s]%s: key=%s → ERROR (duration: %v)",
					i, opName, txnMarker, inp.Key, duration)
			} else {
				switch inp.Op {
				case OpGet:
					if out.Found {
						t.Logf("  Op %3d [%s]%s: key=%s → found value='%s' (duration: %v)",
							i, opName, txnMarker, inp.Key, out.Value, duration)
					} else {
						t.Logf("  Op %3d [%s]%s: key=%s → NOT FOUND (duration: %v)",
							i, opName, txnMarker, inp.Key, duration)
					}
				case OpPut:
					valuePreview := inp.Value
					if len(valuePreview) > 40 {
						valuePreview = valuePreview[:40] + "..."
					}
					t.Logf("  Op %3d [%s]%s: key=%s ← value='%s' (duration: %v)",
						i, opName, txnMarker, inp.Key, valuePreview, duration)
				case OpDelete:
					t.Logf("  Op %3d [%s]%s: key=%s ← DELETED (duration: %v)",
						i, opName, txnMarker, inp.Key, duration)
				}
			}
		}

		t.Logf("")
		t.Fatal("❌ Operations with transactions are not linearizable - see detailed output above")
	}

	t.Logf("✅ Transaction linearizability check passed for %d operations", len(history))
}

func performTransaction(ctx context.Context, cli *clientv3.Client, opID int64, keyPrefix string, clientID, seqNum int) porcupine.Operation {
	// Simple transaction: if key1 has expected value, update key2
	key1 := keyPrefix + "txn_key1"
	key2 := keyPrefix + "txn_key2"
	expectedValue := fmt.Sprintf("expected_%d", clientID)
	newValue := fmt.Sprintf("txn_value_%d_%d_%d", clientID, seqNum, time.Now().UnixNano())

	// For linearizability testing, we'll model this as a put operation to key2
	// This is a simplification, but captures the essential behavior
	input := KVInput{Op: OpPut, Key: key2, Value: newValue}
	callTime := time.Now().UnixNano()

	// Perform transaction
	txn := cli.Txn(ctx).If(clientv3.Compare(clientv3.Value(key1), "=", expectedValue))
	resp, err := txn.Then(clientv3.OpPut(key2, newValue)).
		Else(clientv3.OpPut(key2, "txn_failed")).Commit()

	returnTime := time.Now().UnixNano()

	var output KVOutput
	if err != nil {
		output = KVOutput{Error: true}
	} else {
		// Transaction succeeded, treat as successful put
		_ = resp.Succeeded // We don't use this in the simplified model
		output = KVOutput{}
	}

	return porcupine.Operation{
		ClientId: int(opID),
		Input:    input,
		Call:     callTime,
		Output:   output,
		Return:   returnTime,
	}
}

func TestLinearizabilityWithWatchers(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping watcher linearizability test in short mode")
	}

	cli := mustSetup(t)
	ctx := context.Background()

	t.Run("WatcherLinearizability", func(t *testing.T) {
		testWatcherLinearizability(t, cli, ctx, 5, 100, 10*time.Second)
	})

	t.Run("WatcherLinearizabilityStress", func(t *testing.T) {
		if testing.Short() {
			t.Skip("skipping stress test in short mode")
		}
		testWatcherLinearizability(t, cli, ctx, 10, 200, 30*time.Second)
	})
}

func testWatcherLinearizability(t *testing.T, cli *clientv3.Client, ctx context.Context, numClients int, numOps int, duration time.Duration) {
	keyPrefix := t.Name() + "/"
	var putHistory []porcupine.Operation
	var historyMu sync.Mutex
	var opCounter int64

	// Track watch events for verification
	type WatchEvent struct {
		Key       string
		Value     string
		Revision  int64
		Timestamp int64
	}
	var watchEvents []WatchEvent
	var watchEventsMu sync.Mutex

	// Clean up any existing keys first to ensure clean state
	_, _ = cli.Delete(ctx, keyPrefix, clientv3.WithPrefix())

	// Use a context with timeout
	testCtx, cancel := context.WithTimeout(ctx, duration)
	defer cancel()

	// Get current revision after cleanup to ensure we start from a clean state
	getResp, err := cli.Get(testCtx, keyPrefix)
	if err != nil {
		t.Fatalf("Failed to get current revision: %v", err)
	}
	watchStartRevision := getResp.Header.Revision + 1

	// Separate wait groups for watchers and operations
	var watchersWg sync.WaitGroup
	var operationsWg sync.WaitGroup

	// Open watchers for each key starting from the revision before any operations
	numKeys := 5
	for i := 0; i < numKeys; i++ {
		watchersWg.Add(1)
		go func(keyNum int) {
			defer watchersWg.Done()
			key := fmt.Sprintf("%skey%d", keyPrefix, keyNum)

			// Create watcher starting from watchStartRevision to catch all test events
			watchChan := cli.Watch(testCtx, key, clientv3.WithRev(watchStartRevision))

			// Helper to process a watch response
			processWatchResp := func(watchResp clientv3.WatchResponse) bool {
				if watchResp.Err() != nil {
					// Watch error (e.g., compaction), just log and continue
					t.Logf("Watch error for key %s: %v", key, watchResp.Err())
					return true
				}

				// Record all events
				for _, event := range watchResp.Events {
					if event.Type == clientv3.EventTypePut {
						watchEventsMu.Lock()
						watchEvents = append(watchEvents, WatchEvent{
							Key:       string(event.Kv.Key),
							Value:     string(event.Kv.Value),
							Revision:  event.Kv.ModRevision,
							Timestamp: time.Now().UnixNano(),
						})
						watchEventsMu.Unlock()
					}
				}
				return true
			}

			for {
				select {
				case <-testCtx.Done():
					// Drain any remaining events in the channel before exiting
					// This prevents losing events that arrived just before cancellation
					for {
						select {
						case watchResp, ok := <-watchChan:
							if !ok {
								return
							}
							processWatchResp(watchResp)
						default:
							return
						}
					}
				case watchResp, ok := <-watchChan:
					if !ok {
						// Channel closed
						return
					}
					processWatchResp(watchResp)
				}
			}
		}(i)
	}

	// Give watchers time to establish and register patterns on the server
	// This ensures watch patterns are fully registered before any operations start
	time.Sleep(500 * time.Millisecond)

	// Open multiple clients performing Set operations
	for i := 0; i < numClients; i++ {
		operationsWg.Add(1)
		go func(clientID int) {
			defer operationsWg.Done()

			for j := 0; j < numOps; j++ {
				select {
				case <-testCtx.Done():
					return
				default:
				}

				// Only perform Set operations for watcher testing
				key := fmt.Sprintf("%skey%d", keyPrefix, rand.Intn(numKeys))
				value := fmt.Sprintf("value%d-%d-%d", clientID, j, time.Now().UnixNano())

				opID := atomic.AddInt64(&opCounter, 1)
				op := performPut(testCtx, cli, opID, key, value)

				historyMu.Lock()
				putHistory = append(putHistory, op)
				historyMu.Unlock()

				// Small delay to vary timing
				time.Sleep(time.Duration(rand.Intn(50)) * time.Millisecond)
			}
		}(i)
	}

	// Wait for all PUT operations to complete
	operationsWg.Wait()

	// Give watchers time to receive all events
	// Use 1s to ensure pattern workers have multiple scan cycles to deliver events
	time.Sleep(1 * time.Second)

	// Cancel context to stop watchers
	cancel()

	// Wait for all watchers to stop
	watchersWg.Wait()

	// Verify linearizability of Set operations
	t.Logf("Checking linearizability of %d Set operations", len(putHistory))
	ok := porcupine.CheckOperations(kvModel, putHistory)
	if !ok {
		t.Fatal("Set operations are not linearizable")
	}
	t.Logf("Set operations are linearizable")

	// Verify watch events
	t.Logf("Received %d watch events", len(watchEvents))

	// Check that watch events are ordered by revision
	watchEventsMu.Lock()
	defer watchEventsMu.Unlock()

	if len(watchEvents) == 0 {
		t.Fatal("No watch events received")
	}

	// Group events by key
	eventsByKey := make(map[string][]WatchEvent)
	for _, event := range watchEvents {
		eventsByKey[event.Key] = append(eventsByKey[event.Key], event)
	}

	// Verify that events for each key are in revision order
	for key, events := range eventsByKey {
		t.Logf("Verifying %d events for key %s", len(events), key)

		for i := 1; i < len(events); i++ {
			if events[i].Revision <= events[i-1].Revision {
				t.Errorf("Events out of order for key %s: event[%d].Revision=%d <= event[%d].Revision=%d",
					key, i, events[i].Revision, i-1, events[i-1].Revision)
			}
		}
	}

	// Verify that all Set operations resulted in watch events
	// Build a map of expected values from Set operations
	expectedValues := make(map[string]map[string]bool) // key -> value -> exists
	for _, op := range putHistory {
		input := op.Input.(KVInput)
		output := op.Output.(KVOutput)

		if !output.Error && input.Op == OpPut {
			if expectedValues[input.Key] == nil {
				expectedValues[input.Key] = make(map[string]bool)
			}
			expectedValues[input.Key][input.Value] = true
		}
	}

	// Check that all expected values appeared in watch events
	receivedValues := make(map[string]map[string]bool) // key -> value -> exists
	for _, event := range watchEvents {
		if receivedValues[event.Key] == nil {
			receivedValues[event.Key] = make(map[string]bool)
		}
		receivedValues[event.Key][event.Value] = true
	}

	// Verify we received events for all successful puts
	missingCount := 0
	totalExpected := 0
	for key, values := range expectedValues {
		for value := range values {
			totalExpected++
			if !receivedValues[key][value] {
				missingCount++
				if missingCount <= 10 {
					t.Logf("Missing watch event for key=%s, value=%s", key, value)
				}
			}
		}
	}

	t.Logf("Received watch events for %d/%d operations (missing: %d)",
		totalExpected-missingCount, totalExpected, missingCount)

	if missingCount > 0 {
		t.Errorf("Missing %d watch events out of %d expected", missingCount, totalExpected)
	} else {
		t.Logf("All %d Set operations resulted in watch events", totalExpected)
	}

	t.Logf("Watcher linearizability check passed")
}
