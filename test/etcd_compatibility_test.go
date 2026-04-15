// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// TestEtcdCompatibility is the Go equivalent of scripts/etcd-test.sh.
// It validates the minimum etcd functionality required by kube-apiserver.
//
// Run against local dovetail+postgres:
//
//	go test -v -count=1 ./test -run TestEtcdCompatibility
//
// Run against real etcd (validates test assertions):
//
//	ETCD=1 go test -v -count=1 ./test -run TestEtcdCompatibility
func TestEtcdCompatibility(t *testing.T) {
	cli := mustSetup(t)
	ctx := context.Background()
	prefix := fmt.Sprintf("/k8s-compat-test-%d", time.Now().UnixNano())

	t.Cleanup(func() {
		cli.Delete(ctx, prefix, clientv3.WithPrefix())
	})

	t.Run("BasicConnectivity", func(t *testing.T) {
		resp, err := cli.Status(ctx, cli.Endpoints()[0])
		require.NoError(t, err)
		require.NotNil(t, resp)
		require.NotEmpty(t, resp.Version)
	})

	t.Run("PutAndGet", func(t *testing.T) {
		key := prefix + "/key1"
		_, err := cli.Put(ctx, key, "value1")
		require.NoError(t, err)

		resp, err := cli.Get(ctx, key)
		require.NoError(t, err)
		require.Len(t, resp.Kvs, 1)
		require.Equal(t, "value1", string(resp.Kvs[0].Value))
	})

	t.Run("RevisionMonotonicity", func(t *testing.T) {
		// Verify Header.Revision >= CreateRevision/ModRevision per endpoint.
		// In multi-instance mode, revision propagation between instances is
		// asynchronous (via pg_notify), so monotonicity only holds within
		// the same instance. We test each endpoint independently.
		for _, ep := range cli.Endpoints() {
			ep := ep
			t.Run(ep, func(t *testing.T) {
				epCli, err := clientv3.New(clientv3.Config{
					Endpoints:   []string{ep},
					DialTimeout: 5 * time.Second,
				})
				require.NoError(t, err)
				defer epCli.Close()

				key := fmt.Sprintf("%s/rev-test-%s", prefix, ep)
				_, err = epCli.Put(ctx, key, "rev-value")
				require.NoError(t, err)

				resp, err := epCli.Get(ctx, key)
				require.NoError(t, err)
				require.Len(t, resp.Kvs, 1)

				headerRev := resp.Header.Revision
				createRev := resp.Kvs[0].CreateRevision
				modRev := resp.Kvs[0].ModRevision

				t.Logf("endpoint=%s Header.Revision=%d CreateRevision=%d ModRevision=%d",
					ep, headerRev, createRev, modRev)

				require.GreaterOrEqual(t, headerRev, createRev,
					"Header.Revision must be >= CreateRevision")
				require.GreaterOrEqual(t, headerRev, modRev,
					"Header.Revision must be >= ModRevision")
			})
		}
	})

	t.Run("WatchDeliversEvents", func(t *testing.T) {
		key := prefix + "/watch-test"

		wctx, wcancel := context.WithCancel(ctx)
		defer wcancel()

		wch := cli.Watch(wctx, key, clientv3.WithCreatedNotify())

		// Wait for the watch to be established before writing.
		waitForWatchCreated(t, wch, 10*time.Second)

		_, err := cli.Put(ctx, key, "watch-event-1")
		require.NoError(t, err)

		select {
		case wresp := <-wch:
			require.NoError(t, wresp.Err())
			require.NotEmpty(t, wresp.Events, "expected at least one event")
			require.Equal(t, "watch-event-1", string(wresp.Events[0].Kv.Value))
		case <-time.After(10 * time.Second):
			t.Fatal("timed out waiting for watch event")
		}
	})

	t.Run("WatchFromRevision", func(t *testing.T) {
		key := prefix + "/watch-rev-test"

		// Put first value and capture its mod revision
		putResp, err := cli.Put(ctx, key, "rev-value-1")
		require.NoError(t, err)
		prevRev := putResp.Header.Revision

		// Put second value to create a new event
		_, err = cli.Put(ctx, key, "rev-value-2")
		require.NoError(t, err)

		// Watch from the first revision — should receive the second put as historical
		wctx, wcancel := context.WithCancel(ctx)
		defer wcancel()
		wch := cli.Watch(wctx, key, clientv3.WithRev(prevRev))

		var found bool
		timeout := time.After(10 * time.Second)
		for !found {
			select {
			case wresp := <-wch:
				require.NoError(t, wresp.Err())
				for _, ev := range wresp.Events {
					if string(ev.Kv.Value) == "rev-value-2" {
						found = true
					}
				}
			case <-timeout:
				t.Fatal("timed out waiting for historical watch event — breaks kube-apiserver watch resume")
			}
		}
	})

	t.Run("WatchPrefix", func(t *testing.T) {
		keyPrefix := prefix + "/prefix/"

		wctx, wcancel := context.WithCancel(ctx)
		defer wcancel()

		wch := cli.Watch(wctx, keyPrefix, clientv3.WithPrefix(), clientv3.WithCreatedNotify())

		// Wait for the watch to be established before writing.
		waitForWatchCreated(t, wch, 10*time.Second)

		_, err := cli.Put(ctx, keyPrefix+"key-a", "prefix-val-a")
		require.NoError(t, err)
		_, err = cli.Put(ctx, keyPrefix+"key-b", "prefix-val-b")
		require.NoError(t, err)

		foundA, foundB := false, false
		timeout := time.After(10 * time.Second)
		for !foundA || !foundB {
			select {
			case wresp := <-wch:
				require.NoError(t, wresp.Err())
				for _, ev := range wresp.Events {
					switch string(ev.Kv.Value) {
					case "prefix-val-a":
						foundA = true
					case "prefix-val-b":
						foundB = true
					}
				}
			case <-timeout:
				t.Fatalf("timed out waiting for prefix watch events (a=%v b=%v)", foundA, foundB)
			}
		}
	})

	t.Run("WatchDeliversDeleteEvents", func(t *testing.T) {
		key := prefix + "/del-test"

		_, err := cli.Put(ctx, key, "del-value")
		require.NoError(t, err)

		wctx, wcancel := context.WithCancel(ctx)
		defer wcancel()

		wch := cli.Watch(wctx, key, clientv3.WithCreatedNotify())

		// Wait for the watch to be established before issuing the delete.
		waitForWatchCreated(t, wch, 10*time.Second)

		_, err = cli.Delete(ctx, key)
		require.NoError(t, err)

		// In multi-instance mode the watch's start revision may be computed
		// from a stale watermark, causing the prior PUT to appear before the
		// DELETE.  Drain events until we find the DELETE.
		timeout := time.After(10 * time.Second)
		for {
			select {
			case wresp := <-wch:
				require.NoError(t, wresp.Err())
				for _, ev := range wresp.Events {
					if ev.Type == clientv3.EventTypeDelete {
						return // success
					}
				}
			case <-timeout:
				t.Fatal("timed out waiting for DELETE watch event")
			}
		}
	})

	t.Run("EndpointStatus", func(t *testing.T) {
		resp, err := cli.Status(ctx, cli.Endpoints()[0])
		require.NoError(t, err)

		t.Logf("Version=%s DbSize=%d RaftIndex=%d IsLeader=%v",
			resp.Version, resp.DbSize, resp.RaftIndex, resp.Leader != 0)

		require.NotEmpty(t, resp.Version, "version should not be empty")
		require.Greater(t, resp.DbSize, int64(0),
			"DB size should be non-zero after writes")
	})

	t.Run("Compaction", func(t *testing.T) {
		// Get current revision
		resp, err := cli.Get(ctx, prefix+"/key1")
		require.NoError(t, err)
		require.Greater(t, resp.Header.Revision, int64(0))

		_, err = cli.Compact(ctx, resp.Header.Revision)
		require.NoError(t, err)
	})
}
