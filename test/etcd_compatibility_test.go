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

// TestEtcdCompatibilityRangeCount validates etcd's pre-filter Count contract
// through the same integration harness used for Dovetail and embedded etcd.
func TestEtcdCompatibilityRangeCount(t *testing.T) {
	cli := mustSetup(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	prefix := fmt.Sprintf("/range-count-compat-%d/", time.Now().UnixNano())
	keys := []string{prefix + "a", prefix + "b", prefix + "c", prefix + "d"}
	revisions := make([]int64, len(keys))
	for i, key := range keys {
		resp, err := cli.Put(ctx, key, fmt.Sprintf("value-%d", i))
		require.NoError(t, err)
		revisions[i] = resp.Header.Revision
	}

	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cleanupCancel()
		_, _ = cli.Delete(cleanupCtx, prefix, clientv3.WithPrefix())
	})

	assertRange := func(name string, key string, opts []clientv3.OpOption, wantKeys []string, wantCount int64, wantMore bool) {
		t.Helper()
		t.Run(name, func(t *testing.T) {
			resp, err := cli.Get(ctx, key, opts...)
			require.NoError(t, err)
			require.Equal(t, wantCount, resp.Count)
			require.Equal(t, wantMore, resp.More)
			require.Len(t, resp.Kvs, len(wantKeys))
			for i := range wantKeys {
				require.Equal(t, wantKeys[i], string(resp.Kvs[i].Key))
			}
		})
	}

	prefixOpts := []clientv3.OpOption{clientv3.WithPrefix()}
	assertRange("limited", prefix, append(prefixOpts, clientv3.WithLimit(2)), keys[:2], 4, true)
	assertRange("terminal", keys[2], []clientv3.OpOption{clientv3.WithRange(clientv3.GetPrefixRangeEnd(prefix)), clientv3.WithLimit(2)}, keys[2:], 2, false)
	assertRange("count only ignores limit", prefix, append(prefixOpts, clientv3.WithLimit(2), clientv3.WithCountOnly()), nil, 4, false)

	assertRange("max mod filters KVs not Count", prefix, append(prefixOpts, clientv3.WithMaxModRev(revisions[0]), clientv3.WithLimit(2)), keys[:1], 4, false)
	assertRange("min mod drives More from filtered KVs", prefix, append(prefixOpts, clientv3.WithMinModRev(revisions[1]), clientv3.WithLimit(2)), keys[1:3], 4, true)
	assertRange("max create filters KVs not Count", prefix, append(prefixOpts, clientv3.WithMaxCreateRev(revisions[0])), keys[:1], 4, false)
	assertRange("min create filters KVs not Count", prefix, append(prefixOpts, clientv3.WithMinCreateRev(revisions[3])), keys[3:], 4, false)
	assertRange("negative max mod excludes all KVs", prefix, append(prefixOpts, clientv3.WithMaxModRev(-1)), nil, 4, false)
	assertRange("negative max create excludes all KVs", prefix, append(prefixOpts, clientv3.WithMaxCreateRev(-1)), nil, 4, false)
	assertRange("negative minimums include all KVs", prefix, append(prefixOpts, clientv3.WithMinModRev(-1), clientv3.WithMinCreateRev(-1)), keys, 4, false)
	assertRange("count only ignores filters", prefix, append(prefixOpts, clientv3.WithMaxModRev(revisions[0]), clientv3.WithCountOnly()), nil, 4, false)

	assertRange("historical filtered Count", prefix, append(prefixOpts, clientv3.WithRev(revisions[2]), clientv3.WithMaxModRev(revisions[0])), keys[:1], 3, false)
	assertRange("negative revision is latest", prefix, append(prefixOpts, clientv3.WithRev(-1)), keys, 4, false)

	assertRange("exact key filtered", keys[1], []clientv3.OpOption{clientv3.WithMaxModRev(revisions[0])}, nil, 1, false)
	assertRange("exact key count only", keys[1], []clientv3.OpOption{clientv3.WithCountOnly(), clientv3.WithMaxModRev(revisions[0])}, nil, 1, false)
	assertRange("exact key keys only", keys[1], []clientv3.OpOption{clientv3.WithKeysOnly()}, keys[1:2], 1, false)
	assertRange("historical exact key filtered", keys[1], []clientv3.OpOption{clientv3.WithRev(revisions[1]), clientv3.WithMaxModRev(revisions[0])}, nil, 1, false)
	assertRange("historical exact key count only", keys[1], []clientv3.OpOption{clientv3.WithRev(revisions[1]), clientv3.WithCountOnly()}, nil, 1, false)
	assertRange("historical exact key keys only", keys[1], []clientv3.OpOption{clientv3.WithRev(revisions[1]), clientv3.WithKeysOnly()}, keys[1:2], 1, false)
	assertRange("missing exact key", prefix+"missing", nil, nil, 0, false)

	t.Run("transaction negative revision is latest", func(t *testing.T) {
		resp, err := cli.Txn(ctx).Then(clientv3.OpGet(prefix, clientv3.WithPrefix(), clientv3.WithRev(-1))).Commit()
		require.NoError(t, err)
		require.Len(t, resp.Responses, 1)
		rangeResp := resp.Responses[0].GetResponseRange()
		require.NotNil(t, rangeResp)
		require.Equal(t, int64(4), rangeResp.Count)
		require.Len(t, rangeResp.Kvs, 4)
	})
}

// TestEtcdCompatibilityCanonicalPrefixCount exercises canonical /registry/
// prefix count requests end-to-end. Against Dovetail the shadow may serve these
// counts from memory (single-instance leader); against real etcd they are served
// natively. Either way the pre-filter Count must match, and it must also match
// when the shadow misses and Dovetail falls through to SQL. This validates the
// shadow-count == authoritative-count parity contract.
func TestEtcdCompatibilityCanonicalPrefixCount(t *testing.T) {
	cli := mustSetup(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Depth-1 canonical resource prefix ("/registry/<resource>/"). The trailing
	// namespace segment keeps every key under the same eligible prefix.
	resource := fmt.Sprintf("/registry/canon-count-%d/", time.Now().UnixNano())
	keys := []string{resource + "ns/a", resource + "ns/b", resource + "ns/c", resource + "ns/d"}
	for i, key := range keys {
		_, err := cli.Put(ctx, key, fmt.Sprintf("value-%d", i))
		require.NoError(t, err)
	}

	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cleanupCancel()
		_, _ = cli.Delete(cleanupCtx, resource, clientv3.WithPrefix())
	})

	// Verify all three canonical read shapes converge to Count==4. Retry the whole
	// sequence: a caught-up shadow (single-instance leader) may serve the counts
	// from memory, while under multi-instance the client can round-robin onto a
	// follower whose propagated revision briefly lags the fresh writes; both must
	// converge to the same pre-filter cardinality. The Count==len(Kvs) invariant
	// on the full LIST also holds under SQL fall-through.
	require.Eventually(t, func() bool {
		// CountOnly: total cardinality, no rows, no More.
		countResp, err := cli.Get(ctx, resource, clientv3.WithPrefix(), clientv3.WithCountOnly())
		if err != nil {
			return false
		}
		if countResp.Count != 4 || len(countResp.Kvs) != 0 || countResp.More {
			return false
		}
		// Limited LIST: total Count stays the pre-filter cardinality (possibly
		// served from the shadow) while page rows and More come from storage.
		limited, err := cli.Get(ctx, resource, clientv3.WithPrefix(), clientv3.WithLimit(2))
		if err != nil {
			return false
		}
		if limited.Count != 4 || !limited.More || len(limited.Kvs) != 2 {
			return false
		}
		// Full unfiltered LIST: Count==len(Kvs) must hold when a shadow-served
		// total is substituted for the SQL count.
		full, err := cli.Get(ctx, resource, clientv3.WithPrefix())
		if err != nil {
			return false
		}
		if full.Count != 4 || len(full.Kvs) != 4 || full.Count != int64(len(full.Kvs)) {
			return false
		}
		return true
	}, 10*time.Second, 100*time.Millisecond, "canonical prefix counts must converge to 4")
}

// TestEtcdCompatibilityTxnWriteIntervals validates the transaction overlap and
// repeated-delete behavior that cardinality-only shadow replay relies on.
func TestEtcdCompatibilityTxnWriteIntervals(t *testing.T) {
	cli := mustSetup(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	prefix := fmt.Sprintf("/txn-interval-compat-%d/", time.Now().UnixNano())
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cleanupCancel()
		_, _ = cli.Delete(cleanupCtx, prefix, clientv3.WithPrefix())
	})

	assertDuplicate := func(name string, ops ...clientv3.Op) {
		t.Helper()
		t.Run(name, func(t *testing.T) {
			_, err := cli.Txn(ctx).Then(ops...).Commit()
			require.EqualError(t, err, "etcdserver: duplicate key given in txn request")
		})
	}

	assertDuplicate("put then put",
		clientv3.OpPut(prefix+"put-put", "one"),
		clientv3.OpPut(prefix+"put-put", "two"),
	)
	assertDuplicate("put then delete",
		clientv3.OpPut(prefix+"put-delete", "one"),
		clientv3.OpDelete(prefix+"put-delete"),
	)
	assertDuplicate("delete then put",
		clientv3.OpDelete(prefix+"delete-put"),
		clientv3.OpPut(prefix+"delete-put", "one"),
	)
	assertDuplicate("nested branch conflict",
		clientv3.OpTxn(nil,
			[]clientv3.Op{clientv3.OpPut(prefix+"nested", "one")},
			nil,
		),
		clientv3.OpPut(prefix+"nested", "two"),
	)
	t.Run("mutually exclusive branches may write same key", func(t *testing.T) {
		key := prefix + "exclusive"
		resp, err := cli.Txn(ctx).
			If(clientv3.Compare(clientv3.Version(key), "=", 0)).
			Then(clientv3.OpPut(key, "success")).
			Else(clientv3.OpPut(key, "failure")).
			Commit()
		require.NoError(t, err)
		require.True(t, resp.Succeeded)

		got, err := cli.Get(ctx, key)
		require.NoError(t, err)
		require.Len(t, got.Kvs, 1)
		require.Equal(t, "success", string(got.Kvs[0].Value))
		require.Equal(t, int64(1), got.Kvs[0].Version)
	})

	t.Run("repeated point delete counts only first transition", func(t *testing.T) {
		key := prefix + "repeat-delete"
		_, err := cli.Put(ctx, key, "value")
		require.NoError(t, err)

		resp, err := cli.Txn(ctx).Then(
			clientv3.OpDelete(key, clientv3.WithPrevKV()),
			clientv3.OpDelete(key, clientv3.WithPrevKV()),
		).Commit()
		require.NoError(t, err)
		require.Len(t, resp.Responses, 2)
		first := resp.Responses[0].GetResponseDeleteRange()
		second := resp.Responses[1].GetResponseDeleteRange()
		require.Equal(t, int64(1), first.Deleted)
		require.Len(t, first.PrevKvs, 1)
		require.Equal(t, "value", string(first.PrevKvs[0].Value))
		require.Equal(t, int64(0), second.Deleted)
		require.Empty(t, second.PrevKvs)

		got, err := cli.Get(ctx, key)
		require.NoError(t, err)
		require.Empty(t, got.Kvs)
	})

	t.Run("overlapping ranges count newly deleted keys", func(t *testing.T) {
		base := prefix + "overlap/"
		for _, suffix := range []string{"a", "b", "c"} {
			_, err := cli.Put(ctx, base+suffix, "value-"+suffix)
			require.NoError(t, err)
		}

		resp, err := cli.Txn(ctx).Then(
			clientv3.OpDelete(base+"a", clientv3.WithRange(base+"c"), clientv3.WithPrevKV()),
			clientv3.OpDelete(base+"b", clientv3.WithRange(base+"d"), clientv3.WithPrevKV()),
		).Commit()
		require.NoError(t, err)
		require.Len(t, resp.Responses, 2)
		first := resp.Responses[0].GetResponseDeleteRange()
		second := resp.Responses[1].GetResponseDeleteRange()
		require.Equal(t, int64(2), first.Deleted)
		require.Len(t, first.PrevKvs, 2)
		require.Equal(t, int64(1), second.Deleted)
		require.Len(t, second.PrevKvs, 1)
		require.Equal(t, base+"c", string(second.PrevKvs[0].Key))

		got, err := cli.Get(ctx, base, clientv3.WithPrefix())
		require.NoError(t, err)
		require.Empty(t, got.Kvs)
	})
}
