// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
)

func testRuntimeReadFreshness(t *testing.T, ctx context.Context, a, b *Server, kvA, kvB etcdserverpb.KVClient) {
	t.Helper()
	storeB := b.store.(*Store)
	require.True(t, a.IsLeader())
	require.False(t, b.IsLeader())
	forwarded := b.ForwardedRPCCount()
	gate := storeB.revisionObserver.provider.(*fixtureDiscoveryGate)
	// Hold an actual pre-mutation SQL observation, not merely the periodic poller.
	// Notification-triggered refreshes then queue behind the same observer gate.
	cycle := func(mutate func(context.Context) (int64, error), request *etcdserverpb.RangeRequest, staleKey, staleValue string) (*etcdserverpb.RangeResponse, int64) {
		t.Helper()
		cycleCtx, cancel := context.WithCancel(ctx)
		hold, err := gate.arm()
		require.NoError(t, err)
		var wg sync.WaitGroup
		// Cancellation and release unblock every call; join before server cleanup.
		defer func() { hold.Release(); cancel(); wg.Wait() }()
		refreshDone := make(chan error, 1)
		wg.Add(1)
		go func() { defer wg.Done(); refreshDone <- storeB.revisionObserver.Refresh(cycleCtx) }()
		select {
		case <-hold.entered:
		case err := <-refreshDone:
			t.Fatalf("refresh ended before snapshot capture: %v", err)
		case <-cycleCtx.Done():
			t.Fatal(cycleCtx.Err())
		}
		revision, err := mutate(cycleCtx)
		require.NoError(t, err)
		require.Less(t, hold.discovery.State.VisibleRevision, revision)
		require.Less(t, storeB.SafeRevision(), revision)
		stale, err := kvB.Range(cycleCtx, &etcdserverpb.RangeRequest{Key: []byte(staleKey), Serializable: true})
		require.NoError(t, err)
		require.Less(t, stale.Header.Revision, revision)
		if staleValue == "" {
			require.Empty(t, stale.Kvs)
		} else {
			require.Len(t, stale.Kvs, 1)
			require.Equal(t, staleValue, string(stale.Kvs[0].Value))
		}
		type result struct {
			response *etcdserverpb.RangeResponse
			err      error
		}
		readDone := make(chan result, 1)
		readStarted := make(chan struct{})
		wg.Add(1)
		go func() {
			defer wg.Done()
			close(readStarted)
			response, err := kvB.Range(cycleCtx, request)
			readDone <- result{response, err}
		}()
		<-readStarted
		hold.Release()
		require.NoError(t, <-refreshDone)
		got := <-readDone
		require.NoError(t, got.err)
		wg.Wait()
		require.GreaterOrEqual(t, got.response.Header.Revision, revision)
		return got.response, revision
	}
	put := func(key, value string, lease int64) func(context.Context) (int64, error) {
		return func(ctx context.Context) (int64, error) {
			response, err := kvA.Put(ctx, &etcdserverpb.PutRequest{Key: []byte(key), Value: []byte(value), Lease: lease})
			if err != nil {
				return 0, err
			}
			return response.Header.Revision, nil
		}
	}
	read := func(key, value, oldValue string, mutate func(context.Context) (int64, error)) int64 {
		t.Helper()
		got, revision := cycle(mutate, &etcdserverpb.RangeRequest{Key: []byte(key)}, key, oldValue)
		if value == "" {
			require.Empty(t, got.Kvs)
			require.Zero(t, got.Count)
		} else {
			require.Len(t, got.Kvs, 1)
			require.Equal(t, int64(1), got.Count)
			require.Equal(t, value, string(got.Kvs[0].Value))
			require.Equal(t, revision, got.Kvs[0].ModRevision)
		}
		return revision
	}
	firstRevision := read("fresh/a", "one", "", put("fresh/a", "one", 0))
	count, _ := cycle(put("fresh/b", "two", 0), &etcdserverpb.RangeRequest{Key: []byte("fresh/"), RangeEnd: []byte("fresh0"), CountOnly: true}, "fresh/b", "")
	require.Equal(t, int64(2), count.Count)
	page, err := kvB.Range(ctx, &etcdserverpb.RangeRequest{Key: []byte("fresh/"), RangeEnd: []byte("fresh0"), Limit: 1})
	require.NoError(t, err)
	require.Len(t, page.Kvs, 1)
	require.Equal(t, int64(2), page.Count)
	require.True(t, page.More)
	require.Equal(t, count.Header.Revision, page.Header.Revision)
	updatedRevision := read("fresh/a", "updated", "one", put("fresh/a", "updated", 0))
	historical, err := kvB.Range(ctx, &etcdserverpb.RangeRequest{Key: []byte("fresh/a"), Revision: firstRevision})
	require.NoError(t, err)
	require.Len(t, historical.Kvs, 1)
	require.Equal(t, "one", string(historical.Kvs[0].Value))
	require.GreaterOrEqual(t, historical.Header.Revision, updatedRevision)
	read("fresh/a", "", "updated", func(ctx context.Context) (int64, error) {
		response, err := kvA.DeleteRange(ctx, &etcdserverpb.DeleteRangeRequest{Key: []byte("fresh/a")})
		if err != nil {
			return 0, err
		}
		return response.Header.Revision, nil
	})
	conn, err := grpc.NewClient(a.ListenAddress(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()
	leases := etcdserverpb.NewLeaseClient(conn)
	lease, err := leases.LeaseGrant(ctx, &etcdserverpb.LeaseGrantRequest{TTL: 60})
	require.NoError(t, err)
	read("fresh/leased", "lease", "", put("fresh/leased", "lease", lease.ID))
	read("fresh/leased", "", "lease", func(ctx context.Context) (int64, error) {
		response, err := leases.LeaseRevoke(ctx, &etcdserverpb.LeaseRevokeRequest{ID: lease.ID})
		if err != nil {
			return 0, err
		}
		return response.Header.Revision, nil
	})
	require.Equal(t, forwarded, b.ForwardedRPCCount(), "Range freshness is local, not forwarding")
	// The preceding Range has caught B up, so the forwarded read-only Txn's
	// response watermark does not wait for B's long-interval periodic poller.
	txn, err := kvB.Txn(ctx, &etcdserverpb.TxnRequest{Success: []*etcdserverpb.RequestOp{{Request: &etcdserverpb.RequestOp_RequestRange{RequestRange: &etcdserverpb.RangeRequest{Key: []byte("fresh/b")}}}}})
	require.NoError(t, err)
	require.Len(t, txn.Responses, 1)
	require.Equal(t, "two", string(txn.Responses[0].GetResponseRange().Kvs[0].Value))
}
