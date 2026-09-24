// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package test

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// TestWatchDefaultRevisionIsNotSplit compares the default watch's
// client-visible revision boundary with real etcd. A partial first response
// lets a reconnect resume at the next revision and miss the remaining events.
func TestWatchDefaultRevisionIsNotSplit(t *testing.T) {
	// mustSetup owns fixed ports and a shared PostgreSQL fixture; do not parallelize.
	cli := mustSetup(t)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	prefix := t.Name() + "/"
	for i := range 3 {
		_, err := cli.Put(ctx, fmt.Sprintf("%s%d", prefix, i), "value")
		require.NoError(t, err)
	}
	watcher := clientv3.NewWatcher(cli)
	defer watcher.Close()
	ch := watcher.Watch(ctx, prefix, clientv3.WithPrefix(), clientv3.WithCreatedNotify())
	select {
	case created, ok := <-ch:
		require.True(t, ok)
		require.NoError(t, created.Err())
		require.True(t, created.Created)
	case <-ctx.Done():
		t.Fatal("prefix watch was not created: ", ctx.Err())
	}
	deleted, err := cli.Delete(ctx, prefix, clientv3.WithPrefix())
	require.NoError(t, err)
	require.Equal(t, int64(3), deleted.Deleted)
	select {
	case response, ok := <-ch:
		require.True(t, ok)
		require.NoError(t, response.Err())
		require.Len(t, response.Events, 3, "a default watch must deliver one complete revision per response")
		require.Equal(t, deleted.Header.Revision, response.Header.Revision)
		seen := make(map[string]struct{}, 3)
		for _, event := range response.Events {
			require.Equal(t, clientv3.EventTypeDelete, event.Type)
			require.Equal(t, deleted.Header.Revision, event.Kv.ModRevision)
			seen[string(event.Kv.Key)] = struct{}{}
		}
		require.Len(t, seen, 3)
	case <-ctx.Done():
		t.Fatal("no range-delete watch response: ", ctx.Err())
	}
}

func TestWatchOptInFragmentsMergeBeforeDelivery(t *testing.T) {
	// Three previous values exceed etcd's default request-size-plus-overhead
	// fragment threshold, while each individual Put remains below the limit.
	cli := mustSetup(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	prefix := t.Name() + "/"
	const valueSize = 750 << 10
	for i := range 3 {
		_, err := cli.Put(ctx, fmt.Sprintf("%s%d", prefix, i), string(bytes.Repeat([]byte{byte('a' + i)}, valueSize)))
		require.NoError(t, err)
	}
	watcher := clientv3.NewWatcher(cli)
	defer watcher.Close()
	ch := watcher.Watch(ctx, prefix, clientv3.WithPrefix(), clientv3.WithPrevKV(), clientv3.WithFragment(), clientv3.WithCreatedNotify())
	select {
	case created, ok := <-ch:
		require.True(t, ok)
		require.NoError(t, created.Err())
		require.True(t, created.Created)
	case <-ctx.Done():
		t.Fatal("fragment-enabled watch was not created: ", ctx.Err())
	}
	deleted, err := cli.Delete(ctx, prefix, clientv3.WithPrefix())
	require.NoError(t, err)
	require.Equal(t, int64(3), deleted.Deleted)
	select {
	case response, ok := <-ch:
		require.True(t, ok)
		require.NoError(t, response.Err())
		require.Len(t, response.Events, 3, "clientv3 must merge all fragments before delivering the revision")
		require.Equal(t, deleted.Header.Revision, response.Header.Revision)
		for _, event := range response.Events {
			require.Equal(t, clientv3.EventTypeDelete, event.Type)
			require.Equal(t, deleted.Header.Revision, event.Kv.ModRevision)
			require.NotNil(t, event.PrevKv)
			require.Len(t, event.PrevKv.Value, valueSize)
		}
	case <-ctx.Done():
		t.Fatal("no merged range-delete watch response: ", ctx.Err())
	}
}

func TestWatchOptInFragmentWireSequence(t *testing.T) {
	cli := mustSetup(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	prefix := t.Name() + "/"
	const valueSize = 750 << 10
	for i := range 3 {
		_, err := cli.Put(ctx, fmt.Sprintf("%s%d", prefix, i), string(bytes.Repeat([]byte{byte('a' + i)}, valueSize)))
		require.NoError(t, err)
	}
	stream, err := etcdserverpb.NewWatchClient(cli.ActiveConnection()).Watch(ctx)
	require.NoError(t, err)
	defer stream.CloseSend() //nolint:errcheck // context cancellation owns teardown
	require.NoError(t, stream.Send(&etcdserverpb.WatchRequest{RequestUnion: &etcdserverpb.WatchRequest_CreateRequest{
		CreateRequest: &etcdserverpb.WatchCreateRequest{
			Key: []byte(prefix), RangeEnd: []byte(clientv3.GetPrefixRangeEnd(prefix)), PrevKv: true, Fragment: true,
		},
	}}))
	created, err := stream.Recv()
	require.NoError(t, err)
	require.True(t, created.Created)
	deleted, err := cli.Delete(ctx, prefix, clientv3.WithPrefix())
	require.NoError(t, err)
	require.Equal(t, int64(3), deleted.Deleted)
	var pieces []*etcdserverpb.WatchResponse
	var events int
	for {
		piece, recvErr := stream.Recv()
		require.NoError(t, recvErr)
		require.Equal(t, deleted.Header.Revision, piece.Header.Revision)
		require.Equal(t, created.WatchId, piece.WatchId)
		require.NotEmpty(t, piece.Events)
		pieces = append(pieces, piece)
		for _, event := range piece.Events {
			require.Equal(t, deleted.Header.Revision, event.Kv.ModRevision)
			require.Len(t, event.PrevKv.Value, valueSize)
			events++
		}
		if !piece.Fragment {
			break
		}
	}
	require.Greater(t, len(pieces), 1, "large opt-in response must be fragmented on the wire")
	require.Equal(t, 3, events)
	for i, piece := range pieces {
		require.Equal(t, i+1 < len(pieces), piece.Fragment)
	}
}

func TestWatchOversizedDefaultRevisionFailsExplicitly(t *testing.T) {
	if os.Getenv("ETCD") == "1" {
		t.Skip("default-watch size guard is Dovetail-specific; etcd sends oversized unfragmented responses")
	}
	cli := mustSetup(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	prefix := t.Name() + "/"
	for i := range 3 {
		_, err := cli.Put(ctx, fmt.Sprintf("%s%d", prefix, i), string(bytes.Repeat([]byte{'x'}, 750<<10)))
		require.NoError(t, err)
	}
	stream, err := etcdserverpb.NewWatchClient(cli.ActiveConnection()).Watch(ctx)
	require.NoError(t, err)
	defer stream.CloseSend() //nolint:errcheck // context cancellation owns teardown
	require.NoError(t, stream.Send(&etcdserverpb.WatchRequest{RequestUnion: &etcdserverpb.WatchRequest_CreateRequest{
		CreateRequest: &etcdserverpb.WatchCreateRequest{
			Key: []byte(prefix), RangeEnd: []byte(clientv3.GetPrefixRangeEnd(prefix)), PrevKv: true,
		},
	}}))
	created, err := stream.Recv()
	require.NoError(t, err)
	require.True(t, created.Created)
	deleted, err := cli.Delete(ctx, prefix, clientv3.WithPrefix())
	require.NoError(t, err)
	require.Equal(t, int64(3), deleted.Deleted)
	response, err := stream.Recv()
	require.NoError(t, err)
	require.Equal(t, created.WatchId, response.WatchId)
	require.True(t, response.Canceled, "must fail rather than deliver a partial revision")
	require.Empty(t, response.Events)
	require.Contains(t, response.CancelReason, "maximum unfragmented response size")
}
