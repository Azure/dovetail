// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
	"github.com/Azure/dovetail/proto/etcd/mvccpb"
)

func TestPollSharedPredecessorSurvivesAllConsumers(t *testing.T) {
	t.Parallel()
	baselineKey, baselineValue := []byte("key"), []byte("baseline")
	baseline := &backend.Event{EventID: 9, Key: baselineKey, Value: baselineValue, CreateRevision: 2, ModRevision: 4, Version: 3, LeaseID: 77}
	entries := []backend.WatchIndexEntry{
		{EventKey: []byte("key"), EventValue: []byte("pending"), Revision: 10, ModRevision: 10, Sequence: 1, Version: 4, PrevEventID: 9},
		{EventKey: []byte("key"), EventType: backend.EventTypeDelete, Revision: 10, ModRevision: 10, Sequence: 2, Version: 4, PrevEventID: 9},
	}
	fetches := 0
	mock := &mockBackendSnapshot{
		scanWatchIndexFn: func(context.Context, backend.WatchPatternType, []byte, int64, int64, int64, int) (backend.WatchIndexIterator, error) {
			return newMockWatchIndexIterator(entries), nil
		},
		batchGetEventsByIDsFn: func(_ context.Context, ids []int64) (map[int64]*backend.Event, error) {
			fetches++
			require.Equal(t, []int64{9}, ids)
			return map[int64]*backend.Event{9: baseline}, nil
		},
	}
	store := &mockBroadcasterStorer{revisionFn: func() int64 { return 10 }, safeRevisionFn: func() int64 { return 10 }, snapshotFn: func(context.Context) (*Snapshot, error) { return NewSnapshot(mock), nil }}
	b := NewBroadcaster(store).(*DefaultBroadcaster)
	require.NoError(t, b.Open(t.Context()))
	defer b.Close()
	w := NewWatcherInfo(1, 1, []byte("key"), nil, true, false, nil)
	defer w.Cancel()
	w.SetLastDeliveredRevision(9)
	_, err := b.pollEventsForWatcher(t.Context(), w)
	require.NoError(t, err)
	require.Equal(t, 1, fetches)
	// Both source events and preframed responses outlive the poll-owned map.
	baselineKey[0] = 'x'
	baselineValue[0] = 'x'
	for range 2 {
		msg, ok := w.tryReceive()
		require.True(t, ok)
		for _, response := range []*etcdserverpb.WatchResponse{{Events: []*mvccpb.Event{msg.event}}, {}} {
			if len(response.Events) == 0 {
				require.NoError(t, response.UnmarshalVT(msg.framed))
			}
			require.Len(t, response.Events, 1)
			prev := response.Events[0].PrevKv
			require.NotNil(t, prev)
			require.Equal(t, "key", string(prev.Key))
			require.Equal(t, "baseline", string(prev.Value))
			require.Equal(t, int64(4), prev.ModRevision)
			require.Equal(t, int64(3), prev.Version)
			require.Equal(t, int64(77), prev.Lease)
		}
	}
}
