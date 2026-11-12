// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCollectRevisionStats_EffectiveWatcherCap(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		newAPI  bool
		bound   int64
		present bool
		legacy  int64
		want    int64
	}{
		{name: "new absent ignores legacy", newAPI: true, legacy: 50},
		{name: "new active zero", newAPI: true, present: true, legacy: 50},
		{name: "new inclusive bound", newAPI: true, bound: 20, present: true, legacy: 50, want: 20},
		{name: "legacy effective bound not cursor", legacy: 50, want: 49},
		{name: "legacy active zero cap", legacy: 1},
		{name: "no active watchers"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			store := openTestAdminStore(t)
			s := &Store{}
			s.SetMinActiveRevisionFn(func() int64 {
				assert.False(t, tt.newAPI)
				return tt.legacy
			})
			if tt.newAPI {
				s.SetMinActiveCompactionBoundFn(func() (int64, bool) { return tt.bound, tt.present })
			}
			collector := &AdminCollector{store: store, server: &Server{store: s}}
			collector.collectRevisionStats(context.Background())
			raw, err := store.ReadLatest(categoryRevision)
			require.NoError(t, err)
			var snap RevisionSnapshot
			require.NoError(t, json.Unmarshal(raw, &snap))
			assert.Equal(t, tt.want, snap.WatcherCapRevision)
			var fields map[string]json.RawMessage
			require.NoError(t, json.Unmarshal(raw, &fields))
			assert.Contains(t, fields, "watcher_cap_revision")
			assert.NotContains(t, fields, "watcher_cap_present", "preserve the JSON schema")
		})
	}
}

type adminHealthBroadcaster struct {
	Broadcaster
	health []WatcherHealthSnap
}

func (b *adminHealthBroadcaster) WatcherHealthStats() []WatcherHealthSnap {
	return b.health
}

type adminDeliveryStatsBroadcaster struct {
	*adminHealthBroadcaster
	stats WatchDeliveryStats
}

func (b *adminDeliveryStatsBroadcaster) WatchDeliveryStats() WatchDeliveryStats {
	return b.stats
}

func TestCollectWatchStats_DeliveryProvider(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		provider       bool
		nilBroadcaster bool
		streams        int64
		wantRatio      float64
	}{
		{name: "provider multiplexed", provider: true, streams: 1, wantRatio: 3},
		{name: "provider fractional ratio", provider: true, streams: 2, wantRatio: 1.5},
		{name: "provider no streams", provider: true},
		{name: "without provider", streams: 3, wantRatio: 1},
		{name: "startup without broadcaster", nilBroadcaster: true, streams: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			health := &adminHealthBroadcaster{health: []WatcherHealthSnap{
				{EventsDelivered: 11, DeliveryErrors: 2, EventsDropped: 3},
				{EventsDelivered: 7, DeliveryErrors: 1, EventsDropped: 2},
				{},
			}}
			var broadcaster Broadcaster = health
			var wantDelivery WatchDeliveryStats
			provider := &adminDeliveryStatsBroadcaster{adminHealthBroadcaster: health}
			if tt.provider {
				wantDelivery = WatchDeliveryStats{
					ChannelFullEpisodes: 12, ChannelRecovered: 4, CurrentBlocked: 2, DeliveryStalls: 5,
				}
				provider.stats = wantDelivery
				broadcaster = provider
			}
			if tt.nilBroadcaster {
				broadcaster = nil
			}
			store := openTestAdminStore(t)
			srv := &Server{store: &mockBroadcasterStorer{}, broadcaster: broadcaster}
			srv.activeWatchStreams.Store(tt.streams)
			collector := &AdminCollector{store: store, server: srv}

			for _, removed := range []bool{false, true} {
				if removed {
					health.health = nil
					provider.stats.CurrentBlocked = 0
					wantDelivery.CurrentBlocked = 0
				}
				collector.collectWatchStats()
				raw, err := store.ReadLatest(categoryWatch)
				require.NoError(t, err)
				require.NotNil(t, raw)
				var snap WatchSnapshot
				require.NoError(t, json.Unmarshal(raw, &snap))
				assert.Equal(t, int(tt.streams), snap.ActiveStreams)
				assert.Equal(t, wantDelivery.DeliveryStalls, snap.DeliveryStalls, "stalls survive watcher removal")
				assert.Equal(t, wantDelivery.ChannelFullEpisodes, snap.ChannelFullEpisodes)
				assert.Equal(t, wantDelivery.ChannelRecovered, snap.ChannelRecovered)
				assert.Equal(t, wantDelivery.CurrentBlocked, snap.BlockedWatchers)
				if removed || tt.nilBroadcaster {
					assert.Zero(t, snap.ActiveWatchers)
					assert.Zero(t, snap.WatchersPerStream)
					assert.Zero(t, snap.EventsDelivered)
					assert.Zero(t, snap.DeliveryErrors)
					assert.Zero(t, snap.EventsDropped)
				} else {
					assert.Equal(t, 3, snap.ActiveWatchers)
					assert.Equal(t, tt.wantRatio, snap.WatchersPerStream)
					assert.Equal(t, int64(18), snap.EventsDelivered)
					assert.Equal(t, int64(3), snap.DeliveryErrors)
					assert.Equal(t, int64(5), snap.EventsDropped)
				}
				var fields map[string]json.RawMessage
				require.NoError(t, json.Unmarshal(raw, &fields))
				assert.Contains(t, fields, "delivery_stalls")
				assert.Contains(t, fields, "watchers_per_stream")
				assert.Contains(t, fields, "channel_full_episodes")
				assert.Contains(t, fields, "channel_recovered")
				assert.Contains(t, fields, "blocked_watchers")
			}
		})
	}
}

func TestCollectWatchStats_StreamFailureLifetime(t *testing.T) {
	t.Parallel()

	store := openTestAdminStore(t)
	storer := &mockBroadcasterStorer{}
	srv := &Server{store: storer}
	srv.watchStreamDeliveryStalls.Store(2)
	srv.watchStreamSendTimeouts.Store(3)
	srv.watchStreamSendErrors.Store(7)
	provider := &adminDeliveryStatsBroadcaster{
		adminHealthBroadcaster: &adminHealthBroadcaster{},
		stats:                  WatchDeliveryStats{DeliveryStalls: 5},
	}
	tests := []struct {
		name        string
		server      *Server
		broadcaster Broadcaster
		wantStalls  int64
		wantStream  watchStreamFailureStats
	}{
		{"with provider", srv, provider, 5, watchStreamFailureStats{2, 3, 7}},
		{"without provider", srv, &adminHealthBroadcaster{}, 0, watchStreamFailureStats{2, 3, 7}},
		{"without broadcaster", srv, nil, 0, watchStreamFailureStats{2, 3, 7}},
		{"new server", &Server{store: storer}, provider, 5, watchStreamFailureStats{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Sequential snapshots reuse the store and recreate only the collector.
			tt.server.broadcaster = tt.broadcaster
			collector := &AdminCollector{store: store, server: tt.server}
			collector.collectWatchStats()
			raw, err := store.ReadLatest(categoryWatch)
			require.NoError(t, err)
			require.NotNil(t, raw)
			var snap WatchSnapshot
			require.NoError(t, json.Unmarshal(raw, &snap))
			assert.Equal(t, tt.wantStalls, snap.DeliveryStalls)
			assert.Equal(t, tt.wantStream.DeliveryStalls, snap.StreamFailureDeliveryStall)
			assert.Equal(t, tt.wantStream.SendTimeouts, snap.StreamFailureSendTimeout)
			assert.Equal(t, tt.wantStream.SendErrors, snap.StreamFailureSendError)
			var fields map[string]json.RawMessage
			require.NoError(t, json.Unmarshal(raw, &fields))
			assert.Contains(t, fields, "stream_failure_delivery_stall")
			assert.Contains(t, fields, "stream_failure_send_timeout")
			assert.Contains(t, fields, "stream_failure_send_error")
		})
	}
}

type fakePoolStat struct{}

func (fakePoolStat) TotalConns() int32              { return 5 }
func (fakePoolStat) AcquiredConns() int32           { return 2 }
func (fakePoolStat) IdleConns() int32               { return 3 }
func (fakePoolStat) MaxConns() int32                { return 10 }
func (fakePoolStat) AcquireCount() int64            { return 100 }
func (fakePoolStat) AcquireDuration() time.Duration { return time.Millisecond }
func (fakePoolStat) EmptyAcquireCount() int64       { return 7 }
func (fakePoolStat) CanceledAcquireCount() int64    { return 4 }

func TestPoolStatToEntryJSON(t *testing.T) {
	t.Parallel()
	entry := poolStatToEntry(fakePoolStat{})
	entry.MinConns = 1
	data, err := json.Marshal(entry)
	require.NoError(t, err)
	var got map[string]any
	require.NoError(t, json.Unmarshal(data, &got))
	assert.Equal(t, map[string]any{
		"total_conns":            float64(5),
		"acquired_conns":         float64(2),
		"idle_conns":             float64(3),
		"max_conns":              float64(10),
		"min_conns":              float64(1),
		"acquire_count":          float64(100),
		"acquire_duration_ns":    float64(time.Millisecond),
		"empty_acquire_count":    float64(7),
		"canceled_acquire_count": float64(4),
	}, got)
}
