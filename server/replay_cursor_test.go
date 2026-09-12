// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/pkg/etcderrors"
	"github.com/Azure/dovetail/proto/etcd/mvccpb"
)

type replayCursorCall struct {
	min, max, after int64
	limit, raw      int
	key, rangeEnd   []byte
}

// The legacy mock applies key/revision predicates before the raw storage limit.
// Only the cursor-capable wrapper additionally applies the tuple predicate.
type replayLegacySnapshot struct {
	backend.Snapshot
	events     []*backend.Event
	calls      []replayCursorCall
	scanErr    error
	closed     bool
	closeCount int
}

func (s *replayLegacySnapshot) Close() error {
	s.closed = true
	s.closeCount++
	return nil
}

func (s *replayLegacySnapshot) ForEachEventInRevisionRangeFiltered(ctx context.Context, min, max int64, limit int, key, rangeEnd []byte, fn func(*backend.Event) bool) error {
	return s.scan(ctx, min, max, 0, limit, key, rangeEnd, fn)
}

func (s *replayLegacySnapshot) scan(ctx context.Context, min, max, after int64, limit int, key, rangeEnd []byte, fn func(*backend.Event) bool) error {
	call := replayCursorCall{min: min, max: max, after: after, limit: limit, key: bytes.Clone(key), rangeEnd: bytes.Clone(rangeEnd)}
	defer func() { s.calls = append(s.calls, call) }()
	for _, event := range s.events {
		if err := ctx.Err(); err != nil {
			return err
		}
		if event.Revision < min || event.Revision > max || (event.Revision == min && event.EventID <= after) {
			continue
		}
		if key != nil && ((rangeEnd == nil && !bytes.Equal(event.Key, key)) ||
			(rangeEnd != nil && (bytes.Compare(event.Key, key) < 0 || bytes.Compare(event.Key, rangeEnd) >= 0))) {
			continue
		}
		call.raw++
		if !fn(event) || (limit > 0 && call.raw >= limit) {
			break
		}
	}
	return s.scanErr
}

type replayCursorSnapshot struct{ *replayLegacySnapshot }

func (s *replayCursorSnapshot) ForEachEventInRevisionRangeFilteredAfter(ctx context.Context, min, max, after int64, limit int, key, rangeEnd []byte, fn func(*backend.Event) bool) error {
	return s.scan(ctx, min, max, after, limit, key, rangeEnd, fn)
}

func replayCursorEvents(n int) []*backend.Event {
	events := make([]*backend.Event, n)
	for i := range events {
		events[i] = &backend.Event{
			Revision: 10, EventID: int64(101 + i), ModRevision: 9,
			Key: []byte(fmt.Sprintf("/key/%d", i)), Value: []byte(fmt.Sprintf("value-%d", i)),
			EventType: backend.EventTypePut, CreateRevision: 5, Version: 2,
			PrevEventID: int64(51 + i), PrevKvValue: []byte("previous"),
			PrevKvCreateRevision: 5, PrevKvModRevision: 8, PrevKvVersion: 1, PrevKvLease: 7,
		}
	}
	return events
}

func TestRevisionsFilteredAfter(t *testing.T) {
	t.Parallel()
	scanErr := errors.New("terminal storage error")
	callbackErr := errors.New("callback error")
	tests := []struct {
		name        string
		capable     bool
		after       int64
		limit       int
		stop        bool
		callbackErr error
		scanErr     error
		wantErr     error
		wantIDs     []int64
		wantRaw     int
	}{
		{name: "capability cursor before limit", capable: true, after: 104, limit: 2, wantIDs: []int64{105, 106}, wantRaw: 2},
		{name: "capability callback stop", capable: true, limit: 2, stop: true, wantIDs: []int64{101}, wantRaw: 1},
		{name: "capability callback error", capable: true, limit: 2, callbackErr: callbackErr, wantErr: callbackErr, wantIDs: []int64{101}, wantRaw: 1},
		{name: "capability storage error takes precedence", capable: true, limit: 2, callbackErr: callbackErr, scanErr: scanErr, wantErr: scanErr, wantIDs: []int64{101}, wantRaw: 1},
		{name: "legacy bounded full page", after: 102, limit: 2, wantIDs: []int64{103, 104}, wantRaw: 4},
		{name: "legacy stops at eligible limit", limit: 2, wantIDs: []int64{101, 102}, wantRaw: 2},
		{name: "legacy ambiguous zero eligible", after: 104, limit: 2, wantErr: errEventCursorUnsupported, wantRaw: 4},
		{name: "legacy ambiguous one eligible", after: 103, limit: 2, wantIDs: []int64{104}, wantErr: errEventCursorUnsupported, wantRaw: 4},
		{name: "legacy callback stop at raw limit", after: 103, limit: 2, stop: true, wantIDs: []int64{104}, wantRaw: 4},
		{name: "legacy storage error after callback stop at raw limit", after: 103, limit: 2, stop: true, scanErr: scanErr, wantErr: scanErr, wantIDs: []int64{104}, wantRaw: 4},
		{name: "legacy callback error at raw limit", after: 103, limit: 2, callbackErr: callbackErr, wantErr: callbackErr, wantIDs: []int64{104}, wantRaw: 4},
		{name: "legacy storage error precedes callback error at raw limit", after: 103, limit: 2, callbackErr: callbackErr, scanErr: scanErr, wantErr: scanErr, wantIDs: []int64{104}, wantRaw: 4},
		{name: "legacy exhausted below raw limit", after: 106, limit: 4, wantRaw: 6},
		{name: "legacy callback stop", limit: 2, stop: true, wantIDs: []int64{101}, wantRaw: 1},
		{name: "legacy callback error", limit: 2, callbackErr: callbackErr, wantErr: callbackErr, wantIDs: []int64{101}, wantRaw: 1},
		{name: "legacy storage error before full page success", limit: 2, scanErr: scanErr, wantErr: scanErr, wantIDs: []int64{101, 102}, wantRaw: 2},
		{name: "legacy storage error before ambiguity", after: 104, limit: 2, scanErr: scanErr, wantErr: scanErr, wantRaw: 4},
		{name: "legacy overflow rejected", limit: math.MaxInt/2 + 1, wantErr: errEventCursorUnsupported},
		{name: "legacy unlimited rejected", limit: 0, wantErr: errEventCursorUnsupported},
		{name: "legacy negative limit rejected", limit: -1, wantErr: errEventCursorUnsupported},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			legacy := &replayLegacySnapshot{events: replayCursorEvents(6), scanErr: tt.scanErr}
			var storage backend.Snapshot = legacy
			if tt.capable {
				storage = &replayCursorSnapshot{legacy}
			}
			var ids []int64
			err := NewSnapshot(storage).RevisionsFilteredAfter(context.Background(), 10, 20, tt.after, tt.limit, []byte("/key/"), []byte("/key0"), func(key []byte, entry PackedRevisionEntry) (bool, error) {
				ids = append(ids, entry.EventID())
				assert.Equal(t, entry.Key(), key)
				assert.Equal(t, snapshotEventToPackedEntry(legacy.events[entry.EventID()-101]), entry)
				return !tt.stop, tt.callbackErr
			})
			require.ErrorIs(t, err, tt.wantErr)
			assert.Equal(t, tt.wantIDs, ids)
			if tt.wantRaw == 0 {
				require.Empty(t, legacy.calls)
				return
			}
			wantLimit, wantAfter := 2*tt.limit, int64(0)
			if tt.capable {
				wantLimit, wantAfter = tt.limit, tt.after
			}
			assert.Equal(t, []replayCursorCall{{min: 10, max: 20, after: wantAfter, limit: wantLimit, raw: tt.wantRaw, key: []byte("/key/"), rangeEnd: []byte("/key0")}}, legacy.calls)
		})
	}
}

func TestSendHistoricalEvents_ReplayCursor(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name     string
		count    int
		filtered bool
	}{
		{name: "five same revision", count: 5},
		{name: "exactly full final page", count: 6},
		{name: "all type filtered pages", count: 5, filtered: true},
		{name: "all type filtered full final page", count: 6, filtered: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			storage := &replayCursorSnapshot{&replayLegacySnapshot{events: replayCursorEvents(tt.count)}}
			store := &mockBroadcasterStorer{
				revisionFn: func() int64 { return 20 }, safeRevisionFn: func() int64 { return 20 },
				snapshotFn: func(context.Context) (*Snapshot, error) {
					if len(storage.calls) > 0 {
						require.True(t, storage.closed)
					}
					storage.closed = false
					return NewSnapshot(storage), nil
				},
			}
			b := NewBroadcaster(store).(*DefaultBroadcaster)
			b.watchIndexScanLimit = 2
			b.sendReadyHook = func(*WatcherInfo) { assert.True(t, storage.closed, "snapshot must close before delivery") }
			var filters []mvccpb.Event_EventType
			if tt.filtered {
				filters = []mvccpb.Event_EventType{mvccpb.DELETE}
			}
			w := NewWatcherInfo(1, 5, []byte("/key/"), []byte("/key0"), true, false, filters)
			defer w.Cancel()
			w.SetLastDeliveredCursor(5, 777) // Watch-index sequence is not an event ID.
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			require.NoError(t, b.sendHistoricalEvents(ctx, w))
			var wantCalls []replayCursorCall
			for offset := 0; offset <= tt.count; offset += 2 {
				minRev, after := int64(5), int64(0)
				if offset > 0 {
					minRev, after = 10, int64(100+offset)
				}
				wantCalls = append(wantCalls, replayCursorCall{min: minRev, max: 20, after: after, limit: 2, raw: min(2, tt.count-offset), key: w.Key(), rangeEnd: w.RangeEnd()})
			}
			assert.Equal(t, wantCalls, storage.calls)
			assert.Equal(t, len(wantCalls), storage.closeCount)
			if !tt.filtered {
				for _, event := range storage.events {
					msg, ok := w.tryReceive()
					require.True(t, ok)
					assert.Equal(t, event.Key, msg.event.Kv.Key)
					assert.Equal(t, event.Value, msg.event.Kv.Value)
					assert.Equal(t, event.ModRevision, msg.event.Kv.ModRevision)
					require.NotNil(t, msg.event.PrevKv)
					assert.Equal(t, event.PrevKvValue, msg.event.PrevKv.Value)
				}
			}
			assert.Empty(t, w.ch)
			rev, sequence := w.LastDeliveredCursor()
			assert.Equal(t, int64(20), rev)
			assert.Zero(t, sequence, "proven exhaustion hands off a complete live cursor, never an event ID")
		})
	}
}

func TestReplayHistoricalEvents_ReplayCursorFailure(t *testing.T) {
	t.Parallel()
	scanErr := errors.New("cursor scan failed after rows")
	for _, tt := range []struct {
		name    string
		capable bool
	}{
		{name: "cursor scan error", capable: true},
		{name: "legacy ambiguous exhaustion"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			legacy := &replayLegacySnapshot{events: replayCursorEvents(5)}
			var storage backend.Snapshot = legacy
			if tt.capable {
				storage = &replayCursorSnapshot{legacy}
				legacy.scanErr = scanErr
			}
			store := &mockBroadcasterStorer{
				revisionFn: func() int64 { return 20 }, safeRevisionFn: func() int64 { return 20 },
				snapshotFn: func(context.Context) (*Snapshot, error) { return NewSnapshot(storage), nil },
			}
			b := NewBroadcaster(store).(*DefaultBroadcaster)
			b.watchIndexScanLimit = 2
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			w := NewWatcherInfo(1, 5, nil, nil, false, true, nil)
			defer w.Cancel()
			wantErr := errEventCursorUnsupported
			wantDelivered, wantCalls := 4, 3
			if tt.capable {
				wantErr, wantDelivered, wantCalls = scanErr, 0, 1
			}
			require.ErrorIs(t, b.sendHistoricalEvents(ctx, w), wantErr)
			assert.Len(t, w.ch, wantDelivered)
			assert.Len(t, legacy.calls, wantCalls)
			assert.Equal(t, wantCalls, legacy.closeCount)
			assert.Less(t, w.LastDeliveredRevision(), int64(20))
			if !tt.capable {
				assert.Equal(t, []int{2, 4, 4}, []int{legacy.calls[0].raw, legacy.calls[1].raw, legacy.calls[2].raw})
				for _, call := range legacy.calls {
					assert.Equal(t, 4, call.limit)
				}
			}

			// Exercise the existing failure owner: no bookmark or live poller.
			w2 := NewWatcherInfo(2, 5, nil, nil, false, true, nil)
			defer w2.Cancel()
			w2.setReplaying(true)
			b.wg.Add(1)
			b.replayHistoricalEvents(ctx, w2)
			b.wg.Wait()
			require.Len(t, w2.cancelCh, 1)
			assert.ErrorIs(t, <-w2.cancelCh, etcderrors.ErrGRPCWatchCanceled)
			assert.Nil(t, w2.patternPoller.Load())
			assert.False(t, w2.isReplaying())
			assert.Len(t, w2.ch, wantDelivered)
			assert.Less(t, w2.LastDeliveredRevision(), int64(20))
			assert.Equal(t, ReplayStats{ReplayErrors: 1}, b.ReplayStats())
		})
	}
}
