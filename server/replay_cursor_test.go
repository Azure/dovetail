// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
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

type replayCharacterizationScan struct {
	call    replayCursorCall
	storage *replayLegacySnapshot
	release chan struct{}
}

type replayCharacterizationSnapshot struct {
	*replayCursorSnapshot
	entered chan<- replayCharacterizationScan
}

func (s *replayCharacterizationSnapshot) ForEachEventInRevisionRangeFilteredAfter(ctx context.Context, min, max, after int64, limit int, key, rangeEnd []byte, fn func(*backend.Event) bool) error {
	scan := replayCharacterizationScan{
		call:    replayCursorCall{min: min, max: max, after: after, limit: limit, key: bytes.Clone(key), rangeEnd: bytes.Clone(rangeEnd)},
		storage: s.replayLegacySnapshot,
		release: make(chan struct{}),
	}
	// Both gate operations unblock when the owning replay context is cancelled.
	select {
	case s.entered <- scan:
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case <-scan.release:
		return s.replayCursorSnapshot.ForEachEventInRevisionRangeFilteredAfter(ctx, min, max, after, limit, key, rangeEnd, fn)
	case <-ctx.Done():
		return ctx.Err()
	}
}

func TestReplayPageAdmissionFairness(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name   string
		moving bool
		cancel bool
	}{
		{name: "multipage replay yields after each page"},
		{name: "finite advancing safe watermark passes yield", moving: true},
		{name: "cancelling multipage replay releases page", cancel: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			// This deadline bounds failures; no elapsed-time assertion establishes ordering.
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			aCtx, cancelA := context.WithCancel(ctx)
			otherCtx, cancelOther := context.WithCancel(ctx)
			a := NewWatcherInfo(1, 5, []byte("/key/"), []byte("/key0"), false, false, nil)
			other := NewWatcherInfo(2, 5, []byte("/other"), nil, false, false, nil)
			events := replayCursorEvents(5)
			if tt.moving {
				events = replayCursorEvents(9)
				for i := 5; i < len(events); i++ {
					events[i].Revision = int64(20 + 10*((i-5)/2))
					events[i].ModRevision = events[i].Revision
				}
			}
			var safe atomic.Int64
			safe.Store(10)
			entered := make(chan replayCharacterizationScan)
			watermarks := make(chan int64, 1)
			store := &mockBroadcasterStorer{
				revisionFn: safe.Load, safeRevisionFn: safe.Load, watermarkCh: watermarks,
				snapshotFn: func(context.Context) (*Snapshot, error) {
					return NewSnapshot(&replayCharacterizationSnapshot{
						replayCursorSnapshot: &replayCursorSnapshot{&replayLegacySnapshot{events: events}},
						entered:              entered,
					}), nil
				},
			}
			b := NewBroadcaster(store).(*DefaultBroadcaster)
			b.ctx = ctx
			b.replayAdmission = newReplayAdmission(1)
			b.watchIndexScanLimit = 2
			// Successful replay may start a live poller; cleanup cancels and joins it
			// before its fallback timer can issue an unrelated scan.
			b.watcherPollDuration = time.Hour
			var delivered []string
			b.sendReadyHook = func(w *WatcherInfo) {
				// Drain each publication synchronously, so channel backpressure cannot
				// account for admission ordering at the next scan gate.
				msg, ok := w.tryReceive()
				if assert.True(t, ok) && assert.NotNil(t, msg.event) && assert.NotNil(t, msg.event.Kv) {
					delivered = append(delivered, string(msg.event.Kv.Key))
					w.completeDelivery([]int64{msg.storageRevision})
				}
			}
			var workers sync.WaitGroup
			defer func() {
				cancelA()
				cancelOther()
				cancel()
				a.Cancel()
				other.Cancel()
				workers.Wait()
				b.wg.Wait()
			}()
			startReplay := func(replayCtx context.Context, w *WatcherInfo) <-chan struct{} {
				done := make(chan struct{})
				w.setReplaying(true)
				workers.Add(1)
				b.wg.Add(1)
				// Replay exits on exhaustion or cancellation; deferred cleanup joins it.
				go func() {
					defer workers.Done()
					defer close(done)
					b.replayHistoricalEvents(replayCtx, w)
				}()
				return done
			}
			waitScan := func() replayCharacterizationScan {
				t.Helper()
				select {
				case scan := <-entered:
					return scan
				case <-ctx.Done():
					t.Fatal("replay did not enter the next scan: ", ctx.Err())
					return replayCharacterizationScan{}
				}
			}
			waitDone := func(done <-chan struct{}) {
				t.Helper()
				select {
				case <-done:
				case <-ctx.Done():
					t.Fatal("replay did not finish: ", ctx.Err())
				}
			}

			wantCalls := []replayCursorCall{
				{min: 5, max: 10, limit: 2, raw: 2},
				{min: 10, max: 10, after: 102, limit: 2, raw: 2},
				{min: 10, max: 10, after: 104, limit: 2, raw: 1},
			}
			if tt.moving {
				wantCalls = append(wantCalls,
					replayCursorCall{min: 11, max: 20, limit: 2, raw: 2},
					replayCursorCall{min: 20, max: 20, after: 107, limit: 2},
					replayCursorCall{min: 21, max: 30, limit: 2, raw: 2},
					replayCursorCall{min: 30, max: 30, after: 109, limit: 2},
				)
			}
			aDone := startReplay(aCtx, a)
			var otherDone <-chan struct{}
			var scans []replayCharacterizationScan
			for i := range wantCalls {
				wantCalls[i].key, wantCalls[i].rangeEnd = a.Key(), a.RangeEnd()
				scan := waitScan()
				wantEntry := wantCalls[i]
				wantEntry.raw = 0 // Rows are scanned only after the gate is released.
				require.Equal(t, wantEntry, scan.call)
				if i == 0 {
					otherDone = startReplay(otherCtx, other)
					waitReplayAdmission(t, b.replayAdmission, 1, 1)
				}
				// The historical 7ff00d7 implementation held admission for the
				// whole job. This converts the restored, uncommitted characterization
				// into a FIFO proof: B is in the actual queue before A's page ends.
				assert.Empty(t, a.ch)
				if i > 0 {
					assert.Equal(t, 1, scans[i-1].storage.closeCount, "previous page released its snapshot")
				}
				scans = append(scans, scan)
				if tt.cancel && i == len(wantCalls)-1 {
					cancelA() // Leave the scan gated to exercise cancellation-aware release.
					break
				}
				if wantCalls[i].raw < b.watchIndexScanLimit {
					if tt.moving && wantCalls[i].max < 30 {
						safe.Store(wantCalls[i].max + 10)
					}
					// A notification with unchanged SafeRevision ends the final pass
					// without relying on the production settle timer.
					select {
					case watermarks <- safe.Load():
					case <-ctx.Done():
						t.Fatal("replay did not consume the previous watermark: ", ctx.Err())
					}
				}
				close(scan.release)
				if i == 0 {
					otherScan := waitScan()
					require.Equal(t, replayCursorCall{min: 5, max: 10, limit: 2, key: other.Key()}, otherScan.call,
						"B must scan before A's continuation")
					waitReplayAdmission(t, b.replayAdmission, 1, 1)
					assert.Equal(t, 1, scan.storage.closeCount)
					cancelOther()
					waitDone(otherDone)
				}
			}
			waitDone(aDone)
			cancel()
			workers.Wait()
			b.wg.Wait()

			var gotCalls []replayCursorCall
			for _, scan := range scans {
				gotCalls = append(gotCalls, scan.storage.calls...)
				assert.Equal(t, 1, scan.storage.closeCount)
			}
			wantDelivered := len(events)
			if tt.cancel {
				wantCalls = wantCalls[:len(wantCalls)-1]
				wantDelivered = 4
				assert.Less(t, a.LastDeliveredRevision(), safe.Load())
			} else {
				rev, sequence := a.LastDeliveredCursor()
				assert.Equal(t, safe.Load(), rev)
				assert.Zero(t, sequence)
			}
			assert.Equal(t, wantCalls, gotCalls)
			var wantKeys []string
			for _, event := range events[:wantDelivered] {
				wantKeys = append(wantKeys, string(event.Key))
			}
			assert.Equal(t, wantKeys, delivered)
			waitReplayAdmission(t, b.replayAdmission, 0, 0)
			assert.Empty(t, a.cancelCh)
			assert.Empty(t, other.cancelCh)
			assert.Equal(t, ReplayStats{}, b.ReplayStats())
		})
	}
}

// Each subscription is initially empty and independently owned, just like the
// sequencer. Unsubscribe removes and closes it, so reuse and leaks are visible.
type replayPageStore struct {
	*mockBroadcasterStorer
	safe         atomic.Int64
	mu           sync.Mutex
	subs         map[chan int64]bool // Value records externally closed channels.
	subscribed   int
	unsubscribed int
	reads        int
	mode         string
}

func (s *replayPageStore) SubscribeWatermark() chan int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.subscribed++
	if s.mode == "nil" {
		return nil
	}
	ch := make(chan int64, 1)
	if s.subs == nil {
		s.subs = make(map[chan int64]bool)
	}
	s.subs[ch] = false
	return ch
}

func (s *replayPageStore) UnsubscribeWatermark(ch chan int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	closed, exists := s.subs[ch]
	if !exists {
		panic("unsubscribing an unowned replay channel")
	}
	if !closed {
		close(ch)
	}
	delete(s.subs, ch)
	s.unsubscribed++
}

func (s *replayPageStore) SafeRevision() int64 {
	s.mu.Lock()
	s.reads++
	s.mu.Unlock()
	return s.safe.Load()
}

func (s *replayPageStore) notify(payload int64, closeChannels bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for ch, closed := range s.subs {
		if closed {
			continue
		}
		if closeChannels {
			close(ch)
			s.subs[ch] = true
		} else {
			select {
			case ch <- payload:
			default:
			}
		}
	}
}

func assertReplaySubscriptions(t *testing.T, s *replayPageStore, subscribed, unsubscribed, active int) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	assert.Equal(t, subscribed, s.subscribed)
	assert.Equal(t, unsubscribed, s.unsubscribed)
	assert.Len(t, s.subs, active)
}

func startPageReplay(t *testing.T, b *DefaultBroadcaster, ctx context.Context, w *WatcherInfo) <-chan error {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	done := make(chan error, 1)
	var wg sync.WaitGroup
	wg.Add(1)
	// The replay is joined after canceling both owners on every test exit.
	go func() {
		defer wg.Done()
		done <- b.sendHistoricalEvents(ctx, w)
	}()
	t.Cleanup(func() {
		cancel()
		w.Cancel()
		wg.Wait()
	})
	return done
}

func waitReplayScan(t *testing.T, entered <-chan replayCharacterizationScan) replayCharacterizationScan {
	t.Helper()
	select {
	case scan := <-entered:
		return scan
	case <-time.After(5 * time.Second):
		t.Fatal("replay did not enter scan")
		return replayCharacterizationScan{}
	}
}

func waitPageReplay(t *testing.T, done <-chan error) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(5 * time.Second):
		t.Fatal("page replay did not finish")
		return nil
	}
}

func TestReplayPageSubscriptionsGap(t *testing.T) {
	t.Parallel()
	entered := make(chan replayCharacterizationScan)
	events := replayCursorEvents(6)
	events[5].Revision, events[5].ModRevision = 20, 20
	store := &replayPageStore{mockBroadcasterStorer: &mockBroadcasterStorer{
		snapshotFn: func(context.Context) (*Snapshot, error) {
			return NewSnapshot(&replayCharacterizationSnapshot{
				replayCursorSnapshot: &replayCursorSnapshot{&replayLegacySnapshot{events: events}}, entered: entered,
			}), nil
		},
	}}
	store.safe.Store(10)
	b := NewBroadcaster(store).(*DefaultBroadcaster)
	b.replayAdmission = newReplayAdmission(1)
	b.watchIndexScanLimit = 2
	w := NewWatcherInfo(1, 5, nil, nil, false, false, nil)
	aDone := startPageReplay(t, b, t.Context(), w)
	a1 := waitReplayScan(t, entered)
	assertReplaySubscriptions(t, store, 1, 0, 1)

	// B is an actual queued replay, not a synthetic semaphore occupant.
	other := NewWatcherInfo(2, 5, []byte("/other"), nil, false, false, nil)
	bCtx, cancelB := context.WithCancel(t.Context())
	defer cancelB()
	bDone := startPageReplay(t, b, bCtx, other)
	waitReplayAdmission(t, b.replayAdmission, 1, 1)
	assertReplaySubscriptions(t, store, 1, 0, 1)
	close(a1.release)
	b1 := waitReplayScan(t, entered)
	require.Equal(t, other.Key(), b1.call.key)
	waitReplayAdmission(t, b.replayAdmission, 1, 1)
	assertReplaySubscriptions(t, store, 2, 1, 1)
	// Advance while A is unsubscribed. There can be no notification for A.
	store.safe.Store(20)
	cancelB()
	require.ErrorIs(t, waitPageReplay(t, bDone), context.Canceled)
	a2 := waitReplayScan(t, entered)
	require.Equal(t, replayCursorCall{min: 10, max: 10, after: 102, limit: 2}, a2.call)
	assertReplaySubscriptions(t, store, 3, 2, 1)
	close(a2.release)
	a3 := waitReplayScan(t, entered)
	require.Equal(t, replayCursorCall{min: 10, max: 10, after: 104, limit: 2}, a3.call)
	assertReplaySubscriptions(t, store, 4, 3, 1)
	close(a3.release)
	// A remembered the gap advance through every remaining page of H=10,
	// and re-enters FIFO to scan (H,20] without needing a settle notification.
	a4 := waitReplayScan(t, entered)
	require.Equal(t, replayCursorCall{min: 11, max: 20, limit: 2}, a4.call)
	assertReplaySubscriptions(t, store, 5, 4, 1)
	store.notify(-1, false) // Stale payload must trigger an authoritative read.
	close(a4.release)
	require.NoError(t, waitPageReplay(t, aDone))
	assertReplaySubscriptions(t, store, 5, 5, 0)
	waitReplayAdmission(t, b.replayAdmission, 0, 0)
	for _, e := range events {
		msg, ok := w.tryReceive()
		require.True(t, ok)
		require.Equal(t, e.Key, msg.event.Kv.Key)
	}
	assert.Empty(t, w.ch)
	assert.Equal(t, int64(20), w.LastDeliveredRevision())
	for _, scan := range []replayCharacterizationScan{a1, b1, a2, a3, a4} {
		assert.Equal(t, 1, scan.storage.closeCount)
	}
}

func TestReplayPageSubscriptionSettle(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"unchanged notification", "coalesced stale advance", "closed", "closed advance", "nil", "unnotified timeout", "replay cancellation", "watcher cancellation"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			entered := make(chan replayCharacterizationScan)
			store := &replayPageStore{mode: mode, mockBroadcasterStorer: &mockBroadcasterStorer{
				snapshotFn: func(context.Context) (*Snapshot, error) {
					return NewSnapshot(&replayCharacterizationSnapshot{
						replayCursorSnapshot: &replayCursorSnapshot{&replayLegacySnapshot{}}, entered: entered,
					}), nil
				},
			}}
			store.safe.Store(10)
			b := NewBroadcaster(store).(*DefaultBroadcaster)
			b.replayAdmission = newReplayAdmission(1)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			w := NewWatcherInfo(1, 5, nil, nil, false, false, nil)
			done := startPageReplay(t, b, ctx, w)
			scan := waitReplayScan(t, entered)
			advance := mode == "coalesced stale advance" || mode == "closed advance"
			if advance || mode == "unnotified timeout" {
				store.safe.Store(20)
			}
			switch mode {
			case "unchanged notification", "coalesced stale advance":
				store.notify(-1, false)
				store.notify(-2, false)
			case "closed", "closed advance":
				store.notify(0, true)
			}
			close(scan.release)
			if advance {
				next := waitReplayScan(t, entered)
				require.Equal(t, int64(11), next.call.min)
				require.Equal(t, int64(20), next.call.max)
				assertReplaySubscriptions(t, store, 2, 1, 1)
				store.notify(0, false)
				close(next.release)
			}
			if mode == "replay cancellation" || mode == "watcher cancellation" {
				// Slot release proves DB work and publication ended before cancel.
				waitReplayAdmission(t, b.replayAdmission, 0, 0)
				assertReplaySubscriptions(t, store, 1, 0, 1)
				if mode == "replay cancellation" {
					cancel()
				} else {
					w.Cancel()
				}
				require.ErrorIs(t, waitPageReplay(t, done), context.Canceled)
			} else {
				require.NoError(t, waitPageReplay(t, done))
			}
			wantSubscriptions := 1
			if advance {
				wantSubscriptions = 2
			}
			wantUnsubscribed := wantSubscriptions
			if mode == "nil" {
				wantUnsubscribed = 0
			}
			assertReplaySubscriptions(t, store, wantSubscriptions, wantUnsubscribed, 0)
			waitReplayAdmission(t, b.replayAdmission, 0, 0)
			wantRevision := int64(10)
			if advance {
				wantRevision = 20
			}
			assert.Equal(t, wantRevision, w.LastDeliveredRevision())
			if mode == "nil" || mode == "unnotified timeout" {
				store.mu.Lock()
				assert.Equal(t, 1, store.reads, "timeout must not sample an unnotified advance")
				store.mu.Unlock()
			}
		})
	}
}

func TestReplayPageReleasedBeforeSettle(t *testing.T) {
	t.Parallel()
	entered := make(chan replayCharacterizationScan)
	store := &replayPageStore{mockBroadcasterStorer: &mockBroadcasterStorer{
		snapshotFn: func(context.Context) (*Snapshot, error) {
			return NewSnapshot(&replayCharacterizationSnapshot{
				replayCursorSnapshot: &replayCursorSnapshot{&replayLegacySnapshot{}}, entered: entered,
			}), nil
		},
	}}
	store.safe.Store(10)
	b := NewBroadcaster(store).(*DefaultBroadcaster)
	b.replayAdmission = newReplayAdmission(1)
	a := NewWatcherInfo(1, 5, []byte("A"), nil, false, false, nil)
	aDone := startPageReplay(t, b, t.Context(), a)
	aScan := waitReplayScan(t, entered)
	bw := NewWatcherInfo(2, 5, []byte("B"), nil, false, false, nil)
	bDone := startPageReplay(t, b, t.Context(), bw)
	waitReplayAdmission(t, b.replayAdmission, 1, 1)
	assertReplaySubscriptions(t, store, 1, 0, 1)
	close(aScan.release)
	bScan := waitReplayScan(t, entered)
	require.Equal(t, bw.Key(), bScan.call.key)
	// Two subscriptions with K=1: A retains only its settle subscription and
	// B owns the page slot. No strict subscriber-count bound is asserted.
	assertReplaySubscriptions(t, store, 2, 0, 2)
	select {
	case <-aDone:
		t.Fatal("A should still be settling while B enters storage")
	default:
	}
	store.notify(10, false)
	close(bScan.release)
	require.NoError(t, waitPageReplay(t, aDone))
	require.NoError(t, waitPageReplay(t, bDone))
	assertReplaySubscriptions(t, store, 2, 2, 0)
	waitReplayAdmission(t, b.replayAdmission, 0, 0)
}

type replayCloseGateSnapshot struct {
	*replayCursorSnapshot
	ctx     context.Context
	entered chan<- struct{}
	release <-chan struct{}
}

func (s *replayCloseGateSnapshot) Close() error {
	select {
	case s.entered <- struct{}{}:
	case <-s.ctx.Done():
	}
	select {
	case <-s.release:
	case <-s.ctx.Done():
	}
	return s.replayCursorSnapshot.Close()
}

func TestReplayPageLeaseCoversCloseAndPublication(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	closeEntered := make(chan struct{}, 2)
	closeRelease := make(chan struct{})
	published := make(chan *WatcherInfo, 2)
	var snapshots atomic.Int64
	scanErr := errors.New("next replay entered snapshot")
	store := &replayPageStore{mockBroadcasterStorer: &mockBroadcasterStorer{
		snapshotFn: func(context.Context) (*Snapshot, error) {
			if snapshots.Add(1) > 2 {
				return nil, scanErr
			}
			return NewSnapshot(&replayCloseGateSnapshot{
				replayCursorSnapshot: &replayCursorSnapshot{&replayLegacySnapshot{events: replayCursorEvents(513)}},
				ctx:                  ctx, entered: closeEntered, release: closeRelease,
			}), nil
		},
	}}
	store.safe.Store(20)
	b := NewBroadcaster(store).(*DefaultBroadcaster)
	b.replayAdmission = newReplayAdmission(2)
	b.watchIndexScanLimit = 5000
	b.sendReadyHook = func(w *WatcherInfo) {
		if len(w.ch) == cap(w.ch) {
			published <- w
		}
	}
	a := NewWatcherInfo(1, 5, nil, nil, false, false, nil)
	bw := NewWatcherInfo(2, 5, nil, nil, false, false, nil)
	a.ch, bw.ch = make(chan watchEvent, 512), make(chan watchEvent, 512)
	aDone := startPageReplay(t, b, ctx, a)
	bDone := startPageReplay(t, b, ctx, bw)
	for range 2 {
		select {
		case <-closeEntered:
		case <-ctx.Done():
			t.Fatal("snapshot did not enter Close")
		}
	}
	c := NewWatcherInfo(3, 5, nil, nil, false, false, nil)
	cDone := startPageReplay(t, b, ctx, c)
	waitReplayAdmission(t, b.replayAdmission, 2, 1)
	assertReplaySubscriptions(t, store, 2, 0, 2)
	assert.Equal(t, int64(2), snapshots.Load(), "Close still owns both page slots")
	assert.Empty(t, a.ch)
	assert.Empty(t, bw.ch)
	close(closeRelease)
	for range 2 {
		select {
		case <-published:
		case <-ctx.Done():
			t.Fatal("first page event was not published")
		}
	}
	require.ErrorIs(t, waitPageReplay(t, cDone), scanErr)
	waitReplayAdmission(t, b.replayAdmission, 0, 0)
	assert.Equal(t, int64(3), snapshots.Load(), "512 selected rows fit; capacity waits reclaim both slots")
	assert.Len(t, a.ch, 512)
	assert.Len(t, bw.ch, 512)
	assert.Less(t, a.DeliveryCertificate(20), int64(10))
	a.Cancel()
	require.ErrorIs(t, waitPageReplay(t, aDone), context.Canceled)
	bw.Cancel()
	require.ErrorIs(t, waitPageReplay(t, bDone), context.Canceled)
	assertReplaySubscriptions(t, store, 3, 3, 0)
	waitReplayAdmission(t, b.replayAdmission, 0, 0)
}

func TestReplayPageWatcherCancellationWaitsForDatabase(t *testing.T) {
	t.Parallel()
	entered := make(chan replayCharacterizationScan)
	store := &replayPageStore{mockBroadcasterStorer: &mockBroadcasterStorer{
		snapshotFn: func(context.Context) (*Snapshot, error) {
			return NewSnapshot(&replayCharacterizationSnapshot{
				replayCursorSnapshot: &replayCursorSnapshot{&replayLegacySnapshot{events: replayCursorEvents(1)}}, entered: entered,
			}), nil
		},
	}}
	store.safe.Store(20)
	b := NewBroadcaster(store).(*DefaultBroadcaster)
	b.replayAdmission = newReplayAdmission(1)
	w := NewWatcherInfo(1, 5, nil, nil, false, false, nil)
	done := startPageReplay(t, b, t.Context(), w)
	scan := waitReplayScan(t, entered)
	w.Cancel()
	next := startReplayAcquire(t, b.replayAdmission, t.Context(), t.Context())
	waitReplayAdmission(t, b.replayAdmission, 1, 1)
	assertReplaySubscriptions(t, store, 1, 0, 1)
	select {
	case <-done:
		t.Fatal("watcher cancellation must not release admission while DB work is running")
	default:
	}
	close(scan.release)
	require.ErrorIs(t, waitPageReplay(t, done), context.Canceled)
	receiveReplayLease(t, next).release()
	assert.Equal(t, 1, scan.storage.closeCount)
	assert.Empty(t, w.ch, "successful DB result after watcher cancellation must be discarded")
	assert.Less(t, w.DeliveryCertificate(20), int64(10))
	assertReplaySubscriptions(t, store, 1, 1, 0)
	waitReplayAdmission(t, b.replayAdmission, 0, 0)
}

func TestReplayPageFinalizerHoldsNoLease(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	w := NewWatcherInfo(1, 20, nil, nil, false, true, nil)
	w.ch = make(chan watchEvent, 1)
	var prefill sync.Once
	store := &mockBroadcasterStorer{safeRevisionFn: func() int64 {
		// The future check runs AFTER capacity admission. Fill here to isolate
		// the final marker wait, rather than blocking pre-admission capacity.
		prefill.Do(func() { w.ch <- watchEvent{} })
		return 10
	}}
	b := NewBroadcaster(store).(*DefaultBroadcaster)
	b.ctx = ctx
	b.replayAdmission = newReplayAdmission(1)
	b.watcherPollDuration = time.Hour
	w.setReplaying(true)
	marker := make(chan struct{}, 1)
	b.sendReadyHook = func(got *WatcherInfo) {
		assert.Same(t, w, got)
		assert.True(t, got.isReplaying(), "marker is published before the live transition")
		assert.Nil(t, got.patternPoller.Load())
		marker <- struct{}{}
	}
	var workers sync.WaitGroup
	done := make(chan struct{})
	workers.Add(1)
	b.wg.Add(1)
	go func() {
		defer workers.Done()
		defer close(done)
		b.replayHistoricalEvents(ctx, w)
	}()
	defer func() {
		cancel()
		w.Cancel()
		workers.Wait()
		b.wg.Wait()
	}()
	require.Eventually(t, func() bool { return w.DeliveryCertificate(10) == 10 }, 5*time.Second, time.Millisecond)
	// The future check also runs under admission, but the blocked job marker
	// must not retain that slot. Hold it ourselves across marker and handoff.
	next := startReplayAcquire(t, b.replayAdmission, ctx, ctx)
	lease := receiveReplayLease(t, next)
	defer lease.release()
	select {
	case <-done:
		t.Fatal("full channel should block the completion marker")
	default:
	}
	_, ok := w.tryReceive()
	require.True(t, ok)
	select {
	case <-marker:
	case <-ctx.Done():
		t.Fatal("completion marker was not published")
	}
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("live transition did not finish")
	}
	assert.False(t, w.isReplaying())
	assert.NotNil(t, w.patternPoller.Load())
	assert.Equal(t, ReplayStats{}, b.ReplayStats())
}

func TestReplayPageFailureCleansSubscription(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"snapshot", "scan", "capacity"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			failure := errors.New("page failure")
			storage := &replayCursorSnapshot{&replayLegacySnapshot{events: replayCursorEvents(2)}}
			if mode == "scan" {
				storage.scanErr = failure
			}
			store := &replayPageStore{mockBroadcasterStorer: &mockBroadcasterStorer{
				snapshotFn: func(context.Context) (*Snapshot, error) {
					if mode == "snapshot" {
						return nil, failure
					}
					return NewSnapshot(storage), nil
				},
			}}
			store.safe.Store(20)
			b := NewBroadcaster(store).(*DefaultBroadcaster)
			b.replayAdmission = newReplayAdmission(1)
			b.replayDeliveryTimeoutDuration = time.Millisecond
			w := NewWatcherInfo(1, 5, nil, nil, false, false, nil)
			defer w.Cancel()
			if mode == "capacity" {
				w.ch = make(chan watchEvent, 1)
				failure = errReplayDeliveryTimeout
			}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			require.ErrorIs(t, b.sendHistoricalEvents(ctx, w), failure)
			assertReplaySubscriptions(t, store, 1, 1, 0)
			waitReplayAdmission(t, b.replayAdmission, 0, 0)
			wantClose, wantEvents := 1, 0
			if mode == "snapshot" {
				wantClose = 0
			}
			if mode == "capacity" {
				wantEvents = 1
			}
			assert.Equal(t, wantClose, storage.closeCount)
			assert.Len(t, w.ch, wantEvents)
			assert.Less(t, w.DeliveryCertificate(20), int64(10), "failed pages cannot certify their rows")
		})
	}
}

func TestReplayPageAdmissionPrecedesFutureCheck(t *testing.T) {
	t.Parallel()
	for _, canceled := range []bool{false, true} {
		t.Run(strconv.FormatBool(canceled), func(t *testing.T) {
			t.Parallel()
			store := &replayPageStore{mockBroadcasterStorer: &mockBroadcasterStorer{}}
			store.safe.Store(20)
			b := NewBroadcaster(store).(*DefaultBroadcaster)
			b.replayAdmission = newReplayAdmission(1)
			lease, err := b.replayAdmission.acquire(t.Context(), t.Context())
			require.NoError(t, err)
			defer lease.release()
			w := NewWatcherInfo(1, 50, nil, nil, false, false, nil)
			done := startPageReplay(t, b, t.Context(), w)
			waitReplayAdmission(t, b.replayAdmission, 1, 1)
			assertReplaySubscriptions(t, store, 0, 0, 0)
			store.mu.Lock()
			assert.Zero(t, store.reads, "queued jobs must not perform the initial safe read")
			store.mu.Unlock()
			if canceled {
				w.Cancel()
				require.ErrorIs(t, waitPageReplay(t, done), context.Canceled)
				assertReplaySubscriptions(t, store, 0, 0, 0)
			} else {
				lease.release()
				require.NoError(t, waitPageReplay(t, done))
				assertReplaySubscriptions(t, store, 1, 1, 0)
				assert.Equal(t, int64(20), w.DeliveryCertificate(20))
			}
			lease.release()
			waitReplayAdmission(t, b.replayAdmission, 0, 0)
		})
	}
}

func TestReplayPageCapacityLimit(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name                          string
		config, prefill, count, limit int
		filtered                      bool
	}{
		{name: "partial free", config: 5000, prefill: 3, count: 4, limit: 2},
		{name: "config smaller", config: 2, count: 4, limit: 2},
		{name: "filtered full page", config: 5000, prefill: 3, count: 4, limit: 2, filtered: true},
		{name: "short page exhaustion", config: 5000, prefill: 2, count: 2, limit: 3},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			storage := &replayCursorSnapshot{&replayLegacySnapshot{events: replayCursorEvents(tt.count)}}
			store := &replayPageStore{mockBroadcasterStorer: &mockBroadcasterStorer{
				snapshotFn: func(context.Context) (*Snapshot, error) { return NewSnapshot(storage), nil },
			}}
			store.safe.Store(20)
			b := NewBroadcaster(store).(*DefaultBroadcaster)
			b.watchIndexScanLimit = tt.config
			w := NewWatcherInfo(1, 5, nil, nil, false, false, nil)
			defer w.Cancel()
			w.ch = make(chan watchEvent, 5)
			if tt.filtered {
				w.filters = []mvccpb.Event_EventType{mvccpb.DELETE}
			}
			for range tt.prefill {
				require.True(t, w.tryPublish(progressEvent()))
			}
			page, sub, err := b.admitReplayPage(t.Context(), w, 5, 0, 0, true)
			require.NoError(t, err)
			if sub != nil {
				store.UnsubscribeWatermark(sub)
			}
			require.Equal(t, []replayCursorCall{{min: 5, max: 20, limit: tt.limit, raw: min(tt.limit, tt.count)}}, storage.calls)
			require.Equal(t, 1, storage.closeCount)
			require.Equal(t, tt.count >= tt.limit, page.full)
			wantComplete := int64(20)
			if page.full {
				wantComplete = 9
			}
			require.Equal(t, wantComplete, w.producerComplete)
			wantPublished := min(tt.limit, tt.count)
			if tt.filtered {
				wantPublished = 0
			}
			require.Len(t, w.ch, tt.prefill+wantPublished)
			if !page.full {
				rev, seq := w.LastDeliveredCursor()
				require.Equal(t, int64(20), rev)
				require.Zero(t, seq)
			}
			waitReplayAdmission(t, b.replayAdmission, 0, 0)
		})
	}
}

func TestReplayPageCapacityWait(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"timeout", "replay cancel", "watch cancel", "drain", "future timeout", "exact full timeout", "exact full drain", "filtered exact full"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				storage := &replayCursorSnapshot{&replayLegacySnapshot{events: replayCursorEvents(2)}}
				store := &replayPageStore{mockBroadcasterStorer: &mockBroadcasterStorer{
					snapshotFn: func(context.Context) (*Snapshot, error) { return NewSnapshot(storage), nil },
				}}
				store.safe.Store(20)
				b := NewBroadcaster(store).(*DefaultBroadcaster)
				b.watchIndexScanLimit = 5000
				b.replayAdmission = newReplayAdmission(1)
				w := NewWatcherInfo(1, 5, nil, nil, false, true, nil)
				defer w.Cancel()
				w.ch = make(chan watchEvent, 2)
				w.setReplaying(true)
				exact := mode == "exact full timeout" || mode == "exact full drain" || mode == "filtered exact full"
				if mode == "filtered exact full" {
					w.filters = []mvccpb.Event_EventType{mvccpb.DELETE}
				}
				if mode == "future timeout" {
					w.startRev = 50
				}
				if !exact {
					for range cap(w.ch) {
						require.True(t, w.tryPublish(progressEvent()))
					}
				}
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				done := make(chan struct{})
				b.wg.Add(1)
				// Owning cancellation or the fixed virtual deadline terminates replay.
				go func() { defer close(done); b.replayHistoricalEvents(ctx, w) }()
				synctest.Wait()
				waitReplayAdmission(t, b.replayAdmission, 0, 0)
				if mode == "filtered exact full" {
					// All rows consume SQL limit even when none consume channel slots.
					require.Len(t, storage.calls, 2)
					require.Zero(t, storage.calls[1].raw)
					cancel() // End settle without creating a live poller in this unit test.
				} else {
					wantScans := 0
					if exact {
						wantScans = 1
					}
					require.Len(t, storage.calls, wantScans)
					assertReplaySubscriptions(t, store, wantScans, wantScans, 0)
					for range 29 {
						time.Sleep(time.Second)
						w.RecordDrain() // Stale notifications do not reset the 30s deadline.
						synctest.Wait()
						select {
						case <-done:
							t.Fatal("wait ended before its fixed deadline")
						default:
						}
					}
					switch mode {
					case "replay cancel":
						cancel()
					case "watch cancel":
						w.Cancel()
					case "drain", "exact full drain":
						// Keep replay from sampling capacity between the two drains.
						lease, err := b.replayAdmission.acquire(ctx, w.ctx)
						require.NoError(t, err)
						defer lease.release()
						for range cap(w.ch) {
							_, ok := w.tryReceive()
							require.True(t, ok)
						}
						lease.release()
						synctest.Wait()
						if exact {
							require.Len(t, storage.calls, 2)
							require.Equal(t, replayCursorCall{min: 10, max: 20, after: 102, limit: 2}, storage.calls[1])
							require.Equal(t, int64(20), w.producerComplete)
						}
						cancel()
					default:
						time.Sleep(time.Second)
					}
				}
				synctest.Wait()
				<-done
				if mode == "timeout" || mode == "future timeout" || mode == "exact full timeout" {
					require.Equal(t, ReplayStats{ReplayDeliveryTimeouts: 1}, b.ReplayStats())
					require.ErrorIs(t, <-w.cancelCh, etcderrors.ErrGRPCWatchCanceled)
					require.Less(t, w.producerComplete, int64(20), "no phantom exhaustion or final marker")
				} else {
					require.Equal(t, ReplayStats{}, b.ReplayStats())
					require.Empty(t, w.cancelCh)
				}
				require.Nil(t, w.patternPoller.Load())
				waitReplayAdmission(t, b.replayAdmission, 0, 0)
			})
		})
	}
}

func TestReplayPageCapacityRecheckedAfterFIFO(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		store := &replayPageStore{mockBroadcasterStorer: &mockBroadcasterStorer{}}
		store.safe.Store(20)
		b := NewBroadcaster(store).(*DefaultBroadcaster)
		b.replayAdmission = newReplayAdmission(1)
		lease, err := b.replayAdmission.acquire(t.Context(), t.Context())
		require.NoError(t, err)
		defer lease.release()
		w := NewWatcherInfo(1, 50, nil, nil, false, false, nil)
		defer w.Cancel()
		w.ch = make(chan watchEvent, 1)
		done := make(chan error, 1)
		// This future-only replay exits after a drain; cancellation is the safety net.
		go func() { done <- b.sendHistoricalEvents(t.Context(), w) }()
		synctest.Wait()
		waitReplayAdmission(t, b.replayAdmission, 1, 1)
		require.True(t, w.tryPublish(progressEvent())) // Inject capacity loss while queued.
		lease.release()
		synctest.Wait()
		waitReplayAdmission(t, b.replayAdmission, 0, 0)
		assertReplaySubscriptions(t, store, 0, 0, 0)
		require.Zero(t, store.reads)
		_, ok := w.tryReceive()
		require.True(t, ok)
		synctest.Wait()
		require.NoError(t, <-done)
		assertReplaySubscriptions(t, store, 1, 1, 0)
	})
}

func TestReplayPageUnexpectedPublicationFailure(t *testing.T) {
	t.Parallel()
	for _, canceled := range []bool{false, true} {
		t.Run(strconv.FormatBool(canceled), func(t *testing.T) {
			t.Parallel()
			storage := &replayCursorSnapshot{&replayLegacySnapshot{events: replayCursorEvents(2)}}
			store := &replayPageStore{mockBroadcasterStorer: &mockBroadcasterStorer{
				snapshotFn: func(context.Context) (*Snapshot, error) { return NewSnapshot(storage), nil },
			}}
			store.safe.Store(20)
			b := NewBroadcaster(store).(*DefaultBroadcaster)
			w := NewWatcherInfo(1, 5, nil, nil, false, true, nil)
			defer w.Cancel()
			w.ch = make(chan watchEvent, 2)
			w.setReplaying(true)
			b.sendReadyHook = func(w *WatcherInfo) {
				require.Equal(t, 1, storage.closeCount)
				if canceled {
					w.Cancel()
				} else {
					require.True(t, w.tryPublish(progressEvent()))
				}
			}
			b.wg.Add(1)
			b.replayHistoricalEvents(t.Context(), w)
			want := ReplayStats{ReplayErrors: 1}
			if canceled {
				want = ReplayStats{}
			}
			require.Equal(t, want, b.ReplayStats(), "rejection must fail immediately, not fall back to a delivery timeout")
			require.Equal(t, int64(4), w.producerComplete)
			require.Equal(t, 1, w.outstanding[10].count, "rejected row creates no obligation")
			require.Nil(t, w.patternPoller.Load())
			assertReplaySubscriptions(t, store, 1, 1, 0)
			waitReplayAdmission(t, b.replayAdmission, 0, 0)
		})
	}
}
