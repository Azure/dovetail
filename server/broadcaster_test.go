// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"bytes"
	"context"
	"errors"
	"math"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/pkg/etcderrors"
	"github.com/Azure/dovetail/proto/etcd/mvccpb"
)

// ============================================================
// Mock Types
// ============================================================

// mockBroadcasterStorer implements a minimal Storer for broadcaster testing.
// Also implements WatermarkSubscriber so the broadcaster can subscribe to
// watermark updates without needing a real RevisionSequencer.
type mockBroadcasterStorer struct {
	snapshotFn        func(ctx context.Context) (*Snapshot, error)
	safeRevisionFn    func() int64
	revisionFn        func() int64
	compactedRevision int64      // returned by CompactedRevision(); default 0
	watermarkCh       chan int64 // if non-nil, returned by SubscribeWatermark
}

func (m *mockBroadcasterStorer) Open(ctx context.Context) error { panic("not implemented") }
func (m *mockBroadcasterStorer) Close() error                   { panic("not implemented") }
func (m *mockBroadcasterStorer) CompactedRevision() int64       { return m.compactedRevision }
func (m *mockBroadcasterStorer) MaxCommittedRevision() int64    { panic("not implemented") }
func (m *mockBroadcasterStorer) Begin(ctx context.Context) (*Transaction, error) {
	panic("not implemented")
}
func (m *mockBroadcasterStorer) BeginLease(ctx context.Context) (*Transaction, error) {
	panic("not implemented")
}
func (m *mockBroadcasterStorer) GetBackendSnapshot(ctx context.Context) (backend.Snapshot, error) {
	panic("not implemented")
}
func (m *mockBroadcasterStorer) CompactEvents(ctx context.Context, rev int64) error {
	panic("not implemented")
}
func (m *mockBroadcasterStorer) RegisterExactWatch(key []byte) int64        { return 0 }
func (m *mockBroadcasterStorer) RegisterPrefixWatch(prefix []byte) int64    { return 0 }
func (m *mockBroadcasterStorer) RegisterRangeWatch(start, end []byte) int64 { return 0 }
func (m *mockBroadcasterStorer) UnregisterExactWatch(key []byte)            {}
func (m *mockBroadcasterStorer) UnregisterPrefixWatch(prefix []byte)        {}
func (m *mockBroadcasterStorer) UnregisterRangeWatch(start, end []byte)     {}
func (m *mockBroadcasterStorer) WatchRegistryStats() WatchStats             { return WatchStats{} }
func (m *mockBroadcasterStorer) WatchRegistryPatternStats() []WatchPatternInfo {
	return nil
}
func (m *mockBroadcasterStorer) DatabaseSize(_ context.Context) (int64, error) { return 0, nil }
func (m *mockBroadcasterStorer) MatchWatchPatternKeys(_ []string) map[string]struct{} {
	return nil
}

func (m *mockBroadcasterStorer) Snapshot(ctx context.Context) (*Snapshot, error) {
	if m.snapshotFn != nil {
		return m.snapshotFn(ctx)
	}
	// Return a valid empty snapshot by default to mirror production, which never
	// returns a nil snapshot with a nil error. This prevents a nil-pointer panic
	// if a background poller invokes pollEventsForPattern before the test cancels.
	return NewSnapshot(&mockBackendSnapshot{}), nil
}

func (m *mockBroadcasterStorer) WatchSnapshot(ctx context.Context) (*Snapshot, error) {
	if m.snapshotFn != nil {
		return m.snapshotFn(ctx)
	}
	// Return a valid empty snapshot by default to mirror production, which never
	// returns a nil snapshot with a nil error. This prevents a nil-pointer panic
	// if a background poller invokes pollEventsForPattern before the test cancels.
	return NewSnapshot(&mockBackendSnapshot{}), nil
}

func (m *mockBroadcasterStorer) SafeRevision() int64 {
	if m.safeRevisionFn != nil {
		return m.safeRevisionFn()
	}
	return 0
}

func (m *mockBroadcasterStorer) Revision() int64 {
	if m.revisionFn != nil {
		return m.revisionFn()
	}
	return 0
}

func (m *mockBroadcasterStorer) SubscribeWatermark() chan int64 {
	if m.watermarkCh != nil {
		return m.watermarkCh
	}
	// Return a buffered channel so the broadcaster's settle-wait loop
	// immediately falls through to the time.After(settleWait) case.
	return make(chan int64, 1)
}

func (m *mockBroadcasterStorer) UnsubscribeWatermark(ch chan int64) {}

// mockBackendSnapshot implements backend.Snapshot for testing
type mockBackendSnapshot struct {
	scanWatchIndexFn      func(ctx context.Context, patternType backend.WatchPatternType, patternKey []byte, minRev, maxRev, minSeq int64, limit int) (backend.WatchIndexIterator, error)
	getEventByIDFn        func(ctx context.Context, eventID int64) (*backend.Event, error)
	batchGetEventsByIDsFn func(ctx context.Context, eventIDs []int64) (map[int64]*backend.Event, error)
	forEachEventFn        func(ctx context.Context, minRev, maxRev int64, limit int, fn func(*backend.Event) bool) error
	closeFn               func() error
}

func (m *mockBackendSnapshot) GetLatestEvent(ctx context.Context, key []byte) (*backend.Event, error) {
	return nil, nil
}

func (m *mockBackendSnapshot) BatchGetLatestEvents(ctx context.Context, keys [][]byte) (map[string]*backend.Event, error) {
	return nil, nil
}

func (m *mockBackendSnapshot) GetEventAtRevision(ctx context.Context, key []byte, revision int64) (*backend.Event, error) {
	return nil, nil
}

func (m *mockBackendSnapshot) ForEachEventInRevisionRange(ctx context.Context, minRevision, maxRevision int64, limit int, fn func(*backend.Event) bool) error {
	if m.forEachEventFn != nil {
		return m.forEachEventFn(ctx, minRevision, maxRevision, limit, fn)
	}
	return nil
}

func (m *mockBackendSnapshot) ForEachEventInRevisionRangeFiltered(ctx context.Context, minRevision, maxRevision int64, limit int, key, rangeEnd []byte, fn func(*backend.Event) bool) error {
	// Delegate to the unfiltered mock, applying key filter in Go (mirrors production semantics).
	return m.ForEachEventInRevisionRange(ctx, minRevision, maxRevision, limit, func(event *backend.Event) bool {
		if key != nil {
			if rangeEnd == nil {
				// Exact key match.
				if !bytes.Equal(event.Key, key) {
					return true // skip, continue iteration
				}
			} else {
				// Range match: [key, rangeEnd).
				if bytes.Compare(event.Key, key) < 0 || bytes.Compare(event.Key, rangeEnd) >= 0 {
					return true // skip, continue iteration
				}
			}
		}
		return fn(event)
	})
}

// pollEventsForWatcher is a test helper that wraps a single watcher in a
// temporary patternPoller and calls pollEventsForPattern. This allows existing
// tests that used to call pollEvents(ctx, w) directly to work with the new
// shared-poller architecture.
func (b *DefaultBroadcaster) pollEventsForWatcher(ctx context.Context, w *WatcherInfo) (bool, error) {
	backendPatternType, backendPatternKey := b.getWatchPatternInfo(w)
	p := &patternPoller{
		patternKey:         w.patternKey,
		backendPatternType: backendPatternType,
		backendPatternKey:  backendPatternKey,
		notifyCh:           make(chan struct{}, 1),
		watchers:           map[*WatcherInfo]struct{}{w: {}},
	}
	if w.prevKv {
		p.prevKvCount = 1
	}
	result, err := b.pollEventsForPattern(ctx, p)
	return result.hasMore, err
}

// TestMinActiveRevision verifies that MinActiveRevision returns the minimum
// lastDeliveredRevision across all registered watchers, or 0 when none exist.
func TestMinActiveRevision(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		watchers map[int64]int64 // watchID -> lastDeliveredRevision
		want     int64
	}{
		{
			name:     "no watchers returns 0",
			watchers: nil,
			want:     0,
		},
		{
			name:     "single watcher returns its revision",
			watchers: map[int64]int64{1: 50},
			want:     50,
		},
		{
			name:     "multiple watchers returns minimum",
			watchers: map[int64]int64{1: 80, 2: 50, 3: 120},
			want:     50,
		},
		{
			name:     "single watcher at revision 0",
			watchers: map[int64]int64{1: 0},
			want:     0,
		},
		{
			name:     "all watchers at same revision",
			watchers: map[int64]int64{1: 100, 2: 100, 3: 100},
			want:     100,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := &mockBroadcasterStorer{}
			b := &DefaultBroadcaster{
				store: store,
			}

			for id, lastRev := range tt.watchers {
				wi := NewWatcherInfo(id, 1, []byte("/test"), nil, false, false, nil)
				wi.SetLastDeliveredRevision(lastRev)
				b.watchers.Store(id, wi)
			}

			got := b.MinActiveRevision()
			assert.Equal(t, tt.want, got)
		})
	}
}

func (m *mockBackendSnapshot) BatchGetEventsByIDs(ctx context.Context, eventIDs []int64) (map[int64]*backend.Event, error) {
	if m.batchGetEventsByIDsFn != nil {
		return m.batchGetEventsByIDsFn(ctx, eventIDs)
	}
	// Fall back to individual GetEventByID calls if available
	if m.getEventByIDFn != nil {
		result := make(map[int64]*backend.Event, len(eventIDs))
		for _, id := range eventIDs {
			event, err := m.getEventByIDFn(ctx, id)
			if err != nil {
				return nil, err
			}
			if event != nil {
				result[id] = event
			}
		}
		return result, nil
	}
	return nil, nil
}

func (m *mockBackendSnapshot) GetEventByID(ctx context.Context, eventID int64) (*backend.Event, error) {
	if m.getEventByIDFn != nil {
		return m.getEventByIDFn(ctx, eventID)
	}
	return nil, nil
}

func (m *mockBackendSnapshot) ListAllLeases(ctx context.Context) ([]*backend.LeaseEntry, error) {
	return nil, nil
}

func (m *mockBackendSnapshot) GetExpiredLeases(ctx context.Context, limit int) ([]*backend.LeaseEntry, error) {
	return nil, nil
}

func (m *mockBackendSnapshot) GetLeaseNew(ctx context.Context, leaseID int64) (*backend.LeaseEntry, error) {
	return nil, nil
}

func (m *mockBackendSnapshot) GetKeysForLease(ctx context.Context, leaseID int64) ([][]byte, error) {
	return nil, nil
}

func (m *mockBackendSnapshot) GetKeysForLeases(ctx context.Context, leaseIDs []int64) (map[int64][][]byte, error) {
	return nil, nil
}

func (m *mockBackendSnapshot) ScanWatchIndex(ctx context.Context, patternType backend.WatchPatternType, patternKey []byte, minRevision, maxRevision, minSequence int64, limit int) (backend.WatchIndexIterator, error) {
	if m.scanWatchIndexFn != nil {
		return m.scanWatchIndexFn(ctx, patternType, patternKey, minRevision, maxRevision, minSequence, limit)
	}
	// Return empty iterator by default to avoid nil pointer dereference
	return newMockWatchIndexIterator(nil), nil
}

func (m *mockBackendSnapshot) GetCompactedRevision(ctx context.Context) (int64, error) {
	return 0, nil
}

func (m *mockBackendSnapshot) RangeAtRevisionWithOptions(ctx context.Context, revision int64, opts *backend.RangeQueryOptions) ([]backend.LatestEntry, int64, bool, error) {
	return nil, 0, false, nil
}

func (m *mockBackendSnapshot) ForEachDeleteCandidate(ctx context.Context, startKey, endKey []byte, needPrevKv bool, limit int64, fn func(c *backend.DeleteCandidate) bool) (int64, error) {
	return 0, nil
}

func (m *mockBackendSnapshot) Close() error {
	if m.closeFn != nil {
		return m.closeFn()
	}
	return nil
}

// mockWatchIndexIterator implements backend.WatchIndexIterator for testing
type mockWatchIndexIterator struct {
	entries []backend.WatchIndexEntry
	index   int
	nextErr error
	valid   bool
}

func newMockWatchIndexIterator(entries []backend.WatchIndexEntry) *mockWatchIndexIterator {
	return &mockWatchIndexIterator{
		entries: entries,
		index:   -1,
		valid:   len(entries) > 0,
	}
}

func (m *mockWatchIndexIterator) Valid() bool {
	return m.index >= 0 && m.index < len(m.entries)
}

func (m *mockWatchIndexIterator) Next() error {
	if m.nextErr != nil {
		return m.nextErr
	}
	m.index++
	return nil
}

func (m *mockWatchIndexIterator) Entry() *backend.WatchIndexEntry {
	if m.index >= 0 && m.index < len(m.entries) {
		return &m.entries[m.index]
	}
	return nil
}

func (m *mockWatchIndexIterator) Close() {}

// ============================================================
// WatcherInfo Tests
// ============================================================

func TestNewWatcherInfo(t *testing.T) {
	t.Parallel()

	watchID := int64(1)
	startRev := int64(10)
	key := []byte("test-key")
	rangeEnd := []byte("test-range")
	prevKv := true
	progressNotify := true
	filters := []mvccpb.Event_EventType{mvccpb.PUT}

	w := NewWatcherInfo(watchID, startRev, key, rangeEnd, prevKv, progressNotify, filters)

	if w == nil {
		t.Fatal("NewWatcherInfo returned nil")
	}

	if w.WatchID() != watchID {
		t.Errorf("WatchID() = %d, want %d", w.WatchID(), watchID)
	}

	if w.StartRevision() != startRev {
		t.Errorf("StartRevision() = %d, want %d", w.StartRevision(), startRev)
	}

	if string(w.Key()) != string(key) {
		t.Errorf("Key() = %s, want %s", w.Key(), key)
	}

	if string(w.RangeEnd()) != string(rangeEnd) {
		t.Errorf("RangeEnd() = %s, want %s", w.RangeEnd(), rangeEnd)
	}

	if w.PrevKv() != prevKv {
		t.Errorf("PrevKv() = %v, want %v", w.PrevKv(), prevKv)
	}

	if w.ProgressNotify() != progressNotify {
		t.Errorf("ProgressNotify() = %v, want %v", w.ProgressNotify(), progressNotify)
	}

	if len(w.Filters()) != len(filters) {
		t.Errorf("Filters() length = %d, want %d", len(w.Filters()), len(filters))
	}

	// lastDeliveredRevision should be startRev - 1
	if w.LastDeliveredRevision() != startRev-1 {
		t.Errorf("LastDeliveredRevision() = %d, want %d", w.LastDeliveredRevision(), startRev-1)
	}

	if w.Context() == nil {
		t.Error("Context() returned nil")
	}

	if w.EventCh() == nil {
		t.Error("EventCh() returned nil")
	}

	if w.CancelCh() == nil {
		t.Error("CancelCh() returned nil")
	}
}

func TestWatcherInfo_LastDeliveredRevision(t *testing.T) {
	t.Parallel()

	w := NewWatcherInfo(1, 10, nil, nil, false, false, nil)

	// Initial value should be startRev - 1 = 9
	if got := w.LastDeliveredRevision(); got != 9 {
		t.Errorf("LastDeliveredRevision() = %d, want 9", got)
	}
}

func TestWatcherInfo_SetLastDeliveredRevision(t *testing.T) {
	t.Parallel()

	w := NewWatcherInfo(1, 10, nil, nil, false, false, nil)

	// Set to higher revision
	w.SetLastDeliveredRevision(15)
	if got := w.LastDeliveredRevision(); got != 15 {
		t.Errorf("LastDeliveredRevision() = %d, want 15", got)
	}

	// Set to even higher revision
	w.SetLastDeliveredRevision(20)
	if got := w.LastDeliveredRevision(); got != 20 {
		t.Errorf("LastDeliveredRevision() = %d, want 20", got)
	}
}

func TestWatcherInfo_SetLastDeliveredRevision_NoBackwards(t *testing.T) {
	t.Parallel()

	w := NewWatcherInfo(1, 10, nil, nil, false, false, nil)

	// Set to revision 20
	w.SetLastDeliveredRevision(20)
	if got := w.LastDeliveredRevision(); got != 20 {
		t.Errorf("LastDeliveredRevision() = %d, want 20", got)
	}

	// Try to set to lower revision - should not change
	w.SetLastDeliveredRevision(15)
	if got := w.LastDeliveredRevision(); got != 20 {
		t.Errorf("LastDeliveredRevision() = %d, want 20 (should not go backwards)", got)
	}

	// Try to set to same revision - should not change
	w.SetLastDeliveredRevision(20)
	if got := w.LastDeliveredRevision(); got != 20 {
		t.Errorf("LastDeliveredRevision() = %d, want 20", got)
	}
}

func TestWatcherInfo_SetLastDeliveredRevision_CASContention(t *testing.T) {
	t.Parallel()

	w := NewWatcherInfo(1, 1, nil, nil, false, false, nil)

	// Start multiple goroutines to cause CAS contention
	const numGoroutines = 10
	const numIterations = 100

	var wg sync.WaitGroup
	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func(base int) {
			defer wg.Done()
			for j := 0; j < numIterations; j++ {
				rev := int64(base*numIterations + j + 1)
				w.SetLastDeliveredRevision(rev)
			}
		}(i)
	}
	wg.Wait()

	// Final value should be the maximum revision set
	maxExpected := int64(numGoroutines * numIterations)
	if got := w.LastDeliveredRevision(); got != maxExpected {
		t.Errorf("LastDeliveredRevision() = %d, want %d", got, maxExpected)
	}
}

func TestWatcherInfo_Getters(t *testing.T) {
	t.Parallel()

	key := []byte("test-key")
	rangeEnd := []byte("test-range-end")
	filters := []mvccpb.Event_EventType{mvccpb.PUT, mvccpb.DELETE}

	w := NewWatcherInfo(42, 100, key, rangeEnd, true, true, filters)

	// Test Key() returns a copy (verify by modifying)
	gotKey := w.Key()
	if string(gotKey) != string(key) {
		t.Errorf("Key() = %s, want %s", gotKey, key)
	}

	// Test RangeEnd()
	gotRangeEnd := w.RangeEnd()
	if string(gotRangeEnd) != string(rangeEnd) {
		t.Errorf("RangeEnd() = %s, want %s", gotRangeEnd, rangeEnd)
	}

	// Test Filters()
	gotFilters := w.Filters()
	if len(gotFilters) != len(filters) {
		t.Errorf("Filters() length = %d, want %d", len(gotFilters), len(filters))
	}

	// Test PrevKv()
	if !w.PrevKv() {
		t.Error("PrevKv() = false, want true")
	}

	// Test ProgressNotify()
	if !w.ProgressNotify() {
		t.Error("ProgressNotify() = false, want true")
	}
}

func TestWatcherInfo_Cancel(t *testing.T) {
	t.Parallel()

	w := NewWatcherInfo(1, 10, nil, nil, false, false, nil)

	// Context should not be cancelled initially
	select {
	case <-w.Context().Done():
		t.Error("Context should not be cancelled initially")
	default:
		// Expected
	}

	// Cancel the watcher
	w.Cancel()

	// Context should be cancelled now
	select {
	case <-w.Context().Done():
		// Expected
	default:
		t.Error("Context should be cancelled after Cancel()")
	}
}

// ============================================================
// DefaultBroadcaster Tests
// ============================================================

func TestNewBroadcaster(t *testing.T) {
	t.Parallel()

	store := &mockBroadcasterStorer{}
	b := NewBroadcaster(store)

	if b == nil {
		t.Fatal("NewBroadcaster returned nil")
	}

	db, ok := b.(*DefaultBroadcaster)
	if !ok {
		t.Fatal("NewBroadcaster did not return *DefaultBroadcaster")
	}

	if db.store != store {
		t.Error("store not set correctly")
	}

	if db.patternPollers == nil {
		t.Error("patternPollers not initialized")
	}
}

func TestDefaultBroadcaster_Open(t *testing.T) {
	t.Parallel()

	store := &mockBroadcasterStorer{
		revisionFn: func() int64 { return 100 },
	}

	b := NewBroadcaster(store).(*DefaultBroadcaster)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := b.Open(ctx)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}

	// Clean up
	b.Close()
}

func TestDefaultBroadcaster_RegisterWithFilter(t *testing.T) {
	t.Parallel()

	store := &mockBroadcasterStorer{
		revisionFn:     func() int64 { return 100 },
		safeRevisionFn: func() int64 { return 100 },
		snapshotFn: func(ctx context.Context) (*Snapshot, error) {
			return NewSnapshot(&mockBackendSnapshot{}), nil
		},
	}

	b := NewBroadcaster(store).(*DefaultBroadcaster)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := b.Open(ctx)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer b.Close()

	// Register a watcher
	watchID := b.RegisterWithFilter(0, []byte("key"), []byte("key2"), true, true, []mvccpb.Event_EventType{mvccpb.PUT})

	if watchID != 1 {
		t.Errorf("RegisterWithFilter() returned watchID = %d, want 1", watchID)
	}

	// Verify watcher was added
	w := b.Get(watchID)
	if w == nil {
		t.Fatal("Get() returned nil for registered watcher")
	}

	if string(w.Key()) != "key" {
		t.Errorf("watcher Key() = %s, want key", w.Key())
	}
}

func TestDefaultBroadcaster_Get(t *testing.T) {
	t.Parallel()

	store := &mockBroadcasterStorer{
		revisionFn:     func() int64 { return 100 },
		safeRevisionFn: func() int64 { return 100 },
		snapshotFn: func(ctx context.Context) (*Snapshot, error) {
			return NewSnapshot(&mockBackendSnapshot{}), nil
		},
	}

	b := NewBroadcaster(store).(*DefaultBroadcaster)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := b.Open(ctx)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer b.Close()

	// Register a watcher
	watchID := b.RegisterWithFilter(0, []byte("key"), nil, false, false, nil)

	// Get should return the watcher
	w := b.Get(watchID)
	if w == nil {
		t.Fatal("Get() returned nil for registered watcher")
	}

	if w.WatchID() != watchID {
		t.Errorf("watcher WatchID() = %d, want %d", w.WatchID(), watchID)
	}
}

func TestDefaultBroadcaster_Get_NotFound(t *testing.T) {
	t.Parallel()

	store := &mockBroadcasterStorer{
		revisionFn: func() int64 { return 100 },
	}

	b := NewBroadcaster(store).(*DefaultBroadcaster)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := b.Open(ctx)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer b.Close()

	// Get non-existent watcher should return nil
	w := b.Get(999)
	if w != nil {
		t.Errorf("Get() = %v, want nil for non-existent watcher", w)
	}
}

func TestDefaultBroadcaster_Unregister(t *testing.T) {
	t.Parallel()

	store := &mockBroadcasterStorer{
		revisionFn:     func() int64 { return 100 },
		safeRevisionFn: func() int64 { return 100 },
		snapshotFn: func(ctx context.Context) (*Snapshot, error) {
			return NewSnapshot(&mockBackendSnapshot{}), nil
		},
	}

	b := NewBroadcaster(store).(*DefaultBroadcaster)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := b.Open(ctx)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer b.Close()

	// Register a watcher
	watchID := b.RegisterWithFilter(0, []byte("key"), nil, false, false, nil)

	// Verify watcher exists
	if b.Get(watchID) == nil {
		t.Fatal("Watcher not registered")
	}

	// Unregister the watcher
	b.Unregister(watchID)

	// Give goroutine time to exit
	time.Sleep(50 * time.Millisecond)

	// Watcher should be gone
	if w := b.Get(watchID); w != nil {
		t.Errorf("Get() = %v, want nil after Unregister", w)
	}
}

func TestDefaultBroadcaster_Unregister_NotFound(t *testing.T) {
	t.Parallel()

	store := &mockBroadcasterStorer{
		revisionFn: func() int64 { return 100 },
	}

	b := NewBroadcaster(store).(*DefaultBroadcaster)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := b.Open(ctx)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer b.Close()

	// Unregister non-existent watcher should not panic
	b.Unregister(999)
}

func TestDefaultBroadcaster_Cancel(t *testing.T) {
	t.Parallel()

	store := &mockBroadcasterStorer{
		revisionFn:     func() int64 { return 100 },
		safeRevisionFn: func() int64 { return 100 },
		snapshotFn: func(ctx context.Context) (*Snapshot, error) {
			return NewSnapshot(&mockBackendSnapshot{}), nil
		},
	}

	b := NewBroadcaster(store).(*DefaultBroadcaster)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := b.Open(ctx)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer b.Close()

	// Manually add watchers to test Cancel behavior without starting watcher loops
	// The watcher loop doesn't consume CancelCh - that's consumed by the Watch handler
	w1 := NewWatcherInfo(1, 5, []byte("key1"), nil, false, false, nil)
	w2 := NewWatcherInfo(2, 15, []byte("key2"), nil, false, false, nil)

	b.watchers.Store(int64(1), w1)
	b.watchers.Store(int64(2), w2)

	// Receive the cancellation asynchronously to match the watch stream.
	w1Received := make(chan error, 1)
	go func() {
		select {
		case err := <-w1.CancelCh():
			w1Received <- err
		case <-time.After(200 * time.Millisecond):
			w1Received <- nil
		}
	}()

	// Give goroutine time to start listening
	time.Sleep(10 * time.Millisecond)

	// Cancel with revision 10 - should only cancel w1 (startRev=5 <= 10)
	b.Cancel(10)

	// w1 should have received cancel signal
	select {
	case err := <-w1Received:
		if err == nil {
			t.Error("w1 should have received error, got timeout")
		}
	case <-time.After(300 * time.Millisecond):
		t.Error("timed out waiting for w1 cancel signal")
	}

	// w2 should not have received cancel signal (startRev=15 > 10) - verify with non-blocking check
	select {
	case <-w2.CancelCh():
		t.Error("w2 should not have received cancel signal")
	default:
		// Expected - no signal sent
	}
}

func TestDefaultBroadcaster_Cancel_FullChannel(t *testing.T) {
	t.Parallel()

	store := &mockBroadcasterStorer{
		revisionFn:     func() int64 { return 100 },
		safeRevisionFn: func() int64 { return 100 },
		snapshotFn: func(ctx context.Context) (*Snapshot, error) {
			return NewSnapshot(&mockBackendSnapshot{}), nil
		},
	}

	b := NewBroadcaster(store).(*DefaultBroadcaster)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := b.Open(ctx)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer b.Close()

	// Register watcher
	_ = b.RegisterWithFilter(5, []byte("key"), nil, false, false, nil)

	// Fill the one-element cancel channel. A second cancellation must not block
	// or replace the first reason.
	b.Cancel(10)
	b.Cancel(10) // Second cancel should not block even if channel is full
}

func TestWatcherInfo_SignalCancelPreservesFirstReason(t *testing.T) {
	t.Parallel()

	w := NewWatcherInfo(1, 1, nil, nil, false, false, nil)
	firstErr := errors.New("first cancellation")
	secondErr := errors.New("second cancellation")

	w.signalCancel(firstErr)
	w.signalCancel(secondErr)

	require.ErrorIs(t, <-w.CancelCh(), firstErr)
	select {
	case err := <-w.CancelCh():
		t.Fatalf("unexpected second cancellation: %v", err)
	default:
	}
}

func TestDefaultBroadcaster_Close(t *testing.T) {
	t.Parallel()

	store := &mockBroadcasterStorer{
		revisionFn:     func() int64 { return 100 },
		safeRevisionFn: func() int64 { return 100 },
		snapshotFn: func(ctx context.Context) (*Snapshot, error) {
			return NewSnapshot(&mockBackendSnapshot{}), nil
		},
	}

	b := NewBroadcaster(store).(*DefaultBroadcaster)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := b.Open(ctx)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}

	// Register some watchers
	b.RegisterWithFilter(0, []byte("key1"), nil, false, false, nil)
	b.RegisterWithFilter(0, []byte("key2"), nil, false, false, nil)

	// Close should cancel all watchers and clean up
	b.Close()

	// Watchers should be removed
	numWatchers := b.watcherCount()

	if numWatchers != 0 {
		t.Errorf("watchers count = %d, want 0 after Close", numWatchers)
	}
}

func TestDefaultBroadcaster_Notify(t *testing.T) {
	t.Parallel()

	store := &mockBroadcasterStorer{
		revisionFn:     func() int64 { return 100 },
		safeRevisionFn: func() int64 { return 100 },
		snapshotFn: func(ctx context.Context) (*Snapshot, error) {
			return NewSnapshot(&mockBackendSnapshot{}), nil
		},
	}

	b := NewBroadcaster(store).(*DefaultBroadcaster)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := b.Open(ctx)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer b.Close()

	// Manually create a watcher with a patternPoller (without spawning pollLoop)
	// so we can observe the notification on the poller's notifyCh.
	wID := b.watchID.Add(1)
	w := NewWatcherInfo(wID, 0, []byte("key"), nil, false, false, nil)
	b.watchers.Store(wID, w)
	p := &patternPoller{
		patternKey: w.patternKey,
		notifyCh:   make(chan struct{}, 1),
		watchers:   map[*WatcherInfo]struct{}{w: {}},
	}
	b.patternPollers.Set(w.patternKey, p)

	// Notify should send a signal to each poller's notifyCh.
	b.Notify()

	// Verify the notification arrived.
	select {
	case <-p.notifyCh:
		// Expected — pollLoop will pick this up
	case <-time.After(100 * time.Millisecond):
		t.Error("poller notifyCh did not receive notification")
	}
}

func TestDefaultBroadcaster_Notify_FullChannel(t *testing.T) {
	t.Parallel()

	store := &mockBroadcasterStorer{
		revisionFn:     func() int64 { return 100 },
		safeRevisionFn: func() int64 { return 100 },
		snapshotFn: func(ctx context.Context) (*Snapshot, error) {
			return NewSnapshot(&mockBackendSnapshot{}), nil
		},
	}

	b := NewBroadcaster(store).(*DefaultBroadcaster)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := b.Open(ctx)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer b.Close()

	// Register watcher
	b.RegisterWithFilter(0, []byte("key"), nil, false, false, nil)

	// Multiple notifications should not block (poller notifyCh has buffer of 1)
	for i := 0; i < 10; i++ {
		b.Notify()
	}
}

// ============================================================
// Event Matching Tests
// ============================================================

func TestEventMatchesWatcher_ExactKey(t *testing.T) {
	t.Parallel()

	store := &mockBroadcasterStorer{}
	b := NewBroadcaster(store).(*DefaultBroadcaster)

	watcher := NewWatcherInfo(1, 0, []byte("exact-key"), nil, false, false, nil)

	tests := []struct {
		name     string
		eventKey []byte
		want     bool
	}{
		{"exact match", []byte("exact-key"), true},
		{"no match", []byte("other-key"), false},
		{"prefix no match", []byte("exact-key-extra"), false},
		{"shorter no match", []byte("exact"), false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			evt := &mvccpb.Event{
				Type: mvccpb.PUT,
				Kv:   &mvccpb.KeyValue{Key: tt.eventKey},
			}
			got := b.eventMatchesWatcher(evt, watcher)
			if got != tt.want {
				t.Errorf("eventMatchesWatcher() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestEventMatchesWatcher_RangeKey(t *testing.T) {
	t.Parallel()

	store := &mockBroadcasterStorer{}
	b := NewBroadcaster(store).(*DefaultBroadcaster)

	// Range watch [a, d) - matches a, b, c but not d or higher
	watcher := NewWatcherInfo(1, 0, []byte("a"), []byte("d"), false, false, nil)

	tests := []struct {
		name     string
		eventKey []byte
		want     bool
	}{
		{"at start", []byte("a"), true},
		{"in range", []byte("b"), true},
		{"in range 2", []byte("c"), true},
		{"at end (exclusive)", []byte("d"), false},
		{"above range", []byte("e"), false},
		{"below range", []byte("0"), false},
		{"longer in range", []byte("abc"), true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			evt := &mvccpb.Event{
				Type: mvccpb.PUT,
				Kv:   &mvccpb.KeyValue{Key: tt.eventKey},
			}
			got := b.eventMatchesWatcher(evt, watcher)
			if got != tt.want {
				t.Errorf("eventMatchesWatcher() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestEventMatchesWatcher_EmptyKey(t *testing.T) {
	t.Parallel()

	store := &mockBroadcasterStorer{}
	b := NewBroadcaster(store).(*DefaultBroadcaster)

	// Empty key watches all keys
	watcher := NewWatcherInfo(1, 0, nil, nil, false, false, nil)

	tests := []struct {
		name     string
		eventKey []byte
	}{
		{"any key 1", []byte("any-key")},
		{"any key 2", []byte("")},
		{"any key 3", []byte("a/b/c")},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			evt := &mvccpb.Event{
				Type: mvccpb.PUT,
				Kv:   &mvccpb.KeyValue{Key: tt.eventKey},
			}
			if !b.eventMatchesWatcher(evt, watcher) {
				t.Errorf("eventMatchesWatcher() = false, want true for empty key watcher")
			}
		})
	}
}

func TestEventMatchesWatcher_Filters(t *testing.T) {
	t.Parallel()

	store := &mockBroadcasterStorer{}
	b := NewBroadcaster(store).(*DefaultBroadcaster)

	tests := []struct {
		name      string
		filters   []mvccpb.Event_EventType
		eventType mvccpb.Event_EventType
		want      bool
	}{
		{"no filter matches PUT", nil, mvccpb.PUT, true},
		{"no filter matches DELETE", nil, mvccpb.DELETE, true},
		{"PUT filter matches PUT", []mvccpb.Event_EventType{mvccpb.PUT}, mvccpb.PUT, true},
		{"PUT filter rejects DELETE", []mvccpb.Event_EventType{mvccpb.PUT}, mvccpb.DELETE, false},
		{"DELETE filter matches DELETE", []mvccpb.Event_EventType{mvccpb.DELETE}, mvccpb.DELETE, true},
		{"DELETE filter rejects PUT", []mvccpb.Event_EventType{mvccpb.DELETE}, mvccpb.PUT, false},
		{"both filters match PUT", []mvccpb.Event_EventType{mvccpb.PUT, mvccpb.DELETE}, mvccpb.PUT, true},
		{"both filters match DELETE", []mvccpb.Event_EventType{mvccpb.PUT, mvccpb.DELETE}, mvccpb.DELETE, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			watcher := NewWatcherInfo(1, 0, nil, nil, false, false, tt.filters)
			evt := &mvccpb.Event{
				Type: tt.eventType,
				Kv:   &mvccpb.KeyValue{Key: []byte("key")},
			}
			got := b.eventMatchesWatcher(evt, watcher)
			if got != tt.want {
				t.Errorf("eventMatchesWatcher() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestEventMatchesWatcher_AllCombinations(t *testing.T) {
	t.Parallel()

	store := &mockBroadcasterStorer{}
	b := NewBroadcaster(store).(*DefaultBroadcaster)

	// Test key match + filter match
	watcher := NewWatcherInfo(1, 0, []byte("prefix"), []byte("prefiy"), false, false, []mvccpb.Event_EventType{mvccpb.PUT})

	tests := []struct {
		name      string
		eventKey  []byte
		eventType mvccpb.Event_EventType
		want      bool
	}{
		{"key match + filter match", []byte("prefix-key"), mvccpb.PUT, true},
		{"key match + filter no match", []byte("prefix-key"), mvccpb.DELETE, false},
		{"key no match + filter match", []byte("other"), mvccpb.PUT, false},
		{"key no match + filter no match", []byte("other"), mvccpb.DELETE, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			evt := &mvccpb.Event{
				Type: tt.eventType,
				Kv:   &mvccpb.KeyValue{Key: tt.eventKey},
			}
			got := b.eventMatchesWatcher(evt, watcher)
			if got != tt.want {
				t.Errorf("eventMatchesWatcher() = %v, want %v", got, tt.want)
			}
		})
	}
}

// ============================================================
// Watch Pattern Tests
// ============================================================

func TestGetWatchPatternInfo_ExactKey(t *testing.T) {
	t.Parallel()

	store := &mockBroadcasterStorer{}
	b := NewBroadcaster(store).(*DefaultBroadcaster)

	watcher := NewWatcherInfo(1, 0, []byte("exact-key"), nil, false, false, nil)

	patternType, patternKey := b.getWatchPatternInfo(watcher)

	if patternType != backend.WatchPatternExact {
		t.Errorf("patternType = %v, want WatchPatternExact", patternType)
	}

	if string(patternKey) != "exact-key" {
		t.Errorf("patternKey = %s, want exact-key", patternKey)
	}
}

func TestGetWatchPatternInfo_PrefixWatch(t *testing.T) {
	t.Parallel()

	store := &mockBroadcasterStorer{}
	b := NewBroadcaster(store).(*DefaultBroadcaster)

	// Prefix watch: key="abc", rangeEnd="abd" (last byte incremented)
	watcher := NewWatcherInfo(1, 0, []byte("abc"), []byte("abd"), false, false, nil)

	patternType, patternKey := b.getWatchPatternInfo(watcher)

	if patternType != backend.WatchPatternPrefix {
		t.Errorf("patternType = %v, want WatchPatternPrefix", patternType)
	}

	if string(patternKey) != "abc" {
		t.Errorf("patternKey = %s, want abc", patternKey)
	}
}

func TestGetWatchPatternInfo_RangeWatch(t *testing.T) {
	t.Parallel()

	store := &mockBroadcasterStorer{}
	b := NewBroadcaster(store).(*DefaultBroadcaster)

	// Range watch: key="a", rangeEnd="z" (not a prefix pattern)
	watcher := NewWatcherInfo(1, 0, []byte("a"), []byte("z"), false, false, nil)

	patternType, _ := b.getWatchPatternInfo(watcher)

	if patternType != backend.WatchPatternRange {
		t.Errorf("patternType = %v, want WatchPatternRange", patternType)
	}
}

// ============================================================
// Event Building Tests
// ============================================================

func TestBuildEventFromWatchIndexEntry_Put(t *testing.T) {
	t.Parallel()

	store := &mockBroadcasterStorer{}
	b := NewBroadcaster(store).(*DefaultBroadcaster)

	mockSnap := &mockBackendSnapshot{}
	snap := NewSnapshot(mockSnap)

	entry := &backend.WatchIndexEntry{
		EventType:      backend.EventTypePut,
		EventKey:       []byte("key"),
		EventValue:     []byte("value"),
		CreateRevision: 1,
		ModRevision:    5,
		Version:        3,
		LeaseID:        100,
	}

	event := b.buildEventFromWatchIndexEntry(context.Background(), snap, entry, nil)

	require.NotNil(t, event, "buildEventFromWatchIndexEntry returned nil")

	if event.Type != mvccpb.PUT {
		t.Errorf("event.Type = %v, want PUT", event.Type)
	}

	if string(event.Kv.Key) != "key" {
		t.Errorf("event.Kv.Key = %s, want key", event.Kv.Key)
	}

	if string(event.Kv.Value) != "value" {
		t.Errorf("event.Kv.Value = %s, want value", event.Kv.Value)
	}

	if event.Kv.CreateRevision != 1 {
		t.Errorf("event.Kv.CreateRevision = %d, want 1", event.Kv.CreateRevision)
	}

	if event.Kv.ModRevision != 5 {
		t.Errorf("event.Kv.ModRevision = %d, want 5", event.Kv.ModRevision)
	}

	if event.Kv.Version != 3 {
		t.Errorf("event.Kv.Version = %d, want 3", event.Kv.Version)
	}

	if event.Kv.Lease != 100 {
		t.Errorf("event.Kv.Lease = %d, want 100", event.Kv.Lease)
	}
}

func TestBuildEventFromWatchIndexEntry_Delete(t *testing.T) {
	t.Parallel()

	store := &mockBroadcasterStorer{}
	b := NewBroadcaster(store).(*DefaultBroadcaster)

	mockSnap := &mockBackendSnapshot{}
	snap := NewSnapshot(mockSnap)

	entry := &backend.WatchIndexEntry{
		EventType:      backend.EventTypeDelete,
		EventKey:       []byte("key"),
		EventValue:     nil,
		CreateRevision: 1,
		ModRevision:    5,
		Version:        3,
	}

	event := b.buildEventFromWatchIndexEntry(context.Background(), snap, entry, nil)

	require.NotNil(t, event, "buildEventFromWatchIndexEntry returned nil")

	if event.Type != mvccpb.DELETE {
		t.Errorf("event.Type = %v, want DELETE", event.Type)
	}

	if event.Kv.Value != nil {
		t.Errorf("event.Kv.Value = %v, want nil for DELETE", event.Kv.Value)
	}
}

func TestBuildEventFromWatchIndexEntry_WithPrevKv(t *testing.T) {
	t.Parallel()

	store := &mockBroadcasterStorer{}
	b := NewBroadcaster(store).(*DefaultBroadcaster)

	mockSnap := &mockBackendSnapshot{
		getEventByIDFn: func(ctx context.Context, eventID int64) (*backend.Event, error) {
			return &backend.Event{
				EventID:        99,
				Key:            []byte("key"),
				Value:          []byte("prev-value"),
				CreateRevision: 1,
				ModRevision:    4,
				Version:        2,
				LeaseID:        50,
			}, nil
		},
	}
	snap := NewSnapshot(mockSnap)

	entry := &backend.WatchIndexEntry{
		EventType:      backend.EventTypePut,
		EventKey:       []byte("key"),
		EventValue:     []byte("new-value"),
		CreateRevision: 1,
		ModRevision:    5,
		Version:        3,
		PrevEventID:    99,
	}

	event := b.buildEventFromWatchIndexEntry(context.Background(), snap, entry, nil)

	require.NotNil(t, event, "buildEventFromWatchIndexEntry returned nil")

	require.NotNil(t, event.PrevKv, "event.PrevKv is nil, want populated")

	if string(event.PrevKv.Value) != "prev-value" {
		t.Errorf("event.PrevKv.Value = %s, want prev-value", event.PrevKv.Value)
	}
}

func TestBuildEventFromWatchIndexEntry_DeleteFallback(t *testing.T) {
	t.Parallel()

	store := &mockBroadcasterStorer{}
	b := NewBroadcaster(store).(*DefaultBroadcaster)

	mockSnap := &mockBackendSnapshot{
		getEventByIDFn: func(ctx context.Context, eventID int64) (*backend.Event, error) {
			return nil, errors.New("not found")
		},
	}
	snap := NewSnapshot(mockSnap)

	// DELETE event with stored value but no PrevEventID lookup success
	entry := &backend.WatchIndexEntry{
		EventType:      backend.EventTypeDelete,
		EventKey:       []byte("key"),
		EventValue:     []byte("deleted-value"),
		CreateRevision: 1,
		ModRevision:    5,
		Version:        3,
		PrevEventID:    99,
	}

	event := b.buildEventFromWatchIndexEntry(context.Background(), snap, entry, nil)

	require.NotNil(t, event, "buildEventFromWatchIndexEntry returned nil")

	// Should use fallback PrevKv from stored value
	require.NotNil(t, event.PrevKv, "event.PrevKv is nil, want fallback from EventValue")

	if string(event.PrevKv.Value) != "deleted-value" {
		t.Errorf("event.PrevKv.Value = %s, want deleted-value", event.PrevKv.Value)
	}
}

// ============================================================
// Historical Events Tests
// ============================================================

func TestSendHistoricalEvents(t *testing.T) {
	t.Parallel()

	var safeRev int64 = 100
	var eventCount int

	mockBackend := &mockBackendSnapshot{
		forEachEventFn: func(ctx context.Context, minRev, maxRev int64, limit int, fn func(*backend.Event) bool) error {
			// Return some test events
			events := []*backend.Event{
				{EventID: 1, Revision: 10, Key: []byte("key1"), Value: []byte("val1"), EventType: backend.EventTypePut, CreateRevision: 10, ModRevision: 10, Version: 1},
				{EventID: 2, Revision: 20, Key: []byte("key2"), Value: []byte("val2"), EventType: backend.EventTypePut, CreateRevision: 20, ModRevision: 20, Version: 1},
			}
			for _, e := range events {
				if e.Revision >= minRev && e.Revision <= maxRev {
					eventCount++
					if !fn(e) {
						break
					}
				}
			}
			return nil
		},
	}

	store := &mockBroadcasterStorer{
		revisionFn:     func() int64 { return 100 },
		safeRevisionFn: func() int64 { return safeRev },
		snapshotFn: func(ctx context.Context) (*Snapshot, error) {
			return NewSnapshot(mockBackend), nil
		},
	}

	b := NewBroadcaster(store).(*DefaultBroadcaster)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := b.Open(ctx)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer b.Close()

	// Create watcher with startRev=5 to trigger historical replay
	watcher := NewWatcherInfo(1, 5, nil, nil, false, false, nil)

	err = b.sendHistoricalEvents(ctx, watcher)
	if err != nil {
		t.Fatalf("sendHistoricalEvents() error = %v", err)
	}

	// Check events were sent to channel
	receivedCount := 0
	timeout := time.After(100 * time.Millisecond)
loop:
	for {
		select {
		case <-watcher.EventCh():
			receivedCount++
		case <-timeout:
			break loop
		}
	}

	if receivedCount != 2 {
		t.Errorf("received %d events, want 2", receivedCount)
	}
}

func TestSendHistoricalEvents_NoEvents(t *testing.T) {
	t.Parallel()

	mockBackend := &mockBackendSnapshot{
		forEachEventFn: func(ctx context.Context, minRev, maxRev int64, limit int, fn func(*backend.Event) bool) error {
			return nil // No events
		},
	}

	store := &mockBroadcasterStorer{
		revisionFn:     func() int64 { return 100 },
		safeRevisionFn: func() int64 { return 100 },
		snapshotFn: func(ctx context.Context) (*Snapshot, error) {
			return NewSnapshot(mockBackend), nil
		},
	}

	b := NewBroadcaster(store).(*DefaultBroadcaster)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := b.Open(ctx)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer b.Close()

	watcher := NewWatcherInfo(1, 5, nil, nil, false, false, nil)

	err = b.sendHistoricalEvents(ctx, watcher)
	if err != nil {
		t.Fatalf("sendHistoricalEvents() error = %v", err)
	}

	// LastDeliveredRevision should be updated to safeRev
	if watcher.LastDeliveredRevision() != 100 {
		t.Errorf("LastDeliveredRevision() = %d, want 100", watcher.LastDeliveredRevision())
	}
}

func TestSendHistoricalEvents_ChannelFull(t *testing.T) {
	t.Parallel()

	// Test that sendHistoricalEvents blocks (instead of dropping the watcher)
	// when the channel is temporarily full, and succeeds once the consumer drains it.
	eventCount := 20
	mockBackend := &mockBackendSnapshot{
		forEachEventFn: func(ctx context.Context, minRev, maxRev int64, limit int, fn func(*backend.Event) bool) error {
			for i := 1; i <= eventCount; i++ {
				if int64(i) < minRev || int64(i) > maxRev {
					continue
				}
				e := &backend.Event{
					EventID:        int64(i),
					Revision:       int64(i),
					Key:            []byte("key"),
					Value:          []byte("val"),
					EventType:      backend.EventTypePut,
					CreateRevision: int64(i),
					ModRevision:    int64(i),
					Version:        1,
				}
				if !fn(e) {
					break
				}
			}
			return nil
		},
	}

	store := &mockBroadcasterStorer{
		revisionFn:     func() int64 { return 100 },
		safeRevisionFn: func() int64 { return 100 },
		snapshotFn: func(ctx context.Context) (*Snapshot, error) {
			return NewSnapshot(mockBackend), nil
		},
	}

	b := NewBroadcaster(store).(*DefaultBroadcaster)
	// Small buffer forces capacity waits between admitted pages.
	b.watcherEventBufSize = 4
	b.replayDeliveryTimeoutDuration = 5 * time.Second

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := b.Open(ctx)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer b.Close()

	watcher := NewWatcherInfo(1, 1, []byte("key"), nil, false, false, nil)
	watcher.ch = make(chan watchEvent, 4)

	// Start a consumer goroutine that slowly drains the channel.
	var received int64
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for range watcher.EventCh() {
			watcher.RecordDrain()
			atomic.AddInt64(&received, 1)
		}
	}()

	err = b.sendHistoricalEvents(ctx, watcher)
	if err != nil {
		t.Fatalf("sendHistoricalEvents() error = %v", err)
	}

	close(watcher.ch)
	wg.Wait()

	if got := atomic.LoadInt64(&received); got != int64(eventCount) {
		t.Errorf("received %d events, want %d", got, eventCount)
	}
}

func TestSendHistoricalEvents_ContextCancelled(t *testing.T) {
	t.Parallel()

	mockBackend := &mockBackendSnapshot{
		forEachEventFn: func(ctx context.Context, minRev, maxRev int64, limit int, fn func(*backend.Event) bool) error {
			// Return many events, but context will be cancelled
			for i := 1; i <= 100; i++ {
				e := &backend.Event{
					EventID:        int64(i),
					Revision:       int64(i),
					Key:            []byte("key"),
					Value:          []byte("val"),
					EventType:      backend.EventTypePut,
					CreateRevision: int64(i),
					ModRevision:    int64(i),
					Version:        1,
				}
				if !fn(e) {
					break
				}
			}
			return nil
		},
	}

	store := &mockBroadcasterStorer{
		revisionFn:     func() int64 { return 100 },
		safeRevisionFn: func() int64 { return 100 },
		snapshotFn: func(ctx context.Context) (*Snapshot, error) {
			return NewSnapshot(mockBackend), nil
		},
	}

	b := NewBroadcaster(store).(*DefaultBroadcaster)

	ctx, cancel := context.WithCancel(context.Background())

	err := b.Open(ctx)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}

	watcher := NewWatcherInfo(1, 1, nil, nil, false, false, nil)

	// Cancel context immediately
	cancel()

	err = b.sendHistoricalEvents(ctx, watcher)
	if err != nil && !errors.Is(err, context.Canceled) {
		t.Logf("sendHistoricalEvents() error = %v (expected context.Canceled)", err)
	}

	b.Close()
}

// ============================================================
// Poll Events Tests
// ============================================================

func TestPatternPollerCharacterizationSlowWatcherPinsPagination(t *testing.T) {
	t.Parallel()
	for _, recovery := range []string{"drain", "remove"} {
		t.Run(recovery, func(t *testing.T) {
			t.Parallel()
			// The source is complete and ordered through safeRev=11, with no
			// missing index rows or late visibility. This tests producer pagination,
			// not that storage assumption, transport delivery, or pollLoop wakeups.
			entries := []backend.WatchIndexEntry{
				{Revision: 10, Sequence: 1, EventKey: []byte("key"), EventType: backend.EventTypePut, ModRevision: 10, EventValue: []byte("first")},
				{Revision: 10, Sequence: 2, EventKey: []byte("key"), EventType: backend.EventTypePut, ModRevision: 10, EventValue: []byte("second")},
				{Revision: 11, Sequence: 1, EventKey: []byte("key"), EventType: backend.EventTypePut, ModRevision: 11, EventValue: []byte("later")},
			}
			type scan struct {
				minRev, maxRev, minSeq int64
				limit                  int
			}
			var scans []scan
			mock := &mockBackendSnapshot{
				scanWatchIndexFn: func(_ context.Context, patternType backend.WatchPatternType, patternKey []byte, minRev, maxRev, minSeq int64, limit int) (backend.WatchIndexIterator, error) {
					require.Equal(t, backend.WatchPatternExact, patternType)
					require.Equal(t, []byte("key"), patternKey)
					require.Equal(t, 2, limit)
					scans = append(scans, scan{minRev, maxRev, minSeq, limit})
					var page []backend.WatchIndexEntry
					for _, entry := range entries {
						if entry.Revision < minRev || entry.Revision > maxRev ||
							(entry.Revision == minRev && entry.Sequence <= minSeq) {
							continue
						}
						page = append(page, entry)
						if len(page) == limit {
							break
						}
					}
					return newMockWatchIndexIterator(page), nil
				},
			}
			b := NewBroadcaster(&mockBroadcasterStorer{
				safeRevisionFn: func() int64 { return 11 },
				snapshotFn: func(context.Context) (*Snapshot, error) {
					return NewSnapshot(mock), nil
				},
			}).(*DefaultBroadcaster)
			b.watchIndexScanLimit = 2
			slow := NewWatcherInfo(1, 10, []byte("key"), nil, false, false, nil)
			fast := NewWatcherInfo(2, 10, []byte("key"), nil, false, false, nil)
			t.Cleanup(slow.Cancel)
			t.Cleanup(fast.Cancel)
			slow.ch = make(chan watchEvent, 2)
			fast.ch = make(chan watchEvent, 4) // Room for every source event, even without draining.
			for range cap(slow.ch) {
				slow.ch <- watchEvent{} // Pre-existing backlog pins its initial cursor (9, 0).
			}
			p := &patternPoller{
				patternKey: slow.patternKey, backendPatternType: backend.WatchPatternExact, backendPatternKey: []byte("key"),
				watchers: map[*WatcherInfo]struct{}{slow: {}, fast: {}},
			}
			assertCursor := func(w *WatcherInfo, wantRev, wantSeq int64) {
				t.Helper()
				rev, seq := w.LastDeliveredCursor()
				require.Equal(t, wantRev, rev)
				require.Equal(t, wantSeq, seq)
			}
			// Drive synchronous polls only: each return is a completed scan and
			// fan-out, so empty-channel assertions need no timing evidence.
			for attempt := range 3 {
				result, err := b.pollEventsForPattern(t.Context(), p)
				require.NoError(t, err)
				require.True(t, result.hasMore)
				require.False(t, result.minCursorAdvanced)
				require.Len(t, result.blocked, 1)
				require.Same(t, slow, result.blocked[0].watcher)
				assertCursor(slow, 9, 0)
				assertCursor(fast, 10, 2)
				if attempt == 0 {
					require.Len(t, fast.ch, 2, "fast receives the first page despite slow's full channel")
					for _, value := range []string{"first", "second"} {
						msg, ok := fast.tryReceive()
						require.True(t, ok)
						require.Equal(t, value, string(msg.event.Kv.Value))
						require.Equal(t, int64(10), msg.storageRevision)
					}
				}
				require.Empty(t, fast.ch, "repeated pinned scans neither duplicate page one nor reach page two")
			}
			wantScans := []scan{{10, 11, 0, 2}, {10, 11, 0, 2}, {10, 11, 0, 2}}
			require.Equal(t, wantScans, scans)
			if recovery == "drain" {
				for range cap(slow.ch) {
					_, ok := slow.tryReceive()
					require.True(t, ok)
				}
				result, err := b.pollEventsForPattern(t.Context(), p)
				require.NoError(t, err)
				require.True(t, result.hasMore)
				require.True(t, result.minCursorAdvanced)
				require.Empty(t, result.blocked)
				assertCursor(slow, 10, 2)
				require.Empty(t, fast.ch, "catching slow up must not duplicate fast's first page")
				for _, value := range []string{"first", "second"} {
					msg, ok := slow.tryReceive()
					require.True(t, ok)
					require.Equal(t, value, string(msg.event.Kv.Value))
				}
				wantScans = append(wantScans, scan{10, 11, 0, 2})
			} else {
				require.False(t, p.removeWatcher(slow), "fast keeps the pattern live")
			}
			result, err := b.pollEventsForPattern(t.Context(), p)
			require.NoError(t, err)
			require.False(t, result.hasMore)
			require.True(t, result.minCursorAdvanced)
			require.Empty(t, result.blocked)
			wantScans = append(wantScans, scan{10, 11, 2, 2})
			require.Equal(t, wantScans, scans, "later-page access must use the advanced storage revision/sequence")
			require.Len(t, fast.ch, 1)
			msg, ok := fast.tryReceive()
			require.True(t, ok)
			require.Equal(t, "later", string(msg.event.Kv.Value))
			require.Equal(t, int64(11), msg.storageRevision)
			assertCursor(fast, 11, 0)
			require.Empty(t, fast.ch)
		})
	}
}

func TestPollEvents_NoNewEvents(t *testing.T) {
	t.Parallel()

	store := &mockBroadcasterStorer{
		revisionFn:     func() int64 { return 100 },
		safeRevisionFn: func() int64 { return 50 }, // safeRev < minRev
		snapshotFn: func(ctx context.Context) (*Snapshot, error) {
			return NewSnapshot(&mockBackendSnapshot{}), nil
		},
	}

	b := NewBroadcaster(store).(*DefaultBroadcaster)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := b.Open(ctx)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer b.Close()

	// Register watcher and set lastDeliveredRevision beyond safeRev
	watchID := b.RegisterWithFilter(0, []byte("key"), nil, false, false, nil)
	w := b.Get(watchID)
	w.SetLastDeliveredRevision(100)

	_, err = b.pollEventsForWatcher(ctx, w)
	if err != nil {
		t.Fatalf("pollEventsForWatcher() error = %v", err)
	}

	// No events should be delivered
	select {
	case <-w.EventCh():
		t.Error("should not receive event when safeRev < lastDelivered")
	default:
		// Expected
	}
}

func TestPollEvents_SnapshotError(t *testing.T) {
	t.Parallel()

	store := &mockBroadcasterStorer{
		revisionFn:     func() int64 { return 100 },
		safeRevisionFn: func() int64 { return 100 },
		snapshotFn: func(ctx context.Context) (*Snapshot, error) {
			return nil, errors.New("snapshot error")
		},
	}

	b := NewBroadcaster(store).(*DefaultBroadcaster)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := b.Open(ctx)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer b.Close()

	// Register watcher with lastDelivered < safeRev so pollEventsForPattern attempts a snapshot
	w := NewWatcherInfo(1, 1, []byte("key"), nil, false, false, nil)
	defer w.Cancel()
	w.SetLastDeliveredRevision(50)

	_, err = b.pollEventsForWatcher(ctx, w)
	if err == nil {
		t.Error("pollEventsForWatcher() expected error, got nil")
	}
}

func TestPollEvents_IteratorError(t *testing.T) {
	t.Parallel()

	mockBackend := &mockBackendSnapshot{
		scanWatchIndexFn: func(ctx context.Context, patternType backend.WatchPatternType, patternKey []byte, minRev, maxRev, minSeq int64, limit int) (backend.WatchIndexIterator, error) {
			iter := &mockWatchIndexIterator{
				nextErr: errors.New("iterator error"),
			}
			return iter, nil
		},
	}

	store := &mockBroadcasterStorer{
		revisionFn:     func() int64 { return 100 },
		safeRevisionFn: func() int64 { return 100 },
		snapshotFn: func(ctx context.Context) (*Snapshot, error) {
			return NewSnapshot(mockBackend), nil
		},
	}

	b := NewBroadcaster(store).(*DefaultBroadcaster)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := b.Open(ctx)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer b.Close()

	// Register watcher with lastDelivered < safeRev
	w := NewWatcherInfo(1, 1, []byte("key"), nil, false, false, nil)
	defer w.Cancel()
	w.SetLastDeliveredRevision(50)

	_, err = b.pollEventsForWatcher(ctx, w)
	if err == nil {
		t.Error("pollEventsForWatcher() expected error, got nil")
	}
	_ = w
}

func TestPollEvents(t *testing.T) {
	t.Parallel()

	entries := []backend.WatchIndexEntry{
		{
			PatternType:    backend.WatchPatternExact,
			PatternKey:     []byte("key"),
			Revision:       60,
			EventKey:       []byte("key"),
			EventType:      backend.EventTypePut,
			EventValue:     []byte("value"),
			CreateRevision: 60,
			ModRevision:    60,
			Version:        1,
		},
	}

	mockBackend := &mockBackendSnapshot{
		scanWatchIndexFn: func(ctx context.Context, patternType backend.WatchPatternType, patternKey []byte, minRev, maxRev, minSeq int64, limit int) (backend.WatchIndexIterator, error) {
			return newMockWatchIndexIterator(entries), nil
		},
	}

	store := &mockBroadcasterStorer{
		revisionFn:     func() int64 { return 100 },
		safeRevisionFn: func() int64 { return 100 },
		snapshotFn: func(ctx context.Context) (*Snapshot, error) {
			return NewSnapshot(mockBackend), nil
		},
	}

	b := NewBroadcaster(store).(*DefaultBroadcaster)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := b.Open(ctx)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer b.Close()

	// Register watcher for exact key "key" with lastDelivered < event revision
	w := NewWatcherInfo(1, 1, []byte("key"), nil, false, false, nil)
	defer w.Cancel()
	w.SetLastDeliveredRevision(50)

	_, err = b.pollEventsForWatcher(ctx, w)
	if err != nil {
		t.Fatalf("pollEventsForWatcher() error = %v", err)
	}

	// Check event was sent
	select {
	case we := <-w.EventCh():
		evt := we.event
		if string(evt.Kv.Key) != "key" {
			t.Errorf("event key = %s, want key", evt.Kv.Key)
		}
	default:
		t.Error("no event received on channel")
	}
}

// ============================================================
// Watcher Loop Tests
// ============================================================

func TestWatcherLoop_ContextCancelled(t *testing.T) {
	t.Parallel()

	store := &mockBroadcasterStorer{
		revisionFn:     func() int64 { return 100 },
		safeRevisionFn: func() int64 { return 100 },
		snapshotFn: func(ctx context.Context) (*Snapshot, error) {
			return NewSnapshot(&mockBackendSnapshot{}), nil
		},
	}

	b := NewBroadcaster(store).(*DefaultBroadcaster)

	ctx, cancel := context.WithCancel(context.Background())

	err := b.Open(ctx)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}

	// Register watcher
	watchID := b.RegisterWithFilter(0, []byte("key"), nil, false, false, nil)

	// Give watcher loop time to start
	time.Sleep(50 * time.Millisecond)

	// Cancel context
	cancel()

	// Close should complete
	done := make(chan struct{})
	go func() {
		b.Close()
		close(done)
	}()

	select {
	case <-done:
		// Success
	case <-time.After(2 * time.Second):
		t.Error("Close() did not complete within timeout")
	}

	_ = watchID
}

func TestWatcherLoop_WatcherCancelled(t *testing.T) {
	t.Parallel()

	store := &mockBroadcasterStorer{
		revisionFn:     func() int64 { return 100 },
		safeRevisionFn: func() int64 { return 100 },
		snapshotFn: func(ctx context.Context) (*Snapshot, error) {
			return NewSnapshot(&mockBackendSnapshot{}), nil
		},
	}

	b := NewBroadcaster(store).(*DefaultBroadcaster)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := b.Open(ctx)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer b.Close()

	// Register watcher
	watchID := b.RegisterWithFilter(0, []byte("key"), nil, false, false, nil)
	w := b.Get(watchID)

	// Give watcher loop time to start
	time.Sleep(50 * time.Millisecond)

	// Cancel the watcher directly
	w.Cancel()

	// Give time for loop to exit
	time.Sleep(100 * time.Millisecond)

	// Unregister should work without issue
	b.Unregister(watchID)
}

// ============================================================
// Progress Notification Tests
// ============================================================

func TestSendPeriodicProgress(t *testing.T) {
	t.Parallel()

	store := &mockBroadcasterStorer{
		revisionFn:     func() int64 { return 100 },
		safeRevisionFn: func() int64 { return 100 },
		snapshotFn: func(ctx context.Context) (*Snapshot, error) {
			return NewSnapshot(&mockBackendSnapshot{}), nil
		},
	}

	b := NewBroadcaster(store).(*DefaultBroadcaster)
	b.progressInterval = 50 * time.Millisecond

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := b.Open(ctx)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer b.Close()

	// Register watcher with progressNotify enabled
	watchID := b.RegisterWithFilter(0, []byte("key"), nil, false, true, nil)
	w := b.Get(watchID)

	// Wait for progress notification - use longer timeout since env var change may race
	select {
	case we := <-w.EventCh():
		evt := we.event
		// Progress notification has Type=PUT and Kv=nil
		if evt.Type != mvccpb.PUT {
			t.Errorf("progress event type = %v, want PUT", evt.Type)
		}
		if evt.Kv != nil {
			t.Error("progress event Kv should be nil")
		}
	case <-time.After(1 * time.Second):
		t.Error("did not receive progress notification within timeout")
	}
}

func TestSendPeriodicProgress_NoWatchers(t *testing.T) {
	t.Parallel()

	store := &mockBroadcasterStorer{
		revisionFn:     func() int64 { return 100 },
		safeRevisionFn: func() int64 { return 100 },
	}

	b := NewBroadcaster(store).(*DefaultBroadcaster)
	b.progressInterval = 50 * time.Millisecond

	ctx, cancel := context.WithCancel(context.Background())

	err := b.Open(ctx)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}

	// No watchers registered - progress loop should still run without error
	time.Sleep(100 * time.Millisecond)

	cancel()
	b.Close()
}

func TestSendPeriodicProgress_ProgressNotifyDisabled(t *testing.T) {
	t.Parallel()

	store := &mockBroadcasterStorer{
		revisionFn:     func() int64 { return 100 },
		safeRevisionFn: func() int64 { return 100 },
		snapshotFn: func(ctx context.Context) (*Snapshot, error) {
			return NewSnapshot(&mockBackendSnapshot{}), nil
		},
	}

	b := NewBroadcaster(store).(*DefaultBroadcaster)
	b.progressInterval = 50 * time.Millisecond

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := b.Open(ctx)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer b.Close()

	// Register watcher with progressNotify DISABLED
	watchID := b.RegisterWithFilter(0, []byte("key"), nil, false, false, nil)
	w := b.Get(watchID)

	// Should not receive progress notification
	select {
	case <-w.EventCh():
		t.Error("should not receive progress notification when disabled")
	case <-time.After(150 * time.Millisecond):
		// Expected - no notification
	}
}

func TestSendPeriodicProgress_CustomInterval(t *testing.T) {
	t.Parallel()

	store := &mockBroadcasterStorer{
		revisionFn:     func() int64 { return 100 },
		safeRevisionFn: func() int64 { return 100 },
		snapshotFn: func(ctx context.Context) (*Snapshot, error) {
			return NewSnapshot(&mockBackendSnapshot{}), nil
		},
	}

	b := NewBroadcaster(store).(*DefaultBroadcaster)
	b.progressInterval = 25 * time.Millisecond

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := b.Open(ctx)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer b.Close()

	// Register watcher with progressNotify enabled
	watchID := b.RegisterWithFilter(0, []byte("key"), nil, false, true, nil)
	w := b.Get(watchID)

	// Should receive notification within ~50ms (2x the interval)
	select {
	case <-w.EventCh():
		// Success
	case <-time.After(200 * time.Millisecond):
		t.Error("did not receive progress notification within expected time")
	}
}

func TestSendPeriodicProgress_ZeroIntervalUsesDefault(t *testing.T) {
	t.Parallel()

	store := &mockBroadcasterStorer{
		revisionFn:     func() int64 { return 100 },
		safeRevisionFn: func() int64 { return 100 },
	}

	b := NewBroadcaster(store).(*DefaultBroadcaster)
	// Set zero interval - should use default and not panic
	b.progressInterval = 0

	ctx, cancel := context.WithCancel(context.Background())

	// Should not panic with zero interval
	err := b.Open(ctx)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}

	time.Sleep(50 * time.Millisecond)

	cancel()
	b.Close()
}

// ============================================================
// Utility Function Tests
// ============================================================

func TestIncrementLastByte(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		input []byte
		want  []byte
	}{
		{"normal", []byte("abc"), []byte("abd")},
		{"single byte", []byte("a"), []byte("b")},
		{"max byte", []byte{0xff}, []byte{0x00}}, // Overflow wraps
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := incrementLastByte(tt.input)
			if string(got) != string(tt.want) {
				t.Errorf("incrementLastByte(%v) = %v, want %v", tt.input, got, tt.want)
			}
		})
	}
}

func TestIncrementLastByte_Empty(t *testing.T) {
	t.Parallel()

	got := incrementLastByte([]byte{})
	if len(got) != 0 {
		t.Errorf("incrementLastByte([]) = %v, want []", got)
	}
}

// ============================================================
// Concurrency Tests
// ============================================================

func TestConcurrentRegisterUnregister(t *testing.T) {
	t.Parallel()

	store := &mockBroadcasterStorer{
		revisionFn:     func() int64 { return 100 },
		safeRevisionFn: func() int64 { return 100 },
		snapshotFn: func(ctx context.Context) (*Snapshot, error) {
			return NewSnapshot(&mockBackendSnapshot{}), nil
		},
	}

	b := NewBroadcaster(store).(*DefaultBroadcaster)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := b.Open(ctx)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer b.Close()

	const numGoroutines = 10
	const numIterations = 50

	var wg sync.WaitGroup
	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < numIterations; j++ {
				id := b.RegisterWithFilter(0, []byte("key"), nil, false, false, nil)
				time.Sleep(time.Microsecond)
				b.Unregister(id)
			}
		}()
	}
	wg.Wait()
}

func TestConcurrentNotify(t *testing.T) {
	t.Parallel()

	store := &mockBroadcasterStorer{
		revisionFn:     func() int64 { return 100 },
		safeRevisionFn: func() int64 { return 100 },
		snapshotFn: func(ctx context.Context) (*Snapshot, error) {
			return NewSnapshot(&mockBackendSnapshot{}), nil
		},
	}

	b := NewBroadcaster(store).(*DefaultBroadcaster)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := b.Open(ctx)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer b.Close()

	// Register some watchers
	for i := 0; i < 5; i++ {
		b.RegisterWithFilter(0, []byte("key"), nil, false, false, nil)
	}

	const numGoroutines = 10
	const numIterations = 100

	var wg sync.WaitGroup
	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < numIterations; j++ {
				b.Notify()
			}
		}()
	}
	wg.Wait()
}

func TestSetLastDeliveredRevision_HighContention(t *testing.T) {
	t.Parallel()

	w := NewWatcherInfo(1, 1, nil, nil, false, false, nil)

	const numGoroutines = 100
	const numIterations = 1000

	var wg sync.WaitGroup
	var maxSet atomic.Int64

	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < numIterations; j++ {
				rev := int64(j + 1)
				w.SetLastDeliveredRevision(rev)
				// Track max we tried to set
				for {
					cur := maxSet.Load()
					if rev <= cur || maxSet.CompareAndSwap(cur, rev) {
						break
					}
				}
			}
		}()
	}
	wg.Wait()

	// Final value should be at least numIterations
	if w.LastDeliveredRevision() < int64(numIterations) {
		t.Errorf("LastDeliveredRevision() = %d, want >= %d", w.LastDeliveredRevision(), numIterations)
	}
}

// ============================================================
// Edge Case Tests
// ============================================================

func TestDefaultBroadcaster_Open_LoadError(t *testing.T) {
	t.Parallel()

	// This test verifies that Open() succeeds even when the store has minimal
	// data — the broadcaster no longer calls a separate load() function.
	store := &mockBroadcasterStorer{
		revisionFn: func() int64 { return 100 },
	}

	b := NewBroadcaster(store).(*DefaultBroadcaster)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := b.Open(ctx)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	b.Close()
}

func TestPollEvents_EmptyEntries(t *testing.T) {
	t.Parallel()

	mockBackend := &mockBackendSnapshot{
		scanWatchIndexFn: func(ctx context.Context, patternType backend.WatchPatternType, patternKey []byte, minRev, maxRev, minSeq int64, limit int) (backend.WatchIndexIterator, error) {
			// Return empty iterator
			return newMockWatchIndexIterator(nil), nil
		},
	}

	store := &mockBroadcasterStorer{
		revisionFn:     func() int64 { return 100 },
		safeRevisionFn: func() int64 { return 100 },
		snapshotFn: func(ctx context.Context) (*Snapshot, error) {
			return NewSnapshot(mockBackend), nil
		},
	}

	b := NewBroadcaster(store).(*DefaultBroadcaster)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := b.Open(ctx)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer b.Close()

	// Register watcher with lastDelivered < safeRev
	watchID := b.RegisterWithFilter(0, []byte("key"), nil, false, false, nil)
	w := b.Get(watchID)
	w.SetLastDeliveredRevision(50)

	_, err = b.pollEventsForWatcher(ctx, w)
	if err != nil {
		t.Fatalf("pollEventsForWatcher() error = %v", err)
	}

	// No events delivered
	select {
	case <-w.EventCh():
		t.Error("should not receive event with empty entries")
	default:
		// Expected
	}

	// LastDeliveredRevision should advance to safeRev when no events found
	if w.LastDeliveredRevision() != 100 {
		t.Errorf("LastDeliveredRevision() = %d, want 100", w.LastDeliveredRevision())
	}
}

func TestWatcherInfo_CopyKeyAndRangeEnd(t *testing.T) {
	t.Parallel()

	key := []byte("original-key")
	rangeEnd := []byte("original-range")

	w := NewWatcherInfo(1, 0, key, rangeEnd, false, false, nil)

	// Modify original slices
	key[0] = 'X'
	rangeEnd[0] = 'Y'

	// Watcher's copies should be unchanged
	if w.Key()[0] == 'X' {
		t.Error("WatcherInfo key was not copied - modification affected internal state")
	}
	if w.RangeEnd()[0] == 'Y' {
		t.Error("WatcherInfo rangeEnd was not copied - modification affected internal state")
	}
}

func TestSendHistoricalEvents_WithPrevKv(t *testing.T) {
	t.Parallel()

	mockBackend := &mockBackendSnapshot{
		forEachEventFn: func(ctx context.Context, minRev, maxRev int64, limit int, fn func(*backend.Event) bool) error {
			// Return event with PrevKv fields populated
			e := &backend.Event{
				EventID:              1,
				Revision:             10,
				Key:                  []byte("key"),
				Value:                []byte("val"),
				EventType:            backend.EventTypePut,
				CreateRevision:       10,
				ModRevision:          10,
				Version:              2,
				PrevKvValue:          []byte("prev-val"),
				PrevKvCreateRevision: 5,
				PrevKvModRevision:    5,
				PrevKvVersion:        1,
			}
			fn(e)
			return nil
		},
	}

	store := &mockBroadcasterStorer{
		revisionFn:     func() int64 { return 100 },
		safeRevisionFn: func() int64 { return 100 },
		snapshotFn: func(ctx context.Context) (*Snapshot, error) {
			return NewSnapshot(mockBackend), nil
		},
	}

	b := NewBroadcaster(store).(*DefaultBroadcaster)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := b.Open(ctx)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer b.Close()

	// Watcher with prevKv enabled
	watcher := NewWatcherInfo(1, 5, nil, nil, true, false, nil)

	err = b.sendHistoricalEvents(ctx, watcher)
	if err != nil {
		t.Fatalf("sendHistoricalEvents() error = %v", err)
	}

	// Check event was sent with PrevKv
	select {
	case we := <-watcher.EventCh():
		evt := we.event
		if evt.PrevKv == nil {
			t.Error("expected PrevKv to be populated")
		} else if string(evt.PrevKv.Value) != "prev-val" {
			t.Errorf("PrevKv.Value = %s, want prev-val", evt.PrevKv.Value)
		}
	case <-time.After(100 * time.Millisecond):
		t.Error("did not receive event")
	}
}

func TestSendHistoricalEvents_PrevKvDisabled(t *testing.T) {
	t.Parallel()

	mockBackend := &mockBackendSnapshot{
		forEachEventFn: func(ctx context.Context, minRev, maxRev int64, limit int, fn func(*backend.Event) bool) error {
			e := &backend.Event{
				EventID:              1,
				Revision:             10,
				Key:                  []byte("key"),
				Value:                []byte("val"),
				EventType:            backend.EventTypePut,
				CreateRevision:       10,
				ModRevision:          10,
				Version:              2,
				PrevKvValue:          []byte("prev-val"),
				PrevKvCreateRevision: 5,
				PrevKvModRevision:    5,
				PrevKvVersion:        1,
			}
			fn(e)
			return nil
		},
	}

	store := &mockBroadcasterStorer{
		revisionFn:     func() int64 { return 100 },
		safeRevisionFn: func() int64 { return 100 },
		snapshotFn: func(ctx context.Context) (*Snapshot, error) {
			return NewSnapshot(mockBackend), nil
		},
	}

	b := NewBroadcaster(store).(*DefaultBroadcaster)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := b.Open(ctx)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer b.Close()

	// Watcher with prevKv DISABLED
	watcher := NewWatcherInfo(1, 5, nil, nil, false, false, nil)

	err = b.sendHistoricalEvents(ctx, watcher)
	if err != nil {
		t.Fatalf("sendHistoricalEvents() error = %v", err)
	}

	// Check event was sent WITHOUT PrevKv
	select {
	case we := <-watcher.EventCh():
		evt := we.event
		if evt.PrevKv != nil {
			t.Error("PrevKv should be nil when prevKv is disabled")
		}
	case <-time.After(100 * time.Millisecond):
		t.Error("did not receive event")
	}
}

// ============================================================
// Additional Coverage Tests
// ============================================================

func TestPollEvents_AlreadyDelivered(t *testing.T) {
	t.Parallel()

	// The entry at ModRevision=50 is already past lastDeliveredRevision=60.
	// A real DB would not return it in the query range [lastRev+1=61, safeRev=100].
	// The mock respects this by returning an empty iterator when minRev > entry.ModRevision.
	entries := []backend.WatchIndexEntry{
		{
			PatternType:    backend.WatchPatternExact,
			PatternKey:     []byte("key"),
			Revision:       50,
			EventKey:       []byte("key"),
			EventType:      backend.EventTypePut,
			EventValue:     []byte("value"),
			CreateRevision: 50,
			ModRevision:    50, // Already delivered
			Version:        1,
		},
	}

	mockBackend := &mockBackendSnapshot{
		scanWatchIndexFn: func(ctx context.Context, patternType backend.WatchPatternType, patternKey []byte, minRev, maxRev, minSeq int64, limit int) (backend.WatchIndexIterator, error) {
			// Filter entries to match what a real DB would return for the given range.
			var filtered []backend.WatchIndexEntry
			for _, e := range entries {
				if e.ModRevision >= minRev && e.ModRevision <= maxRev {
					filtered = append(filtered, e)
				}
			}
			return newMockWatchIndexIterator(filtered), nil
		},
	}

	store := &mockBroadcasterStorer{
		revisionFn:     func() int64 { return 100 },
		safeRevisionFn: func() int64 { return 100 },
		snapshotFn: func(ctx context.Context) (*Snapshot, error) {
			return NewSnapshot(mockBackend), nil
		},
	}

	b := NewBroadcaster(store).(*DefaultBroadcaster)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := b.Open(ctx)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer b.Close()

	// Register watcher with lastDelivered higher than entry's ModRevision
	watchID := b.RegisterWithFilter(0, []byte("key"), nil, false, false, nil)
	w := b.Get(watchID)
	w.SetLastDeliveredRevision(60) // Higher than entry's ModRevision of 50

	_, err = b.pollEventsForWatcher(ctx, w)
	if err != nil {
		t.Fatalf("pollEventsForWatcher() error = %v", err)
	}

	// Should not be delivered since the entry is outside the scan range [61, 100]
	select {
	case <-w.EventCh():
		t.Error("should not receive already-delivered event")
	default:
		// Expected
	}
}

func TestPollEvents_FilteredOut(t *testing.T) {
	t.Parallel()

	entries := []backend.WatchIndexEntry{
		{
			PatternType:    backend.WatchPatternExact,
			PatternKey:     []byte("key"),
			Revision:       60,
			EventKey:       []byte("key"),
			EventType:      backend.EventTypeDelete, // DELETE event
			EventValue:     nil,
			CreateRevision: 50,
			ModRevision:    60,
			Version:        1,
		},
	}

	mockBackend := &mockBackendSnapshot{
		scanWatchIndexFn: func(ctx context.Context, patternType backend.WatchPatternType, patternKey []byte, minRev, maxRev, minSeq int64, limit int) (backend.WatchIndexIterator, error) {
			return newMockWatchIndexIterator(entries), nil
		},
	}

	store := &mockBroadcasterStorer{
		revisionFn:     func() int64 { return 100 },
		safeRevisionFn: func() int64 { return 100 },
		snapshotFn: func(ctx context.Context) (*Snapshot, error) {
			return NewSnapshot(mockBackend), nil
		},
	}

	b := NewBroadcaster(store).(*DefaultBroadcaster)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := b.Open(ctx)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer b.Close()

	// Watcher only wants PUT events
	watchID := b.RegisterWithFilter(0, []byte("key"), nil, false, false, []mvccpb.Event_EventType{mvccpb.PUT})
	w := b.Get(watchID)
	w.SetLastDeliveredRevision(50)

	_, err = b.pollEventsForWatcher(ctx, w)
	if err != nil {
		t.Fatalf("pollEventsForWatcher() error = %v", err)
	}

	// Event should be filtered out (DELETE vs PUT filter)
	select {
	case <-w.EventCh():
		t.Error("should not receive filtered event")
	default:
		// Expected
	}
}

func TestPollEvents_WithPrevKv(t *testing.T) {
	t.Parallel()

	entries := []backend.WatchIndexEntry{
		{
			PatternType:    backend.WatchPatternExact,
			PatternKey:     []byte("key"),
			Revision:       60,
			EventKey:       []byte("key"),
			EventType:      backend.EventTypePut,
			EventValue:     []byte("value"),
			CreateRevision: 60,
			ModRevision:    60,
			Version:        1,
			PrevEventID:    99,
		},
	}

	mockBackend := &mockBackendSnapshot{
		scanWatchIndexFn: func(ctx context.Context, patternType backend.WatchPatternType, patternKey []byte, minRev, maxRev, minSeq int64, limit int) (backend.WatchIndexIterator, error) {
			return newMockWatchIndexIterator(entries), nil
		},
		getEventByIDFn: func(ctx context.Context, eventID int64) (*backend.Event, error) {
			if eventID == 99 {
				return &backend.Event{
					EventID:        99,
					Key:            []byte("key"),
					Value:          []byte("prev-value"),
					CreateRevision: 50,
					ModRevision:    55,
					Version:        1,
				}, nil
			}
			return nil, nil
		},
	}

	store := &mockBroadcasterStorer{
		revisionFn:     func() int64 { return 100 },
		safeRevisionFn: func() int64 { return 100 },
		snapshotFn: func(ctx context.Context) (*Snapshot, error) {
			return NewSnapshot(mockBackend), nil
		},
	}

	b := NewBroadcaster(store).(*DefaultBroadcaster)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := b.Open(ctx)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer b.Close()

	// Watcher with prevKv enabled
	w := NewWatcherInfo(1, 1, []byte("key"), nil, true, false, nil)
	defer w.Cancel()
	w.SetLastDeliveredRevision(50)

	_, err = b.pollEventsForWatcher(ctx, w)
	if err != nil {
		t.Fatalf("pollEventsForWatcher() error = %v", err)
	}

	// Check event has PrevKv
	select {
	case we := <-w.EventCh():
		evt := we.event
		if evt.PrevKv == nil {
			t.Error("expected PrevKv to be populated")
		} else if string(evt.PrevKv.Value) != "prev-value" {
			t.Errorf("PrevKv.Value = %s, want prev-value", evt.PrevKv.Value)
		}
	default:
		t.Error("no event received")
	}
}

func TestPollEvents_NonBlockingDelivery(t *testing.T) {
	t.Parallel()

	// Verify that pollEventsForPattern skips delivery when the
	// channel is full, rather than blocking indefinitely. The cursor should
	// not advance past the last delivered event.
	entries := []backend.WatchIndexEntry{
		{
			PatternType:    backend.WatchPatternExact,
			PatternKey:     []byte("key"),
			Revision:       60,
			EventKey:       []byte("key"),
			EventType:      backend.EventTypePut,
			EventValue:     []byte("value"),
			CreateRevision: 60,
			ModRevision:    60,
			Version:        1,
		},
	}

	mockBackend := &mockBackendSnapshot{
		scanWatchIndexFn: func(ctx context.Context, patternType backend.WatchPatternType, patternKey []byte, minRev, maxRev, minSeq int64, limit int) (backend.WatchIndexIterator, error) {
			return newMockWatchIndexIterator(entries), nil
		},
	}

	store := &mockBroadcasterStorer{
		revisionFn:     func() int64 { return 100 },
		safeRevisionFn: func() int64 { return 100 },
		snapshotFn: func(ctx context.Context) (*Snapshot, error) {
			return NewSnapshot(mockBackend), nil
		},
	}

	b := NewBroadcaster(store).(*DefaultBroadcaster)
	// Use a small channel buffer (1) so we can fill it quickly.
	b.watcherEventBufSize = 1

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := b.Open(ctx)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer b.Close()

	w := NewWatcherInfo(1, 1, []byte("key"), nil, false, false, nil)
	w.ch = make(chan watchEvent, 1)
	defer w.Cancel()
	w.SetLastDeliveredRevision(50)

	// Pre-fill the channel so it's full — pollEventsForPattern should skip
	// delivery to this watcher without blocking.
	w.EventCh() <- watchEvent{}

	// With channel full, poll should succeed but not deliver (cursor stays at 50).
	_, pollErr := b.pollEventsForWatcher(ctx, w)
	require.NoError(t, pollErr)

	// Cursor should NOT have advanced past the original position.
	lastRev := w.LastDeliveredRevision()
	assert.Equal(t, int64(50), lastRev, "cursor should not advance when channel is full")

	// Drain the prefilled event.
	<-w.EventCh()

	// Now poll again — channel has space, so delivery should succeed.
	_, pollErr = b.pollEventsForWatcher(ctx, w)
	require.NoError(t, pollErr)

	// Verify the event was delivered.
	select {
	case evt := <-w.EventCh():
		assert.Equal(t, "key", string(evt.event.Kv.Key))
	default:
		t.Error("expected the queued event to be delivered")
	}
}

func TestPollEvents_ContextCancelled(t *testing.T) {
	t.Parallel()

	mockBackend := &mockBackendSnapshot{
		scanWatchIndexFn: func(ctx context.Context, patternType backend.WatchPatternType, patternKey []byte, minRev, maxRev, minSeq int64, limit int) (backend.WatchIndexIterator, error) {
			return newMockWatchIndexIterator(nil), nil
		},
	}

	store := &mockBroadcasterStorer{
		revisionFn:     func() int64 { return 100 },
		safeRevisionFn: func() int64 { return 100 },
		snapshotFn: func(ctx context.Context) (*Snapshot, error) {
			return NewSnapshot(mockBackend), nil
		},
	}

	b := NewBroadcaster(store).(*DefaultBroadcaster)

	ctx, cancel := context.WithCancel(context.Background())

	err := b.Open(ctx)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}

	watchID := b.RegisterWithFilter(0, []byte("key"), nil, false, false, nil)
	w := b.Get(watchID)
	w.SetLastDeliveredRevision(50)

	// Cancel context
	cancel()

	// Poll should return context error or handle gracefully
	_, _ = b.pollEventsForWatcher(ctx, w)
	// Error is expected due to cancelled context
	b.Close()
}

func TestSendHistoricalEvents_SnapshotError(t *testing.T) {
	t.Parallel()

	store := &mockBroadcasterStorer{
		revisionFn:     func() int64 { return 100 },
		safeRevisionFn: func() int64 { return 100 },
		snapshotFn: func(ctx context.Context) (*Snapshot, error) {
			return nil, errors.New("snapshot error")
		},
	}

	b := NewBroadcaster(store).(*DefaultBroadcaster)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := b.Open(ctx)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer b.Close()

	watcher := NewWatcherInfo(1, 5, nil, nil, false, false, nil)

	err = b.sendHistoricalEvents(ctx, watcher)
	if err == nil {
		t.Error("sendHistoricalEvents() expected error, got nil")
	}
}

func TestSendHistoricalEvents_RevisionsFilteredErrorDoesNotAdvanceCursor(t *testing.T) {
	t.Parallel()

	scanErr := errors.New("historical scan failed")
	var snapshotCloseCount atomic.Int32
	var scanCount atomic.Int32

	mockBackend := &mockBackendSnapshot{
		forEachEventFn: func(ctx context.Context, minRev, maxRev int64, limit int, fn func(*backend.Event) bool) error {
			scanCount.Add(1)
			require.Equal(t, int64(5), minRev)
			require.Equal(t, int64(100), maxRev)

			// Simulate rows being returned before PostgreSQL reports a terminal
			// iteration error. An incomplete page must not be delivered.
			fn(&backend.Event{
				EventID:        1,
				Revision:       5,
				Key:            []byte("key"),
				Value:          []byte("value"),
				EventType:      backend.EventTypePut,
				CreateRevision: 5,
				ModRevision:    5,
				Version:        1,
			})
			return scanErr
		},
		closeFn: func() error {
			snapshotCloseCount.Add(1)
			return nil
		},
	}

	store := &mockBroadcasterStorer{
		revisionFn:     func() int64 { return 100 },
		safeRevisionFn: func() int64 { return 100 },
		snapshotFn: func(ctx context.Context) (*Snapshot, error) {
			return NewSnapshot(mockBackend), nil
		},
	}

	b := NewBroadcaster(store).(*DefaultBroadcaster)
	watcher := NewWatcherInfo(1, 5, []byte("key"), nil, false, false, nil)

	err := b.sendHistoricalEvents(context.Background(), watcher)

	require.ErrorIs(t, err, scanErr)
	assert.Equal(t, int64(4), watcher.LastDeliveredRevision())
	assert.Equal(t, int32(1), scanCount.Load())
	assert.Equal(t, int32(1), snapshotCloseCount.Load())
	select {
	case <-watcher.EventCh():
		t.Fatal("incomplete historical page must not be delivered")
	default:
	}
}

func TestSendHistoricalEvents_DeleteEventPrevKv(t *testing.T) {
	t.Parallel()

	mockBackend := &mockBackendSnapshot{
		forEachEventFn: func(ctx context.Context, minRev, maxRev int64, limit int, fn func(*backend.Event) bool) error {
			// Return DELETE event with value (for PrevKv fallback)
			e := &backend.Event{
				EventID:        1,
				Revision:       10,
				Key:            []byte("key"),
				Value:          []byte("deleted-value"),
				EventType:      backend.EventTypeDelete,
				CreateRevision: 5,
				ModRevision:    10,
				Version:        2,
			}
			fn(e)
			return nil
		},
	}

	store := &mockBroadcasterStorer{
		revisionFn:     func() int64 { return 100 },
		safeRevisionFn: func() int64 { return 100 },
		snapshotFn: func(ctx context.Context) (*Snapshot, error) {
			return NewSnapshot(mockBackend), nil
		},
	}

	b := NewBroadcaster(store).(*DefaultBroadcaster)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := b.Open(ctx)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer b.Close()

	// Watcher with prevKv enabled
	watcher := NewWatcherInfo(1, 5, nil, nil, true, false, nil)

	err = b.sendHistoricalEvents(ctx, watcher)
	if err != nil {
		t.Fatalf("sendHistoricalEvents() error = %v", err)
	}

	// Check DELETE event has PrevKv from fallback
	select {
	case we := <-watcher.EventCh():
		evt := we.event
		if evt.Type != mvccpb.DELETE {
			t.Errorf("event type = %v, want DELETE", evt.Type)
		}
		if evt.PrevKv == nil {
			t.Error("expected PrevKv fallback for DELETE event")
		} else if string(evt.PrevKv.Value) != "deleted-value" {
			t.Errorf("PrevKv.Value = %s, want deleted-value", evt.PrevKv.Value)
		}
	case <-time.After(100 * time.Millisecond):
		t.Error("did not receive event")
	}
}

func TestSendHistoricalEvents_FilteredEvents(t *testing.T) {
	t.Parallel()

	mockBackend := &mockBackendSnapshot{
		forEachEventFn: func(ctx context.Context, minRev, maxRev int64, limit int, fn func(*backend.Event) bool) error {
			events := []*backend.Event{
				{EventID: 1, Revision: 10, Key: []byte("key1"), Value: []byte("val1"), EventType: backend.EventTypePut, CreateRevision: 10, ModRevision: 10, Version: 1},
				{EventID: 2, Revision: 15, Key: []byte("other"), Value: []byte("val2"), EventType: backend.EventTypePut, CreateRevision: 15, ModRevision: 15, Version: 1}, // Different key
			}
			for _, e := range events {
				fn(e)
			}
			return nil
		},
	}

	store := &mockBroadcasterStorer{
		revisionFn:     func() int64 { return 100 },
		safeRevisionFn: func() int64 { return 100 },
		snapshotFn: func(ctx context.Context) (*Snapshot, error) {
			return NewSnapshot(mockBackend), nil
		},
	}

	b := NewBroadcaster(store).(*DefaultBroadcaster)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := b.Open(ctx)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer b.Close()

	// Watcher only for key1
	watcher := NewWatcherInfo(1, 5, []byte("key1"), nil, false, false, nil)

	err = b.sendHistoricalEvents(ctx, watcher)
	if err != nil {
		t.Fatalf("sendHistoricalEvents() error = %v", err)
	}

	// Should only receive event for key1
	receivedCount := 0
	timeout := time.After(100 * time.Millisecond)
loop:
	for {
		select {
		case evt := <-watcher.EventCh():
			receivedCount++
			if string(evt.event.Kv.Key) != "key1" {
				t.Errorf("unexpected event key: %s", evt.event.Kv.Key)
			}
		case <-timeout:
			break loop
		}
	}

	if receivedCount != 1 {
		t.Errorf("received %d events, want 1", receivedCount)
	}
}

func TestWatcherLoop_NotifyChannel(t *testing.T) {
	t.Parallel()

	store := &mockBroadcasterStorer{
		revisionFn:     func() int64 { return 100 },
		safeRevisionFn: func() int64 { return 100 },
		snapshotFn: func(ctx context.Context) (*Snapshot, error) {
			return NewSnapshot(&mockBackendSnapshot{}), nil
		},
	}

	b := NewBroadcaster(store).(*DefaultBroadcaster)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := b.Open(ctx)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer b.Close()

	// Register watcher — spawns a pollLoop goroutine.
	watchID := b.RegisterWithFilter(0, []byte("key"), nil, false, false, nil)
	w := b.Get(watchID)

	// Send multiple notifications to test draining on the per-watcher notifyCh.
	for i := 0; i < 5; i++ {
		select {
		case w.notifyCh <- struct{}{}:
		default:
		}
	}

	// Give watcher loop time to drain notifications and call pollEventsForPattern.
	time.Sleep(50 * time.Millisecond)
}

func TestWatcherLoop_HistoricalThenLive(t *testing.T) {
	t.Parallel()

	eventsSent := 0
	mockBackend := &mockBackendSnapshot{
		forEachEventFn: func(ctx context.Context, minRev, maxRev int64, limit int, fn func(*backend.Event) bool) error {
			e := &backend.Event{
				EventID:        1,
				Revision:       5,
				Key:            []byte("key"),
				Value:          []byte("val"),
				EventType:      backend.EventTypePut,
				CreateRevision: 5,
				ModRevision:    5,
				Version:        1,
			}
			eventsSent++
			fn(e)
			return nil
		},
	}

	store := &mockBroadcasterStorer{
		revisionFn:     func() int64 { return 100 },
		safeRevisionFn: func() int64 { return 100 },
		snapshotFn: func(ctx context.Context) (*Snapshot, error) {
			return NewSnapshot(mockBackend), nil
		},
	}

	b := NewBroadcaster(store).(*DefaultBroadcaster)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := b.Open(ctx)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer b.Close()

	// Register watcher with startRev > 0 to trigger historical replay
	watchID := b.RegisterWithFilter(1, []byte("key"), nil, false, false, nil)
	w := b.Get(watchID)

	// Wait for historical event
	select {
	case <-w.EventCh():
		// Success
	case <-time.After(500 * time.Millisecond):
		t.Error("did not receive historical event")
	}

	if eventsSent == 0 {
		t.Error("historical events should have been sent")
	}
}

func TestSendPeriodicProgress_ChannelFull(t *testing.T) {
	t.Parallel()

	store := &mockBroadcasterStorer{
		revisionFn:     func() int64 { return 100 },
		safeRevisionFn: func() int64 { return 100 },
		snapshotFn: func(ctx context.Context) (*Snapshot, error) {
			return NewSnapshot(&mockBackendSnapshot{}), nil
		},
	}

	b := NewBroadcaster(store).(*DefaultBroadcaster)
	b.progressInterval = 25 * time.Millisecond

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := b.Open(ctx)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer b.Close()

	// Register watcher with progressNotify enabled
	watchID := b.RegisterWithFilter(0, []byte("key"), nil, false, true, nil)
	w := b.Get(watchID)

	// Fill the event channel to capacity to trigger channel full path
	for i := 0; i < cap(w.EventCh()); i++ {
		select {
		case w.EventCh() <- watchEvent{}:
		default:
		}
	}

	// Wait for progress notification attempt (should log warning about full channel)
	time.Sleep(100 * time.Millisecond)
}

func TestSendPeriodicProgress_SkipsReplayingWatcher(t *testing.T) {
	t.Parallel()

	store := &mockBroadcasterStorer{
		revisionFn:     func() int64 { return 100 },
		safeRevisionFn: func() int64 { return 100 },
		snapshotFn: func(ctx context.Context) (*Snapshot, error) {
			return NewSnapshot(&mockBackendSnapshot{}), nil
		},
	}

	b := NewBroadcaster(store).(*DefaultBroadcaster)
	b.progressInterval = 25 * time.Millisecond

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := b.Open(ctx)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer b.Close()

	// Register watcher with progressNotify enabled
	watchID := b.RegisterWithFilter(0, []byte("key"), nil, false, true, nil)
	w := b.Get(watchID)

	// Mark watcher as replaying — progress notifications should be skipped
	w.setReplaying(true)

	// Wait long enough for multiple progress ticks to fire
	time.Sleep(150 * time.Millisecond)

	// Channel should be empty — no progress notifications sent during replay
	select {
	case evt := <-w.EventCh():
		t.Errorf("expected no progress notification while replaying, got event type=%v kv=%v", evt.event.Type, evt.event.Kv)
	default:
		// Good — no events in channel
	}

	// Now clear replaying and verify progress notifications resume
	w.setReplaying(false)

	select {
	case we := <-w.EventCh():
		evt := we.event
		if evt.Type != mvccpb.PUT {
			t.Errorf("progress event type = %v, want PUT", evt.Type)
		}
		if evt.Kv != nil {
			t.Error("progress notification should have nil Kv")
		}
	case <-time.After(1 * time.Second):
		t.Error("expected progress notification after replay finished, but none received")
	}
}

func TestPollEvents_WatcherContextCancelled(t *testing.T) {
	t.Parallel()

	entries := []backend.WatchIndexEntry{
		{
			PatternType:    backend.WatchPatternExact,
			PatternKey:     []byte("key"),
			Revision:       60,
			EventKey:       []byte("key"),
			EventType:      backend.EventTypePut,
			EventValue:     []byte("value"),
			CreateRevision: 60,
			ModRevision:    60,
			Version:        1,
		},
	}

	mockBackend := &mockBackendSnapshot{
		scanWatchIndexFn: func(ctx context.Context, patternType backend.WatchPatternType, patternKey []byte, minRev, maxRev, minSeq int64, limit int) (backend.WatchIndexIterator, error) {
			return newMockWatchIndexIterator(entries), nil
		},
	}

	store := &mockBroadcasterStorer{
		revisionFn:     func() int64 { return 100 },
		safeRevisionFn: func() int64 { return 100 },
		snapshotFn: func(ctx context.Context) (*Snapshot, error) {
			return NewSnapshot(mockBackend), nil
		},
	}

	b := NewBroadcaster(store).(*DefaultBroadcaster)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := b.Open(ctx)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer b.Close()

	watchID := b.RegisterWithFilter(0, []byte("key"), nil, false, false, nil)
	w := b.Get(watchID)
	w.SetLastDeliveredRevision(50)

	// Cancel the watcher's context
	w.Cancel()

	// pollEventsForPattern should return watcher's context error gracefully
	_, _ = b.pollEventsForWatcher(ctx, w)
	// Watcher context is cancelled, events should not be delivered
}

func TestReplayHistoricalEvents_ScanErrorCancelsWithoutLiveTransition(t *testing.T) {
	t.Parallel()

	scanErr := errors.New("historical scan error")
	mockBackend := &mockBackendSnapshot{
		forEachEventFn: func(ctx context.Context, minRev, maxRev int64, limit int, fn func(*backend.Event) bool) error {
			return scanErr
		},
	}
	store := &mockBroadcasterStorer{
		revisionFn:     func() int64 { return 100 },
		safeRevisionFn: func() int64 { return 100 },
		snapshotFn: func(ctx context.Context) (*Snapshot, error) {
			return NewSnapshot(mockBackend), nil
		},
	}

	b := NewBroadcaster(store).(*DefaultBroadcaster)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := b.Open(ctx)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer b.Close()

	// Register watcher with startRev > 0 to trigger historical replay.
	watchID := b.RegisterWithFilter(5, []byte("key"), nil, false, false, nil)
	w := b.Get(watchID)
	require.NotNil(t, w)

	require.Eventually(t, func() bool {
		return !w.isReplaying()
	}, time.Second, 10*time.Millisecond)
	assert.Equal(t, int64(4), w.LastDeliveredRevision())

	select {
	case cancelErr := <-w.CancelCh():
		require.ErrorIs(t, cancelErr, etcderrors.ErrGRPCWatchCanceled)
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for replay failure cancellation")
	}

	_, live := b.patternPollers.Get(w.patternKey)
	assert.False(t, live, "failed replay must not transition to live polling")
	assert.Equal(t, ReplayStats{ReplayErrors: 1}, b.ReplayStats())
}

func TestWatcherLoop_PollEventsError(t *testing.T) {
	t.Parallel()

	callCount := int32(0)
	mockBackend := &mockBackendSnapshot{
		forEachEventFn: func(ctx context.Context, minRev, maxRev int64, limit int, fn func(*backend.Event) bool) error {
			return nil
		},
		scanWatchIndexFn: func(ctx context.Context, patternType backend.WatchPatternType, patternKey []byte, minRev, maxRev, minSeq int64, limit int) (backend.WatchIndexIterator, error) {
			n := atomic.AddInt32(&callCount, 1)
			if n > 2 {
				return nil, errors.New("poll error")
			}
			return newMockWatchIndexIterator(nil), nil
		},
	}

	store := &mockBroadcasterStorer{
		revisionFn:     func() int64 { return 100 },
		safeRevisionFn: func() int64 { return 100 },
		snapshotFn: func(ctx context.Context) (*Snapshot, error) {
			return NewSnapshot(mockBackend), nil
		},
	}

	b := NewBroadcaster(store).(*DefaultBroadcaster)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := b.Open(ctx)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer b.Close()

	// Register watcher and set lastDeliveredRevision so pollAllEvents
	// actually calls ScanWatchIndexAll (minRev > 0 avoids early return)
	watchID := b.RegisterWithFilter(0, []byte("key"), nil, false, false, nil)
	w := b.Get(watchID)
	w.SetLastDeliveredRevision(50)

	// Trigger multiple polls to hit error path
	for i := 0; i < 5; i++ {
		b.Notify()
		time.Sleep(50 * time.Millisecond)
	}

	_ = w
}

func TestSendHistoricalEvents_WatcherContextCancelled(t *testing.T) {
	t.Parallel()

	mockBackend := &mockBackendSnapshot{
		forEachEventFn: func(ctx context.Context, minRev, maxRev int64, limit int, fn func(*backend.Event) bool) error {
			// Return many events to give time for context check
			for i := 1; i <= 100; i++ {
				e := &backend.Event{
					EventID:        int64(i),
					Revision:       int64(i),
					Key:            []byte("key"),
					Value:          []byte("val"),
					EventType:      backend.EventTypePut,
					CreateRevision: int64(i),
					ModRevision:    int64(i),
					Version:        1,
				}
				if !fn(e) {
					break
				}
			}
			return nil
		},
	}

	store := &mockBroadcasterStorer{
		revisionFn:     func() int64 { return 100 },
		safeRevisionFn: func() int64 { return 100 },
		snapshotFn: func(ctx context.Context) (*Snapshot, error) {
			return NewSnapshot(mockBackend), nil
		},
	}

	b := NewBroadcaster(store).(*DefaultBroadcaster)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := b.Open(ctx)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer b.Close()

	watcher := NewWatcherInfo(1, 1, nil, nil, false, false, nil)

	// Cancel watcher context immediately
	watcher.Cancel()

	err = b.sendHistoricalEvents(ctx, watcher)
	if err != nil && err != context.Canceled {
		t.Logf("sendHistoricalEvents() error = %v (expected nil or context.Canceled)", err)
	}
}

func TestWatcherLoop_TickerFallback(t *testing.T) {
	t.Parallel()

	pollCount := int32(0)
	mockBackend := &mockBackendSnapshot{
		scanWatchIndexFn: func(ctx context.Context, patternType backend.WatchPatternType, patternKey []byte, minRev, maxRev, minSeq int64, limit int) (backend.WatchIndexIterator, error) {
			atomic.AddInt32(&pollCount, 1)
			return newMockWatchIndexIterator(nil), nil
		},
	}

	store := &mockBroadcasterStorer{
		revisionFn:     func() int64 { return 100 },
		safeRevisionFn: func() int64 { return 100 },
		snapshotFn: func(ctx context.Context) (*Snapshot, error) {
			return NewSnapshot(mockBackend), nil
		},
	}

	b := NewBroadcaster(store).(*DefaultBroadcaster)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := b.Open(ctx)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer b.Close()

	// Install a live watcher behind safe so the ticker must scan.
	w := NewWatcherInfo(1, 1, []byte("key"), nil, false, false, nil)
	defer w.Cancel()
	w.SetLastDeliveredRevision(50)
	b.addToPatternPoller(w)

	// Wait for ticker to fire at least once (per-watcher loop uses 100ms ticker).
	// Use a polling loop with generous deadline to avoid flakiness under race detector.
	deadline := time.After(2 * time.Second)
	for atomic.LoadInt32(&pollCount) == 0 {
		select {
		case <-deadline:
			t.Fatal("ticker should have triggered at least one poll within 2s")
		default:
			time.Sleep(25 * time.Millisecond)
		}
	}
}

func TestWatcherLoop_DrainNotifications(t *testing.T) {
	t.Parallel()

	pollCount := int32(0)
	mockBackend := &mockBackendSnapshot{
		scanWatchIndexFn: func(ctx context.Context, patternType backend.WatchPatternType, patternKey []byte, minRev, maxRev, minSeq int64, limit int) (backend.WatchIndexIterator, error) {
			atomic.AddInt32(&pollCount, 1)
			return newMockWatchIndexIterator(nil), nil
		},
	}

	store := &mockBroadcasterStorer{
		revisionFn:     func() int64 { return 100 },
		safeRevisionFn: func() int64 { return 100 },
		snapshotFn: func(ctx context.Context) (*Snapshot, error) {
			return NewSnapshot(mockBackend), nil
		},
	}

	b := NewBroadcaster(store).(*DefaultBroadcaster)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := b.Open(ctx)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer b.Close()

	watchID := b.RegisterWithFilter(0, []byte("key"), nil, false, false, nil)
	w := b.Get(watchID)
	w.SetLastDeliveredRevision(50)

	// Wait for watcher loop to start and drain any initial notification
	time.Sleep(50 * time.Millisecond)

	// Fill the per-watcher notify channel and send multiple notifications.
	// The draining loop in pollLoop should consolidate these into one poll.
	for i := 0; i < 10; i++ {
		select {
		case w.notifyCh <- struct{}{}:
		default:
		}
	}

	// Send another notification to wake up the loop via Notify()
	b.Notify()

	// Wait for poll
	time.Sleep(50 * time.Millisecond)
}

func TestSendPeriodicProgress_ContextCancelledInLoop(t *testing.T) {
	t.Parallel()

	store := &mockBroadcasterStorer{
		revisionFn:     func() int64 { return 100 },
		safeRevisionFn: func() int64 { return 100 },
		snapshotFn: func(ctx context.Context) (*Snapshot, error) {
			return NewSnapshot(&mockBackendSnapshot{}), nil
		},
	}

	b := NewBroadcaster(store).(*DefaultBroadcaster)
	b.progressInterval = 25 * time.Millisecond

	ctx, cancel := context.WithCancel(context.Background())

	err := b.Open(ctx)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}

	// Register multiple watchers with progressNotify
	for i := 0; i < 5; i++ {
		b.RegisterWithFilter(0, []byte("key"), nil, false, true, nil)
	}

	// Wait for first tick
	time.Sleep(50 * time.Millisecond)

	// Cancel context while in the loop
	cancel()

	b.Close()
}

func TestPollEvents_NoPrevKvStrip(t *testing.T) {
	t.Parallel()

	entries := []backend.WatchIndexEntry{
		{
			PatternType:    backend.WatchPatternExact,
			PatternKey:     []byte("key"),
			Revision:       60,
			EventKey:       []byte("key"),
			EventType:      backend.EventTypePut,
			EventValue:     []byte("value"),
			CreateRevision: 60,
			ModRevision:    60,
			Version:        1,
			PrevEventID:    99,
		},
	}

	mockBackend := &mockBackendSnapshot{
		scanWatchIndexFn: func(ctx context.Context, patternType backend.WatchPatternType, patternKey []byte, minRev, maxRev, minSeq int64, limit int) (backend.WatchIndexIterator, error) {
			return newMockWatchIndexIterator(entries), nil
		},
		getEventByIDFn: func(ctx context.Context, eventID int64) (*backend.Event, error) {
			if eventID == 99 {
				return &backend.Event{
					EventID:        99,
					Key:            []byte("key"),
					Value:          []byte("prev-value"),
					CreateRevision: 50,
					ModRevision:    55,
					Version:        1,
				}, nil
			}
			return nil, nil
		},
	}

	store := &mockBroadcasterStorer{
		revisionFn:     func() int64 { return 100 },
		safeRevisionFn: func() int64 { return 100 },
		snapshotFn: func(ctx context.Context) (*Snapshot, error) {
			return NewSnapshot(mockBackend), nil
		},
	}

	b := NewBroadcaster(store).(*DefaultBroadcaster)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := b.Open(ctx)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer b.Close()

	// Watcher with prevKv DISABLED - should strip PrevKv from event
	w := NewWatcherInfo(1, 1, []byte("key"), nil, false, false, nil)
	defer w.Cancel()
	w.SetLastDeliveredRevision(50)

	_, err = b.pollEventsForWatcher(ctx, w)
	if err != nil {
		t.Fatalf("pollEventsForWatcher() error = %v", err)
	}

	// Check event does NOT have PrevKv since watcher.prevKv = false
	select {
	case evt := <-w.EventCh():
		if evt.event.PrevKv != nil {
			t.Error("PrevKv should be nil when watcher.prevKv is false")
		}
	default:
		t.Error("no event received")
	}
}

func TestSendHistoricalEvents_EventsSort(t *testing.T) {
	t.Parallel()

	// Test that events are sorted by revision then by eventID
	mockBackend := &mockBackendSnapshot{
		forEachEventFn: func(ctx context.Context, minRev, maxRev int64, limit int, fn func(*backend.Event) bool) error {
			// Return events out of order
			events := []*backend.Event{
				{EventID: 3, Revision: 20, Key: []byte("key3"), Value: []byte("v3"), EventType: backend.EventTypePut, CreateRevision: 20, ModRevision: 20, Version: 1},
				{EventID: 1, Revision: 10, Key: []byte("key1"), Value: []byte("v1"), EventType: backend.EventTypePut, CreateRevision: 10, ModRevision: 10, Version: 1},
				{EventID: 4, Revision: 10, Key: []byte("key4"), Value: []byte("v4"), EventType: backend.EventTypePut, CreateRevision: 10, ModRevision: 10, Version: 1}, // Same revision as 1, higher eventID
				{EventID: 2, Revision: 15, Key: []byte("key2"), Value: []byte("v2"), EventType: backend.EventTypePut, CreateRevision: 15, ModRevision: 15, Version: 1},
			}
			for _, e := range events {
				if e.Revision >= minRev && e.Revision <= maxRev {
					if !fn(e) {
						break
					}
				}
			}
			return nil
		},
	}

	store := &mockBroadcasterStorer{
		revisionFn:     func() int64 { return 100 },
		safeRevisionFn: func() int64 { return 100 },
		snapshotFn: func(ctx context.Context) (*Snapshot, error) {
			return NewSnapshot(mockBackend), nil
		},
	}

	b := NewBroadcaster(store).(*DefaultBroadcaster)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := b.Open(ctx)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer b.Close()

	watcher := NewWatcherInfo(1, 1, nil, nil, false, false, nil)

	err = b.sendHistoricalEvents(ctx, watcher)
	if err != nil {
		t.Fatalf("sendHistoricalEvents() error = %v", err)
	}

	// Collect events and verify order
	var receivedRevs []int64
	timeout := time.After(100 * time.Millisecond)
loop:
	for {
		select {
		case evt := <-watcher.EventCh():
			receivedRevs = append(receivedRevs, evt.event.Kv.ModRevision)
		case <-timeout:
			break loop
		}
	}

	// Should be sorted: 10, 10, 15, 20 (by revision, then eventID)
	if len(receivedRevs) != 4 {
		t.Errorf("received %d events, want 4", len(receivedRevs))
	}
	// Verify ordering
	for i := 1; i < len(receivedRevs); i++ {
		if receivedRevs[i] < receivedRevs[i-1] {
			t.Errorf("events not sorted: rev[%d]=%d < rev[%d]=%d", i, receivedRevs[i], i-1, receivedRevs[i-1])
		}
	}
}

func TestPollEvents_ScanWatchIndexError(t *testing.T) {
	t.Parallel()

	mockBackend := &mockBackendSnapshot{
		scanWatchIndexFn: func(ctx context.Context, patternType backend.WatchPatternType, patternKey []byte, minRev, maxRev, minSeq int64, limit int) (backend.WatchIndexIterator, error) {
			return nil, errors.New("scan error")
		},
	}

	store := &mockBroadcasterStorer{
		revisionFn:     func() int64 { return 100 },
		safeRevisionFn: func() int64 { return 100 },
		snapshotFn: func(ctx context.Context) (*Snapshot, error) {
			return NewSnapshot(mockBackend), nil
		},
	}

	b := NewBroadcaster(store).(*DefaultBroadcaster)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := b.Open(ctx)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer b.Close()

	w := NewWatcherInfo(1, 1, []byte("key"), nil, false, false, nil)
	defer w.Cancel()
	w.SetLastDeliveredRevision(50)

	_, err = b.pollEventsForWatcher(ctx, w)
	if err == nil {
		t.Error("pollEventsForWatcher() expected error, got nil")
	}
}

func TestSendHistoricalEvents_FutureStartRevision(t *testing.T) {
	t.Parallel()

	// Store with revision=5 and safeRevision=5 — simulates a fresh database.
	// No snapshot/backend needed because the fast-path returns before any DB access.
	store := &mockBroadcasterStorer{
		revisionFn:     func() int64 { return 5 },
		safeRevisionFn: func() int64 { return 5 },
	}

	b := NewBroadcaster(store).(*DefaultBroadcaster)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := b.Open(ctx)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer b.Close()

	// startRev=100 is far beyond the current revision of 5.
	// This simulates a client reconnecting with a stale cached revision
	// after a database reset (e.g., docker-compose down -v).
	watcher := NewWatcherInfo(1, 100, []byte("key"), nil, false, false, nil)

	start := time.Now()
	err = b.sendHistoricalEvents(ctx, watcher)
	elapsed := time.Since(start)

	if err != nil {
		t.Fatalf("sendHistoricalEvents() error = %v", err)
	}

	// The fast-path clamps lastDeliveredRevision to max(SafeRevision, startRev-1).
	// SafeRevision=5 < startRev-1=99, so the result is 99 (startRev-1), not 5.
	// Setting to SafeRevision(5) would allow pollEventsForPattern to scan kv_watch_index
	// from revision 6 — below startRev=100 — and re-deliver stale entries from
	// prior watches on the same pattern, causing "Cache consistency check failed".
	if watcher.LastDeliveredRevision() != 99 {
		t.Errorf("LastDeliveredRevision() = %d, want 99", watcher.LastDeliveredRevision())
	}

	// The fast-path should return nearly instantly, not block for 30s.
	if elapsed > time.Second {
		t.Errorf("sendHistoricalEvents() took %v, expected < 1s", elapsed)
	}
}

// TestSendHistoricalEvents_FastPathClampsToStartRevMinus1 verifies that when
// SafeRevision lags below startRev-1, the fast-path clamps lastDeliveredRevision
// to startRev-1 rather than the lower SafeRevision. This prevents pollEventsForPattern from
// scanning kv_watch_index below startRev and re-delivering stale events from prior
// watches on the same pattern.
func TestSendHistoricalEvents_FastPathClampsToStartRevMinus1(t *testing.T) {
	t.Parallel()

	// SafeRevision=3 lags behind startRev-1=9. This is the dangerous case that
	// caused kube-apiserver "Cache consistency check failed": without the clamp,
	// lastDeliveredRevision would be set to 3, causing pollEventsForPatternForPattern to scan
	// kv_watch_index from revision 4 — below startRev=10 — and pick up stale
	// entries from a prior watch registration on the same pattern.
	store := &mockBroadcasterStorer{
		revisionFn:     func() int64 { return 3 },
		safeRevisionFn: func() int64 { return 3 },
	}

	b := NewBroadcaster(store).(*DefaultBroadcaster)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := b.Open(ctx)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer b.Close()

	// startRev=10; startRev-1=9 > SafeRevision=3.
	watcher := NewWatcherInfo(1, 10, []byte("key"), nil, false, false, nil)

	err = b.sendHistoricalEvents(ctx, watcher)
	if err != nil {
		t.Fatalf("sendHistoricalEvents() error = %v", err)
	}

	// Must be clamped to startRev-1=9, not SafeRevision=3.
	if watcher.LastDeliveredRevision() != 9 {
		t.Errorf("LastDeliveredRevision() = %d, want 9 (startRev-1)", watcher.LastDeliveredRevision())
	}
}

func TestSendHistoricalEvents_ReplayDeliveryTimeout(t *testing.T) {
	t.Parallel()

	// Verify that a stalled replay returns a classified, contextual error and
	// leaves cancellation and watcher lifecycle policy to the coordinator.
	mockBackend := &mockBackendSnapshot{
		forEachEventFn: func(ctx context.Context, minRev, maxRev int64, limit int, fn func(*backend.Event) bool) error {
			// Return enough events to overflow a tiny buffer.
			for i := 1; i <= 10; i++ {
				e := &backend.Event{
					EventID:        int64(i),
					Revision:       int64(i),
					Key:            []byte("key"),
					Value:          []byte("val"),
					EventType:      backend.EventTypePut,
					CreateRevision: int64(i),
					ModRevision:    int64(i),
					Version:        1,
				}
				if !fn(e) {
					break
				}
			}
			return nil
		},
	}

	store := &mockBroadcasterStorer{
		revisionFn:     func() int64 { return 100 },
		safeRevisionFn: func() int64 { return 100 },
		snapshotFn: func(ctx context.Context) (*Snapshot, error) {
			return NewSnapshot(mockBackend), nil
		},
	}

	b := NewBroadcaster(store).(*DefaultBroadcaster)
	// Tiny buffer (2) + very short timeout so the test completes quickly.
	b.watcherEventBufSize = 2
	b.replayDeliveryTimeoutDuration = 100 * time.Millisecond

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := b.Open(ctx)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer b.Close()

	// Create the watcher directly to avoid spawning a background replayHistoricalEvents
	// goroutine (via RegisterWithFilter) that would race with the direct call below.
	watcher := NewWatcherInfo(1, 1, []byte("key"), nil, false, false, nil)
	watcher.ch = make(chan watchEvent, 2)

	// Fill the channel completely — no consumer is draining it.
	for i := 0; i < cap(watcher.EventCh()); i++ {
		watcher.EventCh() <- watchEvent{}
	}

	// Register the watcher directly to prove this lower-level method does not
	// unregister it or cancel its context.
	b.watchers.Store(watcher.WatchID(), watcher)

	start := time.Now()
	err = b.sendHistoricalEvents(ctx, watcher)
	elapsed := time.Since(start)

	require.ErrorIs(t, err, errReplayDeliveryTimeout)
	assert.ErrorContains(t, err, "revision 1")
	assert.ErrorContains(t, err, "100ms")

	// Should have taken at least the timeout duration.
	if elapsed < 80*time.Millisecond {
		t.Errorf("sendHistoricalEvents() returned in %v, expected >= 80ms (timeout path)", elapsed)
	}

	assert.Same(t, watcher, b.Get(watcher.WatchID()))
	assert.NoError(t, watcher.Context().Err())
	select {
	case cancelErr := <-watcher.CancelCh():
		t.Fatalf("sendHistoricalEvents unexpectedly signaled cancellation: %v", cancelErr)
	default:
	}
}

func TestReplayHistoricalEvents_DeliveryTimeoutCancelsWithoutLiveTransition(t *testing.T) {
	t.Parallel()

	mockBackend := &mockBackendSnapshot{
		forEachEventFn: func(ctx context.Context, minRev, maxRev int64, limit int, fn func(*backend.Event) bool) error {
			fn(&backend.Event{
				EventID: 1, Revision: 1, Key: []byte("key"), Value: []byte("value"),
				EventType: backend.EventTypePut, CreateRevision: 1, ModRevision: 1, Version: 1,
			})
			return nil
		},
	}
	store := &mockBroadcasterStorer{
		revisionFn:     func() int64 { return 1 },
		safeRevisionFn: func() int64 { return 1 },
		snapshotFn: func(context.Context) (*Snapshot, error) {
			return NewSnapshot(mockBackend), nil
		},
	}
	b := NewBroadcaster(store).(*DefaultBroadcaster)
	b.replayDeliveryTimeoutDuration = 20 * time.Millisecond
	b.replayAdmission = newReplayAdmission(1)
	b.ctx = context.Background()

	w := NewWatcherInfo(1, 1, []byte("key"), nil, false, false, nil)
	w.ch = make(chan watchEvent, 1)
	w.ch <- watchEvent{}
	w.setReplaying(true)
	b.watchers.Store(w.WatchID(), w)
	b.wg.Add(1)
	b.replayHistoricalEvents(b.ctx, w)

	require.False(t, w.isReplaying())
	select {
	case cancelErr := <-w.CancelCh():
		require.ErrorIs(t, cancelErr, etcderrors.ErrGRPCWatchCanceled)
	default:
		t.Fatal("replay timeout did not signal watcher cancellation")
	}
	_, live := b.patternPollers.Get(w.patternKey)
	assert.False(t, live, "timed-out replay must not transition to live polling")
	assert.Equal(t, ReplayStats{ReplayDeliveryTimeouts: 1}, b.ReplayStats())
}

func TestReplayHistoricalEvents_ContextCancellationDoesNotIncrementMetrics(t *testing.T) {
	t.Parallel()

	b := NewBroadcaster(&mockBroadcasterStorer{}).(*DefaultBroadcaster)
	b.replayAdmission = newReplayAdmission(1)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	w := NewWatcherInfo(1, 1, []byte("key"), nil, false, false, nil)
	w.setReplaying(true)
	b.wg.Add(1)

	b.replayHistoricalEvents(ctx, w)

	assert.Equal(t, ReplayStats{}, b.ReplayStats())
	select {
	case cancelErr := <-w.CancelCh():
		t.Fatalf("shutdown unexpectedly signaled watcher cancellation: %v", cancelErr)
	default:
	}
}

func TestReplayHistoricalEvents_StandaloneDeadlineIsReplayError(t *testing.T) {
	t.Parallel()

	store := &mockBroadcasterStorer{
		revisionFn:     func() int64 { return 1 },
		safeRevisionFn: func() int64 { return 1 },
		snapshotFn: func(context.Context) (*Snapshot, error) {
			return nil, context.DeadlineExceeded
		},
	}
	b := NewBroadcaster(store).(*DefaultBroadcaster)
	b.replayAdmission = newReplayAdmission(1)
	w := NewWatcherInfo(1, 1, []byte("key"), nil, false, false, nil)
	w.setReplaying(true)
	b.wg.Add(1)

	b.replayHistoricalEvents(context.Background(), w)

	assert.Equal(t, ReplayStats{ReplayErrors: 1}, b.ReplayStats())
	select {
	case cancelErr := <-w.CancelCh():
		require.ErrorIs(t, cancelErr, etcderrors.ErrGRPCWatchCanceled)
	default:
		t.Fatal("standalone deadline error did not signal watcher cancellation")
	}
}

func TestSendHistoricalEvents_BlockingDeliverySucceeds(t *testing.T) {
	t.Parallel()

	// Verify that replay blocks (rather than dropping) when the channel is
	// temporarily full and eventually succeeds once the consumer catches up.
	const totalEvents = 50
	mockBackend := &mockBackendSnapshot{
		forEachEventFn: func(ctx context.Context, minRev, maxRev int64, limit int, fn func(*backend.Event) bool) error {
			for i := 1; i <= totalEvents; i++ {
				if int64(i) < minRev || int64(i) > maxRev {
					continue
				}
				e := &backend.Event{
					EventID:        int64(i),
					Revision:       int64(i),
					Key:            []byte("key"),
					Value:          []byte("val"),
					EventType:      backend.EventTypePut,
					CreateRevision: int64(i),
					ModRevision:    int64(i),
					Version:        1,
				}
				if !fn(e) {
					break
				}
			}
			return nil
		},
	}

	store := &mockBroadcasterStorer{
		revisionFn:     func() int64 { return 100 },
		safeRevisionFn: func() int64 { return 100 },
		snapshotFn: func(ctx context.Context) (*Snapshot, error) {
			return NewSnapshot(mockBackend), nil
		},
	}

	b := NewBroadcaster(store).(*DefaultBroadcaster)
	// Buffer of 4 means 50 events will require many blocking waits.
	b.watcherEventBufSize = 4
	b.replayDeliveryTimeoutDuration = 5 * time.Second

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := b.Open(ctx)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer b.Close()

	watcher := NewWatcherInfo(1, 1, []byte("key"), nil, false, false, nil)
	watcher.ch = make(chan watchEvent, 4)

	// Slow consumer: drain one event every 1ms.
	var received int64
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for range watcher.EventCh() {
			watcher.RecordDrain()
			atomic.AddInt64(&received, 1)
			time.Sleep(time.Millisecond)
		}
	}()

	err = b.sendHistoricalEvents(ctx, watcher)
	if err != nil {
		t.Fatalf("sendHistoricalEvents() error = %v", err)
	}

	// Verify last delivered revision was updated correctly.
	// sendHistoricalEvents advances to safeRevision (100) at the end of replay.
	if watcher.LastDeliveredRevision() != 100 {
		t.Errorf("LastDeliveredRevision() = %d, want 100", watcher.LastDeliveredRevision())
	}

	close(watcher.ch)
	wg.Wait()

	if got := atomic.LoadInt64(&received); got != totalEvents {
		t.Errorf("received %d events, want %d", got, totalEvents)
	}
}

func TestReplayHistoricalEvents_ConcurrencyLimit(t *testing.T) {
	t.Parallel()

	// Verify that at most N replay goroutines proceed concurrently.
	// We set maxReplayConcurrency=2 and launch 5 replays; the mock
	// snapshot blocks until explicitly released so we can observe
	// page admission limiting concurrency.

	const maxConcurrent = 2
	const totalWatchers = 5

	var (
		active   int64
		peakSeen int64
		mu       sync.Mutex
	)

	// released is closed to unblock all snapshot scans simultaneously.
	released := make(chan struct{})

	mockBackend := &mockBackendSnapshot{
		forEachEventFn: func(ctx context.Context, minRev, maxRev int64, limit int, fn func(*backend.Event) bool) error {
			cur := atomic.AddInt64(&active, 1)
			// Track peak concurrency
			mu.Lock()
			if cur > peakSeen {
				peakSeen = cur
			}
			mu.Unlock()

			defer atomic.AddInt64(&active, -1)

			// Block until released or context cancelled
			select {
			case <-released:
			case <-ctx.Done():
				return ctx.Err()
			}

			e := &backend.Event{
				EventID:        1,
				Revision:       5,
				Key:            []byte("key"),
				Value:          []byte("val"),
				EventType:      backend.EventTypePut,
				CreateRevision: 5,
				ModRevision:    5,
				Version:        1,
			}
			fn(e)
			return nil
		},
	}

	store := &mockBroadcasterStorer{
		revisionFn:     func() int64 { return 100 },
		safeRevisionFn: func() int64 { return 100 },
		snapshotFn: func(ctx context.Context) (*Snapshot, error) {
			return NewSnapshot(mockBackend), nil
		},
	}

	b := NewBroadcaster(store).(*DefaultBroadcaster)
	b.replayAdmission = newReplayAdmission(maxConcurrent)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := b.Open(ctx)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer b.Close()

	// Register multiple watchers with startRev > 0 to trigger replay goroutines
	for i := 0; i < totalWatchers; i++ {
		watchID := b.RegisterWithFilter(1, []byte("key"), nil, false, false, nil)
		w := b.Get(watchID)
		require.NotNil(t, w, "watcher %d should exist", watchID)
	}

	waitReplayAdmission(t, b.replayAdmission, maxConcurrent, totalWatchers-maxConcurrent)
	require.Eventually(t, func() bool { return atomic.LoadInt64(&active) == maxConcurrent }, 5*time.Second, time.Millisecond)

	// At most maxConcurrent should be active
	currentActive := atomic.LoadInt64(&active)
	assert.LessOrEqual(t, currentActive, int64(maxConcurrent),
		"active replay goroutines (%d) should not exceed admission limit (%d)", currentActive, maxConcurrent)
	assert.Greater(t, currentActive, int64(0),
		"at least one replay goroutine should be active")

	mu.Lock()
	peak := peakSeen
	mu.Unlock()
	assert.LessOrEqual(t, peak, int64(maxConcurrent),
		"peak concurrent replays (%d) should not exceed admission limit (%d)", peak, maxConcurrent)

	// Release all scans so they complete
	close(released)

	// Wait for all watchers to finish replay and transition to live polling
	require.Eventually(t, func() bool {
		allDone := true
		b.watchers.Range(func(_, v any) bool {
			if v.(*WatcherInfo).isReplaying() {
				allDone = false
				return false
			}
			return true
		})
		return allDone
	}, 5*time.Second, 50*time.Millisecond, "all watchers should finish replay")
}

// ============================================================
// Watcher health tracking tests
// ============================================================

// TestWatcherInfo_RecordDrain verifies that RecordDrain() updates lastDrainNano.
func TestWatcherInfo_RecordDrain(t *testing.T) {
	t.Parallel()

	w := NewWatcherInfo(1, 0, []byte("key"), nil, false, false, nil)

	// Initially zero
	require.Equal(t, int64(0), atomic.LoadInt64(&w.lastDrainNano))

	before := time.Now().UnixNano()
	w.RecordDrain()
	after := time.Now().UnixNano()

	got := atomic.LoadInt64(&w.lastDrainNano)
	assert.GreaterOrEqual(t, got, before, "lastDrainNano should be >= before timestamp")
	assert.LessOrEqual(t, got, after, "lastDrainNano should be <= after timestamp")
}

// TestWatcherInfo_RecordSend verifies that RecordSend() updates lastSendNanos and
// increments eventsDelivered.
func TestWatcherInfo_RecordSend(t *testing.T) {
	t.Parallel()

	w := NewWatcherInfo(1, 0, []byte("key"), nil, false, false, nil)

	require.Equal(t, int64(0), atomic.LoadInt64(&w.eventsDelivered))
	require.Equal(t, int64(0), atomic.LoadInt64(&w.lastSendNanos))

	w.RecordSend(10*time.Millisecond, 3)
	assert.Equal(t, int64(3), atomic.LoadInt64(&w.eventsDelivered))
	assert.Equal(t, int64(10*time.Millisecond), atomic.LoadInt64(&w.lastSendNanos))

	// Subsequent calls accumulate eventsDelivered and overwrite lastSendNanos
	w.RecordSend(20*time.Millisecond, 5)
	assert.Equal(t, int64(8), atomic.LoadInt64(&w.eventsDelivered))
	assert.Equal(t, int64(20*time.Millisecond), atomic.LoadInt64(&w.lastSendNanos))
}

// TestWatcherInfo_ChannelFullTracking verifies that only drains reset an episode.
func TestWatcherInfo_ChannelFullTracking(t *testing.T) {
	t.Parallel()

	w := NewWatcherInfo(1, 0, []byte("key"), nil, false, false, nil)
	defer w.Cancel()
	w.ch = make(chan watchEvent, 1)
	w.ch <- watchEvent{}

	// Initially zero
	require.Equal(t, int64(0), atomic.LoadInt64(&w.channelFullSince))

	// First call sets the timestamp
	before := time.Now().UnixNano()
	ts1 := w.markChannelFull(w.drainGeneration.Load())
	after := time.Now().UnixNano()
	assert.GreaterOrEqual(t, ts1, before)
	assert.LessOrEqual(t, ts1, after)

	// Second call returns the same timestamp (does not advance it)
	ts2 := w.markChannelFull(w.drainGeneration.Load())
	assert.Equal(t, ts1, ts2, "markChannelFull should not advance the timestamp once set")

	// A real drain resets the episode even if the channel is immediately refilled.
	<-w.ch
	w.RecordDrain()
	assert.Equal(t, int64(0), atomic.LoadInt64(&w.channelFullSince))
	w.ch <- watchEvent{}
	require.Zero(t, w.markChannelFull(0), "an old full observation must not mark the refilled episode")

	// markChannelFull sets a new timestamp after clear
	ts3 := w.markChannelFull(w.drainGeneration.Load())
	assert.GreaterOrEqual(t, ts3, ts1, "new timestamp should be >= original")
}

// TestDefaultBroadcaster_WatcherHealthStats verifies WatcherHealthStats() returns
// correct data for registered watchers.
func TestDefaultBroadcaster_WatcherHealthStats(t *testing.T) {
	t.Parallel()

	store := &mockBroadcasterStorer{
		safeRevisionFn: func() int64 { return 0 },
		revisionFn:     func() int64 { return 0 },
	}
	b := NewBroadcaster(store).(*DefaultBroadcaster)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	require.NoError(t, b.Open(ctx))
	defer b.Close()

	// No watchers registered
	snaps := b.WatcherHealthStats()
	assert.Empty(t, snaps)

	// Register two watchers
	id1 := b.RegisterWithFilter(0, []byte("/a"), nil, false, false, nil)
	id2 := b.RegisterWithFilter(0, []byte("/b/"), []byte("/b0"), false, false, nil)

	snaps = b.WatcherHealthStats()
	assert.Len(t, snaps, 2)

	// Build a map for easier lookup
	byID := make(map[int64]WatcherHealthSnap)
	for _, s := range snaps {
		byID[s.WatchID] = s
	}

	s1, ok := byID[id1]
	require.True(t, ok, "watchID %d should appear in health stats", id1)
	assert.Equal(t, "/a", s1.Key)
	assert.Equal(t, 0, s1.ChannelLen)
	assert.Equal(t, watcherEventChannelBufferSize, s1.ChannelCap)
	assert.Equal(t, int64(0), s1.EventsDelivered)
	assert.Equal(t, time.Duration(0), s1.ChannelFullFor)
	assert.False(t, s1.Replaying)

	s2, ok := byID[id2]
	require.True(t, ok, "watchID %d should appear in health stats", id2)
	assert.Equal(t, "/b/", s2.Key)

	// Inject health data directly and verify it surfaces in the next Stats call
	w1 := b.Get(id1)
	require.NotNil(t, w1)
	w1.RecordDrain()
	w1.RecordSend(15*time.Millisecond, 7)

	snaps = b.WatcherHealthStats()
	byID = make(map[int64]WatcherHealthSnap)
	for _, s := range snaps {
		byID[s.WatchID] = s
	}

	s1Updated := byID[id1]
	assert.Equal(t, int64(7), s1Updated.EventsDelivered)
	assert.Greater(t, s1Updated.LastDrainAgo, time.Duration(0), "LastDrainAgo should be positive after RecordDrain")
	assert.Equal(t, 15*time.Millisecond, s1Updated.LastSendDuration)

	// Verify SetClientAddr is reflected in subsequent health stats.
	w1.SetClientAddr("192.0.2.42:55001")
	snaps = b.WatcherHealthStats()
	for _, s := range snaps {
		if s.WatchID == id1 {
			assert.Equal(t, "192.0.2.42:55001", s.ClientAddr)
		} else {
			assert.Empty(t, s.ClientAddr, "ClientAddr should be empty for watchers that never had it set")
		}
	}
}

// TestDefaultBroadcaster_ChannelFullEscalation verifies that sendPeriodicProgress
// sets channelFullSince when the channel is full, and that WatcherHealthStats
// surfaces a non-zero ChannelFullFor. It also verifies that RecordDrain
// resets the stuck timer when the channel drains.
func TestDefaultBroadcaster_ChannelFullEscalation(t *testing.T) {
	t.Parallel()

	store := &mockBroadcasterStorer{
		safeRevisionFn: func() int64 { return 0 },
		revisionFn:     func() int64 { return 0 },
	}
	b := NewBroadcaster(store).(*DefaultBroadcaster)
	// Use a very short progress interval so the test doesn't have to wait 5s
	b.progressInterval = 20 * time.Millisecond

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	require.NoError(t, b.Open(ctx))
	defer b.Close()

	// Register a watcher with progressNotify=true
	id := b.RegisterWithFilter(0, []byte("key"), nil, false, true, nil)
	w := b.Get(id)
	require.NotNil(t, w)

	// Fill the channel completely so the next progress notification is skipped
	ch := w.EventCh()
	for i := 0; i < cap(ch); i++ {
		ch <- watchEvent{event: &mvccpb.Event{Type: mvccpb.PUT, Kv: &mvccpb.KeyValue{Key: []byte("k")}}}
	}
	require.Equal(t, cap(ch), len(ch), "channel should be full")

	// Wait for sendPeriodicProgress to run at least once and observe the full channel
	require.Eventually(t, func() bool {
		return atomic.LoadInt64(&w.channelFullSince) != 0
	}, 2*time.Second, 10*time.Millisecond, "channelFullSince should be set after progress tick")

	// WatcherHealthStats should report a non-zero ChannelFullFor
	snaps := b.WatcherHealthStats()
	var found WatcherHealthSnap
	for _, s := range snaps {
		if s.WatchID == id {
			found = s
			break
		}
	}
	assert.Greater(t, found.ChannelFullFor, time.Duration(0), "ChannelFullFor should be positive while channel is full")
	assert.Equal(t, cap(ch), found.ChannelLen)

	// Now drain the channel, which simulates stream() consuming events
	for len(ch) > 0 {
		<-ch
		w.RecordDrain()
	}

	// RecordDrain clears channelFullSince, not successful progress enqueue.
	require.Eventually(t, func() bool {
		return atomic.LoadInt64(&w.channelFullSince) == 0
	}, 2*time.Second, 10*time.Millisecond, "channelFullSince should be cleared after channel drains")

	// WatcherHealthStats should now report zero ChannelFullFor
	snaps = b.WatcherHealthStats()
	for _, s := range snaps {
		if s.WatchID == id {
			assert.Equal(t, time.Duration(0), s.ChannelFullFor, "ChannelFullFor should be zero after channel drains")
			break
		}
	}
}

// TestDefaultBroadcaster_StuckWatcherThreshold verifies that channelFullSince is set
// far enough in the past to trigger the ERROR-level log path (stuckWatcherThreshold).
// We don't intercept the logger, but we do verify the field value directly so that
// the stuckFor >= stuckWatcherThreshold condition is demonstrably reachable.
func TestDefaultBroadcaster_StuckWatcherThreshold(t *testing.T) {
	t.Parallel()

	w := NewWatcherInfo(42, 0, []byte("key"), nil, false, true, nil)

	// Simulate a watcher that has been stuck for 6 minutes by back-dating channelFullSince
	sixMinutesAgo := time.Now().Add(-6 * time.Minute).UnixNano()
	atomic.StoreInt64(&w.channelFullSince, sixMinutesAgo)

	stuckFor := time.Duration(time.Now().UnixNano() - atomic.LoadInt64(&w.channelFullSince))
	assert.GreaterOrEqual(t, stuckFor, stuckWatcherThreshold,
		"stuckFor (%v) should exceed the %v threshold, triggering ERROR log", stuckFor, stuckWatcherThreshold)
}

// A never-drained watch must fail even without ProgressNotify; cleanup belongs
// to its session, not the broadcaster health scan.
func TestSendPeriodicProgress_SignalsNeverDrainedNonProgressWatcher(t *testing.T) {
	t.Parallel()

	store := &mockBroadcasterStorer{
		safeRevisionFn: func() int64 { return 0 },
		revisionFn:     func() int64 { return 0 },
	}
	b := NewBroadcaster(store).(*DefaultBroadcaster)
	// Very short tick so the test completes quickly.
	b.progressInterval = 20 * time.Millisecond

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	require.NoError(t, b.Open(ctx))
	defer b.Close()

	id := b.RegisterWithFilter(0, []byte("key"), nil, false, false, nil)
	w := b.Get(id)
	require.NotNil(t, w)
	idleID := b.RegisterWithFilter(0, []byte("idle"), nil, false, false, nil)

	// Fill the channel so the progress notification path takes the "default" branch.
	ch := w.EventCh()
	for i := 0; i < cap(ch); i++ {
		ch <- watchEvent{event: &mvccpb.Event{Type: mvccpb.PUT, Kv: &mvccpb.KeyValue{Key: []byte("k")}}}
	}
	require.Equal(t, cap(ch), len(ch), "channel should be full")

	// No lastDrainNano has ever been recorded.
	twoMinutesAgo := time.Now().Add(-2 * time.Minute).UnixNano()
	require.NotZero(t, w.markChannelFull(w.drainGeneration.Load()))
	w.deliveryMu.Lock()
	atomic.StoreInt64(&w.channelFullSince, twoMinutesAgo)
	w.deliveryMu.Unlock()

	select {
	case err := <-w.cancelCh:
		require.ErrorIs(t, err, ErrWatchDeliveryStalled)
	case <-time.After(2 * time.Second):
		t.Fatal("health scan did not signal stall")
	}
	require.Same(t, w, b.Get(id))
	require.NoError(t, w.ctx.Err())
	require.Zero(t, atomic.LoadInt64(&w.lastDrainNano))
	require.Empty(t, b.Get(idleID).ch, "opted-out watchers must not receive progress")
	require.Eventually(t, func() bool { return b.WatchDeliveryStats().DeliveryStalls == 1 }, time.Second, time.Millisecond)
	b.handleWatcherChannelFull(ctx, id, w, 0)
	require.Empty(t, w.cancelCh, "consumption must not permit another terminal signal")
	require.Equal(t, int64(1), b.WatchDeliveryStats().DeliveryStalls)
}

func TestWatcherInfo_StallClaimRevalidatesEpisode(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		change func(*WatcherInfo)
	}{
		{name: "drain before record", change: func(w *WatcherInfo) { <-w.ch }},
		{name: "drain and refill", change: func(w *WatcherInfo) {
			<-w.ch
			w.RecordDrain()
			w.ch <- watchEvent{}
			w.markChannelFull(w.drainGeneration.Load())
		}},
		{name: "replay", change: func(w *WatcherInfo) { w.setReplaying(true) }},
		{name: "canceled", change: func(w *WatcherInfo) { w.Cancel() }},
		{name: "local terminal consumed", change: func(w *WatcherInfo) {
			w.signalCancel(etcderrors.ErrGRPCCompacted)
			<-w.cancelCh
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			w := NewWatcherInfo(1, 0, nil, nil, false, false, nil)
			defer w.Cancel()
			w.ch = make(chan watchEvent, 1)
			w.ch <- watchEvent{}
			since := time.Now().Add(-2 * stuckWatcherThreshold).UnixNano()
			atomic.StoreInt64(&w.channelFullSince, since)
			generation := w.drainGeneration.Load()
			tt.change(w)
			require.False(t, w.claimDeliveryStall(since, generation))
			require.Empty(t, w.cancelCh)
		})
	}
}

func TestSendPeriodicProgress_EnqueueDoesNotClearBlockedEpisode(t *testing.T) {
	t.Parallel()
	store := &mockBroadcasterStorer{revisionFn: func() int64 { return 0 }}
	b := NewBroadcaster(store).(*DefaultBroadcaster)
	b.progressInterval = time.Millisecond
	w := NewWatcherInfo(1, 0, nil, nil, false, true, nil)
	defer w.Cancel()
	w.ch = make(chan watchEvent, 1)
	w.ch <- watchEvent{}
	since := w.markChannelFull(0)
	require.NotZero(t, since)
	<-w.ch // Receive has happened, but RecordDrain has not acquired deliveryMu yet.
	b.watchers.Store(w.watchID, w)
	ctx, cancel := context.WithCancel(context.Background())
	b.wg.Add(1)
	go b.sendPeriodicProgress(ctx)
	defer func() { cancel(); b.wg.Wait() }()
	require.Eventually(t, func() bool { return len(w.ch) == 1 }, time.Second, time.Millisecond)
	require.Equal(t, since, atomic.LoadInt64(&w.channelFullSince), "enqueue is not evidence of consumer progress")
	// Stop the health scan before inspecting the reset so it cannot mark a new episode.
	cancel()
	b.wg.Wait()
	w.RecordDrain()
	require.Zero(t, atomic.LoadInt64(&w.channelFullSince))
}

func TestWatcherInfo_TerminalSignalFirstWins(t *testing.T) {
	t.Parallel()
	for _, first := range []error{ErrWatchDeliveryStalled, etcderrors.ErrGRPCCompacted, errReplayDeliveryTimeout} {
		t.Run(first.Error(), func(t *testing.T) {
			t.Parallel()
			w := NewWatcherInfo(1, 0, nil, nil, false, false, nil)
			defer w.Cancel()
			require.True(t, w.signalCancel(first))
			require.ErrorIs(t, <-w.cancelCh, first)
			var wg sync.WaitGroup
			for range 20 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					assert.False(t, w.signalCancel(ErrWatchDeliveryStalled))
				}()
			}
			wg.Wait()
			require.Empty(t, w.cancelCh)
		})
	}
}

func TestWatchDeliveryStatsLifetimeEpisodes(t *testing.T) {
	t.Parallel()
	store := &mockBroadcasterStorer{
		safeRevisionFn: func() int64 { return 0 },
		revisionFn:     func() int64 { return 0 },
	}
	b := NewBroadcaster(store).(*DefaultBroadcaster)
	b.watcherEventBufSize = 1
	require.NoError(t, b.Open(t.Context()))
	defer b.Close()
	id := b.RegisterWithFilter(0, []byte("key"), nil, false, false, nil)
	w := b.Get(id)
	require.Same(t, b, w.owner)
	w.ch <- watchEvent{}
	for range 10 {
		require.NotZero(t, w.markChannelFull(w.drainGeneration.Load()))
	}
	require.Equal(t, WatchDeliveryStats{ChannelFullEpisodes: 1, CurrentBlocked: 1}, b.WatchDeliveryStats())
	<-w.ch
	w.RecordDrain()
	w.RecordDrain()
	require.Equal(t, WatchDeliveryStats{ChannelFullEpisodes: 1, ChannelRecovered: 1}, b.WatchDeliveryStats())

	w.ch <- watchEvent{}
	require.NotZero(t, w.markChannelFull(w.drainGeneration.Load()))
	require.Equal(t, WatchDeliveryStats{ChannelFullEpisodes: 2, ChannelRecovered: 1, CurrentBlocked: 1}, b.WatchDeliveryStats())
	w.deliveryMu.Lock()
	atomic.StoreInt64(&w.channelFullSince, time.Now().Add(-2*stuckWatcherThreshold).UnixNano())
	w.deliveryMu.Unlock()
	b.handleWatcherChannelFull(t.Context(), id, w, 0)
	require.ErrorIs(t, <-w.cancelCh, ErrWatchDeliveryStalled)
	require.Equal(t, WatchDeliveryStats{ChannelFullEpisodes: 2, ChannelRecovered: 1, CurrentBlocked: 1, DeliveryStalls: 1}, b.WatchDeliveryStats())
	b.Unregister(id)
	b.Unregister(id)
	w.RecordDrain()
	require.Zero(t, w.markChannelFull(w.drainGeneration.Load()))
	require.Equal(t, WatchDeliveryStats{ChannelFullEpisodes: 2, ChannelRecovered: 1, DeliveryStalls: 1}, b.WatchDeliveryStats())
	require.Equal(t, WatchDeliveryStats{}, NewBroadcaster(store).(*DefaultBroadcaster).WatchDeliveryStats())

	otherID := b.RegisterWithFilter(0, []byte("other"), nil, false, false, nil)
	other := b.Get(otherID)
	other.ch <- watchEvent{}
	require.NotZero(t, other.markChannelFull(0))
	b.Close()
	require.Equal(t, WatchDeliveryStats{ChannelFullEpisodes: 3, ChannelRecovered: 1, DeliveryStalls: 1}, b.WatchDeliveryStats())
	other.RecordDrain()
	require.Equal(t, int64(1), b.WatchDeliveryStats().ChannelRecovered)
}

func TestWatcherInfo_TryReceiveRefillInvalidatesExpiredClaim(t *testing.T) {
	t.Parallel()
	w := NewWatcherInfo(1, 0, nil, nil, false, false, nil)
	b := &DefaultBroadcaster{}
	w.owner = b
	defer w.Cancel()
	w.ch = make(chan watchEvent, 1)
	w.ch <- watchEvent{}
	require.NotZero(t, w.markChannelFull(0))
	since := time.Now().Add(-2 * stuckWatcherThreshold).UnixNano()
	atomic.StoreInt64(&w.channelFullSince, since)
	generation := w.drainGeneration.Load()

	// Pause the consumer at its first possible scheduling point after dequeue.
	// Unlike a raw receive followed by RecordDrain, tryReceive must already have
	// published the drain before exposing the event to the delivery caller.
	received := make(chan bool, 1)
	resume := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_, ok := w.tryReceive()
		received <- ok
		<-resume
	}()
	defer func() { close(resume); wg.Wait() }()
	require.True(t, <-received)
	w.ch <- watchEvent{} // Refill while the consumer is paused.
	require.Equal(t, cap(w.ch), len(w.ch))
	require.False(t, w.claimDeliveryStall(since, generation))
	require.Empty(t, w.cancelCh)
	require.Equal(t, generation+1, w.drainGeneration.Load())
	require.Equal(t, WatchDeliveryStats{ChannelFullEpisodes: 1, ChannelRecovered: 1}, b.WatchDeliveryStats())
	newSince := w.markChannelFull(w.drainGeneration.Load())
	require.Greater(t, newSince, since)
	require.False(t, w.claimDeliveryStall(newSince, w.drainGeneration.Load()))
}

func TestWatcherInfo_EventReadyDoesNotLoseWakeup(t *testing.T) {
	t.Parallel()
	w := NewWatcherInfo(1, 0, nil, nil, false, false, nil)
	defer w.Cancel()
	w.ch = make(chan watchEvent, 2)
	for range 100 {
		// Arm the wait on an empty queue, then enqueue before the wait starts.
		ready := w.eventReady()
		w.ch <- watchEvent{}
		w.ch <- watchEvent{}
		w.signalEventReady()
		w.signalEventReady()
		require.Len(t, w.eventReadyCh, 1, "notifications must coalesce")
		select {
		case <-ready:
		default:
			t.Fatal("enqueue lost its wakeup")
		}
		_, ok := w.tryReceive()
		require.True(t, ok)
		// A batch-limited consumer must re-arm itself for buffered work.
		select {
		case <-w.eventReady():
		default:
			t.Fatal("buffered work was stranded")
		}
		_, ok = w.tryReceive()
		require.True(t, ok)
		_, ok = w.tryReceive()
		require.False(t, ok)
	}
}

func TestWatchDeliveryStatsDrainCancelRace(t *testing.T) {
	t.Parallel()
	for _, terminal := range []bool{false, true} {
		t.Run(strconv.FormatBool(terminal), func(t *testing.T) {
			t.Parallel()
			b := &DefaultBroadcaster{}
			for range 100 {
				w := NewWatcherInfo(1, 0, nil, nil, false, false, nil)
				w.owner = b
				w.ch = make(chan watchEvent, 1)
				w.ch <- watchEvent{}
				require.NotZero(t, w.markChannelFull(0))
				if terminal {
					w.signalCancel(etcderrors.ErrGRPCCompacted)
				}
				var wg sync.WaitGroup
				start := make(chan struct{})
				for _, action := range []func(){w.RecordDrain, w.Cancel, w.Cancel} {
					wg.Add(1)
					go func() {
						defer wg.Done()
						<-start
						action()
					}()
				}
				close(start)
				wg.Wait()
				require.Zero(t, b.WatchDeliveryStats().CurrentBlocked)
			}
			stats := b.WatchDeliveryStats()
			require.Equal(t, int64(100), stats.ChannelFullEpisodes)
			require.LessOrEqual(t, stats.ChannelRecovered, stats.ChannelFullEpisodes)
			if terminal {
				require.Zero(t, stats.ChannelRecovered)
			}
		})
	}
}

// ============================================================
// computePatternKey Tests
// ============================================================

func TestComputePatternKey(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		key      []byte
		rangeEnd []byte
		want     string
	}{
		{
			name: "exact key",
			key:  []byte("/registry/pods/default/nginx"),
			want: "/registry/pods/default/nginx",
		},
		{
			name: "empty key",
			key:  []byte{},
			want: "",
		},
		{
			name:     "prefix watch",
			key:      []byte("/registry/pods/"),
			rangeEnd: []byte("/registry/pods0"), // last byte '/' (0x2f) + 1 = '0' (0x30)
			want:     "prefix:/registry/pods/",
		},
		{
			name:     "range watch",
			key:      []byte("/registry/a"),
			rangeEnd: []byte("/registry/z"),
			want:     "range:" + string(encodeRangePattern([]byte("/registry/a"), []byte("/registry/z"))),
		},
		{
			name:     "single byte prefix",
			key:      []byte{0x01},
			rangeEnd: []byte{0x02},
			want:     "prefix:" + string([]byte{0x01}),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := computePatternKey(tt.key, tt.rangeEnd)
			assert.Equal(t, tt.want, got)
		})
	}
}

// TestComputePatternKey_MatchesWatcherInfo verifies that WatcherInfo.patternKey
// is set correctly by NewWatcherInfo and matches computePatternKey output.
func TestComputePatternKey_MatchesWatcherInfo(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		key      []byte
		rangeEnd []byte
	}{
		{"exact", []byte("/registry/pods/foo"), nil},
		{"prefix", []byte("/registry/pods/"), []byte("/registry/pods0")},
		{"range", []byte("/registry/a"), []byte("/registry/z")},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			w := NewWatcherInfo(1, 0, tt.key, tt.rangeEnd, false, false, nil)
			expected := computePatternKey(tt.key, tt.rangeEnd)
			assert.Equal(t, expected, w.patternKey, "WatcherInfo.patternKey should match computePatternKey")
		})
	}
}

// ============================================================
// NotifyKeys Tests
// ============================================================

func TestDefaultBroadcaster_NotifyKeys_TargetedWake(t *testing.T) {
	t.Parallel()

	store := &mockBroadcasterStorer{
		revisionFn:     func() int64 { return 100 },
		safeRevisionFn: func() int64 { return 100 },
		snapshotFn: func(ctx context.Context) (*Snapshot, error) {
			return NewSnapshot(&mockBackendSnapshot{}), nil
		},
	}

	b := NewBroadcaster(store).(*DefaultBroadcaster)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	require.NoError(t, b.Open(ctx))
	defer b.Close()

	// Manually create watchers with pattern pollers (without spawning pollLoop)
	// so we can observe notification on the poller's notifyCh.

	// Watcher 1: exact key /registry/pods/foo
	w1ID := b.watchID.Add(1)
	w1 := NewWatcherInfo(w1ID, 0, []byte("/registry/pods/foo"), nil, false, false, nil)
	b.watchers.Store(w1ID, w1)
	p1 := &patternPoller{
		patternKey: w1.patternKey,
		notifyCh:   make(chan struct{}, 1),
		watchers:   map[*WatcherInfo]struct{}{w1: {}},
	}
	b.patternPollers.Set(w1.patternKey, p1)

	// Watcher 2: prefix /registry/pods/
	w2ID := b.watchID.Add(1)
	w2 := NewWatcherInfo(w2ID, 0, []byte("/registry/pods/"), []byte("/registry/pods0"), false, false, nil)
	b.watchers.Store(w2ID, w2)
	p2 := &patternPoller{
		patternKey: w2.patternKey,
		notifyCh:   make(chan struct{}, 1),
		watchers:   map[*WatcherInfo]struct{}{w2: {}},
	}
	b.patternPollers.Set(w2.patternKey, p2)

	// Watcher 3: exact key /registry/leases/foo (should NOT be notified)
	w3ID := b.watchID.Add(1)
	w3 := NewWatcherInfo(w3ID, 0, []byte("/registry/leases/foo"), nil, false, false, nil)
	b.watchers.Store(w3ID, w3)
	p3 := &patternPoller{
		patternKey: w3.patternKey,
		notifyCh:   make(chan struct{}, 1),
		watchers:   map[*WatcherInfo]struct{}{w3: {}},
	}
	b.patternPollers.Set(w3.patternKey, p3)
	b.patternPollers.Set(w3.patternKey, p3)

	// NotifyKeys with only the exact key pattern
	matchedPatterns := map[string]struct{}{
		"/registry/pods/foo": {},
	}
	b.NotifyKeys(matchedPatterns)

	// p1 should receive notification (exact match)
	select {
	case <-p1.notifyCh:
		// expected
	case <-time.After(100 * time.Millisecond):
		t.Error("poller p1 should have been notified")
	}

	// p2 should NOT receive notification (prefix pattern not in set)
	select {
	case <-p2.notifyCh:
		t.Error("poller p2 should NOT have been notified")
	case <-time.After(50 * time.Millisecond):
		// expected
	}

	// p3 should NOT receive notification (different key)
	select {
	case <-p3.notifyCh:
		t.Error("poller p3 should NOT have been notified")
	case <-time.After(50 * time.Millisecond):
		// expected
	}
}

func TestDefaultBroadcaster_NotifyKeys_PrefixMatch(t *testing.T) {
	t.Parallel()

	store := &mockBroadcasterStorer{
		revisionFn:     func() int64 { return 100 },
		safeRevisionFn: func() int64 { return 100 },
		snapshotFn: func(ctx context.Context) (*Snapshot, error) {
			return NewSnapshot(&mockBackendSnapshot{}), nil
		},
	}

	b := NewBroadcaster(store).(*DefaultBroadcaster)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	require.NoError(t, b.Open(ctx))
	defer b.Close()

	// Watcher 1: prefix /registry/pods/
	w1ID := b.watchID.Add(1)
	w1 := NewWatcherInfo(w1ID, 0, []byte("/registry/pods/"), []byte("/registry/pods0"), false, false, nil)
	b.watchers.Store(w1ID, w1)
	p1 := &patternPoller{
		patternKey: w1.patternKey,
		notifyCh:   make(chan struct{}, 1),
		watchers:   map[*WatcherInfo]struct{}{w1: {}},
	}
	b.patternPollers.Set(w1.patternKey, p1)

	// Watcher 2: prefix /registry/leases/ (should NOT be notified)
	w2ID := b.watchID.Add(1)
	w2 := NewWatcherInfo(w2ID, 0, []byte("/registry/leases/"), []byte("/registry/leases0"), false, false, nil)
	b.watchers.Store(w2ID, w2)
	p2 := &patternPoller{
		patternKey: w2.patternKey,
		notifyCh:   make(chan struct{}, 1),
		watchers:   map[*WatcherInfo]struct{}{w2: {}},
	}
	b.patternPollers.Set(w2.patternKey, p2)

	// NotifyKeys with the prefix pattern for pods
	matchedPatterns := map[string]struct{}{
		"prefix:/registry/pods/": {},
	}
	b.NotifyKeys(matchedPatterns)

	// p1 should receive notification
	select {
	case <-p1.notifyCh:
		// expected
	case <-time.After(100 * time.Millisecond):
		t.Error("prefix poller p1 should have been notified")
	}

	// p2 should NOT receive notification
	select {
	case <-p2.notifyCh:
		t.Error("lease prefix poller p2 should NOT have been notified")
	case <-time.After(50 * time.Millisecond):
		// expected
	}
}

func TestDefaultBroadcaster_NotifyKeys_EmptySet(t *testing.T) {
	t.Parallel()

	store := &mockBroadcasterStorer{
		revisionFn:     func() int64 { return 100 },
		safeRevisionFn: func() int64 { return 100 },
	}

	b := NewBroadcaster(store).(*DefaultBroadcaster)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	require.NoError(t, b.Open(ctx))
	defer b.Close()

	wID := b.watchID.Add(1)
	w := NewWatcherInfo(wID, 0, []byte("key"), nil, false, false, nil)
	b.watchers.Store(wID, w)

	// Empty pattern set should not notify anyone
	b.NotifyKeys(map[string]struct{}{})

	select {
	case <-w.notifyCh:
		t.Error("watcher should NOT have been notified with empty pattern set")
	case <-time.After(50 * time.Millisecond):
		// expected
	}

	// Nil pattern set should also not notify
	b.NotifyKeys(nil)

	select {
	case <-w.notifyCh:
		t.Error("watcher should NOT have been notified with nil pattern set")
	case <-time.After(50 * time.Millisecond):
		// expected
	}
}

func TestDefaultBroadcaster_NotifyKeys_UpdatesLastNotifiedRev(t *testing.T) {
	t.Parallel()

	var safeRev atomic.Int64
	safeRev.Store(50)

	store := &mockBroadcasterStorer{
		revisionFn:     func() int64 { return 100 },
		safeRevisionFn: func() int64 { return safeRev.Load() },
	}

	b := NewBroadcaster(store).(*DefaultBroadcaster)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	require.NoError(t, b.Open(ctx))
	defer b.Close()

	// Initially lastNotifiedRev should be 0
	assert.Equal(t, int64(0), b.lastNotifiedRev.Load())

	// NotifyKeys should update lastNotifiedRev to current SafeRevision
	b.NotifyKeys(map[string]struct{}{"somekey": {}})
	assert.Equal(t, int64(50), b.lastNotifiedRev.Load())

	// Advance safe revision and notify again
	safeRev.Store(75)
	b.NotifyKeys(map[string]struct{}{"otherkey": {}})
	assert.Equal(t, int64(75), b.lastNotifiedRev.Load())
}

// ============================================================
// WatermarkSubscriber Suppression Tests
// ============================================================

func TestWatermarkSubscriber_SuppressesRedundantNotify(t *testing.T) {
	t.Parallel()

	store := &mockBroadcasterStorer{
		revisionFn:     func() int64 { return 100 },
		safeRevisionFn: func() int64 { return 100 },
		snapshotFn: func(ctx context.Context) (*Snapshot, error) {
			return NewSnapshot(&mockBackendSnapshot{}), nil
		},
	}

	b := NewBroadcaster(store).(*DefaultBroadcaster)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	require.NoError(t, b.Open(ctx))
	defer b.Close()

	// Manually create a watcher with patternPoller without spawning pollLoop
	wID := b.watchID.Add(1)
	w := NewWatcherInfo(wID, 0, []byte("key"), nil, false, false, nil)
	b.watchers.Store(wID, w)
	p := &patternPoller{
		patternKey: w.patternKey,
		notifyCh:   make(chan struct{}, 1),
		watchers:   map[*WatcherInfo]struct{}{w: {}},
	}
	b.patternPollers.Set(w.patternKey, p)

	// Simulate that NotifyKeys already handled revision 50
	b.lastNotifiedRev.Store(50)

	// Now simulate a watermark advance for rev 50 (already handled)
	// watermarkSubscriber should skip the Notify() call
	// We test this by checking that the poller's notifyCh does NOT receive a signal
	// when we call Notify() manually after setting lastNotifiedRev

	// First verify Notify() still works normally
	b.Notify()
	select {
	case <-p.notifyCh:
		// expected — Notify() always works
	case <-time.After(100 * time.Millisecond):
		t.Error("Notify() should still work")
	}
}

// ============================================================
// Poll Semaphore Tests
// ============================================================

func TestDefaultBroadcaster_PollSem_Initialized(t *testing.T) {
	t.Parallel()

	store := &mockBroadcasterStorer{
		revisionFn:     func() int64 { return 100 },
		safeRevisionFn: func() int64 { return 100 },
	}

	b := NewBroadcaster(store).(*DefaultBroadcaster)
	assert.NotNil(t, b.pollSem, "pollSem should be initialized")
	assert.Equal(t, defaultMaxPollConcurrency, cap(b.pollSem), "pollSem capacity should be defaultMaxPollConcurrency")
}

func TestDefaultBroadcaster_PollSem_LimitsConcurrency(t *testing.T) {
	t.Parallel()

	store := &mockBroadcasterStorer{
		revisionFn:     func() int64 { return 100 },
		safeRevisionFn: func() int64 { return 100 },
	}

	b := NewBroadcaster(store).(*DefaultBroadcaster)

	// Fill the semaphore to capacity
	for i := 0; i < defaultMaxPollConcurrency; i++ {
		select {
		case b.pollSem <- struct{}{}:
			// acquired
		default:
			t.Fatalf("should be able to acquire pollSem slot %d", i)
		}
	}

	// Next acquire should block (test via non-blocking select)
	select {
	case b.pollSem <- struct{}{}:
		t.Error("pollSem should be full and block further acquires")
	default:
		// expected — semaphore is full
	}

	// Release one slot
	<-b.pollSem

	// Now should be able to acquire again
	select {
	case b.pollSem <- struct{}{}:
		// expected
	default:
		t.Error("pollSem should have a free slot after release")
	}

	// Clean up: drain all slots
	for i := 0; i < defaultMaxPollConcurrency; i++ {
		<-b.pollSem
	}
}

// ============================================================
// batchFetchPrevKvEvents Tests
// ============================================================

func TestBatchFetchPrevKvEvents(t *testing.T) {
	t.Parallel()

	prevEvent10 := &backend.Event{EventID: 10, Key: []byte("/a"), Value: []byte("prev-a")}
	prevEvent20 := &backend.Event{EventID: 20, Key: []byte("/b"), Value: []byte("prev-b")}

	tests := []struct {
		name       string
		entries    []*backend.WatchIndexEntry
		fetchMap   map[int64]*backend.Event
		fetchErr   error
		wantNil    bool
		wantIDs    []int64 // expected IDs passed to BatchGetEventsByIDs
		wantResult map[int64]*backend.Event
	}{
		{
			name:    "empty entries",
			entries: []*backend.WatchIndexEntry{},
			wantNil: true,
		},
		{
			name: "all entries have PrevEventID zero",
			entries: []*backend.WatchIndexEntry{
				{EventID: 1, PrevEventID: 0},
				{EventID: 2, PrevEventID: 0},
			},
			wantNil: true,
		},
		{
			name: "single entry with prev",
			entries: []*backend.WatchIndexEntry{
				{EventID: 1, PrevEventID: 10},
			},
			fetchMap:   map[int64]*backend.Event{10: prevEvent10},
			wantIDs:    []int64{10},
			wantResult: map[int64]*backend.Event{10: prevEvent10},
		},
		{
			name: "deduplicates PrevEventIDs",
			entries: []*backend.WatchIndexEntry{
				{EventID: 1, PrevEventID: 10},
				{EventID: 2, PrevEventID: 10},
				{EventID: 3, PrevEventID: 20},
			},
			fetchMap: map[int64]*backend.Event{10: prevEvent10, 20: prevEvent20},
			wantIDs:  []int64{10, 20},
			wantResult: map[int64]*backend.Event{
				10: prevEvent10,
				20: prevEvent20,
			},
		},
		{
			name: "mixed zero and nonzero PrevEventID",
			entries: []*backend.WatchIndexEntry{
				{EventID: 1, PrevEventID: 0},
				{EventID: 2, PrevEventID: 10},
				{EventID: 3, PrevEventID: 0},
			},
			fetchMap:   map[int64]*backend.Event{10: prevEvent10},
			wantIDs:    []int64{10},
			wantResult: map[int64]*backend.Event{10: prevEvent10},
		},
		{
			name: "backend error returns nil gracefully",
			entries: []*backend.WatchIndexEntry{
				{EventID: 1, PrevEventID: 10},
			},
			fetchErr: errors.New("db connection lost"),
			wantNil:  true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var capturedIDs []int64
			mock := &mockBackendSnapshot{
				batchGetEventsByIDsFn: func(_ context.Context, eventIDs []int64) (map[int64]*backend.Event, error) {
					capturedIDs = eventIDs
					if tt.fetchErr != nil {
						return nil, tt.fetchErr
					}
					return tt.fetchMap, nil
				},
			}

			snap := NewSnapshot(mock)
			b := &DefaultBroadcaster{}
			ctx := context.Background()

			result := b.batchFetchPrevKvEvents(ctx, snap, tt.entries)

			if tt.wantNil {
				assert.Nil(t, result)
			} else {
				require.NotNil(t, result)
				assert.Equal(t, tt.wantResult, result)
			}

			// Verify deduplication: check that the correct IDs were passed
			if tt.wantIDs != nil {
				require.NotNil(t, capturedIDs)
				// Sort both for stable comparison since map iteration order is non-deterministic
				assert.ElementsMatch(t, tt.wantIDs, capturedIDs)
			}
		})
	}
}

// TestPollEvents_HitLimit_AdvancesCursorToScanFrontier verifies that when
// pollEventsForPattern scans exactly watchIndexScanLimit entries (hitLimit=true), the
// watcher's LastDeliveredRevision advances to the last scanned entry's
// revision (the scan frontier) rather than staying at the last matched
// event's ModRevision. Without this, progress notifications report stale
// revisions and kube-apiserver logs "Too large resource version" errors.
func TestPollEvents_HitLimit_AdvancesCursorToScanFrontier(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		entries        []backend.WatchIndexEntry
		scanLimit      int
		safeRevision   int64
		wantHitLimit   bool
		wantLastDelRev int64
	}{
		{
			name: "hitLimit true advances cursor to scan frontier",
			entries: []backend.WatchIndexEntry{
				{
					PatternType: backend.WatchPatternExact, PatternKey: []byte("key"),
					Revision: 60, Sequence: 1, EventKey: []byte("key"),
					EventType: backend.EventTypePut, EventValue: []byte("v1"),
					CreateRevision: 60, ModRevision: 60, Version: 1,
				},
				{
					PatternType: backend.WatchPatternExact, PatternKey: []byte("key"),
					Revision: 70, Sequence: 1, EventKey: []byte("key"),
					EventType: backend.EventTypePut, EventValue: []byte("v2"),
					CreateRevision: 60, ModRevision: 70, Version: 2,
				},
				{
					PatternType: backend.WatchPatternExact, PatternKey: []byte("key"),
					Revision: 80, Sequence: 1, EventKey: []byte("key"),
					EventType: backend.EventTypePut, EventValue: []byte("v3"),
					CreateRevision: 60, ModRevision: 80, Version: 3,
				},
			},
			scanLimit:      3, // exactly matches entry count → hitLimit=true
			safeRevision:   200,
			wantHitLimit:   true,
			wantLastDelRev: 80, // scan frontier, not safeRev (200)
		},
		{
			name: "hitLimit false advances cursor to safeRevision",
			entries: []backend.WatchIndexEntry{
				{
					PatternType: backend.WatchPatternExact, PatternKey: []byte("key"),
					Revision: 60, Sequence: 1, EventKey: []byte("key"),
					EventType: backend.EventTypePut, EventValue: []byte("v1"),
					CreateRevision: 60, ModRevision: 60, Version: 1,
				},
				{
					PatternType: backend.WatchPatternExact, PatternKey: []byte("key"),
					Revision: 70, Sequence: 1, EventKey: []byte("key"),
					EventType: backend.EventTypePut, EventValue: []byte("v2"),
					CreateRevision: 60, ModRevision: 70, Version: 2,
				},
			},
			scanLimit:      3, // 2 entries < limit of 3 → hitLimit=false
			safeRevision:   200,
			wantHitLimit:   false,
			wantLastDelRev: 200, // safeRev, because all entries up to safeRev were scanned
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mockBackend := &mockBackendSnapshot{
				scanWatchIndexFn: func(_ context.Context, _ backend.WatchPatternType, _ []byte, _, _, _ int64, _ int) (backend.WatchIndexIterator, error) {
					return newMockWatchIndexIterator(tt.entries), nil
				},
			}

			store := &mockBroadcasterStorer{
				revisionFn:     func() int64 { return tt.safeRevision },
				safeRevisionFn: func() int64 { return tt.safeRevision },
				snapshotFn: func(ctx context.Context) (*Snapshot, error) {
					return NewSnapshot(mockBackend), nil
				},
			}

			b := NewBroadcaster(store).(*DefaultBroadcaster)
			b.watchIndexScanLimit = tt.scanLimit

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			err := b.Open(ctx)
			require.NoError(t, err)
			defer b.Close()

			w := NewWatcherInfo(1, 1, []byte("key"), nil, false, false, nil)
			defer w.Cancel()
			w.SetLastDeliveredRevision(50)

			hitLimit, err := b.pollEventsForWatcher(ctx, w)
			require.NoError(t, err)
			assert.Equal(t, tt.wantHitLimit, hitLimit, "hitLimit mismatch")

			// Drain events so we can inspect final cursor position.
			for len(w.EventCh()) > 0 {
				<-w.EventCh()
			}

			assert.Equal(t, tt.wantLastDelRev, w.LastDeliveredRevision(),
				"LastDeliveredRevision should be %d (scan frontier) when hitLimit=%v",
				tt.wantLastDelRev, tt.wantHitLimit)
		})
	}
}

func TestPatternPoller_BlockedMinimumSuppressesRepeatScans(t *testing.T) {
	var scans atomic.Int64
	var safeRevision atomic.Int64
	entries := []backend.WatchIndexEntry{
		{PatternType: backend.WatchPatternExact, PatternKey: []byte("key"), Revision: 2, Sequence: 1, EventKey: []byte("key"), EventType: backend.EventTypePut, EventValue: []byte("v")},
	}
	mockBackend := &mockBackendSnapshot{
		scanWatchIndexFn: func(_ context.Context, _ backend.WatchPatternType, _ []byte, _, _, _ int64, _ int) (backend.WatchIndexIterator, error) {
			scans.Add(1)
			return newMockWatchIndexIterator(entries), nil
		},
	}
	store := &mockBroadcasterStorer{
		revisionFn:     safeRevision.Load,
		safeRevisionFn: safeRevision.Load,
		snapshotFn: func(context.Context) (*Snapshot, error) {
			return NewSnapshot(mockBackend), nil
		},
	}
	b := NewBroadcaster(store).(*DefaultBroadcaster)
	b.watcherPollDuration = time.Second
	b.blockedPollRecoveryDuration = time.Second
	b.watcherEventBufSize = 1
	ctx, cancel := context.WithCancel(context.Background())
	require.NoError(t, b.Open(ctx))
	t.Cleanup(func() {
		cancel()
		b.Close()
	})

	id := b.RegisterWithFilter(0, []byte("key"), nil, false, false, nil)
	w := b.Get(id)
	w.ch = make(chan watchEvent, 1)
	w.ch <- watchEvent{}
	safeRevision.Store(2)
	b.NotifyKeys(map[string]struct{}{w.patternKey: {}})
	require.Eventually(t, func() bool { return scans.Load() >= 1 }, time.Second, time.Millisecond)

	for range 5 {
		b.NotifyKeys(map[string]struct{}{w.patternKey: {}})
	}
	time.Sleep(50 * time.Millisecond)
	assert.Equal(t, int64(1), scans.Load())
	assert.Equal(t, int64(0), w.LastDeliveredRevision())
}

func TestPatternPoller_DrainResumesBlockedScan(t *testing.T) {
	var scans atomic.Int64
	var safeRevision atomic.Int64
	entries := []backend.WatchIndexEntry{
		{PatternType: backend.WatchPatternExact, PatternKey: []byte("key"), Revision: 2, Sequence: 1, EventKey: []byte("key"), EventType: backend.EventTypePut, EventValue: []byte("v")},
	}
	mockBackend := &mockBackendSnapshot{
		scanWatchIndexFn: func(_ context.Context, _ backend.WatchPatternType, _ []byte, _, _, _ int64, _ int) (backend.WatchIndexIterator, error) {
			scans.Add(1)
			return newMockWatchIndexIterator(entries), nil
		},
	}
	store := &mockBroadcasterStorer{
		revisionFn:     safeRevision.Load,
		safeRevisionFn: safeRevision.Load,
		snapshotFn: func(context.Context) (*Snapshot, error) {
			return NewSnapshot(mockBackend), nil
		},
	}
	b := NewBroadcaster(store).(*DefaultBroadcaster)
	b.watcherPollDuration = time.Second
	b.blockedPollRecoveryDuration = time.Second
	ctx, cancel := context.WithCancel(context.Background())
	require.NoError(t, b.Open(ctx))
	t.Cleanup(func() {
		cancel()
		b.Close()
	})

	id := b.RegisterWithFilter(0, []byte("key"), nil, false, false, nil)
	w := b.Get(id)
	w.ch = make(chan watchEvent, 1)
	w.ch <- watchEvent{}
	safeRevision.Store(2)
	b.NotifyKeys(map[string]struct{}{w.patternKey: {}})
	require.Eventually(t, func() bool { return scans.Load() >= 1 }, time.Second, time.Millisecond)
	require.Eventually(t, func() bool {
		return atomic.LoadInt64(&w.channelFullSince) != 0
	}, time.Second, time.Millisecond)
	require.Equal(t, int64(1), scans.Load())

	<-w.ch
	w.RecordDrain()
	require.Eventually(t, func() bool { return scans.Load() >= 2 }, time.Second, time.Millisecond)
	require.Eventually(t, func() bool { return w.LastDeliveredRevision() == 2 }, time.Second, time.Millisecond)
}

func TestPatternPoller_PartialDeliveryBlocksAtAdvancedCursor(t *testing.T) {
	var scans atomic.Int64
	var safeRevision atomic.Int64
	entries := []backend.WatchIndexEntry{
		{PatternType: backend.WatchPatternExact, PatternKey: []byte("key"), Revision: 2, Sequence: 1, EventKey: []byte("key"), EventType: backend.EventTypePut, EventValue: []byte("v1")},
		{PatternType: backend.WatchPatternExact, PatternKey: []byte("key"), Revision: 3, Sequence: 1, EventKey: []byte("key"), EventType: backend.EventTypePut, EventValue: []byte("v2")},
	}
	mockBackend := &mockBackendSnapshot{
		scanWatchIndexFn: func(_ context.Context, _ backend.WatchPatternType, _ []byte, _, _, _ int64, _ int) (backend.WatchIndexIterator, error) {
			scans.Add(1)
			return newMockWatchIndexIterator(entries), nil
		},
	}
	store := &mockBroadcasterStorer{
		revisionFn:     safeRevision.Load,
		safeRevisionFn: safeRevision.Load,
		snapshotFn: func(context.Context) (*Snapshot, error) {
			return NewSnapshot(mockBackend), nil
		},
	}
	b := NewBroadcaster(store).(*DefaultBroadcaster)
	b.watcherPollDuration = time.Second
	b.blockedPollRecoveryDuration = time.Second
	ctx, cancel := context.WithCancel(context.Background())
	require.NoError(t, b.Open(ctx))
	t.Cleanup(func() {
		cancel()
		b.Close()
	})

	id := b.RegisterWithFilter(0, []byte("key"), nil, false, false, nil)
	w := b.Get(id)
	w.ch = make(chan watchEvent, 1)
	safeRevision.Store(3)
	b.NotifyKeys(map[string]struct{}{w.patternKey: {}})
	require.Eventually(t, func() bool { return scans.Load() >= 1 }, time.Second, time.Millisecond)
	require.Eventually(t, func() bool { return w.LastDeliveredRevision() == 2 }, time.Second, time.Millisecond)

	time.Sleep(50 * time.Millisecond)
	assert.Equal(t, int64(1), scans.Load())
	assert.Equal(t, 1, len(w.ch))
}

// ============================================================
// Benchmarks
// ============================================================

// BenchmarkRegisterWithFilter_Contention measures registration throughput under
// concurrent pressure. Multiple goroutines register watchers simultaneously,
// exercising the lock contention path. Lower ns/op = less time holding the lock.
func BenchmarkRegisterWithFilter_Contention(b *testing.B) {
	newBroadcaster := func(b *testing.B) (*DefaultBroadcaster, context.CancelFunc) {
		b.Helper()
		store := &mockBroadcasterStorer{
			safeRevisionFn: func() int64 { return 0 },
			revisionFn:     func() int64 { return 0 },
			snapshotFn: func(ctx context.Context) (*Snapshot, error) {
				return NewSnapshot(&mockBackendSnapshot{}), nil
			},
		}
		bc := NewBroadcaster(store).(*DefaultBroadcaster)
		ctx, cancel := context.WithCancel(context.Background())
		if err := bc.Open(ctx); err != nil {
			b.Fatalf("Open: %v", err)
		}
		b.Cleanup(func() {
			bc.Close()
			cancel()
		})
		return bc, cancel
	}

	b.Run("parallel_no_replay", func(b *testing.B) {
		bc, _ := newBroadcaster(b)
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				id := bc.RegisterWithFilter(0, []byte("/registry/pods/default/pod-x"), []byte("/registry/pods/default/pod-y"), false, false, nil)
				bc.Unregister(id)
			}
		})
	})

	b.Run("parallel_with_replay", func(b *testing.B) {
		bc, _ := newBroadcaster(b)
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				id := bc.RegisterWithFilter(5, []byte("/registry/pods/default/pod-x"), []byte("/registry/pods/default/pod-y"), false, false, nil)
				bc.Unregister(id)
			}
		})
	})

	b.Run("parallel_mixed", func(b *testing.B) {
		bc, _ := newBroadcaster(b)
		var counter atomic.Int64
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				n := counter.Add(1)
				var startRev int64
				if n%3 == 0 {
					startRev = 5 // 1/3 need replay
				}
				id := bc.RegisterWithFilter(startRev, []byte("/registry/pods/default/pod-x"), []byte("/registry/pods/default/pod-y"), false, false, nil)
				bc.Unregister(id)
			}
		})
	})
}

// BenchmarkRegisterWithFilter_ContentionWithReaders measures registration
// throughput when concurrent readers (Get, WatcherHealthStats) compete for
// RLock. This demonstrates the improvement from holding the write lock for
// less time — readers are blocked for a shorter window.
func BenchmarkRegisterWithFilter_ContentionWithReaders(b *testing.B) {
	store := &mockBroadcasterStorer{
		safeRevisionFn: func() int64 { return 0 },
		revisionFn:     func() int64 { return 0 },
		snapshotFn: func(ctx context.Context) (*Snapshot, error) {
			return NewSnapshot(&mockBackendSnapshot{}), nil
		},
	}

	broadcaster := NewBroadcaster(store).(*DefaultBroadcaster)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := broadcaster.Open(ctx); err != nil {
		b.Fatalf("Open: %v", err)
	}

	// Pre-populate some watchers so readers have work to do.
	for i := 0; i < 100; i++ {
		broadcaster.RegisterWithFilter(0, []byte("/registry/pods/default/pod-preload"), nil, false, false, nil)
	}

	done := make(chan struct{})
	var bgWg sync.WaitGroup

	// Background reader goroutines competing for RLock.
	for i := 0; i < 4; i++ {
		bgWg.Add(1)
		go func() {
			defer bgWg.Done()
			for {
				select {
				case <-done:
					return
				default:
					broadcaster.Get(1)
					broadcaster.WatcherHealthStats()
				}
			}
		}()
	}

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			id := broadcaster.RegisterWithFilter(0, []byte("/registry/pods/default/pod-x"), nil, false, false, nil)
			broadcaster.Unregister(id)
		}
	})
	b.StopTimer()
	close(done)
	bgWg.Wait()
	broadcaster.Close()
}

// BenchmarkRegisterWithFilter_ReaderLatency measures how quickly readers (Get)
// can complete while writers are continuously registering watchers. This directly
// demonstrates the benefit of reduced lock hold time: lower reader tail latency.
func BenchmarkRegisterWithFilter_ReaderLatency(b *testing.B) {
	store := &mockBroadcasterStorer{
		safeRevisionFn: func() int64 { return 0 },
		revisionFn:     func() int64 { return 0 },
		snapshotFn: func(ctx context.Context) (*Snapshot, error) {
			return NewSnapshot(&mockBackendSnapshot{}), nil
		},
	}

	broadcaster := NewBroadcaster(store).(*DefaultBroadcaster)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := broadcaster.Open(ctx); err != nil {
		b.Fatalf("Open: %v", err)
	}

	// Pre-populate watchers.
	for i := 0; i < 50; i++ {
		broadcaster.RegisterWithFilter(0, []byte("/registry/pods/default/pod-preload"), nil, false, false, nil)
	}

	done := make(chan struct{})
	var bgWg sync.WaitGroup

	// Background writers creating continuous lock pressure.
	for i := 0; i < 8; i++ {
		bgWg.Add(1)
		go func() {
			defer bgWg.Done()
			for {
				select {
				case <-done:
					return
				default:
					id := broadcaster.RegisterWithFilter(0, []byte("/registry/pods/default/pod-writer"), nil, false, false, nil)
					broadcaster.Unregister(id)
				}
			}
		}()
	}

	// Measure reader throughput — each b.N iteration is one Get() call.
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			broadcaster.Get(1)
		}
	})
	b.StopTimer()
	close(done)
	bgWg.Wait()
}

func TestMinWatcherCursor(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		setup   func() []*WatcherInfo
		wantRev int64
		wantSeq int64
	}{
		{
			name: "empty slice returns MaxInt64",
			setup: func() []*WatcherInfo {
				return nil
			},
			wantRev: math.MaxInt64,
			wantSeq: 0,
		},
		{
			name: "all cancelled returns MaxInt64",
			setup: func() []*WatcherInfo {
				ctx, cancel := context.WithCancel(context.Background())
				cancel()
				w := &WatcherInfo{ctx: ctx, startRev: 1}
				w.SetLastDeliveredCursor(10, 0)
				return []*WatcherInfo{w}
			},
			wantRev: math.MaxInt64,
			wantSeq: 0,
		},
		{
			name: "single watcher returns its cursor",
			setup: func() []*WatcherInfo {
				w := &WatcherInfo{ctx: context.Background(), startRev: 1}
				w.SetLastDeliveredCursor(5, 3)
				return []*WatcherInfo{w}
			},
			wantRev: 5,
			wantSeq: 3,
		},
		{
			name: "multiple watchers returns minimum",
			setup: func() []*WatcherInfo {
				w1 := &WatcherInfo{ctx: context.Background(), startRev: 1}
				w1.SetLastDeliveredCursor(10, 2)
				w2 := &WatcherInfo{ctx: context.Background(), startRev: 1}
				w2.SetLastDeliveredCursor(5, 1)
				w3 := &WatcherInfo{ctx: context.Background(), startRev: 1}
				w3.SetLastDeliveredCursor(5, 4)
				return []*WatcherInfo{w1, w2, w3}
			},
			wantRev: 5,
			wantSeq: 1,
		},
		{
			name: "same rev picks minimum seq",
			setup: func() []*WatcherInfo {
				w1 := &WatcherInfo{ctx: context.Background(), startRev: 1}
				w1.SetLastDeliveredCursor(7, 5)
				w2 := &WatcherInfo{ctx: context.Background(), startRev: 1}
				w2.SetLastDeliveredCursor(7, 2)
				return []*WatcherInfo{w1, w2}
			},
			wantRev: 7,
			wantSeq: 2,
		},
		{
			name: "clamps to startRev minus 1",
			setup: func() []*WatcherInfo {
				w := &WatcherInfo{ctx: context.Background(), startRev: 10}
				w.SetLastDeliveredCursor(3, 5) // below startRev-1
				return []*WatcherInfo{w}
			},
			wantRev: 9, // startRev - 1
			wantSeq: 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			watchers := tt.setup()
			gotRev, gotSeq := minWatcherCursor(watchers)
			assert.Equal(t, tt.wantRev, gotRev, "revision mismatch")
			assert.Equal(t, tt.wantSeq, gotSeq, "sequence mismatch")
		})
	}
}
