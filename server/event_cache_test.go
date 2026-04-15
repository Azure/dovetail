// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"testing"

	"github.com/Azure/dovetail/backend"
)

// mockEventFetcher implements EventFetcher for testing
type mockEventFetcher struct {
	events      map[int64]*backend.Event
	fetchCount  int
	fetchedIDs  [][]int64
	returnError error
}

func newMockEventFetcher() *mockEventFetcher {
	return &mockEventFetcher{
		events:     make(map[int64]*backend.Event),
		fetchedIDs: make([][]int64, 0),
	}
}

func (m *mockEventFetcher) BatchGetEventsByIDs(ctx context.Context, eventIDs []int64) (map[int64]*backend.Event, error) {
	if m.returnError != nil {
		return nil, m.returnError
	}
	m.fetchCount++
	m.fetchedIDs = append(m.fetchedIDs, eventIDs)

	result := make(map[int64]*backend.Event)
	for _, id := range eventIDs {
		if event, ok := m.events[id]; ok {
			result[id] = event
		}
	}
	return result, nil
}

func (m *mockEventFetcher) addEvent(id int64, event *backend.Event) {
	m.events[id] = event
}

func TestNewEventCache(t *testing.T) {
	t.Parallel()

	cache := NewEventCache(nil)
	if cache == nil {
		t.Fatal("NewEventCache returned nil")
	}
}

func TestEventCache_GetEventByID(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		eventID   int64
		event     *backend.Event
		wantFound bool
	}{
		{
			name:    "existing event",
			eventID: 100,
			event: &backend.Event{
				EventID:  100,
				Revision: 1,
				Key:      []byte("key1"),
				Value:    []byte("value1"),
			},
			wantFound: true,
		},
		{
			name:      "non-existing event",
			eventID:   999,
			event:     nil,
			wantFound: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fetcher := newMockEventFetcher()
			if tt.event != nil {
				fetcher.addEvent(tt.eventID, tt.event)
			}

			// Create cache without store (no caching)
			cache := NewEventCache(nil)

			ctx := context.Background()
			result, err := cache.GetEventByID(ctx, fetcher, tt.eventID)

			if err != nil {
				t.Fatalf("GetEventByID() error = %v", err)
			}

			if tt.wantFound {
				if result == nil {
					t.Error("expected event, got nil")
				} else if result.EventID != tt.eventID {
					t.Errorf("event ID = %d, want %d", result.EventID, tt.eventID)
				}
			} else {
				if result != nil {
					t.Errorf("expected nil, got event ID %d", result.EventID)
				}
			}

			// Verify fetch was called
			if fetcher.fetchCount != 1 {
				t.Errorf("fetchCount = %d, want 1", fetcher.fetchCount)
			}
		})
	}
}

func TestEventCache_GetEventsByIDs(t *testing.T) {
	t.Parallel()

	fetcher := newMockEventFetcher()
	fetcher.addEvent(1, &backend.Event{EventID: 1, Key: []byte("key1")})
	fetcher.addEvent(2, &backend.Event{EventID: 2, Key: []byte("key2")})
	fetcher.addEvent(3, &backend.Event{EventID: 3, Key: []byte("key3")})

	cache := NewEventCache(nil)
	ctx := context.Background()

	ids := []int64{1, 2, 3}
	result, err := cache.GetEventsByIDs(ctx, fetcher, ids)

	if err != nil {
		t.Fatalf("GetEventsByIDs() error = %v", err)
	}

	if len(result) != 3 {
		t.Errorf("result length = %d, want 3", len(result))
	}

	for _, id := range ids {
		if _, ok := result[id]; !ok {
			t.Errorf("missing event ID %d", id)
		}
	}
}

func TestEventCache_GetEventsByIDs_Empty(t *testing.T) {
	t.Parallel()

	fetcher := newMockEventFetcher()
	cache := NewEventCache(nil)
	ctx := context.Background()

	result, err := cache.GetEventsByIDs(ctx, fetcher, []int64{})

	if err != nil {
		t.Fatalf("GetEventsByIDs() error = %v", err)
	}

	if len(result) != 0 {
		t.Errorf("result length = %d, want 0", len(result))
	}

	// Should not call fetcher for empty input
	if fetcher.fetchCount != 0 {
		t.Errorf("fetchCount = %d, want 0", fetcher.fetchCount)
	}
}

func TestEventCache_GetEventsByIDs_PartialMatch(t *testing.T) {
	t.Parallel()

	fetcher := newMockEventFetcher()
	fetcher.addEvent(1, &backend.Event{EventID: 1, Key: []byte("key1")})
	fetcher.addEvent(3, &backend.Event{EventID: 3, Key: []byte("key3")})
	// ID 2 is missing

	cache := NewEventCache(nil)
	ctx := context.Background()

	ids := []int64{1, 2, 3}
	result, err := cache.GetEventsByIDs(ctx, fetcher, ids)

	if err != nil {
		t.Fatalf("GetEventsByIDs() error = %v", err)
	}

	if len(result) != 2 {
		t.Errorf("result length = %d, want 2", len(result))
	}

	if _, ok := result[1]; !ok {
		t.Error("missing event ID 1")
	}
	if _, ok := result[2]; ok {
		t.Error("event ID 2 should not be present")
	}
	if _, ok := result[3]; !ok {
		t.Error("missing event ID 3")
	}
}

func TestEventCache_GetEventsOrdered(t *testing.T) {
	t.Parallel()

	fetcher := newMockEventFetcher()
	fetcher.addEvent(1, &backend.Event{EventID: 1, Key: []byte("key1"), EventType: backend.EventTypePut})
	fetcher.addEvent(2, &backend.Event{EventID: 2, Key: []byte("key2"), EventType: backend.EventTypePut})
	fetcher.addEvent(3, &backend.Event{EventID: 3, Key: []byte("key3"), EventType: backend.EventTypePut})

	cache := NewEventCache(nil)
	ctx := context.Background()

	entries := []backend.LatestEntry{
		{EventID: 3, Key: []byte("key3")},
		{EventID: 1, Key: []byte("key1")},
		{EventID: 2, Key: []byte("key2")},
	}

	result, err := cache.GetEventsOrdered(ctx, fetcher, entries)

	if err != nil {
		t.Fatalf("GetEventsOrdered() error = %v", err)
	}

	if len(result) != 3 {
		t.Errorf("result length = %d, want 3", len(result))
	}

	// Verify order matches input order
	expectedOrder := []int64{3, 1, 2}
	for i, event := range result {
		if event.EventID != expectedOrder[i] {
			t.Errorf("result[%d].EventID = %d, want %d", i, event.EventID, expectedOrder[i])
		}
	}
}

func TestEventCache_GetEventsOrdered_Empty(t *testing.T) {
	t.Parallel()

	fetcher := newMockEventFetcher()
	cache := NewEventCache(nil)
	ctx := context.Background()

	result, err := cache.GetEventsOrdered(ctx, fetcher, nil)

	if err != nil {
		t.Fatalf("GetEventsOrdered() error = %v", err)
	}

	if len(result) != 0 {
		t.Errorf("expected nil or empty slice, got length %d", len(result))
	}
}

func TestEventCache_GetEventsOrdered_FiltersTombstones(t *testing.T) {
	t.Parallel()

	fetcher := newMockEventFetcher()
	fetcher.addEvent(1, &backend.Event{EventID: 1, Key: []byte("key1"), EventType: backend.EventTypePut})
	fetcher.addEvent(2, &backend.Event{EventID: 2, Key: []byte("key2"), EventType: backend.EventTypeDelete}) // Tombstone
	fetcher.addEvent(3, &backend.Event{EventID: 3, Key: []byte("key3"), EventType: backend.EventTypePut})

	cache := NewEventCache(nil)
	ctx := context.Background()

	entries := []backend.LatestEntry{
		{EventID: 1, Key: []byte("key1")},
		{EventID: 2, Key: []byte("key2")},
		{EventID: 3, Key: []byte("key3")},
	}

	result, err := cache.GetEventsOrdered(ctx, fetcher, entries)

	if err != nil {
		t.Fatalf("GetEventsOrdered() error = %v", err)
	}

	// Tombstone should be filtered out
	if len(result) != 2 {
		t.Errorf("result length = %d, want 2 (tombstone filtered)", len(result))
	}

	// Verify tombstone was removed
	for _, event := range result {
		if event.EventID == 2 {
			t.Error("tombstone event should be filtered out")
		}
	}
}

func TestEventCache_GetEventsOrdered_MissingEvents(t *testing.T) {
	t.Parallel()

	fetcher := newMockEventFetcher()
	fetcher.addEvent(1, &backend.Event{EventID: 1, Key: []byte("key1"), EventType: backend.EventTypePut})
	// ID 2 is missing
	fetcher.addEvent(3, &backend.Event{EventID: 3, Key: []byte("key3"), EventType: backend.EventTypePut})

	cache := NewEventCache(nil)
	ctx := context.Background()

	entries := []backend.LatestEntry{
		{EventID: 1, Key: []byte("key1")},
		{EventID: 2, Key: []byte("key2")},
		{EventID: 3, Key: []byte("key3")},
	}

	result, err := cache.GetEventsOrdered(ctx, fetcher, entries)

	if err != nil {
		t.Fatalf("GetEventsOrdered() error = %v", err)
	}

	// Missing events should be skipped
	if len(result) != 2 {
		t.Errorf("result length = %d, want 2 (missing event skipped)", len(result))
	}
}

func BenchmarkEventCache_GetEventByID(b *testing.B) {
	fetcher := newMockEventFetcher()
	fetcher.addEvent(100, &backend.Event{EventID: 100, Key: []byte("key")})

	cache := NewEventCache(nil)
	ctx := context.Background()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		fetcher.fetchCount = 0
		cache.GetEventByID(ctx, fetcher, 100)
	}
}

func BenchmarkEventCache_GetEventsByIDs(b *testing.B) {
	fetcher := newMockEventFetcher()
	for i := int64(1); i <= 100; i++ {
		fetcher.addEvent(i, &backend.Event{EventID: i, Key: []byte("key")})
	}

	ids := make([]int64, 100)
	for i := range ids {
		ids[i] = int64(i + 1)
	}

	cache := NewEventCache(nil)
	ctx := context.Background()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		fetcher.fetchCount = 0
		cache.GetEventsByIDs(ctx, fetcher, ids)
	}
}
