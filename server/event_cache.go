// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"bytes"
	"context"
	"sync"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/pkg/logger"
)

// int64SlicePool pools []int64 slices used as scratch space in EventCache
// methods. These slices hold event IDs for batch lookups and are discarded
// after each call; pooling avoids per-request heap allocations on the hot path.
//
// The pool stores *[]int64 (pointer to slice header) so that callers can
// append freely and return the potentially-grown slice back to the pool.
var int64SlicePool = sync.Pool{
	New: func() interface{} {
		s := make([]int64, 0, 64)
		return &s
	},
}

func acquireInt64Slice(capacity int) *[]int64 {
	sp := int64SlicePool.Get().(*[]int64)
	if cap(*sp) < capacity {
		*sp = make([]int64, 0, capacity)
	} else {
		*sp = (*sp)[:0]
	}
	return sp
}

func releaseInt64Slice(sp *[]int64) {
	if sp == nil {
		return
	}
	*sp = (*sp)[:0]
	int64SlicePool.Put(sp)
}

// EventFetcher is a minimal interface for fetching events by ID.
// Any backend snapshot that supports events implements this.
type EventFetcher interface {
	BatchGetEventsByIDs(ctx context.Context, eventIDs []int64) (map[int64]*backend.Event, error)
}

// EventCache provides a caching layer for postgres events.
// It uses the Store's bitcache to cache events by event_id, reducing
// database queries by fetching from cache when possible.
type EventCache struct {
	store *Store
}

// NewEventCache creates a new EventCache with the given store.
func NewEventCache(store *Store) *EventCache {
	return &EventCache{store: store}
}

// GetEventByID fetches a single event, using cache where available.
// Returns nil if the event is not found.
func (c *EventCache) GetEventByID(ctx context.Context, fetcher EventFetcher, eventID int64) (*backend.Event, error) {
	// Check cache first using int64 event ID directly as key
	if c.store != nil {
		if cached, found := c.store.GetFromCache(eventID); found {
			event := deserializeEvent(cached)
			if event != nil {
				return event, nil
			}
		}
	}

	// Cache miss - fetch from database
	events, err := fetcher.BatchGetEventsByIDs(ctx, []int64{eventID})
	if err != nil {
		return nil, err
	}

	event, ok := events[eventID]
	if !ok {
		return nil, nil
	}

	// Cache the result
	// MemCache is configured to copy values on Set, so we can safely return buffers to the pool.
	if c.store != nil {
		serialized := serializeEvent(event)
		if err := c.store.SetInCache(eventID, serialized); err != nil {
			logger.Warn("failed to cache event by event_id",
				"event_id", eventID,
				"error", err)
		}
		returnSerializeBuffer(serialized)
	}

	return event, nil
}

// GetEventsByIDs fetches events, using cache where available.
// Returns a map of event_id to Event. Events not found are not included in the map.
func (c *EventCache) GetEventsByIDs(ctx context.Context, fetcher EventFetcher, eventIDs []int64) (map[int64]*backend.Event, error) {
	if len(eventIDs) == 0 {
		return make(map[int64]*backend.Event), nil
	}

	result := make(map[int64]*backend.Event, len(eventIDs))
	missingIDsPtr := acquireInt64Slice(len(eventIDs))
	defer releaseInt64Slice(missingIDsPtr)

	// Step 1: Batch check cache for all event IDs using sorted iterator scan
	if c.store != nil {
		cachedValues, found := c.store.BatchGetFromCache(eventIDs)
		for i, eventID := range eventIDs {
			if found[i] {
				event := deserializeEvent(cachedValues[i])
				if event != nil {
					logger.Debug("cache hit",
						"event_id", eventID,
						"cached_key", string(event.Key),
						"event_type", event.EventType)
					result[eventID] = event
					continue
				}
			}
			// Cache miss
			*missingIDsPtr = append(*missingIDsPtr, eventID)
		}
	} else {
		*missingIDsPtr = append(*missingIDsPtr, eventIDs...)
	}

	// Step 2: Batch fetch missing from kv_events
	if len(*missingIDsPtr) > 0 {
		fetchedEvents, err := fetcher.BatchGetEventsByIDs(ctx, *missingIDsPtr)
		if err != nil {
			return nil, err
		}

		// Step 3: Cache newly fetched events using int64 key directly
		// MemCache is configured to copy values on Set, so we can safely return buffers to the pool.
		for eventID, event := range fetchedEvents {
			result[eventID] = event

			if c.store != nil {
				// VALIDATION: Log what we're caching
				logger.Debug("caching event on read",
					"event_id", eventID,
					"key", string(event.Key),
					"event_type", event.EventType)

				serialized := serializeEvent(event)
				if err := c.store.SetInCache(eventID, serialized); err != nil {
					logger.Warn("failed to cache event by event_id",
						"event_id", eventID,
						"error", err)
				}
				returnSerializeBuffer(serialized)
			}
		}
	}

	return result, nil
}

// GetEventsOrdered fetches events and returns them in input order.
// Used for range queries that need key ordering preserved.
// Events that are tombstones (deleted) are filtered out.
func (c *EventCache) GetEventsOrdered(ctx context.Context, fetcher EventFetcher, entries []backend.LatestEntry) ([]*backend.Event, error) {
	if len(entries) == 0 {
		return nil, nil
	}

	// Collect unique event IDs
	eventIDsPtr := acquireInt64Slice(len(entries))
	defer releaseInt64Slice(eventIDsPtr)
	*eventIDsPtr = (*eventIDsPtr)[:len(entries)]
	for i, entry := range entries {
		(*eventIDsPtr)[i] = entry.EventID
	}

	// Fetch all events (using cache)
	eventsMap, err := c.GetEventsByIDs(ctx, fetcher, *eventIDsPtr)
	if err != nil {
		return nil, err
	}

	// Build result in original key order, filtering out tombstones
	result := make([]*backend.Event, 0, len(entries))
	for _, entry := range entries {
		event, ok := eventsMap[entry.EventID]
		if !ok {
			continue // Event not found
		}

		// VALIDATION: Check that the event key matches the expected key from kv_latest
		if !bytes.Equal(event.Key, entry.Key) {
			logger.Error("EVENT KEY MISMATCH: cache corruption detected",
				"expected_key", string(entry.Key),
				"actual_event_key", string(event.Key),
				"event_id", entry.EventID,
				"event_type", event.EventType)
			// Skip this corrupted entry to prevent returning wrong data
			continue
		}

		// Filter out tombstones (deleted keys)
		if event.EventType == backend.EventTypeDelete {
			continue
		}
		result = append(result, event)
	}

	return result, nil
}
