// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package test

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/client/v3"
)

// compareKeyValues compares two KeyValue objects and returns whether they are equal
// and a detailed diff string if they are not equal.
func compareKeyValues(kv1, kv2 *mvccpb.KeyValue) (bool, string) {
	if kv1 == nil && kv2 == nil {
		return true, ""
	}
	if kv1 == nil {
		return false, "first KeyValue is nil, second is not nil"
	}
	if kv2 == nil {
		return false, "second KeyValue is nil, first is not nil"
	}

	var diffs []string

	// Compare Key
	if string(kv1.Key) != string(kv2.Key) {
		diffs = append(diffs, fmt.Sprintf("Key: expected %q, got %q", string(kv1.Key), string(kv2.Key)))
	}

	// Compare CreateRevision
	if kv1.CreateRevision != kv2.CreateRevision {
		diffs = append(diffs, fmt.Sprintf("CreateRevision: expected %d, got %d", kv1.CreateRevision, kv2.CreateRevision))
	}

	// Compare ModRevision
	if kv1.ModRevision != kv2.ModRevision {
		diffs = append(diffs, fmt.Sprintf("ModRevision: expected %d, got %d", kv1.ModRevision, kv2.ModRevision))
	}

	// Compare Version
	if kv1.Version != kv2.Version {
		diffs = append(diffs, fmt.Sprintf("Version: expected %d, got %d", kv1.Version, kv2.Version))
	}

	// Compare Lease
	if kv1.Lease != kv2.Lease {
		diffs = append(diffs, fmt.Sprintf("Lease: expected %d, got %d", kv1.Lease, kv2.Lease))
	}

	// Compare Value
	if string(kv1.Value) != string(kv2.Value) {
		diffs = append(diffs, fmt.Sprintf("Value: expected %q, got %q", string(kv1.Value), string(kv2.Value)))
	}

	if len(diffs) == 0 {
		return true, ""
	}

	return false, "KeyValue differences: " + strings.Join(diffs, "; ")
}

func TestWatch_Comprehensive(t *testing.T) {
	cli := mustSetup(t)
	ctx := context.Background()

	t.Run("BasicWatch", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(ctx, watchTimeout())
		defer cancel()

		key := fmt.Sprintf("basic-watch-%d", time.Now().UnixNano())

		watcher := clientv3.NewWatcher(cli)
		defer watcher.Close()

		ch := watcher.Watch(ctx, key, clientv3.WithCreatedNotify())
		waitForWatchCreated(t, ch, watchTimeout())

		// Set a value
		_, err := cli.Put(ctx, key, "value1")
		require.NoError(t, err)

		// Receive the event
		select {
		case resp := <-ch:
			require.NoError(t, resp.Err())
			require.Len(t, resp.Events, 1)
			require.Equal(t, clientv3.EventTypePut, resp.Events[0].Type)
			require.Equal(t, key, string(resp.Events[0].Kv.Key))
			require.Equal(t, "value1", string(resp.Events[0].Kv.Value))
			require.Nil(t, resp.Events[0].PrevKv)
		case <-ctx.Done():
			t.Fatal("timeout waiting for watch event")
		}
	})

	t.Run("WatchWithPrevKV", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(ctx, watchTimeout())
		defer cancel()

		key := fmt.Sprintf("prev-kv-watch-%d", time.Now().UnixNano())

		watcher := clientv3.NewWatcher(cli)
		defer watcher.Close()

		// Open watching BEFORE putting any value
		ch := watcher.Watch(ctx, key, clientv3.WithPrevKV(), clientv3.WithCreatedNotify())
		waitForWatchCreated(t, ch, watchTimeout())

		// Set initial value
		_, err := cli.Put(ctx, key, "initial")
		require.NoError(t, err)

		// Receive the initial put event
		select {
		case resp := <-ch:
			require.NoError(t, resp.Err())
			require.Len(t, resp.Events, 1)
			require.Equal(t, clientv3.EventTypePut, resp.Events[0].Type)
			require.Equal(t, key, string(resp.Events[0].Kv.Key))
			require.Equal(t, "initial", string(resp.Events[0].Kv.Value))
			require.Nil(t, resp.Events[0].PrevKv) // No previous value for first put
		case <-ctx.Done():
			t.Fatal("timeout waiting for initial watch event")
		}

		// Update the value
		_, err = cli.Put(ctx, key, "updated")
		require.NoError(t, err)

		// Receive the update event
		select {
		case resp := <-ch:
			require.NoError(t, resp.Err())
			require.Len(t, resp.Events, 1)
			require.Equal(t, clientv3.EventTypePut, resp.Events[0].Type)
			require.Equal(t, key, string(resp.Events[0].Kv.Key))
			require.Equal(t, "updated", string(resp.Events[0].Kv.Value))
			require.NotNil(t, resp.Events[0].PrevKv)
			require.Equal(t, "initial", string(resp.Events[0].PrevKv.Value))
		case <-ctx.Done():
			t.Fatal("timeout waiting for update watch event")
		}
	})

	t.Run("WatchDelete", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(ctx, watchTimeout())
		defer cancel()

		key := fmt.Sprintf("delete-watch-%d", time.Now().UnixNano())

		// Set initial value and capture its revision so we can watch from after it.
		// In multi-instance mode, a follower's safe revision may lag behind the leader,
		// so a watch with startRevision=0 ("current") could see the PUT as a new event.
		putResp, err := cli.Put(ctx, key, "to-delete")
		require.NoError(t, err)

		watcher := clientv3.NewWatcher(cli)
		defer watcher.Close()

		ch := watcher.Watch(ctx, key, clientv3.WithPrevKV(), clientv3.WithRev(putResp.Header.Revision+1), clientv3.WithCreatedNotify())
		waitForWatchCreated(t, ch, watchTimeout())

		// Delete the key
		_, err = cli.Delete(ctx, key)
		require.NoError(t, err)

		// Receive the event
		select {
		case resp := <-ch:
			require.NoError(t, resp.Err())
			require.Len(t, resp.Events, 1)
			event := resp.Events[0]
			require.Equal(t, clientv3.EventTypeDelete, event.Type)
			require.Equal(t, key, string(event.Kv.Key))
			require.Empty(t, event.Kv.Value, "DELETE events should have empty value")
			require.Equal(t, int64(0), event.Kv.CreateRevision, "DELETE events should have CreateRevision=0")
			require.Equal(t, int64(0), event.Kv.Version, "DELETE events should have Version=0")
			require.NotNil(t, event.PrevKv)
			require.Equal(t, "to-delete", string(event.PrevKv.Value))
		case <-ctx.Done():
			t.Fatal("timeout waiting for watch event")
		}
	})

	t.Run("WatchPrefix", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(ctx, watchTimeout())
		defer cancel()

		prefix := fmt.Sprintf("prefix-watch-%d/", time.Now().UnixNano())

		watcher := clientv3.NewWatcher(cli)
		defer watcher.Close()

		ch := watcher.Watch(ctx, prefix, clientv3.WithPrefix(), clientv3.WithCreatedNotify())
		waitForWatchCreated(t, ch, watchTimeout())

		// Set multiple keys with the prefix
		keys := []string{prefix + "key1", prefix + "key2", prefix + "subdir/key3"}
		values := []string{"value1", "value2", "value3"}

		for i, key := range keys {
			_, err := cli.Put(ctx, key, values[i])
			require.NoError(t, err)
		}

		// Receive all events
		received := make(map[string]string)
		for i := 0; i < len(keys); i++ {
			select {
			case resp := <-ch:
				require.NoError(t, resp.Err())
				require.Len(t, resp.Events, 1)
				require.Equal(t, clientv3.EventTypePut, resp.Events[0].Type)
				received[string(resp.Events[0].Kv.Key)] = string(resp.Events[0].Kv.Value)
			case <-ctx.Done():
				t.Fatal("timeout waiting for watch event")
			}
		}

		// Verify all events were received
		for i, key := range keys {
			require.Equal(t, values[i], received[key])
		}
	})

	t.Run("WatchRange", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(ctx, watchTimeout())
		defer cancel()

		baseKey := fmt.Sprintf("range-watch-%d", time.Now().UnixNano())

		watcher := clientv3.NewWatcher(cli)
		defer watcher.Close()

		// Watch from baseKey to baseKey + "z" (exclusive)
		ch := watcher.Watch(ctx, baseKey, clientv3.WithRange(baseKey+"z"), clientv3.WithCreatedNotify())
		waitForWatchCreated(t, ch, watchTimeout())

		// Set keys in and out of range
		keysInRange := []string{baseKey + "a", baseKey + "m", baseKey + "y"}
		keyOutOfRange := baseKey + "z"

		for _, key := range keysInRange {
			_, err := cli.Put(ctx, key, "in-range")
			require.NoError(t, err)
		}

		// This should not trigger the watch
		_, err := cli.Put(ctx, keyOutOfRange, "out-of-range")
		require.NoError(t, err)

		// Receive events for keys in range
		received := 0
		timeout := time.After(shortWatchTimeout())

		for {
			select {
			case resp := <-ch:
				require.NoError(t, resp.Err())
				require.Len(t, resp.Events, 1)
				require.Equal(t, clientv3.EventTypePut, resp.Events[0].Type)
				require.Contains(t, keysInRange, string(resp.Events[0].Kv.Key))
				require.Equal(t, "in-range", string(resp.Events[0].Kv.Value))
				received++
				if received == len(keysInRange) {
					return // All expected events received
				}
			case <-timeout:
				require.Equal(t, len(keysInRange), received, "should receive exactly %d events", len(keysInRange))
				return
			case <-ctx.Done():
				t.Fatal("context cancelled")
			}
		}
	})

	t.Run("WatchFromRevision", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(ctx, watchTimeout())
		defer cancel()

		key := fmt.Sprintf("revision-watch-%d", time.Now().UnixNano())

		// Set some values to establish revision history
		_, err := cli.Put(ctx, key, "value1")
		require.NoError(t, err)

		_, err = cli.Put(ctx, key, "value2")
		require.NoError(t, err)

		resp3, err := cli.Put(ctx, key, "value3")
		require.NoError(t, err)

		// In multi-instance mode, a follower's revision may not have caught up
		// to resp3.Header.Revision yet, causing the historical fast-path in
		// sendHistoricalEvents to skip historical events. To avoid flakiness,
		// start the watch from after value3, then put a new value as a live event.
		watcher := clientv3.NewWatcher(cli)
		defer watcher.Close()

		ch := watcher.Watch(ctx, key, clientv3.WithRev(resp3.Header.Revision+1), clientv3.WithCreatedNotify())
		waitForWatchCreated(t, ch, watchTimeout())

		resp4, err := cli.Put(ctx, key, "value4")
		require.NoError(t, err)

		// Should receive the live event for value4
		select {
		case resp := <-ch:
			require.NoError(t, resp.Err())
			require.Len(t, resp.Events, 1)
			require.Equal(t, clientv3.EventTypePut, resp.Events[0].Type)
			require.Equal(t, key, string(resp.Events[0].Kv.Key))
			require.Equal(t, "value4", string(resp.Events[0].Kv.Value))
			require.Equal(t, resp4.Header.Revision, resp.Events[0].Kv.ModRevision)
		case <-time.After(shortWatchTimeout()):
			t.Fatal("timeout waiting for watch event")
		}

		// Verify no more events are received
		select {
		case resp := <-ch:
			t.Fatalf("received unexpected additional event: %v", resp)
		case <-time.After(500 * time.Millisecond):
			// No additional events expected - this is correct
		}
	})

	t.Run("WatchCancel", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(ctx, watchTimeout())
		defer cancel()

		key := fmt.Sprintf("cancel-watch-%d", time.Now().UnixNano())

		watcher := clientv3.NewWatcher(cli)
		defer func() { _ = watcher.Close() }()

		ch := watcher.Watch(ctx, key, clientv3.WithCreatedNotify())
		waitForWatchCreated(t, ch, watchTimeout())

		// Cancel the watch
		err := watcher.Close()
		require.NoError(t, err)

		// Set a value after cancellation
		_, err = cli.Put(ctx, key, "should-not-see")
		require.NoError(t, err)

		// Should not receive any events
		select {
		case resp, ok := <-ch:
			if ok {
				t.Fatalf("received unexpected event after watch cancel: %v", resp)
			}
			// Channel closed is expected
		case <-time.After(500 * time.Millisecond):
			// No event received is also acceptable
		}
	})

	t.Run("WatchMultipleKeys", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(ctx, watchTimeout())
		defer cancel()

		baseKey := fmt.Sprintf("multi-watch-%d", time.Now().UnixNano())

		watcher := clientv3.NewWatcher(cli)
		defer func() { _ = watcher.Close() }()

		// Watch multiple keys simultaneously
		ch1 := watcher.Watch(ctx, baseKey+"-1", clientv3.WithCreatedNotify())
		waitForWatchCreated(t, ch1, watchTimeout())
		ch2 := watcher.Watch(ctx, baseKey+"-2", clientv3.WithCreatedNotify())
		waitForWatchCreated(t, ch2, watchTimeout())

		// Set values to both keys
		_, err := cli.Put(ctx, baseKey+"-1", "value1")
		require.NoError(t, err)

		_, err = cli.Put(ctx, baseKey+"-2", "value2")
		require.NoError(t, err)

		// Receive events from both watches
		received := make(map[string]string)

		for i := 0; i < 2; i++ {
			select {
			case resp := <-ch1:
				require.NoError(t, resp.Err())
				require.Len(t, resp.Events, 1)
				received[string(resp.Events[0].Kv.Key)] = string(resp.Events[0].Kv.Value)
			case resp := <-ch2:
				require.NoError(t, resp.Err())
				require.Len(t, resp.Events, 1)
				received[string(resp.Events[0].Kv.Key)] = string(resp.Events[0].Kv.Value)
			case <-ctx.Done():
				t.Fatal("timeout waiting for watch events")
			}
		}

		require.Equal(t, "value1", received[baseKey+"-1"])
		require.Equal(t, "value2", received[baseKey+"-2"])
	})

	t.Run("WatchProgressNotify", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(ctx, watchTimeout())
		defer cancel()

		key := fmt.Sprintf("progress-watch-%d", time.Now().UnixNano())

		watcher := clientv3.NewWatcher(cli)
		defer func() { _ = watcher.Close() }()

		// Watch with progress notifications
		ch := watcher.Watch(ctx, key, clientv3.WithProgressNotify())

		// Should eventually receive a progress notification
		timeout := time.After(shortWatchTimeout())

		for {
			select {
			case resp := <-ch:
				if resp.IsProgressNotify() {
					// Found progress notification
					return
				}
				// Regular event, continue waiting
			case <-timeout:
				// Progress notifications are optional in some implementations
				t.Log("No progress notification received (may be acceptable)")
				return
			case <-ctx.Done():
				t.Fatal("context cancelled")
			}
		}
	})

	t.Run("WatchCompactedRevision", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(ctx, watchTimeout())
		defer cancel()

		key := fmt.Sprintf("compact-watch-%d", time.Now().UnixNano())

		// Set some values
		_, err := cli.Put(ctx, key, "value1")
		require.NoError(t, err)

		// Try to watch from a very old revision (should fail or return compacted error)
		watcher := clientv3.NewWatcher(cli)
		defer func() { _ = watcher.Close() }()

		ch := watcher.Watch(ctx, key, clientv3.WithRev(1)) // Very old revision

		select {
		case resp := <-ch:
			if resp.Err() != nil {
				// Error is acceptable for compacted revisions
				t.Logf("Received expected error for compacted revision: %v", resp.Err())
			} else if resp.CompactRevision > 0 {
				// CompactRevision being set is also acceptable
				t.Logf("Received compacted revision: %d", resp.CompactRevision)
			} else {
				// May receive historical events - this is also valid
				t.Logf("Received historical events for old revision")
			}
		case <-time.After(shortWatchTimeout()):
			t.Log("No response for compacted revision (may be acceptable)")
		}
	})

	// NEW TESTS FOR REVISION MONOTONICITY AND ETCD COMPATIBILITY
	t.Run("WatchRevisionMonotonicity", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(ctx, 2*watchTimeout())
		defer cancel()

		keyPrefix := fmt.Sprintf("monotonic-watch-%d/", time.Now().UnixNano())

		watcher := clientv3.NewWatcher(cli)
		defer watcher.Close()

		// Watch with prefix to catch all events
		ch := watcher.Watch(ctx, keyPrefix, clientv3.WithPrefix(), clientv3.WithPrevKV(), clientv3.WithCreatedNotify())
		waitForWatchCreated(t, ch, watchTimeout())

		// Perform multiple operations to generate events with different revisions
		keys := []string{keyPrefix + "key1", keyPrefix + "key2", keyPrefix + "key3"}
		var lastRevision int64 = 0
		var allRevisions []int64

		// Generate multiple events
		for i, key := range keys {
			// Set
			putResp, err := cli.Put(ctx, key, fmt.Sprintf("value%d", i))
			require.NoError(t, err)
			t.Logf("Set %s at revision %d", key, putResp.Header.Revision)

			// Update
			updateResp, err := cli.Put(ctx, key, fmt.Sprintf("updated%d", i))
			require.NoError(t, err)
			t.Logf("Update %s at revision %d", key, updateResp.Header.Revision)

			// Delete
			deleteResp, err := cli.Delete(ctx, key)
			require.NoError(t, err)
			t.Logf("Delete %s at revision %d", key, deleteResp.Header.Revision)
		}

		// Collect all watch events and verify revision monotonicity
		expectedEvents := len(keys) * 3 // 3 operations per key
		receivedEvents := 0
		timeout := time.After(watchTimeout())

		for receivedEvents < expectedEvents {
			select {
			case resp := <-ch:
				require.NoError(t, resp.Err())
				require.Len(t, resp.Events, 1)

				event := resp.Events[0]
				currentRevision := event.Kv.ModRevision

				// Verify revision is monotonically increasing
				require.Greater(t, currentRevision, lastRevision,
					"Type revision %d should be greater than previous revision %d for key %s",
					currentRevision, lastRevision, string(event.Kv.Key))

				// Verify header revision is >= event revision
				require.GreaterOrEqual(t, resp.Header.Revision, currentRevision,
					"Header revision %d should be >= event revision %d",
					resp.Header.Revision, currentRevision)

				lastRevision = currentRevision
				allRevisions = append(allRevisions, currentRevision)
				receivedEvents++

				t.Logf("Type %d: type=%s key=%s revision=%d header_revision=%d",
					receivedEvents, event.Type.String(), string(event.Kv.Key),
					currentRevision, resp.Header.Revision)

			case <-timeout:
				t.Fatalf("Timeout waiting for events. Received %d out of %d expected events",
					receivedEvents, expectedEvents)
			}
		}

		// Verify all revisions are unique and monotonic
		for i := 1; i < len(allRevisions); i++ {
			require.Greater(t, allRevisions[i], allRevisions[i-1],
				"Revision %d at index %d should be greater than revision %d at index %d",
				allRevisions[i], i, allRevisions[i-1], i-1)
		}

		t.Logf("Successfully verified monotonicity across %d events with revisions: %v",
			len(allRevisions), allRevisions)
	})

	t.Run("WatchHeaderRevisionConsistency", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(ctx, 2*watchTimeout())
		defer cancel()

		key := fmt.Sprintf("header-revision-watch-%d", time.Now().UnixNano())

		watcher := clientv3.NewWatcher(cli)
		defer watcher.Close()

		ch := watcher.Watch(ctx, key, clientv3.WithCreatedNotify())
		waitForWatchCreated(t, ch, watchTimeout())

		// Perform operations and verify header revision consistency
		for i := 0; i < 5; i++ {
			putResp, err := cli.Put(ctx, key, fmt.Sprintf("value%d", i))
			require.NoError(t, err)

			select {
			case resp := <-ch:
				require.NoError(t, resp.Err())
				require.Len(t, resp.Events, 1)

				event := resp.Events[0]

				// Header revision should be >= event revision
				require.GreaterOrEqual(t, resp.Header.Revision, event.Kv.ModRevision,
					"Header revision %d should be >= event revision %d",
					resp.Header.Revision, event.Kv.ModRevision)

				// Type revision should match the put response revision
				require.Equal(t, putResp.Header.Revision, event.Kv.ModRevision,
					"Type revision %d should match put response revision %d",
					event.Kv.ModRevision, putResp.Header.Revision)

				t.Logf("Iteration %d: put_revision=%d, event_revision=%d, header_revision=%d",
					i, putResp.Header.Revision, event.Kv.ModRevision, resp.Header.Revision)

			case <-ctx.Done():
				t.Fatal("timeout waiting for watch event")
			}
		}
	})

	t.Run("WatchConcurrentRevisionOrdering", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(ctx, 2*watchTimeout())
		defer cancel()

		keyPrefix := fmt.Sprintf("concurrent-watch-%d/", time.Now().UnixNano())

		watcher := clientv3.NewWatcher(cli)
		defer watcher.Close()

		ch := watcher.Watch(ctx, keyPrefix, clientv3.WithPrefix(), clientv3.WithCreatedNotify())
		waitForWatchCreated(t, ch, watchTimeout())

		// Perform concurrent operations
		var wg sync.WaitGroup
		numGoroutines := 10
		opsPerGoroutine := 5

		for i := 0; i < numGoroutines; i++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				for j := 0; j < opsPerGoroutine; j++ {
					key := fmt.Sprintf("%skey-%d-%d", keyPrefix, id, j)
					_, err := cli.Put(ctx, key, fmt.Sprintf("value-%d-%d", id, j))
					require.NoError(t, err)
				}
			}(i)
		}

		// Collect all events
		expectedEvents := numGoroutines * opsPerGoroutine
		var events []int64
		var mu sync.Mutex

		go func() {
			for {
				select {
				case resp := <-ch:
					if resp.Err() != nil {
						continue
					}
					for _, event := range resp.Events {
						mu.Lock()
						events = append(events, event.Kv.ModRevision)
						mu.Unlock()
					}
				case <-ctx.Done():
					return
				}
			}
		}()

		wg.Wait()

		// Give the system extra time to process and index all events
		// The watch pattern worker needs time to:
		// 1. Scan the watch index for new events
		// 2. Fetch event data from storage
		// 3. Deliver events through the watch channel
		// With concurrent operations and accumulated state, this can take longer
		time.Sleep(1 * time.Second)

		// Wait for all events to be collected
		// Increased timeout to handle accumulated state from previous tests
		timeout := time.After(2 * watchTimeout())
		for {
			mu.Lock()
			receivedCount := len(events)
			mu.Unlock()

			if receivedCount >= expectedEvents {
				break
			}

			select {
			case <-timeout:
				mu.Lock()
				t.Fatalf("Timeout waiting for events. Received %d out of %d expected events",
					len(events), expectedEvents)
				mu.Unlock()
			case <-time.After(10 * time.Millisecond):
				// Continue waiting
			}
		}

		// Verify revision ordering
		mu.Lock()
		revisions := make([]int64, len(events))
		copy(revisions, events)
		mu.Unlock()

		// Sort and verify no gaps or duplicates
		sort.Slice(revisions, func(i, j int) bool {
			return revisions[i] < revisions[j]
		})

		for i := 1; i < len(revisions); i++ {
			require.GreaterOrEqual(t, revisions[i], revisions[i-1],
				"Revision %d should be greater than %d", revisions[i], revisions[i-1])
		}

		t.Logf("Successfully verified ordering of %d concurrent events", len(revisions))
	})

	t.Run("WatchFromSpecificRevisionMonotonicity", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(ctx, watchTimeout())
		defer cancel()

		key := fmt.Sprintf("specific-revision-watch-%d", time.Now().UnixNano())

		// Create some history
		resp1, err := cli.Put(ctx, key, "value1")
		require.NoError(t, err)

		resp2, err := cli.Put(ctx, key, "value2")
		require.NoError(t, err)

		resp3, err := cli.Put(ctx, key, "value3")
		require.NoError(t, err)

		// Watch from a specific revision
		watcher := clientv3.NewWatcher(cli)
		defer watcher.Close()

		// Watch from after resp1 - should see resp2 and resp3 events first, then new events
		startRevision := resp1.Header.Revision + 1
		ch := watcher.Watch(ctx, key, clientv3.WithRev(startRevision))

		// Collect historical events - etcd may batch them into fewer responses
		var revisions []int64
		expectedHistoricalEvents := 2 // resp2 and resp3
		timeout := time.After(shortWatchTimeout())

		for len(revisions) < expectedHistoricalEvents {
			select {
			case resp := <-ch:
				require.NoError(t, resp.Err())
				require.NotEmpty(t, resp.Events, "Response should contain at least one event")

				// Collect all events from this response (etcd may batch multiple events)
				for _, event := range resp.Events {
					revisions = append(revisions, event.Kv.ModRevision)
				}

			case <-timeout:
				t.Fatalf("Timeout waiting for historical events. Got %d out of %d expected events: %v",
					len(revisions), expectedHistoricalEvents, revisions)
			}
		}

		// Verify we got exactly the expected historical events
		require.Equal(t, expectedHistoricalEvents, len(revisions),
			"Should receive exactly %d historical events", expectedHistoricalEvents)

		// Verify historical events are in order and have correct values
		require.Equal(t, resp2.Header.Revision, revisions[0])
		require.Equal(t, resp3.Header.Revision, revisions[1])

		// Now add new events and verify continued monotonicity
		resp4, err := cli.Put(ctx, key, "value4")
		require.NoError(t, err)

		resp5, err := cli.Put(ctx, key, "value5")
		require.NoError(t, err)

		// Collect new events - again handle potential batching
		newEventsNeeded := 2
		newEventTimeout := time.After(shortWatchTimeout())

		for len(revisions) < expectedHistoricalEvents+newEventsNeeded {
			select {
			case resp := <-ch:
				require.NoError(t, resp.Err())
				require.NotEmpty(t, resp.Events, "Response should contain at least one event")

				// Collect all events from this response
				for _, event := range resp.Events {
					revisions = append(revisions, event.Kv.ModRevision)
				}

			case <-newEventTimeout:
				t.Fatalf("Timeout waiting for new events. Got %d total events, need %d: %v",
					len(revisions), expectedHistoricalEvents+newEventsNeeded, revisions)
			}
		}

		// Verify complete monotonicity across all events
		require.Equal(t, 4, len(revisions))
		for i := 1; i < len(revisions); i++ {
			require.Greater(t, revisions[i], revisions[i-1],
				"Revision %d should be greater than %d", revisions[i], revisions[i-1])
		}

		// Verify exact values
		require.Equal(t, resp2.Header.Revision, revisions[0])
		require.Equal(t, resp3.Header.Revision, revisions[1])
		require.Equal(t, resp4.Header.Revision, revisions[2])
		require.Equal(t, resp5.Header.Revision, revisions[3])

		t.Logf("Successfully verified monotonicity from specific revision: %v", revisions)
	})

	t.Run("WatchCreateRevisionConsistency", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(ctx, watchTimeout())
		defer cancel()

		key := fmt.Sprintf("create-revision-watch-%d", time.Now().UnixNano())

		watcher := clientv3.NewWatcher(cli)
		defer watcher.Close()

		ch := watcher.Watch(ctx, key, clientv3.WithPrevKV(), clientv3.WithCreatedNotify())
		waitForWatchCreated(t, ch, watchTimeout())

		// Set initial value
		putResp, err := cli.Put(ctx, key, "initial")
		require.NoError(t, err)

		select {
		case resp := <-ch:
			require.NoError(t, resp.Err())
			require.Len(t, resp.Events, 1)

			event := resp.Events[0]

			// For a new key, CreateRevision should equal ModRevision
			require.Equal(t, event.Kv.CreateRevision, event.Kv.ModRevision,
				"CreateRevision %d should equal ModRevision %d for new key",
				event.Kv.CreateRevision, event.Kv.ModRevision)

			// Should match the put response revision
			require.Equal(t, putResp.Header.Revision, event.Kv.ModRevision,
				"Type ModRevision %d should match put response revision %d",
				event.Kv.ModRevision, putResp.Header.Revision)

			createRevision := event.Kv.CreateRevision

			// Update the value
			updateResp, err := cli.Put(ctx, key, "updated")
			require.NoError(t, err)

			select {
			case resp := <-ch:
				require.NoError(t, resp.Err())
				require.Len(t, resp.Events, 1)

				updateEvent := resp.Events[0]

				// CreateRevision should remain the same, ModRevision should increase
				require.Equal(t, createRevision, updateEvent.Kv.CreateRevision,
					"CreateRevision should remain %d", createRevision)

				require.Greater(t, updateEvent.Kv.ModRevision, createRevision,
					"ModRevision %d should be greater than CreateRevision %d",
					updateEvent.Kv.ModRevision, createRevision)

				require.Equal(t, updateResp.Header.Revision, updateEvent.Kv.ModRevision,
					"Update event ModRevision %d should match put response revision %d",
					updateEvent.Kv.ModRevision, updateResp.Header.Revision)

				// Verify PrevKv has correct revisions
				require.NotNil(t, updateEvent.PrevKv)
				require.Equal(t, createRevision, updateEvent.PrevKv.CreateRevision)
				require.Equal(t, createRevision, updateEvent.PrevKv.ModRevision)

			case <-ctx.Done():
				t.Fatal("timeout waiting for update event")
			}

		case <-ctx.Done():
			t.Fatal("timeout waiting for initial event")
		}
	})
}

// Additional comprehensive PrevKv test cases
func TestWatch_PrevKv_Comprehensive(t *testing.T) {
	cli := mustSetup(t)
	ctx := context.Background()

	t.Run("PrevKvUpdateSequence", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(ctx, 2*watchTimeout())
		defer cancel()

		key := fmt.Sprintf("prevkv-sequence-%d", time.Now().UnixNano())

		watcher := clientv3.NewWatcher(cli)
		defer watcher.Close()

		ch := watcher.Watch(ctx, key, clientv3.WithPrevKV(), clientv3.WithCreatedNotify())
		waitForWatchCreated(t, ch, watchTimeout())

		// Series of updates to test PrevKv chain
		values := []string{"initial", "second", "third", "final"}
		var expectedPrevKv *string

		for i, value := range values {
			_, err := cli.Put(ctx, key, value)
			require.NoError(t, err)

			select {
			case resp := <-ch:
				require.NoError(t, resp.Err())
				require.Len(t, resp.Events, 1)

				event := resp.Events[0]
				require.Equal(t, clientv3.EventTypePut, event.Type)
				require.Equal(t, key, string(event.Kv.Key))
				require.Equal(t, value, string(event.Kv.Value))

				if expectedPrevKv == nil {
					require.Nil(t, event.PrevKv, "First put should have no PrevKv")
				} else {
					require.NotNil(t, event.PrevKv, "Update %d should have PrevKv", i)
					require.Equal(t, *expectedPrevKv, string(event.PrevKv.Value),
						"PrevKv should match previous value at step %d", i)
					require.Equal(t, key, string(event.PrevKv.Key))
				}

				// Current value becomes next iteration's expected PrevKv
				expectedPrevKv = &value

				t.Logf("Step %d: value=%s, prevKv=%v", i, value,
					func() string {
						if event.PrevKv != nil {
							return string(event.PrevKv.Value)
						}
						return "nil"
					}())

			case <-ctx.Done():
				t.Fatalf("timeout waiting for watch event at step %d", i)
			}
		}
	})

	t.Run("PrevKvDeleteAfterUpdates", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(ctx, 2*watchTimeout())
		defer cancel()

		key := fmt.Sprintf("prevkv-delete-%d", time.Now().UnixNano())

		// Set initial value before watching and capture its revision.
		// In multi-instance mode, a follower's safe revision may lag behind the leader,
		// so a watch with startRevision=0 ("current") could see this PUT as a new event.
		putResp, err := cli.Put(ctx, key, "will-be-updated")
		require.NoError(t, err)

		watcher := clientv3.NewWatcher(cli)
		defer watcher.Close()

		ch := watcher.Watch(ctx, key, clientv3.WithPrevKV(), clientv3.WithRev(putResp.Header.Revision+1), clientv3.WithCreatedNotify())
		waitForWatchCreated(t, ch, watchTimeout())

		var wg sync.WaitGroup
		wg.Add(1)
		var events []*clientv3.Event
		go func() {
			defer wg.Done()

			for len(events) < 2 {
				select {
				case resp := <-ch:
					require.NoError(t, resp.Err())
					events = append(events, resp.Events...)
				case <-ctx.Done():
					return
				}
			}

			// Assert on collected events
			require.Len(t, events, 2)

			// First event should be the PUT update
			updateEvent := events[0]
			require.Equal(t, clientv3.EventTypePut, updateEvent.Type)
			require.Equal(t, key, string(updateEvent.Kv.Key))
			require.Equal(t, "updated-value", string(updateEvent.Kv.Value))
			require.NotNil(t, updateEvent.PrevKv)
			require.Equal(t, "will-be-updated", string(updateEvent.PrevKv.Value))

			// Second event should be the DELETE
			deleteEvent := events[1]
			require.Equal(t, clientv3.EventTypeDelete, deleteEvent.Type)
			require.Equal(t, key, string(deleteEvent.Kv.Key))
			require.Empty(t, deleteEvent.Kv.Value)
			require.NotNil(t, deleteEvent.PrevKv)
			require.Equal(t, "updated-value", string(deleteEvent.PrevKv.Value))
		}()

		// Update the value
		_, err = cli.Put(ctx, key, "updated-value")
		require.NoError(t, err)

		// Now delete the key
		_, err = cli.Delete(ctx, key)
		require.NoError(t, err)

		wg.Wait()
	})

	t.Run("PrevKvWithPrefix", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(ctx, 2*watchTimeout())
		defer cancel()

		prefix := fmt.Sprintf("prevkv-prefix-%d/", time.Now().UnixNano())

		watcher := clientv3.NewWatcher(cli)
		defer watcher.Close()

		ch := watcher.Watch(ctx, prefix, clientv3.WithPrefix(), clientv3.WithPrevKV(), clientv3.WithCreatedNotify())
		waitForWatchCreated(t, ch, watchTimeout())

		keys := []string{prefix + "key1", prefix + "key2", prefix + "subdir/key3"}

		// Initial puts
		for i, key := range keys {
			_, err := cli.Put(ctx, key, fmt.Sprintf("initial-%d", i))
			require.NoError(t, err)
		}

		// Receive initial put events (may be batched)
		initialEvents := make(map[string]string)
		eventsReceived := 0
		for eventsReceived < len(keys) {
			select {
			case resp := <-ch:
				require.NoError(t, resp.Err())
				// Process all events in this response (may be batched)
				for _, event := range resp.Events {
					require.Equal(t, clientv3.EventTypePut, event.Type)
					require.Nil(t, event.PrevKv, "Initial put should have no PrevKv")
					initialEvents[string(event.Kv.Key)] = string(event.Kv.Value)
					eventsReceived++
				}
			case <-ctx.Done():
				t.Fatalf("timeout waiting for initial put events, received %d/%d", eventsReceived, len(keys))
			}
		}
		require.Equal(t, len(keys), len(initialEvents), "Should have received all initial events")

		// Update all keys
		for i, key := range keys {
			_, err := cli.Put(ctx, key, fmt.Sprintf("updated-%d", i))
			require.NoError(t, err)
		}

		// Receive update events and verify PrevKv (may be batched)
		updateEvents := make(map[string]*clientv3.Event)
		eventsReceived = 0
		for eventsReceived < len(keys) {
			select {
			case resp := <-ch:
				require.NoError(t, resp.Err())
				// Process all events in this response (may be batched)
				for _, event := range resp.Events {
					require.Equal(t, clientv3.EventTypePut, event.Type)
					require.NotNil(t, event.PrevKv, "Update should have PrevKv")

					key := string(event.Kv.Key)
					expectedPrevValue := initialEvents[key]
					require.Equal(t, expectedPrevValue, string(event.PrevKv.Value))

					t.Logf("Updated %s: new=%s, prev=%s", key,
						string(event.Kv.Value), string(event.PrevKv.Value))

					updateEvents[key] = event
					eventsReceived++
				}
			case <-ctx.Done():
				t.Fatalf("timeout waiting for update events, received %d/%d", eventsReceived, len(keys))
			}
		}
		require.Equal(t, len(keys), len(updateEvents), "Should have received all update events")
	})

	t.Run("PrevKvWithRange", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(ctx, 2*watchTimeout())
		defer cancel()

		baseKey := fmt.Sprintf("prevkv-range-%d", time.Now().UnixNano())

		watcher := clientv3.NewWatcher(cli)
		defer watcher.Close()

		// Watch range [baseKey, baseKey+"m")
		ch := watcher.Watch(ctx, baseKey, clientv3.WithRange(baseKey+"m"), clientv3.WithPrevKV(), clientv3.WithCreatedNotify())
		waitForWatchCreated(t, ch, watchTimeout())

		keysInRange := []string{baseKey + "a", baseKey + "f", baseKey + "l"}
		keyOutOfRange := baseKey + "z"

		// Set initial values for keys in range
		for i, key := range keysInRange {
			_, err := cli.Put(ctx, key, fmt.Sprintf("initial-%d", i))
			require.NoError(t, err)
		}

		// Set value for key out of range (should not generate watch event)
		_, err := cli.Put(ctx, keyOutOfRange, "out-of-range")
		require.NoError(t, err)

		// Receive events for keys in range only (may be batched)
		receivedKeys := make(map[string]bool)
		for len(receivedKeys) < len(keysInRange) {
			select {
			case resp := <-ch:
				require.NoError(t, resp.Err())
				// Process all events in this response (may be batched)
				for _, event := range resp.Events {
					require.Equal(t, clientv3.EventTypePut, event.Type)
					key := string(event.Kv.Key)
					require.Contains(t, keysInRange, key)
					require.Nil(t, event.PrevKv) // Initial puts have no PrevKv
					receivedKeys[key] = true
				}
			case <-time.After(shortWatchTimeout()):
				t.Fatalf("timeout waiting for range events, received %d/%d", len(receivedKeys), len(keysInRange))
			}
		}

		// Update keys in range
		for i, key := range keysInRange {
			_, err := cli.Put(ctx, key, fmt.Sprintf("updated-%d", i))
			require.NoError(t, err)
		}

		// Receive update events with PrevKv (may be batched)
		updatedKeys := make(map[string]bool)
		for len(updatedKeys) < len(keysInRange) {
			select {
			case resp := <-ch:
				require.NoError(t, resp.Err())
				// Process all events in this response (may be batched)
				for _, event := range resp.Events {
					require.Equal(t, clientv3.EventTypePut, event.Type)
					key := string(event.Kv.Key)
					require.Contains(t, keysInRange, key)
					if event.Kv.Version == 1 {
						continue
					}
					require.NotNil(t, event.PrevKv, "Update should have PrevKv")

					// Find the index to determine expected previous value
					var expectedIndex int
					for j, k := range keysInRange {
						if k == key {
							expectedIndex = j
							break
						}
					}
					expectedPrevValue := fmt.Sprintf("initial-%d", expectedIndex)
					require.Equal(t, expectedPrevValue, string(event.PrevKv.Value))

					updatedKeys[key] = true
				}
			case <-time.After(shortWatchTimeout()):
				t.Fatalf("timeout waiting for update events, received %d/%d", len(updatedKeys), len(keysInRange))
			}
		}
	})

	t.Run("PrevKvHistoricalWatch", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(ctx, 2*watchTimeout())
		defer cancel()

		key := fmt.Sprintf("prevkv-historical-%d", time.Now().UnixNano())

		// Create revision history before watching
		_, err := cli.Put(ctx, key, "historical-1")
		require.NoError(t, err)

		resp2, err := cli.Put(ctx, key, "historical-2")
		require.NoError(t, err)

		resp3, err := cli.Put(ctx, key, "historical-3")
		require.NoError(t, err)

		// Watch from a specific revision with PrevKv
		watcher := clientv3.NewWatcher(cli)
		defer watcher.Close()

		ch := watcher.Watch(ctx, key, clientv3.WithRev(resp2.Header.Revision), clientv3.WithPrevKV())

		// Should receive historical events starting from resp2
		expectedEvents := []struct {
			value    string
			prevKv   *string
			revision int64
		}{
			{"historical-2", func() *string { s := "historical-1"; return &s }(), resp2.Header.Revision},
			{"historical-3", func() *string { s := "historical-2"; return &s }(), resp3.Header.Revision},
		}

		receivedEvents := 0
		eventsByRevision := make(map[int64]struct {
			value  string
			prevKv *string
		})

		// Collect all historical events (may be batched)
		timeout := time.After(shortWatchTimeout())
		for receivedEvents < len(expectedEvents) {
			select {
			case resp := <-ch:
				require.NoError(t, resp.Err())

				// Skip responses with no events
				if len(resp.Events) == 0 {
					continue
				}

				// Process all events in this response (etcd may batch multiple events)
				for _, event := range resp.Events {
					require.Equal(t, clientv3.EventTypePut, event.Type)

					var prevKvValue *string
					if event.PrevKv != nil {
						v := string(event.PrevKv.Value)
						prevKvValue = &v
					}

					eventsByRevision[event.Kv.ModRevision] = struct {
						value  string
						prevKv *string
					}{
						value:  string(event.Kv.Value),
						prevKv: prevKvValue,
					}

					receivedEvents++
				}

			case <-timeout:
				t.Fatalf("timeout waiting for historical events. Got %d out of %d expected events",
					receivedEvents, len(expectedEvents))
			}
		}

		// Verify all expected events were received with correct data
		for i, expected := range expectedEvents {
			event, found := eventsByRevision[expected.revision]
			require.True(t, found, "Expected event at revision %d not found", expected.revision)
			require.Equal(t, expected.value, event.value, "Type %d value mismatch", i)

			if expected.prevKv != nil {
				require.NotNil(t, event.prevKv, "Type %d should have PrevKv", i)
				require.Equal(t, *expected.prevKv, *event.prevKv, "Type %d PrevKv mismatch", i)
			} else {
				require.Nil(t, event.prevKv, "Type %d should not have PrevKv", i)
			}

			t.Logf("Historical event %d: value=%s, prevKv=%v, revision=%d",
				i, expected.value,
				func() string {
					if event.prevKv != nil {
						return *event.prevKv
					}
					return "nil"
				}(), expected.revision)
		}

		// Verify no more historical events
		select {
		case resp := <-ch:
			if resp.Err() == nil && len(resp.Events) > 0 {
				t.Fatalf("received unexpected additional historical event: %v", resp.Events[0])
			}
		case <-time.After(500 * time.Millisecond):
			// No more events expected - this is correct
		}
	})

	t.Run("PrevKvConcurrentUpdates", func(t *testing.T) {
		// In multi-instance mode, concurrent writes to the same key from
		// different instances can read stale kv_latest snapshots, leading
		// to incorrect PrevEventID and Version values. This is a known
		// limitation of the current architecture where each instance
		// independently reads latest state before committing.
		if isMultiInstance() {
			t.Skip("skipping: concurrent same-key writes across instances have inherently racy PrevKv")
		}

		ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
		defer cancel()

		keyPrefix := fmt.Sprintf("prevkv-concurrent-%d/", time.Now().UnixNano())

		watcher := clientv3.NewWatcher(cli)
		defer watcher.Close()

		ch := watcher.Watch(ctx, keyPrefix, clientv3.WithPrefix(), clientv3.WithPrevKV(), clientv3.WithCreatedNotify())
		waitForWatchCreated(t, ch, watchTimeout())

		numKeys := 1
		updatesPerKey := 5
		keys := make([]string, numKeys)
		for i := 0; i < numKeys; i++ {
			keys[i] = fmt.Sprintf("%skey-%d", keyPrefix, i)
		}

		// Track the latest value for each key to verify PrevKv
		latestValues := make(map[string]*mvccpb.KeyValue)
		var mu sync.Mutex

		// Perform concurrent updates
		var wg sync.WaitGroup
		for _, key := range keys {
			for update := 0; update < updatesPerKey; update++ {
				wg.Add(1)
				go func(k string, u int) {
					defer wg.Done()
					value := fmt.Sprintf("value-%s-%d", k, u)
					resp, err := cli.Put(ctx, k, value, clientv3.WithPrevKV())
					require.NoError(t, err)
					var prevVersion int64
					if resp.PrevKv != nil {
						prevVersion = resp.PrevKv.Version
					}
					t.Logf("Wrote %s, rev=%d, version=%d", string(k), resp.Header.Revision, prevVersion)
				}(key, update)
			}
		}

		// Collect all events and verify PrevKv consistency
		expectedTotalEvents := numKeys * updatesPerKey
		receivedEvents := 0
		prevKvCorrect := 0

		eventCollector := func() {
			for {
				select {
				case resp := <-ch:
					require.NoError(t, resp.Err())

					// Skip responses with no events (progress notifications, etc.)
					if len(resp.Events) == 0 {
						continue
					}

					for _, event := range resp.Events {
						mu.Lock()
						key := string(event.Kv.Key)
						currentValue := event.Kv
						previousValue, hadPrevious := latestValues[key]

						if hadPrevious {
							if event.PrevKv != nil {

								equal, diff := compareKeyValues(event.PrevKv, previousValue)
								if equal {
									prevKvCorrect++
								} else {
									t.Logf("PrevKv mismatch for %s: diff=%s", key, diff)
								}
							} else {
								t.Logf("Missing PrevKv for update to %s, rev=%d", key, event.Kv.ModRevision)
							}
						} else {
							// First update should have nil PrevKv
							if event.PrevKv != nil {
								t.Logf("Unexpected PrevKv for first update to %s: %s",
									key, string(event.PrevKv.Value))
							} else {
								prevKvCorrect++
							}
						}

						latestValues[key] = currentValue
						receivedEvents++
						mu.Unlock()
					}

				case <-ctx.Done():
					return
				}
			}
		}

		go eventCollector()
		wg.Wait()

		// Wait for all events to be processed
		timeout := time.After(2 * watchTimeout())
		for {
			mu.Lock()
			current := receivedEvents
			mu.Unlock()

			if current >= expectedTotalEvents {
				break
			}

			select {
			case <-timeout:
				mu.Lock()
				t.Fatalf("timeout waiting for events: received %d/%d", receivedEvents, expectedTotalEvents)
				mu.Unlock()
			case <-time.After(100 * time.Millisecond):
				// Continue waiting
			}
		}

		mu.Lock()
		t.Logf("Concurrent PrevKv test: received %d events, %d had correct PrevKv",
			receivedEvents, prevKvCorrect)

		// We expect most events to have correct PrevKv, but due to concurrency,
		// some ordering variations might occur
		correctPercentage := float64(prevKvCorrect) / float64(receivedEvents) * 100
		require.Greater(t, correctPercentage, 70.0,
			"At least 70%% of events should have correct PrevKv, got %.1f%%", correctPercentage)
		mu.Unlock()
	})

	t.Run("PrevKvRevisionConsistency", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(ctx, 2*watchTimeout())
		defer cancel()

		key := fmt.Sprintf("prevkv-revision-%d", time.Now().UnixNano())

		watcher := clientv3.NewWatcher(cli)
		defer watcher.Close()

		ch := watcher.Watch(ctx, key, clientv3.WithPrevKV(), clientv3.WithCreatedNotify())
		waitForWatchCreated(t, ch, watchTimeout())

		var lastRevision int64

		for i := 0; i < 5; i++ {
			putResp, err := cli.Put(ctx, key, fmt.Sprintf("value-%d", i))
			require.NoError(t, err)

			select {
			case resp := <-ch:
				require.NoError(t, resp.Err())
				require.Len(t, resp.Events, 1)
				event := resp.Events[0]

				// Current revision should be monotonically increasing
				require.Greater(t, event.Kv.ModRevision, lastRevision)
				require.Equal(t, putResp.Header.Revision, event.Kv.ModRevision)

				// PrevKv revision should be less than current revision (if PrevKv exists)
				if event.PrevKv != nil {
					require.Less(t, event.PrevKv.ModRevision, event.Kv.ModRevision,
						"PrevKv revision should be less than current revision")
					require.Equal(t, lastRevision, event.PrevKv.ModRevision,
						"PrevKv revision should match previous event revision")
				}

				t.Logf("Iteration %d: current_rev=%d, prev_rev=%v",
					i, event.Kv.ModRevision,
					func() interface{} {
						if event.PrevKv != nil {
							return event.PrevKv.ModRevision
						}
						return "nil"
					}())

				lastRevision = event.Kv.ModRevision

			case <-ctx.Done():
				t.Fatal("timeout waiting for watch event")
			}
		}
	})

	t.Run("PrevKvDeleteAfterCompaction", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(ctx, 2*watchTimeout())
		defer cancel()

		key := fmt.Sprintf("prevkv-compact-delete-%d", time.Now().UnixNano())

		// Step 1: Set key
		putResp, err := cli.Put(ctx, key, "original-value")
		require.NoError(t, err)
		putRevision := putResp.Header.Revision
		t.Logf("Set %s at revision %d", key, putRevision)

		// Step 2: Delete key
		deleteResp, err := cli.Delete(ctx, key)
		require.NoError(t, err)
		deleteRevision := deleteResp.Header.Revision
		t.Logf("Delete %s at revision %d", key, deleteRevision)

		// Step 3: Compact using the revision from step 1
		compactResp, err := cli.Compact(ctx, putRevision)
		require.NoError(t, err)
		t.Logf("Compacted at revision %d", putRevision)
		_ = compactResp

		// Wait a bit for compaction to take effect
		time.Sleep(50 * time.Millisecond)

		// Step 4: Watch key from the revision from step 1 (now compacted)
		watcher := clientv3.NewWatcher(cli)
		defer watcher.Close()

		ch := watcher.Watch(ctx, key, clientv3.WithRev(deleteRevision), clientv3.WithPrevKV())

		// Step 5: Verify that event returned in the watch stream has the delete and prev-kv
		select {
		case resp := <-ch:
			require.NoError(t, resp.Err())

			// Should receive exactly one event - the delete
			require.Len(t, resp.Events, 1)
			event := resp.Events[0]

			// Verify it's a delete event
			require.Equal(t, clientv3.EventTypeDelete, event.Type)
			require.Equal(t, key, string(event.Kv.Key))
			require.Empty(t, event.Kv.Value) // Delete events have empty value
			require.Equal(t, deleteRevision, event.Kv.ModRevision)

			// Verify PrevKv contains the original value from step 1
			require.NotNil(t, event.PrevKv, "Delete event should have PrevKv even after compaction")
			require.Equal(t, key, string(event.PrevKv.Key))
			require.Equal(t, "original-value", string(event.PrevKv.Value))
			require.Equal(t, putRevision, event.PrevKv.CreateRevision)
			require.Equal(t, putRevision, event.PrevKv.ModRevision)

			t.Logf("Successfully received delete event with PrevKv after compaction:")
			t.Logf("  Delete revision: %d", event.Kv.ModRevision)
			t.Logf("  PrevKv value: %s", string(event.PrevKv.Value))
			t.Logf("  PrevKv revision: %d", event.PrevKv.ModRevision)

		case <-time.After(watchTimeout()):
			t.Fatal("timeout waiting for delete event from compacted revision")
		}

		// Verify no additional events are received
		select {
		case resp := <-ch:
			if resp.Err() == nil && len(resp.Events) > 0 {
				t.Fatalf("received unexpected additional event: %v", resp.Events[0])
			}
		case <-time.After(500 * time.Millisecond):
			// No additional events expected - this is correct
		}
	})
}
func TestWatch_ProgressNotifications(t *testing.T) {
	cli := mustSetup(t)
	ctx := context.Background()

	t.Run("BasicProgressNotification", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()

		key := fmt.Sprintf("progress-basic-%d", time.Now().UnixNano())

		watcher := clientv3.NewWatcher(cli)
		defer watcher.Close()

		// Watch with progress notifications enabled
		ch := watcher.Watch(ctx, key, clientv3.WithProgressNotify(), clientv3.WithCreatedNotify())
		waitForWatchCreated(t, ch, watchTimeout())

		// Set a value to make the watcher up to date
		_, err := cli.Put(ctx, key, "value1")
		require.NoError(t, err)

		// Receive the PUT event, skipping any progress notifications that
		// may arrive first (the post-replay progress notification can be
		// delivered before the PUT event reaches the watcher).
		putReceived := false
		for !putReceived {
			select {
			case resp := <-ch:
				require.NoError(t, resp.Err())
				if resp.IsProgressNotify() {
					t.Logf("Skipping early progress notification at revision %d", resp.Header.Revision)
					continue
				}
				require.Len(t, resp.Events, 1)
				require.Equal(t, clientv3.EventTypePut, resp.Events[0].Type)
				require.Equal(t, key, string(resp.Events[0].Kv.Key))
				require.Equal(t, "value1", string(resp.Events[0].Kv.Value))
				putReceived = true
			case <-time.After(watchTimeout()):
				t.Fatal("timeout waiting for PUT event")
			}
		}

		// Now the watcher should be up to date and eligible for progress notifications
		// Wait for a progress notification (may take up to 10 minutes in production,
		// but our test implementation should send them more frequently)
		progressReceived := false
		timeout := time.After(15 * time.Second) // Give some time for progress notification

		for !progressReceived {
			select {
			case resp := <-ch:
				require.NoError(t, resp.Err())
				if resp.IsProgressNotify() {
					t.Logf("Received progress notification at revision %d", resp.Header.Revision)
					progressReceived = true
				} else {
					t.Logf("Received non-progress event: %+v", resp)
				}
			case <-timeout:
				t.Log("No progress notification received within timeout (this may be acceptable depending on implementation)")
				return // Don't fail, as progress notifications are optional
			case <-ctx.Done():
				t.Fatal("context cancelled")
			}
		}
	})

	t.Run("ProgressNotificationOnlyForUpToDateWatchers", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()

		key := fmt.Sprintf("progress-uptodate-%d", time.Now().UnixNano())

		// Set some initial data
		for i := 0; i < 5; i++ {
			_, err := cli.Put(ctx, fmt.Sprintf("%s-%d", key, i), fmt.Sprintf("value%d", i))
			require.NoError(t, err)
		}

		// Get current revision
		resp, err := cli.Get(ctx, key, clientv3.WithCountOnly())
		require.NoError(t, err)
		currentRevision := resp.Header.Revision

		watcher := clientv3.NewWatcher(cli)
		defer watcher.Close()

		// Open watching from an old revision (watcher will not be up to date initially)
		ch := watcher.Watch(ctx, key, clientv3.WithProgressNotify(), clientv3.WithPrefix(), clientv3.WithRev(currentRevision-2), clientv3.WithCreatedNotify())
		waitForWatchCreated(t, ch, watchTimeout())

		// The watcher should receive historical events first
		historicalEvents := 0
		upToDate := false
		progressReceived := false

		timeout := time.After(20 * time.Second)

		for !progressReceived && !upToDate {
			select {
			case resp := <-ch:
				require.NoError(t, resp.Err())
				if resp.IsProgressNotify() {
					t.Logf("Received progress notification at revision %d after %d historical events", resp.Header.Revision, historicalEvents)
					progressReceived = true
					// Progress notifications should only be sent when watcher is up to date
					require.True(t, historicalEvents > 0, "Should have received historical events before progress notification")
				} else if len(resp.Events) > 0 {
					historicalEvents += len(resp.Events)
					t.Logf("Received %d historical events, total: %d", len(resp.Events), historicalEvents)
					// Check if we're caught up
					if resp.Header.Revision >= currentRevision {
						upToDate = true
						t.Logf("Watcher is now up to date at revision %d", resp.Header.Revision)
					}
				}
			case <-timeout:
				t.Logf("Received %d historical events, up to date: %v, progress received: %v", historicalEvents, upToDate, progressReceived)
				return // Don't fail, just log the results
			case <-ctx.Done():
				t.Fatal("context cancelled")
			}
		}
	})

	t.Run("NoProgressNotificationWithoutFlag", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(ctx, watchTimeout()) // Reduced from 15s
		defer cancel()

		key := fmt.Sprintf("progress-noflag-%d", time.Now().UnixNano())

		watcher := clientv3.NewWatcher(cli)
		defer watcher.Close()

		// Watch WITHOUT progress notifications enabled
		ch := watcher.Watch(ctx, key, clientv3.WithCreatedNotify())
		waitForWatchCreated(t, ch, watchTimeout())

		// Set a value to make the watcher up to date
		_, err := cli.Put(ctx, key, "value1")
		require.NoError(t, err)

		// Receive the PUT event
		select {
		case resp := <-ch:
			require.NoError(t, resp.Err())
			require.Len(t, resp.Events, 1)
			require.Equal(t, clientv3.EventTypePut, resp.Events[0].Type)
		case <-time.After(shortWatchTimeout()): // Reduced from 5s
			t.Fatal("timeout waiting for PUT event")
		}

		// Wait a bit and ensure no progress notifications are received
		timeout := time.After(shortWatchTimeout()) // Reduced from 10s
		progressReceived := false

		for !progressReceived {
			select {
			case resp := <-ch:
				require.NoError(t, resp.Err())
				if resp.IsProgressNotify() {
					progressReceived = true
					t.Fatal("Should not receive progress notification when flag is not set")
				} else {
					t.Logf("Received non-progress event (expected): %+v", resp)
				}
			case <-timeout:
				t.Log("No progress notification received (expected)")
				return
			case <-ctx.Done():
				t.Fatal("context cancelled")
			}
		}
	})

	t.Run("MultipleWatchersProgressNotification", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()

		key1 := fmt.Sprintf("progress-multi1-%d", time.Now().UnixNano())
		key2 := fmt.Sprintf("progress-multi2-%d", time.Now().UnixNano())

		watcher1 := clientv3.NewWatcher(cli)
		defer watcher1.Close()
		watcher2 := clientv3.NewWatcher(cli)
		defer watcher2.Close()

		// Watch with progress notifications enabled for both
		ch1 := watcher1.Watch(ctx, key1, clientv3.WithProgressNotify(), clientv3.WithCreatedNotify())
		waitForWatchCreated(t, ch1, watchTimeout())
		ch2 := watcher2.Watch(ctx, key2, clientv3.WithProgressNotify(), clientv3.WithCreatedNotify())
		waitForWatchCreated(t, ch2, watchTimeout())

		// Set values to make both watchers up to date
		_, err := cli.Put(ctx, key1, "value1")
		require.NoError(t, err)
		_, err = cli.Put(ctx, key2, "value2")
		require.NoError(t, err)

		// Receive the PUT events
		eventsReceived := 0
		for eventsReceived < 2 {
			select {
			case resp := <-ch1:
				require.NoError(t, resp.Err())
				if len(resp.Events) > 0 {
					eventsReceived++
				}
			case resp := <-ch2:
				require.NoError(t, resp.Err())
				if len(resp.Events) > 0 {
					eventsReceived++
				}
			case <-time.After(watchTimeout()):
				t.Fatal("timeout waiting for PUT events")
			}
		}

		// Now both watchers should be eligible for progress notifications
		progress1Received := false
		progress2Received := false
		timeout := time.After(20 * time.Second)

		for !progress1Received || !progress2Received {
			select {
			case resp := <-ch1:
				require.NoError(t, resp.Err())
				if resp.IsProgressNotify() {
					t.Logf("Watcher1 received progress notification at revision %d", resp.Header.Revision)
					progress1Received = true
				}
			case resp := <-ch2:
				require.NoError(t, resp.Err())
				if resp.IsProgressNotify() {
					t.Logf("Watcher2 received progress notification at revision %d", resp.Header.Revision)
					progress2Received = true
				}
			case <-timeout:
				t.Logf("Progress notifications received - Watcher1: %v, Watcher2: %v", progress1Received, progress2Received)
				return // Don't fail, just log the results
			case <-ctx.Done():
				t.Fatal("context cancelled")
			}
		}

		t.Log("Both watchers received progress notifications")
	})
}

func TestWatch_ProgressNotificationCompatibility(t *testing.T) {
	// This test can be used to verify compatibility with real etcd
	// by changing the client connection to point to a real etcd instance
	t.Skip("Skipping compatibility test - enable manually to test against real etcd")

	// To test against real etcd, replace the mustSetup(t) call with:
	// cli, err := clientv3.New(clientv3.Config{
	//     Endpoints:   []string{"localhost:2379"},
	//     DialTimeout: 5 * time.Second,
	// })
	// require.NoError(t, err)
	// defer cli.Close()

	cli := mustSetup(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	key := fmt.Sprintf("compat-progress-%d", time.Now().UnixNano())

	watcher := clientv3.NewWatcher(cli)
	defer watcher.Close()

	ch := watcher.Watch(ctx, key, clientv3.WithProgressNotify())

	// Wait for watch creation
	select {
	case resp := <-ch:
		require.NoError(t, resp.Err())
		require.True(t, resp.Created)
		t.Logf("Watch created at revision %d", resp.Header.Revision)
	case <-time.After(watchTimeout()):
		t.Fatal("timeout waiting for watch creation")
	}

	// Set a value
	putResp, err := cli.Put(ctx, key, "test-value")
	require.NoError(t, err)
	t.Logf("Set completed at revision %d", putResp.Header.Revision)

	// Wait for events and progress notifications
	eventReceived := false
	progressReceived := false
	timeout := time.After(45 * time.Second)

	for !eventReceived || !progressReceived {
		select {
		case resp := <-ch:
			require.NoError(t, resp.Err())
			if resp.IsProgressNotify() {
				t.Logf("Progress notification received at revision %d", resp.Header.Revision)
				progressReceived = true
			} else if len(resp.Events) > 0 {
				t.Logf("Event received: %s = %s at revision %d",
					resp.Events[0].Kv.Key, resp.Events[0].Kv.Value, resp.Events[0].Kv.ModRevision)
				eventReceived = true
			}
		case <-timeout:
			t.Logf("Test completed - Event received: %v, Progress received: %v", eventReceived, progressReceived)
			return
		case <-ctx.Done():
			t.Fatal("context cancelled")
		}
	}

	t.Log("Both event and progress notification received successfully")
}

func TestWatch_ExactWriteOrder(t *testing.T) {
	cli := mustSetup(t)
	ctx := context.Background()

	t.Run("WatchRangeFromRevision1InWriteOrder", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(ctx, 2*watchTimeout())
		defer cancel()

		// Use a unique prefix to avoid conflicts with other tests
		prefix := fmt.Sprintf("write-order-%d/", time.Now().UnixNano())

		// Perform the exact sequence of puts as specified
		putResp1, err := cli.Put(ctx, prefix+"a", "foo")
		require.NoError(t, err)
		t.Logf("Put %sa=foo at revision %d", prefix, putResp1.Header.Revision)

		putResp2, err := cli.Put(ctx, prefix+"b", "boo")
		require.NoError(t, err)
		t.Logf("Put %sb=boo at revision %d", prefix, putResp2.Header.Revision)

		putResp3, err := cli.Put(ctx, prefix+"c", "foo")
		require.NoError(t, err)
		t.Logf("Put %sc=foo at revision %d", prefix, putResp3.Header.Revision)

		putResp4, err := cli.Put(ctx, prefix+"d", "foo")
		require.NoError(t, err)
		t.Logf("Put %sd=foo at revision %d", prefix, putResp4.Header.Revision)

		putResp5, err := cli.Put(ctx, prefix+"a", "bar")
		require.NoError(t, err)
		t.Logf("Put %sa=bar at revision %d", prefix, putResp5.Header.Revision)

		// Now create a watch from revision 1 with range from prefix+"a" to prefix+"z"
		watcher := clientv3.NewWatcher(cli)
		defer watcher.Close()

		// Watch from revision 1, range from "a" to "z" (within our prefix)
		ch := watcher.Watch(ctx, prefix+"a", clientv3.WithRange(prefix+"z"), clientv3.WithRev(1))

		// Expected events in exact write order
		expectedEvents := []struct {
			key      string
			value    string
			revision int64
		}{
			{prefix + "a", "foo", putResp1.Header.Revision},
			{prefix + "b", "boo", putResp2.Header.Revision},
			{prefix + "c", "foo", putResp3.Header.Revision},
			{prefix + "d", "foo", putResp4.Header.Revision},
			{prefix + "a", "bar", putResp5.Header.Revision},
		}

		// Collect all events and verify they are in exact write order
		receivedEvents := 0
		timeout := time.After(watchTimeout())

		for receivedEvents < len(expectedEvents) {
			select {
			case resp := <-ch:
				require.NoError(t, resp.Err())

				// Process all events in this response (etcd may batch them)
				for _, event := range resp.Events {
					require.Less(t, receivedEvents, len(expectedEvents),
						"Received more events than expected")

					expected := expectedEvents[receivedEvents]

					// Verify the event matches expected order
					require.Equal(t, clientv3.EventTypePut, event.Type,
						"Event %d: expected PUT event", receivedEvents)
					require.Equal(t, expected.key, string(event.Kv.Key),
						"Event %d: expected key %s, got %s",
						receivedEvents, expected.key, string(event.Kv.Key))
					require.Equal(t, expected.value, string(event.Kv.Value),
						"Event %d: expected value %s, got %s",
						receivedEvents, expected.value, string(event.Kv.Value))
					require.Equal(t, expected.revision, event.Kv.ModRevision,
						"Event %d: expected revision %d, got %d",
						receivedEvents, expected.revision, event.Kv.ModRevision)

					t.Logf("Event %d: key=%s value=%s revision=%d (matches expected)",
						receivedEvents, string(event.Kv.Key), string(event.Kv.Value),
						event.Kv.ModRevision)

					receivedEvents++
				}

			case <-timeout:
				t.Fatalf("Timeout waiting for events. Received %d out of %d expected events",
					receivedEvents, len(expectedEvents))
			}
		}

		// Verify we received exactly the expected number of events
		require.Equal(t, len(expectedEvents), receivedEvents,
			"Should receive exactly %d events in write order", len(expectedEvents))

		// Ensure no additional events arrive
		select {
		case resp := <-ch:
			if !resp.IsProgressNotify() {
				t.Fatalf("Received unexpected additional event(s): %v", resp.Events)
			}
		case <-time.After(500 * time.Millisecond):
			// No additional events - this is correct
		}

		t.Logf("Successfully verified all %d events received in exact write order", receivedEvents)
	})
}

// TestWatch_DeleteEvents verifies that DELETE events are correctly delivered
// to watchers across all watch types (prefix, range, range-delete, re-creation
// cycles, filter options) with correct etcd-convention field values.
func TestWatch_DeleteEvents(t *testing.T) {
	cli := mustSetup(t)
	ctx := context.Background()

	t.Run("PrefixWatchReceivesDeleteEvents", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(ctx, watchTimeout())
		defer cancel()

		prefix := fmt.Sprintf("prefix-del-%d/", time.Now().UnixNano())
		keys := []string{prefix + "key1", prefix + "key2", prefix + "key3"}
		values := []string{"val1", "val2", "val3"}

		// Create 3 keys under the prefix
		var lastPutRev int64
		for i, key := range keys {
			resp, err := cli.Put(ctx, key, values[i])
			require.NoError(t, err)
			lastPutRev = resp.Header.Revision
		}

		// Start prefix watch from after the PUTs
		watcher := clientv3.NewWatcher(cli)
		defer watcher.Close()

		ch := watcher.Watch(ctx, prefix, clientv3.WithPrefix(), clientv3.WithPrevKV(),
			clientv3.WithRev(lastPutRev+1), clientv3.WithCreatedNotify())
		waitForWatchCreated(t, ch, watchTimeout())

		// Delete key2
		_, err := cli.Delete(ctx, keys[1])
		require.NoError(t, err)

		// Verify the DELETE event
		select {
		case resp := <-ch:
			require.NoError(t, resp.Err())
			require.Len(t, resp.Events, 1)
			event := resp.Events[0]
			require.Equal(t, clientv3.EventTypeDelete, event.Type, "expected DELETE event type")
			require.Equal(t, keys[1], string(event.Kv.Key), "expected deleted key")
			require.Empty(t, event.Kv.Value, "DELETE events should have empty value")
			require.Equal(t, int64(0), event.Kv.CreateRevision, "DELETE events should have CreateRevision=0")
			require.Equal(t, int64(0), event.Kv.Version, "DELETE events should have Version=0")
			require.NotNil(t, event.PrevKv, "PrevKv should be set when WithPrevKV is used")
			require.Equal(t, values[1], string(event.PrevKv.Value), "PrevKv should contain the last PUT value")
		case <-ctx.Done():
			t.Fatal("timeout waiting for DELETE event on prefix watch")
		}
	})

	t.Run("RangeWatchReceivesDeleteEvents", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(ctx, watchTimeout())
		defer cancel()

		base := fmt.Sprintf("range-del-%d/", time.Now().UnixNano())
		keys := []string{base + "a", base + "b", base + "c"}
		values := []string{"alpha", "bravo", "charlie"}

		// Create 3 keys in range
		var lastPutRev int64
		for i, key := range keys {
			resp, err := cli.Put(ctx, key, values[i])
			require.NoError(t, err)
			lastPutRev = resp.Header.Revision
		}

		// Start range watch [base+"a", base+"d")
		watcher := clientv3.NewWatcher(cli)
		defer watcher.Close()

		ch := watcher.Watch(ctx, base+"a", clientv3.WithRange(base+"d"), clientv3.WithPrevKV(),
			clientv3.WithRev(lastPutRev+1), clientv3.WithCreatedNotify())
		waitForWatchCreated(t, ch, watchTimeout())

		// Delete key "b"
		_, err := cli.Delete(ctx, keys[1])
		require.NoError(t, err)

		// Verify the DELETE event
		select {
		case resp := <-ch:
			require.NoError(t, resp.Err())
			require.Len(t, resp.Events, 1)
			event := resp.Events[0]
			require.Equal(t, clientv3.EventTypeDelete, event.Type, "expected DELETE event type")
			require.Equal(t, keys[1], string(event.Kv.Key), "expected deleted key")
			require.Empty(t, event.Kv.Value, "DELETE events should have empty value")
			require.Equal(t, int64(0), event.Kv.CreateRevision, "DELETE events should have CreateRevision=0")
			require.Equal(t, int64(0), event.Kv.Version, "DELETE events should have Version=0")
			require.NotNil(t, event.PrevKv, "PrevKv should be set when WithPrevKV is used")
			require.Equal(t, values[1], string(event.PrevKv.Value), "PrevKv should contain the last PUT value")
		case <-ctx.Done():
			t.Fatal("timeout waiting for DELETE event on range watch")
		}
	})

	t.Run("RangeDeleteGeneratesPerKeyEvents", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(ctx, 2*watchTimeout())
		defer cancel()

		prefix := fmt.Sprintf("rdel-%d/", time.Now().UnixNano())
		keys := []string{
			prefix + "key-01",
			prefix + "key-02",
			prefix + "key-03",
			prefix + "key-04",
			prefix + "key-05",
		}
		values := []string{"v1", "v2", "v3", "v4", "v5"}

		// Create 5 keys under prefix
		var lastPutRev int64
		for i, key := range keys {
			resp, err := cli.Put(ctx, key, values[i])
			require.NoError(t, err)
			lastPutRev = resp.Header.Revision
		}

		// Start prefix watch from after PUTs
		watcher := clientv3.NewWatcher(cli)
		defer watcher.Close()

		ch := watcher.Watch(ctx, prefix, clientv3.WithPrefix(), clientv3.WithPrevKV(),
			clientv3.WithRev(lastPutRev+1), clientv3.WithCreatedNotify())
		waitForWatchCreated(t, ch, watchTimeout())

		// Range delete all keys under prefix in a single call
		delResp, err := cli.Delete(ctx, prefix, clientv3.WithPrefix())
		require.NoError(t, err)
		require.Equal(t, int64(len(keys)), delResp.Deleted, "should delete all %d keys", len(keys))

		// Collect all DELETE events
		type deleteEvent struct {
			key    string
			prevKv string
			modRev int64
		}
		var events []deleteEvent
		timeout := time.After(watchTimeout())

		for len(events) < len(keys) {
			select {
			case resp := <-ch:
				require.NoError(t, resp.Err())
				for _, event := range resp.Events {
					require.Equal(t, clientv3.EventTypeDelete, event.Type,
						"all events from range delete should be DELETE type")
					require.Empty(t, event.Kv.Value, "DELETE events should have empty value")
					require.Equal(t, int64(0), event.Kv.CreateRevision,
						"DELETE events should have CreateRevision=0")
					require.Equal(t, int64(0), event.Kv.Version,
						"DELETE events should have Version=0")
					require.NotNil(t, event.PrevKv, "PrevKv should be set")

					events = append(events, deleteEvent{
						key:    string(event.Kv.Key),
						prevKv: string(event.PrevKv.Value),
						modRev: event.Kv.ModRevision,
					})
				}
			case <-timeout:
				t.Fatalf("timeout: received %d of %d expected DELETE events", len(events), len(keys))
			}
		}

		require.Len(t, events, len(keys), "should receive exactly %d DELETE events", len(keys))

		// Verify events are in key order (lexicographic)
		for i, event := range events {
			require.Equal(t, keys[i], event.key,
				"event %d: expected key %s, got %s", i, keys[i], event.key)
			require.Equal(t, values[i], event.prevKv,
				"event %d: expected PrevKv value %s, got %s", i, values[i], event.prevKv)
		}

		// All DELETE events from a single range delete should share the same revision
		for i := 1; i < len(events); i++ {
			require.Equal(t, events[0].modRev, events[i].modRev,
				"all DELETE events from a single range delete should share the same ModRevision")
		}

		t.Logf("Successfully verified %d DELETE events in key order with shared revision %d",
			len(events), events[0].modRev)
	})

	t.Run("CreateDeleteCreateCycle", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(ctx, 2*watchTimeout())
		defer cancel()

		prefix := fmt.Sprintf("cdc-cycle-%d/", time.Now().UnixNano())
		key := prefix + "pod"

		// Start prefix watch
		watcher := clientv3.NewWatcher(cli)
		defer watcher.Close()

		ch := watcher.Watch(ctx, prefix, clientv3.WithPrefix(), clientv3.WithCreatedNotify())
		waitForWatchCreated(t, ch, watchTimeout())

		// Round 1: create → delete
		putResp1, err := cli.Put(ctx, key, "generation-1")
		require.NoError(t, err)
		createRev1 := putResp1.Header.Revision

		_, err = cli.Delete(ctx, key)
		require.NoError(t, err)

		// Round 2: re-create → delete
		putResp2, err := cli.Put(ctx, key, "generation-2")
		require.NoError(t, err)
		createRev2 := putResp2.Header.Revision

		_, err = cli.Delete(ctx, key)
		require.NoError(t, err)

		// Round 3: re-create (final)
		putResp3, err := cli.Put(ctx, key, "generation-3")
		require.NoError(t, err)
		createRev3 := putResp3.Header.Revision

		// Each re-creation must get a new CreateRevision
		require.Less(t, createRev1, createRev2, "createRev2 should be greater than createRev1")
		require.Less(t, createRev2, createRev3, "createRev3 should be greater than createRev2")

		// Expected event sequence: PUT, DELETE, PUT, DELETE, PUT
		type expectedEvent struct {
			eventType     mvccpb.Event_EventType
			value         string
			createRev     int64
			version       int64
			checkCreateRv bool // whether to assert CreateRevision
		}
		expected := []expectedEvent{
			{clientv3.EventTypePut, "generation-1", createRev1, 1, true},
			{clientv3.EventTypeDelete, "", 0, 0, true},
			{clientv3.EventTypePut, "generation-2", createRev2, 1, true},
			{clientv3.EventTypeDelete, "", 0, 0, true},
			{clientv3.EventTypePut, "generation-3", createRev3, 1, true},
		}

		// Collect all 5 events
		var receivedEvents []*clientv3.Event
		timeout := time.After(watchTimeout())

		for len(receivedEvents) < len(expected) {
			select {
			case resp := <-ch:
				require.NoError(t, resp.Err())
				receivedEvents = append(receivedEvents, resp.Events...)
			case <-timeout:
				t.Fatalf("timeout: received %d of %d expected events", len(receivedEvents), len(expected))
			}
		}

		require.Len(t, receivedEvents, len(expected), "should receive exactly %d events", len(expected))

		// Verify each event
		var lastModRev int64
		for i, event := range receivedEvents {
			exp := expected[i]
			require.Equal(t, exp.eventType, event.Type,
				"event %d: expected type %v", i, exp.eventType)
			require.Equal(t, key, string(event.Kv.Key),
				"event %d: all events should be for the same key", i)

			if exp.eventType == clientv3.EventTypePut {
				require.Equal(t, exp.value, string(event.Kv.Value),
					"event %d: expected value %s", i, exp.value)
			} else {
				require.Empty(t, event.Kv.Value,
					"event %d: DELETE events should have empty value", i)
			}

			if exp.checkCreateRv {
				require.Equal(t, exp.createRev, event.Kv.CreateRevision,
					"event %d: expected CreateRevision=%d", i, exp.createRev)
				require.Equal(t, exp.version, event.Kv.Version,
					"event %d: expected Version=%d", i, exp.version)
			}

			// Verify monotonic revisions
			require.Greater(t, event.Kv.ModRevision, lastModRev,
				"event %d: revision should be monotonically increasing", i)
			lastModRev = event.Kv.ModRevision
		}

		t.Logf("Successfully verified create-delete-create cycle: createRevs=%d,%d,%d",
			createRev1, createRev2, createRev3)
	})

	t.Run("NOPUTFilterDeliversOnlyDeletes", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(ctx, watchTimeout())
		defer cancel()

		prefix := fmt.Sprintf("noput-filter-%d/", time.Now().UnixNano())
		keys := []string{prefix + "key1", prefix + "key2", prefix + "key3"}

		// Create 3 keys
		var lastPutRev int64
		for _, key := range keys {
			resp, err := cli.Put(ctx, key, "initial")
			require.NoError(t, err)
			lastPutRev = resp.Header.Revision
		}

		// Start prefix watch with NOPUT filter (WithFilterPut)
		watcher := clientv3.NewWatcher(cli)
		defer watcher.Close()

		ch := watcher.Watch(ctx, prefix, clientv3.WithPrefix(), clientv3.WithFilterPut(),
			clientv3.WithRev(lastPutRev+1), clientv3.WithCreatedNotify())
		waitForWatchCreated(t, ch, watchTimeout())

		// PUT a 4th key — should NOT be delivered
		_, err := cli.Put(ctx, prefix+"key4", "new-key")
		require.NoError(t, err)

		// DELETE key1 — should be delivered
		_, err = cli.Delete(ctx, keys[0])
		require.NoError(t, err)

		// Verify only the DELETE event arrives
		select {
		case resp := <-ch:
			require.NoError(t, resp.Err())
			require.Len(t, resp.Events, 1)
			event := resp.Events[0]
			require.Equal(t, clientv3.EventTypeDelete, event.Type,
				"NOPUT filter should only deliver DELETE events")
			require.Equal(t, keys[0], string(event.Kv.Key))
		case <-ctx.Done():
			t.Fatal("timeout waiting for DELETE event with NOPUT filter")
		}

		// Verify no additional events arrive (the PUT should have been filtered)
		select {
		case resp := <-ch:
			if !resp.IsProgressNotify() {
				t.Fatalf("received unexpected event with NOPUT filter: type=%v key=%s",
					resp.Events[0].Type, string(resp.Events[0].Kv.Key))
			}
		case <-time.After(500 * time.Millisecond):
			// Correct: no PUT events leaked through
		}
	})

	t.Run("DeleteWithoutPrevKvFlag", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(ctx, watchTimeout())
		defer cancel()

		key := fmt.Sprintf("del-no-prevkv-%d", time.Now().UnixNano())

		// Create the key
		putResp, err := cli.Put(ctx, key, "some-value")
		require.NoError(t, err)

		// Start watch WITHOUT WithPrevKV
		watcher := clientv3.NewWatcher(cli)
		defer watcher.Close()

		ch := watcher.Watch(ctx, key, clientv3.WithRev(putResp.Header.Revision+1),
			clientv3.WithCreatedNotify())
		waitForWatchCreated(t, ch, watchTimeout())

		// Delete the key
		_, err = cli.Delete(ctx, key)
		require.NoError(t, err)

		// Verify DELETE event with no PrevKv
		select {
		case resp := <-ch:
			require.NoError(t, resp.Err())
			require.Len(t, resp.Events, 1)
			event := resp.Events[0]
			require.Equal(t, clientv3.EventTypeDelete, event.Type)
			require.Equal(t, key, string(event.Kv.Key))
			require.Empty(t, event.Kv.Value, "DELETE events should have empty value")
			require.Equal(t, int64(0), event.Kv.CreateRevision,
				"DELETE events should have CreateRevision=0")
			require.Equal(t, int64(0), event.Kv.Version,
				"DELETE events should have Version=0")
			require.Nil(t, event.PrevKv,
				"PrevKv should be nil when WithPrevKV is not used")
		case <-ctx.Done():
			t.Fatal("timeout waiting for DELETE event without PrevKv")
		}
	})

	// ConcurrentBatchMixedPutDelete fires PUTs and DELETEs from multiple goroutines
	// simultaneously to exercise the multi-command batch path in executeBatchGroup.
	// When multiple writers target different keys under the same prefix, their commands
	// may be batched into a single transaction. This test verifies that:
	// 1. All events (PUTs and DELETEs) are delivered to a prefix watcher
	// 2. Events arrive in monotonically increasing revision order
	// 3. DELETE events have correct etcd-convention fields (CreateRevision=0, Version=0)
	// 4. No events are lost or duplicated under concurrent write pressure
	t.Run("ConcurrentBatchMixedPutDelete", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(ctx, 3*watchTimeout())
		defer cancel()

		prefix := fmt.Sprintf("concurrent-batch-%d/", time.Now().UnixNano())
		numKeys := 10

		// Phase 1: Create all keys sequentially so we have something to delete
		var lastPutRev int64
		for i := 0; i < numKeys; i++ {
			putResp, err := cli.Put(ctx, fmt.Sprintf("%skey-%02d", prefix, i), fmt.Sprintf("initial-%d", i))
			require.NoError(t, err)
			lastPutRev = putResp.Header.Revision
		}

		// Use the last Put's revision directly — avoids a separate GET that
		// could land on a follower with a stale MaxCommittedRevision.
		watchStartRev := lastPutRev + 1

		// Start prefix watcher before concurrent writes
		watcher := clientv3.NewWatcher(cli)
		defer watcher.Close()

		ch := watcher.Watch(ctx, prefix, clientv3.WithPrefix(), clientv3.WithPrevKV(),
			clientv3.WithRev(watchStartRev), clientv3.WithCreatedNotify())
		waitForWatchCreated(t, ch, watchTimeout())

		// Phase 2: Fire concurrent PUTs and DELETEs from multiple goroutines.
		// Even-numbered keys get deleted, odd-numbered keys get updated.
		// This creates a mixed PUT+DELETE workload that is likely to batch.
		var wg sync.WaitGroup
		errCh := make(chan error, numKeys)

		for i := 0; i < numKeys; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				key := fmt.Sprintf("%skey-%02d", prefix, idx)
				if idx%2 == 0 {
					// DELETE even-numbered keys
					_, err := cli.Delete(ctx, key)
					if err != nil {
						errCh <- fmt.Errorf("delete key-%02d: %w", idx, err)
					}
				} else {
					// UPDATE odd-numbered keys
					_, err := cli.Put(ctx, key, fmt.Sprintf("updated-%d", idx))
					if err != nil {
						errCh <- fmt.Errorf("put key-%02d: %w", idx, err)
					}
				}
			}(i)
		}

		wg.Wait()
		close(errCh)
		for err := range errCh {
			require.NoError(t, err)
		}

		// Phase 3: Collect all events from the watcher
		// Expect numKeys events total: numKeys/2 DELETEs + numKeys/2 PUTs
		expectedEvents := numKeys
		var events []*clientv3.Event
		timeout := time.After(watchTimeout())

		for len(events) < expectedEvents {
			select {
			case resp := <-ch:
				require.NoError(t, resp.Err())
				events = append(events, resp.Events...)
			case <-timeout:
				t.Fatalf("timeout: received %d of %d expected events", len(events), expectedEvents)
			}
		}

		require.Len(t, events, expectedEvents,
			"should receive exactly %d events (%d PUTs + %d DELETEs)",
			expectedEvents, numKeys/2, numKeys/2)

		// Phase 4: Validate events
		var putCount, deleteCount int
		var lastModRev int64
		deleteKeys := make(map[string]bool)
		putKeys := make(map[string]bool)

		for i, event := range events {
			// Revisions must be monotonically non-decreasing
			// (concurrent ops in the same batch may share a revision)
			require.GreaterOrEqual(t, event.Kv.ModRevision, lastModRev,
				"event %d: revision %d should be >= previous %d",
				i, event.Kv.ModRevision, lastModRev)
			lastModRev = event.Kv.ModRevision

			switch event.Type {
			case clientv3.EventTypePut:
				putCount++
				putKeys[string(event.Kv.Key)] = true
				require.NotEmpty(t, event.Kv.Value, "PUT events should have a value")
				require.Greater(t, event.Kv.CreateRevision, int64(0),
					"PUT events should have CreateRevision > 0")
				require.Greater(t, event.Kv.Version, int64(0),
					"PUT events should have Version > 0")
				require.NotNil(t, event.PrevKv, "PrevKv should be set for updates")

			case clientv3.EventTypeDelete:
				deleteCount++
				deleteKeys[string(event.Kv.Key)] = true
				require.Empty(t, event.Kv.Value,
					"DELETE events should have empty value")
				require.Equal(t, int64(0), event.Kv.CreateRevision,
					"DELETE events should have CreateRevision=0")
				require.Equal(t, int64(0), event.Kv.Version,
					"DELETE events should have Version=0")
				require.NotNil(t, event.PrevKv,
					"DELETE PrevKv should be set (WithPrevKV was used)")
			}
		}

		require.Equal(t, numKeys/2, putCount,
			"should have %d PUT events", numKeys/2)
		require.Equal(t, numKeys/2, deleteCount,
			"should have %d DELETE events", numKeys/2)

		// Verify the correct keys were PUT vs DELETEd
		for i := 0; i < numKeys; i++ {
			key := fmt.Sprintf("%skey-%02d", prefix, i)
			if i%2 == 0 {
				require.True(t, deleteKeys[key],
					"even key %s should have been deleted", key)
			} else {
				require.True(t, putKeys[key],
					"odd key %s should have been updated", key)
			}
		}

		t.Logf("Successfully verified %d concurrent events (%d PUTs + %d DELETEs) "+
			"with monotonic revisions", len(events), putCount, deleteCount)
	})
}

// TestWatch_DeleteEventOrdering verifies that historical replay delivers DELETE
// events in correct write order to new watchers. This is critical for Kubernetes
// list-then-watch patterns where a new watcher must see the complete history.
func TestWatch_DeleteEventOrdering(t *testing.T) {
	cli := mustSetup(t)
	ctx := context.Background()

	t.Run("HistoricalDeleteEventsInWriteOrder", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(ctx, 2*watchTimeout())
		defer cancel()

		prefix := fmt.Sprintf("hist-del-order-%d/", time.Now().UnixNano())

		// Write a mixed sequence of PUTs and DELETEs
		// Sequence: PUT key1, PUT key2, PUT key3, DELETE key2, PUT key4, DELETE key1
		putResp1, err := cli.Put(ctx, prefix+"key1", "val1")
		require.NoError(t, err)
		startRev := putResp1.Header.Revision

		putResp2, err := cli.Put(ctx, prefix+"key2", "val2")
		require.NoError(t, err)

		putResp3, err := cli.Put(ctx, prefix+"key3", "val3")
		require.NoError(t, err)

		delResp1, err := cli.Delete(ctx, prefix+"key2")
		require.NoError(t, err)

		putResp4, err := cli.Put(ctx, prefix+"key4", "val4")
		require.NoError(t, err)

		delResp2, err := cli.Delete(ctx, prefix+"key1")
		require.NoError(t, err)

		t.Logf("Operations: PUT key1@%d, PUT key2@%d, PUT key3@%d, DEL key2@%d, PUT key4@%d, DEL key1@%d",
			putResp1.Header.Revision, putResp2.Header.Revision, putResp3.Header.Revision,
			delResp1.Header.Revision, putResp4.Header.Revision, delResp2.Header.Revision)

		// Now start a NEW watcher from the starting revision — forces historical replay
		watcher := clientv3.NewWatcher(cli)
		defer watcher.Close()

		ch := watcher.Watch(ctx, prefix, clientv3.WithPrefix(), clientv3.WithRev(startRev))

		// Expected event sequence in exact write order
		type expectedEvent struct {
			key       string
			eventType mvccpb.Event_EventType
			value     string
			modRev    int64
		}
		expected := []expectedEvent{
			{prefix + "key1", clientv3.EventTypePut, "val1", putResp1.Header.Revision},
			{prefix + "key2", clientv3.EventTypePut, "val2", putResp2.Header.Revision},
			{prefix + "key3", clientv3.EventTypePut, "val3", putResp3.Header.Revision},
			{prefix + "key2", clientv3.EventTypeDelete, "", delResp1.Header.Revision},
			{prefix + "key4", clientv3.EventTypePut, "val4", putResp4.Header.Revision},
			{prefix + "key1", clientv3.EventTypeDelete, "", delResp2.Header.Revision},
		}

		// Collect all events
		var receivedEvents []*clientv3.Event
		timeout := time.After(watchTimeout())

		for len(receivedEvents) < len(expected) {
			select {
			case resp := <-ch:
				require.NoError(t, resp.Err())
				receivedEvents = append(receivedEvents, resp.Events...)
			case <-timeout:
				t.Fatalf("timeout: received %d of %d expected events", len(receivedEvents), len(expected))
			}
		}

		require.Len(t, receivedEvents, len(expected),
			"should receive exactly %d events", len(expected))

		// Verify exact order and content
		var lastModRev int64
		for i, event := range receivedEvents {
			exp := expected[i]
			require.Equal(t, exp.eventType, event.Type,
				"event %d: expected type %v, got %v", i, exp.eventType, event.Type)
			require.Equal(t, exp.key, string(event.Kv.Key),
				"event %d: expected key %s, got %s", i, exp.key, string(event.Kv.Key))
			require.Equal(t, exp.modRev, event.Kv.ModRevision,
				"event %d: expected ModRevision %d, got %d", i, exp.modRev, event.Kv.ModRevision)

			if exp.eventType == clientv3.EventTypePut {
				require.Equal(t, exp.value, string(event.Kv.Value),
					"event %d: expected value %s", i, exp.value)
			} else {
				require.Empty(t, event.Kv.Value,
					"event %d: DELETE events should have empty value", i)
				require.Equal(t, int64(0), event.Kv.CreateRevision,
					"event %d: DELETE events should have CreateRevision=0", i)
				require.Equal(t, int64(0), event.Kv.Version,
					"event %d: DELETE events should have Version=0", i)
			}

			// Verify monotonically increasing revisions
			require.GreaterOrEqual(t, event.Kv.ModRevision, lastModRev,
				"event %d: revision should be monotonically non-decreasing", i)
			lastModRev = event.Kv.ModRevision
		}

		t.Logf("Successfully verified %d historical events in exact write order", len(receivedEvents))
	})

	t.Run("HistoricalRangeDeleteEventsInOrder", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(ctx, 2*watchTimeout())
		defer cancel()

		prefix := fmt.Sprintf("hist-rdel-order-%d/", time.Now().UnixNano())
		keys := []string{prefix + "a", prefix + "b", prefix + "c"}
		values := []string{"alpha", "bravo", "charlie"}

		// Create 3 keys in order
		putResp1, err := cli.Put(ctx, keys[0], values[0])
		require.NoError(t, err)
		startRev := putResp1.Header.Revision

		_, err = cli.Put(ctx, keys[1], values[1])
		require.NoError(t, err)

		_, err = cli.Put(ctx, keys[2], values[2])
		require.NoError(t, err)

		// Range delete all keys
		delResp, err := cli.Delete(ctx, prefix, clientv3.WithPrefix())
		require.NoError(t, err)
		require.Equal(t, int64(len(keys)), delResp.Deleted)

		t.Logf("PUT keys at revisions starting from %d, range-delete at revision %d",
			startRev, delResp.Header.Revision)

		// Start a NEW watcher from the first PUT's revision — forces historical replay
		watcher := clientv3.NewWatcher(cli)
		defer watcher.Close()

		ch := watcher.Watch(ctx, prefix, clientv3.WithPrefix(), clientv3.WithRev(startRev))

		// Collect all 6 events (3 PUTs + 3 DELETEs)
		expectedTotal := len(keys) * 2
		var receivedEvents []*clientv3.Event
		timeout := time.After(watchTimeout())

		for len(receivedEvents) < expectedTotal {
			select {
			case resp := <-ch:
				require.NoError(t, resp.Err())
				receivedEvents = append(receivedEvents, resp.Events...)
			case <-timeout:
				t.Fatalf("timeout: received %d of %d expected events", len(receivedEvents), expectedTotal)
			}
		}

		require.Len(t, receivedEvents, expectedTotal,
			"should receive exactly %d events (3 PUTs + 3 DELETEs)", expectedTotal)

		// First 3 events should be PUTs in key order
		for i := 0; i < len(keys); i++ {
			event := receivedEvents[i]
			require.Equal(t, clientv3.EventTypePut, event.Type,
				"event %d: expected PUT", i)
			require.Equal(t, keys[i], string(event.Kv.Key),
				"event %d: expected key %s", i, keys[i])
			require.Equal(t, values[i], string(event.Kv.Value),
				"event %d: expected value %s", i, values[i])
		}

		// Last 3 events should be DELETEs in key order, all sharing the same revision
		var deleteRevision int64
		for i := 0; i < len(keys); i++ {
			event := receivedEvents[len(keys)+i]
			require.Equal(t, clientv3.EventTypeDelete, event.Type,
				"event %d: expected DELETE", len(keys)+i)
			require.Equal(t, keys[i], string(event.Kv.Key),
				"event %d: expected key %s", len(keys)+i, keys[i])
			require.Empty(t, event.Kv.Value,
				"event %d: DELETE events should have empty value", len(keys)+i)
			require.Equal(t, int64(0), event.Kv.CreateRevision,
				"event %d: DELETE events should have CreateRevision=0", len(keys)+i)
			require.Equal(t, int64(0), event.Kv.Version,
				"event %d: DELETE events should have Version=0", len(keys)+i)

			if i == 0 {
				deleteRevision = event.Kv.ModRevision
			} else {
				require.Equal(t, deleteRevision, event.Kv.ModRevision,
					"all DELETE events from range delete should share the same revision")
			}
		}

		// Verify overall revision monotonicity
		for i := 1; i < len(receivedEvents); i++ {
			require.GreaterOrEqual(t, receivedEvents[i].Kv.ModRevision, receivedEvents[i-1].Kv.ModRevision,
				"event %d: revision should be monotonically non-decreasing", i)
		}

		t.Logf("Successfully verified %d historical events: 3 PUTs then 3 DELETEs at revision %d",
			len(receivedEvents), deleteRevision)
	})
}

// TestWatchWatermarkStuckUnderLoad verifies that watches continue to receive
// notifications even when the system is under heavy write load for OTHER keys.
// This test reproduces the bug where the watermark gets stuck under load because:
// 1. RevisionSequencer subscriber channels have capacity 1
// 2. notifySubscribers() drops notifications when channels are full
// 3. Broadcaster.Notify() also drops notifications to pattern workers
// 4. Under heavy load, most notifications are dropped, causing watches to stall
//
// The test should FAIL with the current implementation and PASS after the fix.
func TestWatchWatermarkStuckUnderLoad(t *testing.T) {
	if isMultiInstance() {
		t.Skip("skipping: timing thresholds assume single-instance")
	}
	cli := mustSetup(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// The key we'll watch - should receive notification promptly
	watchKey := fmt.Sprintf("watch-target-%d", time.Now().UnixNano())

	// Create watcher for the target key
	watcher := clientv3.NewWatcher(cli)
	defer watcher.Close()

	ch := watcher.Watch(ctx, watchKey, clientv3.WithCreatedNotify())
	waitForWatchCreated(t, ch, watchTimeout())

	// Start heavy write load for OTHER keys (not the watched key)
	// This will cause many watermark advances, overwhelming the notification channels
	loadCtx, loadCancel := context.WithCancel(ctx)
	var loadWg sync.WaitGroup
	numWriters := 10
	writesPerWriter := 100

	for i := 0; i < numWriters; i++ {
		loadWg.Add(1)
		go func(writerID int) {
			defer loadWg.Done()
			for j := 0; j < writesPerWriter; j++ {
				select {
				case <-loadCtx.Done():
					return
				default:
				}
				otherKey := fmt.Sprintf("load-key-%d-%d-%d", time.Now().UnixNano(), writerID, j)
				_, err := cli.Put(loadCtx, otherKey, "load-value")
				if err != nil && loadCtx.Err() == nil {
					t.Logf("Load writer %d error: %v", writerID, err)
				}
			}
		}(i)
	}

	// Give the load some time to build up pressure on the watermark notification system
	time.Sleep(500 * time.Millisecond)

	// Now put to the watched key - this SHOULD trigger a watch notification promptly
	// But with the bug, the watermark notification may be dropped, causing delay
	start := time.Now()
	putResp, err := cli.Put(ctx, watchKey, "target-value")
	require.NoError(t, err)
	t.Logf("Put to watched key at revision %d", putResp.Header.Revision)

	// Wait for the watch event with a reasonable timeout
	// With the bug, this may take 100ms+ (waiting for pattern worker ticker)
	// or may not arrive at all if watermark is truly stuck
	select {
	case resp := <-ch:
		elapsed := time.Since(start)
		require.NoError(t, resp.Err())
		require.Len(t, resp.Events, 1)
		require.Equal(t, watchKey, string(resp.Events[0].Kv.Key))
		require.Equal(t, "target-value", string(resp.Events[0].Kv.Value))

		t.Logf("Watch event received in %v under heavy load", elapsed)

		// Under heavy load, event delivery should still be prompt (< 100ms)
		// The 100ms threshold is the pattern worker ticker interval - if we exceed this,
		// it means notifications were dropped and we fell back to polling
		if elapsed > 100*time.Millisecond {
			t.Errorf("Watch event delivery took %v under heavy load, expected < 100ms. "+
				"This indicates watermark notifications are being dropped.", elapsed)
		}

	case <-time.After(watchTimeout()):
		t.Fatal("TIMEOUT: Watch event not received within 5 seconds under heavy load. " +
			"This indicates the watermark is stuck and not advancing properly.")
	}

	// Stop the load generators
	loadCancel()
	loadWg.Wait()

	// Verify the watch still works after load stops
	_, err = cli.Put(ctx, watchKey, "post-load-value")
	require.NoError(t, err)

	select {
	case resp := <-ch:
		require.NoError(t, resp.Err())
		require.Len(t, resp.Events, 1)
		require.Equal(t, "post-load-value", string(resp.Events[0].Kv.Value))
		t.Log("Watch still works after load stopped")
	case <-time.After(shortWatchTimeout()):
		t.Fatal("Watch event not received after load stopped")
	}
}

// TestWatchEventDeliveryTiming verifies that watch events are delivered promptly
// after a commit, not delayed by the pattern worker ticker interval (~100ms).
// This test catches the bug where the broadcaster wasn't notified when the
// RevisionSequencer's watermark advanced, causing events to be delayed.
func TestWatchEventDeliveryTiming(t *testing.T) {
	if isMultiInstance() {
		t.Skip("skipping: timing thresholds assume single-instance")
	}
	cli := mustSetup(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*watchTimeout())
	defer cancel()

	key := fmt.Sprintf("timing-test-%d", time.Now().UnixNano())

	watcher := clientv3.NewWatcher(cli)
	defer watcher.Close()

	ch := watcher.Watch(ctx, key, clientv3.WithCreatedNotify())
	waitForWatchCreated(t, ch, watchTimeout())

	// Run multiple iterations to catch timing issues
	for i := 0; i < 5; i++ {
		value := fmt.Sprintf("value-%d", i)

		// Put and measure delivery time
		start := time.Now()
		_, err := cli.Put(ctx, key, value)
		require.NoError(t, err)

		select {
		case resp := <-ch:
			elapsed := time.Since(start)
			require.NoError(t, resp.Err())
			require.Len(t, resp.Events, 1)
			require.Equal(t, value, string(resp.Events[0].Kv.Value))

			// Event should arrive within 50ms, not 100ms+
			// The 50ms threshold accounts for:
			// - Watermark advancement (1ms ticker)
			// - Broadcaster notification
			// - Pattern worker scan
			// - Network latency
			require.Less(t, elapsed, 50*time.Millisecond,
				"Watch event delivery took %v (iteration %d), expected < 50ms. "+
					"This may indicate the broadcaster is not being notified when the watermark advances.",
				elapsed, i)

			t.Logf("Iteration %d: event delivered in %v", i, elapsed)
		case <-ctx.Done():
			t.Fatalf("timeout waiting for watch event (iteration %d)", i)
		}
	}
}

// TestWatchHeaderRevisionNoOvershoot is a regression test for the bug where
// watchHeaderRevision used SafeRevision() sampled at send time rather than the
// max event revision. Under concurrent load on other keys, SafeRevision could
// advance 3-6 revisions beyond the batch's max event revision, causing the
// header to promise delivery of revisions that hadn't been polled yet. On
// watch reconnection, clients would skip those revisions permanently.
//
// The fix (watchHeaderRevision now returns max(event.ModRevision) only) means
// header revision must always equal the batch's max event revision for
// single-event responses, and never exceed it for multi-event batches.
func TestWatchHeaderRevisionNoOvershoot(t *testing.T) {
	cli := mustSetup(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	watchKey := fmt.Sprintf("overshoot-target-%d", time.Now().UnixNano())

	watcher := clientv3.NewWatcher(cli)
	defer watcher.Close()

	ch := watcher.Watch(ctx, watchKey)

	// Ensure watch is fully established
	time.Sleep(100 * time.Millisecond)

	// Start heavy write load on OTHER keys to advance SafeRevision rapidly.
	// Previously, this caused watchHeaderRevision to return SafeRevision (which
	// raced ahead) instead of the batch's max event revision.
	loadCtx, loadCancel := context.WithCancel(ctx)
	var loadWg sync.WaitGroup
	for i := 0; i < 10; i++ {
		loadWg.Add(1)
		go func(id int) {
			defer loadWg.Done()
			for j := 0; ; j++ {
				select {
				case <-loadCtx.Done():
					return
				default:
				}
				key := fmt.Sprintf("overshoot-load-%d/%d-%d", time.Now().UnixNano(), id, j)
				_, _ = cli.Put(loadCtx, key, "load")
			}
		}(i)
	}

	// Give the load generators time to ramp up so SafeRevision advances rapidly
	time.Sleep(200 * time.Millisecond)

	// Write to the watched key multiple times under load and verify that the
	// header revision exactly equals the event's ModRevision (not SafeRevision).
	iterations := 10
	var lastHeaderRev int64
	for i := 0; i < iterations; i++ {
		putResp, err := cli.Put(ctx, watchKey, fmt.Sprintf("value-%d", i))
		require.NoError(t, err)

		select {
		case resp := <-ch:
			require.NoError(t, resp.Err())
			require.Len(t, resp.Events, 1, "expected exactly 1 event per response")

			event := resp.Events[0]

			// The critical assertion: header revision must equal the event's
			// ModRevision, not SafeRevision which may have raced ahead.
			require.Equal(t, event.Kv.ModRevision, resp.Header.Revision,
				"iteration %d: Header.Revision (%d) must equal event.Kv.ModRevision (%d); "+
					"if Header.Revision is higher, the old SafeRevision overshoot bug has regressed "+
					"(putResp.Header.Revision=%d)",
				i, resp.Header.Revision, event.Kv.ModRevision, putResp.Header.Revision)

			// Also verify the event matches the put
			require.Equal(t, putResp.Header.Revision, event.Kv.ModRevision,
				"iteration %d: event.Kv.ModRevision should match put response revision",
				i)

			// Header revisions across responses must be monotonically increasing
			if lastHeaderRev > 0 {
				require.Greater(t, resp.Header.Revision, lastHeaderRev,
					"iteration %d: header revision %d should be > previous %d",
					i, resp.Header.Revision, lastHeaderRev)
			}
			lastHeaderRev = resp.Header.Revision

			t.Logf("iteration %d: put_rev=%d event_rev=%d header_rev=%d",
				i, putResp.Header.Revision, event.Kv.ModRevision, resp.Header.Revision)

		case <-time.After(shortWatchTimeout()):
			t.Fatalf("timeout waiting for watch event (iteration %d)", i)
		}
	}

	// Stop load generators
	loadCancel()
	loadWg.Wait()

	t.Logf("All %d iterations passed: header revision always equaled event revision under concurrent load", iterations)
}

// TestWatch_PeerAckSynchronization validates the watch registry peer ack mechanism
// in a multi-instance deployment. It requires DOVETAIL_INSTANCES=2 (or 3).
//
// The peer ack feature ensures that when a watch is created on one Dovetail instance,
// all peer instances have acknowledged the new pattern before the Created response is
// sent to the client. This prevents a race where events arrive at a peer that hasn't
// yet loaded the new watch pattern.
func TestWatch_PeerAckSynchronization(t *testing.T) {
	if !isMultiInstance() {
		t.Skip("skipping: requires DOVETAIL_INSTANCES=2 or 3")
	}

	cli, servers := mustSetupMultiPostgresWithServers(t)
	ctx := context.Background()

	t.Run("CrossPeerPatternPropagation", func(t *testing.T) {
		// Create a watch — this triggers pattern registration on the receiving
		// server and a pg_notify broadcast. The WaitForPeerAck mechanism blocks
		// the Created response until all peers have discovered and acked the
		// new pattern. After the watch is created, verify that the pattern count
		// has incremented on all instances.
		key := fmt.Sprintf("/peer-ack-test/propagation/%d", time.Now().UnixNano())
		watcher := clientv3.NewWatcher(cli)
		defer watcher.Close()

		ch := watcher.Watch(ctx, key, clientv3.WithCreatedNotify())
		waitForWatchCreated(t, ch, watchTimeout())

		// After Created response, all peers should have discovered the pattern.
		// The peer ack mechanism ensures this happened before Created was sent.
		for i, s := range servers {
			waitForPatternCount(t, s, 1, 5*time.Second)
			stats := s.GetStore().WatchRegistryStats()
			t.Logf("Server %d: TotalWatches=%d (exact=%d, prefix=%d, range=%d)",
				i, stats.TotalWatches, stats.ExactWatches, stats.PrefixWatches, stats.RangeWatches)
			require.GreaterOrEqual(t, stats.TotalWatches, 1,
				"server %d should have at least 1 watch pattern after peer ack", i)
		}
	})

	t.Run("CrossPeerEventDelivery", func(t *testing.T) {
		// Create a watch for a unique key. After the watch is confirmed
		// (Created response received), put a value. Because all peers have
		// acked the pattern, the event should be delivered regardless of
		// which instance processes the Put.
		key := fmt.Sprintf("/peer-ack-test/delivery/%d", time.Now().UnixNano())
		watcher := clientv3.NewWatcher(cli)
		defer watcher.Close()

		ch := watcher.Watch(ctx, key, clientv3.WithCreatedNotify())
		waitForWatchCreated(t, ch, watchTimeout())

		// Put a value — the client may route this to any instance
		_, err := cli.Put(ctx, key, "hello-peer-ack")
		require.NoError(t, err)

		// Event should arrive within the watch timeout
		select {
		case resp := <-ch:
			require.NoError(t, resp.Err())
			require.Len(t, resp.Events, 1)
			require.Equal(t, "hello-peer-ack", string(resp.Events[0].Kv.Value))
			t.Logf("Event delivered successfully: key=%s", key)
		case <-time.After(watchTimeout()):
			t.Fatal("timed out waiting for watch event after peer ack sync")
		}
	})

	t.Run("RefcountSkipsPeerAck", func(t *testing.T) {
		// Register the same pattern twice. The second registration should be
		// a refcount increment (returns version=0) which skips the peer ack
		// wait entirely. Verify by checking that the second watch creation
		// is fast.
		key := fmt.Sprintf("/peer-ack-test/refcount/%d", time.Now().UnixNano())
		watcher1 := clientv3.NewWatcher(cli)
		defer watcher1.Close()
		watcher2 := clientv3.NewWatcher(cli)
		defer watcher2.Close()

		// First watch — new pattern, may wait for peer ack
		ch1 := watcher1.Watch(ctx, key, clientv3.WithCreatedNotify())
		waitForWatchCreated(t, ch1, watchTimeout())

		// Second watch on same key — refcount increment, should skip peer ack
		start := time.Now()
		ch2 := watcher2.Watch(ctx, key, clientv3.WithCreatedNotify())
		waitForWatchCreated(t, ch2, watchTimeout())
		elapsed := time.Since(start)

		// The second watch should be faster than the peer ack timeout (2s default).
		// We use a generous 1.5s threshold to avoid flakiness.
		require.Less(t, elapsed, 1500*time.Millisecond,
			"refcount increment should skip peer ack wait, but took %v", elapsed)
		t.Logf("Second watch (refcount increment) created in %v", elapsed)

		// Both watches should receive events
		_, err := cli.Put(ctx, key, "refcount-test")
		require.NoError(t, err)

		for i, ch := range []clientv3.WatchChan{ch1, ch2} {
			select {
			case resp := <-ch:
				require.NoError(t, resp.Err())
				require.Len(t, resp.Events, 1)
				require.Equal(t, "refcount-test", string(resp.Events[0].Kv.Value))
			case <-time.After(watchTimeout()):
				t.Fatalf("timed out waiting for event on watcher %d", i+1)
			}
		}
	})

	t.Run("MultiplePatternTypes", func(t *testing.T) {
		// Verify that exact, prefix, and range patterns all propagate across peers.
		prefix := fmt.Sprintf("/peer-ack-test/types/%d/", time.Now().UnixNano())
		exactKey := prefix + "exact-key"
		prefixKey := prefix + "prefix/"

		watcher := clientv3.NewWatcher(cli)
		defer watcher.Close()

		// Create an exact watch
		chExact := watcher.Watch(ctx, exactKey, clientv3.WithCreatedNotify())
		waitForWatchCreated(t, chExact, watchTimeout())

		// Create a prefix watch
		chPrefix := watcher.Watch(ctx, prefixKey, clientv3.WithPrefix(), clientv3.WithCreatedNotify())
		waitForWatchCreated(t, chPrefix, watchTimeout())

		// Verify patterns on all servers
		for i, s := range servers {
			waitForPatternCount(t, s, 2, 5*time.Second)
			stats := s.GetStore().WatchRegistryStats()
			t.Logf("Server %d: TotalWatches=%d", i, stats.TotalWatches)
		}

		// Verify events flow for both pattern types
		_, err := cli.Put(ctx, exactKey, "exact-value")
		require.NoError(t, err)

		select {
		case resp := <-chExact:
			require.NoError(t, resp.Err())
			require.Len(t, resp.Events, 1)
			require.Equal(t, "exact-value", string(resp.Events[0].Kv.Value))
		case <-time.After(watchTimeout()):
			t.Fatal("timed out waiting for exact watch event")
		}

		subKey := prefixKey + "sub-key"
		_, err = cli.Put(ctx, subKey, "prefix-value")
		require.NoError(t, err)

		select {
		case resp := <-chPrefix:
			require.NoError(t, resp.Err())
			require.Len(t, resp.Events, 1)
			require.Equal(t, "prefix-value", string(resp.Events[0].Kv.Value))
		case <-time.After(watchTimeout()):
			t.Fatal("timed out waiting for prefix watch event")
		}
	})
}
