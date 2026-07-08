// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"fmt"
	"math/rand"
	"sort"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	"time"
)

// Tests for revision_sequencer.go - pure logic portions only (no DB dependencies)

// pendingHeapLen counts revisions completed above the current watermark in the
// completion ring (which replaced the old pendingHeap). Bounded scan window,
// large enough for unit tests and independent of nextRevision.
func pendingHeapLen(seq *RevisionSequencer) int {
	visible := seq.visibleRevision.Load()
	n := 0
	for rev := visible + 1; rev <= visible+8192; rev++ {
		if seq.completed[rev&completionRingMask].Load() == rev {
			n++
		}
	}
	return n
}

// pendingHeapContents returns revisions completed above the watermark, ascending.
func pendingHeapContents(seq *RevisionSequencer) []int64 {
	visible := seq.visibleRevision.Load()
	var out []int64
	for rev := visible + 1; rev <= visible+8192; rev++ {
		if seq.completed[rev&completionRingMask].Load() == rev {
			out = append(out, rev)
		}
	}
	return out
}

func TestRevisionSequencerStats(t *testing.T) {
	t.Parallel()

	t.Run("fields accessible", func(t *testing.T) {
		t.Parallel()
		stats := RevisionSequencerStats{
			VisibleRevision: 12345,
			NextRevision:    12350,
			UpperBound:      100000,
			InstanceID:      "test-instance-001",
			PendingHeapSize: 15,
			WatermarkGap:    0,
		}
		if stats.VisibleRevision != 12345 {
			t.Errorf("VisibleRevision = %d, want 12345", stats.VisibleRevision)
		}
		if stats.InstanceID != "test-instance-001" {
			t.Errorf("InstanceID = %s, want test-instance-001", stats.InstanceID)
		}
		if stats.NextRevision != 12350 {
			t.Errorf("NextRevision = %d, want 12350", stats.NextRevision)
		}
	})
}

func newTestRevisionSequencer() *RevisionSequencer {
	s := &RevisionSequencer{
		instanceID:              "test-instance",
		bumpThreshold:           DefaultBumpThreshold,
		bumpSize:                DefaultBumpSize,
		bumpCh:                  make(chan struct{}, 1),
		completed:               make([]atomic.Int64, completionRingSize),
		subscribers:             make([]chan int64, 0),
		watermarkSyncInterval:   WatermarkSyncInterval,
		stuckWatermarkThreshold: StuckWatermarkThreshold,
		stuckWatermarkTimeout:   StuckWatermarkTimeout,
	}
	return s
}

func TestRevisionSequencer_GetVisibleRevision(t *testing.T) {
	t.Parallel()

	t.Run("returns 0 initially", func(t *testing.T) {
		t.Parallel()
		seq := newTestRevisionSequencer()
		got := seq.GetVisibleRevision()
		if got != 0 {
			t.Errorf("GetVisibleRevision() = %d, want 0", got)
		}
	})

	t.Run("returns stored value after atomic store", func(t *testing.T) {
		t.Parallel()
		seq := newTestRevisionSequencer()
		seq.visibleRevision.Store(12345)
		got := seq.GetVisibleRevision()
		if got != 12345 {
			t.Errorf("GetVisibleRevision() = %d, want 12345", got)
		}
	})

	t.Run("handles large values", func(t *testing.T) {
		t.Parallel()
		seq := newTestRevisionSequencer()
		largeValue := int64(1<<62 - 1)
		seq.visibleRevision.Store(largeValue)
		got := seq.GetVisibleRevision()
		if got != largeValue {
			t.Errorf("GetVisibleRevision() = %d, want %d", got, largeValue)
		}
	})
}

func TestRevisionSequencer_SafeRevision(t *testing.T) {
	t.Parallel()

	t.Run("returns same as GetVisibleRevision", func(t *testing.T) {
		t.Parallel()
		seq := newTestRevisionSequencer()
		seq.visibleRevision.Store(54321)
		if seq.SafeRevision() != seq.GetVisibleRevision() {
			t.Errorf("SafeRevision() = %d, GetVisibleRevision() = %d, want equal",
				seq.SafeRevision(), seq.GetVisibleRevision())
		}
	})
}

func TestRevisionSequencer_Subscribe(t *testing.T) {
	t.Parallel()

	t.Run("subscribe returns a channel", func(t *testing.T) {
		t.Parallel()
		seq := newTestRevisionSequencer()

		ch := seq.Subscribe()
		if ch == nil {
			t.Error("Subscribe returned nil channel")
		}

		// Clean up
		seq.Unsubscribe(ch)
	})

	t.Run("subscriber receives watermark updates", func(t *testing.T) {
		t.Parallel()
		seq := newTestRevisionSequencer()
		seq.visibleRevision.Store(50)

		ch := seq.Subscribe()
		defer seq.Unsubscribe(ch)

		// Notify subscribers with new watermark
		seq.notifySubscribers(100)

		select {
		case val := <-ch:
			if val != 100 {
				t.Errorf("received %d, want 100", val)
			}
		case <-time.After(100 * time.Millisecond):
			t.Error("did not receive notification")
		}
	})

	t.Run("multiple subscribers all receive notifications", func(t *testing.T) {
		t.Parallel()
		seq := newTestRevisionSequencer()

		const numSubscribers = 5
		channels := make([]chan int64, numSubscribers)
		for i := 0; i < numSubscribers; i++ {
			channels[i] = seq.Subscribe()
		}
		defer func() {
			for _, ch := range channels {
				seq.Unsubscribe(ch)
			}
		}()

		// Notify all subscribers
		seq.notifySubscribers(100)

		// All should receive
		for i, ch := range channels {
			select {
			case val := <-ch:
				if val != 100 {
					t.Errorf("subscriber %d received %d, want 100", i, val)
				}
			case <-time.After(100 * time.Millisecond):
				t.Errorf("subscriber %d did not receive notification", i)
			}
		}
	})

	t.Run("non-blocking send when channel full", func(t *testing.T) {
		t.Parallel()
		seq := newTestRevisionSequencer()

		ch := seq.Subscribe()
		defer seq.Unsubscribe(ch)

		// Fill the channel (buffer size is 1)
		seq.notifySubscribers(100)

		// This should not block - second notification should be dropped
		done := make(chan struct{})
		go func() {
			seq.notifySubscribers(200)
			close(done)
		}()

		select {
		case <-done:
			// Good - notifySubscribers didn't block
		case <-time.After(100 * time.Millisecond):
			t.Error("notifySubscribers blocked on full channel")
		}

		// Should only receive first notification
		val := <-ch
		if val != 100 {
			t.Errorf("received %d, want 100", val)
		}
	})
}

func TestRevisionSequencer_Unsubscribe(t *testing.T) {
	t.Parallel()

	t.Run("unsubscribe removes and closes channel", func(t *testing.T) {
		t.Parallel()
		seq := newTestRevisionSequencer()

		ch := seq.Subscribe()
		seq.Unsubscribe(ch)

		// Channel should be closed
		_, ok := <-ch
		if ok {
			t.Error("channel should be closed after unsubscribe")
		}
	})

	t.Run("unsubscribe is safe to call twice", func(t *testing.T) {
		t.Parallel()
		seq := newTestRevisionSequencer()

		ch := seq.Subscribe()
		seq.Unsubscribe(ch)
		// Should not panic
		seq.Unsubscribe(ch)
	})

	t.Run("unsubscribe with unknown channel is safe", func(t *testing.T) {
		t.Parallel()
		seq := newTestRevisionSequencer()

		unknownCh := make(chan int64, 1)
		// Should not panic
		seq.Unsubscribe(unknownCh)
	})

	t.Run("unsubscribed channel does not receive notifications", func(t *testing.T) {
		t.Parallel()
		seq := newTestRevisionSequencer()

		ch1 := seq.Subscribe()
		ch2 := seq.Subscribe()

		seq.Unsubscribe(ch1)

		// Notify
		seq.notifySubscribers(100)

		// ch1 should be closed and not receive
		_, ok := <-ch1
		if ok {
			t.Error("ch1 should be closed")
		}

		// ch2 should receive
		select {
		case val := <-ch2:
			if val != 100 {
				t.Errorf("ch2 received %d, want 100", val)
			}
		case <-time.After(100 * time.Millisecond):
			t.Error("ch2 did not receive notification")
		}

		seq.Unsubscribe(ch2)
	})
}

func TestRevisionSequencer_notifySubscribers(t *testing.T) {
	t.Parallel()

	t.Run("sends to all subscribers", func(t *testing.T) {
		t.Parallel()
		seq := newTestRevisionSequencer()

		ch1 := seq.Subscribe()
		ch2 := seq.Subscribe()
		defer seq.Unsubscribe(ch1)
		defer seq.Unsubscribe(ch2)

		seq.notifySubscribers(100)

		// Both should receive
		select {
		case val := <-ch1:
			if val != 100 {
				t.Errorf("ch1 received %d, want 100", val)
			}
		case <-time.After(100 * time.Millisecond):
			t.Error("ch1 did not receive")
		}

		select {
		case val := <-ch2:
			if val != 100 {
				t.Errorf("ch2 received %d, want 100", val)
			}
		case <-time.After(100 * time.Millisecond):
			t.Error("ch2 did not receive")
		}
	})

	t.Run("handles no subscribers gracefully", func(t *testing.T) {
		t.Parallel()
		seq := newTestRevisionSequencer()

		// Should not panic with no subscribers
		seq.notifySubscribers(12345)
	})
}

func TestRevisionSequencer_MarkComplete(t *testing.T) {
	t.Parallel()

	t.Run("advances watermark when next revision", func(t *testing.T) {
		t.Parallel()
		seq := newTestRevisionSequencer()
		seq.visibleRevision.Store(99)

		// Mark revision 100 complete (next expected)
		seq.MarkComplete(100)

		// Watermark should advance to 100
		if seq.GetVisibleRevision() != 100 {
			t.Errorf("VisibleRevision = %d, want 100", seq.GetVisibleRevision())
		}
	})

	t.Run("adds to heap when not next revision", func(t *testing.T) {
		t.Parallel()
		seq := newTestRevisionSequencer()
		seq.visibleRevision.Store(99)

		// Mark revision 102 complete (not the next expected)
		seq.MarkComplete(102)

		// Watermark should stay at 99
		if seq.GetVisibleRevision() != 99 {
			t.Errorf("VisibleRevision = %d, want 99", seq.GetVisibleRevision())
		}

		// Heap should have one entry
		if pendingHeapLen(seq) != 1 {
			t.Errorf("pendingHeap length = %d, want 1", pendingHeapLen(seq))
		}
	})

	t.Run("ignores duplicate completions", func(t *testing.T) {
		t.Parallel()
		seq := newTestRevisionSequencer()
		seq.visibleRevision.Store(100)

		// Mark revision already past watermark
		seq.MarkComplete(99)

		// Watermark should stay at 100
		if seq.GetVisibleRevision() != 100 {
			t.Errorf("VisibleRevision = %d, want 100", seq.GetVisibleRevision())
		}

		// Heap should be empty
		if pendingHeapLen(seq) != 0 {
			t.Errorf("pendingHeap length = %d, want 0", pendingHeapLen(seq))
		}
	})

	t.Run("handles sequential completion", func(t *testing.T) {
		t.Parallel()
		seq := newTestRevisionSequencer()
		seq.visibleRevision.Store(99)

		// Mark revisions 100-105 complete individually
		for rev := int64(100); rev <= 105; rev++ {
			seq.MarkComplete(rev)
		}

		// Watermark should advance to 105
		if seq.GetVisibleRevision() != 105 {
			t.Errorf("VisibleRevision = %d, want 105", seq.GetVisibleRevision())
		}

		// Heap should be empty
		if pendingHeapLen(seq) != 0 {
			t.Errorf("pendingHeap length = %d, want 0", pendingHeapLen(seq))
		}
	})
}

func TestRevisionSequencer_MarkCompleteBatch(t *testing.T) {
	t.Parallel()

	t.Run("empty slice no-op", func(t *testing.T) {
		t.Parallel()
		seq := newTestRevisionSequencer()
		seq.visibleRevision.Store(99)

		seq.MarkCompleteBatch(nil)
		seq.MarkCompleteBatch([]int64{})

		if seq.GetVisibleRevision() != 99 {
			t.Errorf("VisibleRevision = %d, want 99", seq.GetVisibleRevision())
		}

		if pendingHeapLen(seq) != 0 {
			t.Errorf("pendingHeap length = %d, want 0", pendingHeapLen(seq))
		}
	})

	t.Run("single revision advances watermark", func(t *testing.T) {
		t.Parallel()
		seq := newTestRevisionSequencer()
		seq.visibleRevision.Store(99)

		seq.MarkCompleteBatch([]int64{100})

		if seq.GetVisibleRevision() != 100 {
			t.Errorf("VisibleRevision = %d, want 100", seq.GetVisibleRevision())
		}
	})

	t.Run("contiguous batch advances through all revisions", func(t *testing.T) {
		t.Parallel()
		seq := newTestRevisionSequencer()
		seq.visibleRevision.Store(99)

		revisions := make([]int64, 0, 100)
		for rev := int64(100); rev < 200; rev++ {
			revisions = append(revisions, rev)
		}

		seq.MarkCompleteBatch(revisions)

		if seq.GetVisibleRevision() != 199 {
			t.Errorf("VisibleRevision = %d, want 199", seq.GetVisibleRevision())
		}

		if pendingHeapLen(seq) != 0 {
			t.Errorf("pendingHeap length = %d, want 0", pendingHeapLen(seq))
		}
	})

	t.Run("out of order batch advances through all contiguous revisions", func(t *testing.T) {
		t.Parallel()
		seq := newTestRevisionSequencer()
		seq.visibleRevision.Store(99)

		seq.MarkCompleteBatch([]int64{105, 100, 102, 101, 103, 104})

		if seq.GetVisibleRevision() != 105 {
			t.Errorf("VisibleRevision = %d, want 105", seq.GetVisibleRevision())
		}
	})

	t.Run("batch with gap keeps later revisions pending", func(t *testing.T) {
		t.Parallel()
		seq := newTestRevisionSequencer()
		seq.visibleRevision.Store(99)

		seq.MarkCompleteBatch([]int64{100, 101, 103, 104})

		if seq.GetVisibleRevision() != 101 {
			t.Errorf("VisibleRevision = %d, want 101", seq.GetVisibleRevision())
		}

		if pendingHeapLen(seq) != 2 {
			t.Fatalf("pendingHeap length = %d, want 2", pendingHeapLen(seq))
		}
		got := pendingHeapContents(seq)
		sort.Slice(got, func(i, j int) bool { return got[i] < got[j] })
		want := []int64{103, 104}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("pendingHeap = %v, want %v", got, want)
			}
		}
	})

	t.Run("skips already visible revisions", func(t *testing.T) {
		t.Parallel()
		seq := newTestRevisionSequencer()
		seq.visibleRevision.Store(99)

		seq.MarkCompleteBatch([]int64{50, 99, 100, 101})

		if seq.GetVisibleRevision() != 101 {
			t.Errorf("VisibleRevision = %d, want 101", seq.GetVisibleRevision())
		}
	})

	t.Run("deduplicates repeated revisions", func(t *testing.T) {
		t.Parallel()
		seq := newTestRevisionSequencer()
		seq.visibleRevision.Store(99)

		seq.MarkCompleteBatch([]int64{100, 100, 101})

		if seq.GetVisibleRevision() != 101 {
			t.Errorf("VisibleRevision = %d, want 101", seq.GetVisibleRevision())
		}

		if pendingHeapLen(seq) != 0 {
			t.Errorf("pendingHeap length = %d, want 0", pendingHeapLen(seq))
		}
	})

	t.Run("stale heap duplicates do not wedge watermark", func(t *testing.T) {
		t.Parallel()
		seq := newTestRevisionSequencer()
		seq.visibleRevision.Store(99)

		seq.MarkComplete(100)
		seq.MarkComplete(100)
		seq.MarkCompleteBatch([]int64{101, 102})

		if seq.GetVisibleRevision() != 102 {
			t.Errorf("VisibleRevision = %d, want 102", seq.GetVisibleRevision())
		}

		if pendingHeapLen(seq) != 0 {
			t.Errorf("pendingHeap length = %d, want 0", pendingHeapLen(seq))
		}
	})

	t.Run("notifies subscribers once per batch", func(t *testing.T) {
		t.Parallel()
		seq := newTestRevisionSequencer()
		seq.visibleRevision.Store(99)
		ch := seq.Subscribe()
		defer seq.Unsubscribe(ch)

		seq.MarkCompleteBatch([]int64{100, 101, 102, 103})

		select {
		case got := <-ch:
			if got != 103 {
				t.Errorf("subscriber got %d, want 103", got)
			}
		case <-time.After(100 * time.Millisecond):
			t.Fatal("subscriber did not receive notification")
		}

		select {
		case got := <-ch:
			t.Fatalf("subscriber got unexpected extra notification %d", got)
		case <-time.After(20 * time.Millisecond):
		}
	})

	t.Run("interleaves with single MarkComplete", func(t *testing.T) {
		t.Parallel()
		seq := newTestRevisionSequencer()
		seq.visibleRevision.Store(99)

		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			seq.MarkCompleteBatch([]int64{100, 102, 103, 104})
		}()
		go func() {
			defer wg.Done()
			seq.MarkComplete(101)
		}()
		wg.Wait()

		if seq.GetVisibleRevision() != 104 {
			t.Errorf("VisibleRevision = %d, want 104", seq.GetVisibleRevision())
		}
	})
}

func TestRevisionSequencer_MarkCompleteBatch_WakesWaiters(t *testing.T) {
	t.Parallel()
	seq := newTestRevisionSequencer()
	seq.visibleRevision.Store(99)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	const waiters = 50
	var wg sync.WaitGroup
	ready := make(chan struct{}, waiters)
	errs := make(chan error, waiters)

	for i := 0; i < waiters; i++ {
		rev := int64(100 + i)
		wg.Add(1)
		go func() {
			defer wg.Done()
			ready <- struct{}{}
			errs <- seq.WaitForRevision(ctx, rev)
		}()
	}

	for i := 0; i < waiters; i++ {
		<-ready
	}

	revisions := make([]int64, 0, waiters)
	for rev := int64(100); rev < 100+waiters; rev++ {
		revisions = append(revisions, rev)
	}
	seq.MarkCompleteBatch(revisions)

	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("WaitForRevision() error = %v, want nil", err)
		}
	}
}

func TestRevisionSequencer_advanceWatermark(t *testing.T) {
	t.Parallel()

	t.Run("advances through contiguous revisions", func(t *testing.T) {
		t.Parallel()
		seq := newTestRevisionSequencer()
		seq.visibleRevision.Store(99)

		// Add revisions 100, 101, 102 to heap (out of order to test heap)
		seq.markSlot(int64(102))
		seq.markSlot(int64(100))
		seq.markSlot(int64(101))

		// Advance watermark
		seq.tryAdvance()

		// Watermark should advance to 102
		if seq.GetVisibleRevision() != 102 {
			t.Errorf("VisibleRevision = %d, want 102", seq.GetVisibleRevision())
		}

		// Heap should be empty
		if pendingHeapLen(seq) != 0 {
			t.Errorf("pendingHeap length = %d, want 0", pendingHeapLen(seq))
		}
	})

	t.Run("stops at gap", func(t *testing.T) {
		t.Parallel()
		seq := newTestRevisionSequencer()
		seq.visibleRevision.Store(99)

		// Add revisions 100, 102, 103 (gap at 101)
		seq.markSlot(int64(100))
		seq.markSlot(int64(102))
		seq.markSlot(int64(103))

		// Advance watermark
		seq.tryAdvance()

		// Watermark should stop at 100 (gap at 101)
		if seq.GetVisibleRevision() != 100 {
			t.Errorf("VisibleRevision = %d, want 100", seq.GetVisibleRevision())
		}

		// Heap should have 102 and 103
		if pendingHeapLen(seq) != 2 {
			t.Errorf("pendingHeap length = %d, want 2", pendingHeapLen(seq))
		}
	})
}

func TestRevisionSequencer_WaitForRevision(t *testing.T) {
	t.Parallel()

	t.Run("fast path returns immediately", func(t *testing.T) {
		t.Parallel()
		seq := newTestRevisionSequencer()
		seq.visibleRevision.Store(100)

		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()

		if err := seq.WaitForRevision(ctx, 100); err != nil {
			t.Fatalf("WaitForRevision() error = %v, want nil", err)
		}
	})

	t.Run("wakes on watermark advance", func(t *testing.T) {
		t.Parallel()
		seq := newTestRevisionSequencer()
		seq.visibleRevision.Store(99)

		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()

		done := make(chan error, 1)
		go func() {
			done <- seq.WaitForRevision(ctx, 100)
		}()

		seq.MarkComplete(100)

		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("WaitForRevision() error = %v, want nil", err)
			}
		case <-ctx.Done():
			t.Fatal("WaitForRevision did not wake after watermark advance")
		}
	})

	t.Run("many concurrent waiters", func(t *testing.T) {
		t.Parallel()
		seq := newTestRevisionSequencer()
		seq.visibleRevision.Store(99)

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		const waiters = 200
		var wg sync.WaitGroup
		errs := make(chan error, waiters)
		for i := 0; i < waiters; i++ {
			rev := int64(100 + i%25)
			wg.Add(1)
			go func() {
				defer wg.Done()
				errs <- seq.WaitForRevision(ctx, rev)
			}()
		}

		for rev := int64(100); rev < 125; rev++ {
			seq.MarkComplete(rev)
		}

		wg.Wait()
		close(errs)

		for err := range errs {
			if err != nil {
				t.Fatalf("WaitForRevision() error = %v, want nil", err)
			}
		}
	})

	t.Run("context cancellation", func(t *testing.T) {
		t.Parallel()
		seq := newTestRevisionSequencer()
		seq.visibleRevision.Store(99)

		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() {
			done <- seq.WaitForRevision(ctx, 100)
		}()

		cancel()

		select {
		case err := <-done:
			if err != context.Canceled {
				t.Fatalf("WaitForRevision() error = %v, want %v", err, context.Canceled)
			}
		case <-time.After(time.Second):
			t.Fatal("WaitForRevision did not return after context cancellation")
		}
	})
}

func TestRevisionSequencer_WaitForRevisionNoMissedWakeup(t *testing.T) {
	t.Parallel()

	seq := newTestRevisionSequencer()
	seq.visibleRevision.Store(0)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	const iterations = 1000
	for rev := int64(1); rev <= iterations; rev++ {
		done := make(chan error, 1)
		go func(rev int64) {
			done <- seq.WaitForRevision(ctx, rev)
		}(rev)

		seq.MarkComplete(rev)

		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("WaitForRevision(%d) error = %v, want nil", rev, err)
			}
		case <-ctx.Done():
			t.Fatalf("WaitForRevision(%d) missed wakeup", rev)
		}
	}
}

func TestRevisionSequencer_Stats(t *testing.T) {
	t.Parallel()

	t.Run("returns current state", func(t *testing.T) {
		t.Parallel()
		seq := &RevisionSequencer{
			instanceID:    "test-instance-123",
			bumpThreshold: DefaultBumpThreshold,
			bumpSize:      DefaultBumpSize,
			bumpCh:        make(chan struct{}, 1),
			completed:     make([]atomic.Int64, completionRingSize),
		}
		seq.visibleRevision.Store(99999)
		seq.nextRevision.Store(100000)
		seq.upperBound.Store(200000)

		stats := seq.Stats()

		if stats.VisibleRevision != 99999 {
			t.Errorf("VisibleRevision = %d, want 99999", stats.VisibleRevision)
		}
		if stats.InstanceID != "test-instance-123" {
			t.Errorf("InstanceID = %s, want test-instance-123", stats.InstanceID)
		}
		if stats.NextRevision != 100000 {
			t.Errorf("NextRevision = %d, want 100000", stats.NextRevision)
		}
		if stats.UpperBound != 200000 {
			t.Errorf("UpperBound = %d, want 200000", stats.UpperBound)
		}
	})

	t.Run("counts pending revisions", func(t *testing.T) {
		t.Parallel()
		seq := &RevisionSequencer{
			instanceID:    "test",
			bumpThreshold: DefaultBumpThreshold,
			bumpSize:      DefaultBumpSize,
			bumpCh:        make(chan struct{}, 1),
			completed:     make([]atomic.Int64, completionRingSize),
		}

		seq.nextRevision.Store(103)
		seq.markSlot(int64(100))
		seq.markSlot(int64(101))
		seq.markSlot(int64(102))

		stats := seq.Stats()

		if stats.PendingHeapSize != 3 {
			t.Errorf("PendingHeapSize = %d, want 3", stats.PendingHeapSize)
		}
	})

	t.Run("calculates watermark gap", func(t *testing.T) {
		t.Parallel()
		seq := &RevisionSequencer{
			instanceID:    "test",
			bumpThreshold: DefaultBumpThreshold,
			bumpSize:      DefaultBumpSize,
			bumpCh:        make(chan struct{}, 1),
			completed:     make([]atomic.Int64, completionRingSize),
		}
		seq.visibleRevision.Store(100)
		seq.nextRevision.Store(106)

		// Revision 105 completed with a gap of 4 (101,102,103,104 missing)
		seq.markSlot(int64(105))

		stats := seq.Stats()

		if stats.WatermarkGap != 4 {
			t.Errorf("WatermarkGap = %d, want 4", stats.WatermarkGap)
		}
	})
}

func TestNewRevisionSequencer(t *testing.T) {
	t.Parallel()

	t.Run("creates sequencer with instanceID", func(t *testing.T) {
		t.Parallel()
		// Can't test with nil pool in production, but we can verify struct is created
		seq := NewRevisionSequencer(nil, "my-instance")
		require.NotNil(t, seq, "NewRevisionSequencer returned nil")
		if seq.instanceID != "my-instance" {
			t.Errorf("instanceID = %s, want my-instance", seq.instanceID)
		}
		if seq.bumpThreshold != DefaultBumpThreshold {
			t.Errorf("bumpThreshold = %d, want %d", seq.bumpThreshold, DefaultBumpThreshold)
		}
		if seq.bumpSize != DefaultBumpSize {
			t.Errorf("bumpSize = %d, want %d", seq.bumpSize, DefaultBumpSize)
		}
		if seq.completed == nil {
			t.Error("pendingHeap should be initialized")
		}
	})
}

// Test constants are defined
func TestSequencerConstants(t *testing.T) {
	t.Parallel()

	t.Run("DefaultBumpSize is positive", func(t *testing.T) {
		t.Parallel()
		if DefaultBumpSize <= 0 {
			t.Errorf("DefaultBumpSize = %d, want positive", DefaultBumpSize)
		}
	})

	t.Run("DefaultBumpThreshold is positive", func(t *testing.T) {
		t.Parallel()
		if DefaultBumpThreshold <= 0 {
			t.Errorf("DefaultBumpThreshold = %d, want positive", DefaultBumpThreshold)
		}
	})

	t.Run("WatermarkSyncInterval is reasonable", func(t *testing.T) {
		t.Parallel()
		if WatermarkSyncInterval <= 0 {
			t.Errorf("WatermarkSyncInterval = %v, want positive", WatermarkSyncInterval)
		}
		if WatermarkSyncInterval > time.Second {
			t.Errorf("WatermarkSyncInterval = %v, seems too long", WatermarkSyncInterval)
		}
	})

	t.Run("StuckWatermarkThreshold is reasonable", func(t *testing.T) {
		t.Parallel()
		if StuckWatermarkThreshold <= 0 {
			t.Errorf("StuckWatermarkThreshold = %d, want positive", StuckWatermarkThreshold)
		}
	})

	t.Run("StuckWatermarkTimeout is reasonable", func(t *testing.T) {
		t.Parallel()
		if StuckWatermarkTimeout <= 0 {
			t.Errorf("StuckWatermarkTimeout = %v, want positive", StuckWatermarkTimeout)
		}
		if StuckWatermarkTimeout > time.Minute {
			t.Errorf("StuckWatermarkTimeout = %v, seems too long", StuckWatermarkTimeout)
		}
	})
}

// ============================================================================
// Concurrency Tests
// ============================================================================

// setupTestSequencerWithUpperBound creates a sequencer with a pre-configured upper bound
// for testing allocation without database access
func setupTestSequencerWithUpperBound(start, upperBound int64) *RevisionSequencer {
	seq := newTestRevisionSequencer()
	seq.nextRevision.Store(start - 1) // Next allocation will be 'start'
	seq.upperBound.Store(upperBound)
	seq.visibleRevision.Store(start - 1)
	return seq
}

func TestRevisionSequencer_ConcurrentAllocationCorrectness(t *testing.T) {
	t.Parallel()

	const numGoroutines = 100
	const allocationsPerGoroutine = 1000

	seq := setupTestSequencerWithUpperBound(1, int64(numGoroutines*allocationsPerGoroutine*2))

	var wg sync.WaitGroup
	allRevisions := make(chan int64, numGoroutines*allocationsPerGoroutine)
	allEndRevisions := make(chan int64, numGoroutines*allocationsPerGoroutine)

	wg.Add(numGoroutines)
	for g := 0; g < numGoroutines; g++ {
		go func() {
			defer wg.Done()
			for i := 0; i < allocationsPerGoroutine; i++ {
				start, count, endRev, err := seq.AllocateRevisions(context.TODO(), 1)
				if err != nil {
					t.Errorf("AllocateRevisions failed: %v", err)
					return
				}
				if count != 1 {
					t.Errorf("expected 1 revision, got %d", count)
					return
				}
				allRevisions <- start
				allEndRevisions <- endRev
			}
		}()
	}

	wg.Wait()
	close(allRevisions)
	close(allEndRevisions)

	// Collect all revisions
	revisions := make([]int64, 0, numGoroutines*allocationsPerGoroutine)
	for rev := range allRevisions {
		revisions = append(revisions, rev)
	}

	// Verify count
	expectedCount := numGoroutines * allocationsPerGoroutine
	if len(revisions) != expectedCount {
		t.Errorf("got %d revisions, want %d", len(revisions), expectedCount)
	}

	// Sort and verify uniqueness (no duplicates)
	sort.Slice(revisions, func(i, j int) bool { return revisions[i] < revisions[j] })
	for i := 1; i < len(revisions); i++ {
		if revisions[i] == revisions[i-1] {
			t.Errorf("duplicate revision: %d", revisions[i])
		}
	}

	// Verify contiguity (no gaps)
	for i := 1; i < len(revisions); i++ {
		if revisions[i] != revisions[i-1]+1 {
			t.Errorf("gap in revisions: %d -> %d", revisions[i-1], revisions[i])
		}
	}

	// Mark all revisions complete to allow watermark advancement
	for endRev := range allEndRevisions {
		seq.MarkComplete(endRev)
	}
}

func TestRevisionSequencer_ConcurrentCommitAbandonRace(t *testing.T) {
	t.Parallel()

	const numRevisions = 1000

	seq := setupTestSequencerWithUpperBound(1, int64(numRevisions+100))

	// Pre-allocate all revisions
	endRevisions := make([]int64, numRevisions)
	for i := 0; i < numRevisions; i++ {
		_, _, endRev, err := seq.AllocateRevisions(context.TODO(), 1)
		if err != nil {
			t.Fatalf("AllocateRevisions failed: %v", err)
		}
		endRevisions[i] = endRev
	}

	// Randomly mark each revision complete from different goroutines
	// (commit and abandon are the same operation now - both call MarkComplete)
	var wg sync.WaitGroup
	wg.Add(numRevisions)

	for i := 0; i < numRevisions; i++ {
		go func(idx int) {
			defer wg.Done()
			seq.MarkComplete(endRevisions[idx])
		}(i)
	}

	wg.Wait()

	// Watermark should have advanced to the end
	watermark := seq.GetVisibleRevision()
	if watermark != int64(numRevisions) {
		t.Errorf("watermark = %d, want %d", watermark, numRevisions)
	}

	// Heap should be empty
	heapCount := pendingHeapLen(seq)

	if heapCount != 0 {
		t.Errorf("leaked revisions in heap: %d", heapCount)
	}
}

func TestRevisionSequencer_AllocationUnderContention(t *testing.T) {
	// This test is designed to be run with -race flag
	t.Parallel()

	const numGoroutines = 50
	const opsPerGoroutine = 500

	// Each op can allocate up to 5 revisions, so we need 50*500*5 = 125000 max
	seq := setupTestSequencerWithUpperBound(1, int64(numGoroutines*opsPerGoroutine*10))

	var wg sync.WaitGroup
	wg.Add(numGoroutines)

	for g := 0; g < numGoroutines; g++ {
		go func() {
			defer wg.Done()
			for i := 0; i < opsPerGoroutine; i++ {
				// Allocate
				start, count, endRev, err := seq.AllocateRevisions(context.TODO(), rand.Intn(5)+1)
				if err != nil {
					return
				}
				if count == 0 {
					continue
				}

				// Mark every allocated revision complete (the real contract:
				// all allocated revisions are always committed or abandoned).
				for rev := start; rev <= endRev; rev++ {
					seq.MarkComplete(rev)
				}
			}
		}()
	}

	wg.Wait()

	// Should not have panicked or deadlocked
}

func TestRevisionSequencer_WatermarkAdvancementCorrectness(t *testing.T) {
	t.Parallel()

	const numRevisions = 100

	seq := setupTestSequencerWithUpperBound(1, int64(numRevisions+100))

	// Allocate revisions from multiple goroutines
	endRevisions := make([]int64, numRevisions)
	var mu sync.Mutex
	var wg sync.WaitGroup

	wg.Add(numRevisions)
	for i := 0; i < numRevisions; i++ {
		go func(idx int) {
			defer wg.Done()
			_, _, endRev, err := seq.AllocateRevisions(context.TODO(), 1)
			if err != nil {
				t.Errorf("AllocateRevisions failed: %v", err)
				return
			}
			mu.Lock()
			endRevisions[idx] = endRev
			mu.Unlock()
		}(i)
	}
	wg.Wait()

	// Sort revisions for ordered access
	sort.Slice(endRevisions, func(i, j int) bool { return endRevisions[i] < endRevisions[j] })

	// Mark complete in random order
	order := rand.Perm(numRevisions)
	for _, idx := range order {
		seq.MarkComplete(endRevisions[idx])
	}

	// Watermark should reach the max
	watermark := seq.GetVisibleRevision()
	if watermark != int64(numRevisions) {
		t.Errorf("watermark = %d, want %d", watermark, numRevisions)
	}
}

// ============================================================================
// Revision Lifecycle Tests
// ============================================================================

func TestRevisionSequencer_NoSkippedRevisions(t *testing.T) {
	t.Parallel()

	const numRevisions = 10000

	seq := setupTestSequencerWithUpperBound(1, int64(numRevisions+100))

	// Allocate and mark complete all revisions sequentially
	for i := 0; i < numRevisions; i++ {
		_, _, endRev, err := seq.AllocateRevisions(context.TODO(), 1)
		if err != nil {
			t.Fatalf("AllocateRevisions failed: %v", err)
		}
		seq.MarkComplete(endRev)
	}

	// Watermark should equal final revision
	watermark := seq.GetVisibleRevision()
	if watermark != int64(numRevisions) {
		t.Errorf("watermark = %d, want %d", watermark, numRevisions)
	}

	// pendingHeap should be empty
	heapCount := pendingHeapLen(seq)

	if heapCount != 0 {
		t.Errorf("pendingHeap has %d entries, want 0", heapCount)
	}
}

func TestRevisionSequencer_NoLeakedRevisions(t *testing.T) {
	t.Parallel()

	const numRevisions = 100

	seq := setupTestSequencerWithUpperBound(1, int64(numRevisions+100))

	// Allocate revisions and mark all complete
	// (commit and abandon are now the same - both call MarkComplete)
	for i := 0; i < numRevisions; i++ {
		_, _, endRev, err := seq.AllocateRevisions(context.TODO(), 1)
		if err != nil {
			t.Fatalf("AllocateRevisions failed: %v", err)
		}
		seq.MarkComplete(endRev)
	}

	// All revisions should be cleaned up
	heapCount := pendingHeapLen(seq)

	if heapCount != 0 {
		t.Errorf("pendingHeap has %d entries, want 0", heapCount)
	}

	// Watermark should reach final revision
	watermark := seq.GetVisibleRevision()
	if watermark != int64(numRevisions) {
		t.Errorf("watermark = %d, want %d", watermark, numRevisions)
	}
}

func TestRevisionSequencer_OutOfOrderCommit(t *testing.T) {
	t.Parallel()

	seq := setupTestSequencerWithUpperBound(1, 100)

	// Allocate 5 revisions
	endRevisions := make([]int64, 5)
	for i := 0; i < 5; i++ {
		_, _, endRev, err := seq.AllocateRevisions(context.TODO(), 1)
		if err != nil {
			t.Fatalf("AllocateRevisions failed: %v", err)
		}
		endRevisions[i] = endRev
	}

	// Mark complete in order: 3, 1, 5, 2, 4 (0-indexed: 2, 0, 4, 1, 3)
	// After marking revision 3: revisions 1,2 still pending, watermark stays at 0
	// After marking revision 1: revision 2 still pending, watermark advances to 1
	// After marking revision 5: revisions 2,4 still pending, watermark stays at 1
	// After marking revision 2: revision 4 still pending, watermark advances to 3
	// After marking revision 4: all complete, watermark advances to 5
	completeOrder := []int{2, 0, 4, 1, 3}
	expectedWatermarks := []int64{0, 1, 1, 3, 5} // After each completion

	for i, idx := range completeOrder {
		seq.MarkComplete(endRevisions[idx])

		watermark := seq.GetVisibleRevision()
		if watermark != expectedWatermarks[i] {
			t.Errorf("after committing revision %d: watermark = %d, want %d",
				idx+1, watermark, expectedWatermarks[i])
		}
	}
}

func TestRevisionSequencer_GapHandling(t *testing.T) {
	t.Parallel()

	seq := setupTestSequencerWithUpperBound(1, 100)

	// Allocate 3 revisions
	endRevisions := make([]int64, 3)
	for i := 0; i < 3; i++ {
		_, _, endRev, err := seq.AllocateRevisions(context.TODO(), 1)
		if err != nil {
			t.Fatalf("AllocateRevisions failed: %v", err)
		}
		endRevisions[i] = endRev
	}

	// Mark complete 1 and 3, leave 2 pending
	seq.MarkComplete(endRevisions[0])
	seq.MarkComplete(endRevisions[2])

	// Watermark should stop at 1
	watermark := seq.GetVisibleRevision()
	if watermark != 1 {
		t.Errorf("watermark = %d, want 1", watermark)
	}

	// Mark complete 2
	seq.MarkComplete(endRevisions[1])

	// Watermark should advance to 3
	watermark = seq.GetVisibleRevision()
	if watermark != 3 {
		t.Errorf("watermark = %d, want 3", watermark)
	}
}

// ============================================================================
// Edge Case Tests
// ============================================================================

func TestRevisionSequencer_SingleRevisionAllocation(t *testing.T) {
	t.Parallel()

	const count = 1000

	seq := setupTestSequencerWithUpperBound(1, int64(count+100))

	prev := int64(0)
	for i := 0; i < count; i++ {
		start, cnt, endRev, err := seq.AllocateRevisions(context.TODO(), 1)
		if err != nil {
			t.Fatalf("AllocateRevisions failed: %v", err)
		}
		if cnt != 1 {
			t.Fatalf("expected 1 revision, got %d", cnt)
		}

		// Verify sequential
		if start != prev+1 {
			t.Errorf("revision %d: got %d, want %d", i, start, prev+1)
		}
		prev = start

		// Verify endRev matches start for single allocation
		if endRev != start {
			t.Errorf("endRev %d != start %d for single allocation", endRev, start)
		}

		seq.MarkComplete(endRev)
	}
}

func TestRevisionSequencer_LargeBatchAllocation(t *testing.T) {
	t.Parallel()

	const batchSize = 10000

	seq := setupTestSequencerWithUpperBound(1, int64(batchSize+100))

	start, count, endRev, err := seq.AllocateRevisions(context.TODO(), batchSize)
	if err != nil {
		t.Fatalf("AllocateRevisions failed: %v", err)
	}

	// Verify count
	if count != batchSize {
		t.Errorf("got %d revisions, want %d", count, batchSize)
	}

	// Verify start is 1
	if start != 1 {
		t.Errorf("start = %d, want 1", start)
	}

	// Verify endRev
	if endRev != int64(batchSize) {
		t.Errorf("endRev = %d, want %d", endRev, batchSize)
	}

	for rev := start; rev <= endRev; rev++ {
		seq.MarkComplete(rev)
	}
}

func TestRevisionSequencer_ZeroAllocation(t *testing.T) {
	t.Parallel()

	seq := setupTestSequencerWithUpperBound(1, 100)

	start, count, endRev, err := seq.AllocateRevisions(context.TODO(), 0)
	if err != nil {
		t.Errorf("AllocateRevisions(0) failed: %v", err)
	}
	if start != 0 || count != 0 {
		t.Errorf("expected start=0 count=0, got start=%d count=%d", start, count)
	}
	if endRev != 0 {
		t.Errorf("expected endRev=0, got %d", endRev)
	}
}

func TestRevisionSequencer_NegativeAllocation(t *testing.T) {
	t.Parallel()

	seq := setupTestSequencerWithUpperBound(1, 100)

	start, count, endRev, err := seq.AllocateRevisions(context.TODO(), -5)
	if err != nil {
		t.Errorf("AllocateRevisions(-5) failed: %v", err)
	}
	if start != 0 || count != 0 {
		t.Errorf("expected start=0 count=0, got start=%d count=%d", start, count)
	}
	if endRev != 0 {
		t.Errorf("expected endRev=0, got %d", endRev)
	}
}

// ============================================================================
// Stress Tests
// ============================================================================

func TestRevisionSequencer_HighThroughputAllocation(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping stress test in short mode")
	}
	t.Parallel()

	const numGoroutines = 10
	const allocationsPerGoroutine = 100000

	seq := setupTestSequencerWithUpperBound(1, int64(numGoroutines*allocationsPerGoroutine*2))

	var totalAllocated atomic.Int64
	var wg sync.WaitGroup
	wg.Add(numGoroutines)

	start := time.Now()

	for g := 0; g < numGoroutines; g++ {
		go func() {
			defer wg.Done()
			localCount := int64(0)
			for i := 0; i < allocationsPerGoroutine; i++ {
				_, count, endRev, err := seq.AllocateRevisions(context.TODO(), 1)
				if err != nil {
					return
				}
				if count > 0 {
					localCount++
					seq.MarkComplete(endRev)
				}
			}
			totalAllocated.Add(localCount)
		}()
	}

	wg.Wait()
	elapsed := time.Since(start)

	total := totalAllocated.Load()
	throughput := float64(total) / elapsed.Seconds()

	t.Logf("Allocated %d revisions in %v (%.0f/sec)", total, elapsed, throughput)

	// Verify count
	expected := int64(numGoroutines * allocationsPerGoroutine)
	if total != expected {
		t.Errorf("total allocated = %d, want %d", total, expected)
	}

	// Verify cleanup
	remaining := pendingHeapLen(seq)

	if remaining != 0 {
		t.Errorf("leaked revisions in heap: %d", remaining)
	}
}

func TestRevisionSequencer_MixedWorkload(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping stress test in short mode")
	}
	t.Parallel()

	const duration = 5 * time.Second
	const numGoroutines = 20

	seq := setupTestSequencerWithUpperBound(1, 1<<30) // Large block

	ctx, cancel := context.WithTimeout(context.Background(), duration)
	defer cancel()

	var wg sync.WaitGroup
	var opsCount atomic.Int64

	// Start worker goroutines
	wg.Add(numGoroutines)
	for g := 0; g < numGoroutines; g++ {
		go func() {
			defer wg.Done()
			for {
				select {
				case <-ctx.Done():
					return
				default:
				}

				// Allocate
				n := rand.Intn(10) + 1
				start, count, endRev, err := seq.AllocateRevisions(context.TODO(), n)
				if err != nil {
					continue
				}
				if count == 0 {
					continue
				}

				// Random delay to simulate work
				if rand.Intn(100) < 10 {
					time.Sleep(time.Microsecond * time.Duration(rand.Intn(100)))
				}

				// Mark every allocated revision complete (the real contract).
				for rev := start; rev <= endRev; rev++ {
					seq.MarkComplete(rev)
				}

				opsCount.Add(1)
			}
		}()
	}

	wg.Wait()

	ops := opsCount.Load()
	throughput := float64(ops) / duration.Seconds()
	t.Logf("Completed %d operations in %v (%.0f ops/sec)", ops, duration, throughput)
}

// ============================================================================
// Benchmarks for Lock Contention
// ============================================================================

func BenchmarkAllocateRevisions_Serial(b *testing.B) {
	seq := setupTestSequencerWithUpperBound(1, int64(b.N*2))

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		_, count, endRev, _ := seq.AllocateRevisions(context.TODO(), 1)
		if count > 0 {
			seq.MarkComplete(endRev)
		}
	}
}

func BenchmarkAllocateRevisions_Parallel(b *testing.B) {
	seq := setupTestSequencerWithUpperBound(1, int64(b.N*100))

	b.ResetTimer()
	b.ReportAllocs()

	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_, count, endRev, _ := seq.AllocateRevisions(context.TODO(), 1)
			if count > 0 {
				seq.MarkComplete(endRev)
			}
		}
	})
}

func BenchmarkAllocateRevisions_BatchOf10(b *testing.B) {
	seq := setupTestSequencerWithUpperBound(1, int64(b.N*20))

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		start, count, endRev, _ := seq.AllocateRevisions(context.TODO(), 10)
		if count > 0 {
			for rev := start; rev <= endRev; rev++ {
				seq.MarkComplete(rev)
			}
		}
	}
}

func BenchmarkMarkComplete(b *testing.B) {
	seq := setupTestSequencerWithUpperBound(1, int64(b.N*2))

	// Pre-allocate revisions
	endRevisions := make([]int64, b.N)
	for i := 0; i < b.N; i++ {
		_, _, endRev, _ := seq.AllocateRevisions(context.TODO(), 1)
		endRevisions[i] = endRev
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		seq.MarkComplete(endRevisions[i])
	}
}

func BenchmarkMarkCompleteBatch(b *testing.B) {
	for _, batchSize := range []int{1, 32, 500, 2000, 5000} {
		b.Run(fmt.Sprintf("batch_%d", batchSize), func(b *testing.B) {
			totalRevisions := b.N * batchSize
			seq := setupTestSequencerWithUpperBound(1, int64(totalRevisions+1))
			revisions := make([]int64, batchSize)

			b.ResetTimer()
			b.ReportAllocs()

			for i := 0; i < b.N; i++ {
				start := int64(i*batchSize + 1)
				for j := 0; j < batchSize; j++ {
					revisions[j] = start + int64(j)
				}
				seq.MarkCompleteBatch(revisions)
			}
		})
	}
}

func BenchmarkWaitForRevision_Concurrent(b *testing.B) {
	for _, waiters := range []int{1, 32, 256} {
		b.Run(fmt.Sprintf("waiters_%d", waiters), func(b *testing.B) {
			activeWaiters := waiters
			if b.N < activeWaiters {
				activeWaiters = b.N
			}

			seq := setupTestSequencerWithUpperBound(1, int64(b.N+activeWaiters+1))
			ctx := context.Background()
			ready := make(chan struct{}, activeWaiters)
			done := make(chan struct{}, activeWaiters)
			var nextRevision atomic.Int64
			nextRevision.Store(1)

			for i := 0; i < activeWaiters; i++ {
				go func() {
					for {
						rev := nextRevision.Add(1) - 1
						if rev > int64(b.N) {
							done <- struct{}{}
							return
						}
						ready <- struct{}{}
						if err := seq.WaitForRevision(ctx, rev); err != nil {
							b.Errorf("WaitForRevision() error = %v", err)
							done <- struct{}{}
							return
						}
					}
				}()
			}

			for i := 0; i < activeWaiters; i++ {
				<-ready
			}

			b.ResetTimer()
			b.ReportAllocs()

			for rev := int64(1); rev <= int64(b.N); rev++ {
				seq.MarkComplete(rev)
				if int(rev)+activeWaiters <= b.N {
					<-ready
				}
			}

			for i := 0; i < activeWaiters; i++ {
				<-done
			}
		})
	}
}

// ============================================================================
// Stuck Watermark Detection Tests
// ============================================================================

func TestRevisionSequencer_StuckWatermarkDetection(t *testing.T) {
	t.Parallel()

	t.Run("no recovery when heap is small", func(t *testing.T) {
		t.Parallel()
		seq := newTestRevisionSequencer()
		seq.visibleRevision.Store(100)
		seq.lastVisibleRevision = 100
		seq.lastAdvanceTime = time.Now().Add(-time.Minute) // Long ago
		seq.nextRevision.Store(107)                        // small gap, below threshold

		// Add a few revisions to heap (below threshold)
		seq.markSlot(int64(105))
		seq.markSlot(int64(106))

		// Should not trigger recovery (heap too small)
		seq.detectAndRecoverStuckWatermark()

		// Watermark should not have changed
		if seq.GetVisibleRevision() != 100 {
			t.Errorf("VisibleRevision = %d, want 100", seq.GetVisibleRevision())
		}
	})

	t.Run("no recovery when recently advanced", func(t *testing.T) {
		t.Parallel()
		seq := newTestRevisionSequencer()
		seq.visibleRevision.Store(100)
		seq.lastVisibleRevision = 100
		seq.lastAdvanceTime = time.Now() // Just now
		seq.nextRevision.Store(102 + StuckWatermarkThreshold + 100)

		// Add many revisions to heap (above threshold)
		for i := int64(102); i < 102+StuckWatermarkThreshold+100; i++ {
			seq.markSlot(i)
		}

		// Should not trigger recovery (advanced recently)
		seq.detectAndRecoverStuckWatermark()

		// Watermark should not have changed
		if seq.GetVisibleRevision() != 100 {
			t.Errorf("VisibleRevision = %d, want 100", seq.GetVisibleRevision())
		}
	})

	t.Run("recovery fills gap and advances watermark", func(t *testing.T) {
		t.Parallel()
		seq := newTestRevisionSequencer()
		seq.visibleRevision.Store(100)
		seq.lastVisibleRevision = 100
		seq.lastAdvanceTime = time.Now().Add(-time.Minute) // Long ago
		seq.nextRevision.Store(105 + StuckWatermarkThreshold + 100)

		// Add many revisions starting at 105 (gap at 101-104)
		for i := int64(105); i < 105+StuckWatermarkThreshold+100; i++ {
			seq.markSlot(i)
		}
		heapSizeBefore := pendingHeapLen(seq)

		// Trigger recovery
		seq.detectAndRecoverStuckWatermark()

		// Watermark should have advanced past the gap
		watermark := seq.GetVisibleRevision()
		if watermark <= 104 {
			t.Errorf("VisibleRevision = %d, should be > 104", watermark)
		}

		// Heap should be smaller (gap filled and popped)
		heapSizeAfter := pendingHeapLen(seq)

		if heapSizeAfter >= heapSizeBefore {
			t.Errorf("heap size should have decreased: before=%d, after=%d", heapSizeBefore, heapSizeAfter)
		}
	})

	t.Run("no recovery triggered when no gap", func(t *testing.T) {
		t.Parallel()
		seq := newTestRevisionSequencer()
		seq.visibleRevision.Store(100)
		seq.lastVisibleRevision = 100
		seq.lastAdvanceTime = time.Now().Add(-time.Minute) // Long ago
		seq.nextRevision.Store(101 + StuckWatermarkThreshold + 100)

		// Add many revisions starting at 101 (no gap - heap min is next expected)
		for i := int64(101); i < 101+StuckWatermarkThreshold+100; i++ {
			seq.markSlot(i)
		}

		// When there's no gap, detectAndRecoverStuckWatermark should not trigger
		// because gapSize would be 0
		seq.detectAndRecoverStuckWatermark()

		// The watermark won't advance from detectAndRecoverStuckWatermark because
		// gapSize check (heapMin - currentVisible - 1 = 101 - 100 - 1 = 0) fails
		// This is correct - normal watermark advancement handles this case
		watermark := seq.GetVisibleRevision()
		if watermark != 100 {
			t.Errorf("VisibleRevision = %d, want 100 (no recovery should trigger)", watermark)
		}
	})
}

func TestRevisionSequencer_WatermarkGapStats(t *testing.T) {
	t.Parallel()

	t.Run("reports zero gap when heap empty", func(t *testing.T) {
		t.Parallel()
		seq := newTestRevisionSequencer()
		seq.visibleRevision.Store(100)

		stats := seq.Stats()
		if stats.WatermarkGap != 0 {
			t.Errorf("WatermarkGap = %d, want 0", stats.WatermarkGap)
		}
	})

	t.Run("reports zero gap when no gap exists", func(t *testing.T) {
		t.Parallel()
		seq := newTestRevisionSequencer()
		seq.visibleRevision.Store(100)
		seq.nextRevision.Store(102)

		// Add next expected revision (101)
		seq.markSlot(int64(101))

		stats := seq.Stats()
		if stats.WatermarkGap != 0 {
			t.Errorf("WatermarkGap = %d, want 0", stats.WatermarkGap)
		}
	})

	t.Run("reports correct gap size", func(t *testing.T) {
		t.Parallel()
		seq := newTestRevisionSequencer()
		seq.visibleRevision.Store(100)
		seq.nextRevision.Store(111)

		// Add revision 110 (gap of 9: 101-109)
		seq.markSlot(int64(110))

		stats := seq.Stats()
		if stats.WatermarkGap != 9 {
			t.Errorf("WatermarkGap = %d, want 9", stats.WatermarkGap)
		}
	})
}

// TestRevisionSequencer_RingWraparound validates that the completion ring's
// modular slot indexing and full-revision exact-match are correct across the
// ring boundary (revision N aliases slot 0).
func TestRevisionSequencer_RingWraparound(t *testing.T) {
	t.Parallel()

	t.Run("advances across the ring boundary", func(t *testing.T) {
		t.Parallel()
		seq := newTestRevisionSequencer()
		base := int64(completionRingSize) // one full wrap: base&mask == 0
		seq.visibleRevision.Store(base - 2)
		seq.nextRevision.Store(base + 3)

		seq.MarkComplete(base - 1) // slot (base-1)&mask
		seq.MarkComplete(base)     // slot 0 (wrapped)
		seq.MarkComplete(base + 1) // slot 1 (wrapped)

		if got := seq.GetVisibleRevision(); got != base+1 {
			t.Fatalf("VisibleRevision = %d, want %d", got, base+1)
		}
	})

	t.Run("stale aliased slot does not falsely advance", func(t *testing.T) {
		t.Parallel()
		seq := newTestRevisionSequencer()
		seq.nextRevision.Store(int64(completionRingSize) * 2)

		// Leave a stale mark for revision 5 in slot 5 (never advanced past it).
		seq.markSlot(5)

		// Jump the watermark to just below the aliasing revision (ringSize+5).
		base := int64(completionRingSize) + 4
		seq.visibleRevision.Store(base)

		// Must NOT advance: slot for base+1 (== ringSize+5, index 5) holds the
		// stale value 5, which != base+1, so the exact-match guard rejects it.
		seq.tryAdvance()
		if got := seq.GetVisibleRevision(); got != base {
			t.Fatalf("watermark falsely advanced to %d from a stale aliased slot", got)
		}

		// Marking the real revision overwrites the stale slot and advances.
		seq.MarkComplete(base + 1)
		if got := seq.GetVisibleRevision(); got != base+1 {
			t.Fatalf("VisibleRevision = %d, want %d", got, base+1)
		}
	})
}

// TestRevisionSequencer_ConcurrentContiguity marks a large contiguous range of
// revisions complete from many goroutines in shuffled order and asserts the
// watermark reaches the top. This exercises the lock-free single-walker advance
// including the lost-wakeup re-check (run under -race). No final drain is issued
// on purpose: if the watermark is left short, a completion was stranded.
func TestRevisionSequencer_ConcurrentContiguity(t *testing.T) {
	t.Parallel()
	const total = 50000
	seq := newTestRevisionSequencer()
	seq.visibleRevision.Store(0)
	seq.nextRevision.Store(total + 1)

	perm := rand.Perm(total) // 0..total-1
	const workers = 16
	var wg sync.WaitGroup
	chunk := (total + workers - 1) / workers
	for w := 0; w < workers; w++ {
		lo := w * chunk
		hi := lo + chunk
		if hi > total {
			hi = total
		}
		wg.Add(1)
		go func(lo, hi int) {
			defer wg.Done()
			for i := lo; i < hi; i++ {
				seq.MarkComplete(int64(perm[i]) + 1) // 1..total
			}
		}(lo, hi)
	}
	wg.Wait()

	if got := seq.GetVisibleRevision(); got != total {
		t.Fatalf("VisibleRevision = %d, want %d (a completion was stranded by the concurrent advance)", got, total)
	}
}

// BenchmarkMarkComplete_Concurrent measures many concurrent producers marking
// revisions complete — the workload the completion ring replaced the global
// mutex to scale.
func BenchmarkMarkComplete_Concurrent(b *testing.B) {
	seq := newTestRevisionSequencer()
	seq.nextRevision.Store(int64(b.N) + 2)
	var ctr atomic.Int64
	b.ResetTimer()
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			seq.MarkComplete(ctr.Add(1))
		}
	})
}
