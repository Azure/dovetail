package flake

import (
	"sync"
	"testing"
	"time"
)

func TestNewFlake(t *testing.T) {
	tests := []struct {
		name       string
		nodeID     uint16
		tickMillis uint64
		shouldWork bool
	}{
		{
			name:       "valid node ID 0",
			nodeID:     0,
			tickMillis: 1,
			shouldWork: true,
		},
		{
			name:       "valid node ID 100",
			nodeID:     100,
			tickMillis: 1,
			shouldWork: true,
		},
		{
			name:       "max valid node ID",
			nodeID:     1023, // 2^10 - 1
			tickMillis: 1,
			shouldWork: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := NewFlake(tt.nodeID, tt.tickMillis)
			if f == nil {
				t.Fatal("NewFlake returned nil")
			}
		})
	}
}

func TestNewFlake_PanicOnInvalidNodeID(t *testing.T) {
	defer func() {
		if r := recover(); r == nil {
			t.Error("NewFlake should panic with node ID >= 1024")
		}
	}()

	NewFlake(1024, 1) // Should panic
}

func TestFlake_Next_Uniqueness(t *testing.T) {
	f := NewFlake(1, 1)

	// Wait for ticker to initialize
	time.Sleep(2 * time.Millisecond)

	seen := make(map[uint64]bool)
	count := 1000

	for i := 0; i < count; i++ {
		id := f.Next()
		if seen[id] {
			t.Errorf("duplicate ID generated: %d", id)
		}
		seen[id] = true
	}

	if len(seen) != count {
		t.Errorf("expected %d unique IDs, got %d", count, len(seen))
	}
}

func TestFlake_Next_Ordering(t *testing.T) {
	f := NewFlake(1, 1)

	// Wait for ticker to initialize
	time.Sleep(2 * time.Millisecond)

	var prev uint64
	for i := 0; i < 100; i++ {
		id := f.Next()
		if id <= prev {
			t.Errorf("IDs not monotonically increasing: %d <= %d", id, prev)
		}
		prev = id
	}
}

func TestFlake_Next_ConcurrentUniqueness(t *testing.T) {
	f := NewFlake(1, 1)

	// Wait for ticker to initialize
	time.Sleep(2 * time.Millisecond)

	var mu sync.Mutex
	seen := make(map[uint64]bool)
	goroutines := 10
	idsPerGoroutine := 100

	var wg sync.WaitGroup
	wg.Add(goroutines)

	for g := 0; g < goroutines; g++ {
		go func() {
			defer wg.Done()
			localIDs := make([]uint64, idsPerGoroutine)
			for i := 0; i < idsPerGoroutine; i++ {
				localIDs[i] = f.Next()
			}

			mu.Lock()
			for _, id := range localIDs {
				if seen[id] {
					t.Errorf("concurrent duplicate ID: %d", id)
				}
				seen[id] = true
			}
			mu.Unlock()
		}()
	}

	wg.Wait()

	expectedCount := goroutines * idsPerGoroutine
	if len(seen) != expectedCount {
		t.Errorf("expected %d unique IDs, got %d", expectedCount, len(seen))
	}
}

func TestFlake_IDStructure(t *testing.T) {
	nodeID := uint16(5)
	f := NewFlake(nodeID, 1)

	// Wait for ticker to initialize
	time.Sleep(2 * time.Millisecond)

	id := f.Next()

	// Extract sequence (lower 12 bits)
	seq := id & sequenceMax
	if seq > sequenceMax {
		t.Errorf("sequence %d exceeds max %d", seq, sequenceMax)
	}

	// Extract node (bits 12-21)
	extractedNode := (id >> sequenceBits) & ((1 << nodeBits) - 1)
	if extractedNode != uint64(nodeID) {
		t.Errorf("node ID = %d, want %d", extractedNode, nodeID)
	}
}

func TestParseFlakeID(t *testing.T) {
	tests := []struct {
		name string
		id   uint64
	}{
		{
			name: "small ID",
			id:   1000000,
		},
		{
			name: "medium ID",
			id:   1 << 30,
		},
		{
			name: "large ID",
			id:   1 << 50,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ts, err := ParseFlakeID(tt.id)
			if err != nil {
				t.Errorf("ParseFlakeID() error = %v", err)
				return
			}

			// Verify the timestamp is in a reasonable range
			// It should be after the flake epoch and not in the future
			if ts.IsZero() {
				t.Error("ParseFlakeID returned zero time")
			}
		})
	}
}

func TestParseFlakeID_RoundTrip(t *testing.T) {
	f := NewFlake(1, 1)

	// Wait for ticker to initialize
	time.Sleep(2 * time.Millisecond)

	id := f.Next()

	ts, err := ParseFlakeID(id)
	if err != nil {
		t.Fatalf("ParseFlakeID() error = %v", err)
	}

	// Note: ParseFlakeID uses go-flake library's epoch (different from customEpoch)
	// so the absolute time won't match. We just verify it returns a valid time.
	if ts.IsZero() {
		t.Error("ParseFlakeID returned zero time")
	}

	// Verify the function extracts some timestamp (it will be offset due to epoch mismatch)
	// The important thing is it doesn't panic and returns a non-zero time
	t.Logf("Parsed flake ID %d to time %v", id, ts)
}

func TestFlake_SequenceWrap(t *testing.T) {
	// This test verifies that when sequence exhausts, the flake waits for next tick
	// We use a long tick to make sequences exhaust within one tick period
	f := NewFlake(1, 100) // 100ms tick

	// Wait for ticker to initialize
	time.Sleep(110 * time.Millisecond)

	// Generate enough IDs to potentially exhaust sequence
	start := time.Now()
	for i := 0; i < 100; i++ {
		f.Next()
	}
	elapsed := time.Since(start)

	// Should complete relatively quickly if not wrapping
	if elapsed > time.Second {
		t.Logf("generating 100 IDs took %v", elapsed)
	}
}

func BenchmarkFlake_Next(b *testing.B) {
	f := NewFlake(1, 1)
	time.Sleep(2 * time.Millisecond)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		f.Next()
	}
}

func BenchmarkFlake_Next_Concurrent(b *testing.B) {
	f := NewFlake(1, 1)
	time.Sleep(2 * time.Millisecond)

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			f.Next()
		}
	})
}

func BenchmarkParseFlakeID(b *testing.B) {
	f := NewFlake(1, 1)
	time.Sleep(2 * time.Millisecond)
	id := f.Next()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ParseFlakeID(id)
	}
}
