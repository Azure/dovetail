// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"testing"
)

// FuzzDecodeRangePattern feeds arbitrary bytes into decodeRangePattern to ensure
// it never panics on malformed input.
func FuzzDecodeRangePattern(f *testing.F) {
	if testing.Short() {
		f.Skip("skipping fuzz test in -short mode")
	}

	// Seed corpus: encode known-good range patterns
	patterns := []struct {
		start, end []byte
	}{
		{[]byte("/registry/pods/"), []byte("/registry/pods0")},
		{[]byte("a"), []byte("b")},
		{[]byte("key"), []byte("key\x00")},
		{[]byte{}, []byte{}},
		{[]byte("start"), []byte("start\xff")},
	}

	for _, p := range patterns {
		encoded := encodeRangePattern(p.start, p.end)
		f.Add(encoded)
	}

	// Edge cases
	f.Add([]byte{})
	f.Add([]byte{0, 1})       // too short, only partial start length
	f.Add([]byte{0, 0, 0, 0}) // zero-length start and end
	f.Add([]byte{0, 5, 1, 2}) // start length says 5 but only 2 bytes available
	f.Add(make([]byte, 3))    // too short for even the minimum header
	f.Add(make([]byte, 100))  // large buffer with zero values

	f.Fuzz(func(t *testing.T, data []byte) {
		start, end, err := decodeRangePattern(data)
		if err != nil {
			return // expected for malformed input
		}

		// If decode succeeded, verify round-trip stability
		reencoded := encodeRangePattern(start, end)
		start2, end2, err := decodeRangePattern(reencoded)
		if err != nil {
			t.Fatalf("round-trip decode failed: %v", err)
		}
		if string(start2) != string(start) {
			t.Errorf("start: got %q, want %q", start2, start)
		}
		if string(end2) != string(end) {
			t.Errorf("end: got %q, want %q", end2, end)
		}
	})
}
