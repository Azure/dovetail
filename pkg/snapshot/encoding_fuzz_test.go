// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package snapshot

import (
	"testing"
)

// FuzzBytesToRev feeds arbitrary bytes into BytesToRev to ensure it never
// panics on malformed input.
func FuzzBytesToRev(f *testing.F) {
	if testing.Short() {
		f.Skip("skipping fuzz test in -short mode")
	}

	// Seed corpus: known-good revision keys
	f.Add(RevToBytes(0, 0))
	f.Add(RevToBytes(1, 0))
	f.Add(RevToBytes(100, 5))
	f.Add(RevToBytes(9223372036854775807, 9223372036854775807)) // max int64
	f.Add(RevToBytesTombstone(0, 0))
	f.Add(RevToBytesTombstone(100, 5))

	// Edge cases
	f.Add([]byte{})
	f.Add([]byte{1, 2, 3})
	f.Add(make([]byte, 16))  // one byte too short
	f.Add(make([]byte, 19))  // one byte too long (invalid)
	f.Add(make([]byte, 100)) // much too long

	f.Fuzz(func(t *testing.T, data []byte) {
		main, sub, isTombstone, err := BytesToRev(data)
		if err != nil {
			return // expected for malformed input
		}

		// If decode succeeded, verify round-trip
		var reencoded []byte
		if isTombstone {
			reencoded = RevToBytesTombstone(main, sub)
		} else {
			reencoded = RevToBytes(main, sub)
		}

		main2, sub2, isTombstone2, err := BytesToRev(reencoded)
		if err != nil {
			t.Fatalf("round-trip decode failed: %v", err)
		}
		if main2 != main {
			t.Errorf("main: got %d, want %d", main2, main)
		}
		if sub2 != sub {
			t.Errorf("sub: got %d, want %d", sub2, sub)
		}
		if isTombstone2 != isTombstone {
			t.Errorf("isTombstone: got %v, want %v", isTombstone2, isTombstone)
		}
	})
}

// FuzzRevisionRoundTrip verifies that encoding and decoding revisions produces
// identical results for any valid input combination.
func FuzzRevisionRoundTrip(f *testing.F) {
	if testing.Short() {
		f.Skip("skipping fuzz test in -short mode")
	}

	f.Add(int64(0), int64(0), false)
	f.Add(int64(1), int64(0), false)
	f.Add(int64(100), int64(5), false)
	f.Add(int64(9223372036854775807), int64(9223372036854775807), false)
	f.Add(int64(0), int64(0), true)
	f.Add(int64(100), int64(5), true)
	f.Add(int64(1000000000), int64(1000), true)

	f.Fuzz(func(t *testing.T, main, sub int64, isTombstone bool) {
		// Encode
		var encoded []byte
		if isTombstone {
			encoded = RevToBytesTombstone(main, sub)
		} else {
			encoded = RevToBytes(main, sub)
		}

		// Decode
		gotMain, gotSub, gotTombstone, err := BytesToRev(encoded)
		if err != nil {
			t.Fatalf("BytesToRev failed: %v", err)
		}

		// Verify
		if gotMain != main {
			t.Errorf("main: got %d, want %d", gotMain, main)
		}
		if gotSub != sub {
			t.Errorf("sub: got %d, want %d", gotSub, sub)
		}
		if gotTombstone != isTombstone {
			t.Errorf("isTombstone: got %v, want %v", gotTombstone, isTombstone)
		}
	})
}
