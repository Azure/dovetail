// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

// byteArena is a simple bump-pointer allocator that reduces GC pressure by
// batching many small []byte allocations into fewer large blocks. It is NOT
// safe for concurrent use and is intended to be scoped to a single operation
// (e.g., one pagination page in sendHistoricalEvents).
//
// After the arena is no longer referenced, all its blocks become eligible for
// GC as a unit — this is cheaper than tracking hundreds of individual slices.
type byteArena struct {
	block []byte // current block
	off   int    // next free offset in current block
	size  int    // block size for new allocations
}

// newByteArena creates an arena that allocates blocks of the given size.
// A typical block size of 64 KiB works well for replay pages of ~500 events
// with keys averaging ~100 bytes and values averaging ~50 bytes.
func newByteArena(blockSize int) *byteArena {
	return &byteArena{
		block: make([]byte, blockSize),
		size:  blockSize,
	}
}

// Copy copies src into the arena and returns a slice backed by the arena's
// block. If src is nil or empty, it returns nil (no allocation).
// If src is larger than the block size, it falls back to a standalone copy.
func (a *byteArena) Copy(src []byte) []byte {
	n := len(src)
	if n == 0 {
		return nil
	}

	// Oversized: allocate standalone (rare — keys/values > 64 KiB).
	if n > a.size {
		dst := make([]byte, n)
		copy(dst, src)
		return dst
	}

	// Current block full: allocate a new one.
	if a.off+n > len(a.block) {
		a.block = make([]byte, a.size)
		a.off = 0
	}

	dst := a.block[a.off : a.off+n : a.off+n] // cap == len to prevent accidental append aliasing
	copy(dst, src)
	a.off += n
	return dst
}
