// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestByteArena_Copy(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		blockSize int
		input     []byte
		wantNil   bool
	}{
		{
			name:      "nil input returns nil",
			blockSize: 64,
			input:     nil,
			wantNil:   true,
		},
		{
			name:      "empty input returns nil",
			blockSize: 64,
			input:     []byte{},
			wantNil:   true,
		},
		{
			name:      "small copy",
			blockSize: 256,
			input:     []byte("hello"),
		},
		{
			name:      "exact block size",
			blockSize: 5,
			input:     []byte("abcde"),
		},
		{
			name:      "oversized falls back to standalone",
			blockSize: 4,
			input:     []byte("toolarge"),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			a := newByteArena(tt.blockSize)
			got := a.Copy(tt.input)
			if tt.wantNil {
				assert.Nil(t, got)
			} else {
				require.NotNil(t, got)
				assert.Equal(t, tt.input, got)
				// Verify it's an independent copy — mutating source must not affect result.
				if len(tt.input) > 0 {
					orig := make([]byte, len(tt.input))
					copy(orig, tt.input)
					tt.input[0] = 0xFF
					assert.Equal(t, orig, got, "arena copy must not alias source")
				}
			}
		})
	}
}

func TestByteArena_MultipleCopies(t *testing.T) {
	t.Parallel()

	a := newByteArena(32)

	// These should all fit in the first block (5+6+5 = 16 < 32).
	s1 := a.Copy([]byte("hello"))
	s2 := a.Copy([]byte("world!"))
	s3 := a.Copy([]byte("12345"))

	assert.Equal(t, []byte("hello"), s1)
	assert.Equal(t, []byte("world!"), s2)
	assert.Equal(t, []byte("12345"), s3)

	// All three should share the same underlying block.
	assert.Equal(t, 16, a.off)
}

func TestByteArena_BlockRollover(t *testing.T) {
	t.Parallel()

	a := newByteArena(8)

	s1 := a.Copy([]byte("abcdefgh")) // exactly fills block
	assert.Equal(t, []byte("abcdefgh"), s1)
	assert.Equal(t, 8, a.off)

	s2 := a.Copy([]byte("xy")) // triggers new block
	assert.Equal(t, []byte("xy"), s2)
	assert.Equal(t, 2, a.off) // offset in new block
}

func TestByteArena_CapPreventsAliasing(t *testing.T) {
	t.Parallel()

	a := newByteArena(64)

	s1 := a.Copy([]byte("aaa"))
	s2 := a.Copy([]byte("bbb"))

	// Appending to s1 must not overwrite s2's data.
	s1Extended := append(s1, 'X')
	assert.Equal(t, []byte("bbb"), s2, "append to s1 must not corrupt s2")
	assert.Equal(t, []byte("aaaX"), s1Extended)
}
