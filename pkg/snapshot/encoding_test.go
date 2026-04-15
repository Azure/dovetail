// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package snapshot

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRevToBytes(t *testing.T) {
	tests := []struct {
		name string
		main int64
		sub  int64
	}{
		{"zero revision", 0, 0},
		{"simple revision", 100, 0},
		{"with sub-revision", 100, 5},
		{"large revision", 1000000000, 1000},
		{"max values", 9223372036854775807, 9223372036854775807}, // max int64
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Encode
			key := RevToBytes(tt.main, tt.sub)
			assert.Len(t, key, RevisionKeyLen)

			// Decode
			gotMain, gotSub, isTombstone, err := BytesToRev(key)
			require.NoError(t, err)
			assert.Equal(t, tt.main, gotMain)
			assert.Equal(t, tt.sub, gotSub)
			assert.False(t, isTombstone)
		})
	}
}

func TestRevToBytesTombstone(t *testing.T) {
	tests := []struct {
		name string
		main int64
		sub  int64
	}{
		{"zero tombstone", 0, 0},
		{"simple tombstone", 100, 0},
		{"tombstone with sub", 100, 5},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Encode as tombstone
			key := RevToBytesTombstone(tt.main, tt.sub)
			assert.Len(t, key, RevisionKeyTombstoneLen)

			// Decode
			gotMain, gotSub, isTombstone, err := BytesToRev(key)
			require.NoError(t, err)
			assert.Equal(t, tt.main, gotMain)
			assert.Equal(t, tt.sub, gotSub)
			assert.True(t, isTombstone)
		})
	}
}

func TestBytesToRevErrors(t *testing.T) {
	tests := []struct {
		name string
		key  []byte
	}{
		{"empty key", []byte{}},
		{"too short", []byte{1, 2, 3}},
		{"bad separator", func() []byte {
			key := make([]byte, 17)
			key[8] = 'x' // wrong separator
			return key
		}()},
		{"wrong length (19 bytes)", make([]byte, 19)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, _, _, err := BytesToRev(tt.key)
			assert.Error(t, err)
		})
	}
}

func TestEncodeDecodeUint64(t *testing.T) {
	tests := []uint64{0, 1, 100, 1000000, 18446744073709551615}

	for _, val := range tests {
		encoded := EncodeUint64(val)
		assert.Len(t, encoded, 8)

		decoded, err := DecodeUint64(encoded)
		require.NoError(t, err)
		assert.Equal(t, val, decoded)
	}
}

func TestEncodeDecodeInt64(t *testing.T) {
	tests := []int64{0, 1, -1, 100, -100, 9223372036854775807, -9223372036854775808}

	for _, val := range tests {
		encoded := EncodeInt64(val)
		assert.Len(t, encoded, 8)

		decoded, err := DecodeInt64(encoded)
		require.NoError(t, err)
		assert.Equal(t, val, decoded)
	}
}

func TestLeaseIDConversion(t *testing.T) {
	tests := []int64{0, 1, 100, 1234567890123456789}

	for _, val := range tests {
		encoded := LeaseIDToBytes(val)
		assert.Len(t, encoded, 8)

		decoded, err := BytesToLeaseID(encoded)
		require.NoError(t, err)
		assert.Equal(t, val, decoded)
	}
}

func TestRevisionKeyOrdering(t *testing.T) {
	// Revision keys should sort in revision order due to big-endian encoding
	keys := [][]byte{
		RevToBytes(1, 0),
		RevToBytes(1, 1),
		RevToBytes(2, 0),
		RevToBytes(10, 0),
		RevToBytes(100, 0),
	}

	for i := 0; i < len(keys)-1; i++ {
		assert.True(t, string(keys[i]) < string(keys[i+1]),
			"key %d should sort before key %d", i, i+1)
	}
}
