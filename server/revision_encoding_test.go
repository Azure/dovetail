// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"bytes"
	"math"
	"testing"

	"github.com/Azure/dovetail/proto/etcd/mvccpb"
)

// TestPackInt64UnpackInt64 tests round-trip serialization of int64 values
func TestPackInt64UnpackInt64(t *testing.T) {
	tests := []struct {
		name  string
		value int64
	}{
		{"zero", 0},
		{"one", 1},
		{"negative one", -1},
		{"positive small", 42},
		{"negative small", -42},
		{"max int64", math.MaxInt64},
		{"min int64", math.MinInt64},
		{"large positive", 1 << 62},
		{"large negative", -(1 << 62)},
		{"alternating bits", 0x5555555555555555},
		{"all ones except sign", 0x7FFFFFFFFFFFFFFF},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			buf := make([]byte, 8)
			packInt64(buf, tt.value)
			got := unpackInt64(buf)
			if got != tt.value {
				t.Errorf("round-trip failed: packInt64/unpackInt64(%d) = %d", tt.value, got)
			}
		})
	}
}

// TestPackUint16UnpackUint16 tests round-trip serialization of uint16 values
func TestPackUint16UnpackUint16(t *testing.T) {
	tests := []struct {
		name  string
		value uint16
	}{
		{"zero", 0},
		{"one", 1},
		{"max uint16", math.MaxUint16},
		{"mid value", 32768},
		{"small value", 255},
		{"alternating bits", 0x5555},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			buf := make([]byte, 2)
			packUint16(buf, tt.value)
			got := unpackUint16(buf)
			if got != tt.value {
				t.Errorf("round-trip failed: packUint16/unpackUint16(%d) = %d", tt.value, got)
			}
		})
	}
}

// TestPackUint32UnpackUint32 tests round-trip serialization of uint32 values
func TestPackUint32UnpackUint32(t *testing.T) {
	tests := []struct {
		name  string
		value uint32
	}{
		{"zero", 0},
		{"one", 1},
		{"max uint32", math.MaxUint32},
		{"mid value", 1 << 16},
		{"small value", 255},
		{"alternating bits", 0x55555555},
		{"large value", 0xDEADBEEF},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			buf := make([]byte, 4)
			packUint32(buf, tt.value)
			got := unpackUint32(buf)
			if got != tt.value {
				t.Errorf("round-trip failed: packUint32/unpackUint32(%d) = %d", tt.value, got)
			}
		})
	}
}

// TestPackRevisionEntry tests packing RevisionEntry structs
func TestPackRevisionEntry(t *testing.T) {
	tests := []struct {
		name  string
		entry *RevisionEntry
	}{
		{
			name: "minimal entry",
			entry: &RevisionEntry{
				Revision:       1,
				CreateRevision: 1,
				ModRevision:    1,
				Version:        1,
				Lease:          0,
				Key:            []byte("key"),
				EventID:        100,
				PrevEventID:    0,
				Type:           mvccpb.PUT,
				Value:          []byte("value"),
			},
		},
		{
			name: "entry with all fields",
			entry: &RevisionEntry{
				Revision:       100,
				CreateRevision: 50,
				ModRevision:    100,
				Version:        5,
				Lease:          12345,
				Key:            []byte("/registry/pods/default/nginx"),
				EventID:        999,
				PrevEventID:    998,
				Type:           mvccpb.PUT,
				Value:          []byte(`{"apiVersion":"v1","kind":"Pod"}`),
			},
		},
		{
			name: "delete event",
			entry: &RevisionEntry{
				Revision:       200,
				CreateRevision: 100,
				ModRevision:    200,
				Version:        10,
				Lease:          0,
				Key:            []byte("deleted-key"),
				EventID:        500,
				PrevEventID:    499,
				Type:           mvccpb.DELETE,
				Value:          nil,
			},
		},
		{
			name: "empty variable fields",
			entry: &RevisionEntry{
				Revision:       1,
				CreateRevision: 1,
				ModRevision:    1,
				Version:        1,
				Lease:          0,
				Key:            nil,
				EventID:        0,
				PrevEventID:    0,
				Type:           mvccpb.PUT,
				Value:          nil,
			},
		},
		{
			name: "max int64 values",
			entry: &RevisionEntry{
				Revision:       math.MaxInt64,
				CreateRevision: math.MaxInt64,
				ModRevision:    math.MaxInt64,
				Version:        math.MaxInt64,
				Lease:          math.MaxInt64,
				Key:            []byte("k"),
				EventID:        math.MaxInt64,
				PrevEventID:    math.MaxInt64,
				Type:           mvccpb.PUT,
				Value:          []byte("v"),
			},
		},
		{
			name: "negative revision",
			entry: &RevisionEntry{
				Revision:       -1,
				CreateRevision: -1,
				ModRevision:    -1,
				Version:        -1,
				Lease:          -1,
				Key:            []byte("neg"),
				EventID:        -1,
				PrevEventID:    0,
				Type:           mvccpb.PUT,
				Value:          []byte("negative"),
			},
		},
		{
			name: "binary data in value",
			entry: &RevisionEntry{
				Revision:       42,
				CreateRevision: 42,
				ModRevision:    42,
				Version:        1,
				Lease:          0,
				Key:            []byte("binary"),
				EventID:        42,
				PrevEventID:    0,
				Type:           mvccpb.PUT,
				Value:          []byte{0x00, 0x01, 0xFF, 0xFE, 0x80, 0x7F},
			},
		},
		{
			name: "unicode key and value",
			entry: &RevisionEntry{
				Revision:       99,
				CreateRevision: 99,
				ModRevision:    99,
				Version:        1,
				Lease:          0,
				Key:            []byte("ключ/キー/鍵"),
				EventID:        99,
				PrevEventID:    0,
				Type:           mvccpb.PUT,
				Value:          []byte("значение/値/值"),
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			packed := PackRevisionEntry(tt.entry)

			// Verify size calculation - now only Key and Value are variable length
			expectedSize := fixedHeaderSize + len(tt.entry.Key) + len(tt.entry.Value)
			if len(packed) != expectedSize {
				t.Errorf("packed size = %d, want %d", len(packed), expectedSize)
			}

			// Verify schema version
			if packed.SchemaVersion() != RevisionEntrySchemaVersion {
				t.Errorf("schema version = %d, want %d", packed.SchemaVersion(), RevisionEntrySchemaVersion)
			}
		})
	}
}

// TestPackUnpackRoundTrip tests full round-trip serialization
func TestPackUnpackRoundTrip(t *testing.T) {
	tests := []struct {
		name  string
		entry *RevisionEntry
	}{
		{
			name: "basic entry",
			entry: &RevisionEntry{
				Revision:       100,
				CreateRevision: 50,
				ModRevision:    100,
				Version:        5,
				Lease:          12345,
				Key:            []byte("test-key"),
				EventID:        1000,
				PrevEventID:    999,
				Type:           mvccpb.PUT,
				Value:          []byte("test-value"),
			},
		},
		{
			name: "delete event",
			entry: &RevisionEntry{
				Revision:       200,
				CreateRevision: 100,
				ModRevision:    200,
				Version:        10,
				Lease:          0,
				Key:            []byte("deleted"),
				EventID:        2000,
				PrevEventID:    1999,
				Type:           mvccpb.DELETE,
				Value:          nil,
			},
		},
		{
			name: "empty fields",
			entry: &RevisionEntry{
				Revision:       1,
				CreateRevision: 1,
				ModRevision:    1,
				Version:        1,
				Lease:          0,
				Key:            nil,
				EventID:        0,
				PrevEventID:    0,
				Type:           mvccpb.PUT,
				Value:          nil,
			},
		},
		{
			name: "large key",
			entry: &RevisionEntry{
				Revision:       300,
				CreateRevision: 300,
				ModRevision:    300,
				Version:        1,
				Lease:          0,
				Key:            bytes.Repeat([]byte("k"), 65535),
				EventID:        300,
				PrevEventID:    0,
				Type:           mvccpb.PUT,
				Value:          []byte("v"),
			},
		},
		{
			name: "large value",
			entry: &RevisionEntry{
				Revision:       400,
				CreateRevision: 400,
				ModRevision:    400,
				Version:        1,
				Lease:          0,
				Key:            []byte("k"),
				EventID:        400,
				PrevEventID:    0,
				Type:           mvccpb.PUT,
				Value:          bytes.Repeat([]byte("v"), 100000),
			},
		},
		{
			name: "boundary int64 values",
			entry: &RevisionEntry{
				Revision:       math.MaxInt64,
				CreateRevision: math.MinInt64,
				ModRevision:    0,
				Version:        -1,
				Lease:          1,
				Key:            []byte("boundary"),
				EventID:        math.MaxInt64,
				PrevEventID:    math.MinInt64,
				Type:           mvccpb.PUT,
				Value:          []byte("boundary-value"),
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Pack
			packed := PackRevisionEntry(tt.entry)

			// Unpack
			unpacked, err := packed.Unpack()
			if err != nil {
				t.Fatalf("Unpack() error = %v", err)
			}

			// Compare fields
			if unpacked.Revision != tt.entry.Revision {
				t.Errorf("Revision = %d, want %d", unpacked.Revision, tt.entry.Revision)
			}
			if unpacked.CreateRevision != tt.entry.CreateRevision {
				t.Errorf("CreateRevision = %d, want %d", unpacked.CreateRevision, tt.entry.CreateRevision)
			}
			if unpacked.ModRevision != tt.entry.ModRevision {
				t.Errorf("ModRevision = %d, want %d", unpacked.ModRevision, tt.entry.ModRevision)
			}
			if unpacked.Version != tt.entry.Version {
				t.Errorf("Version = %d, want %d", unpacked.Version, tt.entry.Version)
			}
			if unpacked.Lease != tt.entry.Lease {
				t.Errorf("Lease = %d, want %d", unpacked.Lease, tt.entry.Lease)
			}
			if unpacked.Type != tt.entry.Type {
				t.Errorf("Type = %v, want %v", unpacked.Type, tt.entry.Type)
			}
			if !bytes.Equal(unpacked.Key, tt.entry.Key) {
				t.Errorf("Key = %v, want %v", unpacked.Key, tt.entry.Key)
			}
			if unpacked.EventID != tt.entry.EventID {
				t.Errorf("EventID = %d, want %d", unpacked.EventID, tt.entry.EventID)
			}
			if unpacked.PrevEventID != tt.entry.PrevEventID {
				t.Errorf("PrevEventID = %d, want %d", unpacked.PrevEventID, tt.entry.PrevEventID)
			}
			if !bytes.Equal(unpacked.Value, tt.entry.Value) {
				t.Errorf("Value = %v, want %v", unpacked.Value, tt.entry.Value)
			}
		})
	}
}

// TestPackedRevisionEntryUnpackErrors tests error handling in Unpack
func TestPackedRevisionEntryUnpackErrors(t *testing.T) {
	tests := []struct {
		name        string
		data        PackedRevisionEntry
		wantErr     bool
		errContains string
	}{
		{
			name:        "empty buffer",
			data:        PackedRevisionEntry{},
			wantErr:     true,
			errContains: "buffer too small",
		},
		{
			name:        "buffer too small - zero bytes",
			data:        PackedRevisionEntry(make([]byte, 0)),
			wantErr:     true,
			errContains: "buffer too small",
		},
		{
			name:        "buffer too small - 99 bytes",
			data:        PackedRevisionEntry(make([]byte, 99)),
			wantErr:     true,
			errContains: "buffer too small",
		},
		{
			name: "unsupported schema version",
			data: func() PackedRevisionEntry {
				entry := &RevisionEntry{
					Revision: 1,
					Key:      []byte("k"),
					EventID:  1,
					Value:    []byte("v"),
				}
				packed := PackRevisionEntry(entry)
				packed[offsetSchemaVersion] = 99 // Invalid version
				return packed
			}(),
			wantErr:     true,
			errContains: "unsupported schema version",
		},
		{
			name: "declared lengths exceed buffer - key too long",
			data: func() PackedRevisionEntry {
				buf := make([]byte, fixedHeaderSize+10)
				buf[offsetSchemaVersion] = RevisionEntrySchemaVersion
				// Set key length to be larger than actual buffer
				packUint16(buf[offsetKeyLen:], 1000)
				packUint32(buf[offsetValueLen:], 0)
				return PackedRevisionEntry(buf)
			}(),
			wantErr:     true,
			errContains: "buffer too small for declared lengths",
		},
		{
			name: "declared lengths exceed buffer - combined lengths",
			data: func() PackedRevisionEntry {
				buf := make([]byte, fixedHeaderSize+20)
				buf[offsetSchemaVersion] = RevisionEntrySchemaVersion
				packUint16(buf[offsetKeyLen:], 15)
				packUint32(buf[offsetValueLen:], 15) // Total: 30, but only 20 bytes available
				return PackedRevisionEntry(buf)
			}(),
			wantErr:     true,
			errContains: "buffer too small for declared lengths",
		},
		{
			name: "valid minimal buffer - exactly fixedHeaderSize",
			data: func() PackedRevisionEntry {
				buf := make([]byte, fixedHeaderSize)
				buf[offsetSchemaVersion] = RevisionEntrySchemaVersion
				packUint16(buf[offsetKeyLen:], 0)
				packUint32(buf[offsetValueLen:], 0)
				return PackedRevisionEntry(buf)
			}(),
			wantErr: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := tt.data.Unpack()
			if tt.wantErr {
				if err == nil {
					t.Errorf("Unpack() expected error containing %q, got nil", tt.errContains)
					return
				}
				if tt.errContains != "" && !bytes.Contains([]byte(err.Error()), []byte(tt.errContains)) {
					t.Errorf("Unpack() error = %q, want error containing %q", err.Error(), tt.errContains)
				}
			} else {
				if err != nil {
					t.Errorf("Unpack() unexpected error = %v", err)
				}
			}
		})
	}
}

// TestPackedRevisionEntryGetters tests all getter methods
func TestPackedRevisionEntryGetters(t *testing.T) {
	entry := &RevisionEntry{
		Revision:       12345,
		CreateRevision: 11111,
		ModRevision:    12345,
		Version:        42,
		Lease:          98765,
		Key:            []byte("test-key"),
		EventID:        77777,
		PrevEventID:    77776,
		Type:           mvccpb.DELETE,
		Value:          []byte("test-value-content"),
	}

	packed := PackRevisionEntry(entry)

	t.Run("SchemaVersion", func(t *testing.T) {
		if got := packed.SchemaVersion(); got != RevisionEntrySchemaVersion {
			t.Errorf("SchemaVersion() = %d, want %d", got, RevisionEntrySchemaVersion)
		}
	})

	t.Run("EventType", func(t *testing.T) {
		if got := packed.EventType(); got != mvccpb.DELETE {
			t.Errorf("EventType() = %v, want %v", got, mvccpb.DELETE)
		}
	})

	t.Run("Revision", func(t *testing.T) {
		if got := packed.Revision(); got != 12345 {
			t.Errorf("Revision() = %d, want %d", got, 12345)
		}
	})

	t.Run("CreateRevision", func(t *testing.T) {
		if got := packed.CreateRevision(); got != 11111 {
			t.Errorf("CreateRevision() = %d, want %d", got, 11111)
		}
	})

	t.Run("ModRevision", func(t *testing.T) {
		if got := packed.ModRevision(); got != 12345 {
			t.Errorf("ModRevision() = %d, want %d", got, 12345)
		}
	})

	t.Run("Version", func(t *testing.T) {
		if got := packed.Version(); got != 42 {
			t.Errorf("Version() = %d, want %d", got, 42)
		}
	})

	t.Run("Lease", func(t *testing.T) {
		if got := packed.Lease(); got != 98765 {
			t.Errorf("Lease() = %d, want %d", got, 98765)
		}
	})

	t.Run("Key", func(t *testing.T) {
		if got := packed.Key(); !bytes.Equal(got, entry.Key) {
			t.Errorf("Key() = %v, want %v", got, entry.Key)
		}
	})

	t.Run("EventID", func(t *testing.T) {
		if got := packed.EventID(); got != 77777 {
			t.Errorf("EventID() = %d, want %d", got, 77777)
		}
	})

	t.Run("PrevEventID", func(t *testing.T) {
		if got := packed.PrevEventID(); got != 77776 {
			t.Errorf("PrevEventID() = %d, want %d", got, 77776)
		}
	})

	t.Run("Value", func(t *testing.T) {
		if got := packed.Value(); !bytes.Equal(got, entry.Value) {
			t.Errorf("Value() = %v, want %v", got, entry.Value)
		}
	})

	t.Run("Size", func(t *testing.T) {
		expectedSize := fixedHeaderSize + len(entry.Key) + len(entry.Value)
		if got := packed.Size(); got != expectedSize {
			t.Errorf("Size() = %d, want %d", got, expectedSize)
		}
	})
}

// TestPackedRevisionEntryGettersWithEmptyFields tests getters with empty variable fields
func TestPackedRevisionEntryGettersWithEmptyFields(t *testing.T) {
	entry := &RevisionEntry{
		Revision:       1,
		CreateRevision: 1,
		ModRevision:    1,
		Version:        1,
		Lease:          0,
		Key:            nil,
		EventID:        0,
		PrevEventID:    0,
		Type:           mvccpb.PUT,
		Value:          nil,
	}

	packed := PackRevisionEntry(entry)

	t.Run("Key empty", func(t *testing.T) {
		if got := packed.Key(); len(got) != 0 {
			t.Errorf("Key() = %v, want empty", got)
		}
	})

	t.Run("EventID zero", func(t *testing.T) {
		if got := packed.EventID(); got != 0 {
			t.Errorf("EventID() = %d, want 0", got)
		}
	})

	t.Run("PrevEventID zero", func(t *testing.T) {
		if got := packed.PrevEventID(); got != 0 {
			t.Errorf("PrevEventID() = %d, want 0", got)
		}
	})

	t.Run("Value empty", func(t *testing.T) {
		if got := packed.Value(); len(got) != 0 {
			t.Errorf("Value() = %v, want empty", got)
		}
	})

	t.Run("Size minimal", func(t *testing.T) {
		if got := packed.Size(); got != fixedHeaderSize {
			t.Errorf("Size() = %d, want %d", got, fixedHeaderSize)
		}
	})
}

// TestPackMetaKey tests PackMetaKey format verification
func TestPackMetaKey(t *testing.T) {
	tests := []struct {
		name     string
		key      string
		expected string
	}{
		{
			name:     "simple key",
			key:      "compact",
			expected: "/meta/compact",
		},
		{
			name:     "empty key",
			key:      "",
			expected: "/meta/",
		},
		{
			name:     "with slash",
			key:      "some/key",
			expected: "/meta/some/key",
		},
		{
			name:     "long key",
			key:      "verylongkeyname",
			expected: "/meta/verylongkeyname",
		},
		{
			name:     "unicode key",
			key:      "ключ",
			expected: "/meta/ключ",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			buf := make([]byte, 0, 100)
			result := PackMetaKey(buf, tt.key)
			if string(result) != tt.expected {
				t.Errorf("PackMetaKey() = %q, want %q", string(result), tt.expected)
			}
		})
	}
}

// TestPackMetaKeyReusesBuffer tests that PackMetaKey reuses the provided buffer
func TestPackMetaKeyReusesBuffer(t *testing.T) {
	// Create a buffer with existing data
	buf := make([]byte, 100)
	for i := range buf {
		buf[i] = 0xFF
	}

	result := PackMetaKey(buf, "test")

	// Result should be a slice of the original buffer
	if &result[0] != &buf[0] {
		t.Error("PackMetaKey should reuse the provided buffer")
	}

	// Verify content
	if string(result) != "/meta/test" {
		t.Errorf("PackMetaKey() = %q, want %q", string(result), "/meta/test")
	}
}

// TestZeroCopyGetters verifies that getters return slices of the original buffer
func TestZeroCopyGetters(t *testing.T) {
	entry := &RevisionEntry{
		Revision:       100,
		CreateRevision: 100,
		ModRevision:    100,
		Version:        1,
		Lease:          0,
		Key:            []byte("test-key"),
		EventID:        100,
		PrevEventID:    99,
		Type:           mvccpb.PUT,
		Value:          []byte("test-value"),
	}

	packed := PackRevisionEntry(entry)

	// Get references to variable-length fields
	key := packed.Key()
	value := packed.Value()

	// Modify the original packed data and verify getters reflect changes (zero-copy)
	// This verifies the getters return slices of the original buffer, not copies

	// Modify key through the packed buffer
	keyStart := offsetVariableData
	packed[keyStart] = 'X'
	if key[0] != 'X' {
		t.Error("Key() should return a zero-copy slice")
	}

	// Restore for next test
	packed[keyStart] = 't'

	// Verify all fields still point to correct locations
	if !bytes.Equal(key, []byte("test-key")) {
		t.Errorf("Key() = %v, want %v", key, []byte("test-key"))
	}
	if !bytes.Equal(value, entry.Value) {
		t.Errorf("Value() = %v, want %v", value, entry.Value)
	}
}

// TestUnpackCreatesCopies verifies that Unpack creates independent copies
func TestUnpackCreatesCopies(t *testing.T) {
	entry := &RevisionEntry{
		Revision:       100,
		CreateRevision: 100,
		ModRevision:    100,
		Version:        1,
		Lease:          0,
		Key:            []byte("original-key"),
		EventID:        100,
		PrevEventID:    99,
		Type:           mvccpb.PUT,
		Value:          []byte("original-value"),
	}

	packed := PackRevisionEntry(entry)
	unpacked, err := packed.Unpack()
	if err != nil {
		t.Fatalf("Unpack() error = %v", err)
	}

	// Modify the packed buffer
	for i := offsetVariableData; i < len(packed); i++ {
		packed[i] = 0xFF
	}

	// Unpacked values should not be affected (they are copies)
	if !bytes.Equal(unpacked.Key, entry.Key) {
		t.Errorf("Unpack() Key was affected by buffer modification")
	}
	if !bytes.Equal(unpacked.Value, entry.Value) {
		t.Errorf("Unpack() Value was affected by buffer modification")
	}
}

// TestPackRevisionEntryEventTypes tests different event types
func TestPackRevisionEntryEventTypes(t *testing.T) {
	eventTypes := []mvccpb.Event_EventType{
		mvccpb.PUT,
		mvccpb.DELETE,
	}

	for _, et := range eventTypes {
		t.Run(et.String(), func(t *testing.T) {
			entry := &RevisionEntry{
				Revision:       1,
				CreateRevision: 1,
				ModRevision:    1,
				Version:        1,
				Lease:          0,
				Key:            []byte("k"),
				EventID:        1,
				PrevEventID:    0,
				Type:           et,
				Value:          []byte("v"),
			}

			packed := PackRevisionEntry(entry)
			if packed.EventType() != et {
				t.Errorf("EventType() = %v, want %v", packed.EventType(), et)
			}

			unpacked, err := packed.Unpack()
			if err != nil {
				t.Fatalf("Unpack() error = %v", err)
			}
			if unpacked.Type != et {
				t.Errorf("Unpack().Type = %v, want %v", unpacked.Type, et)
			}
		})
	}
}

// TestPackRevisionEntryPooled tests the pooled packing function
func TestPackRevisionEntryPooled(t *testing.T) {
	entry := &RevisionEntry{
		Revision:       100,
		CreateRevision: 50,
		ModRevision:    100,
		Version:        5,
		Lease:          12345,
		Key:            []byte("test-key"),
		EventID:        1000,
		PrevEventID:    999,
		Type:           mvccpb.PUT,
		Value:          []byte("test-value"),
	}

	// Test that pooled version produces same result as non-pooled
	nonPooled := PackRevisionEntry(entry)
	pooled, release := PackRevisionEntryPooled(entry)

	if !bytes.Equal(nonPooled, pooled) {
		t.Errorf("PackRevisionEntryPooled() = %v, want %v", pooled, nonPooled)
	}

	// Release should not panic
	release()

	// Test multiple iterations to verify pool reuse
	for i := 0; i < 100; i++ {
		entry.Revision = int64(i)
		packed, rel := PackRevisionEntryPooled(entry)
		if packed.Revision() != int64(i) {
			t.Errorf("Revision = %d, want %d", packed.Revision(), i)
		}
		rel()
	}
}

// TestUnpackPooled tests the pooled unpacking function
func TestUnpackPooled(t *testing.T) {
	entry := &RevisionEntry{
		Revision:       100,
		CreateRevision: 50,
		ModRevision:    100,
		Version:        5,
		Lease:          12345,
		Key:            []byte("test-key"),
		EventID:        1000,
		PrevEventID:    999,
		Type:           mvccpb.PUT,
		Value:          []byte("test-value"),
	}

	packed := PackRevisionEntry(entry)

	// Test that pooled version produces same result as non-pooled
	nonPooled, err := packed.Unpack()
	if err != nil {
		t.Fatalf("Unpack() error = %v", err)
	}

	pooled, release, err := packed.UnpackPooled()
	if err != nil {
		t.Fatalf("UnpackPooled() error = %v", err)
	}

	// Compare all fields
	if pooled.Revision != nonPooled.Revision {
		t.Errorf("Revision = %d, want %d", pooled.Revision, nonPooled.Revision)
	}
	if pooled.CreateRevision != nonPooled.CreateRevision {
		t.Errorf("CreateRevision = %d, want %d", pooled.CreateRevision, nonPooled.CreateRevision)
	}
	if !bytes.Equal(pooled.Key, nonPooled.Key) {
		t.Errorf("Key = %v, want %v", pooled.Key, nonPooled.Key)
	}
	if !bytes.Equal(pooled.Value, nonPooled.Value) {
		t.Errorf("Value = %v, want %v", pooled.Value, nonPooled.Value)
	}

	// Release should not panic
	release()

	// Test multiple iterations to verify pool reuse
	for i := 0; i < 100; i++ {
		unpacked, rel, err := packed.UnpackPooled()
		if err != nil {
			t.Fatalf("UnpackPooled() iteration %d error = %v", i, err)
		}
		if unpacked.Revision != 100 {
			t.Errorf("Revision = %d, want 100", unpacked.Revision)
		}
		rel()
	}
}

// TestUnpackPooledErrors tests error handling in UnpackPooled
func TestUnpackPooledErrors(t *testing.T) {
	tests := []struct {
		name    string
		data    PackedRevisionEntry
		wantErr bool
	}{
		{
			name:    "empty buffer",
			data:    PackedRevisionEntry{},
			wantErr: true,
		},
		{
			name:    "buffer too small",
			data:    PackedRevisionEntry(make([]byte, 50)),
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, release, err := tt.data.UnpackPooled()
			if tt.wantErr {
				if err == nil {
					t.Errorf("UnpackPooled() expected error, got nil")
				}
				if release != nil {
					t.Errorf("UnpackPooled() release should be nil on error")
				}
			} else {
				if err != nil {
					t.Errorf("UnpackPooled() unexpected error = %v", err)
				}
				if release != nil {
					release()
				}
			}
		})
	}
}

// BenchmarkPackRevisionEntry benchmarks packing performance
func BenchmarkPackRevisionEntry(b *testing.B) {
	entry := &RevisionEntry{
		Revision:       100,
		CreateRevision: 50,
		ModRevision:    100,
		Version:        5,
		Lease:          12345,
		Key:            []byte("/registry/pods/default/nginx-deployment-12345"),
		EventID:        1000000,
		PrevEventID:    999999,
		Type:           mvccpb.PUT,
		Value:          bytes.Repeat([]byte("x"), 1000),
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		PackRevisionEntry(entry)
	}
}

// BenchmarkUnpack benchmarks unpacking performance
func BenchmarkUnpack(b *testing.B) {
	entry := &RevisionEntry{
		Revision:       100,
		CreateRevision: 50,
		ModRevision:    100,
		Version:        5,
		Lease:          12345,
		Key:            []byte("/registry/pods/default/nginx-deployment-12345"),
		EventID:        1000000,
		PrevEventID:    999999,
		Type:           mvccpb.PUT,
		Value:          bytes.Repeat([]byte("x"), 1000),
	}

	packed := PackRevisionEntry(entry)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _ = packed.Unpack()
	}
}

// BenchmarkPackRevisionEntryPooled benchmarks pooled packing performance
func BenchmarkPackRevisionEntryPooled(b *testing.B) {
	entry := &RevisionEntry{
		Revision:       100,
		CreateRevision: 50,
		ModRevision:    100,
		Version:        5,
		Lease:          12345,
		Key:            []byte("/registry/pods/default/nginx-deployment-12345"),
		EventID:        1000000,
		PrevEventID:    999999,
		Type:           mvccpb.PUT,
		Value:          bytes.Repeat([]byte("x"), 1000),
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		packed, release := PackRevisionEntryPooled(entry)
		_ = packed
		release()
	}
}

// BenchmarkUnpackPooled benchmarks pooled unpacking performance
func BenchmarkUnpackPooled(b *testing.B) {
	entry := &RevisionEntry{
		Revision:       100,
		CreateRevision: 50,
		ModRevision:    100,
		Version:        5,
		Lease:          12345,
		Key:            []byte("/registry/pods/default/nginx-deployment-12345"),
		EventID:        1000000,
		PrevEventID:    999999,
		Type:           mvccpb.PUT,
		Value:          bytes.Repeat([]byte("x"), 1000),
	}

	packed := PackRevisionEntry(entry)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		unpacked, release, _ := packed.UnpackPooled()
		_ = unpacked
		release()
	}
}

// BenchmarkPackedGetters benchmarks zero-copy getter performance
func BenchmarkPackedGetters(b *testing.B) {
	entry := &RevisionEntry{
		Revision:       100,
		CreateRevision: 50,
		ModRevision:    100,
		Version:        5,
		Lease:          12345,
		Key:            []byte("/registry/pods/default/nginx-deployment-12345"),
		EventID:        1000000,
		PrevEventID:    999999,
		Type:           mvccpb.PUT,
		Value:          bytes.Repeat([]byte("x"), 1000),
	}

	packed := PackRevisionEntry(entry)

	b.Run("Key", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			_ = packed.Key()
		}
	})

	b.Run("EventID", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			_ = packed.EventID()
		}
	})

	b.Run("PrevEventID", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			_ = packed.PrevEventID()
		}
	})

	b.Run("Value", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			_ = packed.Value()
		}
	})

	b.Run("Revision", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			_ = packed.Revision()
		}
	})
}
