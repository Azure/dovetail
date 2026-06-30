// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package bitcache

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestByteSliceMarshaler_Marshal(t *testing.T) {
	t.Parallel()

	m := ByteSliceMarshaler{}

	tests := []struct {
		name  string
		value []byte
		dst   []byte
	}{
		{
			name:  "empty value with nil dst",
			value: []byte{},
			dst:   nil,
		},
		{
			name:  "simple value with nil dst",
			value: []byte("hello"),
			dst:   nil,
		},
		{
			name:  "value with sufficient dst capacity",
			value: []byte("test"),
			dst:   make([]byte, 10),
		},
		{
			name:  "value with insufficient dst capacity",
			value: []byte("longer value"),
			dst:   make([]byte, 2),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			result, err := m.Marshal(tt.value, tt.dst)
			if err != nil {
				t.Fatalf("Marshal() error = %v", err)
			}

			if string(result) != string(tt.value) {
				t.Errorf("Marshal() = %q, want %q", result, tt.value)
			}
		})
	}
}

func TestByteSliceMarshaler_Unmarshal(t *testing.T) {
	t.Parallel()

	m := ByteSliceMarshaler{}

	data := []byte("test data")
	var target []byte

	err := m.Unmarshal(data, &target)
	if err != nil {
		t.Fatalf("Unmarshal() error = %v", err)
	}

	if string(target) != string(data) {
		t.Errorf("Unmarshal() target = %q, want %q", target, data)
	}
}

// TestByteSliceMarshaler_UnmarshalCopiesData verifies that Unmarshal returns
// an independent copy of the input data, not an alias. This is critical because
// Pebble's iter.Value() and db.Get() return buffers that are invalidated on the
// next positioning call or when closer.Close() runs. Without a copy,
// DiskCache.BatchGet corrupts all but the last entry (iterator buffer reuse)
// and DiskCache.Get returns use-after-free data (defer closer.Close).
func TestByteSliceMarshaler_UnmarshalCopiesData(t *testing.T) {
	t.Parallel()

	m := ByteSliceMarshaler{}

	// Simulate Pebble iterator buffer: a shared backing array that gets
	// overwritten on each positioning call.
	buf := []byte("event-data-for-key-A")
	var target1 []byte
	if err := m.Unmarshal(buf, &target1); err != nil {
		t.Fatalf("Unmarshal() error = %v", err)
	}

	// Verify target1 has the right content
	if string(target1) != "event-data-for-key-A" {
		t.Fatalf("target1 = %q, want %q", target1, "event-data-for-key-A")
	}

	// Simulate iterator advancing: overwrite the buffer (as Pebble does)
	copy(buf, []byte("event-data-for-key-B"))

	// target1 must still hold the original data (independent copy)
	if string(target1) != "event-data-for-key-A" {
		t.Errorf("target1 corrupted after buffer overwrite: got %q, want %q",
			target1, "event-data-for-key-A")
	}

	// Verify they don't share underlying memory
	if &target1[0] == &buf[0] {
		t.Error("Unmarshal returned an alias of the input buffer, not a copy")
	}
}

func TestByteSliceMarshaler_MarshalSize(t *testing.T) {
	t.Parallel()

	m := ByteSliceMarshaler{}

	tests := []struct {
		name  string
		value []byte
		want  int
	}{
		{
			name:  "empty",
			value: []byte{},
			want:  0,
		},
		{
			name:  "simple",
			value: []byte("hello"),
			want:  5,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			if got := m.MarshalSize(tt.value); got != tt.want {
				t.Errorf("MarshalSize() = %d, want %d", got, tt.want)
			}
		})
	}
}

func TestJSONMarshaler_Marshal(t *testing.T) {
	t.Parallel()

	type testStruct struct {
		Name  string `json:"name"`
		Value int    `json:"value"`
	}

	m := JSONMarshaler[testStruct]{}

	tests := []struct {
		name  string
		value testStruct
		want  string
	}{
		{
			name:  "simple struct",
			value: testStruct{Name: "test", Value: 42},
			want:  `{"name":"test","value":42}`,
		},
		{
			name:  "empty struct",
			value: testStruct{},
			want:  `{"name":"","value":0}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			result, err := m.Marshal(tt.value, nil)
			if err != nil {
				t.Fatalf("Marshal() error = %v", err)
			}

			if string(result) != tt.want {
				t.Errorf("Marshal() = %s, want %s", result, tt.want)
			}
		})
	}
}

func TestJSONMarshaler_Unmarshal(t *testing.T) {
	t.Parallel()

	type testStruct struct {
		Name  string `json:"name"`
		Value int    `json:"value"`
	}

	m := JSONMarshaler[testStruct]{}

	data := []byte(`{"name":"test","value":42}`)
	var target testStruct

	err := m.Unmarshal(data, &target)
	if err != nil {
		t.Fatalf("Unmarshal() error = %v", err)
	}

	if target.Name != "test" || target.Value != 42 {
		t.Errorf("Unmarshal() target = %+v, want {Name:test Value:42}", target)
	}
}

func TestJSONMarshaler_MarshalSize(t *testing.T) {
	t.Parallel()

	type testStruct struct {
		Name string `json:"name"`
	}

	m := JSONMarshaler[testStruct]{}

	// JSON marshaler should return -1 since size is unpredictable
	if got := m.MarshalSize(testStruct{Name: "test"}); got != -1 {
		t.Errorf("MarshalSize() = %d, want -1", got)
	}
}

func TestNewBufferPool(t *testing.T) {
	t.Parallel()

	pool := NewBufferPool(1024)
	require.NotNil(t, pool, "NewBufferPool returned nil")
	if pool.initialSize != 1024 {
		t.Errorf("initialSize = %d, want 1024", pool.initialSize)
	}
}

func TestBufferPool_GetPut(t *testing.T) {
	t.Parallel()

	pool := NewBufferPool(128)

	// Get a buffer
	buf := pool.Get()
	require.NotNil(t, buf, "Get() returned nil")
	if len(buf) != 0 {
		t.Errorf("len(buf) = %d, want 0", len(buf))
	}
	if cap(buf) < 128 {
		t.Errorf("cap(buf) = %d, want >= 128", cap(buf))
	}

	// Use the buffer
	buf = append(buf, []byte("test data")...)

	// Return to pool
	pool.Put(buf)

	// Get another buffer - may or may not be the same one
	buf2 := pool.Get()
	if len(buf2) != 0 {
		t.Errorf("len(buf2) = %d, want 0 (should be reset)", len(buf2))
	}
}

func TestBufferPool_PutOversized(t *testing.T) {
	t.Parallel()

	pool := NewBufferPool(128)

	// Create an oversized buffer (more than 8x initial size)
	oversized := make([]byte, 0, 1024*1024) // 1MB

	// This should not panic and the buffer should be discarded
	pool.Put(oversized)

	// Get a new buffer - should not be the oversized one
	buf := pool.Get()
	if cap(buf) > 256*1024 {
		t.Error("Got oversized buffer from pool - should have been discarded")
	}
}

func TestErrors(t *testing.T) {
	t.Parallel()

	// Test that error variables are defined
	if ErrKeyNotFound == nil {
		t.Error("ErrKeyNotFound is nil")
	}
	if ErrCacheClosed == nil {
		t.Error("ErrCacheClosed is nil")
	}

	// Test error messages
	if ErrKeyNotFound.Error() != "key not found" {
		t.Errorf("ErrKeyNotFound.Error() = %q, want %q", ErrKeyNotFound.Error(), "key not found")
	}
	if ErrCacheClosed.Error() != "cache is closed" {
		t.Errorf("ErrCacheClosed.Error() = %q, want %q", ErrCacheClosed.Error(), "cache is closed")
	}
}
