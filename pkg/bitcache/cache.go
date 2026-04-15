// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package bitcache

import (
	"encoding/json"
	"errors"
	"sync"
)

var (
	// ErrKeyNotFound is returned when a key is not found in the cache
	ErrKeyNotFound = errors.New("key not found")
	// ErrCacheClosed is returned when attempting to use a closed cache
	ErrCacheClosed = errors.New("cache is closed")
)

// Marshaler defines the interface for converting values to/from byte slices
// This allows DiskCache to persist Go types in any serialization format with minimal allocations
type Marshaler[V any] interface {
	// Marshal encodes a value into the provided buffer
	// Returns the slice of dst that contains the encoded data (may be a new slice if dst is too small)
	// If dst has sufficient capacity, no allocation occurs
	Marshal(value V, dst []byte) ([]byte, error)

	// Unmarshal decodes data into the provided target
	// The caller is responsible for allocating/pooling the target
	Unmarshal(data []byte, target *V) error

	// MarshalSize returns the maximum bytes needed to marshal value
	// Returns -1 if size cannot be determined without marshaling
	MarshalSize(value V) int
}

// Cache defines the interface for a persistent key-value cache with generic value types
// Keys are int64 event IDs for memory-efficient storage (reduces ~36% memory for key directory)
type Cache[V any] interface {
	// Get retrieves the value for the given key
	// Returns ErrKeyNotFound if the key doesn't exist
	// Allocates a new V for the result
	Get(key int64) (V, error)

	// GetInto retrieves the value for the given key into the provided target
	// This allows the caller to reuse/pool V objects to avoid allocations
	// Returns ErrKeyNotFound if the key doesn't exist
	GetInto(key int64, target *V) error

	// Set stores a key-value pair in the cache
	Set(key int64, value V) error

	// BatchSet performs bulk inserts for maximum performance
	// Use this for bulk loading operations to avoid batch timeout delays
	BatchSet(entries []struct {
		Key   int64
		Value V
	}) error

	// BatchGet retrieves multiple values efficiently
	// Returns values and errors for each key (ErrKeyNotFound if key doesn't exist)
	BatchGet(keys []int64) ([]V, []error)

	// Has checks if a key exists in the cache
	Has(key int64) bool

	// Stats returns cache statistics
	Stats() Stats

	// Close cleanly shuts down the cache, flushing any pending writes and releasing resources
	// After Close is called, any subsequent operations will return ErrCacheClosed
	Close() error
}

// Stats provides information about cache performance and storage
type Stats struct {
	// Keys is the number of keys in the cache
	Keys int64
	// DataSize is the total size of data on disk in bytes
	DataSize int64
	// IndexSize is the size of the in-memory index in bytes
	IndexSize int64
	// Reads is the total number of read operations
	Reads int64
	// Writes is the total number of write operations
	Writes int64
	// Deletes is the total number of delete operations
	Deletes int64
	// Segments is the number of segment files on disk
	Segments int64
}

// ByteSliceMarshaler is a no-op marshaler for []byte values
// Use this when you want to store raw bytes without any encoding
type ByteSliceMarshaler struct{}

func (ByteSliceMarshaler) Marshal(value []byte, dst []byte) ([]byte, error) {
	// Grow dst if needed
	if cap(dst) < len(value) {
		dst = make([]byte, len(value))
	} else {
		dst = dst[:len(value)]
	}
	copy(dst, value)
	return dst, nil
}

func (ByteSliceMarshaler) Unmarshal(data []byte, target *[]byte) error {
	// Copy data to avoid aliasing Pebble iterator/closer buffers.
	// Pebble's iter.Value() returns memory that is invalidated on the next
	// positioning call (SeekGE, Next, etc.), and db.Get() returns memory
	// that is invalidated when closer.Close() runs. Without this copy,
	// DiskCache.BatchGet corrupts all but the last entry (iterator reuse)
	// and DiskCache.Get returns use-after-free data (defer closer.Close).
	*target = append([]byte(nil), data...)
	return nil
}

func (ByteSliceMarshaler) MarshalSize(value []byte) int {
	return len(value)
}

// JSONMarshaler marshals values using JSON encoding
// This is useful for storing structs or other Go types
type JSONMarshaler[V any] struct{}

func (JSONMarshaler[V]) Marshal(value V, dst []byte) ([]byte, error) {
	// Try to marshal directly, falling back to allocation if needed
	data, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}

	// Reuse dst buffer if it has sufficient capacity
	if cap(dst) >= len(data) {
		dst = dst[:len(data)]
		copy(dst, data)
		return dst, nil
	}

	return data, nil
}

func (JSONMarshaler[V]) Unmarshal(data []byte, target *V) error {
	return json.Unmarshal(data, target)
}

func (JSONMarshaler[V]) MarshalSize(value V) int {
	// JSON doesn't have predictable size without marshaling
	return -1
}

// BufferPool manages reusable byte buffers for marshaling operations
type BufferPool struct {
	pool        sync.Pool
	initialSize int
}

// NewBufferPool creates a new buffer pool with the specified initial size
func NewBufferPool(initialSize int) *BufferPool {
	return &BufferPool{
		initialSize: initialSize,
		pool: sync.Pool{
			New: func() interface{} {
				b := make([]byte, 0, initialSize)
				return &b
			},
		},
	}
}

// Get retrieves a buffer from the pool, resetting its length to 0
func (p *BufferPool) Get() []byte {
	bp := p.pool.Get().(*[]byte)
	return (*bp)[:0] // Reset length but keep capacity
}

// Put returns a buffer to the pool
// Buffers are discarded if they've grown too large to prevent memory bloat:
// - Absolute max: 256KB (reduced from 1MB)
// - Relative max: 8x initial size (prevents retaining oversized buffers)
func (p *BufferPool) Put(buf []byte) {
	const maxBufferSize = 256 * 1024 // 256KB absolute max
	maxRelativeSize := p.initialSize * 8
	if cap(buf) <= maxBufferSize && cap(buf) <= maxRelativeSize {
		p.pool.Put(&buf)
	}
	// Discard oversized buffers - they'll be GC'd
}

// noOpCache is a Cache implementation that stores nothing and always returns
// ErrKeyNotFound. It can be used as a stub when caching is not desired.
type noOpCache[V any] struct{}

// NewNoOpCache creates a no-op cache that discards all writes and returns
// ErrKeyNotFound for all reads. Useful as a MemCache backing store when
// disk persistence is not desired.
func NewNoOpCache[V any]() Cache[V] { return &noOpCache[V]{} }

func (c *noOpCache[V]) Get(int64) (V, error) {
	var zero V
	return zero, ErrKeyNotFound
}

func (c *noOpCache[V]) GetInto(int64, *V) error { return ErrKeyNotFound }

func (c *noOpCache[V]) Set(int64, V) error { return nil }

func (c *noOpCache[V]) BatchSet([]struct {
	Key   int64
	Value V
}) error {
	return nil
}

func (c *noOpCache[V]) BatchGet(keys []int64) ([]V, []error) {
	values := make([]V, len(keys))
	errs := make([]error, len(keys))
	for i := range keys {
		errs[i] = ErrKeyNotFound
	}
	return values, errs
}

func (c *noOpCache[V]) Has(int64) bool { return false }

func (c *noOpCache[V]) Stats() Stats { return Stats{} }

func (c *noOpCache[V]) Close() error { return nil }
