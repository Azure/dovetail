// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"errors"
	"fmt"
	"sync"

	"github.com/Azure/dovetail/proto/etcd/mvccpb"
)

const (
	// packBufferPoolSize is the initial buffer size for the pack buffer pool.
	// Typical RevisionEntry size is ~200-500 bytes, so 512 provides headroom
	// without excessive allocation for most entries.
	packBufferPoolSize = 512

	// unpackVarDataPoolSize is the initial buffer size for the unpack variable data pool.
	// Typical total variable-length data (key + value + prevKvValue) is ~200-500 bytes.
	unpackVarDataPoolSize = 512
)

// packBufPool provides reusable buffers for packing RevisionEntry structs.
var packBufPool = sync.Pool{
	New: func() interface{} {
		buf := make([]byte, packBufferPoolSize)
		return &buf
	},
}

// RevisionEntry represents metadata for a single value at a specific revision
type RevisionEntry struct {
	Revision       int64                  // The revision number for ordering
	CreateRevision int64                  // When the key was first created
	ModRevision    int64                  // When the key was last modified
	Version        int64                  // Number of updates to this key
	Lease          int64                  // Lease ID associated with this key
	Key            []byte                 // The key this revision belongs to
	EventID        int64                  // Current event's ID in kv_events table
	PrevEventID    int64                  // Previous event's ID (for PrevKv lookup)
	Type           mvccpb.Event_EventType // The type of event (Set, Delete)
	Value          []byte                 // The serialized Event value

	// PrevKv fields - populated during streaming to avoid nested queries
	PrevKvValue          []byte // Previous event's value
	PrevKvCreateRevision int64  // Previous event's create revision
	PrevKvModRevision    int64  // Previous event's mod revision
	PrevKvVersion        int64  // Previous event's version
	PrevKvLease          int64  // Previous event's lease ID
}

// revisionEntryPool provides reusable RevisionEntry structs to reduce allocations.
// Used in Unpack() and UnpackPooled() for temporary RevisionEntry structs.
var revisionEntryPool = sync.Pool{
	New: func() interface{} {
		return &RevisionEntry{}
	},
}

// AcquireRevisionEntry gets a RevisionEntry from the pool.
// Caller must call ReleaseRevisionEntry when done.
func AcquireRevisionEntry() *RevisionEntry {
	return revisionEntryPool.Get().(*RevisionEntry)
}

// ReleaseRevisionEntry returns a RevisionEntry to the pool after clearing references.
func ReleaseRevisionEntry(re *RevisionEntry) {
	if re == nil {
		return
	}
	// Clear references for GC
	re.Key = nil
	re.Value = nil
	re.PrevKvValue = nil
	revisionEntryPool.Put(re)
}

// PackedRevisionEntry provides zero-copy access to a RevisionEntry stored in a packed binary format.
// The binary layout places all fixed-size fields first for optimal memory alignment:
//
// Schema v3 layout:
//   - Schema version (1 byte)
//   - Event type (1 byte)
//   - Key length (2 bytes)
//   - Value length (4 bytes)
//   - Revision (8 bytes)
//   - CreateRevision (8 bytes)
//   - ModRevision (8 bytes)
//   - Version (8 bytes)
//   - Lease (8 bytes)
//   - EventID (8 bytes)
//   - PrevEventID (8 bytes)
//   - PrevKvValueLen (4 bytes)
//   - PrevKvCreateRevision (8 bytes)
//   - PrevKvModRevision (8 bytes)
//   - PrevKvVersion (8 bytes)
//   - PrevKvLease (8 bytes)
//   - Variable-length data: Key, Value, PrevKvValue
type PackedRevisionEntry []byte

// Schema version for binary format evolution
const RevisionEntrySchemaVersion uint8 = 3

// Binary layout offsets and sizes for PackedRevisionEntry
const (
	offsetSchemaVersion  = 0  // uint8
	offsetEventType      = 1  // uint8 (mvccpb.Event_EventType)
	offsetKeyLen         = 2  // uint16
	offsetValueLen       = 4  // uint32
	offsetRevision       = 8  // int64
	offsetCreateRevision = 16 // int64
	offsetModRevision    = 24 // int64
	offsetVersion        = 32 // int64
	offsetLease          = 40 // int64
	offsetEventID        = 48 // int64
	offsetPrevEventID    = 56 // int64

	// PrevKv fields (schema v3)
	offsetPrevKvValueLen       = 64 // uint32
	offsetPrevKvCreateRevision = 68 // int64
	offsetPrevKvModRevision    = 76 // int64
	offsetPrevKvVersion        = 84 // int64
	offsetPrevKvLease          = 92 // int64

	offsetVariableData = 100 // Key, Value, PrevKvValue data start here

	fixedHeaderSize = 100
)

// SchemaVersion returns the schema version of this packed entry
func (p PackedRevisionEntry) SchemaVersion() uint8 {
	return p[offsetSchemaVersion]
}

// EventType returns the event type (Set, Delete)
func (p PackedRevisionEntry) EventType() mvccpb.Event_EventType {
	return mvccpb.Event_EventType(p[offsetEventType])
}

// Revision returns the revision number for ordering
func (p PackedRevisionEntry) Revision() int64 {
	return unpackInt64(p[offsetRevision:])
}

// CreateRevision returns when the key was first created
func (p PackedRevisionEntry) CreateRevision() int64 {
	return unpackInt64(p[offsetCreateRevision:])
}

// ModRevision returns when the key was last modified
func (p PackedRevisionEntry) ModRevision() int64 {
	return unpackInt64(p[offsetModRevision:])
}

// Version returns the number of updates to this key
func (p PackedRevisionEntry) Version() int64 {
	return unpackInt64(p[offsetVersion:])
}

// Lease returns the lease ID associated with this key
func (p PackedRevisionEntry) Lease() int64 {
	return unpackInt64(p[offsetLease:])
}

// Key returns the key this revision belongs to (zero-copy)
func (p PackedRevisionEntry) Key() []byte {
	keyLen := unpackUint16(p[offsetKeyLen:])
	return p[offsetVariableData : offsetVariableData+int(keyLen)]
}

// EventID returns the current event's ID in kv_events table
func (p PackedRevisionEntry) EventID() int64 {
	return unpackInt64(p[offsetEventID:])
}

// PrevEventID returns the previous event's ID (for PrevKv lookup)
func (p PackedRevisionEntry) PrevEventID() int64 {
	return unpackInt64(p[offsetPrevEventID:])
}

// PrevKvValue returns the previous event's value (zero-copy), or nil if not available
func (p PackedRevisionEntry) PrevKvValue() []byte {
	keyLen := unpackUint16(p[offsetKeyLen:])
	valueLen := unpackUint32(p[offsetValueLen:])
	prevKvValueLen := unpackUint32(p[offsetPrevKvValueLen:])
	if prevKvValueLen == 0 {
		return nil
	}
	start := offsetVariableData + int(keyLen) + int(valueLen)
	return p[start : start+int(prevKvValueLen)]
}

// PrevKvCreateRevision returns the previous event's create revision, or 0 if not available
func (p PackedRevisionEntry) PrevKvCreateRevision() int64 {
	return unpackInt64(p[offsetPrevKvCreateRevision:])
}

// PrevKvModRevision returns the previous event's mod revision, or 0 if not available
func (p PackedRevisionEntry) PrevKvModRevision() int64 {
	return unpackInt64(p[offsetPrevKvModRevision:])
}

// PrevKvVersion returns the previous event's version, or 0 if not available
func (p PackedRevisionEntry) PrevKvVersion() int64 {
	return unpackInt64(p[offsetPrevKvVersion:])
}

// PrevKvLease returns the previous event's lease ID, or 0 if not available
func (p PackedRevisionEntry) PrevKvLease() int64 {
	return unpackInt64(p[offsetPrevKvLease:])
}

// HasPrevKv returns true if PrevKv data is available in this entry
func (p PackedRevisionEntry) HasPrevKv() bool {
	prevKvValueLen := unpackUint32(p[offsetPrevKvValueLen:])
	prevKvCreateRev := unpackInt64(p[offsetPrevKvCreateRevision:])
	// PrevKv is available if we have a value or a non-zero create revision
	return prevKvValueLen > 0 || prevKvCreateRev > 0
}

// Value returns the serialized Event value (zero-copy)
func (p PackedRevisionEntry) Value() []byte {
	keyLen := unpackUint16(p[offsetKeyLen:])
	valueLen := unpackUint32(p[offsetValueLen:])
	start := offsetVariableData + int(keyLen)
	return p[start : start+int(valueLen)]
}

// Size returns the total size of the packed entry in bytes
func (p PackedRevisionEntry) Size() int {
	return len(p)
}

// Unpack creates a RevisionEntry with copied data from the packed format.
// The returned entry is from a pool. Callers should call ReleaseRevisionEntry()
// when done to return it to the pool for reuse.
func (p PackedRevisionEntry) Unpack() (*RevisionEntry, error) {
	if len(p) < fixedHeaderSize {
		return nil, errors.New("buffer too small")
	}

	version := p.SchemaVersion()
	if version != RevisionEntrySchemaVersion {
		return nil, errors.New("unsupported schema version")
	}

	keyLen := unpackUint16(p[offsetKeyLen:])
	valueLen := unpackUint32(p[offsetValueLen:])
	prevKvValueLen := unpackUint32(p[offsetPrevKvValueLen:])

	expectedSize := fixedHeaderSize + int(keyLen) + int(valueLen) + int(prevKvValueLen)
	if len(p) < expectedSize {
		return nil, fmt.Errorf("buffer too small for declared lengths: %d < %d", len(p), expectedSize)
	}

	// Get entry from pool to reduce allocations
	entry := AcquireRevisionEntry()
	entry.Revision = p.Revision()
	entry.CreateRevision = p.CreateRevision()
	entry.ModRevision = p.ModRevision()
	entry.Version = p.Version()
	entry.Lease = p.Lease()
	entry.EventID = p.EventID()
	entry.PrevEventID = p.PrevEventID()
	entry.Type = p.EventType()
	entry.PrevKvCreateRevision = p.PrevKvCreateRevision()
	entry.PrevKvModRevision = p.PrevKvModRevision()
	entry.PrevKvVersion = p.PrevKvVersion()
	entry.PrevKvLease = p.PrevKvLease()

	// Allocate a single slice for all variable-length data
	totalVarLen := int(keyLen) + int(valueLen) + int(prevKvValueLen)
	varData := make([]byte, totalVarLen)

	// Copy all variable-length data in one operation
	copy(varData, p[offsetVariableData:offsetVariableData+totalVarLen])

	// Create subslices for each field
	offset := 0
	entry.Key = varData[offset : offset+int(keyLen)]
	offset += int(keyLen)

	entry.Value = varData[offset : offset+int(valueLen)]
	offset += int(valueLen)

	if prevKvValueLen > 0 {
		entry.PrevKvValue = varData[offset : offset+int(prevKvValueLen)]
	} else {
		entry.PrevKvValue = nil
	}

	return entry, nil
}

// unpackVarDataPool provides reusable byte slices for variable-length data in Unpack.
var unpackVarDataPool = sync.Pool{
	New: func() interface{} {
		buf := make([]byte, unpackVarDataPoolSize)
		return &buf
	},
}

// UnpackPooled creates a RevisionEntry using pooled memory.
// Returns the entry and a release function that MUST be called when done.
// The entry is only valid until release() is called.
//
// Usage:
//
//	entry, release, err := packed.UnpackPooled()
//	if err != nil { return err }
//	defer release()
//	// use entry...
func (p PackedRevisionEntry) UnpackPooled() (*RevisionEntry, func(), error) {
	if len(p) < fixedHeaderSize {
		return nil, nil, errors.New("buffer too small")
	}

	version := p.SchemaVersion()
	if version != RevisionEntrySchemaVersion {
		return nil, nil, errors.New("unsupported schema version")
	}

	keyLen := unpackUint16(p[offsetKeyLen:])
	valueLen := unpackUint32(p[offsetValueLen:])
	prevKvValueLen := unpackUint32(p[offsetPrevKvValueLen:])

	expectedSize := fixedHeaderSize + int(keyLen) + int(valueLen) + int(prevKvValueLen)
	if len(p) < expectedSize {
		return nil, nil, fmt.Errorf("buffer too small for declared lengths: %d < %d", len(p), expectedSize)
	}

	// Get pooled RevisionEntry struct
	entry := revisionEntryPool.Get().(*RevisionEntry)
	entry.Revision = p.Revision()
	entry.CreateRevision = p.CreateRevision()
	entry.ModRevision = p.ModRevision()
	entry.Version = p.Version()
	entry.Lease = p.Lease()
	entry.EventID = p.EventID()
	entry.PrevEventID = p.PrevEventID()
	entry.Type = p.EventType()
	entry.PrevKvCreateRevision = p.PrevKvCreateRevision()
	entry.PrevKvModRevision = p.PrevKvModRevision()
	entry.PrevKvVersion = p.PrevKvVersion()
	entry.PrevKvLease = p.PrevKvLease()

	// Get pooled buffer for variable-length data
	totalVarLen := int(keyLen) + int(valueLen) + int(prevKvValueLen)
	varDataPtr := unpackVarDataPool.Get().(*[]byte)
	varData := *varDataPtr

	if cap(varData) < totalVarLen {
		varData = make([]byte, totalVarLen)
	} else {
		varData = varData[:totalVarLen]
	}

	// Copy all variable-length data in one operation
	copy(varData, p[offsetVariableData:offsetVariableData+totalVarLen])

	// Create subslices for each field
	offset := 0
	entry.Key = varData[offset : offset+int(keyLen)]
	offset += int(keyLen)

	entry.Value = varData[offset : offset+int(valueLen)]
	offset += int(valueLen)

	if prevKvValueLen > 0 {
		entry.PrevKvValue = varData[offset : offset+int(prevKvValueLen)]
	} else {
		entry.PrevKvValue = nil
	}

	release := func() {
		// Clear slice references before returning to pool
		entry.Key = nil
		entry.Value = nil
		entry.PrevKvValue = nil
		revisionEntryPool.Put(entry)

		*varDataPtr = varData
		unpackVarDataPool.Put(varDataPtr)
	}

	return entry, release, nil
}

// PackRevisionEntrySize returns the total size needed to pack a RevisionEntry.
func PackRevisionEntrySize(entry *RevisionEntry) int {
	return fixedHeaderSize + len(entry.Key) + len(entry.Value) + len(entry.PrevKvValue)
}

// PackRevisionEntryInto serializes a RevisionEntry into the provided buffer.
// The buffer must be at least PackRevisionEntrySize(entry) bytes.
// Returns the slice of buf that was used.
func PackRevisionEntryInto(buf []byte, entry *RevisionEntry) PackedRevisionEntry {
	totalSize := PackRevisionEntrySize(entry)

	// Pack fixed fields
	buf[offsetSchemaVersion] = RevisionEntrySchemaVersion
	buf[offsetEventType] = byte(entry.Type)
	packUint16(buf[offsetKeyLen:], uint16(len(entry.Key)))
	packUint32(buf[offsetValueLen:], uint32(len(entry.Value)))
	packInt64(buf[offsetRevision:], entry.Revision)
	packInt64(buf[offsetCreateRevision:], entry.CreateRevision)
	packInt64(buf[offsetModRevision:], entry.ModRevision)
	packInt64(buf[offsetVersion:], entry.Version)
	packInt64(buf[offsetLease:], entry.Lease)
	packInt64(buf[offsetEventID:], entry.EventID)
	packInt64(buf[offsetPrevEventID:], entry.PrevEventID)

	// Pack PrevKv fixed fields
	packUint32(buf[offsetPrevKvValueLen:], uint32(len(entry.PrevKvValue)))
	packInt64(buf[offsetPrevKvCreateRevision:], entry.PrevKvCreateRevision)
	packInt64(buf[offsetPrevKvModRevision:], entry.PrevKvModRevision)
	packInt64(buf[offsetPrevKvVersion:], entry.PrevKvVersion)
	packInt64(buf[offsetPrevKvLease:], entry.PrevKvLease)

	// Pack variable-length fields
	offset := offsetVariableData
	copy(buf[offset:], entry.Key)
	offset += len(entry.Key)
	copy(buf[offset:], entry.Value)
	offset += len(entry.Value)
	copy(buf[offset:], entry.PrevKvValue)

	return buf[:totalSize]
}

// PackRevisionEntry serializes a RevisionEntry into a PackedRevisionEntry.
// This allocates a new buffer each time. For high-throughput paths where
// the caller can provide a buffer, use PackRevisionEntryInto instead.
func PackRevisionEntry(entry *RevisionEntry) PackedRevisionEntry {
	totalSize := PackRevisionEntrySize(entry)
	buf := make([]byte, totalSize)
	return PackRevisionEntryInto(buf, entry)
}

// PackRevisionEntryPooled serializes a RevisionEntry using a pooled buffer.
// Returns the packed entry and a release function that MUST be called when done.
// The packed entry is only valid until release() is called.
//
// Usage:
//
//	packed, release := PackRevisionEntryPooled(entry)
//	defer release()
//	// use packed...
func PackRevisionEntryPooled(entry *RevisionEntry) (PackedRevisionEntry, func()) {
	totalSize := PackRevisionEntrySize(entry)
	bufPtr := packBufPool.Get().(*[]byte)
	buf := *bufPtr

	if cap(buf) < totalSize {
		// Need larger buffer - allocate new one
		buf = make([]byte, totalSize)
	} else {
		buf = buf[:totalSize]
	}

	packed := PackRevisionEntryInto(buf, entry)
	return packed, func() {
		*bufPtr = buf
		packBufPool.Put(bufPtr)
	}
}

// Helper functions for packing/unpacking integers (little-endian)

func packInt64(buf []byte, val int64) {
	buf[0] = byte(val)
	buf[1] = byte(val >> 8)
	buf[2] = byte(val >> 16)
	buf[3] = byte(val >> 24)
	buf[4] = byte(val >> 32)
	buf[5] = byte(val >> 40)
	buf[6] = byte(val >> 48)
	buf[7] = byte(val >> 56)
}

func unpackInt64(buf []byte) int64 {
	return int64(buf[0]) | int64(buf[1])<<8 | int64(buf[2])<<16 | int64(buf[3])<<24 |
		int64(buf[4])<<32 | int64(buf[5])<<40 | int64(buf[6])<<48 | int64(buf[7])<<56
}

func packUint16(buf []byte, val uint16) {
	buf[0] = byte(val)
	buf[1] = byte(val >> 8)
}

func unpackUint16(buf []byte) uint16 {
	return uint16(buf[0]) | uint16(buf[1])<<8
}

func packUint32(buf []byte, val uint32) {
	buf[0] = byte(val)
	buf[1] = byte(val >> 8)
	buf[2] = byte(val >> 16)
	buf[3] = byte(val >> 24)
}

func unpackUint32(buf []byte) uint32 {
	return uint32(buf[0]) | uint32(buf[1])<<8 | uint32(buf[2])<<16 | uint32(buf[3])<<24
}

func PackMetaKey(b []byte, key string) []byte {
	// compacted key format: /meta/<key>
	var i int
	b = append(b[:0], []byte("/meta/")...)
	i += 6
	b = append(b[:i], []byte(key)...)
	i += len(key)
	return b[:i]
}
