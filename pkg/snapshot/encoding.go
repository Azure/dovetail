// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

// Package snapshot provides utilities for creating and reading etcd-compatible
// bbolt snapshot files. This enables bidirectional migration between dovetail
// and etcd.
package snapshot

import (
	"encoding/binary"
	"fmt"
)

// Bucket names used in etcd bbolt snapshots
const (
	// BucketKey is the bucket containing MVCC key-value data
	BucketKey = "key"
	// BucketMeta is the bucket containing cluster metadata
	BucketMeta = "meta"
	// BucketLease is the bucket containing lease data
	BucketLease = "lease"
)

// Meta keys used in the meta bucket
var (
	// MetaKeyConsistentIndex is the key for the consistent index
	MetaKeyConsistentIndex = []byte("consistent_index")
	// MetaKeyScheduledCompactRev is the key for the scheduled compaction revision
	MetaKeyScheduledCompactRev = []byte("scheduledCompactRev")
	// MetaKeyFinishedCompactRev is the key for the finished compaction revision
	MetaKeyFinishedCompactRev = []byte("finishedCompactRev")
	// MetaKeyTerm is the key for the raft term
	MetaKeyTerm = []byte("term")
	// MetaKeyConfState is the key for the raft conf state
	MetaKeyConfState = []byte("confState")
)

// RevisionKeyLen is the length of a revision key (17 bytes: 8 + 1 + 8)
const RevisionKeyLen = 17

// RevisionKeyTombstoneLen is the length of a tombstone revision key (18 bytes)
const RevisionKeyTombstoneLen = 18

// RevToBytes encodes a revision (main, sub) into a 17-byte key.
// Format: [8 bytes main][separator '_'][8 bytes sub]
// This matches etcd's revision key encoding for bbolt.
func RevToBytes(main, sub int64) []byte {
	buf := make([]byte, RevisionKeyLen)
	binary.BigEndian.PutUint64(buf[0:8], uint64(main))
	buf[8] = '_' // separator
	binary.BigEndian.PutUint64(buf[9:17], uint64(sub))
	return buf
}

// RevToBytesTombstone encodes a revision as a tombstone key (18 bytes).
// Tombstone keys have a 't' suffix appended to the revision key.
func RevToBytesTombstone(main, sub int64) []byte {
	buf := make([]byte, RevisionKeyTombstoneLen)
	binary.BigEndian.PutUint64(buf[0:8], uint64(main))
	buf[8] = '_' // separator
	binary.BigEndian.PutUint64(buf[9:17], uint64(sub))
	buf[17] = 't' // tombstone marker
	return buf
}

// BytesToRev decodes a revision key back to (main, sub) values.
// Returns an error if the key is malformed.
func BytesToRev(key []byte) (main, sub int64, isTombstone bool, err error) {
	if len(key) < RevisionKeyLen {
		return 0, 0, false, fmt.Errorf("revision key too short: %d bytes", len(key))
	}

	main = int64(binary.BigEndian.Uint64(key[0:8]))
	if key[8] != '_' {
		return 0, 0, false, fmt.Errorf("invalid revision key separator: %c", key[8])
	}
	sub = int64(binary.BigEndian.Uint64(key[9:17]))

	// Check for tombstone marker
	if len(key) == RevisionKeyTombstoneLen && key[17] == 't' {
		isTombstone = true
	} else if len(key) != RevisionKeyLen {
		return 0, 0, false, fmt.Errorf("invalid revision key length: %d bytes", len(key))
	}

	return main, sub, isTombstone, nil
}

// EncodeUint64 encodes a uint64 value to big-endian bytes.
func EncodeUint64(v uint64) []byte {
	buf := make([]byte, 8)
	binary.BigEndian.PutUint64(buf, v)
	return buf
}

// DecodeUint64 decodes a big-endian uint64 from bytes.
func DecodeUint64(b []byte) (uint64, error) {
	if len(b) < 8 {
		return 0, fmt.Errorf("buffer too short for uint64: %d bytes", len(b))
	}
	return binary.BigEndian.Uint64(b), nil
}

// EncodeInt64 encodes an int64 value to big-endian bytes.
func EncodeInt64(v int64) []byte {
	buf := make([]byte, 8)
	binary.BigEndian.PutUint64(buf, uint64(v))
	return buf
}

// DecodeInt64 decodes a big-endian int64 from bytes.
func DecodeInt64(b []byte) (int64, error) {
	if len(b) < 8 {
		return 0, fmt.Errorf("buffer too short for int64: %d bytes", len(b))
	}
	return int64(binary.BigEndian.Uint64(b)), nil
}

// LeaseIDToBytes encodes a lease ID to bytes for use as a bucket key.
// Lease IDs are stored as big-endian 64-bit integers.
func LeaseIDToBytes(leaseID int64) []byte {
	buf := make([]byte, 8)
	binary.BigEndian.PutUint64(buf, uint64(leaseID))
	return buf
}

// BytesToLeaseID decodes a lease ID from bytes.
func BytesToLeaseID(b []byte) (int64, error) {
	if len(b) < 8 {
		return 0, fmt.Errorf("buffer too short for lease ID: %d bytes", len(b))
	}
	return int64(binary.BigEndian.Uint64(b)), nil
}
