// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package snapshot

import (
	"fmt"

	"github.com/gogo/protobuf/proto"
	"go.etcd.io/bbolt"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/server/v3/lease/leasepb"
)

// KeyValueEntry represents a key-value entry from the snapshot
// with its associated revision information.
type KeyValueEntry struct {
	MainRev     int64
	SubRev      int64
	IsTombstone bool
	KV          *mvccpb.KeyValue
}

// Reader reads etcd-compatible bbolt snapshot files.
type Reader struct {
	db *bbolt.DB
}

// NewReader opens a snapshot file for reading.
func NewReader(path string) (*Reader, error) {
	db, err := bbolt.Open(path, 0600, &bbolt.Options{
		ReadOnly: true,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to open bbolt db: %w", err)
	}

	return &Reader{db: db}, nil
}

// ForEachKey iterates over all key-value entries in revision order.
// The callback receives each entry with its revision information.
// Return an error from the callback to stop iteration.
func (r *Reader) ForEachKey(fn func(entry *KeyValueEntry) error) error {
	return r.db.View(func(tx *bbolt.Tx) error {
		keyBkt := tx.Bucket([]byte(BucketKey))
		if keyBkt == nil {
			// No key bucket means empty snapshot
			return nil
		}

		cursor := keyBkt.Cursor()
		for k, v := cursor.First(); k != nil; k, v = cursor.Next() {
			mainRev, subRev, isTombstone, err := BytesToRev(k)
			if err != nil {
				return fmt.Errorf("failed to decode revision key: %w", err)
			}

			kv := &mvccpb.KeyValue{}
			if err := proto.Unmarshal(v, kv); err != nil {
				return fmt.Errorf("failed to unmarshal KeyValue: %w", err)
			}

			entry := &KeyValueEntry{
				MainRev:     mainRev,
				SubRev:      subRev,
				IsTombstone: isTombstone,
				KV:          kv,
			}

			if err := fn(entry); err != nil {
				return err
			}
		}

		return nil
	})
}

// ForEachLease iterates over all leases in the snapshot.
// Return an error from the callback to stop iteration.
func (r *Reader) ForEachLease(fn func(lease *leasepb.Lease) error) error {
	return r.db.View(func(tx *bbolt.Tx) error {
		leaseBkt := tx.Bucket([]byte(BucketLease))
		if leaseBkt == nil {
			// No lease bucket means no leases
			return nil
		}

		cursor := leaseBkt.Cursor()
		for k, v := cursor.First(); k != nil; k, v = cursor.Next() {
			lease := &leasepb.Lease{}
			if err := proto.Unmarshal(v, lease); err != nil {
				return fmt.Errorf("failed to unmarshal Lease: %w", err)
			}

			if err := fn(lease); err != nil {
				return err
			}
		}

		return nil
	})
}

// GetMetadata returns the snapshot metadata from the meta bucket.
func (r *Reader) GetMetadata() (*SnapshotMetadata, error) {
	meta := &SnapshotMetadata{}

	err := r.db.View(func(tx *bbolt.Tx) error {
		metaBkt := tx.Bucket([]byte(BucketMeta))
		if metaBkt == nil {
			return nil // No meta bucket, return empty metadata
		}

		// Read consistent index
		if v := metaBkt.Get(MetaKeyConsistentIndex); v != nil {
			val, err := DecodeUint64(v)
			if err != nil {
				return fmt.Errorf("failed to decode consistent_index: %w", err)
			}
			meta.ConsistentIndex = val
		}

		// Read scheduled compaction revision
		if v := metaBkt.Get(MetaKeyScheduledCompactRev); v != nil {
			val, err := DecodeInt64(v)
			if err != nil {
				return fmt.Errorf("failed to decode scheduledCompactRev: %w", err)
			}
			meta.ScheduledCompactRev = val
		}

		// Read finished compaction revision
		if v := metaBkt.Get(MetaKeyFinishedCompactRev); v != nil {
			val, err := DecodeInt64(v)
			if err != nil {
				return fmt.Errorf("failed to decode finishedCompactRev: %w", err)
			}
			meta.FinishedCompactRev = val
		}

		// Read term
		if v := metaBkt.Get(MetaKeyTerm); v != nil {
			val, err := DecodeUint64(v)
			if err != nil {
				return fmt.Errorf("failed to decode term: %w", err)
			}
			meta.Term = val
		}

		return nil
	})

	if err != nil {
		return nil, err
	}

	return meta, nil
}

// GetKeyCount returns the number of keys in the snapshot.
func (r *Reader) GetKeyCount() (int64, error) {
	var count int64

	err := r.db.View(func(tx *bbolt.Tx) error {
		keyBkt := tx.Bucket([]byte(BucketKey))
		if keyBkt == nil {
			return nil
		}

		stats := keyBkt.Stats()
		count = int64(stats.KeyN)
		return nil
	})

	if err != nil {
		return 0, err
	}

	return count, nil
}

// GetLeaseCount returns the number of leases in the snapshot.
func (r *Reader) GetLeaseCount() (int64, error) {
	var count int64

	err := r.db.View(func(tx *bbolt.Tx) error {
		leaseBkt := tx.Bucket([]byte(BucketLease))
		if leaseBkt == nil {
			return nil
		}

		stats := leaseBkt.Stats()
		count = int64(stats.KeyN)
		return nil
	})

	if err != nil {
		return 0, err
	}

	return count, nil
}

// GetMaxRevision returns the maximum revision in the snapshot.
// Returns 0 if the snapshot is empty.
func (r *Reader) GetMaxRevision() (int64, error) {
	var maxRev int64

	err := r.db.View(func(tx *bbolt.Tx) error {
		keyBkt := tx.Bucket([]byte(BucketKey))
		if keyBkt == nil {
			return nil
		}

		// Get the last key (highest revision due to big-endian encoding)
		cursor := keyBkt.Cursor()
		k, _ := cursor.Last()
		if k == nil {
			return nil
		}

		mainRev, _, _, err := BytesToRev(k)
		if err != nil {
			return fmt.Errorf("failed to decode revision: %w", err)
		}

		maxRev = mainRev
		return nil
	})

	if err != nil {
		return 0, err
	}

	return maxRev, nil
}

// GetMinRevision returns the minimum revision in the snapshot.
// Returns 0 if the snapshot is empty.
func (r *Reader) GetMinRevision() (int64, error) {
	var minRev int64

	err := r.db.View(func(tx *bbolt.Tx) error {
		keyBkt := tx.Bucket([]byte(BucketKey))
		if keyBkt == nil {
			return nil
		}

		// Get the first key (lowest revision due to big-endian encoding)
		cursor := keyBkt.Cursor()
		k, _ := cursor.First()
		if k == nil {
			return nil
		}

		mainRev, _, _, err := BytesToRev(k)
		if err != nil {
			return fmt.Errorf("failed to decode revision: %w", err)
		}

		minRev = mainRev
		return nil
	})

	if err != nil {
		return 0, err
	}

	return minRev, nil
}

// Close closes the reader and releases resources.
func (r *Reader) Close() error {
	if r.db != nil {
		if err := r.db.Close(); err != nil {
			return fmt.Errorf("failed to close db: %w", err)
		}
		r.db = nil
	}
	return nil
}
