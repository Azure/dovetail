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

// SnapshotMetadata contains cluster metadata stored in the meta bucket.
type SnapshotMetadata struct {
	ConsistentIndex     uint64
	ScheduledCompactRev int64
	FinishedCompactRev  int64
	Term                uint64
}

// Writer writes etcd-compatible bbolt snapshot files.
type Writer struct {
	db       *bbolt.DB
	keyBkt   *bbolt.Bucket
	metaBkt  *bbolt.Bucket
	leaseBkt *bbolt.Bucket
	tx       *bbolt.Tx
	subRev   int64 // Current sub-revision counter for the same main revision
	lastMain int64 // Last main revision seen
}

// NewWriter creates a new snapshot writer at the given path.
// The file is created with 0600 permissions.
func NewWriter(path string) (*Writer, error) {
	db, err := bbolt.Open(path, 0600, &bbolt.Options{
		NoSync:          true, // Sync on close for better write performance
		NoGrowSync:      true,
		FreelistType:    bbolt.FreelistMapType,
		InitialMmapSize: 10 * 1024 * 1024, // 10MB initial mmap
	})
	if err != nil {
		return nil, fmt.Errorf("failed to open bbolt db: %w", err)
	}

	tx, err := db.Begin(true)
	if err != nil {
		db.Close()
		return nil, fmt.Errorf("failed to begin transaction: %w", err)
	}

	// Create the required buckets
	keyBkt, err := tx.CreateBucketIfNotExists([]byte(BucketKey))
	if err != nil {
		tx.Rollback()
		db.Close()
		return nil, fmt.Errorf("failed to create key bucket: %w", err)
	}

	metaBkt, err := tx.CreateBucketIfNotExists([]byte(BucketMeta))
	if err != nil {
		tx.Rollback()
		db.Close()
		return nil, fmt.Errorf("failed to create meta bucket: %w", err)
	}

	leaseBkt, err := tx.CreateBucketIfNotExists([]byte(BucketLease))
	if err != nil {
		tx.Rollback()
		db.Close()
		return nil, fmt.Errorf("failed to create lease bucket: %w", err)
	}

	return &Writer{
		db:       db,
		keyBkt:   keyBkt,
		metaBkt:  metaBkt,
		leaseBkt: leaseBkt,
		tx:       tx,
		subRev:   0,
		lastMain: 0,
	}, nil
}

// WriteKey writes a single key-value entry to the key bucket.
// The revision is the main revision. Sub-revisions are automatically assigned
// in order of writes within the same main revision.
func (w *Writer) WriteKey(revision int64, kv *mvccpb.KeyValue, isTombstone bool) error {
	// Track sub-revisions: reset when main revision changes, increment within same revision
	if revision != w.lastMain {
		w.subRev = 0
		w.lastMain = revision
	} else {
		w.subRev++
	}

	// Create the revision key
	var revKey []byte
	if isTombstone {
		revKey = RevToBytesTombstone(revision, w.subRev)
	} else {
		revKey = RevToBytes(revision, w.subRev)
	}

	// Marshal the KeyValue protobuf
	data, err := proto.Marshal(kv)
	if err != nil {
		return fmt.Errorf("failed to marshal KeyValue: %w", err)
	}

	// Write to the key bucket
	if err := w.keyBkt.Put(revKey, data); err != nil {
		return fmt.Errorf("failed to put key: %w", err)
	}

	return nil
}

// WriteKeyWithSubRev writes a key-value entry with an explicit sub-revision.
// This is useful when importing data where sub-revisions are already known.
func (w *Writer) WriteKeyWithSubRev(mainRev, subRev int64, kv *mvccpb.KeyValue, isTombstone bool) error {
	// Create the revision key
	var revKey []byte
	if isTombstone {
		revKey = RevToBytesTombstone(mainRev, subRev)
	} else {
		revKey = RevToBytes(mainRev, subRev)
	}

	// Marshal the KeyValue protobuf
	data, err := proto.Marshal(kv)
	if err != nil {
		return fmt.Errorf("failed to marshal KeyValue: %w", err)
	}

	// Write to the key bucket
	if err := w.keyBkt.Put(revKey, data); err != nil {
		return fmt.Errorf("failed to put key: %w", err)
	}

	return nil
}

// WriteLease writes a lease entry to the lease bucket.
func (w *Writer) WriteLease(lease *leasepb.Lease) error {
	// Marshal the Lease protobuf
	data, err := proto.Marshal(lease)
	if err != nil {
		return fmt.Errorf("failed to marshal Lease: %w", err)
	}

	// Lease IDs are stored as big-endian 64-bit keys
	leaseKey := LeaseIDToBytes(lease.ID)

	// Write to the lease bucket
	if err := w.leaseBkt.Put(leaseKey, data); err != nil {
		return fmt.Errorf("failed to put lease: %w", err)
	}

	return nil
}

// WriteMetadata writes cluster metadata to the meta bucket.
func (w *Writer) WriteMetadata(meta *SnapshotMetadata) error {
	// Write consistent index
	if err := w.metaBkt.Put(MetaKeyConsistentIndex, EncodeUint64(meta.ConsistentIndex)); err != nil {
		return fmt.Errorf("failed to put consistent_index: %w", err)
	}

	// Write scheduled compaction revision (must be 17-byte revision format for etcd compatibility)
	if err := w.metaBkt.Put(MetaKeyScheduledCompactRev, RevToBytes(meta.ScheduledCompactRev, 0)); err != nil {
		return fmt.Errorf("failed to put scheduledCompactRev: %w", err)
	}

	// Write finished compaction revision (must be 17-byte revision format for etcd compatibility)
	if err := w.metaBkt.Put(MetaKeyFinishedCompactRev, RevToBytes(meta.FinishedCompactRev, 0)); err != nil {
		return fmt.Errorf("failed to put finishedCompactRev: %w", err)
	}

	// Write term
	if err := w.metaBkt.Put(MetaKeyTerm, EncodeUint64(meta.Term)); err != nil {
		return fmt.Errorf("failed to put term: %w", err)
	}

	return nil
}

// WriteConfState writes the raft conf state to the meta bucket.
// This is required for etcd to properly restore the snapshot.
func (w *Writer) WriteConfState(confState []byte) error {
	if err := w.metaBkt.Put(MetaKeyConfState, confState); err != nil {
		return fmt.Errorf("failed to put confState: %w", err)
	}
	return nil
}

// WriteBackendMeta writes etcd backend-specific metadata.
// This initializes the bucket correctly so etcd's backend can read it.
func (w *Writer) WriteBackendMeta() error {
	// Create the "members" and "members_removed" buckets that etcd expects
	if _, err := w.tx.CreateBucketIfNotExists([]byte("members")); err != nil {
		return fmt.Errorf("failed to create members bucket: %w", err)
	}
	if _, err := w.tx.CreateBucketIfNotExists([]byte("members_removed")); err != nil {
		return fmt.Errorf("failed to create members_removed bucket: %w", err)
	}

	// Create the cluster bucket
	if _, err := w.tx.CreateBucketIfNotExists([]byte("cluster")); err != nil {
		return fmt.Errorf("failed to create cluster bucket: %w", err)
	}

	// Create auth buckets (even if empty, etcd expects them)
	if _, err := w.tx.CreateBucketIfNotExists([]byte("authUsers")); err != nil {
		return fmt.Errorf("failed to create authUsers bucket: %w", err)
	}
	if _, err := w.tx.CreateBucketIfNotExists([]byte("authRoles")); err != nil {
		return fmt.Errorf("failed to create authRoles bucket: %w", err)
	}

	// Create alarm bucket (etcd expects it for alarm state)
	if _, err := w.tx.CreateBucketIfNotExists([]byte("alarm")); err != nil {
		return fmt.Errorf("failed to create alarm bucket: %w", err)
	}

	// Note: meta bucket is already created in NewWriter, but etcd's backend
	// expects a specific meta bucket name. The one we create is sufficient.

	return nil
}

// Commit commits the transaction and syncs to disk.
// Must be called before Close for changes to be persisted.
func (w *Writer) Commit() error {
	if err := w.tx.Commit(); err != nil {
		return fmt.Errorf("failed to commit transaction: %w", err)
	}
	w.tx = nil
	return nil
}

// Close closes the writer and releases resources.
// If Commit was not called, all changes are rolled back.
func (w *Writer) Close() error {
	if w.tx != nil {
		w.tx.Rollback()
		w.tx = nil
	}
	if w.db != nil {
		if err := w.db.Close(); err != nil {
			return fmt.Errorf("failed to close db: %w", err)
		}
		w.db = nil
	}
	return nil
}
