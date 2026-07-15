// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

// Package adminstore provides a lightweight PebbleDB-backed time-series metrics
// store for the Dovetail admin dashboard. It is designed to be best-effort,
// low-overhead, and bounded in disk usage.
//
// Keys use time-bucketed prefixes (category:timestamp) for natural ordering and
// efficient range-delete cleanup. The store runs a background goroutine that
// enforces the configured disk limit by evicting oldest time buckets.
package adminstore

import (
	"encoding/binary"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cockroachdb/pebble"
)

const (
	// defaultMaxDiskUsage is the default disk cap for the admin metrics store (64 MB).
	defaultMaxDiskUsage = 64 * 1024 * 1024

	// diskCheckInterval is how often the background goroutine checks disk usage.
	diskCheckInterval = 30 * time.Second

	// diskUsageTargetRatio is the fraction of maxDiskUsage to target after
	// evicting old entries, leaving headroom to avoid frequent cleanup cycles.
	diskUsageTargetRatio = 0.8

	// memTableSize is the PebbleDB memtable size (1 MB). Small since write
	// volume is tiny (~2 KB every 5 seconds).
	memTableSize = 1 << 20

	// blockCacheSize is the PebbleDB block cache (8 MB). Reads are infrequent
	// (dashboard polling every 5 seconds), so a small cache suffices.
	blockCacheSize = 8 * 1024 * 1024

	// maxOpenFiles caps file descriptors for the metrics store.
	maxOpenFiles = 50

	// l0CompactionThreshold triggers compaction when this many L0 files exist.
	l0CompactionThreshold = 4

	// l0StopWritesMultiplier is applied to l0CompactionThreshold to compute
	// the L0 file count at which Pebble stalls writes.
	l0StopWritesMultiplier = 3

	// targetFileSize is the SSTable target size at L0 (4 MB). Small since
	// total data volume is limited.
	targetFileSize = 4 << 20

	// timeBucketSeconds is the width of each time bucket in seconds.
	// Must match metricsCollectInterval (5s) so each collector write
	// produces a unique key; a wider bucket silently overwrites earlier
	// snapshots within the same window.
	timeBucketSeconds = 5
)

// Entry represents a single metrics entry read from the store.
type Entry struct {
	Timestamp time.Time
	Data      []byte
}

// Store provides a lightweight PebbleDB-backed time-series metrics store.
// Writes are best-effort and non-blocking. Reads return the latest snapshot
// or a range of historical entries for chart rendering.
type Store struct {
	db         *pebble.DB
	blockCache *pebble.Cache
	dir        string

	maxDiskUsage int64
	closed       atomic.Bool

	// Background disk limit enforcement
	enforceDone chan struct{}
	enforceWg   sync.WaitGroup
}

// Open creates and opens a new metrics store at the given directory.
// maxDiskUsage controls the maximum disk space in bytes (0 = default 64 MB).
func Open(dir string, maxDiskUsage int64) (*Store, error) {
	if maxDiskUsage <= 0 {
		maxDiskUsage = defaultMaxDiskUsage
	}

	cache := pebble.NewCache(blockCacheSize)

	opts := &pebble.Options{
		MaxOpenFiles:                maxOpenFiles,
		MemTableSize:                memTableSize,
		L0CompactionThreshold:       l0CompactionThreshold,
		L0StopWritesThreshold:       l0CompactionThreshold * l0StopWritesMultiplier,
		LBaseMaxBytes:               64 << 20,
		DisableWAL:                  false,
		Cache:                       cache,
		MaxConcurrentCompactions:    func() int { return 1 },
		FormatMajorVersion:          pebble.FormatNewest,
		MemTableStopWritesThreshold: 4,
		Levels: []pebble.LevelOptions{
			{TargetFileSize: targetFileSize, Compression: pebble.SnappyCompression},
		},
	}

	db, err := pebble.Open(dir, opts)
	if err != nil {
		cache.Unref()
		return nil, fmt.Errorf("failed to open admin metrics store at %s: %w", dir, err)
	}

	s := &Store{
		db:           db,
		blockCache:   cache,
		dir:          dir,
		maxDiskUsage: maxDiskUsage,
		enforceDone:  make(chan struct{}),
	}

	// Start background disk limit enforcement
	s.enforceWg.Add(1)
	go s.enforceDiskLimits()

	return s, nil
}

// WriteSnapshot writes a metrics snapshot for the given category at the current time.
// This is best-effort: errors are returned but callers should not treat them as fatal.
func (s *Store) WriteSnapshot(category string, data []byte) error {
	if s.closed.Load() {
		return errors.New("store is closed")
	}

	key := makeKey(category, time.Now())
	return s.db.Set(key, data, pebble.NoSync)
}

// ReadLatest returns the most recent entry for the given category.
// Returns nil data if no entry exists.
func (s *Store) ReadLatest(category string) ([]byte, error) {
	if s.closed.Load() {
		return nil, errors.New("store is closed")
	}

	// Seek to the upper bound of this category and iterate backward
	prefix := []byte(category + ":")
	upperBound := categoryUpperBound(category)

	iter, err := s.db.NewIter(&pebble.IterOptions{
		LowerBound: prefix,
		UpperBound: upperBound,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to create iterator: %w", err)
	}
	defer iter.Close()

	// Seek to the last key in the category range
	if !iter.Last() {
		return nil, nil // No entries for this category
	}

	val, err := iter.ValueAndErr()
	if err != nil {
		return nil, fmt.Errorf("failed to read value: %w", err)
	}

	// Copy the value since Pebble may reuse the buffer
	result := make([]byte, len(val))
	copy(result, val)
	return result, nil
}

// ReadRange returns entries for the given category since the specified time.
// Results are ordered oldest to newest.
func (s *Store) ReadRange(category string, since time.Time) ([]Entry, error) {
	if s.closed.Load() {
		return nil, errors.New("store is closed")
	}

	lowerKey := makeKey(category, since)
	upperBound := categoryUpperBound(category)

	iter, err := s.db.NewIter(&pebble.IterOptions{
		LowerBound: lowerKey,
		UpperBound: upperBound,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to create iterator: %w", err)
	}
	defer iter.Close()

	var entries []Entry
	for iter.First(); iter.Valid(); iter.Next() {
		val, err := iter.ValueAndErr()
		if err != nil {
			return nil, fmt.Errorf("failed to read value: %w", err)
		}

		ts := parseTimestamp(iter.Key())
		data := make([]byte, len(val))
		copy(data, val)
		entries = append(entries, Entry{Timestamp: ts, Data: data})
	}

	return entries, nil
}

// Close stops the background goroutine and closes the PebbleDB.
// DiskUsage returns the current on-disk size of the adminstore in bytes.
func (s *Store) DiskUsage() int64 {
	if s.closed.Load() {
		return 0
	}
	return int64(s.db.Metrics().DiskSpaceUsage())
}

func (s *Store) Close() error {
	if s.closed.Swap(true) {
		return nil // Already closed
	}

	close(s.enforceDone)
	s.enforceWg.Wait()

	err := s.db.Close()
	s.blockCache.Unref()
	return err
}

// enforceDiskLimits periodically checks disk usage and evicts oldest entries
// when the configured limit is exceeded.
func (s *Store) enforceDiskLimits() {
	defer s.enforceWg.Done()

	ticker := time.NewTicker(diskCheckInterval)
	defer ticker.Stop()

	for {
		select {
		case <-s.enforceDone:
			return
		case <-ticker.C:
			s.checkAndEnforceLimits()
		}
	}
}

// checkAndEnforceLimits checks current disk usage and deletes oldest entries
// if the limit is exceeded.
func (s *Store) checkAndEnforceLimits() {
	if s.closed.Load() {
		return
	}

	metrics := s.db.Metrics()
	diskUsage := int64(metrics.DiskSpaceUsage())

	if diskUsage <= s.maxDiskUsage {
		return
	}

	targetUsage := int64(float64(s.maxDiskUsage) * diskUsageTargetRatio)

	// Find the oldest keys and delete time buckets until we're under target.
	// We iterate from the beginning and collect category:timestamp prefixes
	// to range-delete.
	iter, err := s.db.NewIter(nil)
	if err != nil {
		return
	}
	defer iter.Close()

	// Collect unique time buckets (category:timestamp pairs) from oldest first
	var deleteUpTo []byte
	estimatedFreed := int64(0)
	needed := diskUsage - targetUsage

	for iter.First(); iter.Valid(); iter.Next() {
		key := iter.Key()
		val, err := iter.ValueAndErr()
		if err != nil {
			break
		}

		estimatedFreed += int64(len(key) + len(val))
		deleteUpTo = make([]byte, len(key))
		copy(deleteUpTo, key)

		if estimatedFreed >= needed {
			break
		}
	}

	if deleteUpTo != nil {
		// Increment the last byte to make it an exclusive upper bound
		upper := make([]byte, len(deleteUpTo)+1)
		copy(upper, deleteUpTo)
		upper[len(deleteUpTo)] = 0

		// Range delete from the beginning up to the computed bound
		if err := s.db.DeleteRange([]byte{0}, upper, pebble.NoSync); err != nil {
			return // Best effort
		}
	}
}

// makeKey creates a PebbleDB key from a category and timestamp.
// Format: "{category}:{timestamp_bucket_big_endian}"
// The timestamp is bucketed into timeBucketSeconds intervals for natural grouping.
func makeKey(category string, t time.Time) []byte {
	bucket := t.Unix() / timeBucketSeconds * timeBucketSeconds
	prefix := []byte(category + ":")
	key := make([]byte, len(prefix)+8)
	copy(key, prefix)
	binary.BigEndian.PutUint64(key[len(prefix):], uint64(bucket))
	return key
}

// categoryUpperBound returns the exclusive upper bound key for iterating a category.
// It increments the last byte of the category prefix before the separator.
func categoryUpperBound(category string) []byte {
	upper := []byte(category + ":")
	// Increment the byte before the colon to get the next category prefix
	upper[len(category)] = ':' + 1
	return upper
}

// parseTimestamp extracts the timestamp from a key created by makeKey.
// makeKey always appends the 8-byte big-endian timestamp bucket as the final
// 8 bytes of the key, so read those directly. Scanning for the ':' separator is
// unsafe because the big-endian bucket can itself contain a ':' (0x3A) byte.
func parseTimestamp(key []byte) time.Time {
	if len(key) < 8 {
		return time.Time{}
	}
	bucket := binary.BigEndian.Uint64(key[len(key)-8:])
	return time.Unix(int64(bucket), 0)
}
