// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package bitcache

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cockroachdb/pebble"
)

const (
	// defaultMaxDiskUsage is the maximum disk space the Pebble-backed cache may
	// consume before oldest entries are evicted (8 GB).
	defaultMaxDiskUsage = 8 * 1024 * 1024 * 1024

	// defaultDiskCheckInterval is how often the background goroutine checks
	// whether disk usage exceeds the configured limit.
	defaultDiskCheckInterval = 1 * time.Minute

	// defaultMemTableSize is the Pebble memtable size. Smaller values flush
	// to L0 faster, reducing the window where batch data is pinned on the Go
	// heap (critical with CGO_ENABLED=0 where all Pebble allocations are
	// Go-managed). 16 MB × 4 memtables = 64 MB worst-case retention.
	defaultMemTableSize = 16 << 20

	// defaultL0CompactionThreshold is the number of L0 files that triggers
	// Pebble compaction. Lower values keep read amplification down.
	defaultL0CompactionThreshold = 8

	// defaultBlockCacheSize is the Pebble block cache size. With CGO_ENABLED=0,
	// the block cache lives on the Go heap, so it is sized conservatively. The
	// MemCache layer above is the primary read cache; this L2 block cache only
	// serves cold and warmup reads, but 256 MB meaningfully cuts the per-shard
	// block-cache mutex contention seen on those residual misses.
	defaultBlockCacheSize = 256 * 1024 * 1024

	// defaultMemTableStopWritesThreshold is the number of memtables allowed
	// before Pebble stalls writes waiting for flush. With 4 flush workers,
	// the default Pebble value of 2 is too low, causing write stalls when
	// only 1 active + 1 frozen memtable are available. Setting to 4 matches
	// the AdminStore configuration and allows 1 active + 3 queued memtables.
	defaultMemTableStopWritesThreshold = 4

	// defaultMaxConcurrentCompactions is the maximum number of concurrent
	// compaction operations Pebble will run. Higher values speed up compaction
	// at the cost of more CPU and I/O bandwidth.
	defaultMaxConcurrentCompactions = 2

	// maxOpenFiles caps the number of file descriptors Pebble keeps open.
	maxOpenFiles = 500

	// l0StopWritesMultiplier is applied to L0CompactionThreshold to compute
	// the L0 file count at which Pebble stalls writes until compaction catches up.
	l0StopWritesMultiplier = 3

	// targetFileSize is the target size for Pebble's SSTables at L0 (64 MB).
	targetFileSize = 64 << 20

	// marshalBufferInitialSize is the initial capacity of pooled byte buffers
	// used for marshaling cache entries (4 KB).
	marshalBufferInitialSize = 4096

	// diskUsageTargetRatio is the fraction of maxDiskUsage to target after
	// evicting old entries, leaving headroom to avoid frequent compaction cycles.
	diskUsageTargetRatio = 0.8
)

// DiskCache provides a persistent key-value store backed by Pebble (CockroachDB's LSM store).
//
// Design highlights:
//   - Uses Pebble's LSM-tree storage for efficient compaction and range operations
//   - Revision-based compaction: Compact(N) efficiently deletes all keys < N using range tombstones
//   - No manual tuning required: Pebble handles compaction automatically
//   - Efficient batch operations: BatchSet and BatchGet for bulk operations
//   - Background disk limit enforcement: Monitors and enforces disk usage limits
//
// The structure implements the Cache interface (see cache.go) and is intended
// for workloads where efficient range operations and automatic compaction are required.
type DiskCache[V any] struct {
	db         *pebble.DB
	blockCache *pebble.Cache
	dir        string

	// Marshaling
	marshaler Marshaler[V]

	// Stats (atomic counters)
	keyCount atomic.Int64
	reads    atomic.Int64
	writes   atomic.Int64
	deletes  atomic.Int64

	// State
	closed atomic.Bool

	// Configuration
	maxDiskUsage      int64
	diskCheckInterval time.Duration

	// Buffer pool for marshaling
	marshalBufPool *BufferPool

	// Background disk limit enforcement
	enforceLimitsDone chan struct{}
	enforceLimitsWg   sync.WaitGroup
}

// DiskCacheConfig holds configuration options for DiskCache
type DiskCacheConfig struct {
	// MaxDiskUsage is the maximum total disk usage in bytes
	// If 0, defaults to 8GB
	MaxDiskUsage int64

	// DiskCheckInterval is how often to check disk usage for limit enforcement
	// If 0, defaults to 1 minute
	DiskCheckInterval time.Duration

	// MemTableSize is the size of Pebble's memtable in bytes
	// If 0, defaults to 32MB
	MemTableSize int

	// MemTableStopWritesThreshold is the number of memtables allowed before
	// Pebble stalls writes. Must be >= 2. With flush workers, this should be
	// high enough to avoid stalls (default 4 = 1 active + 3 queued).
	// If 0, defaults to 4.
	MemTableStopWritesThreshold int

	// MaxConcurrentCompactions is the maximum number of concurrent compaction
	// operations. Higher values speed up compaction at the cost of more CPU/IO.
	// If 0, defaults to 2.
	MaxConcurrentCompactions int

	// L0CompactionThreshold is the number of L0 files that triggers compaction
	// If 0, defaults to 8
	L0CompactionThreshold int

	// L0StopWritesThreshold is the number of L0 files at which Pebble stalls
	// writes until compaction catches up. If 0, defaults to
	// L0CompactionThreshold * l0StopWritesMultiplier (3x).
	L0StopWritesThreshold int

	// CacheSize is the size of Pebble's block cache in bytes
	// A larger cache reduces disk I/O and lock contention on cache shards
	// If 0, defaults to defaultBlockCacheSize (256 MB)
	CacheSize int64
}

// NewDiskCache creates a new Pebble-based cache in the specified directory with a marshaler
func NewDiskCache[V any](dir string, marshaler Marshaler[V]) (*DiskCache[V], error) {
	return NewDiskCacheWithConfig(dir, DiskCacheConfig{}, marshaler)
}

// NewDiskCacheWithConfig creates a new Pebble-based cache with custom configuration and marshaler
func NewDiskCacheWithConfig[V any](dir string, config DiskCacheConfig, marshaler Marshaler[V]) (*DiskCache[V], error) {
	// Apply defaults
	if config.MaxDiskUsage <= 0 {
		config.MaxDiskUsage = defaultMaxDiskUsage
	}
	if config.DiskCheckInterval <= 0 {
		config.DiskCheckInterval = defaultDiskCheckInterval
	}
	if config.MemTableSize <= 0 {
		config.MemTableSize = defaultMemTableSize
	}
	if config.MemTableStopWritesThreshold <= 0 {
		config.MemTableStopWritesThreshold = defaultMemTableStopWritesThreshold
	}
	if config.MaxConcurrentCompactions <= 0 {
		config.MaxConcurrentCompactions = defaultMaxConcurrentCompactions
	}
	if config.L0CompactionThreshold <= 0 {
		config.L0CompactionThreshold = defaultL0CompactionThreshold
	}
	if config.L0StopWritesThreshold <= 0 {
		config.L0StopWritesThreshold = config.L0CompactionThreshold * l0StopWritesMultiplier
	}
	if config.CacheSize <= 0 {
		config.CacheSize = defaultBlockCacheSize
	}

	// Create block cache to reduce disk I/O and lock contention
	// Pebble shards the cache across 4*NumCPU shards; larger cache means
	// more blocks stay cached and fewer Set() calls contend on shard mutexes
	blockCache := pebble.NewCache(config.CacheSize)

	// Configure Pebble options optimized for cache workload (no durability needed)
	opts := &pebble.Options{
		Cache:                       blockCache,
		MaxOpenFiles:                maxOpenFiles,
		MemTableSize:                uint64(config.MemTableSize),
		MemTableStopWritesThreshold: config.MemTableStopWritesThreshold,
		MaxConcurrentCompactions:    func() int { return config.MaxConcurrentCompactions },
		L0CompactionThreshold:       config.L0CompactionThreshold,
		L0StopWritesThreshold:       config.L0StopWritesThreshold,
		Levels: []pebble.LevelOptions{
			{TargetFileSize: targetFileSize},
		},
		DisableWAL: true,
		// All writes use pebble.NoSync so WAL is never fsync'd.
		// Data survives clean shutdown but may be lost on crash - acceptable for cache.
	}

	db, err := pebble.Open(dir, opts)
	if err != nil {
		blockCache.Unref()
		return nil, fmt.Errorf("failed to open pebble db: %w", err)
	}

	cache := &DiskCache[V]{
		db:                db,
		blockCache:        blockCache,
		dir:               dir,
		marshaler:         marshaler,
		maxDiskUsage:      config.MaxDiskUsage,
		diskCheckInterval: config.DiskCheckInterval,
		marshalBufPool:    NewBufferPool(marshalBufferInitialSize),
		enforceLimitsDone: make(chan struct{}),
	}

	// Start background disk limit enforcement. The goroutine runs one immediate
	// check before the first ticker fires to handle pre-existing data from a
	// previous run (e.g. a 30 GB cache directory after restart with a 10 GB limit).
	cache.enforceLimitsWg.Add(1)
	go cache.enforceDiskLimitsLoop()

	return cache, nil
}

// encodeKey converts an int64 key to big-endian bytes for lexicographic ordering
func encodeKey(key int64) []byte {
	buf := make([]byte, 8)
	binary.BigEndian.PutUint64(buf, uint64(key))
	return buf
}

// decodeKey converts big-endian bytes back to int64
func decodeKey(b []byte) int64 {
	return int64(binary.BigEndian.Uint64(b))
}

// keyIndex pairs an original index with a key for sorted batch operations
type keyIndex struct {
	idx int
	key int64
}

// Get retrieves the value for the given key
func (c *DiskCache[V]) Get(key int64) (V, error) {
	var zero V
	if c.closed.Load() {
		return zero, ErrCacheClosed
	}

	pebbleKey := encodeKey(key)
	data, closer, err := c.db.Get(pebbleKey)
	if err == pebble.ErrNotFound {
		return zero, ErrKeyNotFound
	}
	if err != nil {
		return zero, fmt.Errorf("get: %w", err)
	}
	defer closer.Close()

	var value V
	if err := c.marshaler.Unmarshal(data, &value); err != nil {
		return zero, fmt.Errorf("unmarshal: %w", err)
	}

	c.reads.Add(1)
	return value, nil
}

// GetInto retrieves the value for the given key into the provided target
// This allows the caller to reuse/pool V objects to avoid allocations
func (c *DiskCache[V]) GetInto(key int64, target *V) error {
	if c.closed.Load() {
		return ErrCacheClosed
	}

	pebbleKey := encodeKey(key)
	data, closer, err := c.db.Get(pebbleKey)
	if err == pebble.ErrNotFound {
		return ErrKeyNotFound
	}
	if err != nil {
		return fmt.Errorf("get: %w", err)
	}
	defer closer.Close()

	if err := c.marshaler.Unmarshal(data, target); err != nil {
		return fmt.Errorf("unmarshal: %w", err)
	}

	c.reads.Add(1)
	return nil
}

// Set stores a key-value pair in the cache
func (c *DiskCache[V]) Set(key int64, value V) error {
	if c.closed.Load() {
		return ErrCacheClosed
	}

	pebbleKey := encodeKey(key)

	// Get buffer from pool
	buf := c.marshalBufPool.Get()
	defer c.marshalBufPool.Put(buf)

	// Marshal value
	data, err := c.marshaler.Marshal(value, buf)
	if err != nil {
		return fmt.Errorf("marshal: %w", err)
	}

	// Write to Pebble (NoSync for performance - data is durable after Sync() call)
	if err := c.db.Set(pebbleKey, data, pebble.NoSync); err != nil {
		return fmt.Errorf("set: %w", err)
	}

	c.writes.Add(1)
	c.keyCount.Add(1)
	return nil
}

// BatchSet performs bulk inserts for maximum performance
func (c *DiskCache[V]) BatchSet(entries []struct {
	Key   int64
	Value V
}) error {
	if c.closed.Load() {
		return ErrCacheClosed
	}

	if len(entries) == 0 {
		return nil
	}

	batch := c.db.NewBatch()
	defer batch.Close()

	for _, entry := range entries {
		pebbleKey := encodeKey(entry.Key)

		// Get buffer from pool for each entry
		buf := c.marshalBufPool.Get()

		// Marshal value
		data, err := c.marshaler.Marshal(entry.Value, buf)
		if err != nil {
			c.marshalBufPool.Put(buf)
			return fmt.Errorf("marshal: %w", err)
		}

		// Add to batch
		if err := batch.Set(pebbleKey, data, nil); err != nil {
			c.marshalBufPool.Put(buf)
			return fmt.Errorf("batch set: %w", err)
		}

		c.marshalBufPool.Put(buf)
	}

	// Commit batch
	if err := batch.Commit(pebble.NoSync); err != nil {
		return fmt.Errorf("commit: %w", err)
	}

	c.writes.Add(int64(len(entries)))
	c.keyCount.Add(int64(len(entries)))
	return nil
}

// BatchSetWithBuffer performs bulk inserts using a caller-provided buffer.
// This eliminates sync.Pool contention by allowing each flush worker to maintain
// its own reusable buffer. The returned buffer may be larger than the input if
// it needed to grow - callers should use the returned buffer for subsequent calls.
func (c *DiskCache[V]) BatchSetWithBuffer(entries []struct {
	Key   int64
	Value V
}, buf []byte) ([]byte, error) {
	if c.closed.Load() {
		return buf, ErrCacheClosed
	}

	if len(entries) == 0 {
		return buf, nil
	}

	batch := c.db.NewBatch()
	defer batch.Close()

	// Reset buffer length but keep capacity
	buf = buf[:0]

	for _, entry := range entries {
		pebbleKey := encodeKey(entry.Key)

		dataStart := len(buf)

		// Ensure capacity for marshaled data
		neededSize := c.marshaler.MarshalSize(entry.Value)
		if neededSize > 0 && cap(buf)-len(buf) < neededSize {
			newCap := len(buf) + neededSize
			if newCap < cap(buf)*2 {
				newCap = cap(buf) * 2
			}
			newBuf := make([]byte, len(buf), newCap)
			copy(newBuf, buf)
			buf = newBuf
		}

		// Marshal value
		data, err := c.marshaler.Marshal(entry.Value, buf[len(buf):cap(buf)])
		if err != nil {
			return buf, fmt.Errorf("marshal: %w", err)
		}

		// Check if marshaler used our buffer or allocated a new one
		if len(data) > 0 && cap(data) == cap(buf[dataStart:cap(buf)]) {
			// Data is within our buffer, extend
			buf = buf[:dataStart+len(data)]
		} else {
			// Marshaler returned a new slice, append
			buf = append(buf, data...)
		}

		// Add to batch using the data from our buffer
		if err := batch.Set(pebbleKey, buf[dataStart:], nil); err != nil {
			return buf, fmt.Errorf("batch set: %w", err)
		}
	}

	// Commit batch
	if err := batch.Commit(pebble.NoSync); err != nil {
		return buf, fmt.Errorf("commit: %w", err)
	}

	c.writes.Add(int64(len(entries)))
	c.keyCount.Add(int64(len(entries)))
	return buf, nil
}

// BatchGet retrieves multiple values efficiently for prefetching.
// Keys are sorted and looked up via a single iterator using SeekGE,
// exploiting LSM-tree locality for better performance.
// Results are returned in the original key order.
func (c *DiskCache[V]) BatchGet(keys []int64) ([]V, []error) {
	values := make([]V, len(keys))
	errs := make([]error, len(keys))

	if c.closed.Load() {
		for i := range errs {
			errs[i] = ErrCacheClosed
		}
		return values, errs
	}

	if len(keys) == 0 {
		return values, errs
	}

	// Build sorted index
	sorted := make([]keyIndex, len(keys))
	for i, key := range keys {
		sorted[i] = keyIndex{idx: i, key: key}
	}
	slices.SortFunc(sorted, func(a, b keyIndex) int {
		return cmp.Compare(a.key, b.key)
	})

	// Single iterator, seek to each key in order
	iter, err := c.db.NewIter(nil)
	if err != nil {
		for i := range errs {
			errs[i] = fmt.Errorf("create iterator: %w", err)
		}
		return values, errs
	}
	defer iter.Close()

	for _, ki := range sorted {
		pebbleKey := encodeKey(ki.key)

		if !iter.SeekGE(pebbleKey) {
			errs[ki.idx] = ErrKeyNotFound
			continue
		}

		// Check exact match (SeekGE returns >= key)
		if !bytes.Equal(iter.Key(), pebbleKey) {
			errs[ki.idx] = ErrKeyNotFound
			continue
		}

		if err := c.marshaler.Unmarshal(iter.Value(), &values[ki.idx]); err != nil {
			errs[ki.idx] = fmt.Errorf("unmarshal: %w", err)
		}
	}

	c.reads.Add(int64(len(keys)))
	return values, errs
}

// Has checks if a key exists in the cache
func (c *DiskCache[V]) Has(key int64) bool {
	if c.closed.Load() {
		return false
	}

	pebbleKey := encodeKey(key)
	_, closer, err := c.db.Get(pebbleKey)
	if err != nil {
		return false
	}
	closer.Close()
	return true
}

// Stats returns cache statistics
func (c *DiskCache[V]) Stats() Stats {
	metrics := c.db.Metrics()

	return Stats{
		Keys:      c.keyCount.Load(),
		DataSize:  int64(metrics.DiskSpaceUsage()),
		IndexSize: 0, // Pebble manages internally
		Reads:     c.reads.Load(),
		Writes:    c.writes.Load(),
		Deletes:   c.deletes.Load(),
		Segments:  metrics.Total().NumFiles,
	}
}

// Compact removes all keys less than the given revision using an efficient range delete.
// This is O(1) - Pebble writes a single range tombstone and actual deletion happens
// lazily during LSM compaction.
func (c *DiskCache[V]) Compact(revision int64) error {
	if c.closed.Load() {
		return ErrCacheClosed
	}

	if revision <= 0 {
		return nil // Nothing to compact
	}

	// DeleteRange is O(1) - just writes a tombstone
	startKey := encodeKey(0)
	endKey := encodeKey(revision)

	// Use NoSync since this is a cache - no durability needed
	if err := c.db.DeleteRange(startKey, endKey, pebble.NoSync); err != nil {
		return fmt.Errorf("delete range: %w", err)
	}

	c.deletes.Add(1)
	return nil
}

// Sync forces a sync of any pending writes to disk
func (c *DiskCache[V]) Sync() error {
	if c.closed.Load() {
		return ErrCacheClosed
	}

	// Flush memtable to disk
	_, err := c.db.AsyncFlush()
	if err != nil {
		return fmt.Errorf("flush: %w", err)
	}

	return nil
}

// Close closes the cache and flushes any pending writes
func (c *DiskCache[V]) Close() error {
	if !c.closed.CompareAndSwap(false, true) {
		return nil // Already closed
	}

	// Stop background disk limit enforcement
	close(c.enforceLimitsDone)
	c.enforceLimitsWg.Wait()

	// Flush memtable to disk to ensure all data is persisted
	// This is required because WAL is disabled for performance
	if err := c.db.Flush(); err != nil {
		return fmt.Errorf("flush before close: %w", err)
	}

	// Close Pebble
	if err := c.db.Close(); err != nil {
		return fmt.Errorf("close pebble: %w", err)
	}

	// Release block cache reference after DB is closed
	if c.blockCache != nil {
		c.blockCache.Unref()
	}

	return nil
}

// enforceDiskLimitsLoop periodically checks disk usage and enforces limits.
// It also runs one immediate check before the first ticker fires to reclaim
// space from pre-existing data after a process restart.
func (c *DiskCache[V]) enforceDiskLimitsLoop() {
	defer c.enforceLimitsWg.Done()

	// Run once immediately so that a cache directory that already exceeds the
	// limit (e.g. after a restart) is trimmed before the first tick.
	c.enforceDiskLimits()

	ticker := time.NewTicker(c.diskCheckInterval)
	defer ticker.Stop()

	for {
		select {
		case <-c.enforceLimitsDone:
			return
		case <-ticker.C:
			c.enforceDiskLimits()
		}
	}
}

// enforceDiskLimits removes the oldest keys when total disk usage exceeds
// maxDiskUsage. It uses Pebble's EstimatedDiskUsage to binary-search for the
// smallest cutoff key that would free enough space, then calls DeleteRange to
// write a range tombstone followed by a forced Pebble compaction to reclaim
// physical disk space immediately.
//
// This approach is correct across restarts because it never relies on the
// in-memory keyCount counter; it works directly from Pebble's SSTable metadata.
func (c *DiskCache[V]) enforceDiskLimits() {
	if c.maxDiskUsage <= 0 {
		return
	}

	metrics := c.db.Metrics()
	usage := int64(metrics.DiskSpaceUsage())

	if usage <= c.maxDiskUsage {
		return // Under limit
	}

	// Target 80% of max to leave headroom and avoid thrashing.
	targetUsage := int64(float64(c.maxDiskUsage) * diskUsageTargetRatio)
	bytesToFree := usage - targetUsage

	if bytesToFree <= 0 {
		return
	}

	slog.Info("disk cache over limit, enforcing",
		"usage_bytes", usage,
		"limit_bytes", c.maxDiskUsage,
		"bytes_to_free", bytesToFree,
		"dir", c.dir,
	)

	// Locate the minimum and maximum live keys.
	iter, err := c.db.NewIter(nil)
	if err != nil {
		slog.Warn("disk cache enforcement: failed to create iterator", "error", err, "dir", c.dir)
		return
	}
	if !iter.First() {
		iter.Close()
		return // Empty database
	}
	minKey := decodeKey(iter.Key())
	if !iter.Last() {
		iter.Close()
		return
	}
	maxKey := decodeKey(iter.Key())
	iter.Close()

	if minKey >= maxKey {
		return // Nothing meaningful to evict
	}

	// Binary-search for the smallest cutoff key where the estimated disk
	// usage of [0, cutoffKey) is at least bytesToFree. EstimatedDiskUsage
	// operates on SSTable block metadata and is O(files) — much cheaper than
	// iterating individual records.
	startEncoded := encodeKey(0)
	cutoffKey, found := c.findEvictionCutoff(startEncoded, minKey, maxKey, bytesToFree)
	if !found {
		// Could not find a point that frees enough space; compact everything
		// up to (but not including) maxKey to avoid deleting all live data.
		cutoffKey = maxKey
	}

	if cutoffKey <= minKey {
		return
	}

	if err := c.compactAndReclaim(cutoffKey); err != nil {
		slog.Warn("disk cache enforcement: compaction failed", "error", err, "dir", c.dir)
		return
	}

	// Re-measure and log the result.
	newUsage := int64(c.db.Metrics().DiskSpaceUsage())
	freed := usage - newUsage
	slog.Info("disk cache enforcement complete",
		"usage_before_bytes", usage,
		"usage_after_bytes", newUsage,
		"freed_bytes", freed,
		"cutoff_key", cutoffKey,
		"dir", c.dir,
	)

	if newUsage > c.maxDiskUsage {
		slog.Warn("disk cache still over limit after enforcement",
			"usage_bytes", newUsage,
			"limit_bytes", c.maxDiskUsage,
			"dir", c.dir,
		)
	}
}

// findEvictionCutoff binary-searches the key range [minKey, maxKey] for the
// smallest key K such that EstimatedDiskUsage([0, K)) >= bytesToFree.
// Returns (K, true) on success or (0, false) if no such K is found within the
// range (meaning we should compact everything up to maxKey).
func (c *DiskCache[V]) findEvictionCutoff(startEncoded []byte, minKey, maxKey, bytesToFree int64) (int64, bool) {
	lo, hi := minKey, maxKey
	result := int64(0)
	found := false

	for lo <= hi {
		mid := lo + (hi-lo)/2

		endEncoded := encodeKey(mid)
		estimated, err := c.db.EstimateDiskUsage(startEncoded, endEncoded)
		if err != nil {
			// If estimation fails, skip this midpoint and search lower half.
			hi = mid - 1
			continue
		}

		if int64(estimated) >= bytesToFree {
			// This cutoff frees enough space; try to find a smaller one.
			result = mid
			found = true
			hi = mid - 1
		} else {
			// Not enough; need a larger cutoff.
			lo = mid + 1
		}
	}

	return result, found
}

// compactAndReclaim writes a range tombstone for [0, revision) and then forces
// a Pebble compaction over the same range to immediately reclaim disk space.
// Unlike Compact() (which only writes the tombstone and relies on Pebble's
// automatic background compaction), this method blocks until physical space
// is actually freed.
func (c *DiskCache[V]) compactAndReclaim(revision int64) error {
	if c.closed.Load() {
		return ErrCacheClosed
	}

	if revision <= 0 {
		return nil
	}

	startKey := encodeKey(0)
	endKey := encodeKey(revision)

	// Write the range tombstone (O(1)).
	if err := c.db.DeleteRange(startKey, endKey, pebble.NoSync); err != nil {
		return fmt.Errorf("delete range: %w", err)
	}

	c.deletes.Add(1)

	// Force Pebble to compact the deleted range so that the tombstone is
	// processed and the underlying SSTable blocks are physically removed.
	// parallelize=true lets Pebble use multiple compaction workers.
	if err := c.db.Compact(startKey, endKey, true); err != nil {
		// Non-fatal: the tombstone was written; space will be reclaimed
		// eventually by Pebble's background compaction.
		return fmt.Errorf("forced compaction: %w", err)
	}

	return nil
}
