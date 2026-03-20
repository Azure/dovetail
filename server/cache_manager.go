package server

import (
	"context"
	"errors"
	"fmt"
	"os"

	"github.com/Azure/dovetail/pkg/bitcache"
	"github.com/Azure/dovetail/pkg/logger"
)

const (
	// defaultCacheMaxDiskUsage is the maximum disk space the on-disk event
	// cache is allowed to consume before older entries are evicted (10 GB).
	defaultCacheMaxDiskUsage = 10 * 1024 * 1024 * 1024

	// defaultMemCacheShardCount is the number of shards used by the in-memory
	// cache layer. More shards reduce lock contention at the cost of slightly
	// higher memory overhead per shard.
	defaultMemCacheShardCount = 128
)

// CacheManager consolidates cache-related fields and methods for the Store.
// It manages a disk-backed cache with an in-memory layer for fast access.
type CacheManager struct {
	cache       bitcache.Cache[[]byte]
	cacheDir    string
	memorySize  int64
	segmentSize int64

	// Configurable limits (0 = use compiled default)
	maxDiskUsage int64 // Maximum disk space for the on-disk cache (default: 10 GB)
	shardCount   int   // Number of shards in the in-memory cache (default: 128)

	// diskEnabled controls whether the Pebble disk cache layer is active.
	// When false, only the in-memory MemCache layer is used; the backing
	// DiskCache is replaced with a no-op stub. Default is true.
	diskEnabled *bool // nil = default (true)

	// Pebble disk cache tuning (0 = use compiled default)
	diskMemTableSize                int   // Pebble memtable size in bytes
	diskMemTableStopWritesThreshold int   // Number of memtables before write stall
	diskMaxConcurrentCompactions    int   // Maximum concurrent compaction operations
	diskL0CompactionThreshold       int   // L0 files triggering compaction
	diskL0StopWritesThreshold       int   // L0 files triggering write stall
	diskCacheSize                   int64 // Pebble block cache size in bytes
}

// NewCacheManager creates a new CacheManager with the given configuration.
// The cache is not opened until Open() is called.
func NewCacheManager(cacheDir string, memorySize, segmentSize int64, maxDiskUsage int64, shardCount int) *CacheManager {
	return &CacheManager{
		cacheDir:     cacheDir,
		memorySize:   memorySize,
		segmentSize:  segmentSize,
		maxDiskUsage: maxDiskUsage,
		shardCount:   shardCount,
	}
}

// Open initializes and opens the cache.
// Creates the cache directory if it doesn't exist.
func (cm *CacheManager) Open(ctx context.Context) error {
	if cm.cacheDir == "" {
		// No cache directory configured, cache is disabled
		return nil
	}

	// Create cache directory if it doesn't exist (0700 = owner-only access)
	if err := os.MkdirAll(cm.cacheDir, 0700); err != nil {
		return fmt.Errorf("failed to create cache directory: %w", err)
	}

	// Determine whether the Pebble disk cache layer is enabled.
	// Default is true; setting --cache-disk-enabled=false uses only MemCache.
	useDisk := cm.diskEnabled == nil || *cm.diskEnabled

	// Create the backing cache — either Pebble or a no-op stub.
	var backing bitcache.Cache[[]byte]
	if useDisk {
		maxDisk := int64(defaultCacheMaxDiskUsage)
		if cm.maxDiskUsage > 0 {
			maxDisk = cm.maxDiskUsage
		}
		cacheConfig := bitcache.DiskCacheConfig{
			MaxDiskUsage:                maxDisk,
			MemTableSize:                cm.diskMemTableSize,
			MemTableStopWritesThreshold: cm.diskMemTableStopWritesThreshold,
			MaxConcurrentCompactions:    cm.diskMaxConcurrentCompactions,
			L0CompactionThreshold:       cm.diskL0CompactionThreshold,
			L0StopWritesThreshold:       cm.diskL0StopWritesThreshold,
			CacheSize:                   cm.diskCacheSize,
		}

		diskCache, err := bitcache.NewDiskCacheWithConfig(cm.cacheDir, cacheConfig, bitcache.ByteSliceMarshaler{})
		if err != nil {
			return fmt.Errorf("failed to create bitcache: %w", err)
		}
		backing = diskCache
		logger.InfoContext(ctx, "Disk cache enabled (Pebble)", "dir", cm.cacheDir)
	} else {
		backing = bitcache.NewNoOpCache[[]byte]()
		logger.InfoContext(ctx, "Disk cache disabled, using memory-only cache")
	}

	// Wrap with memory cache layer
	shards := defaultMemCacheShardCount
	if cm.shardCount > 0 {
		shards = cm.shardCount
	}
	memCache, err := bitcache.NewMemCache[[]byte](backing, bitcache.MemCacheConfig{
		MaxMemoryBytes: cm.memorySize,
		EvictionPolicy: bitcache.EvictionLFU,
		ShardCount:     shards,
		// CopyValue copies byte slices before storing, allowing callers to
		// return serialization buffers to the pool after Set/BatchSet returns.
		CopyValue: func(v []byte) []byte {
			return append([]byte(nil), v...)
		},
	})
	if err != nil {
		backing.Close()
		return fmt.Errorf("failed to create memory cache: %w", err)
	}

	cm.cache = memCache
	return nil
}

// Close closes the cache and releases resources.
func (cm *CacheManager) Close() error {
	if cm.cache == nil {
		return nil
	}

	if err := cm.cache.Close(); err != nil {
		return fmt.Errorf("failed to close cache: %w", err)
	}
	cm.cache = nil
	return nil
}

// Get retrieves a value from the cache using int64 event ID as key.
// Returns the value and a boolean indicating if it was found.
func (cm *CacheManager) Get(eventID int64) ([]byte, bool) {
	if cm.cache == nil {
		return nil, false
	}

	value, err := cm.cache.Get(eventID)
	if errors.Is(err, bitcache.ErrKeyNotFound) {
		return nil, false
	} else if err != nil {
		logger.Debug("cache get error", "eventID", eventID, "error", err)
		return nil, false
	}

	return value, true
}

// Set stores a value in the cache using int64 event ID as key.
func (cm *CacheManager) Set(eventID int64, value []byte) error {
	if cm.cache == nil {
		return nil
	}

	return cm.cache.Set(eventID, value)
}

// BatchGet retrieves multiple values from the cache in a single batch operation.
// Returns values and found flags for each event ID.
func (cm *CacheManager) BatchGet(eventIDs []int64) ([][]byte, []bool) {
	if cm.cache == nil {
		found := make([]bool, len(eventIDs))
		return make([][]byte, len(eventIDs)), found
	}

	values, errs := cm.cache.BatchGet(eventIDs)
	found := make([]bool, len(eventIDs))
	for i, err := range errs {
		found[i] = err == nil
	}
	return values, found
}

// Stats returns statistics about the cache.
func (cm *CacheManager) Stats() bitcache.Stats {
	if cm.cache == nil {
		return bitcache.Stats{}
	}

	return cm.cache.Stats()
}

// MemStats returns in-memory layer statistics (hits, misses, evictions, flush
// counters, etc.). Returns zero-value stats if the cache is not open or the
// underlying layer is not a MemCache.
func (cm *CacheManager) MemStats() bitcache.MemStats {
	if cm.cache == nil {
		return bitcache.MemStats{}
	}
	mc, ok := cm.cache.(*bitcache.MemCache[[]byte])
	if !ok {
		return bitcache.MemStats{}
	}
	return mc.MemStats()
}

// BatchSet stores multiple values in the cache in a single batch operation.
func (cm *CacheManager) BatchSet(entries []struct {
	Key   int64
	Value []byte
}) error {
	if cm.cache == nil {
		return nil
	}

	return cm.cache.BatchSet(entries)
}

// IsEnabled returns true if caching is enabled (cache directory configured).
func (cm *CacheManager) IsEnabled() bool {
	return cm.cacheDir != ""
}

// IsOpen returns true if the cache is currently open and ready for use.
func (cm *CacheManager) IsOpen() bool {
	return cm.cache != nil
}
