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

	// Configure bitcache (Pebble-based)
	maxDisk := int64(defaultCacheMaxDiskUsage)
	if cm.maxDiskUsage > 0 {
		maxDisk = cm.maxDiskUsage
	}
	cacheConfig := bitcache.DiskCacheConfig{
		MaxDiskUsage: maxDisk,
	}

	// Create bitcache with ByteSliceMarshaler for []byte values
	diskCache, err := bitcache.NewDiskCacheWithConfig(cm.cacheDir, cacheConfig, bitcache.ByteSliceMarshaler{})
	if err != nil {
		return fmt.Errorf("failed to create bitcache: %w", err)
	}

	// Wrap with memory cache layer
	shards := defaultMemCacheShardCount
	if cm.shardCount > 0 {
		shards = cm.shardCount
	}
	memCache, err := bitcache.NewMemCache[[]byte](diskCache, bitcache.MemCacheConfig{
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
		diskCache.Close()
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
