// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package bitcache

import (
	"errors"
	"reflect"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"
)

var (
	// ErrMemCacheFull is returned when the memory cache is full and cannot evict entries
	ErrMemCacheFull = errors.New("memory cache is full")
)

// lruNode represents a node in the LRU list
type lruNode[V any] struct {
	prev  *lruNode[V]
	next  *lruNode[V]
	entry *cacheEntry[V]
}

// lruList is a custom doubly-linked list for LRU that supports pooling
type lruList[V any] struct {
	head *lruNode[V]
	tail *lruNode[V]
	pool *sync.Pool
}

func newLRUList[V any]() *lruList[V] {
	l := &lruList[V]{
		pool: &sync.Pool{
			New: func() interface{} {
				return &lruNode[V]{}
			},
		},
	}
	return l
}

func (l *lruList[V]) pushFront(entry *cacheEntry[V]) *lruNode[V] {
	node := l.pool.Get().(*lruNode[V])
	node.entry = entry
	node.prev = nil
	node.next = l.head

	if l.head != nil {
		l.head.prev = node
	}
	l.head = node

	if l.tail == nil {
		l.tail = node
	}

	return node
}

func (l *lruList[V]) moveToFront(node *lruNode[V]) {
	if node == l.head {
		return
	}

	// Remove from current position
	if node.prev != nil {
		node.prev.next = node.next
	}
	if node.next != nil {
		node.next.prev = node.prev
	}
	if node == l.tail {
		l.tail = node.prev
	}

	// Move to front
	node.prev = nil
	node.next = l.head
	if l.head != nil {
		l.head.prev = node
	}
	l.head = node

	if l.tail == nil {
		l.tail = node
	}
}

func (l *lruList[V]) remove(node *lruNode[V]) {
	if node.prev != nil {
		node.prev.next = node.next
	} else {
		l.head = node.next
	}

	if node.next != nil {
		node.next.prev = node.prev
	} else {
		l.tail = node.prev
	}

	// Clear and return to pool
	node.prev = nil
	node.next = nil
	node.entry = nil
	l.pool.Put(node)
}

// EvictionPolicy defines the eviction strategy
type EvictionPolicy int

const (
	// EvictionLRU uses Least Recently Used eviction
	EvictionLRU EvictionPolicy = iota
	// EvictionLFU uses Least Frequently Used eviction
	EvictionLFU
)

// CachePolicy is a function that determines if a key-value pair should be cached in memory
// Returns true if the entry should be cached, false otherwise
type CachePolicy func(key int64, value []byte) bool

// MemCacheConfig configures the in-memory cache layer
type MemCacheConfig struct {
	// MaxMemoryBytes is the maximum memory to use for cached data
	MaxMemoryBytes int64
	// EvictionPolicy determines how entries are evicted (LRU or LFU)
	EvictionPolicy EvictionPolicy
	// CachePolicy determines which entries should be cached in memory
	// If nil, all entries are cached (subject to memory limits)
	CachePolicy CachePolicy
	// ShardCount is the number of shards to use for reducing lock contention
	// Default is 256
	ShardCount int
	// CompactionThreshold is the fragmentation ratio (0.0-1.0) that triggers compaction
	// Default is 0.4 (40% fragmentation)
	CompactionThreshold float64
	// CompactionInterval is how often to check for fragmentation (in seconds)
	// Default is 300 (5 minutes)
	CompactionInterval int64
	// MaxValueSize is the maximum size of a value that will be cached in memory
	// Values larger than this will be skipped and only stored in backing cache
	// If 0, no size limit is enforced (default)
	MaxValueSize int64

	// CopyValue is an optional function to copy values before storing.
	// When set, MemCache calls this before storing values, allowing callers
	// to reuse/pool the original value buffer. If nil, values are stored by reference.
	// Must be func(V) V where V matches the MemCache type parameter.
	CopyValue any

	// Write-behind caching configuration
	// FlushWorkers is the number of background workers that flush dirty pages to disk
	// Default is 4 (more workers doesn't help due to Pebble commit serialization)
	FlushWorkers int
	// FlushThreshold is the per-shard memory threshold (in bytes) before triggering a flush
	// Default is 1MB
	FlushThreshold int64
	// FlushInterval is how often the coordinator scans for dirty shards
	// Default is 10ms
	FlushInterval time.Duration
	// FlushQueueSize is the capacity of the flush job queue
	// Default is 512
	FlushQueueSize int
	// FlushCoordinators is the number of coordinator goroutines that scan shards
	// Each coordinator handles a subset of shards in parallel
	// Default is 4
	FlushCoordinators int
}

// MemCache provides a read-through memory cache layer that stores Go values
type MemCache[V any] struct {
	config    MemCacheConfig
	backing   Cache[V]
	shards    []*cacheShard[V]
	closed    atomic.Bool
	copyValue func(V) V // Optional copy function for value pooling

	// Memory tracking
	memoryUsed  atomic.Int64
	memoryLimit int64

	// Cache performance stats
	hits            atomic.Int64 // Cache hits
	misses          atomic.Int64 // Cache misses
	forcedEvictions atomic.Int64 // Evictions due to memory pressure
	deleteEvictions atomic.Int64 // Explicit Delete() calls
	skippedWrites   atomic.Int64 // Writes skipped due to memory pressure (best-effort)
	statsStartTime  time.Time    // When stats were last reset

	// Write-behind flush workers
	flushPool *flushWorkerPool[V]
}

// shardPage represents one page of a shard's A/B buffer
type shardPage[V any] struct {
	entries map[int64]*cacheEntry[V] // keyed by int64 event ID
	lruList *lruList[V]
}

// cacheShard represents a single shard of the cache with A/B page flipping
type cacheShard[V any] struct {
	mu        sync.RWMutex
	activeIdx atomic.Uint32    // 0 or 1 - index of the active page
	pages     [2]*shardPage[V] // A/B pages

	// Existing fields preserved
	policy        EvictionPolicy
	cachePolicy   CachePolicy
	accessCounter uint64
	memCache      *MemCache[V] // reference to parent

	// Flush coordination
	flushMu    sync.Mutex   // Protects swap operation
	dirty      atomic.Bool  // True if active page has unflushed writes
	memorySize atomic.Int64 // Bytes in active page (for flush threshold)
}

// cacheEntry represents a cached key-value pair with generic value type
// Uses int64 keys (event IDs) for memory efficiency - saves ~50 bytes per entry vs []byte keys
type cacheEntry[V any] struct {
	key       int64 // int64 event ID (also used as shard index)
	value     V
	lruNode   *lruNode[V] // for LRU
	frequency uint64      // for LFU
	size      int64       // total memory used by this entry
}

const (
	defaultShardCount     = 256
	minEntrySize          = 64          // minimum overhead per entry (struct fields, pointers, etc.)
	defaultFlushThreshold = 1024 * 1024 // 1MB per shard
	defaultFlushInterval  = 10 * time.Millisecond
	defaultFlushQueueSize = 512

	// estimatedMapEntryOverhead is a rough per-entry cost for Go map internals
	// (hash bucket pointer, key+value slots). Used only as a fallback when
	// reflect-based sizing encounters a map.
	estimatedMapEntryOverhead = 32

	// defaultMaxMemoryBytes is the default memory budget for the in-memory
	// cache layer when no explicit limit is provided. The MemCache is the
	// primary read cache; the DiskCache (Pebble L2) backs it on misses.
	// 8 GiB lets the MemCache hold the full read working set (sized to match
	// etcd's default max DB size) so that Range/KV reads are served from
	// memory instead of falling through to the L2 block cache, where they
	// contend on the per-shard block-cache mutex. This is a bounded default:
	// the limit is enforced, not unlimited. Operators can override it with
	// --cache-memory-size. Note the GC accounting gap (swapAndCollect
	// logical-free-before-physical-GC) scales with this value, so the live
	// heap can transiently reach a multiple of the limit before a GC cycle.
	defaultMaxMemoryBytes = 8 * 1024 * 1024 * 1024

	// defaultFlushWorkers is the number of background goroutines that flush
	// dirty pages to the backing DiskCache. More workers provide diminishing
	// returns because Pebble serializes commits internally.
	defaultFlushWorkers = 4

	// defaultFlushCoordinators is the number of coordinator goroutines that
	// scan shards for dirty pages. Each coordinator handles a subset of
	// shards in parallel to reduce scan latency.
	defaultFlushCoordinators = 4

	// workerBufferInitialCapacity is the initial byte-buffer capacity
	// allocated per flush worker (128 KB). The buffer grows as needed and
	// is reused across batches to avoid repeated allocations.
	workerBufferInitialCapacity = 128 * 1024

	// workerBufferMaxCapacity is the upper bound for per-worker byte buffers.
	// If a buffer grows beyond this after a flush, it is replaced with a fresh
	// buffer of workerBufferInitialCapacity to prevent long-lived oversized
	// allocations from holding heap memory indefinitely.
	workerBufferMaxCapacity = 4 * 1024 * 1024 // 4 MB
)

// flushJob represents entries that need to be flushed to disk
type flushJob[V any] struct {
	entries []struct {
		Key   int64
		Value V
	}
	shard    *cacheShard[V]
	shardIdx int
}

// flushWorkerPool manages background workers that flush dirty pages to disk
type flushWorkerPool[V any] struct {
	workers       int
	jobQueue      chan *flushJob[V]
	backing       Cache[V]
	stopCh        chan struct{}
	workerWg      sync.WaitGroup // Tracks workers only
	coordinatorWg sync.WaitGroup // Tracks coordinator only

	// Metrics
	flushedEntries atomic.Int64
	flushErrors    atomic.Int64
}

// Sizer interface for types that can report their own size
type Sizer interface {
	Size() int
}

// estimateValueSize calculates the approximate memory size of a value
// First checks if the value implements Sizer interface with Size() int method
// Otherwise falls back to unsafe.Sizeof for a rough estimate
func estimateValueSize[V any](value V) int64 {
	// Check if value implements Sizer interface
	if sizer, ok := any(value).(Sizer); ok {
		return int64(sizer.Size())
	}

	// Fast path for []byte — the dominant value type in Dovetail's cache.
	// Avoids reflect.ValueOf() overhead on the hot path.
	if b, ok := any(value).([]byte); ok {
		return int64(unsafe.Sizeof(value)) + int64(len(b))
	}

	// Fall back to unsafe.Sizeof
	// Note: This gives size of the value itself, not deep size for pointers/slices
	// For []byte specifically, this only counts the slice header, not the data
	size := int64(unsafe.Sizeof(value))

	// Special handling for common types that contain pointers
	v := reflect.ValueOf(value)
	switch v.Kind() {
	case reflect.Slice:
		// For slices, add the length of the data
		if v.Len() > 0 {
			elemSize := int64(v.Type().Elem().Size())
			size += int64(v.Len()) * elemSize
		}
	case reflect.String:
		// For strings, add the length
		size += int64(v.Len())
	case reflect.Map:
		// For maps, estimate based on number of entries
		// This is very rough - actual map overhead is complex
		size += int64(v.Len()) * estimatedMapEntryOverhead // rough estimate per entry
	}

	return size
}

// NewMemCache creates a new memory cache with generic value type
func NewMemCache[V any](backing Cache[V], config MemCacheConfig) (*MemCache[V], error) {
	if backing == nil {
		return nil, errors.New("backing cache cannot be nil")
	}

	if config.ShardCount <= 0 {
		config.ShardCount = defaultShardCount
	}

	if config.MaxMemoryBytes <= 0 {
		config.MaxMemoryBytes = defaultMaxMemoryBytes
	}

	// Apply write-behind config defaults
	// Use 4 workers to reduce Pebble commit mutex contention
	// More workers doesn't help since Pebble serializes commits anyway
	if config.FlushWorkers <= 0 {
		config.FlushWorkers = defaultFlushWorkers
	}
	if config.FlushThreshold <= 0 {
		config.FlushThreshold = defaultFlushThreshold
	}
	if config.FlushInterval <= 0 {
		config.FlushInterval = defaultFlushInterval
	}
	if config.FlushQueueSize <= 0 {
		config.FlushQueueSize = defaultFlushQueueSize
	}
	if config.FlushCoordinators <= 0 {
		config.FlushCoordinators = defaultFlushCoordinators
	}

	// Extract CopyValue function if provided
	var copyValue func(V) V
	if config.CopyValue != nil {
		var ok bool
		copyValue, ok = config.CopyValue.(func(V) V)
		if !ok {
			return nil, errors.New("CopyValue must be func(V) V matching the MemCache type parameter")
		}
	}

	mc := &MemCache[V]{
		config:         config,
		backing:        backing,
		shards:         make([]*cacheShard[V], config.ShardCount),
		memoryLimit:    config.MaxMemoryBytes,
		statsStartTime: time.Now(),
		copyValue:      copyValue,
	}

	for i := 0; i < config.ShardCount; i++ {
		mc.shards[i] = &cacheShard[V]{
			pages: [2]*shardPage[V]{
				{
					entries: make(map[int64]*cacheEntry[V]),
					lruList: newLRUList[V](),
				},
				{
					entries: make(map[int64]*cacheEntry[V]),
					lruList: newLRUList[V](),
				},
			},
			policy:      config.EvictionPolicy,
			cachePolicy: config.CachePolicy,
			memCache:    mc,
		}
	}

	// Start flush worker pool
	mc.flushPool = newFlushWorkerPool(mc, config.FlushWorkers, config.FlushQueueSize)
	mc.flushPool.start(mc.shards, config.FlushInterval, config.FlushThreshold, config.FlushCoordinators)

	return mc, nil
}

// newFlushWorkerPool creates a new flush worker pool
func newFlushWorkerPool[V any](mc *MemCache[V], workers, queueSize int) *flushWorkerPool[V] {
	return &flushWorkerPool[V]{
		workers:  workers,
		jobQueue: make(chan *flushJob[V], queueSize),
		backing:  mc.backing,
		stopCh:   make(chan struct{}),
	}
}

// start launches the coordinator and worker goroutines
func (p *flushWorkerPool[V]) start(shards []*cacheShard[V], interval time.Duration, threshold int64, coordinators int) {
	// Start workers
	for i := 0; i < p.workers; i++ {
		p.workerWg.Add(1)
		go p.worker()
	}

	// Partition shards across coordinators
	shardsPerCoordinator := (len(shards) + coordinators - 1) / coordinators
	for i := 0; i < coordinators; i++ {
		start := i * shardsPerCoordinator
		end := start + shardsPerCoordinator
		if end > len(shards) {
			end = len(shards)
		}
		if start >= len(shards) {
			break
		}
		p.coordinatorWg.Add(1)
		go p.coordinator(shards[start:end], start, interval, threshold)
	}
}

// coordinator periodically scans shards and enqueues flush jobs
// shardOffset is the global index of the first shard in this coordinator's slice (for job indexing)
func (p *flushWorkerPool[V]) coordinator(shards []*cacheShard[V], shardOffset int, interval time.Duration, threshold int64) {
	defer p.coordinatorWg.Done()

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-p.stopCh:
			return
		case <-ticker.C:
			for idx, shard := range shards {
				if shard.shouldFlush(threshold) {
					entries := shard.swapAndCollect()
					if len(entries) > 0 {
						select {
						case p.jobQueue <- &flushJob[V]{entries: entries, shard: shard, shardIdx: shardOffset + idx}:
						case <-p.stopCh:
							// Shutdown requested while trying to enqueue.
							// Write entries directly to backing store to prevent data loss.
							p.backing.BatchSet(entries)
							return
						}
					}
				}
			}
		}
	}
}

// worker processes flush jobs from the queue
// Each worker maintains its own local buffer to avoid sync.Pool contention
// Jobs are batched to reduce Pebble commit frequency and mutex contention
func (p *flushWorkerPool[V]) worker() {
	defer p.workerWg.Done()

	// Each worker has its own buffer - no pool, no contention
	// Start with 128KB capacity, will grow as needed
	buf := make([]byte, 0, workerBufferInitialCapacity)

	// Accumulator for batching multiple jobs into single Pebble commits
	var accumulated []struct {
		Key   int64
		Value V
	}
	const maxBatchEntries = 10000

	for {
		// Block for first job
		job, ok := <-p.jobQueue
		if !ok {
			// Channel closed, flush remaining
			if len(accumulated) > 0 {
				p.flushAccumulated(accumulated, buf)
			}
			return
		}

		// Add job entries to accumulator
		accumulated = append(accumulated, job.entries...)
		job.entries = nil

		// Non-blocking drain: collect more jobs if available
		draining := true
		for draining && len(accumulated) < maxBatchEntries {
			select {
			case job, ok := <-p.jobQueue:
				if !ok {
					draining = false
				} else {
					accumulated = append(accumulated, job.entries...)
					job.entries = nil
				}
			default:
				draining = false
			}
		}

		// Flush accumulated batch
		buf = p.flushAccumulated(accumulated, buf)
		accumulated = accumulated[:0] // Reset, keep capacity

		// Cap buffer growth to prevent long-lived oversized allocations.
		if cap(buf) > workerBufferMaxCapacity {
			buf = make([]byte, 0, workerBufferInitialCapacity)
		}
	}
}

// flushAccumulated writes accumulated entries to the backing store using a per-worker buffer
// Returns the (potentially grown) buffer for reuse across batches
func (p *flushWorkerPool[V]) flushAccumulated(entries []struct {
	Key   int64
	Value V
}, buf []byte) []byte {
	if len(entries) == 0 {
		return buf
	}

	// Try to use DiskCache's BatchSetWithBuffer for zero-contention writes
	if dc, ok := p.backing.(*DiskCache[V]); ok {
		var err error
		buf, err = dc.BatchSetWithBuffer(entries, buf)
		if err != nil {
			p.flushErrors.Add(1)
		} else {
			p.flushedEntries.Add(int64(len(entries)))
		}
	} else {
		// Fallback for non-DiskCache backing stores
		if err := p.backing.BatchSet(entries); err != nil {
			p.flushErrors.Add(1)
		} else {
			p.flushedEntries.Add(int64(len(entries)))
		}
	}

	// Clear Value references to allow GC
	for i := range entries {
		var zero V
		entries[i].Value = zero
	}

	return buf
}

// shouldFlush returns true if the shard should be flushed
func (s *cacheShard[V]) shouldFlush(threshold int64) bool {
	return s.dirty.Load() && s.memorySize.Load() >= threshold
}

// swapAndCollect atomically swaps the active page and collects entries for
// async flushing. The shard write lock (s.mu) is held only for the O(1) swap
// operation, not for the O(entries) collection walk, minimizing writer stalls.
//
// Flow:
//  1. Acquire flushMu (prevents concurrent swaps on this shard).
//  2. Acquire s.mu — swap activeIdx and install a fresh page (O(1)).
//  3. Release s.mu — writers can resume immediately on the new page.
//  4. Walk the old page outside s.mu to collect entries and adjust memory.
//  5. Release flushMu.
func (s *cacheShard[V]) swapAndCollect() []struct {
	Key   int64
	Value V
} {
	s.flushMu.Lock()
	defer s.flushMu.Unlock()

	if !s.dirty.Load() {
		return nil // Nothing to flush
	}

	// --- Critical section: O(1) under shard write lock ---
	s.mu.Lock()

	oldIdx := s.activeIdx.Load()
	oldPage := s.pages[oldIdx]

	if oldPage == nil || len(oldPage.entries) == 0 {
		s.dirty.Store(false)
		s.memorySize.Store(0)
		s.mu.Unlock()
		return nil
	}

	// Install a fresh page at the old index. Swap activeIdx so new writers
	// target the other slot which already has the (now stale) inactive page,
	// but we overwrite oldIdx with a clean page so the next swap cycle has
	// a clean target. The key insight: after the swap, the old page at
	// oldIdx is only reachable by readers (via inactivePage()) and by us.
	s.pages[oldIdx] = &shardPage[V]{
		entries: make(map[int64]*cacheEntry[V], 64),
		lruList: newLRUList[V](),
	}
	newIdx := 1 - oldIdx
	s.activeIdx.Store(newIdx)
	s.dirty.Store(false)
	s.memorySize.Store(0)

	s.mu.Unlock()
	// --- End critical section ---

	// Walk old page outside s.mu — O(entries) but writers are not blocked.
	// Readers may still access oldPage via inactivePage() until the next
	// swap cycle replaces it. This is safe because we only read entry data.
	entries := make([]struct {
		Key   int64
		Value V
	}, 0, len(oldPage.entries))

	var freedBytes int64
	for _, entry := range oldPage.entries {
		if entry != nil {
			entries = append(entries, struct {
				Key   int64
				Value V
			}{Key: entry.key, Value: entry.value})
			freedBytes += entry.size
		}
	}

	// Batch-decrement global memory counter once (cheaper than per-entry atomic ops).
	if freedBytes > 0 {
		s.memCache.memoryUsed.Add(-freedBytes)
	}

	// Return entries for async flush by workers (NOT inline BatchSet)
	return entries
}

// activePage returns the current active page for the shard
func (s *cacheShard[V]) activePage() *shardPage[V] {
	return s.pages[s.activeIdx.Load()]
}

// inactivePage returns the inactive (flushing) page for the shard
func (s *cacheShard[V]) inactivePage() *shardPage[V] {
	return s.pages[1-s.activeIdx.Load()]
}

// get retrieves an entry from the shard and updates access patterns
// Checks both active and inactive (flushing) pages
func (s *cacheShard[V]) get(key int64) (V, bool) {
	var zero V
	s.mu.RLock()

	// Level 1: Check active page
	activePage := s.activePage()
	if activePage != nil {
		if entry, found := activePage.entries[key]; found {
			// For LFU, we can update atomically without upgrading lock
			if s.policy == EvictionLFU {
				value := entry.value
				s.mu.RUnlock()
				atomic.AddUint64(&entry.frequency, 1)
				return value, true
			}

			// For LRU, we need to upgrade to write lock to modify the list
			s.mu.RUnlock()
			s.mu.Lock()

			// Re-check entry still exists after lock upgrade
			activePage = s.activePage()
			if activePage != nil {
				if entry, found := activePage.entries[key]; found && entry.lruNode != nil {
					activePage.lruList.moveToFront(entry.lruNode)
					value := entry.value
					s.mu.Unlock()
					return value, true
				}
			}
			s.mu.Unlock()
			return zero, false
		}
	}

	// Level 2: Check inactive (flushing) page
	inactivePage := s.inactivePage()
	if inactivePage != nil {
		if entry, found := inactivePage.entries[key]; found {
			value := entry.value
			s.mu.RUnlock()
			// Don't update LRU for flushing page - it's being drained
			if s.policy == EvictionLFU {
				atomic.AddUint64(&entry.frequency, 1)
			}
			return value, true
		}
	}

	s.mu.RUnlock()
	return zero, false
}

// tryCache attempts to cache a key-value pair in the shard (write-behind)
// Writes only to memory; background workers flush to disk
// Best-effort: skips caching if memory is full rather than blocking
func (s *cacheShard[V]) tryCache(key int64, value V) {
	// Calculate the size of this entry (int64 key = 8 bytes)
	valueSize := estimateValueSize(value)
	entrySize := 8 + valueSize + minEntrySize

	// Check if entry exceeds max value size limit
	if s.memCache.config.MaxValueSize > 0 && valueSize > s.memCache.config.MaxValueSize {
		return // Don't cache values that are too large
	}

	// Best-effort memory reservation: try once, skip if full
	// This prevents blocking when memory is full - data is still safe in backing store
	currentUsed := s.memCache.memoryUsed.Load()
	if currentUsed+entrySize > s.memCache.memoryLimit {
		// Cache is full, skip caching this entry
		// It will be fetched from backing store on read
		s.memCache.skippedWrites.Add(1)
		return
	}

	// Try CAS to reserve memory
	if !s.memCache.memoryUsed.CompareAndSwap(currentUsed, currentUsed+entrySize) {
		// Lost race, skip rather than retry to avoid blocking
		s.memCache.skippedWrites.Add(1)
		return
	}

	// Now lock the shard to insert the entry
	s.mu.Lock()
	defer s.mu.Unlock()

	activePage := s.activePage()
	if activePage == nil {
		// Should not happen, but be safe
		s.memCache.memoryUsed.Add(-entrySize)
		return
	}

	// Check if entry already exists in active page
	if existing, found := activePage.entries[key]; found {
		// Release the old entry. removeEntryFromPage is the sole owner of the
		// per-entry memoryUsed decrement (it subtracts existing.size); do NOT
		// also subtract here or the old size is released twice, driving the
		// global counter negative. We already reserved the new entry's size above.
		s.removeEntryFromPage(activePage, existing)
	}

	// Allocate new entry (no pooling to avoid memory bloat)
	entry := &cacheEntry[V]{}
	entry.key = key
	// Copy value if copyValue function is configured, allowing caller to reuse/pool the original
	if s.memCache.copyValue != nil {
		entry.value = s.memCache.copyValue(value)
	} else {
		entry.value = value
	}
	entry.size = entrySize
	entry.lruNode = nil
	entry.frequency = 0

	switch s.policy {
	case EvictionLRU:
		entry.lruNode = activePage.lruList.pushFront(entry)
	case EvictionLFU:
		entry.frequency = 1
		s.accessCounter++
	}

	activePage.entries[key] = entry

	// Mark shard as dirty and update memory size for flush threshold
	s.dirty.Store(true)
	s.memorySize.Add(entrySize)
}

// shardEntry is used for batched cache insertions
type shardEntry[V any] struct {
	key   int64
	value V
}

// tryCacheBatch attempts to cache multiple key-value pairs in the shard with a single lock
// This significantly reduces lock contention compared to calling tryCache per entry
func (s *cacheShard[V]) tryCacheBatch(entries []shardEntry[V]) {
	if len(entries) == 0 {
		return
	}

	// Pre-calculate sizes and filter entries
	type preparedEntry struct {
		key       int64
		value     V
		entrySize int64
	}
	prepared := make([]preparedEntry, 0, len(entries))
	var totalSize int64

	maxValueSize := s.memCache.config.MaxValueSize
	for _, e := range entries {
		valueSize := estimateValueSize(e.value)
		// Skip entries that exceed max value size
		if maxValueSize > 0 && valueSize > maxValueSize {
			continue
		}
		entrySize := 8 + valueSize + minEntrySize // int64 key = 8 bytes
		prepared = append(prepared, preparedEntry{
			key:       e.key,
			value:     e.value,
			entrySize: entrySize,
		})
		totalSize += entrySize
	}

	if len(prepared) == 0 {
		return
	}

	// Best-effort memory reservation: try once, skip if full
	// This prevents blocking when memory is full - data is still safe in backing store
	currentUsed := s.memCache.memoryUsed.Load()
	if currentUsed+totalSize > s.memCache.memoryLimit {
		// Cache is full, skip caching these entries
		// They'll be fetched from backing store on read
		s.memCache.skippedWrites.Add(int64(len(prepared)))
		return
	}

	// Try CAS to reserve memory
	if !s.memCache.memoryUsed.CompareAndSwap(currentUsed, currentUsed+totalSize) {
		// Lost race, skip rather than retry to avoid blocking
		s.memCache.skippedWrites.Add(int64(len(prepared)))
		return
	}

	// Now lock the shard once and insert all entries
	s.mu.Lock()
	defer s.mu.Unlock()

	activePage := s.activePage()
	if activePage == nil {
		s.memCache.memoryUsed.Add(-totalSize)
		return
	}

	var insertedSize int64
	for _, p := range prepared {
		// Check if entry already exists
		if existing, found := activePage.entries[p.key]; found {
			// removeEntryFromPage is the sole owner of the per-entry memoryUsed
			// decrement; subtracting existing.size here as well would release the
			// old size twice and drive the global counter negative.
			s.removeEntryFromPage(activePage, existing)
		}

		// Allocate new entry (no pooling to avoid memory bloat)
		entry := &cacheEntry[V]{}
		entry.key = p.key
		// Copy value if copyValue function is configured, allowing caller to reuse/pool the original
		if s.memCache.copyValue != nil {
			entry.value = s.memCache.copyValue(p.value)
		} else {
			entry.value = p.value
		}
		entry.size = p.entrySize
		entry.lruNode = nil
		entry.frequency = 0

		switch s.policy {
		case EvictionLRU:
			entry.lruNode = activePage.lruList.pushFront(entry)
		case EvictionLFU:
			entry.frequency = 1
			s.accessCounter++
		}

		activePage.entries[p.key] = entry
		insertedSize += p.entrySize
	}

	// Mark shard as dirty and update memory size
	s.dirty.Store(true)
	s.memorySize.Add(insertedSize)
}

// delete removes an entry from the shard if it exists
func (s *cacheShard[V]) delete(key int64) {
	s.mu.Lock()
	defer s.mu.Unlock()

	// Check active page
	activePage := s.activePage()
	if activePage != nil {
		if entry, found := activePage.entries[key]; found {
			s.removeEntryFromPage(activePage, entry)
			s.memCache.deleteEvictions.Add(1)
			return
		}
	}

	// Check inactive page (being flushed)
	inactivePage := s.inactivePage()
	if inactivePage != nil {
		if entry, found := inactivePage.entries[key]; found {
			s.removeEntryFromPage(inactivePage, entry)
			s.memCache.deleteEvictions.Add(1)
		}
	}
}

// has checks if an entry exists in the shard (checks both pages)
func (s *cacheShard[V]) has(key int64) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()

	// Check active page
	activePage := s.activePage()
	if activePage != nil {
		if _, found := activePage.entries[key]; found {
			return true
		}
	}

	// Check inactive page
	inactivePage := s.inactivePage()
	if inactivePage != nil {
		if _, found := inactivePage.entries[key]; found {
			return true
		}
	}

	return false
}

// getStats returns memory usage statistics for this shard
func (s *cacheShard[V]) getStats() (entries int) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	total := 0
	if activePage := s.activePage(); activePage != nil {
		total += len(activePage.entries)
	}
	if inactivePage := s.inactivePage(); inactivePage != nil {
		total += len(inactivePage.entries)
	}
	return total
}

// clear removes all entries from the shard
func (s *cacheShard[V]) clear() {
	s.mu.Lock()
	defer s.mu.Unlock()

	// Clear both pages
	for i := 0; i < 2; i++ {
		if s.pages[i] != nil {
			for _, entry := range s.pages[i].entries {
				s.memCache.memoryUsed.Add(-entry.size)
			}
			s.pages[i] = &shardPage[V]{
				entries: make(map[int64]*cacheEntry[V]),
				lruList: newLRUList[V](),
			}
		}
	}
	s.accessCounter = 0
	s.dirty.Store(false)
	s.memorySize.Store(0)
}

// close cleans up the shard's resources
func (s *cacheShard[V]) close() {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.pages[0] = nil
	s.pages[1] = nil
}

// removeEntryFromPage removes an entry from a specific page
// This must be called when the shard lock is held
func (s *cacheShard[V]) removeEntryFromPage(page *shardPage[V], entry *cacheEntry[V]) {
	delete(page.entries, entry.key)
	if entry.lruNode != nil {
		page.lruList.remove(entry.lruNode)
	}

	// Release memory (atomic operation, no lock needed)
	s.memCache.memoryUsed.Add(-entry.size)

	// Entry will be GC'd - no pooling
}

// Get retrieves a value from the cache, reading through to backing store if needed
func (mc *MemCache[V]) Get(key int64) (V, error) {
	var zero V
	if mc.closed.Load() {
		return zero, ErrCacheClosed
	}

	shard := mc.getShard(key)

	// Try memory cache first - all locking handled inside shard
	if value, found := shard.get(key); found {
		mc.hits.Add(1)
		return value, nil
	}

	// Cache miss - read from backing store
	mc.misses.Add(1)
	value, err := mc.backing.Get(key)
	if err != nil {
		return zero, err
	}

	// Try to cache the result if policy allows
	shard.tryCache(key, value)

	return value, nil
}

// GetInto retrieves a value from the cache into the provided target
// This allows the caller to reuse/pool V objects to avoid allocations
func (mc *MemCache[V]) GetInto(key int64, target *V) error {
	if mc.closed.Load() {
		return ErrCacheClosed
	}

	shard := mc.getShard(key)

	// Try memory cache first
	if value, found := shard.get(key); found {
		mc.hits.Add(1)
		*target = value
		return nil
	}

	// Cache miss - read from backing store
	mc.misses.Add(1)
	err := mc.backing.GetInto(key, target)
	if err != nil {
		return err
	}

	// Try to cache the result if policy allows
	shard.tryCache(key, *target)

	return nil
}

// BatchGet retrieves multiple values efficiently, checking memory first then backing store
// Returns values and errors for each key (ErrKeyNotFound if key doesn't exist)
func (mc *MemCache[V]) BatchGet(keys []int64) ([]V, []error) {
	values := make([]V, len(keys))
	errs := make([]error, len(keys))

	if mc.closed.Load() {
		for i := range errs {
			errs[i] = ErrCacheClosed
		}
		return values, errs
	}

	// Track which keys need to be fetched from backing store
	missingIndices := make([]int, 0, len(keys))
	missingKeys := make([]int64, 0, len(keys))

	// Check memory cache first for all keys
	for i, key := range keys {
		shard := mc.getShard(key)
		if value, found := shard.get(key); found {
			values[i] = value
			mc.hits.Add(1)
		} else {
			missingIndices = append(missingIndices, i)
			missingKeys = append(missingKeys, key)
		}
	}

	// Fetch missing keys from backing store in batch
	if len(missingKeys) > 0 {
		mc.misses.Add(int64(len(missingKeys)))
		backingValues, backingErrs := mc.backing.BatchGet(missingKeys)

		for j, idx := range missingIndices {
			values[idx] = backingValues[j]
			errs[idx] = backingErrs[j]

			// Cache successful lookups
			if backingErrs[j] == nil {
				shard := mc.getShard(missingKeys[j])
				shard.tryCache(missingKeys[j], backingValues[j])
			}
		}
	}

	return values, errs
}

// Set writes a value to the cache (write-behind: memory-only, async disk flush)
func (mc *MemCache[V]) Set(key int64, value V) error {
	if mc.closed.Load() {
		return ErrCacheClosed
	}

	shard := mc.getShard(key)

	// Write-behind: only write to memory, background workers will flush to disk
	shard.tryCache(key, value)

	return nil
}

// BatchSet performs bulk inserts for maximum performance (write-behind: memory-only)
func (mc *MemCache[V]) BatchSet(entries []struct {
	Key   int64
	Value V
}) error {
	if mc.closed.Load() {
		return ErrCacheClosed
	}

	if len(entries) == 0 {
		return nil
	}

	// Group entries by shard to minimize lock acquisitions
	shardGroups := make([][]shardEntry[V], len(mc.shards))

	for _, e := range entries {
		shardIdx := uint64(e.Key) % uint64(len(mc.shards))
		shardGroups[shardIdx] = append(shardGroups[shardIdx], shardEntry[V]{
			key:   e.Key,
			value: e.Value,
		})
	}

	// Process each shard's entries with a single lock acquisition
	for shardIdx, group := range shardGroups {
		if len(group) == 0 {
			continue
		}
		mc.shards[shardIdx].tryCacheBatch(group)
	}

	return nil
}

// Has checks if a key exists in either memory or backing cache
func (mc *MemCache[V]) Has(key int64) bool {
	if mc.closed.Load() {
		return false
	}

	shard := mc.getShard(key)

	// Check memory cache first
	if shard.has(key) {
		return true
	}

	// Check backing store
	return mc.backing.Has(key)
}

// Stats returns combined statistics from memory and backing cache
func (mc *MemCache[V]) Stats() Stats {
	backingStats := mc.backing.Stats()

	// Return backing stats as-is
	return backingStats
}

// MemStats returns memory-specific statistics
func (mc *MemCache[V]) MemStats() MemStats {
	var stats MemStats
	for _, shard := range mc.shards {
		entries := shard.getStats()
		stats.Entries += int64(entries)
	}

	stats.Shards = int64(len(mc.shards))
	stats.MemoryUsed = mc.memoryUsed.Load()
	stats.MemoryLimit = mc.memoryLimit

	// Add performance metrics
	stats.Hits = mc.hits.Load()
	stats.Misses = mc.misses.Load()
	stats.ForcedEvictions = mc.forcedEvictions.Load()
	stats.DeleteEvictions = mc.deleteEvictions.Load()
	stats.SkippedWrites = mc.skippedWrites.Load()

	// Calculate hit rate
	totalRequests := stats.Hits + stats.Misses
	if totalRequests > 0 {
		stats.HitRate = float64(stats.Hits) / float64(totalRequests)
	}

	// Calculate utilization
	if stats.MemoryLimit > 0 {
		stats.Utilization = float64(stats.MemoryUsed) / float64(stats.MemoryLimit)
	}

	// Add flush metrics
	if mc.flushPool != nil {
		stats.FlushedEntries = mc.flushPool.flushedEntries.Load()
		stats.FlushErrors = mc.flushPool.flushErrors.Load()
		stats.PendingFlushes = int64(len(mc.flushPool.jobQueue))
	}

	return stats
}

// ResetStats resets the performance counters for a new monitoring window
func (mc *MemCache[V]) ResetStats() {
	mc.hits.Store(0)
	mc.misses.Store(0)
	mc.forcedEvictions.Store(0)
	mc.deleteEvictions.Store(0)
	mc.skippedWrites.Store(0)
	mc.statsStartTime = time.Now()
}

// MemStats provides memory cache statistics
type MemStats struct {
	Entries     int64
	Shards      int64
	MemoryUsed  int64
	MemoryLimit int64

	// Cache performance metrics
	Hits            int64   // Cache hits
	Misses          int64   // Cache misses
	ForcedEvictions int64   // Evictions due to memory pressure
	DeleteEvictions int64   // Explicit Delete() calls
	SkippedWrites   int64   // Writes skipped due to memory pressure (best-effort)
	HitRate         float64 // Hits / (Hits + Misses), 0.0-1.0
	Utilization     float64 // MemoryUsed / MemoryLimit, 0.0-1.0

	// Write-behind flush metrics
	FlushedEntries int64 // Entries successfully flushed to disk
	FlushErrors    int64 // Flush operations that failed
	PendingFlushes int64 // Entries waiting to be flushed
}

// getShard returns the shard for a given int64 key
// Simple modulo provides good distribution for sequential event IDs
func (mc *MemCache[V]) getShard(key int64) *cacheShard[V] {
	return mc.shards[uint64(key)%uint64(len(mc.shards))]
}

// Clear removes all entries from the memory cache
func (mc *MemCache[V]) Clear() error {
	if mc.closed.Load() {
		return ErrCacheClosed
	}
	for _, shard := range mc.shards {
		shard.clear()
	}
	return nil
}

// Close closes the memory cache and releases resources
// Performs graceful shutdown: flushes all dirty pages to disk before closing
func (mc *MemCache[V]) Close() error {
	if mc.closed.Swap(true) {
		return ErrCacheClosed // Already closed
	}

	// Stop coordinator goroutine and wait for it to exit
	if mc.flushPool != nil {
		close(mc.flushPool.stopCh)
		mc.flushPool.coordinatorWg.Wait() // Wait for coordinator to stop sending

		// Flush all dirty shards synchronously before closing
		for _, shard := range mc.shards {
			// Collect and flush entries from the shard
			entries := shard.collectAllEntries()
			if len(entries) > 0 {
				mc.backing.BatchSet(entries)
			}
		}

		// Close job queue and wait for workers to finish
		close(mc.flushPool.jobQueue)
		mc.flushPool.workerWg.Wait()
	}

	// Close all shards
	for _, shard := range mc.shards {
		shard.close()
	}

	// Close backing cache
	return mc.backing.Close()
}

// collectAllEntries collects all entries from both pages for final flush on close
func (s *cacheShard[V]) collectAllEntries() []struct {
	Key   int64
	Value V
} {
	s.flushMu.Lock()
	defer s.flushMu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()

	var entries []struct {
		Key   int64
		Value V
	}

	// Collect from both pages
	for i := 0; i < 2; i++ {
		page := s.pages[i]
		if page != nil {
			for _, entry := range page.entries {
				if entry != nil {
					entries = append(entries, struct {
						Key   int64
						Value V
					}{Key: entry.key, Value: entry.value})
				}
			}
		}
	}

	return entries
}

// Invalidate removes a key from memory cache but not from backing store
func (mc *MemCache[V]) Invalidate(key int64) {
	if mc.closed.Load() {
		return
	}
	shard := mc.getShard(key)
	shard.delete(key)
}

// Warmup pre-loads keys into the memory cache
func (mc *MemCache[V]) Warmup(keys []int64) error {
	if mc.closed.Load() {
		return ErrCacheClosed
	}
	for _, key := range keys {
		// Try to get each key, which will cache it if found
		_, _ = mc.Get(key)
	}
	return nil
}
