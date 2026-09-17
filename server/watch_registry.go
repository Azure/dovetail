// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/backend/postgres"
	"github.com/Azure/dovetail/pkg/logger"
)

// WatchPattern represents a registered watch pattern with reference counting
type WatchPattern struct {
	// Type of watch pattern
	Type WatchPatternType

	// For exact watches: the exact key
	Key []byte

	// For prefix watches: the prefix
	Prefix []byte

	// For range watches: start and end keys
	RangeStart []byte
	RangeEnd   []byte

	// Reference count - number of watchers using this pattern.
	// refCount > 0 means local watchers exist; 0 means a cluster pattern
	// discovered from other instances. Atomic so the register fast path can
	// bump it under wr.mu.RLock (concurrent with Match) without taking the write
	// lock; create/delete-at-zero still happen under wr.mu.Lock.
	refCount atomic.Int64

	// indexKey is a pre-computed WatchIndexKey for this pattern.
	// Avoids per-Match allocations for SeqKey and PatternKey string concat.
	// Populated at registration time.
	indexKey WatchIndexKey
}

// WatchPatternType identifies the type of watch pattern
type WatchPatternType int

const (
	WatchPatternExact WatchPatternType = iota
	WatchPatternPrefix
	WatchPatternRange
)

const (
	// defaultRegistryHeartbeatInterval is how often each instance heartbeats
	// its watch patterns to the backend to signal liveness.
	defaultRegistryHeartbeatInterval = 10 * time.Second

	// defaultRegistryCleanupInterval is how often the registry scans for and
	// removes stale pattern registrations from instances that stopped heartbeating.
	defaultRegistryCleanupInterval = 30 * time.Second

	// defaultRegistryTTL is how long a pattern registration remains valid
	// without a heartbeat before being considered stale.
	defaultRegistryTTL = time.Hour

	// registryBackendTimeout is the context timeout for backend transactions
	// that register or unregister watch patterns.
	registryBackendTimeout = 30 * time.Second
)

// encodeRangePattern encodes range start and end keys using length-prefixed format.
// Format: <start_len:2><start><end_len:2><end>
// This avoids issues when keys contain "/" or other special characters.
func encodeRangePattern(start, end []byte) []byte {
	result := make([]byte, 2+len(start)+2+len(end))
	binary.BigEndian.PutUint16(result[0:2], uint16(len(start)))
	copy(result[2:], start)
	binary.BigEndian.PutUint16(result[2+len(start):], uint16(len(end)))
	copy(result[2+len(start)+2:], end)
	return result
}

// decodeRangePattern decodes length-prefixed range pattern into start and end keys.
// Format: <start_len:2><start><end_len:2><end>
func decodeRangePattern(data []byte) (start, end []byte, err error) {
	if len(data) < 4 {
		return nil, nil, errors.New("invalid range pattern: too short")
	}

	startLen := int(binary.BigEndian.Uint16(data[0:2]))
	if len(data) < 2+startLen+2 {
		return nil, nil, errors.New("invalid range pattern: truncated start key")
	}

	start = data[2 : 2+startLen]

	endLen := int(binary.BigEndian.Uint16(data[2+startLen : 2+startLen+2]))
	if len(data) < 2+startLen+2+endLen {
		return nil, nil, errors.New("invalid range pattern: truncated end key")
	}

	end = data[2+startLen+2 : 2+startLen+2+endLen]
	return start, end, nil
}

// WatchRegistry manages registered watch patterns both locally and cluster-wide.
// It ensures all dovetail instances discover and maintain watch patterns across the cluster.
type WatchRegistry struct {
	stopOnce          sync.Once
	stopErr           error
	registrationLocks [64]sync.Mutex
	discoveryMu       sync.Mutex
	mu                sync.RWMutex

	// Local watch patterns
	exactWatches  map[string]*WatchPattern
	prefixWatches map[string]*WatchPattern
	prefixTrie    *prefixTrie // O(len(key)) prefix matching
	rangeWatches  map[string]*WatchPattern

	// Per-pattern mutexes for serializing sequence allocation
	// Key is the pattern key (same as used in exactWatches, prefixWatches, rangeWatches)
	patternLocks   map[string]*sync.Mutex
	patternLocksMu sync.Mutex

	// Cluster coordination
	store                     *Store
	pool                      *pgxpool.Pool // For pg_notify LISTEN/NOTIFY
	notifier                  Notifier      // Pluggable notification transport (lazily initialised from pool)
	notifierMu                sync.Mutex
	instanceID                string
	registryHeartbeatInterval time.Duration
	registryCleanupInterval   time.Duration
	registryTTL               time.Duration

	// startupEpoch is a unique timestamp (UnixNano) generated at WatchRegistry creation.
	// It differentiates this instance's lifecycle from a previous incarnation that may
	// have had the same instanceID. Peers include this in their ack records so that
	// WaitForPeerAck can detect stale acks from a crashed-and-restarted peer.
	startupEpoch int64

	// ackNotifyCh is a channel used to wake goroutines blocked in WaitForPeerAck.
	// When an ack notification arrives via pg_notify (payload starts with "ack:"),
	// a signal is sent on this channel. The channel is never closed; it is drained
	// by WaitForPeerAck callers.
	ackNotifyCh           chan struct{}
	compactionAckNotify   chan struct{}
	acknowledgedCompacted atomic.Int64

	// pollAckInterval controls the cadence of pollAckWatcher when the Notifier
	// does not support LISTEN/NOTIFY. Zero falls back to a 500ms default.
	pollAckInterval time.Duration
	// lastSeenAckVersion tracks the highest acked_version observed by
	// pollAckWatcher so we only fire ackNotifyCh on advance.
	lastSeenAckVersion atomic.Int64

	// Lifecycle management
	ctx      context.Context
	cancelFn context.CancelFunc
	wg       sync.WaitGroup

	// Test configuration
	skipInitialDiscovery bool // Skip the initial discovery scan on startup for faster tests
}

// NewWatchRegistry creates a new watch registry with cluster coordination.
// The pool parameter is optional and enables reactive pattern discovery via pg_notify.
func NewWatchRegistry(store *Store, pool *pgxpool.Pool, instanceID string) *WatchRegistry {
	return &WatchRegistry{
		exactWatches:              make(map[string]*WatchPattern),
		prefixWatches:             make(map[string]*WatchPattern),
		prefixTrie:                newPrefixTrie(),
		rangeWatches:              make(map[string]*WatchPattern),
		patternLocks:              make(map[string]*sync.Mutex),
		store:                     store,
		pool:                      pool,
		instanceID:                instanceID,
		registryHeartbeatInterval: defaultRegistryHeartbeatInterval,
		registryCleanupInterval:   defaultRegistryCleanupInterval,
		registryTTL:               defaultRegistryTTL,
		startupEpoch:              time.Now().UnixNano(),
		ackNotifyCh:               make(chan struct{}, 1),
		compactionAckNotify:       make(chan struct{}, 1),
	}
}

// SetSkipInitialDiscovery configures whether to skip the initial discovery scan on startup.
// This is useful for tests where we don't need cluster pattern discovery.
func (wr *WatchRegistry) SetSkipInitialDiscovery(skip bool) {
	wr.mu.Lock()
	defer wr.mu.Unlock()
	wr.skipInitialDiscovery = skip
}

// SetNotifier installs an explicit Notifier implementation. If never called,
// ensureNotifier lazily constructs a pgNotifier from wr.pool when the pool is
// non-nil. This allows existing constructor signatures to remain stable while
// callers that want polling or capability-gated transports can override the
// default. Must be called before Start.
func (wr *WatchRegistry) SetNotifier(n Notifier) {
	wr.notifierMu.Lock()
	defer wr.notifierMu.Unlock()
	wr.notifier = n
}

// ensureNotifier lazily constructs the default pgNotifier from wr.pool if no
// notifier has been installed. Returns true if a usable notifier is available
// after the call. Returns false only when there is no pool (test/in-memory mode).
func (wr *WatchRegistry) ensureNotifier() bool {
	wr.notifierMu.Lock()
	defer wr.notifierMu.Unlock()
	if wr.notifier != nil {
		return true
	}
	if wr.pool == nil {
		return false
	}
	wr.notifier = NewPGNotifier(wr.pool)
	return true
}

// Start begins cluster coordination loops
func (wr *WatchRegistry) Start(ctx context.Context) error {
	wr.mu.Lock()
	wr.ctx, wr.cancelFn = context.WithCancel(ctx)
	wr.mu.Unlock()

	logger.Info("WatchRegistry: Starting cluster coordination",
		"instanceID", wr.instanceID)

	// Register this instance in watch_registry_ack immediately so that
	// checkPeerAcks can discover us. Without this, an instance with no
	// local watches is invisible and WaitForPeerAck returns immediately
	// (false-positive "all peers acked"), causing events to be lost when
	// a Put arrives before the peer discovers the new pattern.
	if err := wr.ackCurrentVersion(wr.ctx, 0); err != nil {
		return err
	}
	wr.startCompactionAckLoop()

	// Open heartbeat loop
	wr.startHeartbeatLoop()

	// Open discovery loop
	wr.startDiscoveryLoop()

	// Open reactive pattern change listener (pg_notify-based)
	wr.startPatternChangeListener()

	// Open cleanup loop
	wr.startCleanupLoop()

	logger.Info("WatchRegistry: All coordination loops started")
	return nil
}

// Stop halts cluster coordination and cleans up local registrations
func (wr *WatchRegistry) Stop() error {
	wr.stopOnce.Do(func() { wr.stopErr = wr.stopAndCleanup() })
	return wr.stopErr
}

func (wr *WatchRegistry) stopAndCleanup() error {
	if wr.cancelFn != nil {
		wr.cancelFn()
	}
	wr.wg.Wait()
	if wr.pool != nil && wr.store != nil && wr.store.revisionController != nil {
		if wr.ctx == nil {
			return nil
		} // startup never registered this instance
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		err := wr.store.withShutdownRevisionMetadata(cleanupCtx, 2, func(tx postgres.RevisionMetadataSQL) error {
			if _, err := tx.Exec(cleanupCtx, `DELETE FROM kv_watch_registry WHERE instance_id=$1`, wr.instanceID); err != nil {
				return err
			}
			_, err := tx.Exec(cleanupCtx, `DELETE FROM watch_registry_ack WHERE instance_id=$1`, wr.instanceID)
			return err
		})
		if err != nil {
			return fmt.Errorf("watch registry cleanup deferred to TTL for instance %s: %w", wr.instanceID, err)
		}
		return nil
	}

	// Clean up own ack entry so peers don't see a stale entry from this instance.
	// Best-effort: TTL-based CleanupStaleWatchRegistryAcks is the fallback.
	if wr.pool != nil && wr.store != nil && wr.store.revisionController != nil {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), registryBackendTimeout)
		defer cleanupCancel()
		_ = wr.store.withRevisionMetadata(cleanupCtx, 1, func(tx postgres.RevisionMetadataSQL) error {
			_, err := tx.Exec(cleanupCtx, "DELETE FROM watch_registry_ack WHERE instance_id = $1", wr.instanceID)
			return err
		})
	} else if wr.pool != nil {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), registryBackendTimeout)
		defer cleanupCancel()
		if _, err := wr.pool.Exec(cleanupCtx, "DELETE FROM watch_registry_ack WHERE instance_id = $1", wr.instanceID); err != nil {
			logger.Warn("WatchRegistry: Failed to clean up ack entry on stop", "error", err, "instanceID", wr.instanceID)
		}
	}

	// Remove all local registrations from the backend
	wr.mu.Lock()
	defer wr.mu.Unlock()

	for keyStr := range wr.exactWatches {
		wr.unregisterPatternInBackend([]byte(keyStr), nil)
	}
	for prefixStr := range wr.prefixWatches {
		wr.unregisterPatternInBackend([]byte(prefixStr), incrementLastByte([]byte(prefixStr)))
	}
	for rangeKey := range wr.rangeWatches {
		parts := wr.parseRangeKey(rangeKey)
		wr.unregisterPatternInBackend(parts.start, parts.end)
	}

	return nil
}

// Reset clears all in-memory watch patterns without touching the database.
// Used during snapshot restore — the DB tables are already truncated by the restore process.
// Active watch streams will break and clients must reconnect.
func (wr *WatchRegistry) Reset() {
	wr.mu.Lock()
	defer wr.mu.Unlock()

	wr.exactWatches = make(map[string]*WatchPattern)
	wr.prefixWatches = make(map[string]*WatchPattern)
	wr.prefixTrie = newPrefixTrie()
	wr.rangeWatches = make(map[string]*WatchPattern)

	wr.patternLocksMu.Lock()
	wr.patternLocks = make(map[string]*sync.Mutex)
	wr.patternLocksMu.Unlock()
}

// RegisterExact registers an exact key watch locally and in the cluster.
// Each successful production registration returns a durable version to await;
// local presence alone does not prove peer synchronization.
func (wr *WatchRegistry) RegisterExact(key []byte) (int64, error) {
	keyStr := string(key)
	lock := &wr.registrationLocks[fnv64a(key)%64]
	lock.Lock()
	defer lock.Unlock()
	version, err := wr.registerPatternInBackend(key, nil, true)
	if err != nil {
		return 0, err
	}

	// Fast path: pattern already exists — bump refcount under RLock (concurrent
	// with Match and other registrations; excludes only the create/delete Lock).
	wr.mu.RLock()
	if pattern, exists := wr.exactWatches[keyStr]; exists {
		pattern.refCount.Add(1)
		wr.mu.RUnlock()
		return version, nil
	}
	wr.mu.RUnlock()

	// Slow path: create the pattern under the write lock (rare: once per key).
	wr.mu.Lock()
	if pattern, exists := wr.exactWatches[keyStr]; exists {
		pattern.refCount.Add(1) // created concurrently
		wr.mu.Unlock()
		return version, nil
	}
	keyCopy := append([]byte{}, key...)
	pattern := &WatchPattern{
		Type: WatchPatternExact,
		Key:  keyCopy,
	}
	pattern.refCount.Store(1)
	pattern.indexKey = WatchIndexKey{
		SeqKey:     wr.buildSequenceKey(WatchPatternExact, keyCopy, nil, nil),
		PatternKey: string(keyCopy),
	}
	wr.exactWatches[keyStr] = pattern
	wr.mu.Unlock()

	// Register in the backend synchronously for cluster visibility.
	// Synchronous registration ensures the pattern is in the DB (and pg_notify sent)
	// before the watch response is sent to the client, preventing a race where
	// a Put arrives at the leader before the pattern is discovered.
	// bumpVersion=true because this is a new pattern that peers need to discover.
	return version, nil
}

// RegisterPrefix registers a prefix watch locally and in the cluster.
// Returns a durable version to await, including registrations of local patterns.
func (wr *WatchRegistry) RegisterPrefix(prefix []byte) (int64, error) {
	prefixStr := string(prefix)
	lock := &wr.registrationLocks[fnv64a(prefix)%64]
	lock.Lock()
	defer lock.Unlock()
	rangeEnd := incrementLastByte(append([]byte{}, prefix...))
	version, err := wr.registerPatternInBackend(prefix, rangeEnd, true)
	if err != nil {
		return 0, err
	}

	// Fast path: existing pattern — bump refcount under RLock.
	wr.mu.RLock()
	if pattern, exists := wr.prefixWatches[prefixStr]; exists {
		pattern.refCount.Add(1)
		wr.mu.RUnlock()
		return version, nil
	}
	wr.mu.RUnlock()

	// Slow path: create under the write lock (rare: once per prefix).
	wr.mu.Lock()
	if pattern, exists := wr.prefixWatches[prefixStr]; exists {
		pattern.refCount.Add(1)
		wr.mu.Unlock()
		return version, nil
	}
	prefixCopy := append([]byte{}, prefix...)
	pattern := &WatchPattern{
		Type:   WatchPatternPrefix,
		Prefix: prefixCopy,
	}
	pattern.refCount.Store(1)
	pattern.indexKey = WatchIndexKey{
		SeqKey:     wr.buildSequenceKey(WatchPatternPrefix, nil, prefixCopy, nil),
		PatternKey: "prefix:" + string(prefixCopy),
	}
	wr.prefixWatches[prefixStr] = pattern
	wr.prefixTrie.Insert(pattern.Prefix, pattern)
	wr.mu.Unlock()

	// Register in the backend synchronously for cluster visibility.
	// bumpVersion=true because this is a new pattern that peers need to discover.
	return version, nil
}

// RegisterRange registers a range watch locally and in the cluster.
// Returns a durable version to await, including registrations of local patterns.
func (wr *WatchRegistry) RegisterRange(start, end []byte) (int64, error) {
	// Create a stable key for the range
	rangeKey := string(start) + "\x00" + string(end)
	lock := &wr.registrationLocks[fnv64a(start)%64]
	lock.Lock()
	defer lock.Unlock()
	version, err := wr.registerPatternInBackend(start, end, true)
	if err != nil {
		return 0, err
	}

	// Fast path: existing pattern — bump refcount under RLock.
	wr.mu.RLock()
	if pattern, exists := wr.rangeWatches[rangeKey]; exists {
		pattern.refCount.Add(1)
		wr.mu.RUnlock()
		return version, nil
	}
	wr.mu.RUnlock()

	// Slow path: create under the write lock (rare: once per range).
	wr.mu.Lock()
	if pattern, exists := wr.rangeWatches[rangeKey]; exists {
		pattern.refCount.Add(1)
		wr.mu.Unlock()
		return version, nil
	}
	startCopy := append([]byte{}, start...)
	endCopy := append([]byte{}, end...)
	pattern := &WatchPattern{
		Type:       WatchPatternRange,
		RangeStart: startCopy,
		RangeEnd:   endCopy,
	}
	pattern.refCount.Store(1)
	pattern.indexKey = WatchIndexKey{
		SeqKey:     wr.buildSequenceKey(WatchPatternRange, nil, nil, pattern),
		PatternKey: "range:" + string(encodeRangePattern(startCopy, endCopy)),
	}
	wr.rangeWatches[rangeKey] = pattern
	wr.mu.Unlock()

	// Register in the backend synchronously for cluster visibility.
	// bumpVersion=true because this is a new pattern that peers need to discover.
	return version, nil
}

// UnregisterExact removes an exact key watch locally and from cluster if ref count reaches 0
func (wr *WatchRegistry) UnregisterExact(key []byte) {
	lock := &wr.registrationLocks[fnv64a(key)%64]
	lock.Lock()
	defer lock.Unlock()
	wr.mu.Lock()
	removed := false

	keyStr := string(key)
	if pattern, exists := wr.exactWatches[keyStr]; exists {
		if pattern.refCount.Add(-1) <= 0 {
			delete(wr.exactWatches, keyStr)

			// Clean up pattern lock to prevent memory leak
			wr.patternLocksMu.Lock()
			delete(wr.patternLocks, keyStr)
			wr.patternLocksMu.Unlock()

			removed = true
		}
	}
	wr.mu.Unlock()
	if removed {
		if err := wr.unregisterPatternInBackend(key, nil); err != nil {
			logger.Warn("unregister exact watch", "error", err)
		}
	}
}

// UnregisterPrefix removes a prefix watch locally and from cluster if ref count reaches 0
func (wr *WatchRegistry) UnregisterPrefix(prefix []byte) {
	lock := &wr.registrationLocks[fnv64a(prefix)%64]
	lock.Lock()
	defer lock.Unlock()
	wr.mu.Lock()
	removed := false

	prefixStr := string(prefix)
	if pattern, exists := wr.prefixWatches[prefixStr]; exists {
		if pattern.refCount.Add(-1) <= 0 {
			delete(wr.prefixWatches, prefixStr)
			wr.prefixTrie.Remove([]byte(prefixStr))

			// Clean up pattern lock to prevent memory leak
			wr.patternLocksMu.Lock()
			delete(wr.patternLocks, "prefix:"+prefixStr)
			wr.patternLocksMu.Unlock()

			removed = true
		}
	}
	wr.mu.Unlock()
	if removed {
		if err := wr.unregisterPatternInBackend(prefix, incrementLastByte(append([]byte{}, prefix...))); err != nil {
			logger.Warn("unregister prefix watch", "error", err)
		}
	}
}

// UnregisterRange removes a range watch locally and from cluster if ref count reaches 0
func (wr *WatchRegistry) UnregisterRange(start, end []byte) {
	lock := &wr.registrationLocks[fnv64a(start)%64]
	lock.Lock()
	defer lock.Unlock()
	wr.mu.Lock()
	removed := false

	rangeKey := string(start) + "\x00" + string(end)
	if pattern, exists := wr.rangeWatches[rangeKey]; exists {
		if pattern.refCount.Add(-1) <= 0 {
			delete(wr.rangeWatches, rangeKey)

			// Clean up pattern lock to prevent memory leak
			wr.patternLocksMu.Lock()
			delete(wr.patternLocks, "range:"+string(encodeRangePattern(start, end)))
			wr.patternLocksMu.Unlock()

			removed = true
		}
	}
	wr.mu.Unlock()
	if removed {
		if err := wr.unregisterPatternInBackend(start, end); err != nil {
			logger.Warn("unregister range watch", "error", err)
		}
	}
}

// WatchIndexKey represents a pre-computed watch index key ready to be written
// It includes both the watch event key and the sequence counter key that must be incremented
type WatchIndexKey struct {
	SeqKey     []byte // The sequence counter key to increment
	PatternKey string // Unique identifier for this pattern (for locking)
}

// GetInstanceID returns the instance ID of this watch registry
func (wr *WatchRegistry) GetInstanceID() string {
	return wr.instanceID
}

// Match finds all watch patterns that match the given key and returns pre-computed watch index keys
// Uses a monotonic sequence number per pattern for gap-free event consumption
// Sequence allocation is deferred - the actual increment happens during writeWatchIndexes
// HasWatchers reports whether any watch patterns are currently registered.
// Because the local registry is kept in sync with cluster patterns via
// discovery, this reflects cluster-wide watch presence. It is used to skip
// watch-matching work on the write hot path when there are no watchers — the
// common case for write-heavy workloads. Cheap: one RLock + three map-length
// checks, versus a per-key trie Match + allocation.
func (wr *WatchRegistry) HasWatchers() bool {
	wr.mu.RLock()
	has := len(wr.exactWatches) != 0 || len(wr.prefixWatches) != 0 || len(wr.rangeWatches) != 0
	wr.mu.RUnlock()
	return has
}

func (wr *WatchRegistry) Match(key []byte) []WatchIndexKey {
	wr.mu.RLock()
	defer wr.mu.RUnlock()

	// Pre-allocate for typical case: 1 exact + 1-2 prefix + 0 range
	result := make([]WatchIndexKey, 0, 4)

	// Check exact match (O(1) lookup)
	if pattern, exists := wr.exactWatches[string(key)]; exists {
		result = append(result, pattern.indexKey)
	}

	// Check prefix matches - O(len(key)) trie traversal, appends directly to result
	wr.prefixTrie.MatchAll(key, &result)

	// Check range matches - iterate through all range patterns
	for _, pattern := range wr.rangeWatches {
		if bytes.Compare(key, pattern.RangeStart) >= 0 && bytes.Compare(key, pattern.RangeEnd) < 0 {
			result = append(result, pattern.indexKey)
		}
	}

	return result
}

// buildSequenceKey creates a the backend key for storing the sequence counter for a watch pattern
func (wr *WatchRegistry) buildSequenceKey(patternType WatchPatternType, exactKey []byte, prefix []byte, rangePattern *WatchPattern) []byte {
	// Format: /watch/seq/<pattern_type>/<pattern_identifier>
	// Namespace is handled by keyspaces
	var patternID []byte
	switch patternType {
	case WatchPatternExact:
		patternID = exactKey
	case WatchPatternPrefix:
		patternID = prefix
	case WatchPatternRange:
		// Use length-prefixed encoding to handle keys with special characters
		patternID = encodeRangePattern(rangePattern.RangeStart, rangePattern.RangeEnd)
	}

	size := 11 + 1 + len(patternID)
	key := make([]byte, size)

	var i int
	copy(key[i:], "/watch/seq/")
	i += 11
	key[i] = byte(patternType)
	i++
	copy(key[i:], patternID)

	return key
}

// getPatternLock returns the mutex for a given pattern, creating it if needed
// This ensures sequence allocation is serialized per pattern
func (wr *WatchRegistry) getPatternLock(patternKey string) *sync.Mutex {
	wr.patternLocksMu.Lock()
	defer wr.patternLocksMu.Unlock()

	lock, exists := wr.patternLocks[patternKey]
	if !exists {
		lock = &sync.Mutex{}
		wr.patternLocks[patternKey] = lock
	}
	return lock
}

// Stats returns statistics about registered watches
type WatchStats struct {
	ExactWatches  int
	PrefixWatches int
	RangeWatches  int
	TotalWatches  int
}

// Stats returns statistics about the watch registry
func (wr *WatchRegistry) Stats() WatchStats {
	wr.mu.RLock()
	defer wr.mu.RUnlock()

	stats := WatchStats{
		ExactWatches:  len(wr.exactWatches),
		PrefixWatches: len(wr.prefixWatches),
		RangeWatches:  len(wr.rangeWatches),
	}
	stats.TotalWatches = stats.ExactWatches + stats.PrefixWatches + stats.RangeWatches

	return stats
}

// WatchPatternInfo holds per-pattern details for the admin dashboard.
type WatchPatternInfo struct {
	Type  WatchPatternType
	Key   string // human-readable display key
	Count int    // local watcher ref count
}

// PatternStats returns per-pattern detail for every registered watch.
// The caller receives a snapshot safe to use without locks.
func (wr *WatchRegistry) PatternStats() []WatchPatternInfo {
	wr.mu.RLock()
	defer wr.mu.RUnlock()

	total := len(wr.exactWatches) + len(wr.prefixWatches) + len(wr.rangeWatches)
	if total == 0 {
		return nil
	}

	out := make([]WatchPatternInfo, 0, total)

	for _, p := range wr.exactWatches {
		out = append(out, WatchPatternInfo{
			Type:  WatchPatternExact,
			Key:   sanitizeWatchKey(string(p.Key)),
			Count: int(p.refCount.Load()),
		})
	}

	for _, p := range wr.prefixWatches {
		out = append(out, WatchPatternInfo{
			Type:  WatchPatternPrefix,
			Key:   sanitizeWatchKey(string(p.Prefix)),
			Count: int(p.refCount.Load()),
		})
	}

	for _, p := range wr.rangeWatches {
		key := sanitizeWatchKey(string(p.RangeStart)) + " → " + sanitizeWatchKey(string(p.RangeEnd))
		out = append(out, WatchPatternInfo{
			Type:  WatchPatternRange,
			Key:   key,
			Count: int(p.refCount.Load()),
		})
	}

	return out
}

// sanitizeWatchKey replaces control characters and truncates long keys for display.
func sanitizeWatchKey(s string) string {
	const maxLen = 120
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range s {
		if unicode.IsControl(r) && r != '/' {
			b.WriteString("\\x")
			b.WriteByte("0123456789abcdef"[byte(r)>>4])
			b.WriteByte("0123456789abcdef"[byte(r)&0x0f])
		} else {
			b.WriteRune(r)
		}
	}
	result := b.String()
	if len(result) > maxLen {
		return result[:maxLen] + "…"
	}
	return result
}

// --- Cluster Coordination Methods ---

// registerPatternInBackend writes a pattern registration to the backend
// and broadcasts a notification to other instances for immediate discovery.
// When bumpVersion is true, the watch registry version is atomically incremented
// in the same transaction and the new version is returned. This signals peers
// that a new pattern was added (as opposed to a heartbeat refresh).
func (wr *WatchRegistry) registerPatternInBackend(key []byte, rangeEnd []byte, bumpVersion bool) (int64, error) {
	if wr.store == nil {
		return 0, nil // Skip for tests
	}

	patternType := wr.determinePatternType(key, rangeEnd)
	patternKey := wr.buildPatternKeyBytes(patternType, key, rangeEnd)

	logger.Debug("WatchRegistry: Writing pattern to the backend",
		"key", string(key),
		"patternType", patternType)

	ctx, cancel := context.WithTimeout(context.Background(), registryBackendTimeout)
	defer cancel()

	var version int64
	err := wr.store.withGuardedMetadata(ctx, 12, false, func(ctx context.Context, txn backend.Txn) error {
		version = 0
		if err := txn.RegisterWatchPattern(ctx, wr.toBackendPatternType(patternType), patternKey, wr.instanceID); err != nil {
			return err
		}
		if bumpVersion {
			var err error
			version, err = txn.IncrementWatchRegistryVersion(ctx)
			return err
		}
		return nil
	})
	if err != nil {
		return 0, err
	}

	// Broadcast pattern change to other instances for immediate discovery
	wr.broadcastPatternChange(ctx)

	return version, nil
}

// unregisterPatternInBackend removes a pattern registration from the backend
func (wr *WatchRegistry) unregisterPatternInBackend(key []byte, rangeEnd []byte) error {
	if wr.store == nil {
		return nil // Skip for tests
	}

	// Check if backend is available
	if wr.store.backend == nil {
		return nil // Skip if backend is not available
	}

	patternType := wr.determinePatternType(key, rangeEnd)
	patternKey := wr.buildPatternKeyBytes(patternType, key, rangeEnd)

	ctx, cancel := context.WithTimeout(context.Background(), registryBackendTimeout)
	defer cancel()

	return wr.store.withGuardedMetadata(ctx, 11, false, func(ctx context.Context, txn backend.Txn) error {
		return txn.UnregisterWatchPattern(ctx, wr.toBackendPatternType(patternType), patternKey, wr.instanceID)
	})
}

// buildPatternKeyBytes creates a pattern key for the watch registry table.
// For exact patterns, this is just the key.
// For prefix patterns, this is just the prefix.
// For range patterns, this is the length-prefixed encoding of start and end.
func (wr *WatchRegistry) buildPatternKeyBytes(patternType WatchPatternType, key []byte, rangeEnd []byte) []byte {
	switch patternType {
	case WatchPatternExact:
		return key
	case WatchPatternPrefix:
		return key
	case WatchPatternRange:
		return encodeRangePattern(key, rangeEnd)
	}
	return key
}

// toBackendPatternType converts server.WatchPatternType to backend.WatchPatternType
func (wr *WatchRegistry) toBackendPatternType(pt WatchPatternType) backend.WatchPatternType {
	switch pt {
	case WatchPatternExact:
		return backend.WatchPatternExact
	case WatchPatternPrefix:
		return backend.WatchPatternPrefix
	case WatchPatternRange:
		return backend.WatchPatternRange
	}
	return backend.WatchPatternExact
}

// fromBackendPatternType converts backend.WatchPatternType to server.WatchPatternType
func (wr *WatchRegistry) fromBackendPatternType(pt backend.WatchPatternType) WatchPatternType {
	switch pt {
	case backend.WatchPatternExact:
		return WatchPatternExact
	case backend.WatchPatternPrefix:
		return WatchPatternPrefix
	case backend.WatchPatternRange:
		return WatchPatternRange
	}
	return WatchPatternExact
}

// registrationToPattern converts a backend.WatchPatternRegistration to a WatchPattern
func (wr *WatchRegistry) registrationToPattern(reg *backend.WatchPatternRegistration) *WatchPattern {
	patternType := wr.fromBackendPatternType(reg.PatternType)

	switch patternType {
	case WatchPatternExact:
		return &WatchPattern{
			Type: WatchPatternExact,
			Key:  reg.PatternKey,
		}
	case WatchPatternPrefix:
		return &WatchPattern{
			Type:   WatchPatternPrefix,
			Prefix: reg.PatternKey,
		}
	case WatchPatternRange:
		start, end, err := decodeRangePattern(reg.PatternKey)
		if err != nil {
			logger.Error("WatchRegistry: Failed to decode range pattern", "error", err)
			return nil
		}
		return &WatchPattern{
			Type:       WatchPatternRange,
			RangeStart: start,
			RangeEnd:   end,
		}
	}
	return nil
}

// startHeartbeatLoop periodically refreshes local pattern registrations in the backend
func (wr *WatchRegistry) startHeartbeatLoop() {
	wr.wg.Go(func() {
		ticker := time.NewTicker(wr.registryHeartbeatInterval)
		defer ticker.Stop()

		for {
			select {
			case <-wr.ctx.Done():
				return
			case <-ticker.C:
				wr.refreshLocalPatterns()
			}
		}
	})
}

// refreshLocalPatterns updates timestamps for all local active patterns
func (wr *WatchRegistry) refreshLocalPatterns() {
	wr.mu.RLock()

	patterns := make([]struct {
		key      []byte
		rangeEnd []byte
	}, 0)

	for keyStr, pattern := range wr.exactWatches {
		if pattern.refCount.Load() > 0 {
			patterns = append(patterns, struct{ key, rangeEnd []byte }{
				key: []byte(keyStr),
			})
		}
	}

	for prefixStr, pattern := range wr.prefixWatches {
		if pattern.refCount.Load() > 0 {
			prefix := []byte(prefixStr)
			patterns = append(patterns, struct{ key, rangeEnd []byte }{
				key:      prefix,
				rangeEnd: incrementLastByte(append([]byte{}, prefix...)),
			})
		}
	}

	for rangeKey, pattern := range wr.rangeWatches {
		if pattern.refCount.Load() > 0 {
			parts := wr.parseRangeKey(rangeKey)
			patterns = append(patterns, struct{ key, rangeEnd []byte }{
				key:      parts.start,
				rangeEnd: parts.end,
			})
		}
	}

	wr.mu.RUnlock()

	// Update timestamps in the backend (heartbeat refresh, no version bump)
	for _, pattern := range patterns {
		if _, err := wr.registerPatternInBackend(pattern.key, pattern.rangeEnd, false); err != nil {
			logger.Error("Failed to refresh pattern registration", "error", err)
		}
	}
}

// startDiscoveryLoop periodically scans the backend for cluster-wide patterns
func (wr *WatchRegistry) startDiscoveryLoop() {
	wr.wg.Go(func() {

		// Discover patterns immediately on startup unless configured to skip
		wr.mu.RLock()
		skipInitial := wr.skipInitialDiscovery
		wr.mu.RUnlock()

		if !skipInitial {
			wr.discoverClusterPatterns()
		}

		ticker := time.NewTicker(wr.registryHeartbeatInterval)
		defer ticker.Stop()

		for {
			select {
			case <-wr.ctx.Done():
				return
			case <-ticker.C:
				wr.discoverClusterPatterns()
			}
		}
	})
}

// broadcastPatternChange sends a pg_notify to inform other instances of a watch pattern change.
// This enables reactive discovery so other instances can immediately pick up new patterns
// without waiting for the periodic discovery interval.
func (wr *WatchRegistry) broadcastPatternChange(ctx context.Context) {
	if !wr.ensureNotifier() {
		return // No pool (non-postgres backend or tests)
	}
	if err := wr.notifier.Broadcast(ctx, "watch_pattern_changed", wr.instanceID); err != nil {
		logger.Warn("WatchRegistry: Failed to broadcast pattern change", "error", err)
	}
}

// startPatternChangeListener starts a background goroutine that LISTENs for
// watch_pattern_changed notifications via pg_notify. When a notification is received,
// it triggers immediate cluster pattern discovery, enabling sub-second cross-instance
// watch pattern propagation.
func (wr *WatchRegistry) startPatternChangeListener() {
	if !wr.ensureNotifier() {
		return // No pool (non-postgres backend or tests)
	}

	wr.wg.Go(wr.listenForPatternChanges)

	// When the Notifier does not support LISTEN/NOTIFY, ack delivery via
	// pg_notify is unavailable. Run a polling watcher that signals
	// ackNotifyCh whenever the durable acked_version advances.
	if !wr.notifier.SupportsNotify() {
		wr.wg.Go(wr.pollAckWatcher)
	}
}

// listenForPatternChanges listens for watch_pattern_changed notifications via the
// installed Notifier and demultiplexes payloads into either ack-wake signals or
// cluster pattern rediscovery. The Notifier owns reconnect/backoff semantics.
func (wr *WatchRegistry) listenForPatternChanges() {
	logger.Info("WatchRegistry: Pattern change listener started", "instanceID", wr.instanceID)

	onWake := func(payload string) {
		// Skip notifications from our own instance (pattern changes only, not acks)
		if payload == wr.instanceID {
			return
		}

		// Check if this is an ack broadcast from a peer
		if strings.HasPrefix(payload, "ack:") {
			select {
			case wr.ackNotifyCh <- struct{}{}:
			default:
				// Channel already has a pending signal, no need to send another
			}
			return
		}

		logger.Debug("WatchRegistry: Received pattern change notification",
			"fromInstance", payload,
			"instanceID", wr.instanceID)

		// Trigger immediate discovery. An empty payload (e.g. from a poll-mode
		// notifier) also falls through here, which is the desired behaviour.
		wr.discoverClusterPatterns()
	}

	if err := wr.notifier.Listen(wr.ctx, "watch_pattern_changed", onWake); err != nil {
		logger.Warn("WatchRegistry: Pattern change listener exited with error", "error", err)
	}
}

// pollAckWatcher periodically polls the maximum acked_version across the
// watch_registry_ack table and signals ackNotifyCh whenever the value
// advances. It exists to substitute for the "ack:"-prefixed pg_notify wake
// path when the Notifier does not support LISTEN/NOTIFY.
//
// pollAckWatcher exits when wr.ctx is cancelled. The host (WatchRegistry)
// owns and joins this worker.
func (wr *WatchRegistry) pollAckWatcher() {
	if wr.pool == nil {
		return
	}

	interval := wr.pollAckInterval
	if interval <= 0 {
		interval = 500 * time.Millisecond
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	logger.Info("WatchRegistry: Poll-mode ack watcher started",
		"instanceID", wr.instanceID,
		"intervalMs", interval.Milliseconds())

	for {
		select {
		case <-wr.ctx.Done():
			return
		case <-ticker.C:
		}

		readCtx, cancel := context.WithTimeout(wr.ctx, 2*time.Second)
		var maxAck int64
		err := wr.pool.QueryRow(readCtx, `SELECT COALESCE(MAX(acked_version), 0) FROM watch_registry_ack`).Scan(&maxAck)
		cancel()
		if err != nil {
			if wr.ctx.Err() == nil {
				logger.Warn("WatchRegistry: Poll-mode ack watcher query failed", "error", err)
			}
			continue
		}

		prev := wr.lastSeenAckVersion.Load()
		if maxAck > prev && wr.lastSeenAckVersion.CompareAndSwap(prev, maxAck) {
			select {
			case wr.ackNotifyCh <- struct{}{}:
			default:
			}
		}
	}
}

// discoverClusterPatterns scans the backend and creates local patterns for active cluster patterns.
// After loading patterns, it reads the current watch registry version and writes an ack
// to signal to the registering instance that this peer has loaded the new patterns.
//
// This method queries the database directly via wr.pool (the pgxpool used for
// LISTEN/NOTIFY) rather than acquiring a Snapshot from the ReadPool. This is
// critical because the ReadPool is heavily utilised by batcher workers (44+
// connections) and pollEvents (which has a 1-second snapshot timeout). Acquiring
// ReadPool snapshots here would starve pollEvents and prevent watch event delivery,
// causing flaky test failures under load.
func (wr *WatchRegistry) discoverClusterPatterns() {
	wr.discoveryMu.Lock()
	defer wr.discoveryMu.Unlock()
	if wr.store == nil {
		return // Skip for tests
	}

	logger.Debug("WatchRegistry: Starting cluster pattern discovery", "instanceID", wr.instanceID)

	if wr.pool == nil {
		logger.Error("WatchRegistry: No pool available for cluster pattern discovery")
		return
	}

	var registrations []*backend.WatchPatternRegistration
	var currentVersion int64
	// Both reads are serialized against registry mutations. Ack only this
	// captured version after installing its corresponding patterns locally.
	err := wr.store.withRevisionMetadata(wr.ctx, 2, func(tx postgres.RevisionMetadataSQL) error {
		registrations = nil
		currentVersion = 0
		rows, err := tx.Query(wr.ctx, `SELECT pattern_type,pattern_key,instance_id,EXTRACT(EPOCH FROM heartbeat_at)*1000000000 FROM kv_watch_registry`)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			reg := &backend.WatchPatternRegistration{}
			var nanos float64
			if err := rows.Scan(&reg.PatternType, &reg.PatternKey, &reg.InstanceID, &nanos); err != nil {
				return err
			}
			reg.HeartbeatAt = int64(nanos)
			registrations = append(registrations, reg)
		}
		if err := rows.Err(); err != nil {
			return err
		}
		rows.Close()
		return tx.QueryRow(wr.ctx, `SELECT version FROM watch_registry_version WHERE id=true`).Scan(&currentVersion)
	})
	if err != nil {
		logger.Warn("WatchRegistry: Failed to read consistent registry", "error", err)
		return
	}
	wr.installRevisionPatterns(registrations)
	if err := wr.ackCurrentVersion(wr.ctx, currentVersion); err != nil {
		// Retried metadata failures are already logged by the operation owner.
		var retried *backend.RevisionRetryError
		if !errors.As(err, &retried) {
			logger.Warn("WatchRegistry: Failed to acknowledge discovered version", "version", currentVersion, "error", err)
		}
	}
}

func (wr *WatchRegistry) installRevisionPatterns(registrations []*backend.WatchPatternRegistration) {
	now := time.Now().UnixNano()
	activePatterns := make(map[string]*WatchPattern)

	for _, reg := range registrations {
		age := now - reg.HeartbeatAt

		logger.Debug("WatchRegistry: Found registry entry",
			"patternType", reg.PatternType,
			"instanceID", reg.InstanceID,
			"age", time.Duration(age))

		// Only consider fresh registrations
		if time.Duration(age) < wr.registryTTL {
			pattern := wr.registrationToPattern(reg)
			if pattern != nil {
				patternKey := wr.buildPatternMapKey(pattern)
				activePatterns[patternKey] = pattern
				logger.Debug("WatchRegistry: Parsed active pattern",
					"patternKey", patternKey,
					"patternType", pattern.Type)
			}
		} else {
			logger.Debug("WatchRegistry: Skipping stale pattern", "age", time.Duration(age))
		}
	}

	// Add any new cluster patterns locally (with refCount=0 to indicate cluster-only)
	wr.mu.Lock()

	// Track which patterns were found
	foundPatterns := make(map[string]bool)

	for patternKey, pattern := range activePatterns {
		foundPatterns[patternKey] = true
		var exists bool

		switch pattern.Type {
		case WatchPatternExact:
			_, exists = wr.exactWatches[patternKey]
			if !exists {
				p := &WatchPattern{
					Type: WatchPatternExact,
					Key:  pattern.Key,
				}
				p.indexKey = WatchIndexKey{
					SeqKey:     wr.buildSequenceKey(WatchPatternExact, pattern.Key, nil, nil),
					PatternKey: string(pattern.Key),
				}
				wr.exactWatches[patternKey] = p
				logger.Info("WatchRegistry: Added cluster exact pattern", "key", patternKey)
			}

		case WatchPatternPrefix:
			_, exists = wr.prefixWatches[patternKey]
			if !exists {
				p := &WatchPattern{
					Type:   WatchPatternPrefix,
					Prefix: pattern.Prefix,
				}
				p.indexKey = WatchIndexKey{
					SeqKey:     wr.buildSequenceKey(WatchPatternPrefix, nil, pattern.Prefix, nil),
					PatternKey: "prefix:" + string(pattern.Prefix),
				}
				wr.prefixWatches[patternKey] = p
				wr.prefixTrie.Insert(pattern.Prefix, p)
				logger.Info("WatchRegistry: Added cluster prefix pattern", "prefix", patternKey)
			}

		case WatchPatternRange:
			_, exists = wr.rangeWatches[patternKey]
			if !exists {
				p := &WatchPattern{
					Type:       WatchPatternRange,
					RangeStart: pattern.RangeStart,
					RangeEnd:   pattern.RangeEnd,
				}
				p.indexKey = WatchIndexKey{
					SeqKey:     wr.buildSequenceKey(WatchPatternRange, nil, nil, p),
					PatternKey: "range:" + string(encodeRangePattern(pattern.RangeStart, pattern.RangeEnd)),
				}
				wr.rangeWatches[patternKey] = p
				logger.Info("WatchRegistry: Added cluster range pattern", "range", patternKey)
			}
		}
	}

	// Remove cluster patterns (refCount=0) that are no longer in the backend
	for keyStr, pattern := range wr.exactWatches {
		if pattern.refCount.Load() == 0 && !foundPatterns[keyStr] {
			delete(wr.exactWatches, keyStr)
			logger.Info("WatchRegistry: Removed disappeared exact pattern", "key", keyStr)
		}
	}

	for prefixStr, pattern := range wr.prefixWatches {
		if pattern.refCount.Load() == 0 && !foundPatterns[prefixStr] {
			delete(wr.prefixWatches, prefixStr)
			logger.Info("WatchRegistry: Removed disappeared prefix pattern", "prefix", prefixStr)
		}
	}

	for rangeKey, pattern := range wr.rangeWatches {
		if pattern.refCount.Load() == 0 && !foundPatterns[rangeKey] {
			delete(wr.rangeWatches, rangeKey)
			logger.Info("WatchRegistry: Removed disappeared range pattern", "range", rangeKey)
		}
	}

	wr.mu.Unlock()

}

// Activation has already fenced old writers and has not published readiness.
// Load patterns before admitting mutations, including on a process restart.
func (wr *WatchRegistry) prepareRevisionServing(ctx context.Context) error {
	wr.discoveryMu.Lock()
	defer wr.discoveryMu.Unlock()
	rows, err := wr.pool.Query(ctx, `SELECT pattern_type,pattern_key,instance_id,EXTRACT(EPOCH FROM heartbeat_at)*1000000000 FROM kv_watch_registry`)
	if err != nil {
		return err
	}
	defer rows.Close()
	var registrations []*backend.WatchPatternRegistration
	for rows.Next() {
		reg := &backend.WatchPatternRegistration{}
		var nanos float64
		if err := rows.Scan(&reg.PatternType, &reg.PatternKey, &reg.InstanceID, &nanos); err != nil {
			return err
		}
		reg.HeartbeatAt = int64(nanos)
		registrations = append(registrations, reg)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	rows.Close()
	wr.installRevisionPatterns(registrations)
	return nil
}

// ackCurrentVersion writes an acknowledgment for the given watch registry version
// and broadcasts an ack notification via pg_notify to wake peers blocked in WaitForPeerAck.
func (wr *WatchRegistry) ackCurrentVersion(ctx context.Context, version int64) error {
	if version < 0 || wr.store == nil {
		return nil // Invalid version, or test mode
	}

	return wr.ackRevisionState(ctx, version, wr.store.CompactedRevision())
}

func (wr *WatchRegistry) ackRevisionState(ctx context.Context, version, compacted int64) error {
	ctx, cancel := context.WithTimeout(ctx, registryBackendTimeout)
	defer cancel()

	if err := wr.store.withGuardedMetadata(ctx, 11, false, func(ctx context.Context, txn backend.Txn) error {
		return txn.UpdateWatchRegistryAck(ctx, wr.instanceID, version, wr.startupEpoch, compacted)
	}); err != nil {
		return err
	}
	for old := wr.acknowledgedCompacted.Load(); compacted > old; old = wr.acknowledgedCompacted.Load() {
		if wr.acknowledgedCompacted.CompareAndSwap(old, compacted) {
			break
		}
	}

	// Broadcast ack notification to peers via pg_notify.
	// The "ack:" prefix distinguishes this from pattern-change notifications.
	wr.broadcastAck(ctx)

	logger.Debug("WatchRegistry: Acknowledged watch registry version",
		"version", version,
		"instanceID", wr.instanceID,
		"startupEpoch", wr.startupEpoch)
	return nil
}

func (wr *WatchRegistry) requestCompactionAck() {
	// Never closed: producers may outlive the registry worker during shutdown.
	select {
	case wr.compactionAckNotify <- struct{}{}:
	default:
	}
}

func (wr *WatchRegistry) startCompactionAckLoop() {
	if wr.store == nil || wr.store.revisionObserver == nil {
		return
	}
	wr.wg.Add(1)
	// Registry cancellation interrupts in-flight metadata work; Stop joins this
	// worker before the separately bounded registration cleanup.
	go func() {
		defer wr.wg.Done()
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		for {
			if wr.ctx.Err() != nil {
				return
			}
			if marker := wr.store.CompactedRevision(); marker > wr.acknowledgedCompacted.Load() {
				// Version zero preserves GREATEST without acknowledging undiscovered patterns.
				if err := wr.ackRevisionState(wr.ctx, 0, marker); err != nil && wr.ctx.Err() == nil {
					logger.Warn("WatchRegistry: Failed to acknowledge compaction", "revision", marker, "error", err)
				}
			}
			select {
			case <-wr.ctx.Done():
				return
			case <-wr.compactionAckNotify:
			case <-ticker.C:
			}
		}
	}()
}

// broadcastAck sends a pg_notify with an "ack:" prefix to wake peers blocked in WaitForPeerAck.
func (wr *WatchRegistry) broadcastAck(ctx context.Context) {
	if !wr.ensureNotifier() {
		return
	}
	if err := wr.notifier.Broadcast(ctx, "watch_pattern_changed", "ack:"+wr.instanceID); err != nil {
		logger.Warn("WatchRegistry: Failed to broadcast ack", "error", err)
	}
}

// WaitForPeerAck blocks until all active peer instances have acknowledged the given
// watch registry version, or the timeout expires. This ensures that when a watch is
// created on one instance, all peers have loaded the new pattern before the Created
// response is sent to the client — preventing a race where events arrive at a peer
// that hasn't yet discovered the new watch pattern.
//
// If version == 0 (refcount increment), returns immediately — peers already know the pattern.
// If no active peers are found (single-instance mode), returns immediately.
// Timeout or failed discovery returns an error; callers must not announce Created.
func (wr *WatchRegistry) WaitForPeerAck(ctx context.Context, version int64, timeout time.Duration) error {
	if version == 0 {
		return nil // Refcount increment; peers already know this pattern
	}
	if wr.store == nil {
		return nil // Test mode
	}

	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return waitForPeerAckPredicate(waitCtx, wr.ackNotifyCh, func(ctx context.Context) (bool, error) {
		return wr.checkPeerAcks(ctx, version)
	})
}

// Notifications are hints shared by waiters, not a broadcast or proof of a
// predicate change. Each waiter polls independently, including with no channel.
func waitForPeerAckPredicate(ctx context.Context, ackCh <-chan struct{}, check func(context.Context) (bool, error)) error {
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		allAcked, err := check(ctx)
		if err != nil {
			return err
		}
		if allAcked {
			return nil
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case _, ok := <-ackCh:
			if !ok {
				ackCh = nil
			}
		case <-ticker.C:
		}
	}
}

// checkPeerAcks determines whether all active peer instances have acknowledged
// the given watch registry version. Active peers are discovered from the
// watch_registry_ack table (fresh heartbeats, excluding self). Returns true if
// there are no active peers or all active peers have acked >= version.
//
// This method queries the database directly via wr.pool (the pgxpool used for
// LISTEN/NOTIFY) rather than acquiring a Snapshot from the ReadPool. This is
// critical because WaitForPeerAck calls checkPeerAcks in a tight loop, and
// the ReadPool is already heavily utilised by batcher workers (44+ connections).
// Acquiring ReadPool snapshots here would starve pollEvents and prevent watch
// event delivery.
func (wr *WatchRegistry) checkPeerAcks(ctx context.Context, version int64) (bool, error) {
	if wr.pool == nil {
		return true, nil // No pool — cannot check, assume all acked
	}

	// Discover active peer instances AND their ack status from watch_registry_ack.
	// Every instance writes an initial ack (version=0) on startup, so all peers
	// are discoverable here regardless of whether they have local watch patterns.
	// Previously, peers were discovered from kv_watch_registry, which only contains
	// instances that have registered watch patterns — causing a false-positive
	// "all peers acked" when a peer had no watches yet.
	rows, err := wr.pool.Query(ctx, `
		SELECT instance_id, acked_version,
		       EXTRACT(EPOCH FROM heartbeat_at) * 1000000000
		FROM watch_registry_ack
	`)
	if err != nil {
		return false, fmt.Errorf("failed to query peer acks: %w", err)
	}
	defer rows.Close()

	now := time.Now().UnixNano()
	pendingPeers := 0
	for rows.Next() {
		var instanceID string
		var ackedVersion int64
		var heartbeatNanos float64
		if err := rows.Scan(&instanceID, &ackedVersion, &heartbeatNanos); err != nil {
			return false, fmt.Errorf("failed to scan peer ack: %w", err)
		}
		if instanceID == wr.instanceID {
			continue // Skip self
		}
		age := time.Duration(now - int64(heartbeatNanos))
		if age >= wr.registryTTL {
			continue // Stale entry, not an active peer
		}
		// Active peer — check if it has acked this version.
		if ackedVersion < version {
			pendingPeers++
		}
	}
	if err := rows.Err(); err != nil {
		return false, fmt.Errorf("peer ack iteration error: %w", err)
	}

	return pendingPeers == 0, nil
}

// checkPeerCompactionAcks determines whether all active peer instances have
// acknowledged a compacted revision >= the given target. Active peers are
// discovered from watch_registry_ack (fresh heartbeats, excluding self).
// Returns true if there are no active peers or all active peers have
// compacted_revision >= target.
func (wr *WatchRegistry) checkPeerCompactionAcks(ctx context.Context, revision int64) (bool, error) {
	if wr.pool == nil {
		return true, nil // No pool — cannot check, assume all acked
	}

	rows, err := wr.pool.Query(ctx, `
		SELECT instance_id, compacted_revision,
		       EXTRACT(EPOCH FROM heartbeat_at) * 1000000000
		FROM watch_registry_ack
	`)
	if err != nil {
		return false, fmt.Errorf("failed to query peer compaction acks: %w", err)
	}
	defer rows.Close()

	now := time.Now().UnixNano()
	pendingPeers := 0
	for rows.Next() {
		var instanceID string
		var compactedRevision int64
		var heartbeatNanos float64
		if err := rows.Scan(&instanceID, &compactedRevision, &heartbeatNanos); err != nil {
			return false, fmt.Errorf("failed to scan peer compaction ack: %w", err)
		}
		if instanceID == wr.instanceID {
			continue // Skip self
		}
		age := time.Duration(now - int64(heartbeatNanos))
		if age >= wr.registryTTL {
			continue // Stale entry — peer is dead or silent, skip
		}
		if compactedRevision < revision {
			pendingPeers++
		}
	}
	if err := rows.Err(); err != nil {
		return false, fmt.Errorf("peer compaction ack iteration error: %w", err)
	}

	return pendingPeers == 0, nil
}

// WaitForPeerCompactionAck blocks until all active peer instances have reported
// a compacted_revision >= the given revision in watch_registry_ack, or the
// context deadline expires. This is called by SetCompactedRevision after
// committing the new compacted revision and broadcasting via pg_notify, ensuring
// that Compact does not return until all live peers have applied the new value.
//
// Fenced peers observe the durable marker and acknowledge it independently of
// pattern discovery and heartbeat cadence. Notifications only accelerate polling.
//
// Timeout and query errors are returned; a failed wait is not an acknowledgment.
func (wr *WatchRegistry) WaitForPeerCompactionAck(ctx context.Context, revision int64, timeout time.Duration) error {
	if wr.store == nil {
		return nil // Test mode
	}

	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	for {
		allAcked, err := wr.checkPeerCompactionAcks(waitCtx, revision)
		if err != nil {
			if waitCtx.Err() != nil {
				logger.WarnContext(ctx, "WatchRegistry: Peer compaction ack wait timed out",
					"compactedRevision", revision,
					"timeout", timeout)
				return waitCtx.Err()
			}
			logger.WarnContext(ctx, "WatchRegistry: Error checking peer compaction acks",
				"compactedRevision", revision,
				"error", err)
			return err
		}
		if allAcked {
			return nil
		}

		// Shared notifications are hints; each waiter also polls independently.
		select {
		case <-waitCtx.Done():
			logger.WarnContext(ctx, "WatchRegistry: Peer compaction ack wait timed out",
				"compactedRevision", revision,
				"timeout", timeout)
			return waitCtx.Err()
		case <-wr.ackNotifyCh:
			// Re-check durable compaction acknowledgments.
		case <-time.After(10 * time.Millisecond):
			// Lost or coalesced notifications cannot suppress progress checks.
		}
	}
}

// startCleanupLoop periodically removes stale pattern registrations
func (wr *WatchRegistry) startCleanupLoop() {
	wr.wg.Go(func() {
		ticker := time.NewTicker(wr.registryCleanupInterval)
		defer ticker.Stop()

		for {
			select {
			case <-wr.ctx.Done():
				return
			case <-ticker.C:
				wr.cleanupStaleRegistrations()
			}
		}
	})
}

// cleanupStaleRegistrations removes expired pattern registrations from the backend
func (wr *WatchRegistry) cleanupStaleRegistrations() {
	if wr.store == nil {
		return // Skip for tests
	}

	// Check if context is already cancelled before doing any work
	select {
	case <-wr.ctx.Done():
		return
	default:
	}

	olderThan := time.Now().Add(-wr.registryTTL)
	var deleted int64
	err := wr.store.withGuardedMetadata(wr.ctx, 11, false, func(ctx context.Context, txn backend.Txn) error {
		var err error
		deleted, err = txn.CleanupStaleWatchPatterns(ctx, olderThan)
		return err
	})
	if err != nil {
		logger.Error("WatchRegistry: Failed to cleanup stale patterns", "error", err)
		return
	}

	if deleted > 0 {
		logger.Info("WatchRegistry: Successfully cleaned up stale patterns in the backend", "count", deleted)
		// Note: Local patterns will be cleaned up by the next discoverClusterPatterns cycle
		// when they're no longer found in the backend.
	}

	// Cleanup stale ack entries in a separate transaction
	var ackDeleted int64
	err = wr.store.withGuardedMetadata(wr.ctx, 11, false, func(ctx context.Context, txn backend.Txn) error {
		var err error
		ackDeleted, err = txn.CleanupStaleWatchRegistryAcks(ctx, olderThan)
		return err
	})
	if err != nil {
		logger.Error("WatchRegistry: Failed to cleanup stale ack entries", "error", err)
		return
	}

	if ackDeleted > 0 {
		logger.Info("WatchRegistry: Successfully cleaned up stale ack entries", "count", ackDeleted)
	}
}

// --- Helper Methods ---

func (wr *WatchRegistry) determinePatternType(key []byte, rangeEnd []byte) WatchPatternType {
	if len(rangeEnd) == 0 {
		return WatchPatternExact
	}
	if isPrefixRangeEnd(key, rangeEnd) {
		return WatchPatternPrefix
	}
	return WatchPatternRange
}

func (wr *WatchRegistry) buildPatternMapKey(pattern *WatchPattern) string {
	switch pattern.Type {
	case WatchPatternExact:
		return string(pattern.Key)
	case WatchPatternPrefix:
		return string(pattern.Prefix)
	case WatchPatternRange:
		return string(pattern.RangeStart) + "\x00" + string(pattern.RangeEnd)
	}
	return ""
}

type rangeKeyParts struct {
	start []byte
	end   []byte
}

func (wr *WatchRegistry) parseRangeKey(rangeKey string) rangeKeyParts {
	parts := bytes.SplitN([]byte(rangeKey), []byte{0x00}, 2)
	if len(parts) != 2 {
		return rangeKeyParts{}
	}
	return rangeKeyParts{start: parts[0], end: parts[1]}
}

func isPrefixRangeEnd(key, rangeEnd []byte) bool {
	if len(rangeEnd) != len(key) {
		return false
	}
	for i := 0; i < len(key)-1; i++ {
		if key[i] != rangeEnd[i] {
			return false
		}
	}
	return rangeEnd[len(rangeEnd)-1] == key[len(key)-1]+1
}
