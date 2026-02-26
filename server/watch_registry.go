package server

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"sync"
	"time"

	"github.com/Azure/dovetail/backend"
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

	// Reference count - number of watchers using this pattern
	// refCount > 0 means local watchers exist
	// refCount = 0 means this is a cluster pattern discovered from other instances
	refCount int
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
	mu sync.RWMutex

	// Local watch patterns
	exactWatches  map[string]*WatchPattern
	prefixWatches map[string]*WatchPattern
	rangeWatches  map[string]*WatchPattern

	// Per-pattern mutexes for serializing sequence allocation
	// Key is the pattern key (same as used in exactWatches, prefixWatches, rangeWatches)
	patternLocks   map[string]*sync.Mutex
	patternLocksMu sync.Mutex

	// Cluster coordination
	store                     *Store
	instanceID                string
	namespace                 string
	registryHeartbeatInterval time.Duration
	registryCleanupInterval   time.Duration
	registryTTL               time.Duration

	// Lifecycle management
	ctx      context.Context
	cancelFn context.CancelFunc
	wg       sync.WaitGroup

	// callbackWg tracks in-flight callback goroutines (onPatternAdded, onPatternRemoved)
	// to ensure Stop() waits for all callbacks to complete before returning
	callbackWg sync.WaitGroup

	// Callbacks for pattern lifecycle events
	onPatternAdded   func(pattern *WatchPattern)
	onPatternRemoved func(pattern *WatchPattern)

	// Test configuration
	skipInitialDiscovery bool // Skip the initial discovery scan on startup for faster tests
}

// NewWatchRegistry creates a new watch registry with cluster coordination
func NewWatchRegistry(store *Store, instanceID string, namespace string) *WatchRegistry {
	return &WatchRegistry{
		exactWatches:              make(map[string]*WatchPattern),
		prefixWatches:             make(map[string]*WatchPattern),
		rangeWatches:              make(map[string]*WatchPattern),
		patternLocks:              make(map[string]*sync.Mutex),
		store:                     store,
		instanceID:                instanceID,
		namespace:                 namespace,
		registryHeartbeatInterval: defaultRegistryHeartbeatInterval,
		registryCleanupInterval:   defaultRegistryCleanupInterval,
		registryTTL:               defaultRegistryTTL,
	}
}

// SetCallbacks sets lifecycle callbacks for pattern events
// These are called when patterns are added/removed cluster-wide
func (wr *WatchRegistry) SetCallbacks(onAdded, onRemoved func(pattern *WatchPattern)) {
	wr.mu.Lock()
	defer wr.mu.Unlock()
	wr.onPatternAdded = onAdded
	wr.onPatternRemoved = onRemoved
	logger.Info("WatchRegistry: Callbacks set", "hasOnAdded", onAdded != nil, "hasOnRemoved", onRemoved != nil)
}

// SetSkipInitialDiscovery configures whether to skip the initial discovery scan on startup.
// This is useful for tests where we don't need cluster pattern discovery.
func (wr *WatchRegistry) SetSkipInitialDiscovery(skip bool) {
	wr.mu.Lock()
	defer wr.mu.Unlock()
	wr.skipInitialDiscovery = skip
}

// Start begins cluster coordination loops
func (wr *WatchRegistry) Start(ctx context.Context) error {
	wr.mu.Lock()
	wr.ctx, wr.cancelFn = context.WithCancel(ctx)
	wr.mu.Unlock()

	logger.Info("WatchRegistry: Starting cluster coordination",
		"instanceID", wr.instanceID,
		"namespace", wr.namespace,
		"hasCallbacks", wr.onPatternAdded != nil)

	// Open heartbeat loop
	wr.startHeartbeatLoop()

	// Open discovery loop
	wr.startDiscoveryLoop()

	// Open cleanup loop
	wr.startCleanupLoop()

	logger.Info("WatchRegistry: All coordination loops started")
	return nil
}

// Stop halts cluster coordination and cleans up local registrations
func (wr *WatchRegistry) Stop() error {
	if wr.cancelFn != nil {
		wr.cancelFn()
	}
	wr.wg.Wait()

	// Wait for all in-flight callbacks to complete before returning
	wr.callbackWg.Wait()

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

// RegisterExact registers an exact key watch locally and in the cluster
func (wr *WatchRegistry) RegisterExact(key []byte) {
	wr.mu.Lock()
	defer wr.mu.Unlock()

	keyStr := string(key)
	if pattern, exists := wr.exactWatches[keyStr]; exists {
		// Pattern already exists, just increment ref count
		pattern.refCount++
		logger.Debug("WatchRegistry: Incremented refCount for exact watch", "key", keyStr, "refCount", pattern.refCount)
	} else {
		// Create new pattern with ref count of 1
		pattern := &WatchPattern{
			Type:     WatchPatternExact,
			Key:      append([]byte{}, key...),
			refCount: 1,
		}
		wr.exactWatches[keyStr] = pattern

		// Register in the backend for cluster visibility
		go wr.registerPatternInBackend(key, nil)

		// Notify callback with WaitGroup tracking
		if wr.onPatternAdded != nil {
			wr.callbackWg.Add(1)
			go func(p *WatchPattern) {
				defer wr.callbackWg.Done()
				wr.onPatternAdded(p)
			}(pattern)
		}
	}
}

// RegisterPrefix registers a prefix watch locally and in the cluster
func (wr *WatchRegistry) RegisterPrefix(prefix []byte) {
	wr.mu.Lock()
	defer wr.mu.Unlock()

	prefixStr := string(prefix)
	if pattern, exists := wr.prefixWatches[prefixStr]; exists {
		// Pattern already exists, just increment ref count
		pattern.refCount++
	} else {
		// Create new pattern with ref count of 1
		pattern := &WatchPattern{
			Type:     WatchPatternPrefix,
			Prefix:   append([]byte{}, prefix...),
			refCount: 1,
		}
		wr.prefixWatches[prefixStr] = pattern

		// Register in the backend for cluster visibility
		rangeEnd := incrementLastByte(append([]byte{}, prefix...))
		go wr.registerPatternInBackend(prefix, rangeEnd)

		// Notify callback with WaitGroup tracking
		if wr.onPatternAdded != nil {
			wr.callbackWg.Add(1)
			go func(p *WatchPattern) {
				defer wr.callbackWg.Done()
				wr.onPatternAdded(p)
			}(pattern)
		}
	}
}

// RegisterRange registers a range watch locally and in the cluster
func (wr *WatchRegistry) RegisterRange(start, end []byte) {
	wr.mu.Lock()
	defer wr.mu.Unlock()

	// Create a stable key for the range
	rangeKey := string(start) + "\x00" + string(end)
	if pattern, exists := wr.rangeWatches[rangeKey]; exists {
		// Pattern already exists, just increment ref count
		pattern.refCount++
	} else {
		// Create new pattern with ref count of 1
		pattern := &WatchPattern{
			Type:       WatchPatternRange,
			RangeStart: append([]byte{}, start...),
			RangeEnd:   append([]byte{}, end...),
			refCount:   1,
		}
		wr.rangeWatches[rangeKey] = pattern

		// Register in the backend for cluster visibility
		go wr.registerPatternInBackend(start, end)

		// Notify callback with WaitGroup tracking
		if wr.onPatternAdded != nil {
			wr.callbackWg.Add(1)
			go func(p *WatchPattern) {
				defer wr.callbackWg.Done()
				wr.onPatternAdded(p)
			}(pattern)
		}
	}
}

// UnregisterExact removes an exact key watch locally and from cluster if ref count reaches 0
func (wr *WatchRegistry) UnregisterExact(key []byte) {
	wr.mu.Lock()
	defer wr.mu.Unlock()

	keyStr := string(key)
	if pattern, exists := wr.exactWatches[keyStr]; exists {
		pattern.refCount--
		if pattern.refCount <= 0 {
			delete(wr.exactWatches, keyStr)

			// Clean up pattern lock to prevent memory leak
			wr.patternLocksMu.Lock()
			delete(wr.patternLocks, keyStr)
			wr.patternLocksMu.Unlock()

			// Unregister from the backend
			go func() {
				defer func() {
					if r := recover(); r != nil {
						logger.Error("WatchRegistry: Panic in unregisterPatternInBackend", "panic", r)
					}
				}()
				if err := wr.unregisterPatternInBackend(key, nil); err != nil {
					logger.Error("WatchRegistry: Failed to unregister pattern from the backend", "error", err)
				}
			}()

			// Notify callback with WaitGroup tracking
			if wr.onPatternRemoved != nil {
				wr.callbackWg.Add(1)
				go func(p *WatchPattern) {
					defer wr.callbackWg.Done()
					wr.onPatternRemoved(p)
				}(pattern)
			}
		}
	}
}

// UnregisterPrefix removes a prefix watch locally and from cluster if ref count reaches 0
func (wr *WatchRegistry) UnregisterPrefix(prefix []byte) {
	wr.mu.Lock()
	defer wr.mu.Unlock()

	prefixStr := string(prefix)
	if pattern, exists := wr.prefixWatches[prefixStr]; exists {
		pattern.refCount--
		if pattern.refCount <= 0 {
			delete(wr.prefixWatches, prefixStr)

			// Clean up pattern lock to prevent memory leak
			wr.patternLocksMu.Lock()
			delete(wr.patternLocks, "prefix:"+prefixStr)
			wr.patternLocksMu.Unlock()

			// Unregister from the backend
			rangeEnd := incrementLastByte(append([]byte{}, prefix...))
			go func() {
				defer func() {
					if r := recover(); r != nil {
						logger.Error("WatchRegistry: Panic in unregisterPatternInBackend", "panic", r)
					}
				}()
				if err := wr.unregisterPatternInBackend(prefix, rangeEnd); err != nil {
					logger.Error("WatchRegistry: Failed to unregister pattern from the backend", "error", err)
				}
			}()

			// Notify callback with WaitGroup tracking
			if wr.onPatternRemoved != nil {
				wr.callbackWg.Add(1)
				go func(p *WatchPattern) {
					defer wr.callbackWg.Done()
					wr.onPatternRemoved(p)
				}(pattern)
			}
		}
	}
}

// UnregisterRange removes a range watch locally and from cluster if ref count reaches 0
func (wr *WatchRegistry) UnregisterRange(start, end []byte) {
	wr.mu.Lock()
	defer wr.mu.Unlock()

	rangeKey := string(start) + "\x00" + string(end)
	if pattern, exists := wr.rangeWatches[rangeKey]; exists {
		pattern.refCount--
		if pattern.refCount <= 0 {
			delete(wr.rangeWatches, rangeKey)

			// Clean up pattern lock to prevent memory leak
			wr.patternLocksMu.Lock()
			delete(wr.patternLocks, "range:"+string(encodeRangePattern(start, end)))
			wr.patternLocksMu.Unlock()

			// Unregister from the backend
			go func() {
				defer func() {
					if r := recover(); r != nil {
						logger.Error("WatchRegistry: Panic in unregisterPatternInBackend", "panic", r)
					}
				}()
				if err := wr.unregisterPatternInBackend(start, end); err != nil {
					logger.Error("WatchRegistry: Failed to unregister pattern from the backend", "error", err)
				}
			}()

			// Notify callback with WaitGroup tracking
			if wr.onPatternRemoved != nil {
				wr.callbackWg.Add(1)
				go func(p *WatchPattern) {
					defer wr.callbackWg.Done()
					wr.onPatternRemoved(p)
				}(pattern)
			}
		}
	}
}

// WatchIndexKey represents a pre-computed watch index key ready to be written
// It includes both the watch event key and the sequence counter key that must be incremented
type WatchIndexKey struct {
	Key        []byte // The watch index key to write
	SeqKey     []byte // The sequence counter key to increment
	SeqValue   []byte // The new sequence value to write
	PatternKey string // Unique identifier for this pattern (for locking)
}

// GetInstanceID returns the instance ID of this watch registry
func (wr *WatchRegistry) GetInstanceID() string {
	return wr.instanceID
}

// Match finds all watch patterns that match the given key and returns pre-computed watch index keys
// Uses a monotonic sequence number per pattern for gap-free event consumption
// Sequence allocation is deferred - the actual increment happens during writeWatchIndexes
func (wr *WatchRegistry) Match(namespace string, key []byte) []WatchIndexKey {
	wr.mu.RLock()
	defer wr.mu.RUnlock()

	result := make([]WatchIndexKey, 0)

	// Check exact match (O(1) lookup)
	if pattern, exists := wr.exactWatches[string(key)]; exists {
		// Use the registered pattern key, not the write key
		// This ensures the seqKey matches what was registered
		seqKey := wr.buildSequenceKey(WatchPatternExact, pattern.Key, nil, nil)
		patternKey := string(pattern.Key)

		result = append(result, WatchIndexKey{
			Key:        nil, // Will be set during writeWatchIndexes after sequence is allocated
			SeqKey:     seqKey,
			SeqValue:   nil, // Will be set during writeWatchIndexes
			PatternKey: patternKey,
		})
	}

	// Check prefix matches - iterate through all prefix patterns
	for _, pattern := range wr.prefixWatches {
		if bytes.HasPrefix(key, pattern.Prefix) {
			seqKey := wr.buildSequenceKey(WatchPatternPrefix, nil, pattern.Prefix, nil)
			patternKey := "prefix:" + string(pattern.Prefix)

			result = append(result, WatchIndexKey{
				Key:        nil, // Will be set during writeWatchIndexes
				SeqKey:     seqKey,
				SeqValue:   nil, // Will be set during writeWatchIndexes
				PatternKey: patternKey,
			})
		}
	}

	// Check range matches - iterate through all range patterns
	for _, pattern := range wr.rangeWatches {
		if bytes.Compare(key, pattern.RangeStart) >= 0 && bytes.Compare(key, pattern.RangeEnd) < 0 {
			seqKey := wr.buildSequenceKey(WatchPatternRange, nil, nil, pattern)
			// Use length-prefixed encoding to handle keys with special characters
			patternKey := "range:" + string(encodeRangePattern(pattern.RangeStart, pattern.RangeEnd))

			result = append(result, WatchIndexKey{
				Key:        nil, // Will be set during writeWatchIndexes
				SeqKey:     seqKey,
				SeqValue:   nil, // Will be set during writeWatchIndexes
				PatternKey: patternKey,
			})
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

// HasMatches returns true if the key matches any watch pattern
func (wr *WatchRegistry) HasMatches(key []byte) bool {
	wr.mu.RLock()
	defer wr.mu.RUnlock()

	// Quick check for exact match
	if _, exists := wr.exactWatches[string(key)]; exists {
		return true
	}

	// Check prefix matches
	for _, pattern := range wr.prefixWatches {
		if bytes.HasPrefix(key, pattern.Prefix) {
			return true
		}
	}

	// Check range matches
	for _, pattern := range wr.rangeWatches {
		if bytes.Compare(key, pattern.RangeStart) >= 0 && bytes.Compare(key, pattern.RangeEnd) < 0 {
			return true
		}
	}

	return false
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

// --- Cluster Coordination Methods ---

// registerPatternInBackend writes a pattern registration to the backend
func (wr *WatchRegistry) registerPatternInBackend(key []byte, rangeEnd []byte) error {
	if wr.store == nil {
		return nil // Skip for tests
	}

	patternType := wr.determinePatternType(key, rangeEnd)
	patternKey := wr.buildPatternKeyBytes(patternType, key, rangeEnd)

	logger.Debug("WatchRegistry: Writing pattern to the backend",
		"key", string(key),
		"patternType", patternType)

	ctx, cancel := context.WithTimeout(context.Background(), registryBackendTimeout)
	defer cancel()

	txn, err := wr.store.backend.Begin(ctx)
	if err != nil {
		logger.Error("WatchRegistry: Failed to begin the backend transaction", "error", err)
		return err
	}
	defer txn.Rollback()

	if err := txn.RegisterWatchPattern(ctx, wr.toBackendPatternType(patternType), patternKey, wr.instanceID); err != nil {
		logger.Error("WatchRegistry: Failed to register watch pattern in the backend", "error", err)
		return err
	}

	if err := txn.Commit(ctx); err != nil {
		logger.Error("WatchRegistry: Failed to commit registry to the backend", "error", err)
		return err
	}

	return nil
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

	txn, err := wr.store.backend.Begin(ctx)
	if err != nil {
		return err
	}
	defer txn.Rollback()

	if err := txn.UnregisterWatchPattern(ctx, wr.toBackendPatternType(patternType), patternKey, wr.instanceID); err != nil {
		return err
	}

	return txn.Commit(ctx)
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
	wr.wg.Add(1)
	go func() {
		defer wr.wg.Done()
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
	}()
}

// refreshLocalPatterns updates timestamps for all local active patterns
func (wr *WatchRegistry) refreshLocalPatterns() {
	wr.mu.RLock()

	patterns := make([]struct {
		key      []byte
		rangeEnd []byte
	}, 0)

	for keyStr, pattern := range wr.exactWatches {
		if pattern.refCount > 0 {
			patterns = append(patterns, struct{ key, rangeEnd []byte }{
				key: []byte(keyStr),
			})
		}
	}

	for prefixStr, pattern := range wr.prefixWatches {
		if pattern.refCount > 0 {
			prefix := []byte(prefixStr)
			patterns = append(patterns, struct{ key, rangeEnd []byte }{
				key:      prefix,
				rangeEnd: incrementLastByte(append([]byte{}, prefix...)),
			})
		}
	}

	for rangeKey, pattern := range wr.rangeWatches {
		if pattern.refCount > 0 {
			parts := wr.parseRangeKey(rangeKey)
			patterns = append(patterns, struct{ key, rangeEnd []byte }{
				key:      parts.start,
				rangeEnd: parts.end,
			})
		}
	}

	wr.mu.RUnlock()

	// Update timestamps in the backend
	for _, pattern := range patterns {
		if err := wr.registerPatternInBackend(pattern.key, pattern.rangeEnd); err != nil {
			logger.Error("Failed to refresh pattern registration", "error", err)
		}
	}
}

// startDiscoveryLoop periodically scans the backend for cluster-wide patterns
func (wr *WatchRegistry) startDiscoveryLoop() {
	wr.wg.Add(1)
	go func() {
		defer wr.wg.Done()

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
	}()
}

// discoverClusterPatterns scans the backend and creates local patterns for active cluster patterns
func (wr *WatchRegistry) discoverClusterPatterns() {
	if wr.store == nil {
		return // Skip for tests
	}

	logger.Debug("WatchRegistry: Starting cluster pattern discovery", "instanceID", wr.instanceID)

	snapshot, err := wr.store.backend.GetSnapshot(wr.ctx)
	if err != nil {
		logger.Error("WatchRegistry: Failed to get snapshot for discovery", "error", err)
		return
	}
	defer snapshot.Close()

	registrations, err := snapshot.ListWatchPatterns(wr.ctx)
	if err != nil {
		logger.Error("WatchRegistry: Failed to list watch patterns", "error", err)
		return
	}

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
	defer wr.mu.Unlock()

	// Track which patterns were found
	foundPatterns := make(map[string]bool)

	for patternKey, pattern := range activePatterns {
		foundPatterns[patternKey] = true
		var exists bool

		switch pattern.Type {
		case WatchPatternExact:
			_, exists = wr.exactWatches[patternKey]
			if !exists {
				wr.exactWatches[patternKey] = &WatchPattern{
					Type:     WatchPatternExact,
					Key:      pattern.Key,
					refCount: 0, // Cluster pattern, not local
				}
				logger.Info("WatchRegistry: Added cluster exact pattern", "key", patternKey)
				if wr.onPatternAdded != nil {
					logger.Debug("WatchRegistry: Calling onPatternAdded callback")
					wr.callbackWg.Add(1)
					go func(p *WatchPattern) {
						defer wr.callbackWg.Done()
						wr.onPatternAdded(p)
					}(pattern)
				} else {
					logger.Warn("WatchRegistry: onPatternAdded callback is nil!")
				}
			}

		case WatchPatternPrefix:
			_, exists = wr.prefixWatches[patternKey]
			if !exists {
				wr.prefixWatches[patternKey] = &WatchPattern{
					Type:     WatchPatternPrefix,
					Prefix:   pattern.Prefix,
					refCount: 0, // Cluster pattern, not local
				}
				logger.Info("WatchRegistry: Added cluster prefix pattern", "prefix", patternKey)
				if wr.onPatternAdded != nil {
					wr.callbackWg.Add(1)
					go func(p *WatchPattern) {
						defer wr.callbackWg.Done()
						wr.onPatternAdded(p)
					}(pattern)
				}
			}

		case WatchPatternRange:
			_, exists = wr.rangeWatches[patternKey]
			if !exists {
				wr.rangeWatches[patternKey] = &WatchPattern{
					Type:       WatchPatternRange,
					RangeStart: pattern.RangeStart,
					RangeEnd:   pattern.RangeEnd,
					refCount:   0, // Cluster pattern, not local
				}
				logger.Info("WatchRegistry: Added cluster range pattern", "range", patternKey)
				if wr.onPatternAdded != nil {
					wr.callbackWg.Add(1)
					go func(p *WatchPattern) {
						defer wr.callbackWg.Done()
						wr.onPatternAdded(p)
					}(pattern)
				}
			}
		}
	}

	// Remove cluster patterns (refCount=0) that are no longer in the backend
	patternsToRemove := make([]*WatchPattern, 0, len(wr.exactWatches)+len(wr.prefixWatches)+len(wr.rangeWatches))

	for keyStr, pattern := range wr.exactWatches {
		if pattern.refCount == 0 && !foundPatterns[keyStr] {
			patternsToRemove = append(patternsToRemove, pattern)
			delete(wr.exactWatches, keyStr)
			logger.Info("WatchRegistry: Removed disappeared exact pattern", "key", keyStr)
		}
	}

	for prefixStr, pattern := range wr.prefixWatches {
		if pattern.refCount == 0 && !foundPatterns[prefixStr] {
			patternsToRemove = append(patternsToRemove, pattern)
			delete(wr.prefixWatches, prefixStr)
			logger.Info("WatchRegistry: Removed disappeared prefix pattern", "prefix", prefixStr)
		}
	}

	for rangeKey, pattern := range wr.rangeWatches {
		if pattern.refCount == 0 && !foundPatterns[rangeKey] {
			patternsToRemove = append(patternsToRemove, pattern)
			delete(wr.rangeWatches, rangeKey)
			logger.Info("WatchRegistry: Removed disappeared range pattern", "range", rangeKey)
		}
	}

	// Trigger removal callbacks for disappeared patterns with WaitGroup tracking
	for _, pattern := range patternsToRemove {
		if wr.onPatternRemoved != nil {
			wr.callbackWg.Add(1)
			go func(p *WatchPattern) {
				defer wr.callbackWg.Done()
				wr.onPatternRemoved(p)
			}(pattern)
		}
	}
}

// startCleanupLoop periodically removes stale pattern registrations
func (wr *WatchRegistry) startCleanupLoop() {
	wr.wg.Add(1)
	go func() {
		defer wr.wg.Done()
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
	}()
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

	txn, err := wr.store.backend.Begin(wr.ctx)
	if err != nil {
		logger.Error("WatchRegistry: Failed to begin transaction for cleanup", "error", err)
		return
	}
	defer txn.Rollback()

	olderThan := time.Now().Add(-wr.registryTTL)
	deleted, err := txn.CleanupStaleWatchPatterns(wr.ctx, olderThan)
	if err != nil {
		logger.Error("WatchRegistry: Failed to cleanup stale patterns", "error", err)
		return
	}

	if err := txn.Commit(wr.ctx); err != nil {
		logger.Error("WatchRegistry: Failed to commit cleanup transaction", "error", err)
		return
	}

	if deleted > 0 {
		logger.Info("WatchRegistry: Successfully cleaned up stale patterns in the backend", "count", deleted)
		// Note: Local patterns will be cleaned up by the next discoverClusterPatterns cycle
		// when they're no longer found in the backend.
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
