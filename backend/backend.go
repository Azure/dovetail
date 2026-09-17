// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

// Package backend defines the storage interfaces and types used by the Dovetail
// server. Concrete implementations (e.g. the PostgreSQL backend) satisfy these
// interfaces to provide pluggable persistence layers.
package backend

import (
	"context"
	"time"
)

// ============================================================
// Batch Commit Types
// ============================================================

// CommitBatchRequest contains all data needed for a batch commit.
// This allows the server layer to pass structured data to the backend,
// which handles all the SQL batching internally.
type CommitBatchRequest struct {
	// RevisionToken is frozen with the request, never inferred at commit time.
	RevisionToken   RevisionToken
	Events          []EventWrite       // Events to write (puts and deletes)
	WatchIndexes    []*WatchIndexEntry // Watch index entries
	LeaseGrants     []LeaseGrant       // New leases
	LeaseKeepalives []int64            // Lease IDs to refresh
	LeaseDeletes    []int64            // Lease IDs to delete (unconditional, e.g. explicit revoke)
	// LeaseExpiryDeletes holds lease IDs the expiry reaper wants to delete.
	// Unlike LeaseDeletes these are deleted conditionally (only if still past
	// TTL at commit time) so a lease renewed concurrently by a keepalive is not
	// wrongly removed. See backend's CommitBatch for the compare-and-delete guard.
	LeaseExpiryDeletes []int64
	// TrackLiveTransitions requests authoritative prior/result key liveness for
	// mutation-fed derived state. It is disabled on the normal write path.
	TrackLiveTransitions bool
}

// IsEmpty returns true if the request has no work to do.
func (r *CommitBatchRequest) IsEmpty() bool {
	return len(r.Events) == 0 &&
		len(r.WatchIndexes) == 0 &&
		len(r.LeaseGrants) == 0 &&
		len(r.LeaseKeepalives) == 0 &&
		len(r.LeaseDeletes) == 0 &&
		len(r.LeaseExpiryDeletes) == 0
}

// CommitBatchResult contains the results of a batch commit.
type CommitBatchResult struct {
	// MaxRevision is the highest revision in the batch.
	MaxRevision int64
	// LiveTransitions are the authoritative key-presence changes observed by
	// the backend while applying events in the committed transaction.
	LiveTransitions []LiveTransition
}

// LiveTransition describes the persisted live-state transition for one event.
// Key is owned by the result and remains valid after CommitBatch returns.
type LiveTransition struct {
	Revision int64
	Key      []byte
	WasLive  bool
	IsLive   bool
}

// EventWrite represents a single event to write.
type EventWrite struct {
	Key            []byte
	Value          []byte
	Revision       int64
	CreateRevision int64
	ModRevision    int64
	Version        int64
	LeaseID        int64
	PrevEventID    int64
	IsDelete       bool
}

// LeaseGrant represents a new lease to create.
type LeaseGrant struct {
	LeaseID    int64
	TTLSeconds int32
}

// ============================================================
// Event Types for kv_events/kv_latest Table Support
// ============================================================

// EventType represents the type of event (put or delete)
type EventType int16

const (
	// EventTypePut indicates a key was created or updated.
	EventTypePut EventType = 0
	// EventTypeDelete indicates a key was deleted.
	EventTypeDelete EventType = 1
)

// Event represents a single event in the event log.
// This type is used by backends that support the event-based storage model
// (kv_events/kv_latest tables) rather than the simple key-value model.
type Event struct {
	EventID        int64
	PrevEventID    int64
	Revision       int64
	Key            []byte
	Value          []byte
	EventType      EventType
	LeaseID        int64
	CreateRevision int64
	ModRevision    int64
	Version        int64

	// PrevKv fields - populated by queries that JOIN with the previous event
	PrevKvValue          []byte
	PrevKvCreateRevision int64
	PrevKvModRevision    int64
	PrevKvVersion        int64
	PrevKvLease          int64
}

// LatestEntry represents an entry mapping a key to its latest event.
// Used by backends that support the kv_latest table optimization.
type LatestEntry struct {
	Key     []byte
	EventID int64
}

// EventMetadata holds only the metadata fields from an event, without the value.
// This is used for the fast prefetch path when PrevKv is not needed, avoiding
// the overhead of transferring potentially large values.
type EventMetadata struct {
	EventID        int64
	CreateRevision int64
	ModRevision    int64
	Version        int64
	LeaseID        int64
	EventType      EventType
}

// LeaseEntry represents a lease with its metadata.
type LeaseEntry struct {
	LeaseID    int64
	TTLSeconds int32
	ExpiresAt  time.Time
}

// DeleteCandidate holds metadata for a key to be deleted.
// This is used for SQL pushdown in range deletes to avoid loading all values into memory.
// Value is only populated if PrevKv is needed.
type DeleteCandidate struct {
	Key            []byte
	EventID        int64
	CreateRevision int64
	ModRevision    int64
	Version        int64
	LeaseID        int64
	Value          []byte // Only populated if needPrevKv=true
}

// WatchPatternType identifies the type of watch pattern.
type WatchPatternType int16

const (
	// WatchPatternExact matches a single exact key.
	WatchPatternExact WatchPatternType = 0
	// WatchPatternPrefix matches all keys with a given prefix.
	WatchPatternPrefix WatchPatternType = 1
	// WatchPatternRange matches all keys in a half-open [start, end) range.
	WatchPatternRange WatchPatternType = 2
)

// DefaultWatchIndexScanLimit is the default maximum number of entries returned
// per ScanWatchIndex call. This limits memory usage by paginating large result
// sets across multiple poll cycles. Pass 0 to ScanWatchIndex for unlimited.
//
// The 5000 limit was validated under large-scale Kubernetes cluster loads where
// a single watcher (e.g., prefix watch on /registry/pods/) may accumulate
// thousands of entries between polls. At 5000 entries per cycle the memory
// footprint stays bounded (~5 MB with typical k8s objects) while still
// delivering events in large batches to reduce poll frequency.
//
// See also DefaultEventScanLimit (500) which bounds historical replay queries.
const DefaultWatchIndexScanLimit = 5000

// DefaultEventScanLimit is the default maximum number of events returned per
// ForEachEventInRevisionRange call. This bounds the SQL result set so that
// pgx does not have to drain unconsumed rows on early exit — the primary fix
// for goroutines getting stuck in rows.Close() during historical replay.
// Pass 0 for unlimited.
//
// See also DefaultWatchIndexScanLimit (5000) which bounds watch queries.
const DefaultEventScanLimit = 500

// WatchIndexEntry represents a single entry in the watch index table.
// It contains denormalized event data for efficient watch delivery without joins.
type WatchIndexEntry struct {
	PatternType    WatchPatternType
	PatternKey     []byte // Encoded pattern (key, prefix, or start+end)
	Revision       int64
	Sequence       int64
	EventKey       []byte // The actual key that was modified
	EventType      EventType
	EventValue     []byte // NULL for DELETE events
	CreateRevision int64
	ModRevision    int64
	Version        int64
	LeaseID        int64
	EventID        int64
	PrevEventID    int64
}

// WatchRegistryAck represents a peer instance's acknowledgment of the watch registry version.
type WatchRegistryAck struct {
	InstanceID   string // Unique identifier for the instance
	AckedVersion int64  // The watch registry version this instance has acknowledged
	StartupEpoch int64  // Nanosecond timestamp from instance startup, forces re-ack on restart
	HeartbeatAt  int64  // Unix nano timestamp of last heartbeat
}

// WatchPatternRegistration represents a watch pattern registered in the cluster.
type WatchPatternRegistration struct {
	PatternType WatchPatternType
	PatternKey  []byte // Encoded pattern key
	InstanceID  string
	HeartbeatAt int64 // Unix nano timestamp
}

// WatchIndexIterator provides sequential access to watch index entries.
type WatchIndexIterator interface {
	// Valid returns true if the iterator is positioned at a valid entry.
	Valid() bool
	// Next advances to the next entry.
	Next() error
	// Entry returns the current WatchIndexEntry (only valid when Valid() returns true).
	Entry() *WatchIndexEntry
	// Close releases resources associated with the iterator.
	Close()
}

// Backend defines the interface for storage backend implementations.
//
// This interface abstracts the underlying storage engine (PostgreSQL)
// allowing the store layer to work with any backend that implements these methods.
// Each backend implementation is responsible for providing transactional semantics,
// snapshot isolation, and efficient bulk scanning appropriate for the underlying storage.
type Backend interface {
	// Begin creates a new read-write transaction.
	//
	// The returned transaction must provide snapshot isolation - reads within the
	// transaction see a consistent view of the data as of transaction start time.
	// All writes are buffered until Commit is called.
	//
	// Parameters:
	//   - ctx: Context for cancellation and timeout control. The transaction creation
	//     may block waiting for database connections, so callers should use appropriate
	//     timeouts to prevent deadlocks.
	//
	// Returns an error if the backend cannot create a transaction (e.g., connection
	// failure, resource exhaustion, context cancellation).
	Begin(ctx context.Context) (Txn, error)

	// GetSnapshot creates a read-only snapshot of the current database state.
	//
	// Parameters:
	//   - ctx: Context for cancellation and timeout control. The snapshot acquisition
	//     may block waiting for database connections, so callers should use appropriate
	//     timeouts to prevent deadlocks.
	//
	// Returns a Snapshot that provides a consistent read-only view of the data.
	// The snapshot must remain valid until explicitly released by calling Close().
	//
	// IMPORTANT: Callers MUST call Close() on the returned snapshot when done to
	// release resources (database connections, etc.).
	//
	// Returns an error if the snapshot cannot be created (e.g., connection failure,
	// resource exhaustion, context cancellation).
	GetSnapshot(ctx context.Context) (Snapshot, error)

	// GetClusterID returns a unique identifier for the storage cluster.
	//
	// This ID should be stable across restarts and uniquely identify the
	// backend instance or cluster. For PostgreSQL, this is typically derived
	// from database metadata.
	//
	// Returns a 64-bit unsigned integer uniquely identifying the cluster.
	GetClusterID() uint64

	// DatabaseSize returns the total size of the database in bytes.
	//
	// For PostgreSQL, this uses pg_database_size(current_database()).
	// The value is used by the Status RPC to populate DbSize and DbSizeInUse
	// fields, which etcdctl's endpoint status command requires to be non-zero
	// to avoid a divide-by-zero panic.
	DatabaseSize(ctx context.Context) (int64, error)

	// Close releases all resources associated with the backend.
	//
	// After Close is called, all other methods on the Backend and any Txn, Snapshot,
	// or Iterator instances derived from it will return errors or panic. Close should
	// be idempotent - calling it multiple times should not cause errors.
	//
	// Returns an error if resources cannot be cleanly released.
	Close() error
}

// Txn represents a read-write transaction with snapshot isolation.
//
// A transaction provides a consistent view of the database and buffers all
// writes until Commit is called. Transactions must be either committed or
// rolled back - failing to do so may leak resources.
//
// Example usage:
//
//	txn, err := backend.Begin(ctx)
//	if err != nil {
//	    return err
//	}
//	defer txn.Rollback() // Safe to call even after Commit
//
//	eventID, err := txn.PutEvent(ctx, revision, key, value, leaseID, createRev, modRev, version)
//	if err != nil {
//	    return err
//	}
//	return txn.Commit(ctx)
type Txn interface {
	// Commit atomically applies all buffered writes to the storage backend.
	//
	// On success, all writes become visible to other transactions atomically.
	// On failure, the outcome may be unknown if the commit response was lost.
	// Fenced transactions expose RevisionOutcomeTxn for this distinction.
	// After Commit returns (success or failure),
	// the transaction is no longer valid and all methods will return errors.
	//
	// Parameters:
	//   - ctx: Context for cancellation and timeout control
	//
	// Returns nil on success or an error if the commit fails (e.g., conflict,
	// timeout, connection failure). Common errors include write conflicts if
	// the backend uses optimistic concurrency control.
	Commit(ctx context.Context) error

	// Rollback discards all buffered writes and releases transaction resources.
	//
	// After Rollback returns, the transaction is no longer valid. Rollback is
	// idempotent - calling it multiple times is safe. Calling Rollback after
	// Commit is also safe but has no effect.
	//
	// Returns an error if resources cannot be released, though implementations
	// should make best effort to clean up even in error cases.
	Rollback() error

	// ============================================================
	// Event-based Operations (Optional Capability)
	// ============================================================
	// These methods support backends with event-based storage (kv_events/kv_latest).
	// Backends that don't support events should return nil/empty values without error.

	// GetLatestEvent retrieves the latest event for a key.
	// Returns nil if the key doesn't exist, is a tombstone, or events aren't supported.
	GetLatestEvent(ctx context.Context, key []byte) (*Event, error)

	// BatchGetLatestEvents retrieves the latest events for multiple keys.
	// Keys that don't exist or are tombstones are not included in the result.
	// Returns empty map if events aren't supported.
	BatchGetLatestEvents(ctx context.Context, keys [][]byte) (map[string]*Event, error)

	// BatchGetEventsByIDs fetches events by their event_ids.
	// This is used for historical and PrevKv event fetching.
	// Returns empty map if events aren't supported.
	BatchGetEventsByIDs(ctx context.Context, eventIDs []int64) (map[int64]*Event, error)

	// BatchGetLatestMetadata retrieves metadata (without values) for multiple keys
	// using a single join query. This is the fast path for prefetch when PrevKv is
	// not needed, avoiding the overhead of transferring large values.
	// Returns empty map if events aren't supported.
	BatchGetLatestMetadata(ctx context.Context, keys [][]byte) (map[string]*EventMetadata, error)

	// PutEvent inserts a put event and updates the latest pointer.
	// Returns the event_id of the inserted event.
	// Returns 0, nil if events aren't supported (caller should use Set instead).
	PutEvent(ctx context.Context, revision int64, key, value []byte,
		leaseID int64, createRevision, modRevision, version int64) (int64, error)

	// DeleteEvent inserts a delete tombstone event and updates the latest pointer.
	// Returns the event_id of the inserted event.
	// Returns 0, nil if events aren't supported (caller should use Delete instead).
	DeleteEvent(ctx context.Context, revision int64, key []byte,
		createRevision, modRevision, version int64, leaseID int64) (int64, error)

	// ForEachDeleteCandidate streams delete candidates via callback to avoid loading all into memory.
	// The callback returns false to stop iteration early.
	// If limit > 0, at most limit candidates are returned from the database. Pass 0 for unlimited.
	// Returns count of candidates processed.
	ForEachDeleteCandidate(ctx context.Context, startKey, endKey []byte, needPrevKv bool, limit int64, fn func(c *DeleteCandidate) bool) (int64, error)

	// ============================================================
	// Watch Index Operations
	// ============================================================

	// GetNextWatchSequence returns the next sequence number for a pattern
	// and atomically increments it. Used to ensure strict ordering of events
	// within each watch pattern.
	GetNextWatchSequence(ctx context.Context, patternType WatchPatternType, patternKey []byte) (int64, error)

	// ============================================================
	// Watch Registry Operations
	// ============================================================

	// RegisterWatchPattern registers a watch pattern for cluster visibility.
	RegisterWatchPattern(ctx context.Context, patternType WatchPatternType, patternKey []byte, instanceID string) error

	// UnregisterWatchPattern removes a watch pattern registration.
	UnregisterWatchPattern(ctx context.Context, patternType WatchPatternType, patternKey []byte, instanceID string) error

	// CleanupStaleWatchPatterns removes patterns with heartbeat older than the given time.
	// Returns the number of patterns removed.
	CleanupStaleWatchPatterns(ctx context.Context, olderThan time.Time) (int64, error)

	// ============================================================
	// Watch Registry Version Operations
	// ============================================================

	// IncrementWatchRegistryVersion atomically increments the watch registry version
	// and returns the new version. Called within the same transaction as pattern registration.
	IncrementWatchRegistryVersion(ctx context.Context) (int64, error)

	// UpdateWatchRegistryAck records that this instance has acknowledged a watch registry version
	// and its current compacted revision. The compacted_revision field is polled by
	// SetCompactedRevision to ensure all peers have applied a new compaction before returning.
	UpdateWatchRegistryAck(ctx context.Context, instanceID string, version int64, startupEpoch int64, compactedRevision int64) error

	// CleanupStaleWatchRegistryAcks removes ack entries with heartbeat older than the given time.
	// Returns the number of entries removed.
	CleanupStaleWatchRegistryAcks(ctx context.Context, olderThan time.Time) (int64, error)

	// ============================================================
	// Compacted Revision Operations
	// ============================================================

	// GetCompactedRevision retrieves the compacted revision from storage.
	GetCompactedRevision(ctx context.Context) (int64, error)

	// SetCompactedRevision updates the compacted revision in storage.
	SetCompactedRevision(ctx context.Context, revision int64) error

	// ============================================================
	// Lease Operations
	// ============================================================

	// GetLeaseNew retrieves lease information from the kv_leases table.
	// Returns nil if the lease doesn't exist.
	GetLeaseNew(ctx context.Context, leaseID int64) (*LeaseEntry, error)

	// GrantLease creates a new lease in kv_leases.
	GrantLease(ctx context.Context, leaseID int64, ttlSeconds int32) error

	// KeepaliveLeaseNew extends a lease by updating its expires_at.
	KeepaliveLeaseNew(ctx context.Context, leaseID int64) error

	// KeepaliveLeasesBatch renews multiple leases in a single statement and
	// returns the ttl (seconds) of each lease that existed and was renewed, keyed
	// by lease ID. Lease IDs absent from the returned map did not exist (NotFound).
	// This replaces N per-lease GetLease+Keepalive round-trips with one query.
	KeepaliveLeasesBatch(ctx context.Context, leaseIDs []int64) (map[int64]int32, error)

	// DeleteLease deletes a lease from kv_leases.
	DeleteLease(ctx context.Context, leaseID int64) error

	// GetKeysForLease returns all keys attached to a lease.
	GetKeysForLease(ctx context.Context, leaseID int64) ([][]byte, error)

	// GetKeysForLeases returns all keys attached to multiple leases in a single query.
	// Returns a map of lease_id to the list of keys attached to that lease.
	GetKeysForLeases(ctx context.Context, leaseIDs []int64) (map[int64][][]byte, error)

	// ============================================================
	// Batch Commit Operations
	// ============================================================

	// CommitBatch atomically commits a batch of events, watch indexes, and lease operations.
	// This is the preferred method for batch commits as it allows the backend to optimize
	// the execution (e.g., pipelining, single round-trip).
	// Returns event IDs in the same order as the input events.
	//
	// For backends that support pipelining (like Postgres), this method handles:
	// - BEGIN/COMMIT in the same batch for single round-trip
	// - Event inserts (puts and deletes)
	// - Watch index inserts
	// - Lease grants, keepalives, and deletes
	CommitBatch(ctx context.Context, req *CommitBatchRequest) (*CommitBatchResult, error)
}

// Snapshot represents a read-only, point-in-time view of the database.
//
// Snapshots provide a consistent view of the data as of a specific timestamp
// and do not see any writes from concurrent transactions. Snapshots are
// typically cheaper than full transactions when only reads are needed.
//
// IMPORTANT: Callers MUST call Close() when done with the snapshot to release
// resources. For backends like PostgreSQL, this releases the database connection
// back to the pool. Failing to close snapshots will exhaust the connection pool.
//
// Example usage:
//
//	snapshot, err := backend.GetSnapshot(ctx)
//	if err != nil {
//	    return err
//	}
//	defer snapshot.Close()
//	event, err := snapshot.GetLatestEvent(ctx, key)
type Snapshot interface {
	// ============================================================
	// Event-based Operations
	// ============================================================
	// These methods support backends with event-based storage (kv_events/kv_latest).
	// Backends that don't support events should return nil/empty values without error.

	// GetLatestEvent retrieves the latest event for a key.
	// Returns nil if the key doesn't exist, is a tombstone, or events aren't supported.
	GetLatestEvent(ctx context.Context, key []byte) (*Event, error)

	// BatchGetLatestEvents retrieves the latest events for multiple keys.
	// Keys that don't exist or are tombstones are not included in the result.
	// Returns empty map if events aren't supported.
	BatchGetLatestEvents(ctx context.Context, keys [][]byte) (map[string]*Event, error)

	// GetEventAtRevision retrieves the event for a specific key at a specific revision.
	// Returns the most recent event at or before the given revision.
	// Returns nil if the key doesn't exist at that revision or events aren't supported.
	GetEventAtRevision(ctx context.Context, key []byte, revision int64) (*Event, error)

	// ForEachEventInRevisionRange iterates over events in a revision range without buffering in memory.
	// The callback receives each event one at a time. Return false from the callback to stop iteration.
	// This is more memory-efficient than GetEventsByRevisionRange for large ranges.
	// If limit > 0, at most limit events are returned from the database. Pass 0 for unlimited.
	// Returns nil if events aren't supported.
	ForEachEventInRevisionRange(ctx context.Context, minRevision, maxRevision int64, limit int, fn func(*Event) bool) error

	// ForEachEventInRevisionRangeFiltered is like ForEachEventInRevisionRange but applies a key filter
	// at the SQL level for dramatically faster replay scans. Instead of fetching all events in a
	// revision range and filtering in Go, only events matching the key predicate are returned from
	// the database.
	//
	// Key filtering semantics:
	//   - key == nil: no key filter applied (same as ForEachEventInRevisionRange)
	//   - key != nil && rangeEnd == nil: exact key match (WHERE e.key = key)
	//   - key != nil && rangeEnd != nil: range match (WHERE e.key >= key AND e.key < rangeEnd)
	ForEachEventInRevisionRangeFiltered(ctx context.Context, minRevision, maxRevision int64, limit int, key, rangeEnd []byte, fn func(*Event) bool) error

	// RangeAtRevisionWithOptions performs a historical range query with SQL pushdown.
	// Returns LatestEntry pairs; values are materialized separately by the caller.
	// Returns (entries, totalCount, hasMore, error).
	RangeAtRevisionWithOptions(ctx context.Context, revision int64, opts *RangeQueryOptions) ([]LatestEntry, int64, bool, error)

	// BatchGetEventsByIDs fetches events by their event_ids.
	// Returns empty map if events aren't supported.
	BatchGetEventsByIDs(ctx context.Context, eventIDs []int64) (map[int64]*Event, error)

	// GetEventByID fetches a single event by its event_id.
	// Returns nil if the event doesn't exist or events aren't supported.
	GetEventByID(ctx context.Context, eventID int64) (*Event, error)

	// ListAllLeases returns all active leases.
	// Returns nil if leases aren't supported by this backend.
	ListAllLeases(ctx context.Context) ([]*LeaseEntry, error)

	// GetExpiredLeases returns leases whose expires_at <= now(), limited to
	// at most limit results (ordered by lease_id). A limit of 0 returns all.
	GetExpiredLeases(ctx context.Context, limit int) ([]*LeaseEntry, error)

	// GetLeaseNew retrieves lease information from the kv_leases table.
	// Returns nil if the lease doesn't exist.
	GetLeaseNew(ctx context.Context, leaseID int64) (*LeaseEntry, error)

	// GetKeysForLease returns all keys attached to a lease.
	GetKeysForLease(ctx context.Context, leaseID int64) ([][]byte, error)

	// GetKeysForLeases returns all keys attached to multiple leases in a single query.
	// Returns a map of lease_id to the list of keys attached to that lease.
	GetKeysForLeases(ctx context.Context, leaseIDs []int64) (map[int64][][]byte, error)

	// ============================================================
	// Watch Index Operations
	// ============================================================

	// ScanWatchIndex returns an iterator over watch index entries for a pattern.
	// Entries are ordered by (revision, sequence) and filtered to the given revision range.
	// The compound cursor (minRevision, minSequence) skips entries at or before that point:
	//   - entries with revision < minRevision are excluded
	//   - entries with revision == minRevision AND sequence <= minSequence are excluded
	// If limit > 0, at most limit entries are returned. Pass 0 for unlimited.
	// Caller must call Close() on the iterator when done.
	ScanWatchIndex(ctx context.Context, patternType WatchPatternType, patternKey []byte, minRevision, maxRevision, minSequence int64, limit int) (WatchIndexIterator, error)

	// ============================================================
	// Compacted Revision Operations
	// ============================================================

	// GetCompactedRevision retrieves the compacted revision from storage.
	GetCompactedRevision(ctx context.Context) (int64, error)

	// ForEachDeleteCandidate streams delete candidates via callback to avoid loading all into memory.
	// The callback returns false to stop iteration early.
	// If limit > 0, at most limit candidates are returned from the database. Pass 0 for unlimited.
	// Returns count of candidates processed.
	ForEachDeleteCandidate(ctx context.Context, startKey, endKey []byte, needPrevKv bool, limit int64, fn func(c *DeleteCandidate) bool) (int64, error)

	// Close releases resources associated with the snapshot.
	//
	// For PostgreSQL, this releases the database connection back to the pool
	// and rolls back any open transaction.
	//
	// Close is idempotent - calling it multiple times is safe. After Close is called,
	// all other methods on the snapshot will return errors or undefined results.
	//
	// Returns an error if resources cannot be released cleanly, though implementations
	// should make best effort to clean up even in error cases.
	Close() error
}

// ============================================================
// Optional Capability Interfaces
// ============================================================
// These interfaces allow backends to expose advanced capabilities
// that the server layer can use via type assertion. This keeps the
// base Backend interface simple while allowing postgres-specific
// optimizations when available.

// EventCursorSnapshot is an optional snapshot capability for paginated event replay.
type EventCursorSnapshot interface {
	// ForEachEventInRevisionRangeFilteredAfter streams events in ascending
	// (revision, event_id) order, strictly after (minRevision, afterEventID),
	// through maxRevision inclusive. Pass afterEventID = 0 to include all events
	// at minRevision (event IDs are positive).
	// Key filtering matches Snapshot.ForEachEventInRevisionRangeFiltered:
	// nil key selects all keys, nil rangeEnd selects an exact key, otherwise
	// keys are selected in the half-open range [key, rangeEnd).
	// Both cursor and key predicates apply before the limit. If limit > 0,
	// at most limit events are returned from storage; pass 0 for unlimited.
	// Previous event data is included when available. The callback returns false
	// to stop iteration; event data must be copied if retained after it returns.
	ForEachEventInRevisionRangeFilteredAfter(ctx context.Context, minRevision, maxRevision, afterEventID int64, limit int, key, rangeEnd []byte, fn func(*Event) bool) error
}

// PipelinedTxn extends Txn with methods for pipelined transaction execution.
// Pipelined transactions allow BEGIN/COMMIT to be included in the batch,
// reducing round-trips from 3 (BEGIN + batch + COMMIT) to 1.
type PipelinedTxn interface {
	Txn

	// Release returns the connection to the pool.
	// Must be called instead of (or after) Commit/Rollback for pipelined transactions.
	Release()
}

// PipelinedBackend is implemented by backends that support pipelined transactions.
type PipelinedBackend interface {
	Backend

	// BeginPipelined returns a transaction for pipelined execution.
	// The caller is responsible for including BEGIN/COMMIT in the batch.
	//
	// Parameters:
	//   - ctx: Context for cancellation and timeout control. Connection acquisition
	//     may block waiting for available connections, so callers should use appropriate
	//     timeouts to prevent deadlocks.
	BeginPipelined(ctx context.Context) (PipelinedTxn, error)
}

// DirectQueryBackend is implemented by backends that support direct pool queries
// without acquiring a dedicated connection. This avoids connection pool contention
// for simple single-query operations by letting the pool manage connections internally.
type DirectQueryBackend interface {
	Backend

	// GetLatestEventDirect fetches the latest event for a key using a direct pool query.
	// This avoids acquiring a dedicated connection, reducing pool contention.
	// Returns (event, found, error). Returns (nil, false, nil) if key not found.
	GetLatestEventDirect(ctx context.Context, key []byte) (*Event, bool, error)

	// GetEventAtRevisionDirect fetches the most recent event for a key at or before
	// the given revision, using a direct pool query against kv_events. This is the
	// fallback when kv_latest has been updated beyond the requested revision.
	// Returns (event, error). Returns (nil, nil) if no event found.
	GetEventAtRevisionDirect(ctx context.Context, key []byte, revision int64) (*Event, error)
}

// EventBatchBackend removed: batched event-by-ID lookups (the EventFetchBatcher)
// are no longer used now that latest reads are served directly from kv_latest.

// WatchSnapshotBackend is implemented by backends that provide a dedicated
// connection pool for watch snapshot queries. This eliminates contention
// between watch consumers and other read operations (replay, range, KLB).
// The pool's MaxConns acts as a natural concurrency limiter, replacing
// semaphore-based approaches.
type WatchSnapshotBackend interface {
	Backend

	// GetWatchSnapshot creates a read-only snapshot from the dedicated watch pool.
	// Falls back to GetSnapshot if no watch pool is configured.
	GetWatchSnapshot(ctx context.Context) (Snapshot, error)
}

// LeasePoolBackend is implemented by backends that provide a dedicated
// connection pool for lease write operations (keepalive, grant, revoke, expiry).
// This eliminates contention between high-frequency lease operations and
// KV write operations that share the main write pool. At scale (100K+ nodes
// renewing leases every ~10s), lease keepalives can starve the write pool
// and cause KV/Txn timeouts.
type LeasePoolBackend interface {
	Backend

	// BeginLease creates a pipelined transaction from the dedicated lease pool.
	// Falls back to BeginPipelined on the write pool if no lease pool is configured.
	BeginLease(ctx context.Context) (PipelinedTxn, error)
}

// ============================================================
// Range Query Options for SQL Pushdown
// ============================================================

// SortTarget specifies which field to sort by in range queries.
type SortTarget int

const (
	// SortByKey sorts results by the key field.
	SortByKey SortTarget = iota
	// SortByCreate sorts results by creation revision.
	SortByCreate
	// SortByMod sorts results by modification revision.
	SortByMod
	// SortByVersion sorts results by version count.
	SortByVersion
	// SortByValue sorts results by the value field.
	SortByValue
)

// SortOrder specifies the sort direction.
type SortOrder int

const (
	// SortAscend sorts results in ascending order.
	SortAscend SortOrder = iota
	// SortDescend sorts results in descending order.
	SortDescend
)

// RangeQueryOptions encapsulates query options that can be pushed to SQL.
// This enables efficient filtering, sorting, and limiting at the database level
// instead of in-memory processing.
type RangeQueryOptions struct {
	StartKey          []byte
	EndKey            []byte
	MinModRevision    int64
	MaxModRevision    int64
	MinCreateRevision int64
	MaxCreateRevision int64
	SortTarget        SortTarget
	SortOrder         SortOrder
	Limit             int64
	CountOnly         bool
	KeysOnly          bool
	// CanonicalKubernetesPrefix identifies an exact /registry/.../ prefix range.
	// It is measurement metadata only and does not affect query semantics.
	CanonicalKubernetesPrefix bool
	// KnownCount, when non-nil, is an authoritative pre-filter total live-key
	// count for the range supplied by the in-memory canonical prefix shadow.
	// When set, the direct latest-range path uses it as the returned Count and
	// skips the SQL COUNT(*) query; page rows and More are still computed from
	// the Limit+1 SQL page. It is only ever set for shadow-eligible requests
	// whose count is pinned to the same revision as the page.
	KnownCount *int64
}

// HasRevisionFilters reports whether etcd response-level revision filtering is requested.
func (o *RangeQueryOptions) HasRevisionFilters() bool {
	return o.MinModRevision != 0 || o.MaxModRevision != 0 ||
		o.MinCreateRevision != 0 || o.MaxCreateRevision != 0
}

// DirectRangeEncoder consumes one latest-range row synchronously. Implementations
// must copy key and value before returning; the source storage may reuse them.
type DirectRangeEncoder interface {
	AppendDirectRangeKeyValue(key, value []byte, createRevision, modRevision, version, lease int64) error
}
