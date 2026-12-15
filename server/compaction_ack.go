// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/backend/postgres"
	"github.com/Azure/dovetail/pkg/logger"
)

const (
	// defaultRegistryHeartbeatInterval is how often each instance refreshes
	// its watch_registry_ack row to signal liveness to its peers.
	defaultRegistryHeartbeatInterval = 10 * time.Second

	// defaultRegistryCleanupInterval is how often stale watch_registry_ack rows
	// of instances that stopped heartbeating are removed.
	defaultRegistryCleanupInterval = 30 * time.Second

	// defaultRegistryTTL is how long an instance counts as a live peer after
	// its last heartbeat.
	defaultRegistryTTL = time.Hour

	// registryBackendTimeout bounds each acknowledgement and cleanup write.
	registryBackendTimeout = 30 * time.Second

	// defaultPollAckInterval is the poll-mode ack watcher cadence used when
	// the Notifier does not support LISTEN/NOTIFY.
	defaultPollAckInterval = 500 * time.Millisecond

	// ackNotifyChannel is the pg_notify channel used for ack wake-ups. The
	// name is kept from the former watch pattern registry for compatibility.
	ackNotifyChannel = "watch_pattern_changed"

	// ackNotifyPrefix marks an acknowledgement wake-up payload.
	ackNotifyPrefix = "ack:"
)

// compactionAcker publishes this instance's liveness and applied compacted
// revision in watch_registry_ack, and lets SetCompactedRevision wait until
// every live peer has applied a new compacted revision.
//
// Every instance writes its row at Start and then heartbeats it every
// heartbeatInterval, so a peer counts as live (heartbeat_at younger than ttl)
// whether or not it serves any watches. A worker acknowledges each newly
// applied compacted revision promptly and broadcasts an "ack:" wake-up on
// ackNotifyChannel; waiters also poll, since notifications are only hints.
//
// Lifecycle: Start launches the workers under a context that Stop cancels;
// Stop joins them and then deletes this instance's row (best-effort; stale
// rows of crashed instances are removed by the cleanup worker after ttl).
type compactionAcker struct {
	store      *Store
	pool       *pgxpool.Pool // Peer ack reads and stop cleanup; nil disables peer checks.
	instanceID string

	heartbeatInterval time.Duration
	cleanupInterval   time.Duration
	ttl               time.Duration
	// pollAckInterval is the poll-mode ack watcher cadence. Zero uses
	// defaultPollAckInterval.
	pollAckInterval time.Duration

	// startupEpoch differentiates this lifecycle from a previous incarnation
	// that had the same instanceID. Recorded in startup_epoch.
	startupEpoch int64

	notifier   Notifier // Lazily initialised from pool unless installed.
	notifierMu sync.Mutex

	// ackNotifyCh wakes WaitForPeerCompactionAck when a peer acknowledges.
	// Never closed; signals coalesce.
	ackNotifyCh chan struct{}
	// compactionAckNotify wakes the acknowledgement worker when the local
	// compacted revision advances. Never closed: producers may outlive Stop.
	compactionAckNotify   chan struct{}
	acknowledgedCompacted atomic.Int64
	// lastSeenAckState is the poll-mode watcher's last observed ack
	// fingerprint; a change signals ackNotifyCh.
	lastSeenAckState atomic.Int64

	mu       sync.Mutex // Guards ctx and cancelFn against Start/Stop races.
	ctx      context.Context
	cancelFn context.CancelFunc
	wg       sync.WaitGroup
	stopOnce sync.Once
	stopErr  error
}

// newCompactionAcker creates an acker for the given store. pool is optional;
// without it peer acknowledgements are not checked (single instance or test).
func newCompactionAcker(store *Store, pool *pgxpool.Pool, instanceID string) *compactionAcker {
	return &compactionAcker{
		store:               store,
		pool:                pool,
		instanceID:          instanceID,
		heartbeatInterval:   defaultRegistryHeartbeatInterval,
		cleanupInterval:     defaultRegistryCleanupInterval,
		ttl:                 defaultRegistryTTL,
		startupEpoch:        time.Now().UnixNano(),
		ackNotifyCh:         make(chan struct{}, 1),
		compactionAckNotify: make(chan struct{}, 1),
	}
}

// SetNotifier installs an explicit Notifier implementation. If never called,
// ensureNotifier lazily constructs a pgNotifier from the pool. Must be called
// before Start.
func (a *compactionAcker) SetNotifier(n Notifier) {
	a.notifierMu.Lock()
	defer a.notifierMu.Unlock()
	a.notifier = n
}

// ensureNotifier reports whether a usable notifier is available, lazily
// constructing the default pgNotifier from the pool.
func (a *compactionAcker) ensureNotifier() bool {
	a.notifierMu.Lock()
	defer a.notifierMu.Unlock()
	if a.notifier != nil {
		return true
	}
	if a.pool == nil {
		return false
	}
	a.notifier = NewPGNotifier(a.pool)
	return true
}

// Start writes this instance's row and starts the heartbeat, compaction
// acknowledgement, ack wake-up and cleanup workers. The row is written before
// Start returns so that peers waiting for compaction acknowledgements see this
// instance as live.
func (a *compactionAcker) Start(ctx context.Context) error {
	a.mu.Lock()
	a.ctx, a.cancelFn = context.WithCancel(ctx)
	a.mu.Unlock()

	logger.Info("Compaction acker: starting", "instanceID", a.instanceID)

	if err := a.heartbeat(a.ctx); err != nil {
		return err
	}
	a.startCompactionAckLoop()
	a.startHeartbeatLoop()
	a.startAckListener()
	a.startCleanupLoop()
	return nil
}

// Stop cancels and joins the workers, then removes this instance's row so
// peers stop waiting for it. Idempotent.
func (a *compactionAcker) Stop() error {
	a.stopOnce.Do(func() { a.stopErr = a.stopAndCleanup() })
	return a.stopErr
}

func (a *compactionAcker) stopAndCleanup() error {
	a.mu.Lock()
	started := a.ctx != nil
	cancel := a.cancelFn
	a.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	a.wg.Wait()
	if !started || a.pool == nil {
		return nil // Startup never registered this instance.
	}
	// Best-effort: TTL-based cleanup by peers is the fallback.
	if a.store != nil && a.store.revisionController != nil {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		err := a.store.withShutdownRevisionMetadata(cleanupCtx, 1, func(tx postgres.RevisionMetadataSQL) error {
			_, err := tx.Exec(cleanupCtx, `DELETE FROM watch_registry_ack WHERE instance_id=$1`, a.instanceID)
			return err
		})
		if err != nil {
			return fmt.Errorf("compaction ack cleanup deferred to TTL for instance %s: %w", a.instanceID, err)
		}
		return nil
	}
	cleanupCtx, cancel := context.WithTimeout(context.Background(), registryBackendTimeout)
	defer cancel()
	if _, err := a.pool.Exec(cleanupCtx, "DELETE FROM watch_registry_ack WHERE instance_id = $1", a.instanceID); err != nil {
		logger.Warn("Compaction acker: failed to clean up ack entry on stop", "error", err, "instanceID", a.instanceID)
	}
	return nil
}

// heartbeat refreshes this instance's row with its current compacted revision.
func (a *compactionAcker) heartbeat(ctx context.Context) error {
	if a.store == nil {
		return nil // Test mode
	}
	return a.ackCompactedRevision(ctx, a.store.CompactedRevision())
}

// ackCompactedRevision refreshes this instance's heartbeat, records compacted
// as its applied compacted revision, and wakes peers waiting for it.
func (a *compactionAcker) ackCompactedRevision(ctx context.Context, compacted int64) error {
	ctx, cancel := context.WithTimeout(ctx, registryBackendTimeout)
	defer cancel()

	// Only this instance writes its row and the update keeps the greater
	// revision, so the shared guard is enough.
	if err := a.store.withSharedGuardedMetadata(ctx, "ack_compaction", 11, func(ctx context.Context, txn backend.Txn) error {
		// acked_version is a legacy column; zero preserves its GREATEST.
		return txn.UpdateWatchRegistryAck(ctx, a.instanceID, 0, a.startupEpoch, compacted)
	}); err != nil {
		return err
	}
	for old := a.acknowledgedCompacted.Load(); compacted > old; old = a.acknowledgedCompacted.Load() {
		if a.acknowledgedCompacted.CompareAndSwap(old, compacted) {
			break
		}
	}

	a.broadcastAck(ctx)

	logger.Debug("Compaction acker: acknowledged",
		"compactedRevision", compacted,
		"instanceID", a.instanceID,
		"startupEpoch", a.startupEpoch)
	return nil
}

// requestCompactionAck wakes the acknowledgement worker. Safe to call at any
// time, including after Stop.
func (a *compactionAcker) requestCompactionAck() {
	select {
	case a.compactionAckNotify <- struct{}{}:
	default:
	}
}

// startCompactionAckLoop acknowledges each newly applied compacted revision.
// Fenced peers observe the durable marker and acknowledge it independently of
// the heartbeat cadence; the fixed ticker retries failed acknowledgements.
func (a *compactionAcker) startCompactionAckLoop() {
	if a.store == nil || a.store.revisionObserver == nil {
		return
	}
	// Cancellation interrupts in-flight metadata work; Stop joins this worker
	// before the separately bounded row cleanup.
	a.wg.Go(func() {
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		for {
			if a.ctx.Err() != nil {
				return
			}
			if marker := a.store.CompactedRevision(); marker > a.acknowledgedCompacted.Load() {
				if err := a.ackCompactedRevision(a.ctx, marker); err != nil && a.ctx.Err() == nil {
					logger.Warn("Compaction acker: failed to acknowledge compaction", "revision", marker, "error", err)
				}
			}
			select {
			case <-a.ctx.Done():
				return
			case <-a.compactionAckNotify:
			case <-ticker.C:
			}
		}
	})
}

// startHeartbeatLoop refreshes this instance's row every heartbeatInterval so
// that peers keep counting it as live. Exits when the acker is stopped.
func (a *compactionAcker) startHeartbeatLoop() {
	if a.store == nil {
		return
	}
	a.wg.Go(func() {
		ticker := time.NewTicker(a.heartbeatInterval)
		defer ticker.Stop()
		for {
			select {
			case <-a.ctx.Done():
				return
			case <-ticker.C:
			}
			if err := a.heartbeat(a.ctx); err != nil && a.ctx.Err() == nil {
				// Retried metadata failures are already logged by the operation owner.
				if _, ok := errors.AsType[*backend.RevisionRetryError](err); !ok {
					logger.Warn("Compaction acker: heartbeat failed", "error", err)
				}
			}
		}
	})
}

// broadcastAck sends an "ack:"-prefixed notification to wake peers blocked in
// WaitForPeerCompactionAck.
func (a *compactionAcker) broadcastAck(ctx context.Context) {
	if !a.ensureNotifier() {
		return
	}
	if err := a.notifier.Broadcast(ctx, ackNotifyChannel, ackNotifyPrefix+a.instanceID); err != nil {
		logger.Warn("Compaction acker: failed to broadcast ack", "error", err)
	}
}

// startAckListener starts the worker that turns peer ack notifications into
// ackNotifyCh signals. Without LISTEN/NOTIFY support it polls instead.
func (a *compactionAcker) startAckListener() {
	if !a.ensureNotifier() {
		return // No pool (tests)
	}
	if !a.notifier.SupportsNotify() {
		a.wg.Go(a.pollAckWatcher)
		return
	}
	a.wg.Go(a.listenForAcks)
}

// listenForAcks listens on ackNotifyChannel and signals ackNotifyCh for every
// ack payload. Other payloads (sent by older versions) are ignored. The
// Notifier owns reconnect/backoff semantics; exits when the acker is stopped.
func (a *compactionAcker) listenForAcks() {
	onWake := func(payload string) {
		if strings.HasPrefix(payload, ackNotifyPrefix) {
			a.signalAck()
		}
	}
	if err := a.notifier.Listen(a.ctx, ackNotifyChannel, onWake); err != nil {
		logger.Warn("Compaction acker: ack listener exited with error", "error", err)
	}
}

func (a *compactionAcker) signalAck() {
	select {
	case a.ackNotifyCh <- struct{}{}:
	default:
	}
}

// pollAckWatcher substitutes for the "ack:" pg_notify wake path when the
// Notifier does not support LISTEN/NOTIFY: it periodically reads a
// fingerprint of the acknowledged compacted revisions and signals ackNotifyCh
// when it changes. Exits when the acker is stopped.
func (a *compactionAcker) pollAckWatcher() {
	if a.pool == nil {
		return
	}
	interval := a.pollAckInterval
	if interval <= 0 {
		interval = defaultPollAckInterval
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	logger.Info("Compaction acker: poll-mode ack watcher started",
		"instanceID", a.instanceID,
		"intervalMs", interval.Milliseconds())

	for {
		select {
		case <-a.ctx.Done():
			return
		case <-ticker.C:
		}

		readCtx, cancel := context.WithTimeout(a.ctx, 2*time.Second)
		var state int64
		err := a.pool.QueryRow(readCtx, `SELECT COALESCE(SUM(compacted_revision), 0)::bigint FROM watch_registry_ack`).Scan(&state)
		cancel()
		if err != nil {
			if a.ctx.Err() == nil {
				logger.Warn("Compaction acker: poll-mode ack watcher query failed", "error", err)
			}
			continue
		}
		if a.lastSeenAckState.Swap(state) != state {
			a.signalAck()
		}
	}
}

// checkPeerCompactionAcks reports whether every live peer has acknowledged a
// compacted revision >= revision. Peers are the other instances in
// watch_registry_ack whose heartbeat is younger than ttl. Returns true when
// there are no live peers, or without a pool.
func (a *compactionAcker) checkPeerCompactionAcks(ctx context.Context, revision int64) (bool, error) {
	if a.pool == nil {
		return true, nil // No pool — cannot check, assume all acked
	}

	rows, err := a.pool.Query(ctx, `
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
		if !a.isLivePeer(instanceID, int64(heartbeatNanos), now) {
			continue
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

// isLivePeer reports whether a watch_registry_ack row belongs to another
// instance whose last heartbeat (UnixNano) is younger than ttl at now.
func (a *compactionAcker) isLivePeer(instanceID string, heartbeatNanos, now int64) bool {
	return instanceID != a.instanceID && time.Duration(now-heartbeatNanos) < a.ttl
}

// WaitForPeerCompactionAck blocks until every live peer has reported a
// compacted_revision >= revision in watch_registry_ack, or the timeout
// expires. SetCompactedRevision calls it after committing the new compacted
// revision and broadcasting it, so Compact does not return until every live
// peer has applied the new value.
//
// Timeout and query errors are returned; a failed wait is not an acknowledgment.
func (a *compactionAcker) WaitForPeerCompactionAck(ctx context.Context, revision int64, timeout time.Duration) error {
	if a.store == nil {
		return nil // Test mode
	}

	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	for {
		allAcked, err := a.checkPeerCompactionAcks(waitCtx, revision)
		if err != nil {
			if waitCtx.Err() != nil {
				logger.WarnContext(ctx, "Compaction acker: peer compaction ack wait timed out",
					"compactedRevision", revision,
					"timeout", timeout)
				return waitCtx.Err()
			}
			logger.WarnContext(ctx, "Compaction acker: error checking peer compaction acks",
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
			logger.WarnContext(ctx, "Compaction acker: peer compaction ack wait timed out",
				"compactedRevision", revision,
				"timeout", timeout)
			return waitCtx.Err()
		case <-a.ackNotifyCh:
			// Re-check durable compaction acknowledgments.
		case <-time.After(10 * time.Millisecond):
			// Lost or coalesced notifications cannot suppress progress checks.
		}
	}
}

// startCleanupLoop periodically removes rows of instances that stopped
// heartbeating more than ttl ago. Exits when the acker is stopped.
func (a *compactionAcker) startCleanupLoop() {
	if a.store == nil {
		return
	}
	a.wg.Go(func() {
		ticker := time.NewTicker(a.cleanupInterval)
		defer ticker.Stop()
		for {
			select {
			case <-a.ctx.Done():
				return
			case <-ticker.C:
				a.cleanupStaleAcks()
			}
		}
	})
}

// cleanupStaleAcks removes ack rows whose heartbeat is older than ttl.
func (a *compactionAcker) cleanupStaleAcks() {
	if a.ctx.Err() != nil {
		return
	}
	olderThan := time.Now().Add(-a.ttl)
	var deleted int64
	err := a.store.withSharedGuardedMetadata(a.ctx, "cleanup_stale_acks", 11, func(ctx context.Context, txn backend.Txn) error {
		var err error
		deleted, err = txn.CleanupStaleWatchRegistryAcks(ctx, olderThan)
		return err
	})
	if err != nil {
		if a.ctx.Err() == nil {
			logger.Error("Compaction acker: failed to clean up stale ack entries", "error", err)
		}
		return
	}
	if deleted > 0 {
		logger.Info("Compaction acker: cleaned up stale ack entries", "count", deleted)
	}
}
