// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Azure/dovetail/pkg/logger"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Default leader election configuration
const (
	DefaultLeaderHeartbeatInterval = 5 * time.Second
	DefaultLeaderLeaseTimeout      = 15 * time.Second

	// defaultGRPCAddress is the default address where the gRPC server listens.
	// Defaults to loopback so the revision-service listener is not reachable
	// off-host out of the box; multi-instance deployments must override this
	// with a reachable bind address (typically the instance's pod or container
	// hostname).
	// Overridden by the DOVETAIL_GRPC_ADDRESS environment variable.
	defaultGRPCAddress = "127.0.0.1:50051"

	// leaderReleaseTimeout is the maximum time allowed for releasing leadership
	// during graceful shutdown.
	leaderReleaseTimeout = 5 * time.Second
)

// LeaderElectionConfig holds configuration for leader election.
type LeaderElectionConfig struct {
	// HeartbeatInterval is how often the leader sends heartbeats to maintain leadership.
	// Default: 5s (configurable via DOVETAIL_LEADER_HEARTBEAT_INTERVAL)
	HeartbeatInterval time.Duration

	// LeaseTimeout is how long before a leader's lease is considered expired.
	// Another instance can claim leadership after this timeout.
	// Default: 15s (configurable via DOVETAIL_LEADER_LEASE_TIMEOUT)
	LeaseTimeout time.Duration

	// GRPCAddress is the address where this instance's gRPC server is listening.
	// This is published to the cluster_leader table so followers can connect.
	GRPCAddress string
}

// NewLeaderElectionConfig creates a new LeaderElectionConfig with defaults.
// Configuration is handled via CLI flags (--leader-heartbeat-interval,
// --leader-lease-timeout, --grpc-address) and their corresponding
// DOVETAIL_* env vars through the standard flag binding system.
func NewLeaderElectionConfig() *LeaderElectionConfig {
	return &LeaderElectionConfig{
		HeartbeatInterval: DefaultLeaderHeartbeatInterval,
		LeaseTimeout:      DefaultLeaderLeaseTimeout,
		GRPCAddress:       defaultGRPCAddress,
	}
}

// LeaderInfo contains information about the current cluster leader.
type LeaderInfo struct {
	InstanceID  string
	GRPCAddress string
	AcquiredAt  time.Time
	HeartbeatAt time.Time
}

// LeaderElection manages leader election using PostgreSQL.
// Only one instance in the cluster can be the leader at any time.
// The leader is responsible for revision allocation, watermark advancement,
// compaction, and lease expiration.
type LeaderElection struct {
	pool       *pgxpool.Pool
	instanceID string
	config     *LeaderElectionConfig

	// isLeader indicates whether this instance is currently the leader
	isLeader atomic.Bool

	// mu protects callbacks and state transitions
	mu sync.RWMutex

	// Callbacks for leadership changes
	onBecomeLeader   []func()
	onLoseLeadership []func()
	onLeaderChange   []func(leader *LeaderInfo)

	// Background worker management
	cancelFn context.CancelFunc
	wg       sync.WaitGroup

	// notifier abstracts the cross-instance wake-up mechanism. Defaults to
	// a pgNotifier built from pool on Start(). Tests and callers wishing to
	// use a polling implementation may inject one via SetNotifier before
	// Start.
	notifier Notifier
}

// NewLeaderElection creates a new LeaderElection instance.
func NewLeaderElection(pool *pgxpool.Pool, instanceID string, config *LeaderElectionConfig) *LeaderElection {
	if config == nil {
		config = NewLeaderElectionConfig()
	}

	return &LeaderElection{
		pool:       pool,
		instanceID: instanceID,
		config:     config,
	}
}

// Start begins the leader election process.
// It attempts to claim leadership and starts background workers for
// heartbeating and listening for leadership changes.
func (le *LeaderElection) Start(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	le.cancelFn = cancel

	// Try to claim leadership on startup
	claimed, err := le.TryClaim(ctx)
	if err != nil {
		cancel()
		return fmt.Errorf("failed initial leadership claim: %w", err)
	}

	if claimed {
		logger.Info("Claimed leadership on startup", "instanceID", le.instanceID)
	} else {
		leader, err := le.GetLeader(ctx)
		if err != nil {
			logger.Warn("Could not get current leader", "error", err)
		} else if leader != nil {
			logger.Info("Another instance is leader",
				"leaderInstanceID", leader.InstanceID,
				"leaderGRPCAddress", leader.GRPCAddress)
		}
	}

	// Ensure a Notifier is available for cross-instance wake-ups.
	le.ensureNotifier()

	// Start background workers
	le.wg.Add(2)
	go le.heartbeatWorker(ctx)
	go le.leaderChangeListener(ctx)

	return nil
}

// SetNotifier installs the Notifier used for leader-change cross-instance
// wake-ups. Must be called before Start; if not called, Start lazily
// constructs a pgNotifier from the configured pool.
func (le *LeaderElection) SetNotifier(n Notifier) {
	le.notifier = n
}

// ensureNotifier lazily initialises le.notifier with a pgNotifier built from
// the pool when no notifier has been injected.
func (le *LeaderElection) ensureNotifier() {
	if le.notifier == nil && le.pool != nil {
		le.notifier = NewPGNotifier(le.pool)
	}
}

// Stop gracefully stops the leader election process.
// If this instance is the leader, it releases leadership.
func (le *LeaderElection) Stop() error {
	if le.cancelFn != nil {
		le.cancelFn()
	}

	// Wait for background workers to stop
	le.wg.Wait()

	// Release leadership if we have it
	if le.isLeader.Load() {
		ctx, cancel := context.WithTimeout(context.Background(), leaderReleaseTimeout)
		defer cancel()
		if err := le.Release(ctx); err != nil {
			logger.Warn("Failed to release leadership during shutdown", "error", err)
		}
	}

	return nil
}

// TryClaim attempts to claim leadership.
// Returns true if leadership was successfully claimed, false otherwise.
func (le *LeaderElection) TryClaim(ctx context.Context) (bool, error) {
	// Use INSERT ... ON CONFLICT to atomically claim leadership
	// Only succeeds if:
	// 1. No leader exists (INSERT succeeds)
	// 2. Current leader's heartbeat has expired (UPDATE condition matches)
	result, err := le.pool.Exec(ctx, `
		INSERT INTO cluster_leader (id, instance_id, grpc_address, acquired_at, heartbeat_at)
		VALUES (true, $1, $2, now(), now())
		ON CONFLICT (id) DO UPDATE
		SET instance_id = $1,
		    grpc_address = $2,
		    acquired_at = now(),
		    heartbeat_at = now()
		WHERE cluster_leader.heartbeat_at < now() - $3::interval
		   OR cluster_leader.instance_id = $1
	`, le.instanceID, le.config.GRPCAddress, le.config.LeaseTimeout.String())
	if err != nil {
		return false, fmt.Errorf("failed to claim leadership: %w", err)
	}

	claimed := result.RowsAffected() > 0
	if claimed {
		wasLeader := le.isLeader.Swap(true)
		if !wasLeader {
			le.notifyBecomeLeader()
			le.broadcastLeaderChange(ctx)
		}
	}

	return claimed, nil
}

// Heartbeat updates the leader's heartbeat timestamp to maintain leadership.
// Returns true if the heartbeat was successful, false if leadership was lost.
func (le *LeaderElection) Heartbeat(ctx context.Context) (bool, error) {
	if !le.isLeader.Load() {
		return false, nil
	}

	result, err := le.pool.Exec(ctx, `
		UPDATE cluster_leader
		SET heartbeat_at = now()
		WHERE instance_id = $1
	`, le.instanceID)
	if err != nil {
		return false, fmt.Errorf("failed to heartbeat: %w", err)
	}

	if result.RowsAffected() == 0 {
		// We lost leadership
		wasLeader := le.isLeader.Swap(false)
		if wasLeader {
			logger.Warn("Lost leadership (heartbeat failed)", "instanceID", le.instanceID)
			le.notifyLoseLeadership()
		}
		return false, nil
	}

	return true, nil
}

// Release voluntarily releases leadership.
func (le *LeaderElection) Release(ctx context.Context) error {
	if !le.isLeader.Load() {
		return nil
	}

	_, err := le.pool.Exec(ctx, `
		DELETE FROM cluster_leader
		WHERE instance_id = $1
	`, le.instanceID)
	if err != nil {
		return fmt.Errorf("failed to release leadership: %w", err)
	}

	wasLeader := le.isLeader.Swap(false)
	if wasLeader {
		logger.Info("Released leadership", "instanceID", le.instanceID)
		le.notifyLoseLeadership()
		le.broadcastLeaderChange(ctx)
	}

	return nil
}

// IsLeader returns true if this instance is currently the leader.
func (le *LeaderElection) IsLeader() bool {
	return le.isLeader.Load()
}

// GetLeader returns information about the current leader.
// Returns nil if there is no leader.
func (le *LeaderElection) GetLeader(ctx context.Context) (*LeaderInfo, error) {
	var info LeaderInfo
	err := le.pool.QueryRow(ctx, `
		SELECT instance_id, grpc_address, acquired_at, heartbeat_at
		FROM cluster_leader
		WHERE id = true
	`).Scan(&info.InstanceID, &info.GRPCAddress, &info.AcquiredAt, &info.HeartbeatAt)

	if err == pgx.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("failed to get leader: %w", err)
	}

	return &info, nil
}

// OnBecomeLeader registers a callback to be called when this instance becomes leader.
func (le *LeaderElection) OnBecomeLeader(fn func()) {
	le.mu.Lock()
	defer le.mu.Unlock()
	le.onBecomeLeader = append(le.onBecomeLeader, fn)
}

// OnLoseLeadership registers a callback to be called when this instance loses leadership.
func (le *LeaderElection) OnLoseLeadership(fn func()) {
	le.mu.Lock()
	defer le.mu.Unlock()
	le.onLoseLeadership = append(le.onLoseLeadership, fn)
}

// OnLeaderChange registers a callback to be called when the leader changes.
// The callback receives the new leader info (nil if no leader).
func (le *LeaderElection) OnLeaderChange(fn func(leader *LeaderInfo)) {
	le.mu.Lock()
	defer le.mu.Unlock()
	le.onLeaderChange = append(le.onLeaderChange, fn)
}

// notifyBecomeLeader calls all registered OnBecomeLeader callbacks.
func (le *LeaderElection) notifyBecomeLeader() {
	le.mu.RLock()
	callbacks := make([]func(), len(le.onBecomeLeader))
	copy(callbacks, le.onBecomeLeader)
	le.mu.RUnlock()

	for _, fn := range callbacks {
		fn()
	}
}

// notifyLoseLeadership calls all registered OnLoseLeadership callbacks.
func (le *LeaderElection) notifyLoseLeadership() {
	le.mu.RLock()
	callbacks := make([]func(), len(le.onLoseLeadership))
	copy(callbacks, le.onLoseLeadership)
	le.mu.RUnlock()

	for _, fn := range callbacks {
		fn()
	}
}

// notifyLeaderChange calls all registered OnLeaderChange callbacks.
func (le *LeaderElection) notifyLeaderChange(leader *LeaderInfo) {
	le.mu.RLock()
	callbacks := make([]func(*LeaderInfo), len(le.onLeaderChange))
	copy(callbacks, le.onLeaderChange)
	le.mu.RUnlock()

	for _, fn := range callbacks {
		fn(leader)
	}
}

// broadcastLeaderChange sends a NOTIFY to inform other instances of a leadership change.
func (le *LeaderElection) broadcastLeaderChange(ctx context.Context) {
	if le.notifier == nil {
		return
	}
	if err := le.notifier.Broadcast(ctx, "leader_change", le.instanceID); err != nil {
		logger.Warn("Failed to broadcast leader change", "error", err)
	}
}

// heartbeatWorker runs in the background to maintain leadership via heartbeats.
// If this instance is not the leader, it periodically attempts to claim leadership.
func (le *LeaderElection) heartbeatWorker(ctx context.Context) {
	defer le.wg.Done()

	ticker := time.NewTicker(le.config.HeartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if le.isLeader.Load() {
				// We are leader, send heartbeat
				success, err := le.Heartbeat(ctx)
				if err != nil {
					logger.Error("Heartbeat error", "error", err)
				}
				if !success {
					// Lost leadership, try to reclaim
					logger.Info("Attempting to reclaim leadership", "instanceID", le.instanceID)
					_, _ = le.TryClaim(ctx)
				}
			} else {
				// We are not leader, try to claim if lease expired
				claimed, err := le.TryClaim(ctx)
				if err != nil {
					logger.Debug("Failed to claim leadership", "error", err)
				} else if claimed {
					logger.Info("Claimed leadership", "instanceID", le.instanceID)
				}
			}
		}
	}
}

// leaderChangeListener listens for leader_change notifications via the Notifier.
// On each wake-up it re-reads the current leader from the backend and fans the
// change out to registered callbacks. Blocks until ctx is cancelled.
func (le *LeaderElection) leaderChangeListener(ctx context.Context) {
	defer le.wg.Done()

	if le.notifier == nil {
		return
	}

	onWake := func(payload string) {
		logger.Debug("Received leader_change notification", "payload", payload)
		leader, err := le.GetLeader(ctx)
		if err != nil {
			if ctx.Err() == nil {
				logger.Warn("Failed to get leader after change notification", "error", err)
			}
			return
		}
		le.notifyLeaderChange(leader)
	}

	if err := le.notifier.Listen(ctx, "leader_change", onWake); err != nil {
		logger.Warn("Leader change listener exited", "error", err)
	}
}
