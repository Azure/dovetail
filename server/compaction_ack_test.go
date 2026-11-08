// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"crypto/rand"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"
)

// TestCompactionAckerStartupEpoch verifies that each acker gets a distinct,
// positive startup epoch.
func TestCompactionAckerStartupEpoch(t *testing.T) {
	t.Parallel()

	a1 := newCompactionAcker(nil, nil, "instance-1")
	assert.Positive(t, a1.startupEpoch, "startup epoch should be positive (UnixNano)")

	time.Sleep(time.Millisecond) // Ensure a different timestamp.

	a2 := newCompactionAcker(nil, nil, "instance-2")
	assert.Positive(t, a2.startupEpoch)
	assert.NotEqual(t, a1.startupEpoch, a2.startupEpoch,
		"different ackers should have different startup epochs")
}

// TestCompactionAckerAckNotifyChannel verifies the ack wake-up channel is
// buffered (size 1) and that signals coalesce without blocking.
func TestCompactionAckerAckNotifyChannel(t *testing.T) {
	t.Parallel()

	a := newCompactionAcker(nil, nil, "test-instance")
	require.NotNil(t, a.ackNotifyCh)
	assert.Equal(t, 1, cap(a.ackNotifyCh))

	a.signalAck()
	a.signalAck() // Coalesced: must not block.
	require.Len(t, a.ackNotifyCh, 1)
	<-a.ackNotifyCh
}

// TestCompactionAckerListenerSignalsOnlyAcks verifies that only "ack:"
// payloads on the shared channel wake compaction-ack waiters.
func TestCompactionAckerListenerSignalsOnlyAcks(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		payload string
		want    int
	}{
		{name: "peer ack", payload: "ack:peer", want: 1},
		{name: "own ack", payload: "ack:test-instance", want: 1},
		{name: "legacy pattern change", payload: "peer", want: 0},
		{name: "empty poll wake", payload: "", want: 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			a := newCompactionAcker(nil, nil, "test-instance")
			a.SetNotifier(payloadNotifier{payload: tt.payload})
			a.ctx = t.Context()
			a.listenForAcks()
			assert.Len(t, a.ackNotifyCh, tt.want)
		})
	}
}

// payloadNotifier delivers one wake-up with a fixed payload, then returns.
type payloadNotifier struct {
	Notifier
	payload string
}

func (n payloadNotifier) Listen(_ context.Context, channel string, wake func(string)) error {
	if channel == ackNotifyChannel {
		wake(n.payload)
	}
	return nil
}

// TestCheckPeerCompactionAcks_NoPool verifies that checkPeerCompactionAcks
// returns true (all acked) when no pool is available (test/standalone mode).
func TestCheckPeerCompactionAcks_NoPool(t *testing.T) {
	t.Parallel()

	a := newCompactionAcker(nil, nil, "test-instance")
	allAcked, err := a.checkPeerCompactionAcks(t.Context(), 100)
	require.NoError(t, err)
	assert.True(t, allAcked, "no pool means no peers — should report all acked")
}

// TestCompactionAckerIsLivePeer verifies the live-peer predicate: another
// instance whose heartbeat is younger than the TTL.
func TestCompactionAckerIsLivePeer(t *testing.T) {
	t.Parallel()

	now := time.Now().UnixNano()
	tests := []struct {
		name       string
		instanceID string
		age        time.Duration
		want       bool
	}{
		{name: "fresh peer", instanceID: "peer", age: time.Second, want: true},
		{name: "just below ttl", instanceID: "peer", age: time.Minute - time.Nanosecond, want: true},
		{name: "at ttl", instanceID: "peer", age: time.Minute, want: false},
		{name: "stale peer", instanceID: "peer", age: time.Hour, want: false},
		{name: "self", instanceID: "self", age: 0, want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			a := newCompactionAcker(nil, nil, "self")
			a.ttl = time.Minute
			assert.Equal(t, tt.want, a.isLivePeer(tt.instanceID, now-int64(tt.age), now))
		})
	}
}

// TestWaitForPeerCompactionAck_NilStore verifies that WaitForPeerCompactionAck
// returns immediately when the acker has no store (test/standalone mode).
func TestWaitForPeerCompactionAck_NilStore(t *testing.T) {
	t.Parallel()

	a := newCompactionAcker(nil, nil, "test-instance")
	start := time.Now()
	require.NoError(t, a.WaitForPeerCompactionAck(t.Context(), 100, 5*time.Second))
	assert.Less(t, time.Since(start), 100*time.Millisecond, "store=nil should return immediately")
}

// TestWaitForPeerCompactionAck_NoPeers verifies that WaitForPeerCompactionAck
// returns immediately when there are no peers to check (no pool).
func TestWaitForPeerCompactionAck_NoPeers(t *testing.T) {
	t.Parallel()

	a := newCompactionAcker(&Store{}, nil, "test-instance")
	start := time.Now()
	require.NoError(t, a.WaitForPeerCompactionAck(t.Context(), 100, 5*time.Second))
	assert.Less(t, time.Since(start), 100*time.Millisecond, "no peers should return immediately")
}

// TestWaitForPeerCompactionAck_CancelledContext verifies that the peer check
// runs before the context is consulted: with no peers, even a cancelled
// context reports success.
func TestWaitForPeerCompactionAck_CancelledContext(t *testing.T) {
	t.Parallel()

	a := newCompactionAcker(&Store{}, nil, "test-instance")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	start := time.Now()
	require.NoError(t, a.WaitForPeerCompactionAck(ctx, 100, 5*time.Second))
	assert.Less(t, time.Since(start), 100*time.Millisecond)
}

// TestSetCompactedRevision_WaitsForPeers verifies that SetCompactedRevision
// applies the revision and waits on the acker (which returns immediately
// without a pool).
func TestSetCompactedRevision_WaitsForPeers(t *testing.T) {
	t.Parallel()

	s := &Store{
		setCompactedRevisionFn: func(context.Context, int64) error { return nil },
	}
	s.compactionAcker = newCompactionAcker(s, nil, "test-instance")
	require.NoError(t, s.SetCompactedRevision(t.Context(), 50))
	assert.Equal(t, int64(50), s.CompactedRevision())
}

// TestCompactionAckerHeartbeatsWithoutWatches verifies that a started acker
// refreshes its watch_registry_ack row every heartbeat interval on its own,
// with no watches or pattern activity, publishing its compacted revision.
func TestCompactionAckerHeartbeatsWithoutWatches(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var commits atomic.Int64
		b := &compactionAckBackend{commit: func() error { commits.Add(1); return nil }}
		s := &Store{backend: b}
		s.compactedRevision.Store(7)
		a := newCompactionAcker(s, nil, "instance")
		a.heartbeatInterval = 10 * time.Second
		a.cleanupInterval = time.Hour
		require.NoError(t, a.Start(t.Context()))
		require.Equal(t, int64(1), commits.Load(), "Start acknowledges before returning")

		time.Sleep(35 * time.Second)
		synctest.Wait()
		require.Equal(t, int64(4), commits.Load(), "one heartbeat per interval")

		require.NoError(t, a.Stop())
		time.Sleep(time.Minute)
		synctest.Wait()
		require.Equal(t, int64(4), commits.Load(), "no heartbeats after Stop")
		require.Equal(t, []int64{7, 7, 7, 7}, b.markers)
		require.Equal(t, []int64{0, 0, 0, 0}, b.versions, "legacy acked_version stays zero")
	})
}

// sqlAckBackend backs a Store with a non-fenced test backend whose
// transactions write watch_registry_ack directly through a pool.
type sqlAckBackend struct {
	backend.Backend
	pool *pgxpool.Pool
}

func (b *sqlAckBackend) Begin(context.Context) (backend.Txn, error) {
	return &sqlAckTxn{pool: b.pool}, nil
}

type sqlAckTxn struct {
	backend.Txn
	pool *pgxpool.Pool
}

func (t *sqlAckTxn) UpdateWatchRegistryAck(ctx context.Context, instanceID string, version, startupEpoch, compacted int64) error {
	_, err := t.pool.Exec(ctx, `
		INSERT INTO watch_registry_ack (instance_id, acked_version, startup_epoch, heartbeat_at, compacted_revision)
		VALUES ($1, $2, $3, now(), $4)
		ON CONFLICT (instance_id)
		DO UPDATE SET acked_version = GREATEST(watch_registry_ack.acked_version, $2),
		              startup_epoch = $3,
		              heartbeat_at = now(),
		              compacted_revision = GREATEST(watch_registry_ack.compacted_revision, $4)
	`, instanceID, version, startupEpoch, compacted)
	return err
}

func (t *sqlAckTxn) CleanupStaleWatchRegistryAcks(ctx context.Context, olderThan time.Time) (int64, error) {
	tag, err := t.pool.Exec(ctx, `DELETE FROM watch_registry_ack WHERE heartbeat_at < $1`, olderThan)
	return tag.RowsAffected(), err
}

func (t *sqlAckTxn) Commit(context.Context) error { return nil }
func (t *sqlAckTxn) Rollback() error              { return nil }

// ackTestPool returns a pool on an isolated schema holding a
// watch_registry_ack table.
func ackTestPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	dsn := os.Getenv("DOVETAIL_TEST_DSN")
	if testing.Short() || dsn == "" {
		t.Skip("requires explicit isolated DOVETAIL_TEST_DSN; skipped in short mode")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cfg, err := pgxpool.ParseConfig(dsn)
	require.NoError(t, err)
	schema := pgx.Identifier{"compaction_ack_" + rand.Text()}.Sanitize()
	cfg.MaxConns = 8
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	_, err = pool.Exec(ctx, "CREATE SCHEMA "+schema)
	require.NoError(t, err)
	t.Cleanup(func() {
		cleanup, done := context.WithTimeout(context.Background(), 5*time.Second)
		defer done()
		_, err := pool.Exec(cleanup, "DROP SCHEMA "+schema+" CASCADE")
		assert.NoError(t, err)
	})
	_, err = pool.Exec(ctx, `CREATE TABLE watch_registry_ack (
		instance_id TEXT PRIMARY KEY,
		acked_version BIGINT NOT NULL DEFAULT 0,
		startup_epoch BIGINT NOT NULL DEFAULT 0,
		heartbeat_at TIMESTAMPTZ NOT NULL DEFAULT now(),
		compacted_revision BIGINT NOT NULL DEFAULT 0)`)
	require.NoError(t, err)
	return pool
}

// TestCompactionAckerPeerLivenessFromHeartbeat verifies against PostgreSQL
// that a peer with no watches stays a live peer well past the TTL because its
// acker heartbeats on its own, that a peer which stops heartbeating expires
// after the TTL, and that a stopped peer removes its row.
func TestCompactionAckerPeerLivenessFromHeartbeat(t *testing.T) {
	pool := ackTestPool(t)
	ctx := t.Context()
	const ttl = 400 * time.Millisecond

	newAcker := func(id string) *compactionAcker {
		s := &Store{backend: &sqlAckBackend{pool: pool}}
		a := newCompactionAcker(s, pool, id)
		a.SetNotifier(NewPollNotifier(time.Hour)) // Poll-mode ack watcher, no LISTEN.
		a.pollAckInterval = 50 * time.Millisecond
		a.heartbeatInterval = 50 * time.Millisecond
		a.cleanupInterval = time.Hour
		a.ttl = ttl
		return a
	}
	checker := newAcker("checker")

	live := newAcker("live-peer")
	require.NoError(t, live.Start(ctx))
	stopped := false
	defer func() {
		if !stopped {
			assert.NoError(t, live.Stop())
		}
	}()

	// A peer that acknowledged once and then stopped heartbeating.
	silent := newAcker("silent-peer")
	require.NoError(t, silent.heartbeat(ctx))

	// While the silent peer is fresh, both peers are live and neither has
	// acknowledged revision 1.
	acked, err := checker.checkPeerCompactionAcks(ctx, 1)
	require.NoError(t, err)
	require.False(t, acked)

	// Well past the TTL, the heartbeating peer (which has no watches) is still
	// live, and still pending; the silent peer no longer counts.
	time.Sleep(3 * ttl)
	var liveAge, silentAge time.Duration
	require.NoError(t, pool.QueryRow(ctx, `SELECT
		(SELECT now() - heartbeat_at FROM watch_registry_ack WHERE instance_id = 'live-peer'),
		(SELECT now() - heartbeat_at FROM watch_registry_ack WHERE instance_id = 'silent-peer')`).Scan(&liveAge, &silentAge))
	require.Less(t, liveAge, ttl, "heartbeat keeps the peer live")
	require.GreaterOrEqual(t, silentAge, ttl)
	acked, err = checker.checkPeerCompactionAcks(ctx, 1)
	require.NoError(t, err)
	require.False(t, acked, "a heartbeating peer without watches must still be waited for")

	// Once the live peer applies the revision, its acknowledgement satisfies
	// the waiter; the expired silent peer is ignored.
	live.store.compactedRevision.Store(1)
	live.requestCompactionAck() // No revision observer: the next heartbeat publishes it.
	require.NoError(t, checker.WaitForPeerCompactionAck(ctx, 1, 5*time.Second))

	// Revision 2 stays pending while the live peer is up, and times out.
	err = checker.WaitForPeerCompactionAck(ctx, 2, 150*time.Millisecond)
	require.ErrorIs(t, err, context.DeadlineExceeded)

	// Stopping removes the row, so the peer no longer holds up compaction.
	require.NoError(t, live.Stop())
	stopped = true
	var rows int
	require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM watch_registry_ack WHERE instance_id = 'live-peer'`).Scan(&rows))
	require.Zero(t, rows)
	require.NoError(t, checker.WaitForPeerCompactionAck(ctx, 2, 5*time.Second))

	// Stale-row cleanup removes the silent peer's expired row.
	checker.ctx = ctx
	checker.cleanupStaleAcks()
	require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM watch_registry_ack WHERE instance_id = 'silent-peer'`).Scan(&rows))
	require.Zero(t, rows)
}

// TestCompactionAckerPollWatcherSignalsAckChanges verifies that, without
// LISTEN/NOTIFY, the poll-mode watcher wakes waiters when any instance's
// acknowledged compacted revision changes.
func TestCompactionAckerPollWatcherSignalsAckChanges(t *testing.T) {
	pool := ackTestPool(t)
	ctx := t.Context()
	a := newCompactionAcker(nil, pool, "watcher")
	a.pollAckInterval = 20 * time.Millisecond
	var stop context.CancelFunc
	a.ctx, stop = context.WithCancel(ctx)
	var wg sync.WaitGroup
	wg.Go(a.pollAckWatcher)
	defer func() { stop(); wg.Wait() }()

	_, err := pool.Exec(ctx, `INSERT INTO watch_registry_ack (instance_id, compacted_revision) VALUES ('peer', 5)`)
	require.NoError(t, err)
	select {
	case <-a.ackNotifyCh:
	case <-time.After(5 * time.Second):
		t.Fatal("poll watcher did not signal an acknowledgement change")
	}
}
