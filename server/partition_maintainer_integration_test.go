// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/backend/postgres"
	"github.com/Azure/dovetail/pkg/snapshot"
	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
	"github.com/Azure/dovetail/proto/etcd/mvccpb"
)

// rangeLayoutDatabase creates a disposable database and opens a backend on
// it, skipping unless it gets the range-partitioned kv_events layout. Before
// fencing is bootstrapped, prepare (if not nil) runs on the new schema.
func rangeLayoutDatabase(t *testing.T, prepare func(context.Context, *pgx.Conn)) *postgres.Backend {
	t.Helper()
	if testing.Short() {
		t.Skip("requires disposable PostgreSQL")
	}
	dsn := os.Getenv("DOVETAIL_REVISION_TEST_DSN")
	if dsn == "" {
		t.Skip("set DOVETAIL_REVISION_TEST_DSN")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	admin, err := pgx.Connect(ctx, dsn)
	require.NoError(t, err)
	name := "partitions_" + uuid.NewString()
	_, err = admin.Exec(ctx, "CREATE DATABASE "+pgx.Identifier{name}.Sanitize())
	require.NoError(t, err)
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, err := admin.Exec(cleanup, "DROP DATABASE "+pgx.Identifier{name}.Sanitize()+" WITH (FORCE)")
		require.NoError(t, err)
		require.NoError(t, admin.Close(cleanup))
	})
	u, err := url.Parse(dsn)
	require.NoError(t, err)
	u.Path = "/" + name
	be, err := postgres.NewBackend(u.String(), postgres.PoolConfig{WriteMaxConns: 6, ReadMaxConns: 6, LeasePoolMaxConns: 2})
	require.NoError(t, err)
	if !be.KVEventsRangePartitioned() {
		require.NoError(t, be.Close())
		t.Skip("the range layout needs a new database on PostgreSQL 16 or later")
	}
	if prepare != nil {
		conn, err := pgx.Connect(ctx, u.String())
		require.NoError(t, err)
		prepare(ctx, conn)
		require.NoError(t, conn.Close(ctx))
	}
	manager, err := postgres.NewRevisionCoordinator(ctx, be.GetControlPool(), backend.RevisionExecutionLimits{MaxStatements: 21, StatementTimeout: 30 * time.Second, IdleTimeout: 30 * time.Second})
	require.NoError(t, err)
	_, err = manager.BootstrapRevisionFencing(ctx, true)
	require.NoError(t, err)
	require.NoError(t, be.RefreshRevisionFencingConnections(true))
	return be
}

// TestPartitionMaintainerHorizonStall holds the maintainer back until writes
// reach the horizon, and checks that reservations then block, rather than
// inserts failing for want of a partition, and that writes resume in the
// same term once the maintainer catches up.
func TestPartitionMaintainerHorizonStall(t *testing.T) {
	var horizon int64
	be := rangeLayoutDatabase(t, func(ctx context.Context, conn *pgx.Conn) {
		require.NoError(t, conn.QueryRow(ctx, `SELECT horizon FROM kv_events_partition_state`).Scan(&horizon))
		// Start the revisions 200 below the horizon.
		_, err := conn.Exec(ctx, `SELECT setval('revision_seq', $1)`, horizon-200)
		require.NoError(t, err)
	})
	ctx, cancel := context.WithTimeout(t.Context(), 120*time.Second)
	defer cancel()

	s, err := NewServer(&Options{Backend: be, ListenAddress: "127.0.0.1:0", NotifyMode: "poll", CompactionInterval: -1,
		MaxRequestBytes: 1572864, WatchSendWorkers: -1, SequenceBumpSize: 20,
		LeaderElection: &LeaderElectionConfig{GRPCAddress: "127.0.0.1:0"}})
	require.NoError(t, err)
	store := s.store.(*Store)
	hold := make(chan struct{})
	store.partitions.hold.Store(&hold)
	store.partitions.minWidth, store.partitions.lead = 100, 50
	defer func() {
		require.NoError(t, s.Close())
		require.NoError(t, be.Close())
	}()
	require.NoError(t, s.Open(ctx))
	conn, err := grpc.NewClient(s.ListenAddress(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()
	kv := etcdserverpb.NewKVClient(conn)
	before, err := s.revisionController.Capture()
	require.NoError(t, err)

	// Write until a put cannot get a revision.
	var last int64
	for i := 0; ; i++ {
		require.Less(t, i, 400, "writes never reached the horizon")
		putCtx, putCancel := context.WithTimeout(ctx, 2*time.Second)
		resp, err := kv.Put(putCtx, &etcdserverpb.PutRequest{Key: fmt.Appendf(nil, "stall/%03d", i), Value: []byte("v")})
		putCancel()
		if err != nil {
			require.Equal(t, codes.DeadlineExceeded, status.Code(err), "a put at the horizon must wait, not fail: %v", err)
			if store.partitions.stalls.Load() > 0 {
				break
			}
			continue // slow for another reason (a loaded host): not the horizon yet
		}
		last = max(last, resp.Header.Revision)
	}
	require.Less(t, last, horizon, "no revision at or past the horizon")
	// An extension is refused whole, and grows to fencedRevisionMaxBlockFactor
	// blocks, so writes stop within one such extension of the horizon.
	require.Greater(t, last, horizon-1-fencedRevisionMaxBlockFactor*20, "writes stopped well before the horizon")
	require.Positive(t, store.partitions.stalls.Load(), "the horizon refused a reservation")
	st, err := be.KVEventsPartitionStatus(ctx)
	require.NoError(t, err)
	require.Equal(t, horizon, st.Horizon)
	require.Less(t, st.ReservedThrough, horizon)

	// A put issued during the stall waits, then completes in the same term.
	done := make(chan error, 1)
	go func() {
		_, err := kv.Put(ctx, &etcdserverpb.PutRequest{Key: []byte("stall/blocked"), Value: []byte("v")})
		done <- err
	}()
	select {
	case err := <-done:
		t.Fatalf("put completed during the stall: %v", err)
	case <-time.After(time.Second):
	}
	store.partitions.hold.Store(nil)
	close(hold)
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(30 * time.Second):
		t.Fatal("put did not resume once the maintainer caught up")
	}
	n := 0
	for ; last <= horizon+50; n++ {
		require.Less(t, n, 1000, "writes did not pass the old horizon")
		resp, err := kv.Put(ctx, &etcdserverpb.PutRequest{Key: fmt.Appendf(nil, "after/%03d", n), Value: []byte("v")})
		require.NoError(t, err)
		last = resp.Header.Revision
	}
	var table string
	require.NoError(t, be.GetPool().QueryRow(ctx, `SELECT tableoid::regclass::text FROM kv_events WHERE revision = $1`, last).Scan(&table))
	require.NotEqual(t, "kv_events_retained", table)
	after, err := s.revisionController.Capture()
	require.NoError(t, err)
	require.Equal(t, before.Token, after.Token, "the stall must not retire the term")
	resp, err := kv.Range(ctx, &etcdserverpb.RangeRequest{Key: fmt.Appendf(nil, "after/%03d", n-1)})
	require.NoError(t, err)
	require.Len(t, resp.Kvs, 1)
	require.Equal(t, last, resp.Kvs[0].ModRevision)
	st, err = be.KVEventsPartitionStatus(ctx)
	require.NoError(t, err)
	require.Greater(t, st.Horizon, last)
	require.Positive(t, store.partitions.created.Load())
	require.Zero(t, store.partitions.failures.Load())
}

// TestPartitionMaintainerKeepsLead checks that an unhindered maintainer
// creates partitions ahead of writes that approach the horizon, so that no
// reservation is ever refused.
func TestPartitionMaintainerKeepsLead(t *testing.T) {
	var horizon int64
	be := rangeLayoutDatabase(t, func(ctx context.Context, conn *pgx.Conn) {
		require.NoError(t, conn.QueryRow(ctx, `SELECT horizon FROM kv_events_partition_state`).Scan(&horizon))
		_, err := conn.Exec(ctx, `SELECT setval('revision_seq', $1)`, horizon-100)
		require.NoError(t, err)
	})
	ctx, cancel := context.WithTimeout(t.Context(), 120*time.Second)
	defer cancel()
	s, err := NewServer(&Options{Backend: be, ListenAddress: "127.0.0.1:0", NotifyMode: "poll", CompactionInterval: -1,
		MaxRequestBytes: 1572864, WatchSendWorkers: -1, SequenceBumpSize: 20,
		LeaderElection: &LeaderElectionConfig{GRPCAddress: "127.0.0.1:0"}})
	require.NoError(t, err)
	store := s.store.(*Store)
	store.partitions.minWidth, store.partitions.lead = 100, 300
	defer func() {
		require.NoError(t, s.Close())
		require.NoError(t, be.Close())
	}()
	require.NoError(t, s.Open(ctx))
	conn, err := grpc.NewClient(s.ListenAddress(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()
	kv := etcdserverpb.NewKVClient(conn)
	// The lead is wider than the room left, so the maintainer extends the
	// horizon before any write needs it.
	require.Eventually(t, func() bool {
		st, err := be.KVEventsPartitionStatus(ctx)
		return err == nil && st.Horizon-1-st.ReservedThrough >= 300
	}, 10*time.Second, 10*time.Millisecond)
	var last int64
	for i := range 400 {
		resp, err := kv.Put(ctx, &etcdserverpb.PutRequest{Key: fmt.Appendf(nil, "lead/%03d", i%20), Value: []byte("v")})
		require.NoError(t, err)
		last = resp.Header.Revision
	}
	require.Greater(t, last, horizon)
	st, err := be.KVEventsPartitionStatus(ctx)
	require.NoError(t, err)
	require.Greater(t, st.Horizon, last)
	require.Positive(t, store.partitions.created.Load())
	require.Zero(t, store.partitions.failures.Load())
	require.Positive(t, store.partitions.live.Load())
	// The status the plan reads counts as filled the leaves at or below the
	// reservations, whatever is ahead (a wide leaf may hold the whole lead).
	require.Eventually(t, func() bool {
		st, err := be.KVEventsPartitionStatus(ctx)
		if err != nil {
			return false
		}
		var filled int
		if err := be.GetPool().QueryRow(ctx, `SELECT count(*) FROM kv_events_partition_log l
			JOIN pg_inherits i ON i.inhrelid = to_regclass(l.name) AND i.inhparent = 'kv_events_live'::regclass
			WHERE l.lo <= $1`, st.ReservedThrough).Scan(&filled); err != nil {
			return false
		}
		return filled == st.FilledPartitions && st.FilledPartitions <= st.LivePartitions
	}, 10*time.Second, 20*time.Millisecond, "filled partitions are those at or below the reservations")
	// Every event with a previous value names its revision, so that the
	// lookup of the previous value reads one tier-0 partition.
	var named, wrong int
	require.NoError(t, be.GetPool().QueryRow(ctx, `SELECT count(*), count(*) FILTER (WHERE p.revision IS DISTINCT FROM e.prev_revision)
		FROM kv_events e LEFT JOIN kv_events p ON p.event_id = e.prev_event_id WHERE e.prev_event_id <> 0`).Scan(&named, &wrong))
	require.Positive(t, named)
	require.Zero(t, wrong, "prev_revision is the previous event's revision")
	require.False(t, errors.Is(ctx.Err(), context.DeadlineExceeded))
}

// TestPartitionMaintainerLongStall holds the maintainer for longer than the
// 30s idle-in-transaction timeout of a write's preparation while several
// writers keep trying. No writer may sit in an open transaction meanwhile
// (that killed a session and retired the term), and all writes complete in
// the same term once the maintainer is released.
func TestPartitionMaintainerLongStall(t *testing.T) {
	if testing.Short() {
		t.Skip("takes 40s")
	}
	var horizon int64
	be := rangeLayoutDatabase(t, func(ctx context.Context, conn *pgx.Conn) {
		require.NoError(t, conn.QueryRow(ctx, `SELECT horizon FROM kv_events_partition_state`).Scan(&horizon))
		_, err := conn.Exec(ctx, `SELECT setval('revision_seq', $1)`, horizon-100)
		require.NoError(t, err)
	})
	ctx, cancel := context.WithTimeout(t.Context(), 180*time.Second)
	defer cancel()
	s, err := NewServer(&Options{Backend: be, ListenAddress: "127.0.0.1:0", NotifyMode: "poll", CompactionInterval: -1,
		MaxRequestBytes: 1572864, WatchSendWorkers: -1, SequenceBumpSize: 20,
		LeaderElection: &LeaderElectionConfig{GRPCAddress: "127.0.0.1:0"}})
	require.NoError(t, err)
	store := s.store.(*Store)
	hold := make(chan struct{})
	store.partitions.hold.Store(&hold)
	store.partitions.minWidth, store.partitions.lead = 100, 50
	defer func() {
		require.NoError(t, s.Close())
		require.NoError(t, be.Close())
	}()
	require.NoError(t, s.Open(ctx))
	conn, err := grpc.NewClient(s.ListenAddress(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()
	kv := etcdserverpb.NewKVClient(conn)
	before, err := s.revisionController.Capture()
	require.NoError(t, err)

	const writers = 6
	done := make(chan error, writers)
	for w := range writers {
		go func() {
			// A write that waits too long fails with a deadline or as
			// unavailable, as on etcd without a quorum; retry those.
			var err error
			for i := 0; i < 40 && ctx.Err() == nil; {
				_, err = kv.Put(ctx, &etcdserverpb.PutRequest{Key: fmt.Appendf(nil, "long/%d/%02d", w, i), Value: []byte("v")})
				if code := status.Code(err); err != nil && code != codes.DeadlineExceeded && code != codes.Unavailable {
					break
				}
				if err == nil {
					i++
				}
			}
			done <- err
		}()
	}
	require.Eventually(t, func() bool { return store.partitions.stalls.Load() > 0 }, 30*time.Second, 50*time.Millisecond, "writes reach the horizon")
	idleInTx := func() int {
		var n int
		require.NoError(t, be.GetPool().QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND state = 'idle in transaction' AND now() - state_change > interval '2 seconds'`).Scan(&n))
		return n
	}
	deadline := time.Now().Add(40 * time.Second)
	for time.Now().Before(deadline) {
		require.Zero(t, idleInTx(), "no writer waits for partitions in an open transaction")
		h, err := s.revisionController.Capture()
		require.NoError(t, err, "the term survives the stall")
		require.Equal(t, before.Token, h.Token)
		time.Sleep(time.Second)
	}
	store.partitions.hold.Store(nil)
	close(hold)
	for range writers {
		select {
		case err := <-done:
			require.NoError(t, err, "a write during the stall")
		case <-time.After(60 * time.Second):
			t.Fatal("writes did not resume")
		}
	}
	after, err := s.revisionController.Capture()
	require.NoError(t, err)
	require.Equal(t, before.Token, after.Token, "the stall must not retire the term")
}

// TestPartitionRestoreAboveHorizon restores a snapshot whose revisions lie
// far above the initial horizon into a range-layout database, then serves
// its keys and writes above them.
func TestPartitionRestoreAboveHorizon(t *testing.T) {
	be := rangeLayoutDatabase(t, nil)
	ctx, cancel := context.WithTimeout(t.Context(), 120*time.Second)
	defer cancel()
	const base = int64(50_000_000_000)
	path := t.TempDir() + "/snapshot.db"
	w, err := snapshot.NewWriter(path)
	require.NoError(t, err)
	revs := []int64{base, base + 1, base + 3<<31} // spans more than one maximum width
	for i, rev := range revs {
		key := fmt.Appendf(nil, "restored/%d", i)
		require.NoError(t, w.WriteKey(rev, &mvccpb.KeyValue{Key: key, Value: []byte("v"), CreateRevision: rev, ModRevision: rev, Version: 1}, false))
	}
	require.NoError(t, w.Commit())
	require.NoError(t, w.Close())
	require.NoError(t, snapshot.NewRestorer(be.GetPool(), snapshot.RestoreOptions{Force: true, ConfirmOffline: true}).Restore(ctx, path))
	var widest, beyondMax int64
	require.NoError(t, be.GetPool().QueryRow(ctx, `SELECT max(hi - lo), count(*) FILTER (WHERE hi - lo > 2147483648 AND lo >= $1)
		FROM kv_events_partition_log`, base).Scan(&widest, &beyondMax))
	require.Zero(t, beyondMax, "leaves for restored revisions are at most 2^31 wide")

	s, err := NewServer(&Options{Backend: be, ListenAddress: "127.0.0.1:0", NotifyMode: "poll", CompactionInterval: -1,
		MaxRequestBytes: 1572864, WatchSendWorkers: -1, LeaderElection: &LeaderElectionConfig{GRPCAddress: "127.0.0.1:0"}})
	require.NoError(t, err)
	defer func() {
		require.NoError(t, s.Close())
		require.NoError(t, be.Close())
	}()
	require.NoError(t, s.Open(ctx))
	conn, err := grpc.NewClient(s.ListenAddress(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()
	kv := etcdserverpb.NewKVClient(conn)
	resp, err := kv.Range(ctx, &etcdserverpb.RangeRequest{Key: []byte("restored/"), RangeEnd: []byte("restored0")})
	require.NoError(t, err)
	require.Len(t, resp.Kvs, len(revs))
	put, err := kv.Put(ctx, &etcdserverpb.PutRequest{Key: []byte("after-restore"), Value: []byte("v")})
	require.NoError(t, err)
	require.Greater(t, put.Header.Revision, revs[len(revs)-1])
}
