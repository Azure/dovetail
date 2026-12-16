// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/Azure/dovetail/backend/postgres"
	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
)

// retirementCluster is one or more servers on a range-layout database whose
// lowest leaf is the last initial one (the empty ones below it are dropped)
// and whose revisions start 200 below the horizon, so that the lowest leaf
// holds data and the maintainer's narrow leaves fill and retire within a
// test.
type retirementCluster struct {
	t       *testing.T
	be      []*postgres.Backend
	servers []*Server
	dsn     string
	// values is the model: each key's current value ("" when deleted).
	values map[string]string
}

func newRetirementCluster(t *testing.T) *retirementCluster {
	t.Helper()
	c := &retirementCluster{t: t, values: map[string]string{}}
	be := rangeLayoutDatabase(t, func(ctx context.Context, conn *pgx.Conn) {
		var horizon int64
		require.NoError(t, conn.QueryRow(ctx, `SELECT horizon FROM kv_events_partition_state`).Scan(&horizon))
		_, err := conn.Exec(ctx, `SELECT setval('revision_seq', $1)`, horizon-200)
		require.NoError(t, err)
		for _, lo := range []int64{0, 1 << 20} {
			name := fmt.Sprintf("kv_events_r%020d", lo)
			_, err := conn.Exec(ctx, `ALTER TABLE kv_events_live DETACH PARTITION `+name+`; DROP TABLE `+name)
			require.NoError(t, err)
		}
		c.dsn = conn.Config().ConnString()
	})
	c.be = append(c.be, be)
	t.Cleanup(func() {
		for i := len(c.servers) - 1; i >= 0; i-- {
			_ = c.servers[i].Close()
		}
		for _, be := range c.be {
			_ = be.Close()
		}
	})
	return c
}

// start opens a server on a backend (a new one after the first), with the
// retirement knobs set and configure applied to its store.
func (c *retirementCluster) start(configure func(*Store)) (*Server, etcdserverpb.KVClient) {
	t := c.t
	be := c.be[0]
	if len(c.servers) > 0 {
		var err error
		be, err = postgres.NewBackend(c.dsn, postgres.PoolConfig{WriteMaxConns: 6, ReadMaxConns: 6, LeasePoolMaxConns: 2})
		require.NoError(t, err)
		c.be = append(c.be, be)
	}
	s, err := NewServer(&Options{Backend: be, ListenAddress: "127.0.0.1:0", NotifyMode: "poll",
		CompactionInterval: 100 * time.Millisecond, CompactionBatchSize: 50,
		MaxRequestBytes: 1572864, WatchSendWorkers: -1, SequenceBumpSize: 20,
		LeaderElection: &LeaderElectionConfig{GRPCAddress: "127.0.0.1:0"}})
	require.NoError(t, err)
	store := s.store.(*Store)
	store.partitions.minWidth, store.partitions.lead = 50, 100
	store.partitions.retirement.fraction = 1
	store.partitions.retirement.chunk = moveChunkSizer{keys: 4, minKeys: 1, maxKeys: 4}
	if configure != nil {
		configure(store)
	}
	require.NoError(t, s.Open(t.Context()))
	c.servers = append(c.servers, s)
	conn, err := grpc.NewClient(s.ListenAddress(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return s, etcdserverpb.NewKVClient(conn)
}

// load writes n operations over keys keys: mostly puts, every fifth a
// delete, so keys are deleted and recreated. It returns the last revision.
func (c *retirementCluster) load(kv etcdserverpb.KVClient, n, keys int, tag string) int64 {
	t := c.t
	var last int64
	for i := range n {
		key := fmt.Sprintf("ret/%02d", i%keys)
		if i%5 == 4 {
			resp, err := kv.DeleteRange(t.Context(), &etcdserverpb.DeleteRangeRequest{Key: []byte(key)})
			require.NoError(t, err)
			last = max(last, resp.Header.Revision)
			c.values[key] = ""
			continue
		}
		value := fmt.Sprintf("%s-%d", tag, i)
		resp, err := kv.Put(t.Context(), &etcdserverpb.PutRequest{Key: []byte(key), Value: []byte(value)})
		require.NoError(t, err)
		last = resp.Header.Revision
		c.values[key] = value
	}
	return last
}

// cold writes keys that nothing rewrites, deleting every third, so that
// their last events (puts and tombstones) stay in the leaf they land in.
func (c *retirementCluster) cold(kv etcdserverpb.KVClient, n int) {
	t := c.t
	for i := range n {
		key := fmt.Sprintf("ret/cold/%02d", i)
		_, err := kv.Put(t.Context(), &etcdserverpb.PutRequest{Key: []byte(key), Value: []byte("cold")})
		require.NoError(t, err)
		c.values[key] = "cold"
		if i%3 == 2 {
			_, err := kv.DeleteRange(t.Context(), &etcdserverpb.DeleteRangeRequest{Key: []byte(key)})
			require.NoError(t, err)
			c.values[key] = ""
		}
	}
}

// snapshot reads every key at rev (0: the latest).
func (c *retirementCluster) snapshot(kv etcdserverpb.KVClient, rev int64) map[string]string {
	c.t.Helper()
	resp, err := kv.Range(c.t.Context(), &etcdserverpb.RangeRequest{Key: []byte("ret/"), RangeEnd: []byte("ret0"), Revision: rev})
	require.NoError(c.t, err)
	out := map[string]string{}
	for _, kv := range resp.Kvs {
		out[string(kv.Key)] = string(kv.Value)
	}
	return out
}

func (c *retirementCluster) current() map[string]string {
	out := map[string]string{}
	for k, v := range c.values {
		if v != "" {
			out[k] = v
		}
	}
	return out
}

func (c *retirementCluster) compact(kv etcdserverpb.KVClient, rev int64) {
	c.t.Helper()
	_, err := kv.Compact(c.t.Context(), &etcdserverpb.CompactionRequest{Revision: rev})
	require.NoError(c.t, err)
}

// lowest returns the lowest tier-0 leaf.
func (c *retirementCluster) lowest() postgres.KVEventsPartition {
	c.t.Helper()
	partitions, err := c.be[len(c.be)-1].KVEventsTierZeroPartitions(c.t.Context())
	require.NoError(c.t, err)
	require.NotEmpty(c.t, partitions)
	return partitions[0]
}

// requireRetired waits until leaf name has been detached and dropped, and
// checks that its survivors are in the retained partition and that kv_latest
// names no event of it that is gone.
func (c *retirementCluster) requireRetired(name string, lo, hi int64) {
	c.t.Helper()
	pool := c.be[len(c.be)-1].GetPool()
	require.Eventually(c.t, func() bool {
		var state string
		_ = pool.QueryRow(c.t.Context(), `SELECT state FROM kv_events_partition_log WHERE name = $1`, name).Scan(&state)
		return state == postgres.KVEventsPartitionDropped
	}, 60*time.Second, 50*time.Millisecond, "leaf %s retires", name)
	var exists bool
	var retained, dangling int64
	require.NoError(c.t, pool.QueryRow(c.t.Context(), `SELECT to_regclass($1) IS NOT NULL`, name).Scan(&exists))
	require.False(c.t, exists, "the retired leaf is dropped")
	require.NoError(c.t, pool.QueryRow(c.t.Context(), `SELECT count(*) FROM kv_events_retained WHERE revision >= $1 AND revision < $2`, lo, hi).Scan(&retained))
	require.Positive(c.t, retained, "survivors were moved")
	require.NoError(c.t, pool.QueryRow(c.t.Context(), `SELECT count(*) FROM kv_latest l WHERE NOT EXISTS (SELECT 1 FROM kv_events e WHERE e.event_id = l.event_id)
		OR (l.prev_event_id <> 0 AND NOT EXISTS (SELECT 1 FROM kv_events e WHERE e.event_id = l.prev_event_id))`).Scan(&dangling))
	require.Zero(c.t, dangling, "kv_latest names no dropped event")
}

// TestPartitionRetirement compacts past the lowest leaf while a writer keeps
// writing and a REPEATABLE READ transaction holds an older snapshot. The
// survivors move, the detach waits for the old snapshot (which still sees
// each row once, unmoved) without blocking writers, and once it ends the leaf
// is dropped with every read unchanged.
func TestPartitionRetirement(t *testing.T) {
	c := newRetirementCluster(t)
	s, kv := c.start(nil)
	store := s.store.(*Store)
	ctx := t.Context()
	lowest := c.lowest()
	c.cold(kv, 12)
	c.load(kv, 300, 12, "a")
	compacted := c.load(kv, 50, 12, "b") - 3
	atC := c.snapshot(kv, compacted)

	reader, err := c.be[0].GetPool().BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
	require.NoError(t, err)
	defer func() { _ = reader.Rollback(context.Background()) }()
	var before, beforeMoved int
	require.NoError(t, reader.QueryRow(ctx, `SELECT count(*), count(*) FILTER (WHERE tier = 1) FROM kv_events WHERE key >= 'ret/' AND key < 'ret0'`).Scan(&before, &beforeMoved))

	// A concurrent writer, on other keys, while the survivors move and the
	// leaf detaches; each write must finish promptly.
	stop := make(chan struct{})
	writerDone := make(chan error, 1)
	go func() {
		for i := 0; ; i++ {
			select {
			case <-stop:
				writerDone <- nil
				return
			default:
			}
			putCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			_, err := kv.Put(putCtx, &etcdserverpb.PutRequest{Key: fmt.Appendf(nil, "other/%02d", i%10), Value: []byte("v")})
			cancel()
			if err != nil {
				writerDone <- err
				return
			}
		}
	}()
	c.compact(kv, compacted)
	// The detach waits for the reader's snapshot.
	require.Eventually(t, func() bool { return c.lowest().State == postgres.KVEventsPartitionDetaching }, 60*time.Second, 50*time.Millisecond)
	time.Sleep(time.Second)
	require.Equal(t, lowest.Name, c.lowest().Name, "the detach waits for the older snapshot")
	var blocked int
	// pg_locks spans the server; count only this database's waits.
	require.NoError(t, c.be[0].GetPool().QueryRow(ctx, `SELECT count(*) FROM pg_locks l JOIN pg_stat_activity a USING (pid)
		WHERE NOT l.granted AND a.datname = current_database() AND a.query NOT LIKE '%DETACH PARTITION%'`).Scan(&blocked))
	require.Zero(t, blocked, "only the detach waits")
	require.Equal(t, atC, c.snapshot(kv, compacted), "the read at the compacted revision is unchanged")
	var after, afterMoved int
	require.NoError(t, reader.QueryRow(ctx, `SELECT count(*), count(*) FILTER (WHERE tier = 1) FROM kv_events WHERE key >= 'ret/' AND key < 'ret0'`).Scan(&after, &afterMoved))
	require.Equal(t, before, after, "the old snapshot sees each row once")
	require.Equal(t, beforeMoved, afterMoved, "the old snapshot sees no moved row")
	require.NoError(t, reader.Commit(ctx))

	c.requireRetired(lowest.Name, lowest.Lo, lowest.Hi)
	close(stop)
	require.NoError(t, <-writerDone, "writes continue during the move and the detach")
	require.Equal(t, atC, c.snapshot(kv, compacted), "dropping the leaf changes no read at the compacted revision")
	require.Equal(t, c.current(), c.snapshot(kv, 0))
	r := &store.partitions.retirement
	require.Positive(t, r.retired.Load())
	require.Positive(t, r.detachMillis.Load(), "the detach waited")
}

// TestPartitionRetirementTakeover ends the term in the middle of a survivor
// move and checks that the next leader completes the retirement with every
// read unchanged.
func TestPartitionRetirementTakeover(t *testing.T) {
	c := newRetirementCluster(t)
	reached := make(chan struct{})
	var once sync.Once
	a, kvA := c.start(func(store *Store) {
		store.partitions.retirement.hook = func(ctx context.Context, step string, p postgres.KVEventsPartition) error {
			if step != "moved-chunk" {
				return nil
			}
			once.Do(func() { close(reached) })
			<-ctx.Done() // the term ends mid-move
			return ctx.Err()
		}
	})
	lowest := c.lowest()
	c.cold(kvA, 12)
	c.load(kvA, 300, 12, "a")
	compacted := c.load(kvA, 50, 12, "b") - 3
	atC := c.snapshot(kvA, compacted)
	c.compact(kvA, compacted)
	select {
	case <-reached:
	case <-time.After(30 * time.Second):
		t.Fatal("retirement never reached a survivor move")
	}
	require.Equal(t, postgres.KVEventsPartitionMoving, c.lowest().State)
	_, kvB := c.start(nil)
	require.NoError(t, a.Close())
	c.servers = c.servers[1:]

	c.requireRetired(lowest.Name, lowest.Lo, lowest.Hi)
	require.Equal(t, atC, c.snapshot(kvB, compacted))
	require.Equal(t, c.current(), c.snapshot(kvB, 0))
	c.load(kvB, 20, 12, "c")
	require.Equal(t, c.current(), c.snapshot(kvB, 0))
}

// TestPartitionRetirementBounded runs load with compaction close behind the
// head and checks that the number of leaves and the rows kept stay bounded.
// Leaves are 200 revisions wide, comfortably wider than the 320-revision
// reservation extensions of a 20-revision block, as production leaves (at
// least 1Mi) are.
func TestPartitionRetirementBounded(t *testing.T) {
	c := newRetirementCluster(t)
	_, kv := c.start(func(store *Store) { store.partitions.fixedWidth = 200 })
	ctx := t.Context()
	var peakLeaves int
	var rows []int64
	for round := range 10 {
		head := c.load(kv, 100, 12, fmt.Sprintf("r%d", round))
		c.compact(kv, head-10)
		require.Eventually(t, func() bool {
			partitions, err := c.be[0].KVEventsTierZeroPartitions(ctx)
			return err == nil && partitions[0].Hi > head-10
		}, 60*time.Second, 50*time.Millisecond, "every leaf below the compacted revision retires")
		partitions, err := c.be[0].KVEventsTierZeroPartitions(ctx)
		require.NoError(t, err)
		peakLeaves = max(peakLeaves, len(partitions))
		var n int64
		require.NoError(t, c.be[0].GetPool().QueryRow(ctx, `SELECT count(*) FROM kv_events`).Scan(&n))
		rows = append(rows, n)
	}
	t.Logf("rows per round %v, peak leaves %d", rows, peakLeaves)
	require.LessOrEqual(t, peakLeaves, partitionMaxLeaves, "leaves stay bounded")
	require.Less(t, rows[len(rows)-1], int64(400), "rows stay bounded: 1000 written, about one window kept")
	require.Equal(t, c.current(), c.snapshot(kv, 0))
}

// TestPartitionCreationDuringRetirement holds a retirement between its move
// check and its detach and checks that partition creation, and with it
// writes, carries on meanwhile: retirement runs on its own worker.
func TestPartitionCreationDuringRetirement(t *testing.T) {
	c := newRetirementCluster(t)
	held := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	_, kv := c.start(func(store *Store) {
		store.partitions.fixedWidth = 50
		store.partitions.retirement.hook = func(ctx context.Context, step string, p postgres.KVEventsPartition) error {
			if step != "checked" {
				return nil
			}
			once.Do(func() { close(held) })
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	})
	ctx := t.Context()
	lowest := c.lowest()
	c.cold(kv, 12)
	compacted := c.load(kv, 250, 12, "a") - 3
	c.compact(kv, compacted)
	select {
	case <-held:
	case <-time.After(30 * time.Second):
		t.Fatal("retirement never reached its move check")
	}
	status, err := c.be[0].KVEventsPartitionStatus(ctx)
	require.NoError(t, err)
	// Write until reservations pass the horizon of when the retirement was
	// held (the lead covers a 320-revision extension), and some more.
	var after postgres.KVEventsPartitionStatus
	for i := 0; ; i++ {
		require.Less(t, i, 3000, "reservations never passed the held horizon")
		putCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		_, err := kv.Put(putCtx, &etcdserverpb.PutRequest{Key: fmt.Appendf(nil, "ret/%02d", i%12), Value: []byte("b")})
		cancel()
		require.NoError(t, err, "writes continue while a retirement is held")
		c.values[fmt.Sprintf("ret/%02d", i%12)] = "b"
		if i%50 == 49 {
			after, err = c.be[0].KVEventsPartitionStatus(ctx)
			require.NoError(t, err)
			if after.ReservedThrough >= status.Horizon+100 {
				break
			}
		}
	}
	require.Greater(t, after.LivePartitions, status.LivePartitions, "partitions were created while the retirement was held")
	require.Equal(t, lowest.Name, c.lowest().Name)
	require.Equal(t, postgres.KVEventsPartitionMoved, c.lowest().State)
	close(release)
	c.requireRetired(lowest.Name, lowest.Lo, lowest.Hi)
	require.Equal(t, c.current(), c.snapshot(kv, 0))
}

// TestPartitionRetirementSplitsTimedOutChunks makes every survivor move
// chunk of more than two keys time out and checks that the move splits them
// instead of retrying the same chunk, and that the leaf retires with every
// read unchanged.
func TestPartitionRetirementSplitsTimedOutChunks(t *testing.T) {
	c := newRetirementCluster(t)
	var mu sync.Mutex
	var limits, moved []int
	s, kv := c.start(func(store *Store) {
		store.partitions.retirement.chunk = moveChunkSizer{keys: 64, minKeys: 1, maxKeys: 64}
		store.partitions.retirement.chunkHook = func(_ string, _ []byte, limit int) error {
			mu.Lock()
			defer mu.Unlock()
			limits = append(limits, limit)
			if limit > 2 {
				return fmt.Errorf("simulated statement deadline: %w", context.DeadlineExceeded)
			}
			moved = append(moved, limit)
			return nil
		}
	})
	store := s.store.(*Store)
	lowest := c.lowest()
	c.cold(kv, 12)
	c.load(kv, 300, 12, "a")
	compacted := c.load(kv, 50, 12, "b") - 3
	atC := c.snapshot(kv, compacted)
	c.compact(kv, compacted)

	c.requireRetired(lowest.Name, lowest.Lo, lowest.Hi)
	require.Equal(t, atC, c.snapshot(kv, compacted))
	require.Equal(t, c.current(), c.snapshot(kv, 0))
	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, []int{64, 16, 4, 1}, limits[:4], "each timed-out chunk is split, not retried whole")
	require.NotEmpty(t, moved)
	r := &store.partitions.retirement
	require.GreaterOrEqual(t, r.chunkTimeouts.Load(), int64(3))
	require.Zero(t, r.failures.Load(), "splitting kept the retirement going")
}

// TestPartitionRetirementSplitsChunksAtStatementTimeout holds a lock on the
// lowest leaf while its survivor move chunks are large, so that each waits
// past its statement timeout, and checks that PostgreSQL cuts each one short
// (well before the client's deadline) and that the move splits it, then
// retires the leaf with every read unchanged.
func TestPartitionRetirementSplitsChunksAtStatementTimeout(t *testing.T) {
	c := newRetirementCluster(t)
	lowest := c.lowest()
	locker, err := pgx.Connect(t.Context(), c.dsn)
	require.NoError(t, err)
	t.Cleanup(func() { _ = locker.Close(context.Background()) })
	var mu sync.Mutex
	var limits []int
	var calls []time.Time
	var lock pgx.Tx
	released := false
	s, kv := c.start(func(store *Store) {
		store.partitions.retirement.moveTimeout = 200 * time.Millisecond
		store.partitions.retirement.chunk = moveChunkSizer{keys: 64, minKeys: 1, maxKeys: 64}
		store.partitions.retirement.chunkHook = func(leaf string, _ []byte, limit int) error {
			mu.Lock()
			defer mu.Unlock()
			if leaf != lowest.Name || released {
				return nil
			}
			limits = append(limits, limit)
			calls = append(calls, time.Now())
			if limit <= 1 {
				released = true
				return lock.Rollback(context.Background())
			}
			if lock == nil {
				var err error
				if lock, err = locker.Begin(context.Background()); err != nil {
					return err
				}
				_, err = lock.Exec(context.Background(), `LOCK TABLE `+pgx.Identifier{leaf}.Sanitize()+` IN ACCESS EXCLUSIVE MODE`)
				return err
			}
			return nil
		}
	})
	store := s.store.(*Store)
	c.cold(kv, 12)
	c.load(kv, 300, 12, "a")
	compacted := c.load(kv, 50, 12, "b") - 3
	atC := c.snapshot(kv, compacted)
	c.compact(kv, compacted)

	c.requireRetired(lowest.Name, lowest.Lo, lowest.Hi)
	require.Equal(t, atC, c.snapshot(kv, compacted))
	require.Equal(t, c.current(), c.snapshot(kv, 0))
	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, []int{64, 16, 4, 1}, limits, "each chunk the statement timeout cut short is split")
	for i := 1; i < len(calls); i++ {
		require.Less(t, calls[i].Sub(calls[i-1]), 2*time.Second,
			"PostgreSQL cut the chunk short at its statement timeout, not at the client's deadline")
	}
	r := &store.partitions.retirement
	require.GreaterOrEqual(t, r.chunkTimeouts.Load(), int64(3))
	require.Zero(t, r.failures.Load(), "splitting kept the retirement going")
}

// TestPartitionRetirementResumesAfterFloorTimeouts makes survivor move
// chunks time out even at the smallest size after the first chunk, so that
// retirement fails, then lets them through, and checks that the next
// attempt resumes after the last chunk that committed.
func TestPartitionRetirementResumesAfterFloorTimeouts(t *testing.T) {
	c := newRetirementCluster(t)
	var stuck atomic.Bool
	stuck.Store(true)
	var mu sync.Mutex
	var stuckAt, resumedAt []byte
	fromStart := 0
	lowest := c.lowest()
	s, kv := c.start(func(store *Store) {
		store.partitions.retirement.chunk = moveChunkSizer{keys: 2, minKeys: 1, maxKeys: 2}
		store.partitions.retirement.chunkHook = func(leaf string, after []byte, _ int) error {
			mu.Lock()
			defer mu.Unlock()
			if leaf != lowest.Name {
				return nil // later leaves retire as usual
			}
			if after == nil {
				fromStart++
				return nil // the first chunk commits
			}
			if stuck.Load() {
				stuckAt = after
				return fmt.Errorf("simulated statement deadline: %w", context.DeadlineExceeded)
			}
			if resumedAt == nil {
				resumedAt = after
			}
			return nil
		}
	})
	store := s.store.(*Store)
	r := &store.partitions.retirement
	c.cold(kv, 12)
	c.load(kv, 300, 12, "a")
	compacted := c.load(kv, 50, 12, "b") - 3
	atC := c.snapshot(kv, compacted)
	c.compact(kv, compacted)

	require.Eventually(t, func() bool { return r.failures.Load() >= 2 }, 30*time.Second, 20*time.Millisecond,
		"a chunk that times out at the smallest size fails the retirement")
	require.Equal(t, lowest.Name, c.lowest().Name, "the leaf is not retired while its move fails")
	require.Equal(t, postgres.KVEventsPartitionMoving, c.lowest().State)
	mu.Lock()
	at := stuckAt
	require.NotNil(t, at)
	stuck.Store(false)
	mu.Unlock()

	c.requireRetired(lowest.Name, lowest.Lo, lowest.Hi)
	mu.Lock()
	require.Equal(t, at, resumedAt, "the next attempt resumes after the last committed chunk")
	require.Equal(t, 1, fromStart, "no attempt after the first starts the leaf over")
	mu.Unlock()
	require.Equal(t, atC, c.snapshot(kv, compacted))
	require.Equal(t, c.current(), c.snapshot(kv, 0))
}

// TestSurvivorMoveDeadlineKeepsTheTerm runs a guarded statement past the
// revision operation deadline, as a survivor move chunk too large for it
// would, and checks that the failure is classified as a move timeout (so
// movePass splits the chunk) with a known, aborted outcome, and that the
// term survives it.
func TestSurvivorMoveDeadlineKeepsTheTerm(t *testing.T) {
	c := newRetirementCluster(t)
	s, kv := c.start(nil)
	store := s.store.(*Store)
	ctx := t.Context()
	before, err := store.captureRevisionRuntime(ctx)
	require.NoError(t, err)

	started := time.Now()
	err = store.withSharedRevisionMetadata(ctx, "move_partition_survivors", 1, func(tx postgres.RevisionMetadataSQL) error {
		_, err := tx.Exec(ctx, `SELECT pg_sleep(30)`)
		return err
	})
	elapsed := time.Since(started)
	require.Error(t, err)
	require.Less(t, elapsed, 15*time.Second, "the operation deadline cuts the statement short")
	require.True(t, postgres.IsKVEventsMoveTimeout(err), "a deadline is a move timeout: %v", err)
	require.False(t, revisionOutcomeUnknown(err), "no COMMIT was sent, so the outcome is known: %v", err)

	after, err := store.captureRevisionRuntime(ctx)
	require.NoError(t, err)
	require.Equal(t, before.Token, after.Token, "the term survives")
	_, err = kv.Put(ctx, &etcdserverpb.PutRequest{Key: []byte("ret/after-deadline"), Value: []byte("v")})
	require.NoError(t, err)
	require.NoError(t, store.withSharedRevisionMetadata(ctx, "move_partition_survivors", 1, func(tx postgres.RevisionMetadataSQL) error {
		_, err := tx.Exec(ctx, `SELECT 1`)
		return err
	}), "the next guarded operation succeeds")
}

// TestPartitionRetirementMovesAtCompactionsRevision advances compaction in
// the middle of a survivor move, past two newer writes of a key whose last
// event below the first compacted revision is in the leaf, and waits for
// row compaction of the retained partition to delete that moved survivor,
// in every pass. A move and check pinned to the compacted revision of the
// attempt's start then find the key's next older row of the leaf, move it
// and lose it again, until the attempt gives up after partitionMovePasses.
// At the durable compacted revision, the check passes and the leaf retires
// in one attempt.
func TestPartitionRetirementMovesAtCompactionsRevision(t *testing.T) {
	c := newRetirementCluster(t)
	lowest := c.lowest()
	const hot = "ret/00"
	var mu sync.Mutex
	var kv etcdserverpb.KVClient
	var c2 int64
	advanced, waits := false, 0
	s, client := c.start(func(store *Store) {
		store.partitions.retirement.hook = func(ctx context.Context, step string, p postgres.KVEventsPartition) error {
			if step != "moved-chunk" || p.Name != lowest.Name {
				return nil
			}
			mu.Lock()
			defer mu.Unlock()
			if !advanced {
				advanced = true
				if _, err := kv.Compact(ctx, &etcdserverpb.CompactionRequest{Revision: c2}); err != nil {
					return err
				}
			}
			pool := c.be[0].GetPool()
			for deadline := time.Now().Add(90 * time.Second); ; time.Sleep(20 * time.Millisecond) {
				var n int
				if err := pool.QueryRow(ctx, `SELECT count(*) FROM kv_events_retained WHERE key = $1 AND revision >= $2 AND revision < $3`,
					[]byte(hot), p.Lo, p.Hi).Scan(&n); err != nil {
					return err
				}
				if n == 0 {
					return nil
				}
				if time.Now().After(deadline) {
					return fmt.Errorf("row compaction kept %d moved rows of %s", n, hot)
				}
				waits++
				// Compaction of an idle store keeps its first-successor map
				// of the earlier compacted revision; a write makes it move on.
				if _, err := kv.Put(ctx, &etcdserverpb.PutRequest{Key: []byte("other/tick"), Value: []byte("t")}); err != nil {
					return err
				}
			}
		}
	})
	store := s.store.(*Store)
	ctx := t.Context()
	put := func(key, value string) int64 {
		resp, err := client.Put(ctx, &etcdserverpb.PutRequest{Key: []byte(key), Value: []byte(value)})
		require.NoError(t, err)
		return resp.Header.Revision
	}
	// More versions of the hot key in the leaf than the move has passes,
	// then keys enough for more than one chunk, then the leaf's end.
	for i := range 30 {
		put(hot, fmt.Sprintf("v%d", i))
	}
	for i := range 8 {
		put(fmt.Sprintf("ret/k%02d", i), "k")
	}
	var compacted int64
	for i := range 260 {
		compacted = put(fmt.Sprintf("ret/z%02d", i%12), "z")
	}
	require.Greater(t, compacted, lowest.Hi)
	var inLeaf int
	require.NoError(t, c.be[0].GetPool().QueryRow(ctx, `SELECT count(*) FROM kv_events WHERE key = $1 AND revision >= $2 AND revision < $3`,
		[]byte(hot), lowest.Lo, lowest.Hi).Scan(&inLeaf))
	require.Equal(t, 30, inLeaf)
	// Two newer writes of the hot key, between the two compacted revisions:
	// at the second, kv_latest names both and nothing of the key follows,
	// so row compaction deletes the key's moved survivor.
	put(hot, "w1")
	put(hot, "w2")
	mu.Lock()
	kv = client
	c2 = put("ret/z00", "after")
	mu.Unlock()
	c.compact(client, compacted)

	c.requireRetired(lowest.Name, lowest.Lo, lowest.Hi)
	r := &store.partitions.retirement
	require.Zero(t, r.failures.Load(), "the leaf retires in its first attempt")
	mu.Lock()
	require.True(t, advanced)
	require.Positive(t, waits, "row compaction deleted a moved survivor during the move")
	mu.Unlock()
	resp, err := client.Range(ctx, &etcdserverpb.RangeRequest{Key: []byte(hot)})
	require.NoError(t, err)
	require.Len(t, resp.Kvs, 1)
	require.Equal(t, "w2", string(resp.Kvs[0].Value))
	resp, err = client.Range(ctx, &etcdserverpb.RangeRequest{Key: []byte(hot), Revision: c2})
	require.NoError(t, err)
	require.Len(t, resp.Kvs, 1)
	require.Equal(t, "w2", string(resp.Kvs[0].Value))
}
