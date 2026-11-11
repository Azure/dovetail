// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"fmt"
	"sync"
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
	store.partitions.retirement.chunkKeys = 4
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

// requireMoved waits until the survivors of leaf name have moved, and checks
// that it is still the lowest leaf, still attached, and that kv_latest names
// no event left in it.
func (c *retirementCluster) requireMoved(name string) postgres.KVEventsPartition {
	c.t.Helper()
	require.Eventually(c.t, func() bool { return c.lowest().State == postgres.KVEventsPartitionMoved }, 60*time.Second, 50*time.Millisecond,
		"the lowest leaf's survivors move")
	p := c.lowest()
	require.Equal(c.t, name, p.Name, "leaves move strictly in order")
	var refs, retained int64
	pool := c.be[len(c.be)-1].GetPool()
	require.NoError(c.t, pool.QueryRow(c.t.Context(), postgres.KVEventsMoveCheckSQL, pgx.QueryExecModeSimpleProtocol, p.Lo, p.Hi).Scan(&refs))
	require.Zero(c.t, refs)
	require.NoError(c.t, pool.QueryRow(c.t.Context(), `SELECT count(*) FROM kv_events_retained WHERE revision >= $1 AND revision < $2`, p.Lo, p.Hi).Scan(&retained))
	require.Positive(c.t, retained, "survivors were moved")
	return p
}

// dropByHand detaches and drops leaf p, as retirement will once it can.
func (c *retirementCluster) dropByHand(p postgres.KVEventsPartition) {
	c.t.Helper()
	_, err := c.be[len(c.be)-1].GetPool().Exec(c.t.Context(), `ALTER TABLE kv_events_live DETACH PARTITION `+pgx.Identifier{p.Name}.Sanitize()+`; DROP TABLE `+pgx.Identifier{p.Name}.Sanitize())
	require.NoError(c.t, err)
}

// TestPartitionSurvivorMove compacts past the lowest leaf while a writer
// keeps writing and a REPEATABLE READ transaction holds an older snapshot,
// and checks that its survivors move, that no read changes (also once the
// leaf is dropped) and that the old snapshot sees each row once, unmoved.
func TestPartitionSurvivorMove(t *testing.T) {
	c := newRetirementCluster(t)
	_, kv := c.start(nil)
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

	// A concurrent writer, on other keys, while the survivors move.
	stop := make(chan struct{})
	writerDone := make(chan error, 1)
	go func() {
		var err error
		for i := 0; err == nil; i++ {
			select {
			case <-stop:
				writerDone <- nil
				return
			default:
			}
			_, err = kv.Put(ctx, &etcdserverpb.PutRequest{Key: fmt.Appendf(nil, "other/%02d", i%10), Value: []byte("v")})
		}
		writerDone <- err
	}()
	c.compact(kv, compacted)
	moved := c.requireMoved(lowest.Name)
	close(stop)
	require.NoError(t, <-writerDone, "writes continue during the move")

	require.Equal(t, atC, c.snapshot(kv, compacted), "the read at the compacted revision is unchanged")
	require.Equal(t, c.current(), c.snapshot(kv, 0))
	var after, afterMoved int
	require.NoError(t, reader.QueryRow(ctx, `SELECT count(*), count(*) FILTER (WHERE tier = 1) FROM kv_events WHERE key >= 'ret/' AND key < 'ret0'`).Scan(&after, &afterMoved))
	require.Equal(t, before, after, "the old snapshot sees each row once")
	require.Equal(t, beforeMoved, afterMoved, "the old snapshot sees no moved row")
	require.NoError(t, reader.Commit(ctx))

	// Nothing above the moved leaf moves until it is dropped.
	time.Sleep(2 * partitionMaintainerInterval)
	require.Equal(t, lowest.Name, c.lowest().Name)
	c.dropByHand(moved)
	require.Equal(t, atC, c.snapshot(kv, compacted), "dropping the moved leaf changes no read at the compacted revision")
	require.Equal(t, c.current(), c.snapshot(kv, 0))
}

// TestPartitionSurvivorMoveTakeover ends the term in the middle of a
// survivor move and checks that the next leader completes it with every
// read unchanged.
func TestPartitionSurvivorMoveTakeover(t *testing.T) {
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

	moved := c.requireMoved(lowest.Name)
	require.Equal(t, atC, c.snapshot(kvB, compacted))
	require.Equal(t, c.current(), c.snapshot(kvB, 0))
	c.dropByHand(moved)
	require.Equal(t, atC, c.snapshot(kvB, compacted))
	c.load(kvB, 20, 12, "c")
	require.Equal(t, c.current(), c.snapshot(kvB, 0))
}
