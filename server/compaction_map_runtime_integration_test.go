// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/backend/postgres"
	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
)

// countEvents counts kv_events rows of keys with prefix in [from, to).
func countEvents(t *testing.T, ctx context.Context, be *postgres.Backend, prefix string, from, to int64) int {
	t.Helper()
	var n int
	require.NoError(t, be.GetPool().QueryRow(ctx, `SELECT count(*) FROM kv_events WHERE key >= $1 AND key < $2 AND revision >= $3 AND revision < $4`,
		[]byte(prefix), []byte(prefix[:len(prefix)-1]+string(prefix[len(prefix)-1]+1)), from, to).Scan(&n))
	return n
}

// requirePrevValuesKept checks that no retained event's previous value and no
// kv_latest reference was deleted.
func requirePrevValuesKept(t *testing.T, ctx context.Context, be *postgres.Backend, compacted int64) {
	t.Helper()
	var broken int
	require.NoError(t, be.GetPool().QueryRow(ctx, `SELECT count(*) FROM kv_events e WHERE e.revision >= $1 AND e.prev_event_id <> 0
		AND NOT EXISTS (SELECT 1 FROM kv_events p WHERE p.event_id = e.prev_event_id)`, compacted).Scan(&broken))
	require.Zero(t, broken, "retained events whose previous value was deleted")
	require.NoError(t, be.GetPool().QueryRow(ctx, `SELECT count(*) FROM kv_latest l WHERE
		NOT EXISTS (SELECT 1 FROM kv_events p WHERE p.event_id = l.event_id)
		OR (COALESCE(l.prev_event_id,0) <> 0 AND NOT EXISTS (SELECT 1 FROM kv_events p WHERE p.event_id = l.prev_event_id))`).Scan(&broken))
	require.Zero(t, broken, "kv_latest references deleted events")
}

// A map that cannot be rebuilt for the current compacted revision must not
// hold compaction at the revision of the last map that worked: the pass
// probes keys at the current revision instead.
func testRuntimeStaleMap(t *testing.T, ctx context.Context, store *Store, kv etcdserverpb.KVClient, be *postgres.Backend) {
	const keys = 10
	put := func(i int) int64 {
		resp, err := kv.Put(ctx, &etcdserverpb.PutRequest{Key: fmt.Appendf(nil, "stale-%02d", i%keys), Value: []byte{byte(i)}})
		require.NoError(t, err)
		return resp.Header.Revision
	}
	for i := range 50 {
		put(i)
	}
	c1 := put(50)
	require.NoError(t, store.SetCompactedRevision(ctx, c1))
	retainAllForTest(t, ctx, be, c1)
	store.compactionInterval = 10 * time.Second
	require.NoError(t, store.compactFencedRows(ctx))
	if be.Features(ctx).Flavor == postgres.PGFlavorVanilla || be.Features(ctx).Flavor == postgres.PGFlavorCitus {
		require.NotNil(t, store.fencedMap)
		require.Equal(t, c1, store.fencedMapC)
	}
	for i := range 200 {
		put(i)
	}
	c2 := put(200)
	require.NoError(t, store.SetCompactedRevision(ctx, c2))
	retainAllForTest(t, ctx, be, c2)
	for range 3 {
		store.fencedMapBackoff = 10 // as if every rebuild failed
		require.NoError(t, store.compactFencedRows(ctx))
	}
	// Each key keeps only what kv_latest or a retained event needs.
	require.LessOrEqual(t, countEvents(t, ctx, be, "stale-", c1, c2), 2*keys, "events between the old map's revision and the current one must be compacted")
	requirePrevValuesKept(t, ctx, be, c2)
}

// After a map fails, the next fencedFirstSuccessorMapBackoff passes do not
// retry it, and every pass still compacts at the current revision.
func testRuntimeMapBackoff(t *testing.T, ctx context.Context, store *Store, kv etcdserverpb.KVClient, be *postgres.Backend) {
	if flavor := be.Features(ctx).Flavor; flavor != postgres.PGFlavorVanilla && flavor != postgres.PGFlavorCitus {
		t.Skip("the first-successor map is PostgreSQL only")
	}
	const keys = 5
	var last, mid int64
	for i := range 100 {
		resp, err := kv.Put(ctx, &etcdserverpb.PutRequest{Key: fmt.Appendf(nil, "backoff-%02d", i%keys), Value: []byte{byte(i)}})
		require.NoError(t, err)
		last = resp.Header.Revision
		if i == 80 {
			mid = last // every key has events at or after it
		}
	}
	require.NoError(t, store.SetCompactedRevision(ctx, mid))
	retainAllForTest(t, ctx, be, mid)
	store.compactionInterval = 10 * time.Second
	store.fencedMapMaxKeys = 1 // more keys than that: the map fails
	before := store.compactionMapFallbacks.Load()
	require.NoError(t, store.compactFencedRows(ctx))
	require.Equal(t, before+1, store.compactionMapFallbacks.Load(), "the map failed once")
	require.Equal(t, fencedFirstSuccessorMapBackoff, store.fencedMapBackoff)
	require.Nil(t, store.fencedMap)
	require.LessOrEqual(t, countEvents(t, ctx, be, "backoff-", 0, mid), 2*keys, "the pass compacts without the map")
	for i := range fencedFirstSuccessorMapBackoff {
		resp, err := kv.Put(ctx, &etcdserverpb.PutRequest{Key: []byte("backoff-00"), Value: []byte("again")})
		require.NoError(t, err)
		require.NoError(t, store.SetCompactedRevision(ctx, resp.Header.Revision))
		retainAllForTest(t, ctx, be, resp.Header.Revision)
		require.NoError(t, store.compactFencedRows(ctx))
		require.Equal(t, before+1, store.compactionMapFallbacks.Load(), "no rebuild while backing off")
		require.Equal(t, fencedFirstSuccessorMapBackoff-1-i, store.fencedMapBackoff)
	}
	store.fencedMapMaxKeys = 0
	resp, err := kv.Put(ctx, &etcdserverpb.PutRequest{Key: []byte("backoff-00"), Value: []byte("after")})
	require.NoError(t, err)
	require.NoError(t, store.SetCompactedRevision(ctx, resp.Header.Revision))
	retainAllForTest(t, ctx, be, resp.Header.Revision)
	require.NoError(t, store.compactFencedRows(ctx))
	require.NotNil(t, store.fencedMap, "after the backoff the map is rebuilt")
	requirePrevValuesKept(t, ctx, be, resp.Header.Revision)
}

// An idle store reuses its map at the map's own revision even when the
// compacted revision has moved on without writes. Using the old map at the
// new revision would protect the previous value of each key's first event at
// or after the old revision, not the new one.
func testRuntimeIdleMapReuse(t *testing.T, ctx context.Context, store *Store, kv etcdserverpb.KVClient, be *postgres.Backend) {
	const keys = 5
	put := func(i int) int64 {
		resp, err := kv.Put(ctx, &etcdserverpb.PutRequest{Key: fmt.Appendf(nil, "idle-%02d", i%keys), Value: []byte{byte(i)}})
		require.NoError(t, err)
		return resp.Header.Revision
	}
	for i := range 20 {
		put(i)
	}
	c1 := put(20)
	for i := range 40 {
		put(i)
	}
	last := put(40)
	store.compactionInterval = 10 * time.Second
	require.NoError(t, store.SetCompactedRevision(ctx, c1))
	retainAllForTest(t, ctx, be, c1)
	for range 3 { // a map at c1, then passes that delete nothing
		require.NoError(t, store.compactFencedRows(ctx))
	}
	// Without a write, the compacted revision moves to where every key has
	// two later events: the previous value of each key's first event at or
	// after c2 is then named by no kv_latest row, and the map at c1 names an
	// older one.
	c2 := last - 2*keys
	require.NoError(t, store.SetCompactedRevision(ctx, c2))
	retainAllForTest(t, ctx, be, c2)
	for range 3 {
		require.NoError(t, store.compactFencedRows(ctx))
		requirePrevValuesKept(t, ctx, be, c2)
	}
	// Once the map is older than the revisit interval, it is rebuilt at c2.
	store.fencedRevisitEvery = time.Nanosecond
	require.NoError(t, store.compactFencedRows(ctx))
	store.fencedRevisitEvery = 0
	requirePrevValuesKept(t, ctx, be, c2)
	require.LessOrEqual(t, countEvents(t, ctx, be, "idle-", 0, c2), 2*keys+keys)
}

// A guarded delete that fails on its own (here a trigger) ends only its
// stream: the others finish their work, and no worker outlives the pass.
func testRuntimeFencedFailedDelete(t *testing.T, ctx context.Context, store *Store, kv etcdserverpb.KVClient, be *postgres.Backend) {
	if be.Features(ctx).Flavor != postgres.PGFlavorVanilla || be.KVEventsRangePartitioned() {
		t.Skip("per-partition streams are on the vanilla hash layout only")
	}
	const keys, puts = 20, 800
	for i := range puts {
		_, err := kv.Put(ctx, &etcdserverpb.PutRequest{Key: fmt.Appendf(nil, "fail-%02d", i%keys), Value: []byte{byte(i)}})
		require.NoError(t, err)
	}
	after, err := kv.Put(ctx, &etcdserverpb.PutRequest{Key: []byte("fail-after"), Value: []byte("v")})
	require.NoError(t, err)
	require.NoError(t, store.SetCompactedRevision(ctx, after.Header.Revision))
	retainAllForTest(t, ctx, be, after.Header.Revision)
	_, err = be.GetPool().Exec(ctx, `CREATE FUNCTION fail_delete() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected delete failure'; END $$;
		CREATE TRIGGER fail_delete BEFORE DELETE ON kv_events_p00 FOR EACH ROW EXECUTE FUNCTION fail_delete()`)
	require.NoError(t, err)
	defer func() {
		_, err := be.GetPool().Exec(context.Background(), `DROP TRIGGER fail_delete ON kv_events_p00; DROP FUNCTION fail_delete()`)
		require.NoError(t, err)
	}()
	others := func() int {
		var n int
		require.NoError(t, be.GetPool().QueryRow(ctx, `SELECT count(*) FROM kv_events WHERE tableoid <> 'kv_events_p00'::regclass AND key >= 'fail-' AND key < 'fail.' AND revision < $1`, after.Header.Revision).Scan(&n))
		return n
	}
	store.compactionBatchSize = 10
	store.compactionInterval = 20 * time.Second
	goroutines := runtime.NumGoroutine()
	err = store.compactFencedRows(ctx)
	require.ErrorIs(t, err, errFencedDelete)
	require.False(t, fencedPassFatal(err), "a statement error is not fatal: %v", err)
	require.LessOrEqual(t, others(), 2*keys, "the other streams finish their work")
	require.Eventually(t, func() bool { return runtime.NumGoroutine() <= goroutines+2 }, 5*time.Second, 50*time.Millisecond, "no worker outlives the pass")
}

// A fatal error (here an unknown outcome) in one stream's delete ends the
// pass for all streams: no other stream starts another batch after it, and a
// batch selected before it deletes nothing.
func testRuntimeFencedFatalDelete(t *testing.T, ctx context.Context, store *Store, kv etcdserverpb.KVClient, be *postgres.Backend) {
	if be.Features(ctx).Flavor != postgres.PGFlavorVanilla || be.KVEventsRangePartitioned() {
		t.Skip("per-partition streams are on the vanilla hash layout only")
	}
	const keys, puts = 20, 800
	for i := range puts {
		_, err := kv.Put(ctx, &etcdserverpb.PutRequest{Key: fmt.Appendf(nil, "fatal-%02d", i%keys), Value: []byte{byte(i)}})
		require.NoError(t, err)
	}
	after, err := kv.Put(ctx, &etcdserverpb.PutRequest{Key: []byte("fatal-after"), Value: []byte("v")})
	require.NoError(t, err)
	require.NoError(t, store.SetCompactedRevision(ctx, after.Header.Revision))
	retainAllForTest(t, ctx, be, after.Header.Revision)
	store.compactionBatchSize = 10
	store.compactionInterval = 20 * time.Second
	fatal := make(chan struct{})
	var mu sync.Mutex
	var late []string // batches other streams began, or deletes they ran, after the failure
	store.fencedBatchHook = func(stream *fencedStream, phase string) error {
		name := stream.tables.candidateRelation()
		if strings.HasSuffix(name, `"kv_events_p00"`) {
			if phase == "delete" {
				defer close(fatal)
				return &backend.RevisionOutcomeError{Outcome: backend.RevisionOutcomeUnknown, Err: errors.New("injected unknown outcome")}
			}
			return nil
		}
		if phase == "delete" {
			mu.Lock()
			late = append(late, phase+" "+name)
			mu.Unlock()
			return nil
		}
		select {
		case <-fatal:
			mu.Lock()
			late = append(late, phase+" "+name)
			mu.Unlock()
		default:
			// A batch begun before the failure: hold it until the failure,
			// after which it must not delete.
			select {
			case <-fatal:
			case <-time.After(5 * time.Second):
			}
		}
		return nil
	}
	defer func() { store.fencedBatchHook = nil }()
	err = store.compactFencedRows(ctx)
	require.True(t, fencedPassFatal(err), "%v", err)
	mu.Lock()
	defer mu.Unlock()
	require.Empty(t, late, "after a fatal error no stream starts another batch or delete")
}

// The map statement is bounded by the pass budget: with a short interval, a
// slow map times out within the budget and the pass probes keys instead.
func testRuntimeMapBudget(t *testing.T, ctx context.Context, store *Store, kv etcdserverpb.KVClient, be *postgres.Backend) {
	if flavor := be.Features(ctx).Flavor; flavor != postgres.PGFlavorVanilla && flavor != postgres.PGFlavorCitus {
		t.Skip("the first-successor map is PostgreSQL only")
	}
	var mid int64
	for i := range 40 {
		resp, err := kv.Put(ctx, &etcdserverpb.PutRequest{Key: fmt.Appendf(nil, "budget-map-%02d", i%5), Value: []byte{byte(i)}})
		require.NoError(t, err)
		if i == 30 {
			mid = resp.Header.Revision
		}
	}
	require.NoError(t, store.SetCompactedRevision(ctx, mid))
	retainAllForTest(t, ctx, be, mid)
	store.compactionInterval = 200 * time.Millisecond // a 100 ms pass budget
	store.fencedMapDelay = 2 * time.Second
	defer func() { store.fencedMapDelay = 0 }()
	before := store.compactionMapFallbacks.Load()
	begin := time.Now()
	require.NoError(t, store.compactFencedRows(ctx))
	took := time.Since(begin)
	require.Equal(t, before+1, store.compactionMapFallbacks.Load(), "the slow map times out")
	require.Less(t, took, 600*time.Millisecond, "the map's timeout is bounded by the pass budget")
}

// A pass without a map starts each stream at initialFencedSelectionBatch:
// a batch grown on the cheap map path would make the per-key probe path run
// one multi-second statement first.
func testRuntimeMaplessBatch(t *testing.T, ctx context.Context, store *Store, kv etcdserverpb.KVClient, be *postgres.Backend) {
	if be.Features(ctx).Flavor != postgres.PGFlavorVanilla {
		t.Skip("the first-successor map and per-partition streams are vanilla only")
	}
	put := func(i int) int64 {
		resp, err := kv.Put(ctx, &etcdserverpb.PutRequest{Key: fmt.Appendf(nil, "mapless-%02d", i%10), Value: []byte{byte(i)}})
		require.NoError(t, err)
		return resp.Header.Revision
	}
	for i := range 200 {
		put(i)
	}
	store.compactionBatchSize = 10000
	store.compactionInterval = 10 * time.Second
	c := put(200)
	require.NoError(t, store.SetCompactedRevision(ctx, c))
	retainAllForTest(t, ctx, be, c)
	require.NoError(t, store.compactFencedRows(ctx))
	require.NotNil(t, store.fencedMap)
	for _, stream := range store.fencedStreams {
		require.True(t, stream.mapped, "the pass used the map")
		stream.batch = 5000 // as if grown on the map path
	}
	for i := range 200 {
		put(i)
	}
	c = put(200)
	require.NoError(t, store.SetCompactedRevision(ctx, c))
	retainAllForTest(t, ctx, be, c)
	store.fencedMapBackoff = 1 // this pass runs without a map
	var mu sync.Mutex
	var seen []int
	store.fencedBatchHook = func(stream *fencedStream, phase string) error {
		if phase == "select" {
			mu.Lock()
			seen = append(seen, stream.batch)
			mu.Unlock()
		}
		return nil
	}
	defer func() { store.fencedBatchHook = nil }()
	require.NoError(t, store.compactFencedRows(ctx))
	require.NotEmpty(t, seen)
	for _, batch := range seen {
		require.Equal(t, initialFencedSelectionBatch, batch, "a mapless batch starts at the initial size")
	}
	for _, stream := range store.fencedStreams {
		require.False(t, stream.mapped)
	}
}

// A map that succeeds but takes longer than the pass budget (yet less than
// its timeout) must still leave the pass time to delete: the budget starts
// after the map.
func testRuntimeSlowMap(t *testing.T, ctx context.Context, store *Store, kv etcdserverpb.KVClient, be *postgres.Backend) {
	if flavor := be.Features(ctx).Flavor; flavor != postgres.PGFlavorVanilla && flavor != postgres.PGFlavorCitus {
		t.Skip("the first-successor map is PostgreSQL only")
	}
	const keys = 10
	put := func(i int) int64 {
		resp, err := kv.Put(ctx, &etcdserverpb.PutRequest{Key: fmt.Appendf(nil, "slow-%02d", i%keys), Value: []byte{byte(i)}})
		require.NoError(t, err)
		return resp.Header.Revision
	}
	store.compactionInterval = time.Second // 500 ms budget, 1 s map timeout
	store.fencedMapDelay = 700 * time.Millisecond
	defer func() { store.fencedMapDelay = 0 }()
	before := store.compactionDeletedTotal.Load()
	fallbacks := store.compactionMapFallbacks.Load()
	var c int64
	for pass := range 3 {
		for i := range 40 {
			c = put(pass*40 + i)
		}
		require.NoError(t, store.SetCompactedRevision(ctx, c))
		retainAllForTest(t, ctx, be, c)
		require.NoError(t, store.compactFencedRows(ctx))
		require.Equal(t, c, store.fencedMapC, "the slow map succeeded")
	}
	require.Equal(t, fallbacks, store.compactionMapFallbacks.Load(), "a slow map is not a failure")
	require.Positive(t, store.compactionDeletedTotal.Load()-before, "compaction must make progress")
	// Events kv_latest protected when a stream first passed them wait for a
	// revisit; let it come at once, still with the slow map.
	store.fencedRevisitEvery = time.Nanosecond
	defer func() { store.fencedRevisitEvery = 0 }()
	for range 2 {
		require.NoError(t, store.compactFencedRows(ctx))
	}
	require.LessOrEqual(t, countEvents(t, ctx, be, "slow-", 0, c), 2*keys, "no event is stranded below the compacted revision")
	requirePrevValuesKept(t, ctx, be, c)
}
