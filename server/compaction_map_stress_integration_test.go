// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend/postgres"
	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
)

// stressKeys is the number of keys testRuntimeMapStress writes (STRESS_KEYS,
// at least 2).
var stressKeys = func() int { n, _ := strconv.Atoi(os.Getenv("STRESS_KEYS")); return max(n, 2) }()

// testRuntimeMapStress runs fenced compaction passes back to back under
// concurrent puts, deletes and two-key transactions on a few keys, and checks
// after every pass that no retained event lost its previous value and that
// kv_latest references no deleted event.
func testRuntimeMapStress(t *testing.T, ctx context.Context, store *Store, kv etcdserverpb.KVClient, be *postgres.Backend) {
	keys := stressKeys
	key := func(i int) []byte { return fmt.Appendf(nil, "stress-%02d", i) }
	// Writers and passes stop at end rather than by cancellation: a cancelled
	// in-flight write or compaction leaves an unknown outcome that retires the
	// term and fails the fixture's cleanup.
	end := time.Now().Add(10 * time.Second)
	running := func() bool { return time.Now().Before(end) && ctx.Err() == nil }
	var wg sync.WaitGroup
	var writes atomic.Int64
	for w := range 16 {
		wg.Go(func() {
			r := rand.New(rand.NewPCG(uint64(w), 7))
			for running() {
				var err error
				switch n := r.IntN(10); {
				case n < 6:
					_, err = kv.Put(ctx, &etcdserverpb.PutRequest{Key: key(r.IntN(keys)), Value: []byte{byte(n)}, PrevKv: true})
				case n < 8:
					_, err = kv.DeleteRange(ctx, &etcdserverpb.DeleteRangeRequest{Key: key(r.IntN(keys)), PrevKv: true})
				default:
					a, b := r.IntN(keys), r.IntN(keys)
					if a == b {
						b = (b + 1) % keys
					}
					_, err = kv.Txn(ctx, &etcdserverpb.TxnRequest{Success: []*etcdserverpb.RequestOp{
						{Request: &etcdserverpb.RequestOp_RequestPut{RequestPut: &etcdserverpb.PutRequest{Key: key(a), Value: []byte("t")}}},
						{Request: &etcdserverpb.RequestOp_RequestDeleteRange{RequestDeleteRange: &etcdserverpb.DeleteRangeRequest{Key: key(b)}}},
					}})
				}
				if err == nil {
					writes.Add(1)
				}
			}
		})
	}
	store.compactionBatchSize = 20
	store.compactionInterval = 100 * time.Millisecond
	var maxC int64
	passes, zero, violations := 0, 0, 0
	statAtC, statLater, statBelow := 0, 0, 0
	defer func() { t.Logf("atC=%d later=%d prevBelowAlive=%d", statAtC, statLater, statBelow) }()
	before := store.compactionDeletedTotal.Load()
	for running() {
		resp, err := kv.Range(ctx, &etcdserverpb.RangeRequest{Key: key(0)})
		if err != nil {
			continue
		}
		if rev := resp.Header.Revision - 15; rev > store.CompactedRevision() {
			_ = store.SetCompactedRevision(ctx, rev)
		}
		maxC = max(maxC, store.CompactedRevision())
		if store.CompactedRevision() <= 0 {
			zero++
		}
		passC := store.CompactedRevision()
		retainAllForTest(t, ctx, be, passC)
		if err := store.compactFencedRows(ctx); err != nil {
			t.Logf("pass error: %v", err)
		}
		var bad int
		if err := be.GetPool().QueryRow(ctx, `SELECT count(*) FROM kv_events e WHERE e.revision >= $1 AND e.prev_event_id <> 0
		AND NOT EXISTS (SELECT 1 FROM kv_events p WHERE p.event_id = e.prev_event_id)`, passC).Scan(&bad); err == nil && bad > 0 {
			violations++
		}
		var atC, atCLater int
		_ = be.GetPool().QueryRow(ctx, `SELECT count(*),
			count(*) FILTER (WHERE EXISTS (SELECT 1 FROM kv_events g WHERE g.key = f.key AND g.revision > f.revision))
			FROM kv_events f WHERE f.revision = $1`, passC).Scan(&atC, &atCLater)
		statAtC += atC
		statLater += atCLater
		passes++
	}
	wg.Wait()
	deleted := store.compactionDeletedTotal.Load() - before
	t.Logf("zero=%d writes=%d passes=%d deleted=%d maxC=%d", zero, writes.Load(), passes, deleted, maxC)
	require.Positive(t, deleted)
	require.Zero(t, violations, "passes after which a retained event's previous value was gone")
	var broken int
	require.NoError(t, be.GetPool().QueryRow(ctx, `SELECT count(*) FROM kv_events e WHERE e.revision >= $1 AND e.prev_event_id <> 0
		AND NOT EXISTS (SELECT 1 FROM kv_events p WHERE p.event_id = e.prev_event_id)`, maxC).Scan(&broken))
	require.Zero(t, broken, "retained events whose previous value was deleted")
	require.NoError(t, be.GetPool().QueryRow(ctx, `SELECT count(*) FROM kv_latest l WHERE
		NOT EXISTS (SELECT 1 FROM kv_events p WHERE p.event_id = l.event_id)
		OR (COALESCE(l.prev_event_id,0) <> 0 AND NOT EXISTS (SELECT 1 FROM kv_events p WHERE p.event_id = l.prev_event_id))`).Scan(&broken))
	require.Zero(t, broken, "kv_latest references deleted events")
}
