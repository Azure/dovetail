// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/backend/postgres"
	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
)

// testRuntimeTombstoneOrder checks that compaction never leaves a deleted
// key's older put without the tombstone after it. Reads at a revision at or
// after the compacted one take the key's last event at or before it from
// kv_events: the historical range and count queries, and kv_latest rows
// ahead of the revision read (a key made live again since, or a write past
// the read watermark). With the tombstone gone first they found the put and
// showed the deleted key again.
//
// held stops the put's partition stream before its delete, as when a pass
// ends before that stream reaches it; otherwise the put's stream has
// already passed the put while it was still protected (the natural case,
// on every flavour), so only a later revisit deletes it. probed runs the
// natural case on one stream over kv_events whose statements leave tombstone
// order to probeTombstoneOrder, as on CockroachDB and YugabyteDB, so that
// PostgreSQL covers that path too (with the first-successor map).
func testRuntimeTombstoneOrder(t *testing.T, ctx context.Context, store *Store, kv etcdserverpb.KVClient, be *postgres.Backend, held, probed bool) {
	if be.KVEventsRangePartitioned() {
		// A range leaf spans at least 2^20 revisions, so a key's put and
		// tombstone written together never land in different partitions.
		t.Skip("needs a key's put and tombstone in different hash partitions")
	}
	vanilla := be.Features(ctx).Flavor == postgres.PGFlavorVanilla
	if held && !vanilla {
		t.Skip("per-partition streams are vanilla only")
	}
	if probed {
		tables := productionCompactionTables
		tables.probeTombstoneOrder = true
		store.fencedStreams = []*fencedStream{{tables: tables}}
	}
	const prefix, end = "zombie/", "zombie0"
	partitionOf := func(key []byte, revision int64) string {
		t.Helper()
		var name string
		require.NoError(t, be.GetPool().QueryRow(ctx, `SELECT tableoid::regclass::text FROM kv_events WHERE key = $1 AND revision = $2`, key, revision).Scan(&name))
		return name
	}
	var key []byte
	var putRev, delRev int64
	var putPartition string
	for i := 0; ; i++ {
		require.Less(t, i, 50, "no key with its put and tombstone in different partitions")
		key = fmt.Appendf(nil, "%s%02d", prefix, i)
		_, err := kv.Put(ctx, &etcdserverpb.PutRequest{Key: key, Value: []byte("first")})
		require.NoError(t, err)
		p, err := kv.Put(ctx, &etcdserverpb.PutRequest{Key: key, Value: []byte("alive")})
		require.NoError(t, err)
		d, err := kv.DeleteRange(ctx, &etcdserverpb.DeleteRangeRequest{Key: key})
		require.NoError(t, err)
		putRev, delRev = p.Header.Revision, d.Header.Revision
		if !vanilla {
			break
		}
		if putPartition = partitionOf(key, putRev); putPartition != partitionOf(key, delRev) {
			break
		}
	}
	if !held {
		// At the tombstone's revision the put is the previous value of the
		// key's first event at or after it, so streams pass it, protected.
		require.NoError(t, store.SetCompactedRevision(ctx, delRev))
		for range 2 {
			require.NoError(t, store.compactFencedRows(ctx))
		}
	}
	after, err := kv.Put(ctx, &etcdserverpb.PutRequest{Key: []byte("zombie-after"), Value: []byte("v")})
	require.NoError(t, err)
	compacted := after.Header.Revision
	require.NoError(t, store.SetCompactedRevision(ctx, compacted))

	left := func() (puts, tombstones int) {
		t.Helper()
		require.NoError(t, be.GetPool().QueryRow(ctx, `SELECT count(*) FILTER (WHERE revision = $2), count(*) FILTER (WHERE revision = $3) FROM kv_events WHERE key = $1`,
			key, putRev, delRev).Scan(&puts, &tombstones))
		return puts, tombstones
	}
	requireOrdered := func(when string) {
		t.Helper()
		puts, tombstones := left()
		require.False(t, puts > 0 && tombstones == 0, "%s: the tombstone was deleted before the put", when)
	}
	if held {
		store.fencedBatchHook = func(stream *fencedStream, phase string) error {
			if phase == "delete" && stream.tables.candidateRelation() == `"public".`+pgQuote(putPartition) {
				return errors.New("held: the stream has not reached this batch")
			}
			return nil
		}
	}
	err = store.compactFencedRows(ctx)
	store.fencedBatchHook = nil
	if !held {
		require.NoError(t, err)
	}
	puts, tombstones := left()
	require.Equal(t, 1, puts, "the put is left for a later pass")
	requireOrdered("after the pass")
	require.Equal(t, 1, tombstones)

	requireDeleted := func(when string) {
		t.Helper()
		for _, req := range []*etcdserverpb.RangeRequest{
			{Key: []byte(prefix), RangeEnd: []byte(end), Revision: compacted},
			{Key: []byte(prefix), RangeEnd: []byte(end), Revision: compacted, SortTarget: etcdserverpb.RangeRequest_MOD},
			{Key: []byte(prefix), RangeEnd: []byte(end), Revision: compacted, SortOrder: etcdserverpb.RangeRequest_DESCEND},
			{Key: []byte(prefix), RangeEnd: []byte(end), Revision: compacted, SortTarget: etcdserverpb.RangeRequest_MOD, CountOnly: true},
			{Key: key, Revision: compacted},
		} {
			resp, err := kv.Range(ctx, req)
			require.NoError(t, err)
			require.Empty(t, resp.Kvs, "%s: %v shows the deleted key", when, req)
			require.Zero(t, resp.Count, "%s: %v counts the deleted key", when, req)
		}
	}
	requireDeleted("before recreation")

	// The key is live again above the compacted revision: reads at the
	// compacted revision, and latest reads whose watermark has not reached
	// the new write yet, look up its last event at or before their revision.
	reborn, err := kv.Put(ctx, &etcdserverpb.PutRequest{Key: key, Value: []byte("reborn")})
	require.NoError(t, err)
	require.Greater(t, reborn.Header.Revision, compacted)
	requireDeleted("after recreation")
	rows, count, _, err := be.RangeLatestDirect(ctx, &backend.RangeQueryOptions{StartKey: []byte(prefix), EndKey: []byte(end)}, compacted)
	require.NoError(t, err)
	require.Empty(t, rows, "a latest read with its watermark at %d shows the deleted key", compacted)
	require.Zero(t, count)

	// Revisits delete the put, and only then the tombstone.
	store.fencedRevisitEvery = time.Nanosecond
	defer func() { store.fencedRevisitEvery = 0 }()
	for pass := range 4 {
		require.NoError(t, store.compactFencedRows(ctx))
		requireOrdered(fmt.Sprintf("revisit %d", pass))
	}
	puts, tombstones = left()
	require.Zero(t, puts+tombstones, "both events are eventually compacted")
	requireDeleted("after compaction")
}

// pgQuote quotes a PostgreSQL identifier.
func pgQuote(name string) string { return `"` + name + `"` }
