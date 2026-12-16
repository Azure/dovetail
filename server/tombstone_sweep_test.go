// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/backend/postgres"
	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
)

func TestFencedTombstonePage(t *testing.T) {
	t.Parallel()
	ctx, pool := phase1Pool(t)
	var cursor tombstoneCursor
	step := func() {
		t.Helper()
		next, err := cursor.sweep(ctx, pool, 10, 2)
		require.NoError(t, err)
		cursor = next
	}
	step()
	require.Zero(t, cursor)
	// Two live keys followed by two tombstones and one at the boundary.
	_, err := pool.Exec(ctx, `INSERT INTO kv_latest VALUES
		('a',1,0,1,0),('b',2,0,2,0),('\x6200',3,1,3,0),('c',4,1,4,0),('d',10,1,10,0)`)
	require.NoError(t, err)
	step()
	require.Equal(t, []byte{'b', 0}, cursor.start)
	require.Equal(t, []byte("d"), cursor.upper)
	var n int
	require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM kv_latest`).Scan(&n))
	require.Equal(t, 5, n, "the first page must not search past the live keys")

	// A locked tombstone is skipped. New keys on either side of the page
	// must not prevent the sweep from wrapping back to the beginning.
	writer, err := pool.Begin(ctx)
	require.NoError(t, err)
	phase1Rollback(t, writer)
	_, err = writer.Exec(ctx, `SELECT key FROM kv_latest WHERE key='c' FOR UPDATE`)
	require.NoError(t, err)
	_, err = pool.Exec(ctx, `INSERT INTO kv_latest VALUES ('A',5,1,5,0),('z',6,1,6,0)`)
	require.NoError(t, err)
	step()
	require.Equal(t, []byte{'c', 0}, cursor.start)
	require.NoError(t, writer.Commit(ctx))
	step()
	require.Zero(t, cursor)
	require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM kv_latest WHERE event_type=1`).Scan(&n))
	require.Equal(t, 4, n)
	for range 3 {
		step()
	}
	require.Zero(t, cursor)
	var remaining []string
	require.NoError(t, pool.QueryRow(ctx, `SELECT array_agg(convert_from(key,'UTF8') ORDER BY key) FROM kv_latest`).Scan(&remaining))
	require.Equal(t, []string{"a", "b", "d"}, remaining)
}

func TestFencedTombstoneCursorRequiresCommit(t *testing.T) {
	t.Parallel()
	c := newRetirementCluster(t)
	s, kv := c.start(func(store *Store) {
		store.compactionInterval = -1
		store.compactionBatchSize = 1
	})
	ctx := t.Context()
	store := s.store.(*Store)
	pool := c.be[0].GetPool()
	_, err := kv.Put(ctx, &etcdserverpb.PutRequest{Key: []byte("a")})
	require.NoError(t, err)
	_, err = kv.DeleteRange(ctx, &etcdserverpb.DeleteRangeRequest{Key: []byte("a")})
	require.NoError(t, err)
	after, err := kv.Put(ctx, &etcdserverpb.PutRequest{Key: []byte("b")})
	require.NoError(t, err)
	require.NoError(t, store.SetCompactedRevision(ctx, after.Header.Revision))
	// Fail after the page and delete have succeeded, at COMMIT itself.
	_, err = pool.Exec(ctx, `CREATE FUNCTION reject_cleanup() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN RAISE EXCEPTION 'reject cleanup' USING ERRCODE='23514'; END $$;
		CREATE CONSTRAINT TRIGGER reject_cleanup AFTER DELETE ON kv_latest
		DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION reject_cleanup()`)
	require.NoError(t, err)
	err = store.compactFencedRows(ctx)
	var stage *postgres.MetadataStageError
	require.ErrorAs(t, err, &stage)
	require.Equal(t, "commit", stage.Stage)
	var outcome *backend.RevisionOutcomeError
	require.ErrorAs(t, err, &outcome)
	require.Equal(t, backend.RevisionOutcomeAborted, outcome.Outcome)
	require.Zero(t, store.tombstones)
	_, err = pool.Exec(ctx, `DROP TRIGGER reject_cleanup ON kv_latest`)
	require.NoError(t, err)
	require.NoError(t, store.compactFencedRows(ctx))
	require.Equal(t, []byte{'a', 0}, store.tombstones.start)
	var count int
	require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM kv_latest WHERE key='a'`).Scan(&count))
	require.Zero(t, count)
}
