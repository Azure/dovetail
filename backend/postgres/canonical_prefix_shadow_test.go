// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"os"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"
)

func TestSortSearchRevision(t *testing.T) {
	t.Parallel()
	events := []CanonicalShadowEvent{{Revision: 2}, {Revision: 2}, {Revision: 4}, {Revision: 5}}
	require.Equal(t, 0, sortSearchRevision(events, 2))
	require.Equal(t, 2, sortSearchRevision(events, 3))
	require.Equal(t, 2, sortSearchRevision(events, 4))
	require.Equal(t, 4, sortSearchRevision(events, 6))
}

func TestCanonicalShadowPostgresLifecycle(t *testing.T) {
	if testing.Short() {
		t.Skip("requires PostgreSQL")
	}
	dsn := os.Getenv("TEST_POSTGRES_DSN")
	if dsn == "" {
		dsn = "host=127.0.0.1 port=5432 user=postgres password=postgres dbname=dovetail sslmode=disable"
	}
	be, err := NewBackend(dsn, PoolConfig{WriteMaxConns: 1, ReadMaxConns: 1})
	if err != nil {
		t.Skipf("unable to create PostgreSQL backend: %v", err)
	}
	defer be.Close()
	ctx := context.Background()
	if err := be.GetPool().Ping(ctx); err != nil {
		t.Skipf("unable to ping PostgreSQL: %v", err)
	}

	conn, err := be.GetReadPool().Acquire(ctx)
	require.NoError(t, err)
	_, err = conn.Exec(ctx, `
		CREATE TEMP TABLE kv_compaction (id int PRIMARY KEY, compacted_revision bigint NOT NULL);
		CREATE TEMP TABLE kv_latest (
			key bytea PRIMARY KEY, event_id bigint, revision bigint, mod_revision bigint,
			create_revision bigint, lease_id bigint, version bigint, event_type smallint,
			value bytea, prev_event_id bigint
		);
		CREATE TEMP TABLE kv_events (
			revision bigint, event_id bigint, key bytea, event_type smallint, version bigint,
			value bytea, PRIMARY KEY(revision,event_id)
		);
		INSERT INTO kv_compaction VALUES (1,0);
		INSERT INTO kv_latest VALUES
			('/registry/pods/default/a',1,1,1,1,0,1,0,'a',0),
			('/registry/pods/default/b',2,2,2,2,0,1,0,'b',0),
			('/registry/pods/default/future',3,3,3,3,0,1,0,'future',0);
		INSERT INTO kv_events VALUES
			(1,1,'/registry/pods/default/a',0,1,'a'),
			(2,2,'/registry/pods/default/b',0,1,'b'),
			(3,3,'/registry/pods/default/future',0,1,'future');
	`)
	require.NoError(t, err)

	// Keep the backend's read pool pinned to this connection so every operation
	// sees the session-local fixture tables.
	conn.Release()
	rangeRoot := CanonicalShadowRange{Start: []byte("/registry/"), End: []byte("/registry0")}
	var keys []string
	require.NoError(t, be.PrimeCanonicalShadow(ctx, 2, []CanonicalShadowRange{rangeRoot}, func(key []byte) error {
		keys = append(keys, string(key))
		return nil
	}))
	require.Equal(t, []string{"/registry/pods/default/a", "/registry/pods/default/b"}, keys)
	count, err := be.CountCanonicalShadowAtRevision(ctx, 2, rangeRoot)
	require.NoError(t, err)
	require.Equal(t, int64(2), count)

	poolConn, err := be.readPool.Acquire(ctx)
	require.NoError(t, err)
	_, err = poolConn.Exec(ctx, `
		INSERT INTO kv_events VALUES
			(4,4,'/registry/pods/default/a',1,2,NULL),
			(4,7,'/registry/pods/default/b',0,2,'b-updated'),
			(5,5,'/registry/pods/default/c',0,1,'c'),
			(5,6,'/registry/pods/default/d',0,1,'d');
	`)
	poolConn.Release()
	require.NoError(t, err)
	page, err := be.ReadCanonicalShadowPage(ctx, 2, 5, []CanonicalShadowRange{rangeRoot}, 2)
	require.NoError(t, err)
	require.False(t, page.CaughtUp)
	require.Equal(t, int64(4), page.CompleteThrough)
	require.Len(t, page.Events, 2)
	require.Equal(t, EventTypePut, page.Events[0].EventType)
	require.Equal(t, EventTypeDelete, page.Events[1].EventType)
	for _, event := range page.Events {
		require.False(t, event.EventID == 7, "version>1 updates must not be replayed")
	}

	_, err = be.ReadCanonicalShadowPage(ctx, 4, 5, []CanonicalShadowRange{rangeRoot}, 1)
	require.ErrorIs(t, err, ErrCanonicalShadowRevisionTooLarge)

	poolConn, err = be.readPool.Acquire(ctx)
	require.NoError(t, err)
	_, err = poolConn.Exec(ctx, `
		INSERT INTO kv_latest VALUES
			('/registry/pods/default/recreated',7,7,7,7,0,1,0,'recreated',2)
	`)
	poolConn.Release()
	require.NoError(t, err)
	require.ErrorIs(t, be.PrimeCanonicalShadow(ctx, 2, []CanonicalShadowRange{rangeRoot}, func([]byte) error { return nil }), ErrCanonicalShadowInvalidEvent)
	_, err = be.CountCanonicalShadowAtRevision(ctx, 2, rangeRoot)
	require.ErrorIs(t, err, ErrCanonicalShadowInvalidEvent)

	poolConn, err = be.readPool.Acquire(ctx)
	require.NoError(t, err)
	_, err = poolConn.Exec(ctx, `
		DELETE FROM kv_latest WHERE key = '/registry/pods/default/recreated';
		UPDATE kv_latest SET version = NULL WHERE key = '/registry/pods/default/a';
	`)
	poolConn.Release()
	require.NoError(t, err)
	require.ErrorIs(t, be.PrimeCanonicalShadow(ctx, 2, []CanonicalShadowRange{rangeRoot}, func([]byte) error { return nil }), ErrCanonicalShadowInvalidEvent)
	_, err = be.CountCanonicalShadowAtRevision(ctx, 2, rangeRoot)
	require.ErrorIs(t, err, ErrCanonicalShadowInvalidEvent)

	poolConn, err = be.readPool.Acquire(ctx)
	require.NoError(t, err)
	_, err = poolConn.Exec(ctx, `INSERT INTO kv_events VALUES (6,8,'/registry/pods/default/invalid',0,NULL,'invalid')`)
	poolConn.Release()
	require.NoError(t, err)
	_, err = be.ReadCanonicalShadowPage(ctx, 5, 6, []CanonicalShadowRange{rangeRoot}, 10)
	require.ErrorIs(t, err, ErrCanonicalShadowInvalidEvent)

	poolConn, err = be.readPool.Acquire(ctx)
	require.NoError(t, err)
	_, err = poolConn.Exec(ctx, `UPDATE kv_compaction SET compacted_revision=5 WHERE id=1`)
	poolConn.Release()
	require.NoError(t, err)
	_, err = be.ReadCanonicalShadowPage(ctx, 2, 5, []CanonicalShadowRange{rangeRoot}, 10)
	require.ErrorIs(t, err, ErrCanonicalShadowCompacted)

}

func TestCanonicalShadowRevisionZeroRequiresEmptyDatabase(t *testing.T) {
	if testing.Short() {
		t.Skip("requires PostgreSQL")
	}
	dsn := os.Getenv("TEST_POSTGRES_DSN")
	if dsn == "" {
		dsn = "host=127.0.0.1 port=5432 user=postgres password=postgres dbname=dovetail sslmode=disable"
	}
	be, err := NewBackend(dsn, PoolConfig{WriteMaxConns: 1, ReadMaxConns: 1})
	if err != nil {
		t.Skipf("unable to create PostgreSQL backend: %v", err)
	}
	defer be.Close()
	ctx := context.Background()
	if err := be.GetPool().Ping(ctx); err != nil {
		t.Skipf("unable to ping PostgreSQL: %v", err)
	}
	conn, err := be.GetReadPool().Acquire(ctx)
	require.NoError(t, err)
	_, err = conn.Exec(ctx, `
		CREATE TEMP TABLE kv_compaction (id int PRIMARY KEY, compacted_revision bigint NOT NULL);
		CREATE TEMP TABLE kv_latest (key bytea, event_type smallint);
		CREATE TEMP TABLE kv_events (revision bigint);
		INSERT INTO kv_compaction VALUES (1,0);
	`)
	require.NoError(t, err)
	conn.Release()

	keyRange := CanonicalShadowRange{Start: []byte("/registry/"), End: []byte("/registry0")}
	visited := false
	require.NoError(t, be.PrimeCanonicalShadow(ctx, 0, []CanonicalShadowRange{keyRange}, func([]byte) error {
		visited = true
		return nil
	}))
	require.False(t, visited)

	conn, err = be.GetReadPool().Acquire(ctx)
	require.NoError(t, err)
	_, err = conn.Exec(ctx, `INSERT INTO kv_events VALUES (1)`)
	conn.Release()
	require.NoError(t, err)
	require.ErrorIs(t, be.PrimeCanonicalShadow(ctx, 0, []CanonicalShadowRange{keyRange}, func([]byte) error { return nil }), ErrCanonicalShadowInvalidEvent)

	conn, err = be.GetReadPool().Acquire(ctx)
	require.NoError(t, err)
	_, err = conn.Exec(ctx, `DELETE FROM kv_events; INSERT INTO kv_latest VALUES ('tombstone', 1)`)
	conn.Release()
	require.NoError(t, err)
	require.ErrorIs(t, be.PrimeCanonicalShadow(ctx, 0, []CanonicalShadowRange{keyRange}, func([]byte) error { return nil }), ErrCanonicalShadowInvalidEvent)
}

func TestShadowRangePredicate(t *testing.T) {
	t.Parallel()
	query, args := shadowRangePredicate("e", []CanonicalShadowRange{
		{Start: []byte("a"), End: []byte("b")},
		{Start: []byte("x"), End: []byte("z")},
	}, 3)
	require.Equal(t, "((e.key >= $3 AND e.key < $4) OR (e.key >= $5 AND e.key < $6))", query)
	require.Equal(t, []any{[]byte("a"), []byte("b"), []byte("x"), []byte("z")}, args)
}

func TestCanonicalShadowEventTypes(t *testing.T) {
	t.Parallel()
	require.Equal(t, backend.EventTypePut, CanonicalShadowEvent{EventType: backend.EventTypePut}.EventType)
	require.Equal(t, backend.EventTypeDelete, CanonicalShadowEvent{EventType: backend.EventTypeDelete}.EventType)
}
