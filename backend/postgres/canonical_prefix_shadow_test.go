// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"
)

func TestCanonicalShadowPostgresCurrentPrime(t *testing.T) {
	if testing.Short() {
		t.Skip("requires PostgreSQL")
	}
	be := canonicalShadowTestBackend(t)
	ctx := context.Background()
	conn, err := be.GetReadPool().Acquire(ctx)
	require.NoError(t, err)
	_, err = conn.Exec(ctx, `
		CREATE TEMP TABLE kv_latest (key bytea PRIMARY KEY, event_type smallint);
		CREATE TEMP TABLE kv_events (revision bigint);
		INSERT INTO kv_events VALUES (7);
		INSERT INTO kv_latest VALUES
			('/registry/pods/default/a',0),
			('/registry/pods/default/deleted',1),
			('/outside/key',0);
	`)
	conn.Release()
	require.NoError(t, err)

	keyRange := CanonicalShadowRange{Start: []byte("/registry/"), End: []byte("/registry0")}
	var keys []string
	revision, counts, err := be.PrimeCurrentCanonicalShadow(ctx, []CanonicalShadowRange{keyRange}, func(key []byte) error {
		keys = append(keys, string(key))
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, int64(7), revision)
	require.Equal(t, []int64{1}, counts)
	require.Equal(t, []string{"/registry/pods/default/a"}, keys)
}

func TestCommitBatchReturnsAuthoritativeLiveTransitions(t *testing.T) {
	if testing.Short() {
		t.Skip("requires PostgreSQL")
	}
	be := canonicalShadowTestBackend(t)
	ctx := context.Background()
	key := []byte(fmt.Sprintf("/registry/pods/default/regular-%d", time.Now().UnixNano()))
	cleanupCanonicalShadowTestKey(t, be, key)

	commit := func(revision int64, deleteEvent bool) backend.LiveTransition {
		txn, err := be.Begin(ctx)
		require.NoError(t, err)
		result, err := txn.CommitBatch(ctx, &backend.CommitBatchRequest{
			TrackLiveTransitions: true,
			Events: []backend.EventWrite{{
				Key: key, Value: []byte("v"), Revision: revision,
				CreateRevision: revision, ModRevision: revision, Version: revision, IsDelete: deleteEvent,
			}},
		})
		require.NoError(t, err)
		require.Len(t, result.LiveTransitions, 1)
		return result.LiveTransitions[0]
	}

	created := commit(1, false)
	require.False(t, created.WasLive)
	require.True(t, created.IsLive)
	updated := commit(2, false)
	require.True(t, updated.WasLive)
	require.True(t, updated.IsLive)
	deleted := commit(3, true)
	require.True(t, deleted.WasLive)
	require.False(t, deleted.IsLive)
	recreated := commit(4, false)
	require.False(t, recreated.WasLive)
	require.True(t, recreated.IsLive)
}

func TestPipelinedCommitBatchReturnsAuthoritativeLiveTransitions(t *testing.T) {
	if testing.Short() {
		t.Skip("requires PostgreSQL")
	}
	be := canonicalShadowTestBackend(t)
	ctx := context.Background()
	key := []byte(fmt.Sprintf("/registry/pods/default/pipelined-%d", time.Now().UnixNano()))
	cleanupCanonicalShadowTestKey(t, be, key)
	transition := func(revision int64, deleteEvent bool) backend.LiveTransition {
		txn, err := be.BeginPipelined(ctx)
		require.NoError(t, err)
		defer txn.Release()
		result, err := txn.CommitBatch(ctx, &backend.CommitBatchRequest{
			TrackLiveTransitions: true,
			Events: []backend.EventWrite{{
				Key: key, Value: []byte("v"), Revision: revision,
				CreateRevision: revision, ModRevision: revision, Version: revision, IsDelete: deleteEvent,
			}},
		})
		require.NoError(t, err)
		require.Len(t, result.LiveTransitions, 1)
		return result.LiveTransitions[0]
	}
	require.Equal(t, backend.LiveTransition{Revision: 101, Key: key, IsLive: true}, transition(101, false))
	require.Equal(t, backend.LiveTransition{Revision: 102, Key: key, WasLive: true}, transition(102, true))
}

func TestConcurrentTrackedCreatesReportOneCreate(t *testing.T) {
	if testing.Short() {
		t.Skip("requires PostgreSQL")
	}
	be := canonicalShadowTestBackend(t)
	ctx := context.Background()
	key := []byte(fmt.Sprintf("/registry/pods/default/concurrent-%d", time.Now().UnixNano()))
	cleanupCanonicalShadowTestKey(t, be, key)
	start := make(chan struct{})
	results := make(chan backend.LiveTransition, 2)
	errs := make(chan error, 2)
	for revision := int64(201); revision <= 202; revision++ {
		go func(revision int64) {
			txn, err := be.Begin(ctx)
			if err != nil {
				errs <- err
				return
			}
			<-start
			result, err := txn.CommitBatch(ctx, &backend.CommitBatchRequest{
				TrackLiveTransitions: true,
				Events:               []backend.EventWrite{{Key: key, Revision: revision, CreateRevision: revision, ModRevision: revision, Version: 1}},
			})
			if err != nil {
				errs <- err
				return
			}
			results <- result.LiveTransitions[0]
		}(revision)
	}
	close(start)
	var creates int
	for range 2 {
		select {
		case err := <-errs:
			require.NoError(t, err)
		case transition := <-results:
			if !transition.WasLive && transition.IsLive {
				creates++
			}
		}
	}
	require.Equal(t, 1, creates)
}

func cleanupCanonicalShadowTestKey(t *testing.T, be *Backend, key []byte) {
	t.Helper()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		// One statement per Exec: with arguments, pgx uses the extended
		// protocol, which rejects multiple commands in one statement.
		for _, table := range []string{"kv_key_leases", "kv_latest", "kv_events"} {
			_, err := be.GetPool().Exec(ctx, `DELETE FROM `+table+` WHERE key = $1`, key)
			require.NoError(t, err, "clean up %s", table)
		}
	})
}

func canonicalShadowTestBackend(t *testing.T) *Backend {
	t.Helper()
	dsn := os.Getenv("TEST_POSTGRES_DSN")
	if dsn == "" {
		dsn = "host=127.0.0.1 port=5432 user=postgres password=postgres dbname=dovetail sslmode=disable"
	}
	be, err := NewBackend(dsn, PoolConfig{WriteMaxConns: 2, ReadMaxConns: 1})
	if err != nil {
		t.Skipf("unable to create PostgreSQL backend: %v", err)
	}
	t.Cleanup(func() { be.Close() })
	if err := be.GetPool().Ping(context.Background()); err != nil {
		t.Skipf("unable to ping PostgreSQL: %v", err)
	}
	return be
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
