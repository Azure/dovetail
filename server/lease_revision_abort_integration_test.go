// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"errors"
	"net/url"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/backend/postgres"
	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
)

// abortingRevisionClient passes every call through to the term's client.
// After the first allocation it runs onFirstAllocate, which makes a
// conflicting write so that the attempt holding the reservation aborts.
type abortingRevisionClient struct {
	FencedRevisionClient
	onFirstAllocate func()
	once            sync.Once
	mu              sync.Mutex
	allocations     []backend.RevisionReservation
	retires         atomic.Int32
}

func (c *abortingRevisionClient) Allocate(ctx context.Context, count int64) (backend.RevisionReservation, error) {
	r, err := c.FencedRevisionClient.Allocate(ctx, count)
	if err != nil {
		return r, err
	}
	c.mu.Lock()
	c.allocations = append(c.allocations, r)
	c.mu.Unlock()
	c.once.Do(c.onFirstAllocate)
	return r, nil
}

func (c *abortingRevisionClient) Retire(ctx context.Context) error {
	c.retires.Add(1)
	return c.FencedRevisionClient.Retire(ctx)
}

func (c *abortingRevisionClient) reservations() []backend.RevisionReservation {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]backend.RevisionReservation(nil), c.allocations...)
}

// TestFencedLeaseMutationAbortAfterAllocate races a lease revoke, and an
// expiry sub-batch, with a Put to one of the lease's keys that commits after
// the mutation has read its keys and allocated its revisions. The mutation's
// COMMIT then fails validation and the attempt aborts. The revisions it
// allocated must still be completed: a leaked revision would hold the
// watermark until the stuck-watermark timeout retires the term, stalling
// every later write. The timeout is set far beyond the test's deadlines.
func TestFencedLeaseMutationAbortAfterAllocate(t *testing.T) {
	if testing.Short() {
		t.Skip("requires disposable PostgreSQL")
	}
	dsn := os.Getenv("DOVETAIL_REVISION_TEST_DSN")
	if dsn == "" {
		t.Skip("set DOVETAIL_REVISION_TEST_DSN")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	admin, err := pgx.Connect(ctx, dsn)
	require.NoError(t, err)
	defer admin.Close(context.Background())
	name := "lease_abort_" + uuid.NewString()
	_, err = admin.Exec(ctx, "CREATE DATABASE "+pgx.Identifier{name}.Sanitize())
	require.NoError(t, err)
	defer func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cleanupCancel()
		_, err := admin.Exec(cleanupCtx, "DROP DATABASE "+pgx.Identifier{name}.Sanitize()+" WITH (FORCE)")
		require.NoError(t, err)
	}()
	databaseDSN := dsn + " database=" + name
	if len(dsn) >= 8 && dsn[:8] == "postgres" {
		parsed, err := url.Parse(dsn)
		require.NoError(t, err)
		parsed.Path = "/" + name
		databaseDSN = parsed.String()
	}

	be, err := postgres.NewBackend(databaseDSN, postgres.PoolConfig{WriteMaxConns: 6, ReadMaxConns: 6, LeasePoolMaxConns: 2})
	require.NoError(t, err)
	manager, err := postgres.NewRevisionCoordinator(ctx, be.GetControlPool(), backend.RevisionExecutionLimits{MaxStatements: 21, StatementTimeout: 30 * time.Second, IdleTimeout: 30 * time.Second})
	require.NoError(t, err)
	_, err = manager.BootstrapRevisionFencing(ctx, true)
	require.NoError(t, err)
	require.NoError(t, be.RefreshRevisionFencingConnections(true))
	s, err := NewServer(&Options{Backend: be, ListenAddress: "127.0.0.1:0", NotifyMode: "poll", CompactionInterval: -1,
		MaxRequestBytes: 1572864, WatchSendWorkers: -1, StuckWatermarkTimeout: 10 * time.Minute,
		LeaderElection: &LeaderElectionConfig{GRPCAddress: "127.0.0.1:0"}})
	require.NoError(t, err)
	require.NoError(t, s.Open(ctx))
	conn, err := grpc.NewClient(s.ListenAddress(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer func() {
		require.NoError(t, errors.Join(conn.Close(), s.Close(), be.Close()))
	}()
	kv := etcdserverpb.NewKVClient(conn)
	leases := etcdserverpb.NewLeaseClient(conn)
	store := s.store.(*Store)
	inspect, err := pgx.Connect(ctx, databaseDSN)
	require.NoError(t, err)
	defer inspect.Close(context.Background())

	grant := func() int64 {
		t.Helper()
		lease, err := leases.LeaseGrant(ctx, &etcdserverpb.LeaseGrantRequest{TTL: 3600})
		require.NoError(t, err)
		return lease.ID
	}
	put := func(ctx context.Context, key, value string, lease int64) (int64, error) {
		resp, err := kv.Put(ctx, &etcdserverpb.PutRequest{Key: []byte(key), Value: []byte(value), Lease: lease})
		if err != nil {
			return 0, err
		}
		return resp.Header.Revision, nil
	}
	mustPut := func(key string, lease int64) {
		t.Helper()
		_, err := put(ctx, key, "v", lease)
		require.NoError(t, err)
	}

	// run performs mutate under a handle whose first allocation is followed
	// by a Put of conflictKey. The Put is asynchronous: it commits at once,
	// but only becomes visible once the aborted attempt's revisions are
	// completed. It returns the client and the Put's revision.
	run := func(t *testing.T, conflictKey string, conflictLease int64, mutate func(context.Context) error) (*abortingRevisionClient, int64) {
		t.Helper()
		h, err := store.captureRevisionRuntime(ctx)
		require.NoError(t, err)
		type putResult struct {
			revision int64
			err      error
		}
		putDone := make(chan putResult, 1)
		var wg sync.WaitGroup
		defer wg.Wait()
		client := &abortingRevisionClient{FencedRevisionClient: h.Client}
		client.onFirstAllocate = func() {
			wg.Go(func() {
				putCtx, putCancel := context.WithTimeout(ctx, 10*time.Second)
				defer putCancel()
				revision, err := put(putCtx, conflictKey, "conflict", conflictLease)
				putDone <- putResult{revision, err}
			})
			// Return only once the conflicting write has committed, so the
			// attempt that holds this reservation must fail validation.
			require.Eventually(t, func() bool {
				var value []byte
				err := inspect.QueryRow(ctx, `SELECT e.value FROM kv_latest l JOIN kv_events e ON e.event_id = l.event_id WHERE l.key = $1`, []byte(conflictKey)).Scan(&value)
				return err == nil && string(value) == "conflict"
			}, 10*time.Second, 5*time.Millisecond)
		}
		wrapped := h
		wrapped.Client = client
		mutateCtx, mutateCancel := context.WithTimeout(context.WithValue(ctx, revisionRuntimeContextKey{}, wrapped), 10*time.Second)
		defer mutateCancel()
		require.NoError(t, mutate(mutateCtx), "the mutation retries after the abort and succeeds")
		if len(client.reservations()) == 0 {
			return client, 0 // Nothing left to delete: the reaper got there first.
		}
		var conflict putResult
		select {
		case conflict = <-putDone:
		case <-time.After(5 * time.Second):
			t.Fatal("the conflicting Put did not become visible: the aborted attempt leaked its revisions")
		}
		require.NoError(t, conflict.err)
		reservations := client.reservations()
		require.GreaterOrEqual(t, len(reservations), 2, "the first attempt aborted and a retry allocated again")
		require.Less(t, reservations[0].EndExclusive-1, conflict.revision, "the conflicting write follows the aborted reservation")
		require.Zero(t, client.retires.Load(), "an aborted attempt must not retire the term")
		after, err := store.captureRevisionRuntime(ctx)
		require.NoError(t, err)
		require.Equal(t, h.Token, after.Token, "no recovery replaced the term")
		// Later writes are visible promptly, past every allocated revision.
		laterCtx, laterCancel := context.WithTimeout(ctx, 5*time.Second)
		defer laterCancel()
		later, err := put(laterCtx, "later/"+conflictKey, "v", 0)
		require.NoError(t, err)
		last := reservations[len(reservations)-1]
		require.Greater(t, later, last.EndExclusive-1)
		read, err := kv.Range(laterCtx, &etcdserverpb.RangeRequest{Key: []byte("later/" + conflictKey)})
		require.NoError(t, err)
		require.GreaterOrEqual(t, read.Header.Revision, later)
		return client, conflict.revision
	}

	// The conflicting Put stands for a write from another instance: the
	// mutation runs on a server without this one's command queue, so the
	// Put does not wait for the mutation's key ownership (see keyOwnership)
	// and commits after the mutation allocated.
	other := &Server{store: s.store, opts: s.opts, clusterInfo: s.clusterInfo, broadcaster: s.broadcaster}

	t.Run("Revoke", func(t *testing.T) {
		lease := grant()
		mustPut("revoke/a", lease)
		mustPut("revoke/b", lease)
		var revision int64
		client, conflictRevision := run(t, "revoke/b", lease, func(ctx context.Context) error {
			var err error
			revision, err = other.mutateFencedLeases(ctx, []int64{lease}, false)
			return err
		})
		reservations := client.reservations()
		require.Len(t, reservations, 2)
		require.Equal(t, int64(1), reservations[0].EndExclusive-reservations[0].Start)
		require.Equal(t, reservations[1].Start, revision)
		require.Greater(t, revision, conflictRevision)
		gone, err := kv.Range(ctx, &etcdserverpb.RangeRequest{Key: []byte("revoke/"), RangeEnd: []byte("revoke0")})
		require.NoError(t, err)
		require.Empty(t, gone.Kvs, "the retry deleted both keys, including the rewritten one")
	})

	t.Run("ExpirySubBatch", func(t *testing.T) {
		// The background reaper can expire these leases first; then the
		// scenario did not happen and is repeated with fresh leases.
		for attempt := range 5 {
			prefix := "expiry/" + uuid.NewString() + "/"
			ids := []int64{grant(), grant(), grant()}
			for i, id := range ids {
				for k := 0; k <= i; k++ {
					mustPut(prefix+string(rune('a'+i))+string(rune('0'+k)), id)
				}
			}
			_, err := inspect.Exec(ctx, `UPDATE kv_leases SET expires_at = now() - interval '2 seconds' WHERE lease_id = ANY($1)`, ids)
			require.NoError(t, err)
			// Detach one key of the third lease: an expired lease cannot
			// take new keys, so the conflicting Put carries no lease.
			client, _ := run(t, prefix+"c0", 0, func(ctx context.Context) error {
				_, err := other.mutateFencedLeases(ctx, ids, true)
				return err
			})
			reservations := client.reservations()
			if len(reservations) == 0 || reservations[0].EndExclusive-reservations[0].Start != int64(len(ids)) {
				t.Logf("attempt %d: the reaper raced the sub-batch; retrying", attempt)
				continue
			}
			left, err := kv.Range(ctx, &etcdserverpb.RangeRequest{Key: []byte(prefix), RangeEnd: []byte(prefix[:len(prefix)-1] + "0")})
			require.NoError(t, err)
			require.Len(t, left.Kvs, 1, "only the detached key survives expiry")
			require.Equal(t, prefix+"c0", string(left.Kvs[0].Key))
			return
		}
		t.Fatal("the reaper raced every expiry sub-batch")
	})
}
