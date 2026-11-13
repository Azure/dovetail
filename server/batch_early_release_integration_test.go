// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/Azure/dovetail/backend/postgres"
	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
)

// A batch gives up its key ownership and in-flight slot once it has
// committed and completed, before its revisions become visible. These tests
// hold one revision allocated and incomplete, below every write they make,
// so nothing they commit becomes visible until the hole is completed.

// revisionHole is a revision allocated in the current term and not
// completed: the visible watermark cannot pass it.
type revisionHole struct {
	h        RevisionRuntimeHandle
	revision int64
}

func holdRevision(t *testing.T, ctx context.Context, s *Server) *revisionHole {
	t.Helper()
	h, err := s.store.(*Store).captureRevisionRuntime(ctx)
	require.NoError(t, err)
	reservation, err := h.Client.Allocate(ctx, 1)
	require.NoError(t, err)
	return &revisionHole{h: h, revision: reservation.Start}
}

// complete completes the hole as aborted, which lets the watermark advance.
func (r *revisionHole) complete(t *testing.T) {
	t.Helper()
	require.NoError(t, completeRevisionAttempt(r.h, nil, []int64{r.revision}))
}

// committedVersion reads the key's version in kv_latest, which a write
// changes when it commits, before it is visible; zero if the key is absent.
func committedVersion(t *testing.T, ctx context.Context, be *postgres.Backend, key string) int64 {
	t.Helper()
	var version int64
	err := be.GetControlPool().QueryRow(ctx, `SELECT COALESCE(max(version), 0) FROM kv_latest WHERE key = $1`, []byte(key)).Scan(&version)
	require.NoError(t, err)
	return version
}

func waitCommittedVersion(t *testing.T, ctx context.Context, be *postgres.Backend, key string, want int64) {
	t.Helper()
	require.Eventually(t, func() bool { return committedVersion(t, ctx, be, key) == want }, 10*time.Second, 5*time.Millisecond,
		"%s never committed version %d", key, want)
}

type kvResult struct {
	revision int64
	ok       bool // Put: always true; Txn: Succeeded
	err      error
}

func asyncPut(ctx context.Context, kv etcdserverpb.KVClient, key, value string) chan kvResult {
	out := make(chan kvResult, 1)
	go func() {
		resp, err := kv.Put(ctx, &etcdserverpb.PutRequest{Key: []byte(key), Value: []byte(value)})
		if err != nil {
			out <- kvResult{err: err}
			return
		}
		out <- kvResult{revision: resp.Header.Revision, ok: true}
	}()
	return out
}

// asyncCAS puts value if key's version is version.
func asyncCAS(ctx context.Context, kv etcdserverpb.KVClient, key string, version int64, value string) chan kvResult {
	out := make(chan kvResult, 1)
	go func() {
		resp, err := kv.Txn(ctx, &etcdserverpb.TxnRequest{
			Compare: []*etcdserverpb.Compare{{Key: []byte(key), Target: etcdserverpb.Compare_VERSION, Result: etcdserverpb.Compare_EQUAL,
				TargetUnion: &etcdserverpb.Compare_Version{Version: version}}},
			Success: []*etcdserverpb.RequestOp{{Request: &etcdserverpb.RequestOp_RequestPut{RequestPut: &etcdserverpb.PutRequest{Key: []byte(key), Value: []byte(value)}}}},
		})
		if err != nil {
			out <- kvResult{err: err}
			return
		}
		out <- kvResult{revision: resp.Header.Revision, ok: resp.Succeeded}
	}()
	return out
}

func requireUnanswered(t *testing.T, results ...chan kvResult) {
	t.Helper()
	for i, ch := range results {
		select {
		case r := <-ch:
			t.Fatalf("write %d answered before its revision was visible: %+v", i, r)
		default:
		}
	}
}

func receive(t *testing.T, ctx context.Context, ch chan kvResult) kvResult {
	t.Helper()
	select {
	case r := <-ch:
		return r
	case <-ctx.Done():
		t.Fatal("write never answered")
		return kvResult{}
	}
}

// sameKeyBehindUnpublishedWrite starts a Put of key and then a compare-and-
// swap on the version it wrote, and waits until both have committed while
// the hole keeps either from becoming visible.
func sameKeyBehindUnpublishedWrite(t *testing.T, ctx context.Context, be *postgres.Backend, kv etcdserverpb.KVClient, hole *revisionHole, key string) (put, cas chan kvResult) {
	t.Helper()
	put = asyncPut(ctx, kv, key, "v2")
	waitCommittedVersion(t, ctx, be, key, 2)
	// The CAS compares the Put's committed version: it is ordered behind the
	// Put by key ownership, which the Put gave up once it committed.
	cas = asyncCAS(ctx, kv, key, 2, "v3")
	waitCommittedVersion(t, ctx, be, key, 3)
	time.Sleep(50 * time.Millisecond)
	requireUnanswered(t, put, cas)
	return put, cas
}

func earlyReleaseServer(t *testing.T, opts Options) (context.Context, *Server, *postgres.Backend, etcdserverpb.KVClient, *grpc.ClientConn) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	t.Cleanup(cancel)
	s, be, conn := leaseOwnershipServer(t, ctx, opts)
	return ctx, s, be, etcdserverpb.NewKVClient(conn), conn
}

// TestEarlyReleaseSameKeyOrdering: a write to a key whose last write has
// committed but is not yet visible runs on that committed state, and both
// are answered, in revision order, once the watermark covers them.
func TestEarlyReleaseSameKeyOrdering(t *testing.T) {
	ctx, s, be, kv, _ := earlyReleaseServer(t, Options{})
	const key = "early-release/same-key"
	_, err := kv.Put(ctx, &etcdserverpb.PutRequest{Key: []byte(key), Value: []byte("v1")})
	require.NoError(t, err)

	hole := holdRevision(t, ctx, s)
	put, cas := sameKeyBehindUnpublishedWrite(t, ctx, be, kv, hole, key)
	hole.complete(t)

	p, c := receive(t, ctx, put), receive(t, ctx, cas)
	require.NoError(t, p.err)
	require.NoError(t, c.err)
	require.True(t, c.ok, "the CAS saw the Put's committed version")
	require.Greater(t, p.revision, hole.revision)
	require.Greater(t, c.revision, p.revision)
	got, err := kv.Range(ctx, &etcdserverpb.RangeRequest{Key: []byte(key)})
	require.NoError(t, err)
	require.Len(t, got.Kvs, 1)
	require.Equal(t, "v3", string(got.Kvs[0].Value))
	require.Equal(t, int64(3), got.Kvs[0].Version)
	at, err := kv.Range(ctx, &etcdserverpb.RangeRequest{Key: []byte(key), Revision: p.revision})
	require.NoError(t, err)
	require.Len(t, at.Kvs, 1)
	require.Equal(t, "v2", string(at.Kvs[0].Value))
}

// TestEarlyReleaseRetiredTerm: when the term retires with a committed write
// and a later write to the same key built on it both unpublished, neither
// is acknowledged as visible, and the next term exposes both, in order: the
// later write never survives without the one it read.
func TestEarlyReleaseRetiredTerm(t *testing.T) {
	ctx, s, be, kv, _ := earlyReleaseServer(t, Options{})
	const key = "early-release/retired"
	first, err := kv.Put(ctx, &etcdserverpb.PutRequest{Key: []byte(key), Value: []byte("v1")})
	require.NoError(t, err)

	hole := holdRevision(t, ctx, s)
	put, cas := sameKeyBehindUnpublishedWrite(t, ctx, be, kv, hole, key)
	retireRevisionRuntime(hole.h)

	require.Error(t, receive(t, ctx, put).err)
	require.Error(t, receive(t, ctx, cas).err)

	var got *etcdserverpb.RangeResponse
	require.Eventually(t, func() bool {
		// Reads go on at the retired term's watermark until the next term
		// publishes one past the hole.
		got, err = kv.Range(ctx, &etcdserverpb.RangeRequest{Key: []byte(key)})
		return err == nil && got.Header.Revision > hole.revision
	}, 30*time.Second, 50*time.Millisecond, "no term published past the hole")
	require.Len(t, got.Kvs, 1)
	require.Equal(t, "v3", string(got.Kvs[0].Value))
	require.Equal(t, int64(3), got.Kvs[0].Version)
	var values []string
	for rev := first.Header.Revision; rev <= got.Kvs[0].ModRevision; rev++ {
		at, err := kv.Range(ctx, &etcdserverpb.RangeRequest{Key: []byte(key), Revision: rev})
		require.NoError(t, err)
		if len(at.Kvs) == 1 && (len(values) == 0 || values[len(values)-1] != string(at.Kvs[0].Value)) {
			values = append(values, string(at.Kvs[0].Value))
		}
	}
	require.Equal(t, []string{"v1", "v2", "v3"}, values)
}

// TestEarlyReleaseVisibilityWaitBound: with one executor and one in-flight
// slot, at most visibilityWaitFactor committed batches wait for visibility
// without a slot. The next one commits and keeps the slot, and the batch
// after it does not start.
func TestEarlyReleaseVisibilityWaitBound(t *testing.T) {
	ctx, s, be, kv, _ := earlyReleaseServer(t, Options{WriteExecutors: 1, WriteMaxInflightBatches: 1})
	hole := holdRevision(t, ctx, s)
	var results []chan kvResult
	for i := range visibilityWaitFactor + 1 {
		key := fmt.Sprintf("early-release/bound/%d", i)
		results = append(results, asyncPut(ctx, kv, key, "v"))
		waitCommittedVersion(t, ctx, be, key, 1)
	}
	e := s.commandQueue.executors[0]
	require.Equal(t, visibilityWaitFactor, len(e.visibilitySem))
	require.Equal(t, 1, len(e.inFlightSem))
	blocked := "early-release/bound/blocked"
	results = append(results, asyncPut(ctx, kv, blocked, "v"))
	time.Sleep(300 * time.Millisecond)
	require.Zero(t, committedVersion(t, ctx, be, blocked), "a batch started with every visibility-wait slot taken")
	requireUnanswered(t, results...)

	hole.complete(t)
	for _, ch := range results {
		require.NoError(t, receive(t, ctx, ch).err)
	}
	require.Eventually(t, func() bool { return len(e.visibilitySem) == 0 && len(e.inFlightSem) == 0 }, 5*time.Second, 5*time.Millisecond)
}

// TestEarlyReleaseShutdownAnswersWaiters: closing the command queue answers
// a committed batch still waiting for visibility before it returns, though
// the batch no longer owns its keys.
func TestEarlyReleaseShutdownAnswersWaiters(t *testing.T) {
	ctx, s, be, kv, _ := earlyReleaseServer(t, Options{})
	hole := holdRevision(t, ctx, s)
	const key = "early-release/shutdown"
	put := asyncPut(ctx, kv, key, "v")
	waitCommittedVersion(t, ctx, be, key, 1)
	requireUnanswered(t, put)

	s.commandQueue.Close()
	for i := range s.commandQueue.executors {
		e := s.commandQueue.executors[i]
		require.Zero(t, len(e.visibilitySem), "executor %d", i)
		require.Zero(t, len(e.inFlightSem), "executor %d", i)
	}
	require.Error(t, receive(t, ctx, put).err)
	_ = completeRevisionAttempt(hole.h, nil, []int64{hole.revision})
}
