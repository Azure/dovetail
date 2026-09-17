// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/backend/postgres"
	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
)

func testRuntimeCompactionPeerAcknowledgment(t *testing.T, parent context.Context, a, b *Server, kv etcdserverpb.KVClient, be *postgres.Backend) {
	t.Helper()
	ctx, cancel := context.WithTimeout(parent, 5*time.Second)
	defer cancel()
	for _, s := range []*Server{a, b} {
		require.Equal(t, 10*time.Second, s.store.(*Store).watchRegistry.registryHeartbeatInterval)
	}
	put, err := kv.Put(ctx, &etcdserverpb.PutRequest{Key: []byte("compact-peer"), Value: []byte("value")})
	require.NoError(t, err)
	storeB := b.store.(*Store)
	require.NoError(t, storeB.revisionObserver.Refresh(ctx))
	before, err := storeB.revisionObserver.Discovery(ctx)
	require.NoError(t, err)
	ch := storeB.revisionObserver.Subscribe()
	defer storeB.revisionObserver.Unsubscribe(ch)
	var versionBefore int64
	require.NoError(t, be.GetPool().QueryRow(ctx, `SELECT version FROM watch_registry_version WHERE id`).Scan(&versionBefore))
	_, err = kv.Compact(ctx, &etcdserverpb.CompactionRequest{Revision: put.Header.Revision})
	require.NoError(t, err)
	select {
	case <-ch:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	after, err := storeB.revisionObserver.Discovery(ctx)
	require.NoError(t, err)
	require.Equal(t, before.State.VisibleRevision, after.State.VisibleRevision)
	require.Equal(t, put.Header.Revision, after.CompactedRevision)
	for _, s := range []*Server{a, b} {
		store := s.store.(*Store)
		require.GreaterOrEqual(t, store.CompactedRevision(), put.Header.Revision)
		// Wait for the local ACK too: Compact's contract waits only for peers.
		require.NoError(t, waitForPeerAckPredicate(ctx, nil, func(ctx context.Context) (bool, error) {
			var ack int64
			err := be.GetPool().QueryRow(ctx, `SELECT compacted_revision FROM watch_registry_ack WHERE instance_id=$1`, store.instanceID).Scan(&ack)
			return ack >= put.Header.Revision, err
		}))
	}
	var versionAfter, patterns int64
	require.NoError(t, be.GetPool().QueryRow(ctx, `SELECT version,(SELECT count(*) FROM kv_watch_registry) FROM watch_registry_version WHERE id`).Scan(&versionAfter, &patterns))
	require.Equal(t, versionBefore, versionAfter)
	require.Zero(t, patterns)
}

type compactionAckBackend struct {
	backend.Backend
	commit        func() error
	commitContext func(context.Context) error
	markers       []int64
	versions      []int64
}

func (b *compactionAckBackend) Begin(context.Context) (backend.Txn, error) {
	return &compactionAckTxn{owner: b}, nil
}

type compactionAckTxn struct {
	backend.Txn
	owner *compactionAckBackend
}

func (t *compactionAckTxn) UpdateWatchRegistryAck(_ context.Context, _ string, version, _ int64, marker int64) error {
	t.owner.markers = append(t.owner.markers, marker)
	t.owner.versions = append(t.owner.versions, version)
	return nil
}
func (t *compactionAckTxn) Commit(ctx context.Context) error {
	if t.owner.commitContext != nil {
		return t.owner.commitContext(ctx)
	}
	return t.owner.commit()
}
func (t *compactionAckTxn) Rollback() error { return nil }

func TestCompactionAckRetriesAndCapturedMarker(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		b := &compactionAckBackend{}
		s := &Store{backend: b, revisionObserver: &RevisionObserver{}}
		wr := NewWatchRegistry(s, nil, "instance")
		s.watchRegistry = wr
		wr.ctx = ctx
		calls := 0
		b.commit = func() error {
			calls++
			if calls == 1 {
				return errors.New("injected abort")
			}
			return nil
		}
		s.applyCompactedRevision(5)
		<-wr.compactionAckNotify // Simulate a lost hint before worker startup.
		wr.startCompactionAckLoop()
		synctest.Wait()
		require.Zero(t, wr.acknowledgedCompacted.Load())
		// No new marker or notification: the fixed ticker retries pending work.
		time.Sleep(100 * time.Millisecond)
		synctest.Wait()
		require.Equal(t, int64(5), wr.acknowledgedCompacted.Load())
		cancel()
		wr.wg.Wait()
		require.Equal(t, []int64{5, 5}, b.markers)
		require.Equal(t, []int64{0, 0}, b.versions)
		// A marker arriving during COMMIT must not be marked acknowledged by it.
		b.commit = func() error { s.applyCompactedRevision(7); return nil }
		require.NoError(t, wr.ackRevisionState(t.Context(), 0, 6))
		require.Equal(t, int64(6), wr.acknowledgedCompacted.Load())
		require.Equal(t, int64(7), s.CompactedRevision())
		b.commit = func() error { return nil }
		require.NoError(t, wr.ackRevisionState(t.Context(), 0, 5))
		require.Equal(t, int64(6), wr.acknowledgedCompacted.Load())
	})
}

func TestApplyCompactedRevisionMonotonic(t *testing.T) {
	t.Parallel()
	s := &Store{}
	s.watchRegistry = NewWatchRegistry(s, nil, "instance")
	var wg sync.WaitGroup
	for i := int64(1); i <= 100; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); s.applyCompactedRevision(i) }()
	}
	wg.Wait()
	s.applyCompactedRevision(20)
	require.Equal(t, int64(100), s.CompactedRevision())
	require.Len(t, s.watchRegistry.compactionAckNotify, 1)
}

func TestCompactionOnlyDiscoveryAndHints(t *testing.T) {
	t.Parallel()
	p := &observationTestProvider{d: observerTestDiscovery()}
	o, err := NewRevisionObserver(p, RevisionObserverOptions{})
	require.NoError(t, err)
	defer o.Close()
	require.NoError(t, o.Refresh(t.Context()))
	ch := o.Subscribe()
	defer o.Unsubscribe(ch)
	// Hints coalesce and carry no marker authority; no SQL runs in the callback.
	for i := 0; i < 100; i++ {
		o.RequestRefresh()
	}
	require.Len(t, o.refreshNotify, 1)
	require.Equal(t, 1, p.calls)
	p.d.CompactedRevision = 50
	require.NoError(t, o.Refresh(t.Context()))
	select {
	case <-ch:
	default:
		t.Fatal("compaction-only advance did not wake subscriber")
	}
	d, err := o.Discovery(t.Context())
	require.NoError(t, err)
	require.Equal(t, int64(100), d.State.VisibleRevision)
	require.Equal(t, int64(50), d.CompactedRevision)
	p.d.CompactedRevision = 49
	require.ErrorIs(t, o.Refresh(t.Context()), backend.ErrSchemaIncomplete)
}

type forgedCompactionNotifier struct{ Notifier }

func (forgedCompactionNotifier) Listen(_ context.Context, _ string, wake func(string)) error {
	wake("9223372036854775807")
	wake("not a revision")
	return nil
}

func TestCompactionNotificationIsOnlyHint(t *testing.T) {
	t.Parallel()
	p := &observationTestProvider{d: observerTestDiscovery()}
	o, err := NewRevisionObserver(p, RevisionObserverOptions{})
	require.NoError(t, err)
	defer o.Close()
	require.NoError(t, o.Refresh(t.Context()))
	s := &Store{revisionObserver: o, notifier: forgedCompactionNotifier{}}
	s.listenForCompactionUpdates(t.Context())
	require.Zero(t, s.CompactedRevision())
	require.Equal(t, 1, p.calls)
	require.Len(t, o.refreshNotify, 1)
}

func TestCompactionAckShutdownCancelsCommit(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	entered := make(chan struct{})
	b := &compactionAckBackend{commitContext: func(ctx context.Context) error { close(entered); <-ctx.Done(); return ctx.Err() }}
	s := &Store{backend: b, revisionObserver: &RevisionObserver{}}
	wr := NewWatchRegistry(s, nil, "instance")
	s.watchRegistry = wr
	wr.ctx = ctx
	wr.cancelFn = cancel
	s.applyCompactedRevision(5)
	wr.startCompactionAckLoop()
	<-entered
	require.NoError(t, wr.Stop())
	require.Zero(t, wr.acknowledgedCompacted.Load())
	wr.requestCompactionAck() // Sending after Stop remains safe and nonblocking.
}
