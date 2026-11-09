// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/backend/postgres"
	"github.com/Azure/dovetail/pkg/logger"
	pb "github.com/Azure/dovetail/proto"
	"github.com/Azure/dovetail/proto/etcd/etcdserverpb"
)

const revisionOperationTimeout = backend.RevisionOperationTimeout

func (s *Server) configureRevisionRuntime() error {
	provider, ok := s.opts.Backend.(interface {
		RevisionManager() backend.RevisionManager
	})
	if !ok {
		return backend.ErrRevisionFencingRequired
	}
	if s.opts.LeaderElection == nil {
		s.opts.LeaderElection = NewLeaderElectionConfig()
	}
	config := s.opts.LeaderElection
	if config.GRPCAddress == "" {
		config.GRPCAddress = defaultGRPCAddress
	}
	store := s.store.(*Store)
	requests := make(chan struct{}, 1)
	signal := func() {
		if s.closed.Load() || store.revisionOperationsStopping() {
			return
		}
		select {
		case requests <- struct{}{}:
		default:
		}
	}
	controller, err := NewRevisionController(provider.RevisionManager(), RevisionControllerOptions{
		Owner: store.instanceID, Address: config.GRPCAddress,
		HeartbeatInterval: config.HeartbeatInterval, LeaseTimeout: config.LeaseTimeout,
		OperationTimeout: revisionOperationTimeout, ObservationInterval: s.opts.WatermarkSyncInterval,
		InitialReservation: s.opts.SequenceBumpSize, RecoveryDetection: s.opts.StuckWatermarkTimeout,
		OnReady: func(RevisionRuntimeHandle) { signal() }, OnRetired: func(backend.RevisionToken) { signal() },
	})
	if err != nil {
		return err
	}
	s.revisionController = controller
	store.revisionController, store.revisionObserver = controller, controller.Observer()
	s.revisionWorkerRequests = requests
	return nil
}

func (s *Server) startRevisionRuntime(ctx context.Context) error {
	if s.revisionController == nil {
		return nil
	}
	listener, err := net.Listen("tcp", s.opts.LeaderElection.GRPCAddress)
	if err != nil {
		return fmt.Errorf("listen for fenced revision RPCs: %w", err)
	}
	s.boundRevisionAddress = listener.Addr().String()
	if _, port, err := net.SplitHostPort(s.opts.LeaderElection.GRPCAddress); err == nil && port == "0" {
		// Resolve an explicitly ephemeral address before any controller worker
		// starts, so tests and embedded servers advertise the actual listener.
		s.revisionController.options.Address = listener.Addr().String()
	}
	opts := []grpc.ServerOption{grpc.ForceServerCodecV2(&passthroughCodecV2{}), grpc.ChainUnaryInterceptor(
		s.errorLoggingUnaryInterceptor, s.rangeRequestTimeoutUnaryInterceptor, s.leaderForwardUnaryInterceptor, s.rangeEncodingUnaryInterceptor), grpc.ChainStreamInterceptor(s.errorLoggingStreamInterceptor)}
	if tlsConfig := s.intraClusterServerTLSConfig(); tlsConfig != nil {
		opts = append(opts, grpc.Creds(credentials.NewTLS(tlsConfig)))
	}
	s.fencedServer = grpc.NewServer(opts...)
	pb.RegisterFencedRevisionServiceServer(s.fencedServer, NewFencedRevisionService(s.revisionController.Sequencer()))
	etcdserverpb.RegisterKVServer(s.fencedServer, s)
	etcdserverpb.RegisterLeaseServer(s.fencedServer, s)
	etcdserverpb.RegisterWatchServer(s.fencedServer, s)
	s.leaderForwarder = &leaderForwarder{controller: s.revisionController, tlsConfig: s.intraClusterClientTLSConfig()}
	s.store.(*Store).retireMetadataToken = func(token backend.RevisionToken, address string) {
		var client FencedRevisionClient
		var err error
		if token.Owner == s.store.(*Store).instanceID {
			client, err = NewLocalFencedRevisionClient(s.revisionController.Sequencer(), token)
		} else {
			transport := insecure.NewCredentials()
			if tlsConfig := s.intraClusterClientTLSConfig(); tlsConfig != nil {
				transport = credentials.NewTLS(tlsConfig)
			}
			client, err = NewRemoteFencedRevisionClient(address, token, grpc.WithTransportCredentials(transport))
		}
		if err != nil {
			logger.Warn("create metadata recovery client", "error", err)
			return
		}
		defer client.Close()
		retireRevisionRuntime(RevisionRuntimeHandle{Token: token, Client: client})
	}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		stop := context.AfterFunc(ctx, s.fencedServer.Stop)
		defer stop()
		if err := s.fencedServer.Serve(listener); err != nil && ctx.Err() == nil {
			logger.Error("fenced RPC listener stopped", "error", err)
			_ = s.revisionController.Close()
		}
	}()
	s.wg.Add(1)
	s.revisionWorkersDone = make(chan struct{})
	workerCtx, workerCancel := context.WithCancel(ctx)
	s.revisionWorkersCancel = workerCancel
	go s.revisionLeaderWorkers(workerCtx)
	if err := s.revisionController.Start(ctx); err != nil {
		return err
	}
	readyCtx, readyCancel := context.WithTimeout(ctx, 30*time.Second)
	defer readyCancel()
	ticker := time.NewTicker(DefaultRevisionObservationInterval)
	defer ticker.Stop()
	for {
		d, err := s.revisionController.RoutingInfo(readyCtx)
		if err == nil && d.State.Ready && d.State.Open {
			return nil
		}
		select {
		case <-readyCtx.Done():
			return fmt.Errorf("wait for ready revision leader: %w", readyCtx.Err())
		case <-ticker.C:
		}
	}
}

// This worker, not the controller callback, owns term-worker cancellation and joins.
func (s *Server) revisionLeaderWorkers(ctx context.Context) {
	defer s.wg.Done()
	defer close(s.revisionWorkersDone)
	store := s.store.(*Store)
	var cancel context.CancelFunc
	var done chan struct{}
	var token backend.RevisionToken
	stop := func() {
		if cancel != nil {
			cancel()
			<-done
			cancel = nil
		}
		store.stopCanonicalShadowOnLeadership()
	}
	defer stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.revisionWorkerRequests:
		}
		if s.closed.Load() || store.revisionOperationsStopping() {
			continue
		}
		h, err := s.revisionController.Capture()
		if err == nil && h.Token == token && cancel != nil {
			continue
		}
		stop()
		if err != nil || h.Context.Err() != nil {
			token = backend.RevisionToken{}
			continue
		}
		store.resetOrphanSweep()
		s.requestMu.Lock()
		if s.closed.Load() {
			s.requestMu.Unlock()
			continue
		}
		token = h.Token
		workerCtx, workerCancel := context.WithCancel(context.WithValue(h.Context, revisionRuntimeContextKey{}, h))
		stopParent := context.AfterFunc(ctx, workerCancel)
		cancel, done = workerCancel, make(chan struct{})
		go func(done chan struct{}) {
			defer close(done)
			defer stopParent()
			var workers sync.WaitGroup
			workers.Add(2)
			store.wg.Add(1)
			s.wg.Add(1)
			go func() {
				defer workers.Done()
				defer store.wg.Done()
				store.backgroundCompactionWorker(workerCtx)
			}()
			go func() {
				defer workers.Done()
				defer s.wg.Done()
				s.leaseExpirationWorker(workerCtx)
			}()
			store.reprimeCanonicalShadowOnLeadership(workerCtx)
			if store.pgMaintenanceConfig.Enabled && store.pool != nil {
				maintenance := NewPGMaintenanceWorker(store.pool, store.backend.(*postgres.Backend), store.pgMaintenanceConfig)
				maintenance.Start(workerCtx)
				defer maintenance.Stop()
			}
			workers.Wait()
		}(done)
		s.requestMu.Unlock()
	}
}

type revisionRuntimeContextKey struct{}

// A retained worker/request handle must never borrow authority from a new term.
func (s *Store) captureRevisionRuntime(ctx context.Context) (RevisionRuntimeHandle, error) {
	if h, ok := ctx.Value(revisionRuntimeContextKey{}).(RevisionRuntimeHandle); ok {
		if err := h.Context.Err(); err != nil {
			return RevisionRuntimeHandle{}, err
		}
		return h, nil
	}
	if s.revisionController == nil {
		return RevisionRuntimeHandle{}, backend.ErrRevisionFencingRequired
	}
	return s.revisionController.Capture()
}

func (s *Store) openFenced(ctx context.Context) error {
	if _, ok := s.backend.(backend.RevisionBackend); !ok {
		return fmt.Errorf("backend does not support revision fencing: %w", backend.ErrRevisionFencingRequired)
	}
	if s.revisionController == nil || s.revisionObserver == nil {
		return fmt.Errorf("revision controller must be installed before Store.Open: %w", backend.ErrRevisionFencingRequired)
	}
	if err := s.revisionObserver.Refresh(ctx); err != nil {
		return fmt.Errorf("revision fencing startup requires offline initialization with dovetail-ctl db fencing-init --confirm-offline: %w", err)
	}
	ctx, s.cancelFn = context.WithCancel(ctx)
	s.watermarkSubscribers = make(map[chan int64]struct{})
	if s.canonicalPrefixShadowEnabled {
		shadow, err := newCanonicalPrefixShadow(s, s.backend.(*postgres.Backend), [][]byte{[]byte("/registry/")}, s.canonicalPrefixShadowPageSize, s.canonicalPrefixShadowVerifyInterval)
		if err != nil {
			return err
		}
		s.canonicalPrefixShadow = shadow
	}
	if s.sequencerBatchSize > 0 {
		s.sequenceManager.sequencerBatchSize = s.sequencerBatchSize
	}
	ch := s.revisionObserver.Subscribe()
	// Subscribe before reconciling the latest value so startup cannot miss an
	// advance between loading metadata and installing the subscriber.
	if d, err := s.revisionObserver.Discovery(ctx); err == nil {
		s.applyCompactedRevision(d.CompactedRevision)
	} else {
		s.revisionObserver.Unsubscribe(ch)
		return err
	}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		defer s.revisionObserver.Unsubscribe(ch)
		for {
			select {
			case <-ctx.Done():
				return
			case _, ok := <-ch:
				if !ok {
					return
				}
				if d, err := s.revisionObserver.Discovery(ctx); err == nil {
					s.applyCompactedRevision(d.CompactedRevision)
				}
				s.watermarkMu.Lock()
				for subscriber := range s.watermarkSubscribers {
					select {
					case subscriber <- s.SafeRevision():
					default:
					}
				}
				s.watermarkMu.Unlock()
			}
		}
	}()
	s.startCompactionListener(ctx)
	s.startWatermarkNotify(ctx)
	return nil
}

type transactionReader interface {
	GetLatestEvent(context.Context, []byte) (*backend.Event, error)
	BatchGetLatestEvents(context.Context, [][]byte) (map[string]*backend.Event, error)
	BatchGetLatestMetadata(context.Context, [][]byte) (map[string]*backend.EventMetadata, error)
	GetLeaseNew(context.Context, int64) (*backend.LeaseEntry, error)
	GetKeysForLease(context.Context, int64) ([][]byte, error)
	GetKeysForLeases(context.Context, []int64) (map[int64][][]byte, error)
}

func (t *Transaction) reader() transactionReader {
	if t.prepared != nil {
		return t.prepared
	}
	return t.backendTxn
}

func (t *Transaction) TransactionOutcome() backend.TransactionOutcome {
	if t.prepared != nil {
		return t.prepared.TransactionOutcome()
	}
	if outcome, ok := t.backendTxn.(backend.RevisionOutcomeTxn); ok {
		return outcome.TransactionOutcome()
	}
	return backend.RevisionOutcomeUnknown
}

func (s *Store) beginRevisionPreparation(ctx context.Context, h RevisionRuntimeHandle, reads int, lease, sharedGuard bool) (*Transaction, error) {
	if !s.revisionOperationAllowed(ctx) || h.Context.Err() != nil {
		return nil, &backend.RevisionOutcomeError{Outcome: backend.RevisionOutcomeAborted, Err: backend.ErrRevisionAdmissionClosed}
	}
	be, ok := s.backend.(backend.RevisionBackend)
	if !ok {
		return nil, backend.ErrRevisionFencingRequired
	}
	limits := backend.RevisionPreparationLimits{MaxReadStatements: reads, StatementTimeout: 30 * time.Second, IdleTimeout: 30 * time.Second, SharedGuard: sharedGuard}
	var prepared backend.PreparedRevisionTxn
	var err error
	if lease {
		prepared, err = be.BeginLeaseRevisionPreparation(ctx, h.Token, limits)
	} else {
		prepared, err = be.BeginRevisionPreparation(ctx, h.Token, limits)
	}
	if err != nil {
		return nil, err
	}
	t := &Transaction{prepared: prepared, revisionHandle: h, store: s, transactionManager: s,
		pendingLatest: make(map[string]*pendingEntry), queuedEntries: make([]queuedEntry, 0, queuedEntriesPreAllocCapacity)}
	if s.canonicalPrefixShadow != nil {
		t.shadowGeneration, t.trackShadowTransitions = s.canonicalPrefixShadow.captureMutationGeneration()
	}
	return t, nil
}

func (s *Store) beginRevisionMetadata(ctx context.Context) (*Transaction, error) {
	// Internal-only: the outer owner must retain its live Store permit through
	// COMMIT or rollback and all outcome cleanup. BEGIN cannot own that lifetime.
	if !s.hasLiveRevisionPermit(ctx) {
		return nil, backend.ErrRevisionAdmissionClosed
	}
	var h RevisionRuntimeHandle
	var err error
	if retained, ok := ctx.Value(revisionRuntimeContextKey{}).(RevisionRuntimeHandle); ok {
		h = retained
		if h.Context.Err() != nil {
			return nil, backend.ErrRevisionAdmissionClosed
		}
	} else {
		d, loadErr := s.revisionController.RoutingInfo(ctx)
		if loadErr != nil {
			return nil, loadErr
		}
		if !d.State.Ready || !d.State.Open {
			return nil, backend.ErrRevisionAdmissionClosed
		}
		h = RevisionRuntimeHandle{Token: d.State.Token, Context: ctx}
	}
	be := s.backend.(backend.RevisionBackend)
	tx, err := be.BeginLeaseFenced(ctx, h.Token, backend.RevisionExecutionLimits{MaxStatements: 16, StatementTimeout: 30 * time.Second, IdleTimeout: 30 * time.Second})
	if err != nil {
		return nil, err
	}
	return &Transaction{backendTxn: tx, revisionHandle: h, store: s, transactionManager: s,
		pendingLatest: make(map[string]*pendingEntry)}, nil
}

// Cleanup preserves the backend's latched outcome and retires only the original
// token. This wrapper does not introduce transaction retries or new authority.
type revisionMetadataTxn struct {
	backend.Txn
	retire func()
	once   sync.Once
}

func (t *revisionMetadataTxn) TransactionOutcome() backend.TransactionOutcome {
	return t.Txn.(backend.RevisionOutcomeTxn).TransactionOutcome()
}

func (t *revisionMetadataTxn) recoverUnknown() {
	if t.TransactionOutcome() == backend.RevisionOutcomeUnknown {
		t.once.Do(t.retire)
	}
}

func (t *revisionMetadataTxn) Commit(ctx context.Context) error {
	err := t.Txn.Commit(ctx)
	t.recoverUnknown()
	return err
}

func (t *revisionMetadataTxn) Rollback() error {
	err := t.Txn.Rollback()
	t.recoverUnknown()
	return err
}

func retireRevisionRuntime(h RevisionRuntimeHandle) {
	ctx, cancel := context.WithTimeout(context.Background(), revisionOperationTimeout)
	defer cancel()
	_ = h.Client.Retire(ctx)
}

// routedRevisionClient returns a client for the current revision leader:
// the local sequencer on the leader, otherwise the leader's fenced revision
// RPC. The caller must close the returned client.
func (s *Server) routedRevisionClient(ctx context.Context) (backend.RevisionToken, FencedRevisionClient, error) {
	discovery, err := s.revisionController.RoutingInfo(ctx)
	if err != nil {
		return backend.RevisionToken{}, nil, fmt.Errorf("%w: %v", backend.ErrRevisionAdmissionClosed, err)
	}
	if !discovery.State.Ready || !discovery.State.Open {
		return backend.RevisionToken{}, nil, backend.ErrRevisionAdmissionClosed
	}
	token := discovery.State.Token
	if token.Owner == s.store.(*Store).instanceID {
		client, err := NewLocalFencedRevisionClient(s.revisionController.Sequencer(), token)
		return token, client, err
	}
	transport := insecure.NewCredentials()
	if tls := s.intraClusterClientTLSConfig(); tls != nil {
		transport = credentials.NewTLS(tls)
	}
	client, err := NewRemoteFencedRevisionClient(discovery.Address, token, grpc.WithTransportCredentials(transport))
	return token, client, err
}

// allocateRevisionFence allocates one revision from the revision leader and
// completes it unused. The leader orders allocations, so any write allocated
// after it began after this call; callers use it to bound what an earlier
// observation can miss. A follower allocates through the leader's RPC, as
// follower lease grants do. It uses its own deadline: an abandoned caller must
// not fail an allocation that retires the term on error. Without fencing it
// returns zero.
func (s *Server) allocateRevisionFence() (int64, error) {
	if s.revisionController == nil {
		return 0, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), revisionOperationTimeout)
	defer cancel()
	token, client, err := s.routedRevisionClient(ctx)
	if err != nil {
		return 0, err
	}
	defer client.Close()
	h := RevisionRuntimeHandle{Token: token, Client: client, Context: ctx}
	reservation, err := client.Allocate(ctx, 1)
	if err != nil {
		retireRevisionRuntime(h)
		return 0, err
	}
	if reservation.Token != token || reservation.EndExclusive-reservation.Start != 1 {
		retireRevisionRuntime(h)
		return 0, backend.ErrRevisionToken
	}
	if err := completeRevisionAttempt(h, nil, []int64{reservation.Start}); err != nil {
		return 0, err
	}
	return reservation.Start, nil
}

func completeRevisionAttempt(h RevisionRuntimeHandle, txn *Transaction, revisions []int64) error {
	started := time.Now()
	outcome := backend.RevisionOutcomeAborted // no transaction began
	if txn != nil {
		_ = txn.Rollback(context.Background())
		// Commit finalizes the frontend before building its plan. Panic/error
		// cleanup still has to release the underlying preparation transaction.
		if txn.prepared != nil {
			_ = txn.prepared.Rollback()
		}
		outcome = txn.TransactionOutcome()
		if outcome != backend.RevisionOutcomeCommitted && outcome != backend.RevisionOutcomeAborted {
			retireRevisionRuntime(h)
			return completionFailure(outcome, backend.ErrRevisionAdmissionClosed, "application_outcome", started)
		}
	}
	if len(revisions) == 0 {
		// An attempt that allocated nothing, such as revoking a lease
		// without keys, has nothing to publish; its COMMIT guarded the token.
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), revisionOperationTimeout)
	defer cancel()
	if err := h.Client.Complete(ctx, revisions); err != nil {
		retireRevisionRuntime(h)
		return completionFailure(outcome, err, "publication", started)
	}
	return nil
}

func (s *Store) withRevisionMetadata(ctx context.Context, statements int, fn func(postgres.RevisionMetadataSQL) error) error {
	return s.runRevisionMetadata(ctx, statements, false, fn)
}

// withSharedRevisionMetadata is withRevisionMetadata under the shared epoch
// guard: it fences takeover like a write batch, but neither waits for nor
// stalls the write batches holding the guard. PostgreSQL lets new FOR SHARE
// lockers pass a waiting exclusive locker, so under deep write load the
// exclusive guard waits until every in-flight batch drains, and then holds
// every writer for its whole transaction. fn's statements must be correct
// against concurrent writers without that serialization.
func (s *Store) withSharedRevisionMetadata(ctx context.Context, statements int, fn func(postgres.RevisionMetadataSQL) error) error {
	return s.runRevisionMetadata(ctx, statements, true, fn)
}

func (s *Store) runRevisionMetadata(ctx context.Context, statements int, shared bool, fn func(postgres.RevisionMetadataSQL) error) error {
	return s.withRevisionMetadataOperation(ctx, func(ctx context.Context, token backend.RevisionToken) error {
		return s.backend.(*postgres.Backend).RunRevisionMetadata(ctx, token, backend.RevisionExecutionLimits{
			MaxStatements: 10 + statements, StatementTimeout: 30 * time.Second, IdleTimeout: 30 * time.Second, SharedGuard: shared,
		}, fn)
	})
}

func (s *Store) withGuardedMetadata(ctx context.Context, statements int, lease bool, fn func(context.Context, backend.Txn) error) error {
	return s.runGuardedMetadata(ctx, statements, lease, false, fn)
}

// withSharedGuardedMetadata is withGuardedMetadata under the shared epoch
// guard; see withSharedRevisionMetadata.
func (s *Store) withSharedGuardedMetadata(ctx context.Context, statements int, fn func(context.Context, backend.Txn) error) error {
	return s.runGuardedMetadata(ctx, statements, false, true, fn)
}

func (s *Store) runGuardedMetadata(ctx context.Context, statements int, lease, shared bool, fn func(context.Context, backend.Txn) error) error {
	if s.revisionController == nil {
		if _, production := s.backend.(backend.RevisionBackend); production {
			return backend.ErrRevisionFencingRequired
		}
		tx, err := s.backend.Begin(ctx)
		if err != nil {
			return err
		}
		defer tx.Rollback()
		if err := fn(ctx, tx); err != nil {
			return err
		}
		return tx.Commit(ctx)
	}
	return s.withRevisionMetadataOperation(ctx, func(ctx context.Context, token backend.RevisionToken) error {
		return s.backend.(*postgres.Backend).RunRevisionMetadataTxn(ctx, token, backend.RevisionExecutionLimits{
			MaxStatements: statements, StatementTimeout: 30 * time.Second, IdleTimeout: 30 * time.Second, SharedGuard: shared,
		}, lease, fn)
	})
}

func (s *Store) withRevisionMetadataOperation(ctx context.Context, run func(context.Context, backend.RevisionToken) error) error {
	ctx, release, admissionErr := s.acquireRevisionOperation(ctx)
	if admissionErr != nil {
		return admissionErr
	}
	defer release()
	started := time.Now()
	ctx, cancel := context.WithTimeout(ctx, revisionOperationTimeout)
	defer cancel()
	var token backend.RevisionToken
	var address string
	if h, ok := ctx.Value(revisionRuntimeContextKey{}).(RevisionRuntimeHandle); ok {
		if h.Context.Err() != nil {
			return backend.ErrRevisionAdmissionClosed
		}
		stop := context.AfterFunc(h.Context, cancel)
		defer stop()
		token = h.Token
	} else {
		if s.revisionController == nil {
			return backend.ErrRevisionFencingRequired
		}
		d, err := s.revisionController.RoutingInfo(ctx)
		if err != nil {
			return err
		}
		if !d.State.Ready || !d.State.Open {
			return backend.ErrRevisionAdmissionClosed
		}
		token = d.State.Token
		address = d.Address
	}
	err := run(ctx, token)
	if err != nil {
		logRevisionFailure(err, "metadata", backend.RevisionOutcomePending, started)
	}
	if outcome, ok := errors.AsType[*backend.RevisionOutcomeError](err); ok && outcome.Outcome == backend.RevisionOutcomeUnknown {
		logger.Warn("revision metadata outcome unknown", "phase", "metadata", "instance", s.instanceID, "epoch", token.Epoch, "owner", token.Owner, "draining", s.revisionOperationsStopping(), "outcome", outcome.Outcome)
		if h, ok := ctx.Value(revisionRuntimeContextKey{}).(RevisionRuntimeHandle); ok && h.Client != nil {
			retireRevisionRuntime(h)
		} else if s.retireMetadataToken != nil {
			s.retireMetadataToken(token, address)
		}
	}
	return err
}

// fencedTombstoneDeleteQuery deletes up to $2 kv_latest tombstones below
// compacted revision $1. It runs under the shared epoch guard, so writers may
// hold or update these rows concurrently:
//   - SKIP LOCKED never waits for a row a writer holds, so the delete cannot
//     deadlock with a batch that updates several keys; skipped tombstones are
//     retried by a later pass.
//   - A row a writer updated and committed after the statement's snapshot is
//     not deleted: FOR UPDATE locks the current version of each candidate
//     and re-checks the tombstone predicate on it, and the DELETE re-checks
//     the same predicate on the row it deletes.
//
// Candidates are matched by key, not ctid, which CockroachDB and YugabyteDB
// do not expose. The plain key IN (subquery) delete used under the exclusive
// guard did neither of the above: it waited for the writer and then
// re-checked only the key, deleting the writer's new live row.
const fencedTombstoneDeleteQuery = `WITH candidates AS MATERIALIZED (
		SELECT key FROM kv_latest
		WHERE event_type = 1 AND revision < $1
		ORDER BY key LIMIT $2
		FOR UPDATE SKIP LOCKED
	)
	DELETE FROM kv_latest AS l USING candidates AS c
	WHERE l.key = c.key AND l.event_type = 1 AND l.revision < $1`

// compactFencedRows deletes one bounded batch of kv_latest tombstones and of
// kv_events rows below the compacted revision.
//
// Both deletes take the epoch guard in shared mode, as write batches do. It
// still fences them: a superseded term's guard matches no epoch row, and a
// takeover's epoch UPDATE waits for the holder to commit. They are safe
// against concurrent writers without the exclusive guard because every row
// they remove is below a compacted revision that is already durable and was
// below the published watermark when chosen, so no in-flight write can add
// such a row, and:
//   - the tombstone delete skips rows writers hold and re-checks its
//     predicate on rows they changed (see fencedTombstoneDeleteQuery), and a
//     writer whose upsert finds the tombstone gone inserts the same row;
//   - a new event's previous value is its key's current live event, which
//     kv_latest references until a committed write replaces it, and that
//     replacing event then references it from kv_events at or above the
//     compacted revision. The selection reads both in one snapshot and the
//     delete re-checks kv_latest, so an event a write still needs is never
//     deleted.
//
// The exclusive guard used before had to wait for every in-flight batch to
// drain and then stalled all writers for the whole delete.
func (s *Store) compactFencedRows(ctx context.Context) error {
	compacted := s.CompactedRevision()
	if compacted <= 0 {
		return nil
	}
	batchSize := s.compactionBatchSize
	if batchSize <= 0 {
		batchSize = defaultCompactionBatchSize
	}
	if err := s.withSharedRevisionMetadata(ctx, 1, func(tx postgres.RevisionMetadataSQL) error {
		_, err := tx.Exec(ctx, fencedTombstoneDeleteQuery, compacted, batchSize)
		return err
	}); err != nil {
		return err
	}
	// Candidate pagination revisits protected events after references disappear.
	s.orphanSweepMu.Lock()
	defer s.orphanSweepMu.Unlock()
	pgBackend, ok := s.backend.(*postgres.Backend)
	if !ok {
		return nil
	}
	// Choose the batch outside the epoch guard: it probes every kv_events
	// partition. For a fixed compacted revision the choice cannot be
	// invalidated by a concurrent write (see above); the delete re-checks
	// kv_latest anyway.
	selectionBatch := s.fencedSelectionBatch
	if selectionBatch <= 0 || selectionBatch > batchSize {
		selectionBatch = batchSize
	}
	gucs := s.fencedSelectionGUCs(pgBackend.Features(ctx).Flavor)
	lastRevision, lastEventID, candidates, revisions, eventIDs, err := s.selectCompactedEvents(ctx, pgBackend.GetPool(), gucs, compacted, selectionBatch)
	if err != nil {
		if isStatementTimeoutErr(err) {
			// A selection that hit its statement timeout is retried next
			// pass with half the candidates, down to minFencedSelectionBatch.
			// A lock timeout says nothing about the batch and keeps it.
			s.setFencedSelectionBatch(max(selectionBatch/2, min(minFencedSelectionBatch, batchSize)))
			s.compactionSelectionTimeouts.Add(1)
		}
		return err
	}
	s.compactionSelectionTimeouts.Store(0)
	s.setFencedSelectionBatch(min(selectionBatch*2, batchSize))
	if len(revisions) > 0 {
		var deleted int64
		if err := s.withSharedRevisionMetadata(ctx, 1, func(tx postgres.RevisionMetadataSQL) error {
			tag, err := tx.Exec(ctx, buildEventSweepDeleteQuery(productionCompactionTables), revisions, eventIDs)
			deleted = tag.RowsAffected()
			return err
		}); err != nil {
			return err
		}
		s.compactionDeletedTotal.Add(deleted)
	}
	if candidates == 0 {
		s.orphanSweepRevision, s.orphanSweepEventID = 0, 0
	} else {
		s.orphanSweepRevision, s.orphanSweepEventID = *lastRevision, *lastEventID
	}
	return nil
}

const (
	// compactionSelectionTimeout caps the fenced event selection's
	// statement_timeout; a larger configured compaction statement timeout
	// does not raise it. The selection holds a snapshot, and with it
	// PostgreSQL's xmin horizon and HOT pruning of kv_latest, for as long as
	// it runs; a healthy batch takes well under a second.
	compactionSelectionTimeout = 5 * time.Second

	// minFencedSelectionBatch is the smallest candidate batch the selection
	// shrinks to after timeouts.
	minFencedSelectionBatch = 100

	// compactionStallTimeouts is the number of consecutive selection
	// timeouts at the minimum batch after which the stall is logged as an
	// error: event compaction makes no progress while it lasts.
	compactionStallTimeouts = 10
)

// fencedSelectionPlannerGUCs leave the (key, revision) index as the only
// cheap way to find a key's first event at or after the compacted revision
// (see firstSuccessorsCTE): with incremental sort, the key-only index could
// serve the (key, revision) order by sorting one key's events, all of a hot
// key's history. Candidate paging then reads the (revision, event_id)
// primary key in order.
var fencedSelectionPlannerGUCs = []string{"SET LOCAL enable_incremental_sort = off"}

// fencedSelectionGUCs returns the selection transaction's settings: the
// compaction work_mem and lock timeout, a statement timeout of at most
// compactionSelectionTimeout, and fencedSelectionPlannerGUCs. They are
// PostgreSQL settings, applied only on vanilla PostgreSQL and Citus:
// CockroachDB rejects work_mem and enable_incremental_sort, and the
// selection ran without settings before.
func (s *Store) fencedSelectionGUCs(flavor postgres.PGFlavor) []string {
	if flavor != postgres.PGFlavorVanilla && flavor != postgres.PGFlavorCitus {
		return nil
	}
	workMem := s.compactionWorkMem
	if workMem == "" {
		workMem = defaultCompactionWorkMem
	}
	timeout := compactionSelectionTimeout
	if s.compactionStatementTimeout > 0 {
		timeout = min(timeout, s.compactionStatementTimeout)
	}
	// The later statement_timeout overrides the compaction one.
	gucs := append([]string{"SET LOCAL work_mem = '" + workMem + "'"}, s.compactionTimeoutGUCs()...)
	gucs = append(gucs, fmt.Sprintf("SET LOCAL statement_timeout = '%dms'", durationMillisAtLeastOne(timeout)))
	return append(gucs, fencedSelectionPlannerGUCs...)
}

// setFencedSelectionBatch records the selection batch; callers hold
// orphanSweepMu. The atomic copy is for metrics.
func (s *Store) setFencedSelectionBatch(batch int) {
	s.fencedSelectionBatch = batch
	s.compactionSelectionBatch.Store(int64(batch))
}

// selectCompactedEvents runs the fenced event selection in its own
// transaction with gucs (see fencedSelectionGUCs), so that a slow selection
// cannot hold back PostgreSQL's xmin horizon for long. Callers hold
// orphanSweepMu.
func (s *Store) selectCompactedEvents(ctx context.Context, pool compactionPool, gucs []string, compacted int64, batchSize int) (lastRevision, lastEventID *int64, candidates int64, revisions, eventIDs []int64, err error) {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return nil, nil, 0, nil, nil, fmt.Errorf("failed to begin compacted event selection: %w", err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck // rollback is a safety net after commit
	for _, guc := range gucs {
		if _, err := tx.Exec(ctx, guc); err != nil {
			return nil, nil, 0, nil, nil, fmt.Errorf("failed to configure compacted event selection: %w", err)
		}
	}
	if err := tx.QueryRow(ctx, buildEventSweepSelectionQuery(productionCompactionTables), compacted, s.orphanSweepRevision, s.orphanSweepEventID, batchSize).
		Scan(&lastRevision, &lastEventID, &candidates, &revisions, &eventIDs); err != nil {
		return nil, nil, 0, nil, nil, fmt.Errorf("failed to select compacted events: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, nil, 0, nil, nil, fmt.Errorf("failed to commit compacted event selection: %w", err)
	}
	return lastRevision, lastEventID, candidates, revisions, eventIDs, nil
}
