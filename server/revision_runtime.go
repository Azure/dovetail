// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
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
		OnHorizonStall: store.onHorizonStall,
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
			// On a range-partitioned kv_events, keep the partition horizon
			// ahead of reservations and retire leaves below compaction, on
			// separate workers. Joined by workers, stopped on workerCtx.
			if pg, ok := store.backend.(*postgres.Backend); ok && pg.KVEventsRangePartitioned() {
				workers.Add(1)
				store.wg.Add(1)
				go func() {
					defer workers.Done()
					defer store.wg.Done()
					store.partitionMaintainerWorker(workerCtx, pg)
				}()
				workers.Add(1)
				store.wg.Add(1)
				go func() {
					defer workers.Done()
					defer store.wg.Done()
					store.partitionRetirementWorker(workerCtx, pg)
				}()
			}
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
	// A horizon refusal allocated nothing: wait for partitions, holding no
	// transaction, within the deadline.
	for backoff := time.Duration(0); errors.Is(err, backend.ErrRevisionHorizon); reservation, err = client.Allocate(ctx, 1) {
		if waitErr := waitForRevisionHorizon(ctx, &backoff); waitErr != nil {
			return 0, err
		}
	}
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
//     compacted revision. The selection either reads both in one snapshot
//     or relies on a key's first event at or after the compacted revision
//     never changing once committed (see selectUnprotectedEvents), and the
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
	flavor := pgBackend.Features(ctx).Flavor
	if s.fencedStreams == nil {
		discoverCtx, cancel := context.WithTimeout(ctx, compactionSelectionTimeout)
		streams, err := discoverFencedStreams(discoverCtx, pgBackend, flavor)
		cancel()
		if err != nil {
			return err
		}
		s.fencedStreams = streams
	}
	gucs := s.fencedSelectionGUCs(flavor)
	// Each stream deletes batches until the pass budget is spent or its
	// selection reaches the compacted revision. Each statement is kept near
	// fencedStatementTarget: the oldest snapshot any statement holds bounds
	// how far PostgreSQL's xmin horizon lags, and with it how many versions
	// of each hot kv_latest row page pruning must keep, so several short
	// statements keep HOT updates working where one long one does not. Up to
	// fencedCompactionWorkers streams run at once, so that compaction can
	// keep up with ingest; the streams a pass starts first rotate.
	var firsts map[string]int64
	if len(gucs) > 0 { // PostgreSQL: the map statement runs under its own timeout
		// A map for an earlier compacted revision stays valid (a key's first
		// event at or after it never changes) and only deletes less, so the
		// pass may run at that revision instead.
		firsts, compacted = s.fencedFirstSuccessors(ctx, pgBackend, gucs, compacted)
	}
	// The budget starts after the map, so a map that succeeds slowly still
	// leaves the pass its full time to delete: a pass takes at most the map's
	// timeout plus the budget.
	deadline := time.Now().Add(s.fencedPassBudget())
	// A fencing, admission or unknown-outcome failure in one stream ends the
	// pass for all: no stream starts another batch. In-flight guarded
	// deletes are not cancelled, since a cancelled COMMIT has an unknown
	// outcome, which retires the term.
	var stopped atomic.Bool
	running := func() bool { return !stopped.Load() && ctx.Err() == nil }
	workers := min(fencedCompactionWorkers, len(s.fencedStreams))
	order := make(chan *fencedStream, len(s.fencedStreams))
	for i := range s.fencedStreams {
		order <- s.fencedStreams[(s.fencedStreamNext+i)%len(s.fencedStreams)]
	}
	close(order)
	s.fencedStreamNext = (s.fencedStreamNext + workers) % len(s.fencedStreams)
	deletes := make(chan struct{}, fencedConcurrentDeletes)
	errs := make([]error, workers)
	var deleted atomic.Int64
	var wg sync.WaitGroup
	for w := range workers {
		// Shutdown: every stream returns at the deadline, at the end of its
		// candidates, on an error or on cancellation; Wait joins them.
		wg.Go(func() {
			for stream := range order {
				if !time.Now().Before(deadline) || !running() {
					return
				}
				for {
					full, n, err := s.compactFencedBatch(ctx, pgBackend, gucs, stream, firsts, deletes, running, compacted, batchSize)
					deleted.Add(n)
					if err != nil {
						errs[w] = errors.Join(errs[w], err)
						if fencedPassFatal(err) {
							stopped.Store(true)
						}
						break
					}
					if !full || !time.Now().Before(deadline) || !running() {
						break
					}
				}
			}
		})
	}
	wg.Wait()
	s.fencedLastPassDeleted = deleted.Load()
	s.publishFencedStreamMetrics()
	return errors.Join(errs...)
}

// fencedPassFatal reports whether err ends a fenced pass for every stream:
// a superseded or closed term (token, admission or fencing errors) or an
// unknown transaction outcome, after which the runtime retires the term. A
// selection or a delete that failed on its own (a timeout, a pool wait, a
// statement error) ends only its stream.
func fencedPassFatal(err error) bool {
	for _, target := range []error{backend.ErrRevisionAdmissionClosed, backend.ErrRevisionToken, backend.ErrRevisionFencingRequired, backend.ErrRevisionFencingInactive} {
		if errors.Is(err, target) {
			return true
		}
	}
	outcome, ok := errors.AsType[*backend.RevisionOutcomeError](err)
	return ok && outcome.Outcome == backend.RevisionOutcomeUnknown
}

// errFencedDelete marks a failed guarded delete of compacted events.
var errFencedDelete = errors.New("fenced compaction delete failed")

// fencedFirstSuccessors maps every key's first event at or after compacted
// to its previous value, and returns the map with the compacted revision the
// pass is to use. A map stays valid for the revision it was built at: a
// key's first event at or after it never changes once committed, and keys
// it lacks are probed. So the pass reuses the last map, at its revision,
// while the compacted revision stands still or while the store is idle (no
// write since the map, the previous pass deleted nothing, and the map is
// younger than fencedRevisitInterval). Otherwise, as under load, it builds a
// new map every pass; when
// it cannot (backing off after a failure, more than
// fencedFirstSuccessorMapMaxEvents revisions or fencedMapMaxKeys keys at or
// after compacted, or a statement error or timeout), the pass runs without a
// map at the current compacted revision and each batch probes its own keys,
// so a map that keeps failing never holds compaction at an old revision.
// Callers hold orphanSweepMu.
func (s *Store) fencedFirstSuccessors(ctx context.Context, pgBackend *postgres.Backend, gucs []string, compacted int64) (map[string]int64, int64) {
	if s.fencedMap != nil {
		idle := s.fencedLastPassDeleted == 0 && s.Revision() == s.fencedMapRevision && time.Since(s.fencedMapAt) < s.fencedRevisitInterval()
		if s.fencedMapC == compacted || idle {
			return s.fencedMap, s.fencedMapC
		}
	}
	if s.fencedMapBackoff > 0 {
		s.fencedMapBackoff--
		return nil, compacted
	}
	if s.Revision()-compacted > fencedFirstSuccessorMapMaxEvents {
		return nil, compacted
	}
	// The map gets at most fencedFirstSuccessorMapTimeout, one compaction
	// interval and the selection timeout; the pass's delete budget starts
	// after it.
	timeout := min(fencedFirstSuccessorMapTimeout, s.fencedPassInterval(), compactionSelectionTimeout)
	if s.compactionStatementTimeout > 0 {
		timeout = min(timeout, s.compactionStatementTimeout)
	}
	if timeout < time.Millisecond {
		return nil, compacted
	}
	maxKeys := fencedFirstSuccessorMapMaxKeys
	if s.fencedMapMaxKeys > 0 {
		maxKeys = s.fencedMapMaxKeys
	}
	mapGUCs := append(slices.Clone(gucs), fmt.Sprintf("SET LOCAL statement_timeout = '%dms'", durationMillisAtLeastOne(timeout)))
	if s.fencedMapDelay > 0 { // tests: a map statement that runs this long
		mapGUCs = append(mapGUCs, fmt.Sprintf("SELECT pg_sleep(%f)", s.fencedMapDelay.Seconds()))
	}
	firsts, err := firstSuccessorMap(ctx, pgBackend.GetPool(), mapGUCs, productionCompactionTables, compacted, maxKeys)
	if err != nil {
		if ctx.Err() != nil {
			return nil, compacted
		}
		s.fencedMap = nil
		s.fencedMapBackoff = fencedFirstSuccessorMapBackoff
		if failures := s.compactionMapFallbacks.Add(1); failures == 1 || failures%60 == 0 {
			logger.WarnContext(ctx, "Compaction: first-successor map unavailable; probing keys per batch",
				"fallbacks", failures, "backoff_passes", fencedFirstSuccessorMapBackoff, "error", err)
		}
		return nil, compacted
	}
	s.fencedMap, s.fencedMapC, s.fencedMapAt, s.fencedMapRevision = firsts, compacted, time.Now(), s.Revision()
	return firsts, compacted
}

// fencedStream is one fenced compaction candidate stream: a relation to
// page candidates from and delete them in, its cursor, and its batch.
type fencedStream struct {
	tables            compactionTables
	revision, eventID int64
	batch             int
	timeouts          int64
	// The current revisit cycle began, at cycleStart, when the stream last
	// rewound below compacted revision cycleStartC; revisitDeleted counts
	// events below cycleStartC that this cycle selected and deleted.
	cycleStartC    int64
	cycleStart     time.Time
	revisitDeleted int64
	// mapped is whether the stream's last batch used a first-successor map.
	mapped bool
}

// discoverFencedStreams returns one stream per partition of the kv_events
// the search_path resolves (as kv_latest is) on vanilla PostgreSQL, where a partition is a table the selection and delete
// can name directly (the delete then probes one partition per row, not all
// of them), and one stream over kv_events otherwise, which on CockroachDB
// and YugabyteDB checks tombstone order with probeTombstoneOrder.
//
// A range-partitioned kv_events gets one stream over kv_events: its
// partitions are created while the term runs, so a fixed list would miss
// them. One stream does not by itself order a key's deletes (a put kept by
// an earlier pass is revisited later than its tombstone), which the
// tombstone-order fix addresses separately.
func discoverFencedStreams(ctx context.Context, pgBackend *postgres.Backend, flavor postgres.PGFlavor) ([]*fencedStream, error) {
	if flavor == postgres.PGFlavorVanilla && !pgBackend.KVEventsRangePartitioned() {
		partitions, err := pgBackend.KVEventsPartitions(ctx)
		if err != nil {
			return nil, err
		}
		if len(partitions) > 0 {
			streams := make([]*fencedStream, len(partitions))
			for i, name := range partitions {
				tables := productionCompactionTables
				tables.candidates = name // schema-qualified, resolved like kv_latest
				streams[i] = &fencedStream{tables: tables}
			}
			return streams, nil
		}
	}
	tables := productionCompactionTables
	tables.probeTombstoneOrder = flavor != postgres.PGFlavorVanilla && flavor != postgres.PGFlavorCitus
	return []*fencedStream{{tables: tables}}, nil
}

// publishFencedStreamMetrics exports the smallest stream batch and the most
// consecutive selection timeouts of any stream. Callers hold orphanSweepMu.
func (s *Store) publishFencedStreamMetrics() {
	var batch, timeouts int64
	for i, stream := range s.fencedStreams {
		if i == 0 || int64(stream.batch) < batch {
			batch = int64(stream.batch)
		}
		timeouts = max(timeouts, stream.timeouts)
	}
	s.compactionSelectionBatch.Store(batch)
	s.compactionSelectionTimeouts.Store(timeouts)
}

// fencedRevisitInterval is how long a stream whose last revisit deleted
// nothing waits before it rescans the events below the compacted revision.
func (s *Store) fencedRevisitInterval() time.Duration {
	if s.fencedRevisitEvery > 0 {
		return s.fencedRevisitEvery
	}
	return fencedRevisitInterval
}

// fencedPassInterval is the compaction interval passes run at.
func (s *Store) fencedPassInterval() time.Duration {
	if s.compactionInterval > 0 {
		return s.compactionInterval
	}
	return compactionTickerInterval
}

// fencedPassBudget is the wall time one fenced compaction pass may spend
// deleting event batches: fencedPassDutyCycle of the compaction interval.
func (s *Store) fencedPassBudget() time.Duration {
	return time.Duration(float64(s.fencedPassInterval()) * fencedPassDutyCycle)
}

// compactFencedBatch selects one batch of stream's compacted events outside
// the epoch guard and deletes the eligible ones under it, adapting the
// stream's batch so each statement takes about fencedStatementTarget. It
// reports whether the selection examined a full batch, that is, whether more
// candidates may remain below the compacted revision. Only one goroutine
// works on a stream at a time.
func (s *Store) compactFencedBatch(ctx context.Context, pgBackend *postgres.Backend, gucs []string, stream *fencedStream, firsts map[string]int64, deletes chan struct{}, running func() bool, compacted int64, batchSize int) (full bool, deleted int64, err error) {
	// Choose the batch outside the epoch guard: it probes every kv_events
	// partition. For a fixed compacted revision the choice cannot be
	// invalidated by a concurrent write (see compactFencedRows); the delete
	// re-checks kv_latest anyway.
	if firsts == nil && stream.mapped {
		// The batch grew on the cheap map path; probing every key costs far
		// more per candidate, so a pass without a map starts over.
		stream.batch = min(initialFencedSelectionBatch, batchSize)
	}
	if s.fencedBatchHook != nil {
		if err := s.fencedBatchHook(stream, "select"); err != nil {
			return false, 0, err
		}
	}
	selectionBatch := stream.batch
	if selectionBatch <= 0 || selectionBatch > batchSize {
		selectionBatch = min(initialFencedSelectionBatch, batchSize)
	}
	var lastRevision, lastEventID *int64
	var candidates int64
	var revisions, eventIDs []int64
	var slowest time.Duration
	if firsts != nil {
		lastRevision, lastEventID, candidates, revisions, eventIDs, slowest, err = selectUnprotectedEvents(ctx, pgBackend.GetPool(), gucs, stream.tables, firsts, compacted, stream.revision, stream.eventID, selectionBatch)
	} else {
		started := time.Now()
		lastRevision, lastEventID, candidates, revisions, eventIDs, err = selectCompactedEvents(ctx, pgBackend.GetPool(), gucs, stream.tables, compacted, stream.revision, stream.eventID, selectionBatch)
		slowest = time.Since(started)
	}
	// Either selection leaves tombstone order to the probe when the stream's
	// statements do not check it (see compactionTables.probeTombstoneOrder).
	if err == nil && stream.tables.probeTombstoneOrder {
		started := time.Now()
		revisions, eventIDs, err = probeTombstoneOrder(ctx, pgBackend.GetPool(), stream.tables, revisions, eventIDs)
		slowest = max(slowest, time.Since(started))
	}
	if err != nil {
		if isStatementTimeoutErr(err) {
			// A selection that hit its statement timeout is retried with half
			// the candidates, down to minFencedSelectionBatch. A lock timeout
			// says nothing about the batch and keeps it.
			stream.batch = max(selectionBatch/2, min(minFencedSelectionBatch, batchSize))
			stream.timeouts++
		}
		return false, 0, err
	}
	stream.timeouts = 0
	stream.mapped = firsts != nil
	revisits := 0
	for _, revision := range revisions {
		if revision < stream.cycleStartC {
			revisits++
		}
	}
	if len(revisions) > 0 {
		if !running() {
			// Another stream failed fatally while this one selected; delete
			// nothing more this pass and keep the cursor.
			return false, 0, nil
		}
		// Bound how many deletes hold the shared epoch guard at once,
		// independently of how many selections run.
		select {
		case deletes <- struct{}{}:
		case <-ctx.Done():
			return false, 0, ctx.Err()
		}
		deleteStarted := time.Now()
		var err error
		if s.fencedBatchHook != nil {
			err = s.fencedBatchHook(stream, "delete")
		}
		if err == nil {
			err = s.withSharedRevisionMetadata(ctx, 1, func(tx postgres.RevisionMetadataSQL) error {
				tag, err := tx.Exec(ctx, buildEventSweepDeleteQuery(stream.tables), revisions, eventIDs)
				deleted = tag.RowsAffected()
				return err
			})
		}
		<-deletes
		if err != nil {
			stream.batch = selectionBatch
			return false, 0, fmt.Errorf("%w: %w", errFencedDelete, err)
		}
		slowest = max(slowest, time.Since(deleteStarted))
		s.compactionDeletedTotal.Add(deleted)
		if revisits > 0 && deleted > 0 {
			stream.revisitDeleted += int64(revisits)
		}
	}
	stream.batch = nextFencedSelectionBatch(selectionBatch, slowest, batchSize, candidates == int64(selectionBatch))
	full = candidates == int64(selectionBatch)
	switch {
	case full:
		stream.revision, stream.eventID = *lastRevision, *lastEventID
	case stream.revisitDeleted > 0 || time.Since(stream.cycleStart) >= s.fencedRevisitInterval():
		// The selection reached the compacted revision. Rewind to the
		// oldest event, so events that were protected when examined are
		// revisited once their references are gone; the compacted revision
		// advances every tick, so a stream that only resumed after its
		// cursor would never come back to them. Rewind at once while the
		// last revisit still deleted something, and otherwise only every
		// fencedRevisitInterval, so that an idle store, whose events below
		// the compacted revision are all still referenced, is not rescanned
		// continuously.
		stream.revision, stream.eventID = 0, 0
		stream.cycleStartC, stream.cycleStart, stream.revisitDeleted = compacted, time.Now(), 0
	case lastRevision != nil:
		// Resume after the newest examined event: only events the
		// compacted revision passes from now on are new.
		stream.revision, stream.eventID = *lastRevision, *lastEventID
	}
	return full, deleted, nil
}

// nextFencedSelectionBatch sizes the next selection from the slower of this
// batch's selection and delete: proportionally smaller when it overran
// fencedStatementTarget, twice as large when it took under half of it and
// the batch was full (a short partial batch says nothing about the cost of a
// full one). The result stays within [minFencedSelectionBatch, batchSize].
func nextFencedSelectionBatch(batch int, slowest time.Duration, batchSize int, full bool) int {
	switch {
	case slowest > fencedStatementTarget:
		batch = int(float64(batch) * float64(fencedStatementTarget) / float64(slowest))
	case full && slowest < fencedStatementTarget/2:
		batch *= 2
	}
	return max(min(batch, batchSize), min(minFencedSelectionBatch, batchSize))
}

const (
	// compactionSelectionTimeout caps the fenced event selection's
	// statement_timeout; a larger configured compaction statement timeout
	// does not raise it. The selection holds a snapshot, and with it
	// PostgreSQL's xmin horizon and HOT pruning of kv_latest, for as long as
	// it runs; a healthy batch takes well under a second.
	compactionSelectionTimeout = 5 * time.Second

	// minFencedSelectionBatch is the smallest candidate batch the selection
	// shrinks to.
	minFencedSelectionBatch = 100

	// initialFencedSelectionBatch is the first selection batch of a term;
	// later batches adapt toward fencedStatementTarget.
	initialFencedSelectionBatch = 1000

	// fencedStatementTarget is the duration each fenced selection and delete
	// statement is sized for. A statement holds a snapshot, and PostgreSQL's
	// xmin horizon, for as long as it runs; hot kv_latest rows are updated
	// many times a second, and page pruning can only remove versions older
	// than the horizon.
	fencedStatementTarget = 100 * time.Millisecond

	// fencedPassDutyCycle is the fraction of the compaction interval one pass
	// may spend deleting event batches.
	fencedPassDutyCycle = 0.5

	// fencedCompactionWorkers is how many candidate streams one pass works
	// on at once.
	fencedCompactionWorkers = 4

	// fencedFirstSuccessorMapMaxEvents bounds the revisions at or after the
	// compacted revision that one pass reads to map first successors; past
	// it, batches probe their keys instead. A revision can hold many events,
	// so fencedFirstSuccessorMapMaxKeys and fencedFirstSuccessorMapTimeout
	// bound the map itself.
	fencedFirstSuccessorMapMaxEvents = 500_000

	// fencedFirstSuccessorMapMaxKeys bounds the keys one map holds.
	fencedFirstSuccessorMapMaxKeys = 250_000

	// fencedFirstSuccessorMapTimeout bounds the map statement.
	fencedFirstSuccessorMapTimeout = time.Second

	// fencedFirstSuccessorMapBackoff is how many passes skip the map after
	// it failed.
	fencedFirstSuccessorMapBackoff = 2

	// fencedConcurrentDeletes bounds the guarded deletes in flight at once.
	fencedConcurrentDeletes = 2

	// fencedRevisitInterval is how often a stream whose last revisit
	// deleted nothing rescans the events below the compacted revision.
	fencedRevisitInterval = 30 * time.Second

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

// selectCompactedEvents runs the fenced event selection in its own
// transaction with gucs (see fencedSelectionGUCs), so that a slow selection
// cannot hold back PostgreSQL's xmin horizon for long.
func selectCompactedEvents(ctx context.Context, pool compactionPool, gucs []string, tables compactionTables, compacted, cursorRevision, cursorEventID int64, batchSize int) (lastRevision, lastEventID *int64, candidates int64, revisions, eventIDs []int64, err error) {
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
	if err := tx.QueryRow(ctx, buildEventSweepSelectionQuery(tables), compacted, cursorRevision, cursorEventID, batchSize).
		Scan(&lastRevision, &lastEventID, &candidates, &revisions, &eventIDs); err != nil {
		return nil, nil, 0, nil, nil, fmt.Errorf("failed to select compacted events: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, nil, 0, nil, nil, fmt.Errorf("failed to commit compacted event selection: %w", err)
	}
	return lastRevision, lastEventID, candidates, revisions, eventIDs, nil
}

// inSelectionTx runs fn in a read-only transaction with gucs (see
// fencedSelectionGUCs).
func inSelectionTx(ctx context.Context, pool compactionPool, gucs []string, fn func(pgx.Tx) error) error {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("failed to begin compaction selection: %w", err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck // rollback is a safety net after commit
	for _, guc := range gucs {
		if _, err := tx.Exec(ctx, guc); err != nil {
			return fmt.Errorf("failed to configure compaction selection: %w", err)
		}
	}
	if err := fn(tx); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("failed to commit compaction selection: %w", err)
	}
	return nil
}

// firstSuccessorMap returns, for every key with an event at or after
// compacted, the previous value named by its first such event (see
// buildFirstSuccessorMapQuery). It fails when there are more than maxKeys
// such keys, so the map's memory is bounded by keys, not by revisions.
func firstSuccessorMap(ctx context.Context, pool compactionPool, gucs []string, tables compactionTables, compacted int64, maxKeys int) (map[string]int64, error) {
	firsts := make(map[string]int64)
	err := inSelectionTx(ctx, pool, gucs, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, buildFirstSuccessorMapQuery(tables), compacted, maxKeys+1)
		if err != nil {
			return err
		}
		var key []byte
		var prev int64
		_, err = pgx.ForEachRow(rows, []any{&key, &prev}, func() error {
			firsts[string(key)] = prev
			return nil
		})
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("failed to map first successors: %w", err)
	}
	if len(firsts) > maxKeys {
		return nil, fmt.Errorf("failed to map first successors: more than %d keys", maxKeys)
	}
	return firsts, nil
}

// selectUnprotectedEvents examines one batch of the stream's candidates and
// returns those neither kv_latest nor a retained event's previous value
// references. firsts (from firstSuccessorMap for the same compacted revision)
// decides the previous values of the keys it holds; the remaining keys are
// probed with buildFirstSuccessorsQuery.
//
// The statements may read different snapshots. A key's first event at or
// after a fixed compacted revision does not change once committed: later
// writes to the key have later revisions. A key without such an event when
// firsts was built either has one by the probe, which then finds it, or
// still has none: the candidate was not kv_latest's event when the
// candidates were read, so the key had a later event, and with none at or
// after the compacted revision that event is below it, so the candidate is
// no retained event's previous value. New writes name only their key's
// current event, which kv_latest protects, and the delete re-checks it.
func selectUnprotectedEvents(ctx context.Context, pool compactionPool, gucs []string, tables compactionTables, firsts map[string]int64, compacted, cursorRevision, cursorEventID int64, batchSize int) (lastRevision, lastEventID *int64, candidates int64, revisions, eventIDs []int64, slowest time.Duration, err error) {
	var keys [][]byte
	started := time.Now()
	if err := inSelectionTx(ctx, pool, gucs, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, buildUnreferencedCandidatesQuery(tables), compacted, cursorRevision, cursorEventID, batchSize).
			Scan(&lastRevision, &lastEventID, &candidates, &revisions, &eventIDs, &keys)
	}); err != nil {
		return nil, nil, 0, nil, nil, 0, fmt.Errorf("failed to select compacted events: %w", err)
	}
	slowest = time.Since(started)
	var unknown [][]byte
	seen := make(map[string]struct{})
	for _, key := range keys {
		if _, ok := firsts[string(key)]; ok {
			continue
		}
		if _, ok := seen[string(key)]; !ok {
			seen[string(key)] = struct{}{}
			unknown = append(unknown, key)
		}
	}
	probed := make(map[string]int64, len(unknown))
	if len(unknown) > 0 {
		started := time.Now()
		if err := inSelectionTx(ctx, pool, gucs, func(tx pgx.Tx) error {
			rows, err := tx.Query(ctx, buildFirstSuccessorsQuery(tables), compacted, unknown)
			if err != nil {
				return err
			}
			var key []byte
			var prev int64
			_, err = pgx.ForEachRow(rows, []any{&key, &prev}, func() error {
				probed[string(key)] = prev
				return nil
			})
			return err
		}); err != nil {
			return nil, nil, 0, nil, nil, 0, fmt.Errorf("failed to probe first successors: %w", err)
		}
		slowest = max(slowest, time.Since(started))
	}
	kept := 0
	for i, key := range keys {
		prev, ok := firsts[string(key)]
		if !ok {
			prev, ok = probed[string(key)]
		}
		if ok && prev == eventIDs[i] {
			continue // the previous value of a retained event
		}
		revisions[kept], eventIDs[kept] = revisions[i], eventIDs[i]
		kept++
	}
	return lastRevision, lastEventID, candidates, revisions[:kept], eventIDs[:kept], slowest, nil
}
