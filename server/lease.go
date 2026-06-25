// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"time"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/pkg/logger"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	// MaxLeaseTTL is the maximum lease TTL in seconds (matches etcd)
	// ~285 years
	MaxLeaseTTL int64 = 9000000000

	// maxLeaseRetries is the maximum number of retry attempts for lease operations
	// (grant, revoke, keepalive, expiry) when encountering write conflicts.
	maxLeaseRetries = 10

	// leaseSnapshotTimeout is the context timeout for acquiring a snapshot
	// during lease key expiry and lease expiration checks.
	leaseSnapshotTimeout = 500 * time.Millisecond

	// maxExpiredLeasesPerCycle is the maximum number of expired leases fetched
	// in a single expiry cycle. These are then processed in sub-batches of
	// leaseExpirySubBatchSize, each in its own transaction.
	maxExpiredLeasesPerCycle = 200

	// leaseExpiryCycleTimeout is the maximum duration for a single expireLeases
	// cycle (snapshot + transaction + all key deletions). This bounds the cycle
	// because expireLeases runs from a background worker whose context has only
	// cancellation and no deadline. Without this, a stuck transaction could hold
	// a write-pool connection indefinitely. Matches batchExecutionTimeout.
	leaseExpiryCycleTimeout = 30 * time.Second

	// leaseExpiryCycleDelay is the pause between back-to-back expiry cycles
	// when there are more expired leases to process. This yields the write-pool
	// connection so queued RPCs (LeaseGrant, LeaseKeepAlive, etc.) can acquire
	// connections between cycles, preventing starvation during burst expiry.
	leaseExpiryCycleDelay = 100 * time.Millisecond

	// leaseExpirySubBatchSize is the number of expired leases processed per
	// write-pool transaction within a single expiry cycle. When a cycle fetches
	// up to maxExpiredLeasesPerCycle leases, it commits them in sub-batches of
	// this size, releasing the write-pool connection between sub-batches.
	// This bounds per-transaction hold time during burst expiry (e.g., 5000
	// leases with short TTLs expiring simultaneously), leaving write-pool
	// capacity for incoming RPCs (LeaseGrant, Put, Txn).
	// At ~3 keys/lease, 20 leases = ~60 delete events + 20 lease deletes per txn.
	leaseExpirySubBatchSize = 20

	// leaseExpirySubBatchYield is the pause between sub-batch commits within
	// a single expiry cycle. After committing a sub-batch and releasing the
	// write-pool connection, we yield briefly so queued RPCs can acquire
	// connections before the next sub-batch begins.
	leaseExpirySubBatchYield = 25 * time.Millisecond
)

// Note: loadLeases() removed for multi-instance support.
// Leases are now queried directly from PostgreSQL, allowing all instances
// to see the same lease state without in-memory synchronization.

// LeaseGrant creates a new lease.
//
// Timeout design: no server-side timeout is applied. For this unary RPC, the
// client's deadline is automatically propagated via the gRPC "grpc-timeout"
// HTTP/2 header, so ctx already carries the client's deadline (e.g.,
// etcdctl --command-timeout=25s). The acquireCtx() safety net in the backend
// provides a 30s fallback if no client deadline exists.
func (s *Server) LeaseGrant(ctx context.Context, request *etcdserverpb.LeaseGrantRequest) (resp *etcdserverpb.LeaseGrantResponse, err error) {
	defer s.logRPC(ctx, "LeaseGrant", "leaseID", request.ID, "ttl", request.TTL)(err)

	// Retry loop to handle write conflicts
	retryCount := 0

RETRY:
	retryCount++
	if retryCount > maxLeaseRetries {
		logger.WarnContext(ctx, "LeaseGrant: exceeded max retries due to write conflicts",
			"ttl", request.TTL,
			"retries", retryCount-1)
		return nil, status.Errorf(codes.ResourceExhausted, "too many retries due to write conflicts")
	}

	// Use the dedicated lease pool to avoid contending with the shared write pool
	txn, err := s.store.BeginLease(ctx)
	if err != nil {
		return nil, err
	}
	defer func(txn *Transaction) {
		err := txn.Rollback(ctx)
		if err != nil {
			logger.WarnContext(ctx, "failed to rollback transaction", "error", err)
		}
	}(txn)

	// Validate TTL bounds (matching etcd behavior)
	maxTTL := MaxLeaseTTL
	if s.opts.MaxLeaseTTL > 0 {
		maxTTL = s.opts.MaxLeaseTTL
	}
	if request.TTL > maxTTL {
		return nil, status.Errorf(codes.OutOfRange, "lease TTL too large: %d > %d", request.TTL, maxTTL)
	}

	ttl := request.TTL

	leaseID := rand.Int63()
	expires := time.Now().UTC().Unix() + ttl

	if err := txn.SetLease(leaseID, expires, ttl); err != nil {
		return nil, status.Errorf(codes.Internal, "failed to set lease: %v", err)
	}

	if err := txn.Commit(ctx); err != nil {
		// Retry on write conflict
		if backend.IsRetriableError(err) {
			goto RETRY
		}
		return nil, err
	}

	// Note: In-memory lease tracking removed for multi-instance support.
	// Leases are now tracked only in PostgreSQL.

	return &etcdserverpb.LeaseGrantResponse{
		Header: newResponseHeaderRevision(s.clusterInfo, effectiveRevision(s.store)),
		ID:     leaseID,
		TTL:    ttl,
	}, nil
}

// LeaseRevoke revokes a lease, deleting all keys attached to it.
//
// Timeout design: no server-side timeout is applied. For this unary RPC, the
// client's deadline is automatically propagated via the gRPC "grpc-timeout"
// HTTP/2 header, so ctx already carries the client's deadline (e.g.,
// etcdctl --command-timeout=25s). The acquireCtx() safety net in the backend
// provides a 30s fallback if no client deadline exists.
func (s *Server) LeaseRevoke(ctx context.Context, request *etcdserverpb.LeaseRevokeRequest) (resp *etcdserverpb.LeaseRevokeResponse, err error) {
	defer s.logRPC(ctx, "LeaseRevoke", "leaseID", request.ID)(err)

	// Retry loop to handle write conflicts with concurrent LeaseKeepAlive operations
	retryCount := 0

	// Track allocated revision so we can mark it complete on all exit paths.
	// Lease operations bypass the CommandQueue which normally handles this.
	// Without MarkComplete, the watermark gets permanently stuck.
	var leaseRevision int64
	defer func() {
		if leaseRevision > 0 {
			if store, ok := s.store.(*Store); ok {
				if rc := store.GetRevisionClient(); rc != nil {
					markRevisionsComplete(rc, []int64{leaseRevision})
				}
			}
		}
	}()

RETRY:
	// Mark previous retry's revision complete before allocating a new one
	if leaseRevision > 0 {
		if store, ok := s.store.(*Store); ok {
			if rc := store.GetRevisionClient(); rc != nil {
				markRevisionsComplete(rc, []int64{leaseRevision})
				leaseRevision = 0
			}
		}
	}
	retryCount++
	if retryCount > maxLeaseRetries {
		logger.WarnContext(ctx, "LeaseRevoke: exceeded max retries due to write conflicts",
			"leaseID", request.ID,
			"retries", retryCount-1)
		return nil, status.Errorf(codes.ResourceExhausted, "too many retries due to write conflicts")
	}

	// Use the dedicated lease pool to avoid contending with the shared write pool
	txn, err := s.store.BeginLease(ctx)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "failed to begin transaction: %v", err)
	}
	defer func(txn *Transaction) {
		err := txn.Rollback(ctx)
		if err != nil {
			logger.WarnContext(ctx, "failed to rollback transaction", "error", err)
		}
	}(txn)

	expires, ttl, err := txn.GetLease(ctx, request.ID)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "failed to check lease: %v", err)
	}

	// If lease doesn't exist (GetLease returns -1, -1 for non-existent lease or 0, 0 if not found)
	if (expires == -1 && ttl == -1) || (expires == 0 && ttl == 0) {
		return nil, status.Errorf(codes.NotFound, "lease not found")
	}

	// Allocate a revision for the delete operations.
	// This is needed because LeaseRevoke bypasses the command queue which normally
	// allocates revisions.
	if store, ok := s.store.(*Store); ok {
		if revClient := store.GetRevisionClient(); revClient != nil {
			revision, _, err := revClient.AllocateRevisions(ctx, 1)
			if err != nil {
				return nil, status.Errorf(codes.Internal, "failed to allocate revision: %v", err)
			}
			leaseRevision = revision
			txn.SetRevision(revision)
		}
	}

	// Use the same transaction to expire the lease keys
	snapCtx, snapCancel := context.WithTimeout(ctx, leaseSnapshotTimeout)
	revokeSnapshot, snapErr := s.store.Snapshot(snapCtx)
	snapCancel()
	if snapErr != nil {
		if err := txn.Rollback(ctx); err != nil {
			logger.WarnContext(ctx, "failed to rollback transaction", "error", err)
		}
		return nil, status.Errorf(codes.Internal, "failed to get snapshot for lease revoke: %v", snapErr)
	}
	// Safety net: Close() is idempotent (checked via s.closed flag), so the
	// explicit Close() after ExpireLeaseKeys and this defer can both fire safely.
	// This prevents a read-pool connection leak if an unexpected panic occurs.
	defer revokeSnapshot.Close()

	if err := s.ExpireLeaseKeys(ctx, txn, revokeSnapshot, request.ID); err != nil {
		if err := txn.Rollback(ctx); err != nil {
			logger.WarnContext(ctx, "failed to rollback transaction", "error", err)
		}
		return nil, status.Errorf(codes.Internal, "failed to revoke lease: %v", err)
	}

	// Release the read-pool connection as early as possible. The snapshot is only
	// needed for ExpireLeaseKeys; holding it through Commit and potential retries
	// would leak one read-pool connection per retry (defer accumulates across
	// goto RETRY iterations).
	revokeSnapshot.Close()

	// Commit the transaction
	if err := txn.Commit(ctx); err != nil {
		// Retry on write conflict (e.g., concurrent LeaseKeepAlive)
		if backend.IsRetriableError(err) {
			goto RETRY
		}
		return nil, status.Errorf(codes.Internal, "failed to commit transaction: %v", err)
	}

	// Note: In-memory lease tracking removed for multi-instance support.

	return &etcdserverpb.LeaseRevokeResponse{
		Header: newResponseHeaderRevision(s.clusterInfo, effectiveRevision(s.store)),
	}, nil
}

// LeaseKeepAlive is a streaming RPC that renews leases.
//
// Timeout design: no per-request server-side timeout is applied. This is a
// long-lived bidirectional stream — the client uses an open-ended context
// (derived from context.Background()), so server.Context() carries no deadline.
// Each keepalive iteration is bounded by the acquireCtx() safety net on
// write-pool acquisition (30s default). When the client disconnects, gRPC
// automatically cancels server.Context().
func (s *Server) LeaseKeepAlive(server etcdserverpb.Lease_LeaseKeepAliveServer) error {
	for {
		select {
		case <-server.Context().Done():
			return server.Context().Err()
		default:
		}

		req, err := server.Recv()
		if err != nil {
			return err
		}

		// Retry loop to handle write conflicts
		retryCount := 0

	RETRY:
		retryCount++
		if retryCount > maxLeaseRetries {
			logger.WarnContext(server.Context(), "LeaseKeepAlive: exceeded max retries due to write conflicts",
				"leaseID", req.GetID(),
				"retries", retryCount-1)
			return status.Errorf(codes.ResourceExhausted, "too many retries due to write conflicts")
		}

		txn, err := s.store.BeginLease(server.Context())
		if err != nil {
			return status.Errorf(codes.Internal, "failed to begin transaction: %v", err)
		}

		// Ensure transaction is always cleaned up
		err = func() error {
			defer func() {
				if err := txn.Rollback(server.Context()); err != nil {
					logger.WarnContext(server.Context(), "failed to rollback transaction", "error", err)
				}
			}()

			expires, ttl, err := txn.GetLease(server.Context(), req.GetID())
			if err != nil {
				logger.WarnContext(server.Context(), "LeaseKeepAlive: GetLease error", "leaseID", req.GetID(), "error", err)
				return status.Errorf(codes.NotFound, "lease with ID %d not found", req.GetID())
			}

			// If lease doesn't exist (GetLease returns -1, -1 for non-existent lease or 0, 0 if not found)
			if (expires == -1 && ttl == -1) || (expires == 0 && ttl == 0) {
				logger.WarnContext(server.Context(), "LeaseKeepAlive: lease not found", "leaseID", req.GetID(), "expires", expires, "ttl", ttl)
				return status.Errorf(codes.NotFound, "lease with ID %d not found", req.GetID())
			}

			// Use KeepaliveLeaseNew which automatically calculates new expiration
			if err := txn.KeepaliveLeaseNew(req.GetID()); err != nil {
				return status.Errorf(codes.Internal, "failed to update lease: %v", err)
			}

			if err := txn.Commit(server.Context()); err != nil {
				return err
			}

			// Note: In-memory lease tracking removed for multi-instance support.
			_ = ttl // TTL used below for response

			resp := &etcdserverpb.LeaseKeepAliveResponse{
				Header: newResponseHeaderRevision(s.clusterInfo, effectiveRevision(s.store)),
				ID:     req.ID,
				TTL:    ttl, // Send the TTL duration, not the expiration timestamp
			}

			return server.Send(resp)
		}()

		if err != nil {
			// Retry on write conflict
			if backend.IsRetriableError(err) {
				goto RETRY
			}
			return err
		}
	}
}

func (s *Server) LeaseTimeToLive(ctx context.Context, request *etcdserverpb.LeaseTimeToLiveRequest) (resp *etcdserverpb.LeaseTimeToLiveResponse, err error) {
	defer s.logRPC(ctx, "LeaseTimeToLive", "leaseID", request.ID)(err)

	// Create snapshot for consistent reads
	snapshot, err := s.store.Snapshot(ctx)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "failed to create snapshot: %v", err)
	}
	defer snapshot.Close()

	// Get lease information (expires timestamp and original TTL)
	expires, originalTTL, err := snapshot.GetLease(ctx, request.ID)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "failed to get lease: %v", err)
	}

	// Check if lease exists (GetLease returns -1, -1 for non-existent leases)
	if expires == -1 && originalTTL == -1 {
		// Return TTL: -1 for non-existent leases (etcd behavior)
		response := &etcdserverpb.LeaseTimeToLiveResponse{
			Header:     newResponseHeaderRevision(s.clusterInfo, effectiveRevision(s.store)),
			ID:         request.ID,
			TTL:        -1,
			GrantedTTL: 0,
		}
		return response, nil
	}

	// Calculate remaining TTL
	now := time.Now().UTC().Unix()
	remainingTTL := expires - now

	// If lease has expired, return TTL of -1 (etcd behavior for expired leases)
	if remainingTTL <= 0 {
		response := &etcdserverpb.LeaseTimeToLiveResponse{
			Header:     newResponseHeaderRevision(s.clusterInfo, effectiveRevision(s.store)),
			ID:         request.ID,
			TTL:        -1,
			GrantedTTL: originalTTL,
		}

		// If keys are requested, find all keys associated with this lease
		if request.Keys {
			keys, err := s.getKeysForLease(ctx, snapshot, request.ID)
			if err != nil {
				return nil, status.Errorf(codes.Internal, "failed to get keys for lease: %v", err)
			}
			response.Keys = keys
		}

		return response, nil
	}

	response := &etcdserverpb.LeaseTimeToLiveResponse{
		Header:     newResponseHeaderRevision(s.clusterInfo, effectiveRevision(s.store)),
		ID:         request.ID,
		TTL:        remainingTTL,
		GrantedTTL: originalTTL,
	}

	// If keys are requested, find all keys associated with this lease
	if request.Keys {
		keys, err := s.getKeysForLease(ctx, snapshot, request.ID)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "failed to get keys for lease: %v", err)
		}
		response.Keys = keys
	}

	return response, nil
}

func (s *Server) LeaseLeases(ctx context.Context, _ *etcdserverpb.LeaseLeasesRequest) (resp *etcdserverpb.LeaseLeasesResponse, err error) {
	defer s.logRPC(ctx, "LeaseLeases")(err)

	snapshot, err := s.store.Snapshot(ctx)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "failed to create snapshot: %v", err)
	}
	defer snapshot.Close()

	allLeases, err := snapshot.ListAllLeases(ctx)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "failed to list leases: %v", err)
	}

	// Initialize as empty slice instead of nil
	leases := make([]*etcdserverpb.LeaseStatus, 0, len(allLeases))
	now := time.Now()

	// Only include non-expired leases
	for _, lease := range allLeases {
		if lease.ExpiresAt.After(now) {
			leases = append(leases, &etcdserverpb.LeaseStatus{
				ID: lease.LeaseID,
			})
		}
	}

	return &etcdserverpb.LeaseLeasesResponse{
		Header: newResponseHeaderRevision(s.clusterInfo, effectiveRevision(s.store)),
		Leases: leases,
	}, nil
}

// getKeysForLease finds all keys associated with a specific lease ID using kv_key_leases
func (s *Server) getKeysForLease(ctx context.Context, snapshot *Snapshot, leaseID int64) ([][]byte, error) {
	// Get keys from kv_key_leases table
	potentialKeys, err := snapshot.GetKeysForLease(ctx, leaseID)
	if err != nil {
		return nil, err
	}

	// Verify each key still has the expected lease
	var keys [][]byte
	for _, key := range potentialKeys {
		packed, err := snapshot.GetLatest(ctx, key)
		if err != nil {
			return nil, err
		}
		if packed != nil {
			// Check if the key has the lease we're looking for
			if packed.Lease() == leaseID {
				keys = append(keys, key)
			}
		}
	}

	return keys, nil
}

// ExpireLeaseKeys finds and deletes all keys associated with an expired lease.
// The caller must provide a snapshot for key lookups; this avoids acquiring a
// separate read-pool connection per lease during bulk expiration.
//
// Deprecated: Use expireLeaseKeysBatch for sub-batch processing which uses bulk
// SQL queries instead of per-lease round-trips.
func (s *Server) ExpireLeaseKeys(ctx context.Context, txn *Transaction, snapshot *Snapshot, leaseID int64) error {
	// Get all keys attached to this lease from kv_key_leases
	keys, err := txn.GetKeysForLease(ctx, leaseID)
	if err != nil {
		return err
	}

	var keysToDelete [][]byte
	var kvsToDelete []mvccpb.KeyValue
	var entriesToDelete []PackedRevisionEntry

	// Check each key to see if it should be deleted
	for _, key := range keys {
		// Check for context cancellation
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		packed, err := snapshot.GetLatest(ctx, key)
		if err != nil {
			return err
		}
		if packed == nil {
			continue
		}

		// Check if it's a DELETE event
		if packed.EventType() == mvccpb.DELETE {
			continue
		}

		// If the latest value has a different lease ID, that means it was updated and we shouldn't delete it
		if packed.Lease() != leaseID {
			continue
		}

		// Build KeyValue from packed entry and store it for deletion
		kv := mvccpb.KeyValue{
			Key:            packed.Key(),
			Value:          packed.Value(),
			CreateRevision: packed.CreateRevision(),
			ModRevision:    packed.ModRevision(),
			Version:        packed.Version(),
			Lease:          packed.Lease(),
		}
		keysToDelete = append(keysToDelete, key)
		kvsToDelete = append(kvsToDelete, kv)
		entriesToDelete = append(entriesToDelete, packed)
	}

	revision := effectiveRevision(s.store)
	if len(keysToDelete) > 0 {
		revision = txn.Revision()
	}

	// Delete all the keys using the pre-fetched KeyValues
	for i, kv := range kvsToDelete {
		_, err = s.deleteKey(ctx, kv, entriesToDelete[i].EventID(), revision, txn)
		if err != nil {
			return err
		}
	}

	// Delete the lease itself
	if err := txn.DeleteLease(leaseID); err != nil {
		return err
	}

	return nil
}

// expireLeaseKeysBatch processes all leases in a sub-batch using bulk SQL queries.
// Instead of N × GetKeysForLease + N × GetLatest (O(N*K) round-trips), this uses:
//   - 1 query: GetKeysForLeases (all lease IDs at once)
//   - 1-2 queries: BatchGetLatest (all keys at once, with event cache)
//   - In-memory: filter keys, build DELETE events, queue lease deletes
//
// This reduces ~350-550 SQL round-trips per sub-batch of 50 leases to ~4-6.
func (s *Server) expireLeaseKeysBatch(ctx context.Context, txn *Transaction, snapshot *Snapshot, leaseIDs []int64) error {
	// Step 1: Batch fetch all keys for all leases (1 query)
	keysPerLease, err := snapshot.GetKeysForLeases(ctx, leaseIDs)
	if err != nil {
		return fmt.Errorf("failed to batch get keys for leases: %w", err)
	}

	// Flatten all unique keys across all leases for batch lookup
	var allKeys [][]byte
	seen := make(map[string]struct{})
	for _, keys := range keysPerLease {
		for _, key := range keys {
			keyStr := string(key)
			if _, ok := seen[keyStr]; !ok {
				seen[keyStr] = struct{}{}
				allKeys = append(allKeys, key)
			}
		}
	}

	// Step 2: Batch fetch latest entries for all keys (1-2 queries)
	var latestMap map[string]PackedRevisionEntry
	if len(allKeys) > 0 {
		latestMap, err = snapshot.BatchGetLatest(ctx, allKeys)
		if err != nil {
			return fmt.Errorf("failed to batch get latest entries: %w", err)
		}
	}

	// Step 3: For each lease, filter keys and build delete events (in-memory)
	hasDeletes := false
	nowUnix := time.Now().Unix()
	for _, leaseID := range leaseIDs {
		// Re-validate that the lease is still past its TTL before acting on it.
		// The expired-lease set was selected from a snapshot frozen at the start
		// of the reaper cycle; a concurrent LeaseKeepAlive may have renewed this
		// lease since then. txn.GetLease is a live (autocommit) read that sees the
		// current database state, so a renewed lease is detected here and skipped
		// entirely - we emit neither key-delete events nor the lease delete for it.
		// The authoritative guard remains the compare-and-delete in CommitBatch.
		expires, ttl, gerr := txn.GetLease(ctx, leaseID)
		if gerr != nil {
			return fmt.Errorf("failed to re-validate lease %d expiry: %w", leaseID, gerr)
		}
		if (expires == 0 && ttl == 0) || expires > nowUnix {
			continue
		}

		keys := keysPerLease[leaseID]

		for _, key := range keys {
			// Check for context cancellation
			select {
			case <-ctx.Done():
				return ctx.Err()
			default:
			}

			packed, ok := latestMap[string(key)]
			if !ok || packed == nil {
				continue
			}

			// Check if it's a DELETE event
			if packed.EventType() == mvccpb.DELETE {
				continue
			}

			// If the latest value has a different lease ID, that means it was updated
			// and we shouldn't delete it
			if packed.Lease() != leaseID {
				continue
			}

			if !hasDeletes {
				hasDeletes = true
			}

			// Build KeyValue from packed entry and create DELETE event
			kv := mvccpb.KeyValue{
				Key:            packed.Key(),
				Value:          packed.Value(),
				CreateRevision: packed.CreateRevision(),
				ModRevision:    packed.ModRevision(),
				Version:        packed.Version(),
				Lease:          packed.Lease(),
			}

			revision := txn.Revision()
			if _, err := s.deleteKey(ctx, kv, packed.EventID(), revision, txn); err != nil {
				return fmt.Errorf("failed to delete key for lease %d: %w", leaseID, err)
			}
		}

		// Delete the lease itself. Use the compare-and-delete variant so that if
		// the lease was renewed between the re-validation above and this commit,
		// the guarded DELETE (... AND expires_at <= now()) affects zero rows and
		// the still-live lease is preserved.
		if err := txn.DeleteLeaseIfExpired(leaseID); err != nil {
			return fmt.Errorf("failed to queue lease delete for %d: %w", leaseID, err)
		}
	}

	return nil
}

// expireLeases checks and expires leases that have expired.
// A single snapshot is shared across the entire cycle to avoid acquiring
// N read-pool connections (one per ExpireLeaseKeys call).
//
// Fetched leases are committed in sub-batches of leaseExpirySubBatchSize,
// each in its own transaction. This bounds per-transaction write-pool hold
// time during burst expiry (e.g., 5000 short-TTL leases expiring at once),
// leaving capacity for incoming RPCs between sub-batches.
func (s *Server) expireLeases(ctx context.Context) (bool, error) {
	// Bound the entire cycle so a stuck transaction cannot hold a write-pool
	// connection indefinitely. The worker context has only cancellation (no
	// deadline), so this is the only deadline that applies.
	ctx, cycleCancel := context.WithTimeout(ctx, leaseExpiryCycleTimeout)
	defer cycleCancel()

	snapCtx, snapCancel := context.WithTimeout(ctx, leaseSnapshotTimeout)
	snapshot, err := s.store.Snapshot(snapCtx)
	snapCancel()
	if err != nil {
		// Skip this cycle, will retry in 1 second
		return false, nil
	}
	defer snapshot.Close()

	// Use SQL WHERE expires_at <= now() with a LIMIT instead of fetching all
	// leases and filtering in Go. This pushes the expiry check to the database.
	maxPerCycle := maxExpiredLeasesPerCycle
	if s.opts.MaxExpiredLeasesPerCycle > 0 {
		maxPerCycle = s.opts.MaxExpiredLeasesPerCycle
	}
	expiredEntries, err := snapshot.GetExpiredLeases(ctx, maxPerCycle)
	if err != nil {
		return false, err
	}

	// Return early if no leases expired
	if len(expiredEntries) == 0 {
		return false, nil
	}

	expiredLeases := make([]int64, len(expiredEntries))
	for i, entry := range expiredEntries {
		expiredLeases[i] = entry.LeaseID
	}

	// Process expired leases in sub-batches, each with its own transaction.
	// This releases the write-pool connection between sub-batches so queued
	// RPCs (LeaseGrant, Put, Txn) can interleave during burst expiry.
	for i := 0; i < len(expiredLeases); i += leaseExpirySubBatchSize {
		end := i + leaseExpirySubBatchSize
		if end > len(expiredLeases) {
			end = len(expiredLeases)
		}
		subBatch := expiredLeases[i:end]

		if err := s.expireLeaseSubBatch(ctx, snapshot, subBatch); err != nil {
			// Log and continue — already-committed sub-batches are durable,
			// and remaining leases will be picked up in the next cycle.
			logger.WarnContext(ctx, "expireLeases: sub-batch failed",
				"error", err,
				"subBatchStart", i,
				"subBatchSize", len(subBatch),
				"totalExpired", len(expiredLeases))
			return false, err
		}

		// Yield between sub-batches so queued RPCs can acquire write-pool
		// connections. Skip the yield after the last sub-batch.
		if end < len(expiredLeases) {
			select {
			case <-ctx.Done():
				return false, ctx.Err()
			case <-time.After(leaseExpirySubBatchYield):
			}
		}
	}

	// Signal "more to process" only when we fetched a full batch,
	// avoiding an unnecessary extra cycle that acquires a write-pool
	// connection only to find zero expired leases.
	return len(expiredLeases) >= maxPerCycle, nil
}

// expireLeaseSubBatch commits a sub-batch of expired leases in a single
// transaction. Each sub-batch allocates its own revision, processes the
// leases, and commits — bounding write-pool hold time to ~subBatchSize
// lease deletions instead of the full cycle's worth.
func (s *Server) expireLeaseSubBatch(ctx context.Context, snapshot *Snapshot, leaseIDs []int64) error {
	// Track allocated revision so we can mark it complete on all exit paths.
	// Lease expiry bypasses the CommandQueue which normally handles this.
	// Without MarkComplete, the watermark gets permanently stuck.
	var leaseRevision int64
	defer func() {
		if leaseRevision > 0 {
			if store, ok := s.store.(*Store); ok {
				if rc := store.GetRevisionClient(); rc != nil {
					markRevisionsComplete(rc, []int64{leaseRevision})
				}
			}
		}
	}()

	// Retry loop to handle write conflicts
	retryCount := 0

RETRY:
	// Mark previous retry's revision complete before allocating a new one
	if leaseRevision > 0 {
		if store, ok := s.store.(*Store); ok {
			if rc := store.GetRevisionClient(); rc != nil {
				markRevisionsComplete(rc, []int64{leaseRevision})
				leaseRevision = 0
			}
		}
	}
	retryCount++
	if retryCount > maxLeaseRetries {
		logger.WarnContext(ctx, "expireLeaseSubBatch: exceeded max retries due to write conflicts",
			"leaseCount", len(leaseIDs),
			"retries", retryCount-1)
		return errors.New("too many retries due to write conflicts")
	}

	txn, err := s.store.BeginLease(ctx)
	if err != nil {
		return fmt.Errorf("failed to begin transaction: %w", err)
	}
	defer func(txn *Transaction) {
		if err := txn.Rollback(ctx); err != nil {
			logger.Warn("failed to rollback transaction", "error", err)
		}
	}(txn)

	// Allocate a revision for the delete operations.
	// This is needed because expireLeases bypasses the command queue which normally
	// allocates revisions.
	if store, ok := s.store.(*Store); ok {
		if revClient := store.GetRevisionClient(); revClient != nil {
			revision, _, err := revClient.AllocateRevisions(ctx, 1)
			if err != nil {
				return fmt.Errorf("failed to allocate revision: %w", err)
			}
			leaseRevision = revision
			txn.SetRevision(revision)
		}
	}

	// Expire all leases in the sub-batch using bulk SQL queries.
	// This replaces the per-lease ExpireLeaseKeys loop with a batch approach
	// that uses ~4-6 SQL round-trips instead of ~350-550.
	if err := s.expireLeaseKeysBatch(ctx, txn, snapshot, leaseIDs); err != nil {
		logger.ErrorContext(ctx, "expireLeaseKeysBatch", "error", err, "leaseCount", len(leaseIDs))
		// Even on error, attempt to commit whatever was queued — partial progress
		// is better than losing all work, and remaining leases will be picked up
		// in the next cycle.
	}

	if err := txn.Commit(ctx); err != nil {
		// Retry on write conflict
		if backend.IsRetriableError(err) {
			goto RETRY
		}
		return fmt.Errorf("failed to commit sub-batch: %w", err)
	}

	return nil
}
