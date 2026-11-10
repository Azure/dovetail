// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"fmt"
	"sync"

	"github.com/Azure/dovetail/backend"
)

// errLeaseKeysChanged reports that a lease mutation found a key to delete
// that it does not own: a write attached it to the lease after the keys
// were read. The attempt aborts before commit and is retried, with the key.
var errLeaseKeysChanged = fmt.Errorf("lease keys changed after ownership was taken: %w", backend.ErrRevisionPreparationChanged)

// keyOwnership is command-queue key ownership held by a write outside the
// queue: a lease revoke or an expiry sub-batch, which delete their leases'
// keys.
//
// Ownership orders a queue batch against the other in-process writers of the
// keys it compares or writes (Range keys are not registered, and other
// instances have queues of their own): the batch allocates after every
// earlier writer of those keys has committed, so it compares the state just
// below its revision. A lease mutation that allocated and then deleted a key
// without ownership broke that: a batch could allocate above it, compare the
// key before the delete committed, and report its outcome at a revision
// where the key was already deleted.
//
// A lease mutation therefore registers ownership of the keys it may delete
// before it begins its transaction and allocates, exactly as a batch does,
// and releases it when it is done. It waits for ownership holding no
// connection, epoch guard or row lock, so it cannot deadlock with a batch:
// batches also wait for ownership before they begin, and ownership waits
// only on earlier registrations. Only keys read before ownership can be
// owned, so the mutation checks every key it deletes against them and
// retries with a fresh read if one was attached since.
type keyOwnership struct {
	cq    *CommandQueue
	batch *inFlightBatch
	once  sync.Once
}

// acquireKeys registers ownership of keys and waits for every earlier owner
// of any of them. A nil queue (no command queue) owns nothing.
//
// If ctx ends first, it returns ctx's error, but the registration is
// released only once every earlier owner has finished. A batch registered
// after this one waits only on this one, not on the owners before it, so
// releasing early would let it run beside them. The goroutine that waits
// ends when those owners release, which every owner does.
func (cq *CommandQueue) acquireKeys(ctx context.Context, keys map[string]struct{}) (*keyOwnership, error) {
	o := &keyOwnership{cq: cq, batch: &inFlightBatch{keys: keys, done: make(chan struct{})}}
	if cq == nil || len(keys) == 0 {
		return o, nil
	}
	waitFor := cq.registerBatchAndWaits(o.batch)
	for i, done := range waitFor {
		select {
		case <-done:
		case <-ctx.Done():
			rest := waitFor[i:]
			go func() {
				for _, done := range rest {
					<-done
				}
				o.release()
			}()
			return nil, ctx.Err()
		}
	}
	return o, nil
}

// owns reports whether key is owned.
func (o *keyOwnership) owns(key []byte) bool {
	_, ok := o.batch.keys[string(key)]
	return ok
}

// release gives up ownership and wakes waiters. It is idempotent.
func (o *keyOwnership) release() {
	o.once.Do(func() {
		if o.cq == nil || len(o.batch.keys) == 0 {
			return
		}
		defer close(o.batch.done)
		o.cq.releaseBatchKeys(o.batch)
	})
}

// leaseMutationKeys reads the keys currently attached to leaseIDs, outside
// any transaction, for acquireKeys.
func (s *Server) leaseMutationKeys(ctx context.Context, leaseIDs []int64) (map[string]struct{}, error) {
	snapshot, err := s.store.Snapshot(ctx)
	if err != nil {
		return nil, err
	}
	defer snapshot.Close()
	perLease, err := snapshot.GetKeysForLeases(ctx, leaseIDs)
	if err != nil {
		return nil, fmt.Errorf("failed to read lease keys: %w", err)
	}
	keys := make(map[string]struct{})
	for _, attached := range perLease {
		for _, key := range attached {
			keys[string(key)] = struct{}{}
		}
	}
	return keys, nil
}
