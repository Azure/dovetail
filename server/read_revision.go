// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"

	"github.com/Azure/dovetail/backend"
)

// ReadRevisionAcquirer supplies a request-scoped durable read boundary.
type ReadRevisionAcquirer interface {
	AcquireReadRevision(context.Context, bool) (int64, error)
}

// AcquireReadRevision refreshes the durable prefix for linearizable reads on
// both leaders and followers. Serializable reads may use a validated cache.
func (s *Store) AcquireReadRevision(ctx context.Context, serializable bool) (int64, error) {
	ctx, cancel := context.WithTimeout(ctx, backend.RevisionOperationTimeout)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if s.closed.Load() {
		return 0, ErrRevisionObserverClosed
	}
	if s.revisionObserver == nil {
		if _, production := s.backend.(backend.RevisionBackend); production || s.revisionController != nil {
			return 0, backend.ErrRevisionFencingRequired
		}
		// In-memory test backends have no production fencing runtime.
		return s.SafeRevision(), nil
	}
	if !serializable {
		if err := s.revisionObserver.Refresh(ctx); err != nil {
			return 0, err
		}
	}
	state, err := s.revisionObserver.State(ctx)
	if err != nil {
		return 0, err
	}
	if !state.Active {
		return 0, backend.ErrRevisionFencingInactive
	}
	return state.VisibleRevision, nil
}
