// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/backend/postgres"
)

// This is an admission-drain grace, not a total shutdown or recovery bound.
const revisionDrainGrace = 30 * time.Second

var ErrDrainTimeout = errors.New("revision operation drain grace expired")

type revisionOperationKey struct{}

type revisionOperationPermit struct {
	store  *Store
	live   bool // Protected by store.operationMu.
	cancel context.CancelFunc
}

func (s *Store) acquireRevisionOperation(ctx context.Context) (context.Context, func(), error) {
	return s.acquireRevisionPermit(ctx, false)
}

func (s *Store) acquireRevisionPermit(ctx context.Context, cleanup bool) (context.Context, func(), error) {
	return s.acquireRevisionPermitMode(ctx, cleanup, false)
}

// Called only by trusted RPC admission while requestMu is held. allowDrain is
// authorized by the exact method and the still-open completion admission phase.
func (s *Store) beginRevisionRPCOperation(ctx context.Context, allowDrain bool) (context.Context, func(), error) {
	return s.acquireRevisionPermitMode(ctx, false, allowDrain)
}

func (s *Store) acquireRevisionPermitMode(ctx context.Context, cleanup, allowDrain bool) (context.Context, func(), error) {
	if err := ctx.Err(); err != nil {
		return ctx, nil, err
	}
	s.operationMu.Lock()
	defer s.operationMu.Unlock()
	if retained, ok := ctx.Value(revisionOperationKey{}).(*revisionOperationPermit); ok {
		if retained.store != s || !retained.live || cleanup {
			return ctx, nil, backend.ErrRevisionAdmissionClosed
		}
		return ctx, func() {}, nil
	}
	if s.closed.Load() || (!cleanup && !allowDrain && s.operationStopping) || (cleanup && (!s.operationStopping || len(s.operations) != 0)) {
		return ctx, nil, backend.ErrRevisionAdmissionClosed
	}
	if s.operations == nil {
		s.operations = make(map[*revisionOperationPermit]struct{})
	}
	if len(s.operations) == 0 {
		s.operationsDrained = make(chan struct{})
	}
	ctx, cancel := context.WithCancel(ctx)
	p := &revisionOperationPermit{store: s, live: true, cancel: cancel}
	s.operations[p] = struct{}{}
	var once sync.Once
	return context.WithValue(ctx, revisionOperationKey{}, p), func() {
		once.Do(func() {
			s.operationMu.Lock()
			p.live = false
			delete(s.operations, p)
			if len(s.operations) == 0 {
				close(s.operationsDrained)
			}
			s.operationMu.Unlock()
			cancel()
		})
	}, nil
}

func (s *Store) hasLiveRevisionPermit(ctx context.Context) bool {
	if ctx.Err() != nil {
		return false
	}
	s.operationMu.Lock()
	defer s.operationMu.Unlock()
	p, ok := ctx.Value(revisionOperationKey{}).(*revisionOperationPermit)
	return ok && p != nil && p.store == s && p.live && !s.closed.Load()
}

func (s *Store) revisionOperationAllowed(ctx context.Context) bool {
	s.operationMu.Lock()
	defer s.operationMu.Unlock()
	if p, ok := ctx.Value(revisionOperationKey{}).(*revisionOperationPermit); ok {
		return p.store == s && p.live && !s.closed.Load()
	}
	return !s.operationStopping && !s.closed.Load()
}

func (s *Store) stopRevisionOperations() <-chan struct{} {
	s.operationMu.Lock()
	defer s.operationMu.Unlock()
	s.operationStopping = true
	if s.operationsDrained == nil {
		s.operationsDrained = make(chan struct{})
		close(s.operationsDrained)
	}
	return s.operationsDrained
}

func (s *Store) revisionOperationsStopping() bool {
	s.operationMu.Lock()
	defer s.operationMu.Unlock()
	return s.operationStopping
}

func (s *Store) drainRevisionOperations() error {
	done := s.stopRevisionOperations()
	ctx, cancel := context.WithTimeout(context.Background(), revisionDrainGrace)
	defer cancel()
	return waitRevisionDrain(ctx, done)
}

func waitRevisionDrain(ctx context.Context, done <-chan struct{}) error {
	if ctx.Err() != nil {
		return ErrDrainTimeout
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ErrDrainTimeout
	}
}

// Seal under the same lock used to admit RPCs, then read the CURRENT operation
// channel. A completion admitted after the first zero may have replaced it.
func (s *Server) sealRevisionCompletionAdmission() <-chan struct{} {
	s.requestMu.Lock()
	defer s.requestMu.Unlock()
	s.completionsClosed = true
	if store, ok := s.store.(*Store); ok {
		return store.stopRevisionOperations()
	}
	done := make(chan struct{})
	close(done)
	return done
}

func (s *Store) cancelRevisionOperations() {
	s.operationMu.Lock()
	var cancel []context.CancelFunc
	for p := range s.operations {
		cancel = append(cancel, p.cancel)
	}
	s.operationMu.Unlock()
	for _, fn := range cancel {
		fn()
	}
}

// Only registry shutdown may enter a stopped, fully drained Store. This does
// not reopen ordinary admission or borrow a canceled operation's context.
func (s *Store) withShutdownRevisionMetadata(ctx context.Context, statements int, fn func(postgres.RevisionMetadataSQL) error) error {
	if !s.revisionOperationsStopping() {
		return s.withRevisionMetadata(ctx, statements, fn)
	}
	ctx, release, err := s.acquireRevisionPermit(ctx, true)
	if err != nil {
		return err
	}
	defer release()
	return s.withRevisionMetadata(ctx, statements, fn)
}
