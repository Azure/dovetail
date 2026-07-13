// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/backend/postgres"
	"github.com/Azure/dovetail/pkg/logger"
)

const (
	defaultCanonicalShadowPageSize       = 10000
	defaultCanonicalShadowPollInterval   = time.Second
	defaultCanonicalShadowVerifyInterval = 30 * time.Second
	defaultCanonicalShadowMaxDepth       = 2
	defaultCanonicalShadowMaxEntries     = 1_000_000
)

type canonicalPrefixShadowMetrics struct {
	enabled                 atomic.Bool
	ready                   atomic.Bool
	generation              atomic.Uint64
	indexedRevision         atomic.Int64
	targetRevision          atomic.Int64
	entries                 atomic.Int64
	modeledBytes            atomic.Uint64
	primeAttempts           atomic.Uint64
	primeSuccesses          atomic.Uint64
	primeFailures           atomic.Uint64
	primeDurationNanos      atomic.Uint64
	eventsApplied           atomic.Uint64
	pagesApplied            atomic.Uint64
	replayQueryNanos        atomic.Uint64
	rebuilds                atomic.Uint64
	compactionInvalidations atomic.Uint64
	invalidEvents           atomic.Uint64
	oversizedRevisions      atomic.Uint64
	verificationAttempts    atomic.Uint64
	verificationMatches     atomic.Uint64
	verificationMismatches  atomic.Uint64
	verificationFailures    atomic.Uint64
	verificationDurationNS  atomic.Uint64
	verificationRevision    atomic.Int64
	verificationSuccessUnix atomic.Int64
	catchupFailures         atomic.Uint64
}

type canonicalPrefixShadow struct {
	store          *Store
	backend        *postgres.Backend
	config         canonicalPrefixConfig
	ranges         []postgres.CanonicalShadowRange
	pageSize       int
	pollInterval   time.Duration
	verifyInterval time.Duration

	generation atomic.Uint64
	snapshot   atomic.Pointer[canonicalPrefixSnapshot]
	metrics    canonicalPrefixShadowMetrics

	mu     sync.Mutex
	state  sync.Mutex
	cancel context.CancelFunc
	done   chan struct{}
}

func newCanonicalPrefixShadow(store *Store, pgBackend *postgres.Backend, roots [][]byte, pageSize int, verifyInterval time.Duration) (*canonicalPrefixShadow, error) {
	if pageSize <= 0 {
		pageSize = defaultCanonicalShadowPageSize
	}
	if verifyInterval <= 0 {
		verifyInterval = defaultCanonicalShadowVerifyInterval
	}
	config := canonicalPrefixConfig{
		roots: roots, separator: '/', maxDepth: defaultCanonicalShadowMaxDepth,
		maxCount: math.MaxInt64, maxEntries: defaultCanonicalShadowMaxEntries,
	}
	builder, err := newCanonicalPrefixBuilder(config)
	if err != nil {
		return nil, err
	}
	ranges := make([]postgres.CanonicalShadowRange, 0, len(builder.config.roots))
	for _, root := range builder.config.roots {
		end, ok := canonicalPrefixRangeEnd(root)
		if !ok {
			return nil, fmt.Errorf("%w: root %q has no finite prefix end", errCanonicalPrefixInvalidConfig, root)
		}
		ranges = append(ranges, postgres.CanonicalShadowRange{Start: bytes.Clone(root), End: end})
	}
	shadow := &canonicalPrefixShadow{
		store: store, backend: pgBackend, config: builder.config, ranges: ranges,
		pageSize: pageSize, pollInterval: defaultCanonicalShadowPollInterval, verifyInterval: verifyInterval,
	}
	shadow.metrics.enabled.Store(true)
	return shadow, nil
}

func canonicalPrefixRangeEnd(prefix []byte) ([]byte, bool) {
	end := bytes.Clone(prefix)
	for i := len(end) - 1; i >= 0; i-- {
		if end[i] != 0xff {
			end[i]++
			return end[:i+1], true
		}
	}
	return nil, false
}

func (s *canonicalPrefixShadow) Start(parent context.Context) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cancel != nil || s.store == nil || s.store.closed.Load() {
		return
	}
	ctx, cancel := context.WithCancel(parent)
	s.cancel = cancel
	s.done = make(chan struct{})
	go s.run(ctx, s.done)
}

func (s *canonicalPrefixShadow) Stop() {
	s.mu.Lock()
	cancel, done := s.cancel, s.done
	if cancel != nil {
		cancel()
		<-done
	}
	s.cancel, s.done = nil, nil
	s.mu.Unlock()
	s.invalidate()
}

func (s *canonicalPrefixShadow) Invalidate() {
	s.state.Lock()
	defer s.state.Unlock()
	generation := s.generation.Add(1)
	s.metrics.generation.Store(generation)
	s.invalidateLocked()
}

func (s *canonicalPrefixShadow) InvalidateCompacted(revision int64) {
	snapshot := s.snapshot.Load()
	if snapshot != nil && revision <= snapshot.indexedRevision {
		return
	}
	s.metrics.compactionInvalidations.Add(1)
	s.Invalidate()
}

func (s *canonicalPrefixShadow) invalidate() {
	s.state.Lock()
	defer s.state.Unlock()
	s.invalidateLocked()
}

func (s *canonicalPrefixShadow) invalidateLocked() {
	s.snapshot.Store(nil)
	s.metrics.ready.Store(false)
	s.metrics.indexedRevision.Store(0)
	s.metrics.entries.Store(0)
	s.metrics.modeledBytes.Store(0)
	s.metrics.verificationRevision.Store(0)
	s.metrics.verificationSuccessUnix.Store(0)
}

func (s *canonicalPrefixShadow) run(ctx context.Context, done chan struct{}) {
	defer close(done)
	wake := s.store.SubscribeWatermark()
	defer s.store.UnsubscribeWatermark(wake)
	poll := time.NewTicker(s.pollInterval)
	defer poll.Stop()
	verify := time.NewTicker(s.verifyInterval)
	defer verify.Stop()

	var builder *canonicalPrefixBuilder
	indexedRevision := int64(0)
	builderGeneration := uint64(0)
	nextCatchup := time.Time{}
	for {
		if builder == nil {
			var err error
			builder, indexedRevision, builderGeneration, err = s.prime(ctx)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				s.metrics.primeFailures.Add(1)
				logger.WarnContext(ctx, "canonical prefix shadow prime failed", "error", err)
				if !s.waitForRetry(ctx) {
					return
				}
				continue
			}
		}
		if builderGeneration != s.generation.Load() {
			builder = nil
			continue
		}

		target := s.store.SafeRevision()
		s.metrics.targetRevision.Store(target)
		if target < indexedRevision {
			s.metrics.rebuilds.Add(1)
			s.Invalidate()
			builder = nil
			continue
		}
		if target > indexedRevision {
			page, err := s.backend.ReadCanonicalShadowPage(ctx, indexedRevision, target, s.ranges, s.pageSize)
			if err != nil {
				s.recordCatchupFailure(err)
				s.Invalidate()
				builder = nil
				if !s.waitForRetry(ctx) {
					return
				}
				continue
			}
			if err := applyCanonicalShadowEvents(builder, page.Events); err != nil {
				s.recordCatchupFailure(err)
				s.Invalidate()
				builder = nil
				if !s.waitForRetry(ctx) {
					return
				}
				continue
			}
			indexedRevision = page.CompleteThrough
			s.metrics.eventsApplied.Add(uint64(len(page.Events)))
			s.metrics.pagesApplied.Add(1)
			s.metrics.replayQueryNanos.Add(uint64(page.QueryDuration))
			if !page.CaughtUp {
				continue
			}
			if err := s.publishGeneration(builder, indexedRevision, builderGeneration); err != nil {
				s.recordCatchupFailure(err)
				s.Invalidate()
				builder = nil
				if !s.waitForRetry(ctx) {
					return
				}
				continue
			}
			nextCatchup = time.Now().Add(s.pollInterval)
		} else if s.snapshot.Load() == nil {
			if err := s.publishGeneration(builder, indexedRevision, builderGeneration); err != nil {
				s.recordCatchupFailure(err)
				s.Invalidate()
				builder = nil
				if !s.waitForRetry(ctx) {
					return
				}
				continue
			}
		}

		select {
		case <-ctx.Done():
			return
		case <-wake:
			if delay := time.Until(nextCatchup); delay > 0 {
				timer := time.NewTimer(delay)
				select {
				case <-ctx.Done():
					timer.Stop()
					return
				case <-timer.C:
				case <-verify.C:
					if !s.verifySnapshot(ctx) {
						builder = nil
					}
				}
			}
		case <-poll.C:
		case <-verify.C:
			if !s.verifySnapshot(ctx) {
				builder = nil
			}
		}
	}
}

func (s *canonicalPrefixShadow) waitForRetry(ctx context.Context) bool {
	timer := time.NewTimer(s.pollInterval)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func (s *canonicalPrefixShadow) prime(ctx context.Context) (*canonicalPrefixBuilder, int64, uint64, error) {
	generation := s.generation.Load()
	s.metrics.generation.Store(generation)
	s.metrics.primeAttempts.Add(1)
	started := time.Now()
	baseline := s.store.SafeRevision()
	s.metrics.targetRevision.Store(baseline)
	builder, err := newCanonicalPrefixBuilder(s.config)
	if err != nil {
		return nil, 0, 0, err
	}
	rootCounts, err := s.backend.AuditCanonicalShadowAtRevision(ctx, baseline, s.ranges, func(key []byte) error {
		return builder.Apply(key, 1)
	})
	s.metrics.primeDurationNanos.Add(uint64(time.Since(started)))
	if err != nil {
		return nil, 0, 0, err
	}
	if generation != s.generation.Load() || (s.store != nil && s.store.restoring.Load()) {
		return nil, 0, 0, errors.New("canonical prefix shadow generation changed during prime")
	}
	snapshot, err := builder.Snapshot(baseline, generation)
	if err != nil {
		return nil, 0, 0, err
	}
	if !canonicalRootCountsEqual(snapshot, rootCounts) {
		return nil, 0, 0, errors.New("canonical prefix shadow baseline count mismatch")
	}
	s.metrics.primeSuccesses.Add(1)
	return builder, baseline, generation, nil
}

func applyCanonicalShadowEvents(builder *canonicalPrefixBuilder, events []postgres.CanonicalShadowEvent) error {
	for _, event := range events {
		delta := int64(0)
		switch event.EventType {
		case backend.EventTypePut:
			if event.Version == 1 {
				delta = 1
			}
		case backend.EventTypeDelete:
			delta = -1
		default:
			return fmt.Errorf("%w: event type %d", postgres.ErrCanonicalShadowInvalidEvent, event.EventType)
		}
		if err := builder.Apply(event.Key, delta); err != nil {
			return err
		}
	}
	return nil
}

func (s *canonicalPrefixShadow) publishGeneration(builder *canonicalPrefixBuilder, revision int64, generation uint64) error {
	snapshot, err := builder.Snapshot(revision, generation)
	if err != nil {
		return err
	}
	s.state.Lock()
	defer s.state.Unlock()
	if generation != s.generation.Load() || (s.store != nil && s.store.restoring.Load()) {
		return errors.New("canonical prefix shadow generation changed before publication")
	}
	s.snapshot.Store(snapshot)
	s.metrics.ready.Store(true)
	s.metrics.indexedRevision.Store(revision)
	s.metrics.entries.Store(int64(len(snapshot.entries)))
	s.metrics.modeledBytes.Store(snapshot.ModeledBytes())
	return nil
}

func (s *canonicalPrefixShadow) recordCatchupFailure(err error) {
	s.metrics.rebuilds.Add(1)
	switch {
	case errors.Is(err, postgres.ErrCanonicalShadowCompacted):
		s.metrics.compactionInvalidations.Add(1)
	case errors.Is(err, postgres.ErrCanonicalShadowRevisionTooLarge):
		s.metrics.oversizedRevisions.Add(1)
	case errors.Is(err, postgres.ErrCanonicalShadowInvalidEvent), errors.Is(err, errCanonicalPrefixUnderflow), errors.Is(err, errCanonicalPrefixOverflow), errors.Is(err, errCanonicalPrefixCapacity):
		s.metrics.invalidEvents.Add(1)
	default:
		s.metrics.catchupFailures.Add(1)
	}
}

func (s *canonicalPrefixShadow) verifySnapshot(ctx context.Context) bool {
	published := s.snapshot.Load()
	if published == nil {
		return true
	}
	s.metrics.verificationAttempts.Add(1)
	started := time.Now()
	auditBuilder, err := newCanonicalPrefixBuilder(s.config)
	if err != nil {
		s.recordVerificationFailure(ctx, err)
		return false
	}
	rootCounts, err := s.backend.AuditCanonicalShadowAtRevision(ctx, published.indexedRevision, s.ranges, func(key []byte) error {
		return auditBuilder.Apply(key, 1)
	})
	if err != nil {
		s.recordVerificationFailure(ctx, err)
		return false
	}
	audited, err := auditBuilder.Snapshot(published.indexedRevision, published.generation)
	if err != nil {
		s.recordVerificationFailure(ctx, err)
		return false
	}
	if !canonicalPrefixSnapshotsEqual(published, audited) || !canonicalRootCountsEqual(audited, rootCounts) {
		s.metrics.verificationMismatches.Add(1)
		logger.Error("canonical prefix shadow mismatch", "revision", published.indexedRevision)
		s.Invalidate()
		return false
	}

	// Serialize the final durable compaction and generation check with every
	// publication/invalidation so stale audits cannot update readiness metadata.
	s.state.Lock()
	defer s.state.Unlock()
	if err := s.backend.ValidateCanonicalShadowRevision(ctx, published.indexedRevision); err != nil ||
		s.snapshot.Load() != published || published.generation != s.generation.Load() ||
		(s.store != nil && s.store.restoring.Load()) {
		if err == nil {
			err = errors.New("canonical prefix shadow changed during verification")
		}
		s.metrics.verificationFailures.Add(1)
		logger.WarnContext(ctx, "canonical prefix shadow verification became stale", "error", err)
		s.invalidateLocked()
		return false
	}
	s.metrics.verificationMatches.Add(1)
	s.metrics.verificationDurationNS.Add(uint64(time.Since(started)))
	s.metrics.verificationRevision.Store(published.indexedRevision)
	s.metrics.verificationSuccessUnix.Store(time.Now().UnixNano())
	return true
}

func (s *canonicalPrefixShadow) recordVerificationFailure(ctx context.Context, err error) {
	s.metrics.verificationFailures.Add(1)
	if errors.Is(err, postgres.ErrCanonicalShadowCompacted) {
		s.metrics.compactionInvalidations.Add(1)
	}
	logger.WarnContext(ctx, "canonical prefix shadow verification failed", "error", err)
	s.Invalidate()
}

func canonicalPrefixSnapshotsEqual(a, b *canonicalPrefixSnapshot) bool {
	if a == nil || b == nil || a.indexedRevision != b.indexedRevision || a.generation != b.generation ||
		!bytes.Equal(a.blob, b.blob) || len(a.entries) != len(b.entries) {
		return false
	}
	for i := range a.entries {
		if a.entries[i] != b.entries[i] {
			return false
		}
	}
	return true
}

func canonicalRootCountsEqual(snapshot *canonicalPrefixSnapshot, counts []int64) bool {
	if snapshot == nil || len(counts) != len(snapshot.config.roots) {
		return false
	}
	for i, root := range snapshot.config.roots {
		count, known := snapshot.Count(root)
		if !known || counts[i] < 0 || count != uint64(counts[i]) {
			return false
		}
	}
	return true
}
