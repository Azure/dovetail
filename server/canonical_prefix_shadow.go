// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Azure/dovetail/backend"
	"github.com/Azure/dovetail/backend/postgres"
	"github.com/Azure/dovetail/pkg/logger"
)

const (
	defaultCanonicalShadowPollInterval   = time.Second
	defaultCanonicalShadowVerifyInterval = 30 * time.Second
	defaultCanonicalShadowMaxDepth       = 2
	defaultCanonicalShadowMaxEntries     = 1_000_000
)

type canonicalPrefixDelta struct {
	key   []byte
	delta int64
}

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
	committedTransitions    atomic.Uint64
	stagedRevisions         atomic.Uint64
	zeroDeltaRevisions      atomic.Uint64
	publications            atomic.Uint64
	pendingRevisions        atomic.Int64
	lateOutcomes            atomic.Uint64
	conflictingOutcomes     atomic.Uint64
	poisonEvents            atomic.Uint64
	verificationAttempts    atomic.Uint64
	verificationMatches     atomic.Uint64
	verificationMismatches  atomic.Uint64
	verificationFailures    atomic.Uint64
	verificationDurationNS  atomic.Uint64
	verificationRevision    atomic.Int64
	verificationSuccessUnix atomic.Int64

	// Serving metrics. A hit is a request answered from the in-memory snapshot
	// with zero COUNT SQL. Misses fall through to the authoritative SQL path.
	servingCountOnlyHits  atomic.Uint64
	servingListTotalHits  atomic.Uint64
	servingMissNil        atomic.Uint64
	servingMissRevision   atomic.Uint64
	servingMissIneligible atomic.Uint64
}

// canonicalPrefixShadow is mutation-fed and deliberately non-serving. PostgreSQL
// is used only to establish and audit current state; steady-state advancement is
// derived exclusively from successful local commits.
type canonicalPrefixShadow struct {
	store          *Store
	backend        *postgres.Backend
	config         canonicalPrefixConfig
	ranges         []postgres.CanonicalShadowRange
	pollInterval   time.Duration
	verifyInterval time.Duration

	generation atomic.Uint64
	snapshot   atomic.Pointer[canonicalPrefixSnapshot]
	metrics    canonicalPrefixShadowMetrics

	state           sync.Mutex
	builder         *canonicalPrefixBuilder
	indexedRevision int64
	pending         map[int64][]canonicalPrefixDelta
	poisoned        bool
	activeMutations int64

	mu     sync.Mutex
	cancel context.CancelFunc
	done   chan struct{}
}

func newCanonicalPrefixShadow(store *Store, pgBackend *postgres.Backend, roots [][]byte, _ int, verifyInterval time.Duration) (*canonicalPrefixShadow, error) {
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
		pollInterval: defaultCanonicalShadowPollInterval, verifyInterval: verifyInterval,
		pending: make(map[int64][]canonicalPrefixDelta),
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

// Prime synchronously establishes the baseline before the server admits RPCs.
// Failure is fail-closed for the shadow but does not make Store.Open fail.
func (s *canonicalPrefixShadow) Prime(ctx context.Context) error {
	return s.prime(ctx, false)
}

func (s *canonicalPrefixShadow) PrimeAfterRestore(ctx context.Context) error {
	return s.prime(ctx, true)
}

func (s *canonicalPrefixShadow) prime(ctx context.Context, allowRestoring bool) error {
	generation := s.generation.Load()
	s.metrics.generation.Store(generation)
	s.metrics.primeAttempts.Add(1)
	started := time.Now()
	builder, err := newCanonicalPrefixBuilder(s.config)
	if err != nil {
		return err
	}
	revision, rootCounts, err := s.backend.PrimeCurrentCanonicalShadow(ctx, s.ranges, func(key []byte) error {
		return builder.Apply(key, 1)
	})
	s.metrics.primeDurationNanos.Add(uint64(time.Since(started)))
	if err != nil {
		s.metrics.primeFailures.Add(1)
		s.poison()
		return err
	}
	snapshot, err := builder.Snapshot(revision, generation)
	if err != nil || !canonicalRootCountsEqual(snapshot, rootCounts) {
		if err == nil {
			err = errors.New("canonical prefix shadow baseline count mismatch")
		}
		s.metrics.primeFailures.Add(1)
		s.poison()
		return err
	}

	s.state.Lock()
	defer s.state.Unlock()
	if generation != s.generation.Load() || s.activeMutations != 0 || (!allowRestoring && s.store != nil && s.store.restoring.Load()) {
		s.metrics.primeFailures.Add(1)
		return errors.New("canonical prefix shadow generation changed during prime")
	}
	s.builder = builder
	s.indexedRevision = revision
	clear(s.pending)
	s.poisoned = false
	s.publishLocked(snapshot)
	s.metrics.primeSuccesses.Add(1)
	return nil
}

// TryCount returns the exact live-key count for prefix at responseRevision from
// the in-memory snapshot, or ok=false if the shadow cannot authoritatively
// answer (not ready, lagging the requested revision, or structurally
// ineligible). A miss is safe: callers fall through to the authoritative SQL
// count. Misses are classified for observability.
func (s *canonicalPrefixShadow) TryCount(prefix []byte, responseRevision int64) (int64, bool) {
	snap := s.snapshot.Load()
	if snap == nil {
		s.metrics.servingMissNil.Add(1)
		return 0, false
	}
	// The header/data revision and the count revision must be identical; this
	// equality is the hard etcd-revision invariant and must never be loosened
	// to <= to chase hit-rate, or Count and Header.Revision would diverge.
	if snap.indexedRevision != responseRevision {
		s.metrics.servingMissRevision.Add(1)
		return 0, false
	}
	count, ok := snap.Count(prefix)
	if !ok || count > math.MaxInt64 {
		s.metrics.servingMissIneligible.Add(1)
		return 0, false
	}
	return int64(count), true
}

func (s *canonicalPrefixShadow) captureMutationGeneration() (uint64, bool) {
	s.state.Lock()
	defer s.state.Unlock()
	if s.poisoned || s.builder == nil || s.snapshot.Load() == nil {
		return s.generation.Load(), false
	}
	s.activeMutations++
	return s.generation.Load(), true
}

func (s *canonicalPrefixShadow) finishMutation() {
	s.state.Lock()
	defer s.state.Unlock()
	if s.activeMutations <= 0 {
		s.poisonLocked()
		return
	}
	s.activeMutations--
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
	s.cancel, s.done = nil, nil
	s.mu.Unlock()
	if cancel != nil {
		cancel()
		<-done
	}
	s.Invalidate()
}

func (s *canonicalPrefixShadow) Invalidate() {
	s.state.Lock()
	defer s.state.Unlock()
	s.generation.Add(1)
	s.metrics.generation.Store(s.generation.Load())
	s.invalidateLocked()
}

func (s *canonicalPrefixShadow) poison() {
	s.state.Lock()
	defer s.state.Unlock()
	s.poisonLocked()
}

func (s *canonicalPrefixShadow) poisonLocked() {
	if !s.poisoned {
		s.metrics.poisonEvents.Add(1)
	}
	s.poisoned = true
	s.invalidateLocked()
}

func (s *canonicalPrefixShadow) invalidateLocked() {
	s.snapshot.Store(nil)
	s.builder = nil
	s.indexedRevision = 0
	clear(s.pending)
	s.metrics.pendingRevisions.Store(0)
	s.metrics.ready.Store(false)
	s.metrics.indexedRevision.Store(0)
	s.metrics.entries.Store(0)
	s.metrics.modeledBytes.Store(0)
	s.metrics.verificationRevision.Store(0)
	s.metrics.verificationSuccessUnix.Store(0)
}

func (s *canonicalPrefixShadow) RecordCommitted(generation uint64, transitions []backend.LiveTransition) {
	s.state.Lock()
	defer s.state.Unlock()
	if s.poisoned || generation != s.generation.Load() || s.builder == nil {
		s.poisonLocked()
		return
	}
	grouped := make(map[int64][]canonicalPrefixDelta)
	for _, transition := range transitions {
		if transition.Revision <= s.indexedRevision {
			s.metrics.lateOutcomes.Add(1)
			s.poisonLocked()
			return
		}
		delta := int64(0)
		if _, exists := grouped[transition.Revision]; !exists {
			grouped[transition.Revision] = nil
		}
		switch {
		case !transition.WasLive && transition.IsLive:
			delta = 1
		case transition.WasLive && !transition.IsLive:
			delta = -1
		}
		if delta != 0 && canonicalMatchingRoot(s.config.roots, transition.Key) != nil {
			grouped[transition.Revision] = append(grouped[transition.Revision], canonicalPrefixDelta{key: bytes.Clone(transition.Key), delta: delta})
		}
		s.metrics.committedTransitions.Add(1)
	}
	for revision, deltas := range grouped {
		if _, exists := s.pending[revision]; exists {
			s.metrics.conflictingOutcomes.Add(1)
			s.poisonLocked()
			return
		}
		s.pending[revision] = deltas
		s.metrics.stagedRevisions.Add(1)
		if len(deltas) == 0 {
			s.metrics.zeroDeltaRevisions.Add(1)
		}
	}
	s.metrics.pendingRevisions.Store(int64(len(s.pending)))
}

func (s *canonicalPrefixShadow) CommitFailed() {
	s.poison()
}

func (s *canonicalPrefixShadow) run(ctx context.Context, done chan struct{}) {
	defer close(done)
	wake := s.store.SubscribeWatermark()
	defer s.store.UnsubscribeWatermark(wake)
	poll := time.NewTicker(s.pollInterval)
	defer poll.Stop()
	verify := time.NewTicker(s.verifyInterval)
	defer verify.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-wake:
			s.advance()
		case <-poll.C:
			s.advance()
		case <-verify.C:
			s.verifySnapshot(ctx)
		}
	}
}

func (s *canonicalPrefixShadow) advance() {
	// Defense-in-depth: only a writer (leader / single-instance) may publish.
	// Followers are stopped on leadership loss, but this guard also prevents a
	// non-writer from republishing stale counts at a rising SafeRevision.
	if s.store != nil && !s.store.canPublishCanonicalShadow() {
		return
	}
	target := s.store.SafeRevision()
	s.metrics.targetRevision.Store(target)
	s.state.Lock()
	defer s.state.Unlock()
	if s.poisoned || s.builder == nil || s.activeMutations != 0 || target <= s.indexedRevision {
		return
	}
	// A higher revision may have committed first, so a lower revision's
	// WasLive state can already include that higher revision. Wait until the
	// watermark covers every staged transition before netting the window;
	// publishing only a prefix of the physical transition chain is unsafe.
	for revision := range s.pending {
		if revision > target {
			return
		}
	}
	revisions := make([]int64, 0, len(s.pending))
	for revision := range s.pending {
		if revision <= target {
			revisions = append(revisions, revision)
		}
	}
	sort.Slice(revisions, func(i, j int) bool { return revisions[i] < revisions[j] })
	type netDelta struct {
		key   []byte
		delta int64
	}
	netByKey := make(map[string]*netDelta)
	for _, revision := range revisions {
		for _, delta := range s.pending[revision] {
			key := string(delta.key)
			net := netByKey[key]
			if net == nil {
				net = &netDelta{key: delta.key}
				netByKey[key] = net
			}
			net.delta += delta.delta
		}
	}
	// PostgreSQL serializes each key's physical mutations, but revision
	// allocation and commit order can differ for range and lease operations.
	// Cardinality deltas telescope, so apply one net transition per key for
	// the complete revision window rather than replaying physical transitions
	// in revision order.
	for _, net := range netByKey {
		if net.delta == 0 {
			continue
		}
		if err := s.builder.Apply(net.key, net.delta); err != nil {
			s.poisonLocked()
			return
		}
	}
	for _, revision := range revisions {
		delete(s.pending, revision)
	}
	snapshot, err := s.builder.Snapshot(target, s.generation.Load())
	if err != nil {
		s.poisonLocked()
		return
	}
	s.indexedRevision = target
	s.metrics.pendingRevisions.Store(int64(len(s.pending)))
	s.metrics.publications.Add(1)
	s.publishLocked(snapshot)
}

func (s *canonicalPrefixShadow) publishLocked(snapshot *canonicalPrefixSnapshot) {
	s.snapshot.Store(snapshot)
	s.metrics.ready.Store(true)
	s.metrics.indexedRevision.Store(snapshot.indexedRevision)
	s.metrics.targetRevision.Store(snapshot.indexedRevision)
	s.metrics.entries.Store(int64(len(snapshot.entries)))
	s.metrics.modeledBytes.Store(snapshot.ModeledBytes())
}

func (s *canonicalPrefixShadow) verifySnapshot(ctx context.Context) bool {
	published := s.snapshot.Load()
	if published == nil {
		return false
	}
	s.metrics.verificationAttempts.Add(1)
	started := time.Now()
	generation := published.generation
	auditBuilder, err := newCanonicalPrefixBuilder(s.config)
	if err != nil {
		s.recordVerificationFailure(ctx, err)
		return false
	}
	revision, rootCounts, err := s.backend.PrimeCurrentCanonicalShadow(ctx, s.ranges, func(key []byte) error {
		return auditBuilder.Apply(key, 1)
	})
	if err != nil {
		s.recordVerificationFailure(ctx, err)
		return false
	}
	if revision != published.indexedRevision || (s.store != nil && s.store.SafeRevision() != revision) {
		return false
	}
	audited, err := auditBuilder.Snapshot(revision, generation)
	if err != nil || !canonicalPrefixSnapshotsEqual(published, audited) || !canonicalRootCountsEqual(audited, rootCounts) {
		s.metrics.verificationMismatches.Add(1)
		if err == nil {
			err = errors.New("canonical prefix shadow mismatch")
		}
		s.recordVerificationFailure(ctx, err)
		return false
	}
	s.state.Lock()
	defer s.state.Unlock()
	if s.snapshot.Load() != published || s.poisoned || s.activeMutations != 0 || generation != s.generation.Load() ||
		(s.store != nil && s.store.restoring.Load()) {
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
	logger.WarnContext(ctx, "canonical prefix shadow verification failed", "error", err)
	s.poison()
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
