// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package main

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"golang.org/x/time/rate"
)

const slowWatchValueHeaderSize = 24

var slowWatchValueMagic = [8]byte{'s', 'l', 'o', 'w', 'w', 'a', 't', 'c'}

type sequenceSet struct {
	mu   sync.RWMutex
	bits []uint64
	max  int64
}

func (s *sequenceSet) add(sequence int64) bool {
	if sequence <= 0 {
		return false
	}
	word := int((sequence - 1) / 64)
	bit := uint((sequence - 1) % 64)
	s.mu.Lock()
	defer s.mu.Unlock()
	if word >= len(s.bits) {
		s.bits = append(s.bits, make([]uint64, word-len(s.bits)+1)...)
	}
	mask := uint64(1) << bit
	duplicate := s.bits[word]&mask != 0
	s.bits[word] |= mask
	if sequence > s.max {
		s.max = sequence
	}
	return duplicate
}

func (s *sequenceSet) contains(sequence int64) bool {
	if sequence <= 0 {
		return false
	}
	word := int((sequence - 1) / 64)
	bit := uint((sequence - 1) % 64)
	s.mu.RLock()
	defer s.mu.RUnlock()
	return word < len(s.bits) && s.bits[word]&(uint64(1)<<bit) != 0
}

func (s *sequenceSet) maxSequence() int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.max
}

func (s *sequenceSet) countMissingFrom(expected *sequenceSet) int64 {
	return s.countMissingThrough(expected, expected.maxSequence())
}

func (s *sequenceSet) countMissingThrough(expected *sequenceSet, target int64) int64 {
	expected.mu.RLock()
	s.mu.RLock()
	defer expected.mu.RUnlock()
	defer s.mu.RUnlock()

	var missing int64
	lastWord := int((target - 1) / 64)
	for i, expectedWord := range expected.bits {
		if target <= 0 || i > lastWord {
			break
		}
		if i == lastWord && target%64 != 0 {
			expectedWord &= uint64(1)<<(uint(target)%64) - 1
		}
		seenWord := uint64(0)
		if i < len(s.bits) {
			seenWord = s.bits[i]
		}
		missing += int64(populationCount(expectedWord &^ seenWord))
	}
	return missing
}

func populationCount(value uint64) int {
	count := 0
	for value != 0 {
		value &= value - 1
		count++
	}
	return count
}

type latencyHistogram struct {
	mu      sync.Mutex
	bounds  []time.Duration
	counts  []int64
	count   int64
	maximum time.Duration
}

func newLatencyHistogram() *latencyHistogram {
	bounds := []time.Duration{
		1 * time.Millisecond, 2 * time.Millisecond, 5 * time.Millisecond,
		10 * time.Millisecond, 20 * time.Millisecond, 50 * time.Millisecond,
		100 * time.Millisecond, 200 * time.Millisecond, 500 * time.Millisecond,
		1 * time.Second, 2 * time.Second, 5 * time.Second, 10 * time.Second,
		30 * time.Second, 1 * time.Minute, 2 * time.Minute, 5 * time.Minute,
	}
	return &latencyHistogram{bounds: bounds, counts: make([]int64, len(bounds)+1)}
}

func (h *latencyHistogram) observe(value time.Duration) {
	h.mu.Lock()
	defer h.mu.Unlock()
	index := sort.Search(len(h.bounds), func(i int) bool { return value <= h.bounds[i] })
	h.counts[index]++
	h.count++
	if value > h.maximum {
		h.maximum = value
	}
}

func (h *latencyHistogram) percentile(percent int) time.Duration {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.count == 0 {
		return 0
	}
	target := (h.count*int64(percent) + 99) / 100
	var cumulative int64
	for i, count := range h.counts {
		cumulative += count
		if cumulative >= target {
			if i == len(h.bounds) {
				return h.maximum
			}
			return h.bounds[i]
		}
	}
	return h.maximum
}

func (h *latencyHistogram) max() time.Duration {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.maximum
}

type slowWatchObserver struct {
	name          string
	class         string
	seen          sequenceSet
	received      atomic.Int64
	unique        atomic.Int64
	duplicates    atomic.Int64
	highestSeen   atomic.Int64
	progress      atomic.Int64
	decodeErrors  atomic.Int64
	deliveryAge   *latencyHistogram
	catchupMu     sync.Mutex
	catchupTarget int64
	catchupRemain int64
	catchupSet    *sequenceSet
	catchupStart  time.Time
	catchups      []time.Duration
	catchupMisses int64
}

func newSlowWatchObserver(name, class string) *slowWatchObserver {
	return &slowWatchObserver{name: name, class: class, deliveryAge: newLatencyHistogram()}
}

func (o *slowWatchObserver) observe(sequence int64, writtenAt time.Time) {
	o.catchupMu.Lock()
	defer o.catchupMu.Unlock()
	if o.seen.add(sequence) {
		o.duplicates.Add(1)
		return
	}
	o.unique.Add(1)
	for {
		previous := o.highestSeen.Load()
		if sequence <= previous {
			break
		}
		if o.highestSeen.CompareAndSwap(previous, sequence) {
			break
		}
	}
	o.deliveryAge.observe(time.Since(writtenAt))

	if o.catchupRemain > 0 && sequence <= o.catchupTarget && o.catchupSet.contains(sequence) {
		o.catchupRemain--
		if o.catchupRemain == 0 {
			o.catchups = append(o.catchups, time.Since(o.catchupStart))
		}
	}
}

func (o *slowWatchObserver) startCatchup(target int64, successful *sequenceSet, now time.Time) {
	o.catchupMu.Lock()
	defer o.catchupMu.Unlock()
	catchupSet := successful.cloneThrough(target)
	missing := o.seen.countMissingThrough(catchupSet, target)
	if o.catchupRemain > 0 {
		o.catchupMisses++
	}
	o.catchupTarget = target
	o.catchupRemain = missing
	o.catchupSet = catchupSet
	o.catchupStart = now
	if missing == 0 {
		o.catchups = append(o.catchups, 0)
	}
}

func (s *sequenceSet) cloneThrough(target int64) *sequenceSet {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.cloneThroughLocked(target)
}

func (s *sequenceSet) cloneThroughLocked(target int64) *sequenceSet {
	clone := &sequenceSet{}
	if target <= 0 {
		return clone
	}
	words := int((target-1)/64) + 1
	if words > len(s.bits) {
		words = len(s.bits)
	}
	clone.bits = append(clone.bits, s.bits[:words]...)
	if target%64 != 0 && len(clone.bits) > 0 {
		clone.bits[len(clone.bits)-1] &= uint64(1)<<(uint(target)%64) - 1
	}
	clone.max = target
	return clone
}

func (o *slowWatchObserver) finishCatchup() {
	o.catchupMu.Lock()
	defer o.catchupMu.Unlock()
	if o.catchupRemain > 0 {
		o.catchupMisses++
		o.catchupRemain = 0
	}
}

type pauseController struct {
	mu        sync.RWMutex
	paused    bool
	resume    chan struct{}
	changed   chan struct{}
	allPaused chan struct{}
	expected  int
	acked     int
	epoch     int64
	pauses    atomic.Int64
	active    atomic.Bool
}

func newPauseController(expected ...int) *pauseController {
	count := 1
	if len(expected) > 0 {
		count = expected[0]
	}
	return &pauseController{resume: make(chan struct{}), changed: make(chan struct{}), expected: count}
}

func (p *pauseController) setPaused(paused bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.paused == paused {
		return
	}
	p.paused = paused
	p.active.Store(paused)
	if paused {
		p.resume = make(chan struct{})
		p.allPaused = make(chan struct{})
		p.acked = 0
		p.epoch++
		close(p.changed)
		p.changed = make(chan struct{})
		p.pauses.Add(1)
		return
	}
	close(p.resume)
	close(p.changed)
	p.changed = make(chan struct{})
}

func (p *pauseController) wait(ctx context.Context, acknowledgedEpoch *int64) error {
	p.mu.Lock()
	if !p.paused {
		p.mu.Unlock()
		return nil
	}
	resume := p.resume
	if *acknowledgedEpoch != p.epoch {
		*acknowledgedEpoch = p.epoch
		p.acked++
		if p.acked == p.expected {
			close(p.allPaused)
		}
	}
	p.mu.Unlock()
	select {
	case <-resume:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (p *pauseController) waitForPause(ctx context.Context) error {
	p.mu.RLock()
	if !p.paused {
		p.mu.RUnlock()
		return nil
	}
	allPaused := p.allPaused
	p.mu.RUnlock()
	select {
	case <-allPaused:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (p *pauseController) change() <-chan struct{} {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.changed
}

func pauseChange(pauses *pauseController) <-chan struct{} {
	if pauses == nil {
		return nil
	}
	return pauses.change()
}

type slowWatchStats struct {
	attempted       atomic.Int64
	succeeded       atomic.Int64
	failed          atomic.Int64
	writeCanceled   atomic.Int64
	watchErrors     atomic.Int64
	cancellations   atomic.Int64
	compactions     atomic.Int64
	channelClosures atomic.Int64
	successful      sequenceSet
	observers       []*slowWatchObserver
}

func validateSlowWatchConfig(cfg Config) error {
	switch {
	case strings.TrimSpace(cfg.SlowWatchPrefix) == "":
		return errors.New("slowwatch prefix must not be empty")
	case cfg.SlowWatchKeys <= 0:
		return errors.New("slowwatch keys must be positive")
	case cfg.SlowWatchFastWatchers <= 0:
		return errors.New("slowwatch fast watchers must be positive")
	case cfg.SlowWatchSlowWatchers <= 0:
		return errors.New("slowwatch slow watchers must be positive")
	case cfg.SlowWatchConsumeQPS < 0:
		return errors.New("slowwatch consume QPS must not be negative")
	case cfg.QPS <= 0:
		return errors.New("write QPS must be positive")
	case cfg.Concurrency <= 0:
		return errors.New("concurrency must be positive")
	case cfg.ValueSize < slowWatchValueHeaderSize:
		return fmt.Errorf("value size must be at least %d bytes", slowWatchValueHeaderSize)
	case cfg.SteadyDuration <= 0:
		return errors.New("duration must be positive")
	case cfg.SlowWatchDrainTimeout <= 0:
		return errors.New("slowwatch drain timeout must be positive")
	case cfg.SlowWatchPauseAfter < 0 || cfg.SlowWatchPauseDuration < 0 || cfg.SlowWatchPauseInterval < 0:
		return errors.New("slowwatch pause durations must not be negative")
	case cfg.SlowWatchPauseAfter > 0 && cfg.SlowWatchPauseDuration <= 0:
		return errors.New("slowwatch pause duration must be positive when pauses are enabled")
	case cfg.SlowWatchPauseInterval > 0 && cfg.SlowWatchPauseAfter <= 0:
		return errors.New("slowwatch pause after must be positive for periodic pauses")
	case cfg.SlowWatchPauseInterval > 0 && cfg.SlowWatchPauseDuration >= cfg.SlowWatchPauseInterval:
		return errors.New("slowwatch pause duration must be shorter than pause interval")
	case cfg.SlowWatchConsumeQPS == 0 && cfg.SlowWatchPauseAfter == 0:
		return errors.New("configure fixed-rate consumption or a complete pause")
	}
	return nil
}

func encodeSlowWatchValue(sequence int64, writtenAt time.Time, size int) []byte {
	value := make([]byte, size)
	copy(value, slowWatchValueMagic[:])
	binary.BigEndian.PutUint64(value[8:16], uint64(sequence))
	binary.BigEndian.PutUint64(value[16:24], uint64(writtenAt.UnixNano()))
	return value
}

func decodeSlowWatchValue(value []byte) (int64, time.Time, error) {
	if len(value) < slowWatchValueHeaderSize || string(value[:8]) != string(slowWatchValueMagic[:]) {
		return 0, time.Time{}, errors.New("invalid slowwatch value")
	}
	sequence := int64(binary.BigEndian.Uint64(value[8:16]))
	writtenAt := time.Unix(0, int64(binary.BigEndian.Uint64(value[16:24])))
	if sequence <= 0 {
		return 0, time.Time{}, errors.New("invalid slowwatch sequence")
	}
	return sequence, writtenAt, nil
}

func runSlowWatch(ctx context.Context, clients, watchClients []*clientv3.Client, cfg Config, reporter *Reporter) error {
	if len(clients) == 0 || len(watchClients) == 0 {
		return errors.New("slowwatch requires write and watch clients")
	}
	if err := validateSlowWatchConfig(cfg); err != nil {
		return err
	}

	fmt.Println("=== etcdbench: slow-consumer watch ===")
	fmt.Printf("  Prefix:          %q (%d-key update ring)\n", cfg.SlowWatchPrefix, cfg.SlowWatchKeys)
	fmt.Printf("  Writes:          %d QPS for %s (%d workers)\n", cfg.QPS, cfg.SteadyDuration, cfg.Concurrency)
	fmt.Printf("  Watchers:        %d fast + %d slow on the same prefix\n", cfg.SlowWatchFastWatchers, cfg.SlowWatchSlowWatchers)
	if cfg.SlowWatchConsumeQPS > 0 {
		fmt.Printf("  Slow consumption: %d events/s per watcher\n", cfg.SlowWatchConsumeQPS)
	} else {
		fmt.Println("  Slow consumption: unrestricted between pauses")
	}
	if cfg.SlowWatchPauseAfter > 0 {
		profile := "one-shot"
		if cfg.SlowWatchPauseInterval > 0 {
			profile = fmt.Sprintf("every %s", cfg.SlowWatchPauseInterval)
		}
		fmt.Printf("  Complete pauses: %s for %s, first after %s\n", profile, cfg.SlowWatchPauseDuration, cfg.SlowWatchPauseAfter)
	}

	cleanupResponse, err := clients[0].Delete(ctx, cfg.SlowWatchPrefix, clientv3.WithPrefix())
	if err != nil {
		return fmt.Errorf("failed to clear slowwatch prefix: %w", err)
	}
	startRevision := cleanupResponse.Header.Revision + 1

	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()
	watchCtx, cancelWatches := context.WithCancel(runCtx)
	defer cancelWatches()
	stats := &slowWatchStats{}
	pauses := newPauseController(cfg.SlowWatchSlowWatchers)
	created := make(chan error, cfg.SlowWatchFastWatchers+cfg.SlowWatchSlowWatchers)
	watchFailures := make(chan error, cfg.SlowWatchFastWatchers+cfg.SlowWatchSlowWatchers)
	var watchWG sync.WaitGroup

	startObserver := func(class string, index int, consumeQPS int, controller *pauseController) {
		observer := newSlowWatchObserver(fmt.Sprintf("%s-%d", class, index+1), class)
		stats.observers = append(stats.observers, observer)
		clientIndex := index
		if class == "slow" && len(watchClients) > 1 {
			clientIndex += (len(watchClients) + 1) / 2
		}
		cli := watchClients[clientIndex%len(watchClients)]
		watchWG.Add(1)
		go func() {
			defer watchWG.Done()
			runSlowWatchObserver(watchCtx, cli, cfg.SlowWatchPrefix, startRevision, consumeQPS, controller, observer, stats, created, watchFailures, cancelRun)
		}()
	}
	for i := 0; i < cfg.SlowWatchFastWatchers; i++ {
		startObserver("fast", i, 0, nil)
	}
	for i := 0; i < cfg.SlowWatchSlowWatchers; i++ {
		startObserver("slow", i, cfg.SlowWatchConsumeQPS, pauses)
	}
	for range stats.observers {
		if createErr := <-created; createErr != nil {
			cancelWatches()
			watchWG.Wait()
			return createErr
		}
	}

	benchmarkStart := time.Now()
	writeCtx, cancelWrites := context.WithTimeout(runCtx, cfg.SteadyDuration)
	defer cancelWrites()
	writesDone := make(chan struct{})
	var pauseWG sync.WaitGroup
	if cfg.SlowWatchPauseAfter > 0 {
		pauseWG.Add(1)
		go func() {
			defer pauseWG.Done()
			runSlowWatchPauses(runCtx, writesDone, benchmarkStart.Add(cfg.SteadyDuration), cfg, pauses, stats)
		}()
	}

	progressDone := make(chan struct{})
	go printSlowWatchProgress(progressDone, benchmarkStart, cfg, pauses, stats)
	runSlowWatchWriters(writeCtx, clients, cfg, reporter, stats)
	writeElapsed := time.Since(benchmarkStart)
	close(writesDone)
	cancelWrites()
	pauseWG.Wait()
	pauses.setPaused(false)
	select {
	case watchErr := <-watchFailures:
		close(progressDone)
		cancelWatches()
		watchWG.Wait()
		return watchErr
	default:
	}

	drainStart := time.Now()
	drainDeadline := time.NewTimer(cfg.SlowWatchDrainTimeout)
	drainTicker := time.NewTicker(100 * time.Millisecond)
	drained := false
	for !drained {
		drained = true
		for _, observer := range stats.observers {
			if observer.seen.countMissingFrom(&stats.successful) != 0 {
				drained = false
				break
			}
		}
		if drained {
			break
		}
		select {
		case <-ctx.Done():
			drained = false
			goto drainComplete
		case watchErr := <-watchFailures:
			close(progressDone)
			cancelWatches()
			watchWG.Wait()
			return watchErr
		case <-drainDeadline.C:
			goto drainComplete
		case <-drainTicker.C:
		}
	}

drainComplete:
	if !drainDeadline.Stop() {
		select {
		case <-drainDeadline.C:
		default:
		}
	}
	drainTicker.Stop()
	close(progressDone)
	cancelWatches()
	watchWG.Wait()
	select {
	case watchErr := <-watchFailures:
		return watchErr
	default:
	}
	for _, observer := range stats.observers {
		observer.finishCatchup()
	}
	printSlowWatchSummary(writeElapsed, time.Since(drainStart), drained, pauses, stats)
	reporter.Report(writeElapsed)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return nil
}

func runSlowWatchWriters(ctx context.Context, clients []*clientv3.Client, cfg Config, reporter *Reporter, stats *slowWatchStats) {
	limiter := rate.NewLimiter(rate.Limit(cfg.QPS), 1)
	jobs := make(chan int64)
	var wg sync.WaitGroup
	for worker := 0; worker < cfg.Concurrency; worker++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			cli := clients[workerID%len(clients)]
			for sequence := range jobs {
				stats.attempted.Add(1)
				writtenAt := time.Now()
				key := fmt.Sprintf("%skey-%08d", cfg.SlowWatchPrefix, (sequence-1)%int64(cfg.SlowWatchKeys))
				start := time.Now()
				_, err := cli.Put(ctx, key, string(encodeSlowWatchValue(sequence, writtenAt, cfg.ValueSize)))
				if err != nil {
					if ctx.Err() != nil {
						stats.writeCanceled.Add(1)
					} else {
						stats.failed.Add(1)
						reporter.RecordError(OpPut)
					}
					continue
				}
				stats.successful.add(sequence)
				stats.succeeded.Add(1)
				reporter.Record(OpPut, time.Since(start))
			}
		}(worker)
	}

	var sequence int64
	for {
		if err := limiter.Wait(ctx); err != nil {
			break
		}
		sequence++
		select {
		case jobs <- sequence:
		case <-ctx.Done():
			close(jobs)
			wg.Wait()
			return
		}
	}
	close(jobs)
	wg.Wait()
}

func runSlowWatchObserver(ctx context.Context, cli *clientv3.Client, prefix string, revision int64, consumeQPS int, pauses *pauseController, observer *slowWatchObserver, stats *slowWatchStats, created chan<- error, failures chan<- error, cancel context.CancelFunc) {
	watcher := clientv3.NewWatcher(cli)
	defer watcher.Close()
	watchCh := watcher.Watch(ctx, prefix, clientv3.WithPrefix(), clientv3.WithRev(revision), clientv3.WithCreatedNotify(), clientv3.WithProgressNotify())
	var limiter *rate.Limiter
	if consumeQPS > 0 {
		limiter = rate.NewLimiter(rate.Limit(consumeQPS), 1)
	}
	createdSent := false
	var acknowledgedPause int64
	reportFailure := func(err error) {
		select {
		case failures <- err:
		default:
		}
		cancel()
	}
	defer func() {
		if !createdSent {
			created <- fmt.Errorf("watch %s closed before creation", observer.name)
		}
	}()

	for {
		if pauses != nil {
			if err := pauses.wait(ctx, &acknowledgedPause); err != nil {
				return
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-pauseChange(pauses):
			continue
		case response, ok := <-watchCh:
			if !ok {
				if ctx.Err() == nil {
					stats.channelClosures.Add(1)
					reportFailure(fmt.Errorf("watch %s channel closed", observer.name))
				}
				return
			}
			if response.Created && !createdSent {
				createdSent = true
				created <- nil
			}
			if response.Canceled {
				if ctx.Err() == nil {
					stats.cancellations.Add(1)
					if response.CompactRevision > 0 {
						stats.compactions.Add(1)
					}
					reportFailure(fmt.Errorf("watch %s canceled: %w", observer.name, response.Err()))
				}
				return
			}
			if err := response.Err(); err != nil {
				if ctx.Err() == nil {
					stats.watchErrors.Add(1)
					reportFailure(fmt.Errorf("watch %s failed: %w", observer.name, err))
				}
				return
			}
			if len(response.Events) == 0 && !response.Created {
				observer.progress.Add(1)
			}
			for _, event := range response.Events {
				observer.received.Add(1)
				if limiter != nil {
					if err := limiter.Wait(ctx); err != nil {
						return
					}
				}
				sequence, writtenAt, err := decodeSlowWatchValue(event.Kv.Value)
				if err != nil {
					observer.decodeErrors.Add(1)
					continue
				}
				observer.observe(sequence, writtenAt)
			}
		}
	}
}

func runSlowWatchPauses(ctx context.Context, writesDone <-chan struct{}, writeDeadline time.Time, cfg Config, pauses *pauseController, stats *slowWatchStats) {
	nextPause := time.NewTimer(cfg.SlowWatchPauseAfter)
	defer nextPause.Stop()
	for {
		select {
		case <-ctx.Done():
			pauses.setPaused(false)
			return
		case <-writesDone:
			return
		case <-nextPause.C:
		}
		if time.Until(writeDeadline) < cfg.SlowWatchPauseDuration {
			return
		}
		pauses.setPaused(true)
		pauseCtx, cancelPause := context.WithDeadline(ctx, writeDeadline)
		err := pauses.waitForPause(pauseCtx)
		cancelPause()
		if err != nil {
			pauses.setPaused(false)
			return
		}
		remaining := time.Until(writeDeadline)
		if remaining < cfg.SlowWatchPauseDuration {
			pauses.setPaused(false)
			return
		}
		pauseTimer := time.NewTimer(cfg.SlowWatchPauseDuration)
		select {
		case <-ctx.Done():
			if !pauseTimer.Stop() {
				<-pauseTimer.C
			}
			pauses.setPaused(false)
			return
		case <-pauseTimer.C:
		}
		stats.successful.mu.Lock()
		target := stats.successful.max
		snapshot := stats.successful.cloneThroughLocked(target)
		now := time.Now()
		for _, observer := range stats.observers {
			if observer.class == "slow" {
				observer.startCatchup(target, snapshot, now)
			}
		}
		pauses.setPaused(false)
		stats.successful.mu.Unlock()
		if cfg.SlowWatchPauseInterval == 0 {
			return
		}
		select {
		case <-writesDone:
			return
		default:
		}
		nextPause.Reset(cfg.SlowWatchPauseInterval - cfg.SlowWatchPauseDuration)
	}
}

func printSlowWatchProgress(done <-chan struct{}, start time.Time, cfg Config, pauses *pauseController, stats *slowWatchStats) {
	ticker := time.NewTicker(cfg.ProgressInterval)
	defer ticker.Stop()
	for {
		select {
		case <-done:
			return
		case <-ticker.C:
			elapsed := time.Since(start).Seconds()
			fmt.Printf("    [slowwatch] writes=%d (%.0f/s) failed=%d paused=%t", stats.succeeded.Load(), float64(stats.succeeded.Load())/elapsed, stats.failed.Load(), pauses.active.Load())
			for _, observer := range stats.observers {
				lag := observer.seen.countMissingFrom(&stats.successful)
				fmt.Printf(" %s={recv:%d unique:%d lag:%d dup:%d missing:%d}", observer.name, observer.received.Load(), observer.unique.Load(), lag, observer.duplicates.Load(), observer.seen.countMissingFrom(&stats.successful))
			}
			fmt.Println()
		}
	}
}

func printSlowWatchSummary(writeElapsed, drainElapsed time.Duration, drained bool, pauses *pauseController, stats *slowWatchStats) {
	fmt.Println("---------------- slowwatch summary ----------------")
	fmt.Printf("  writes: attempted=%d succeeded=%d failed=%d canceled=%d (%.1f writes/s)\n", stats.attempted.Load(), stats.succeeded.Load(), stats.failed.Load(), stats.writeCanceled.Load(), float64(stats.succeeded.Load())/writeElapsed.Seconds())
	fmt.Printf("  drain: elapsed=%s caught_up=%t\n", drainElapsed.Round(time.Millisecond), drained)
	fmt.Printf("  pauses: %d\n", pauses.pauses.Load())
	fmt.Printf("  watch failures: errors=%d cancellations=%d compactions=%d channel_closures=%d\n", stats.watchErrors.Load(), stats.cancellations.Load(), stats.compactions.Load(), stats.channelClosures.Load())
	for _, observer := range stats.observers {
		observer.catchupMu.Lock()
		catchups := append([]time.Duration(nil), observer.catchups...)
		catchupMisses := observer.catchupMisses
		observer.catchupMu.Unlock()
		fmt.Printf("  %s (%s): received=%d unique=%d duplicates=%d final_missing=%d progress=%d decode_errors=%d end_to_end_age={p50:%s p95:%s p99:%s max:%s}",
			observer.name, observer.class, observer.received.Load(), observer.unique.Load(), observer.duplicates.Load(), observer.seen.countMissingFrom(&stats.successful), observer.progress.Load(), observer.decodeErrors.Load(),
			observer.deliveryAge.percentile(50), observer.deliveryAge.percentile(95), observer.deliveryAge.percentile(99), observer.deliveryAge.max())
		if len(catchups) > 0 || catchupMisses > 0 {
			fmt.Printf(" catchups=%v incomplete_catchups=%d", catchups, catchupMisses)
		}
		fmt.Println()
	}
	fmt.Println("---------------------------------------------------")
}
