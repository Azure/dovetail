// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package main

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
)

// Watcher manages logical prefix subscriptions. Multiplexed mode shares a
// clientv3.Watcher per configured client; physical mode isolates each logical
// watch in its own Watcher (and gRPC Watch stream, not its own TCP connection).
// A Watcher is started once.
type Watcher struct {
	clients     []*clientv3.Client
	cfg         Config
	reporter    *Reporter
	newWatcher  func(*clientv3.Client) clientv3.Watcher
	statesMu    sync.RWMutex // protects publication of the immutable slice header
	states      []watchState
	launched    atomic.Int64
	established atomic.Int64
	progress    atomic.Int64
	local       atomic.Int64
	unexpected  atomic.Int64
	compacted   atomic.Int64
	terminal    atomic.Int64
}

type watchState struct {
	open         atomic.Bool
	lastResponse atomic.Int64 // Unix nanoseconds; zero means no response observed
}

// WatchStats describes client-observed logical watches, not transport connectivity.
// Established counts subscriptions that have ever received a creation response.
// Open counts returned channels still being consumed, including pre-created ones.
// Stale counts open channels with a known response older than the threshold.
// Unknown counts open channels with no response yet; LastResponse is zero if none
// has ever been received. Quiet healthy watches may be stale: no reconnect count
// or automatic cancellation can be inferred from response age.
type WatchStats struct {
	Launched, Established, Open, Stale, Unknown int64
	LastResponse                                time.Time
	Progress, Events                            int64
	LocalCanceled, UnexpectedClosed             int64
	Compacted, Terminal                         int64
}

func NewWatcher(clients []*clientv3.Client, cfg Config, reporter *Reporter) *Watcher {
	return &Watcher{clients: clients, cfg: cfg, reporter: reporter, newWatcher: clientv3.NewWatcher}
}

// Start waits until every logical watch receives Created, or startup fails.
// The timer covers Watch itself blocking, but never limits an established watch's
// lifetime. Cancel stops the consumers and logger; wg joins them and closes each
// owned Watcher once. Errors return only after that cleanup has completed.
func (w *Watcher) Start(ctx context.Context) (context.CancelFunc, *sync.WaitGroup, error) {
	wg := &sync.WaitGroup{}
	watchCtx, cancel := context.WithCancel(ctx)
	if err := validateWatchConfig(w.cfg); err != nil {
		cancel()
		return cancel, wg, err
	}
	if len(w.clients) == 0 {
		cancel()
		return cancel, wg, errors.New("watch client pool must not be empty")
	}
	for i, cli := range w.clients {
		if cli == nil {
			cancel()
			return cancel, wg, fmt.Errorf("watch client %d is nil", i)
		}
	}
	if err := ctx.Err(); err != nil {
		cancel()
		return cancel, wg, err
	}
	if w.cfg.WatchCount == 0 {
		return cancel, wg, nil
	}

	timer := time.NewTimer(w.cfg.WatchStartupTimeout)
	defer timer.Stop()
	states := make([]watchState, w.cfg.WatchCount)
	w.statesMu.Lock()
	w.states = states
	w.statesMu.Unlock()
	var shared []clientv3.Watcher
	if w.cfg.WatchStreamMode == "multiplexed" {
		for _, cli := range w.clients {
			shared = append(shared, w.newWatcher(cli))
		}
	}
	ready := make(chan struct{})
	failed := make(chan struct{})
	var startupMu sync.Mutex
	var startupErr error
	recordFailure := func(err error) {
		startupMu.Lock()
		defer startupMu.Unlock()
		if startupErr == nil {
			startupErr = err
			close(failed)
		}
	}
	var timedOut atomic.Bool
	startupDone := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer close(startupDone)
		select {
		case <-ready:
		case <-watchCtx.Done():
		case <-timer.C:
			select {
			case <-ready:
				return
			default:
			}
			timedOut.Store(true)
			cancel()
		}
	}()
	// Cache the counter once: the event-consumption hot path only uses atomics.
	events := w.reporter.counter(OpWatch)
	var consumers sync.WaitGroup
	watchIdx := 0
	cumulativeShare := 0
	for _, wp := range []struct {
		prefix string
		share  int
	}{
		{"/registry/pods/", 50},
		{"/registry/events/", 15},
		{"/registry/services/", 10},
		{"/registry/endpointslices/", 10},
		{"/registry/deployments/", 5},
		{"/registry/replicasets/", 5},
		{"/registry/configmaps/", 3},
		{"/registry/secrets/", 2},
	} {
		cumulativeShare += wp.share
		// Cumulative integer boundaries preserve every subscription, even for
		// small/non-round counts. Split the product to avoid integer overflow.
		end := w.cfg.WatchCount/100*cumulativeShare + w.cfg.WatchCount%100*cumulativeShare/100
		bucketStart := watchIdx
		for ; watchIdx < end; watchIdx++ {
			idx := watchIdx
			prefix := wp.prefix
			if w.cfg.WatchScope == "namespace" {
				// Reset namespace assignment per resource; keep client assignment global.
				prefix = fmt.Sprintf("%sns-%d/", prefix, (idx-bucketStart)%w.cfg.Namespaces)
			}
			consumers.Add(1)
			go func() {
				defer consumers.Done()
				w.launched.Add(1)
				var watcher clientv3.Watcher
				if len(shared) > 0 {
					watcher = shared[idx%len(shared)]
				} else {
					watcher = w.newWatcher(w.clients[idx%len(w.clients)])
					defer watcher.Close()
				}
				w.runWatch(watchCtx, watcher, prefix, &states[idx], events, ready, recordFailure)
			}()
		}
	}

	// The returned group joins this logger/owner, which in turn joins all
	// consumers before closing shared Watchers. Context cancellation unblocks
	// clientv3.Watch, so cleanup never waits for a Close it has yet to perform.
	wg.Add(1)
	go func() {
		defer wg.Done()
		ticker := time.NewTicker(10 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-watchCtx.Done():
				consumers.Wait()
				for _, watcher := range shared {
					watcher.Close()
				}
				w.printStats()
				return
			case <-ticker.C:
				w.printStats()
			}
		}
	}()

	var err error
	select {
	case <-ready:
	case <-failed:
		cancel()
	case <-watchCtx.Done():
	}
	// Join the watchdog before returning success so a simultaneous expiry
	// cannot cancel the lifetime context after Start has reported readiness.
	<-startupDone
	startupMu.Lock()
	// This read arbitrates startup success against recorded failures. A watch
	// can still fail after this point, even before the caller receives success.
	err = startupErr
	startupMu.Unlock()
	if err == nil {
		err = watchCtx.Err()
	}
	if timedOut.Load() {
		err = context.DeadlineExceeded
	}
	if err != nil {
		cancel()
		wg.Wait()
		return cancel, wg, fmt.Errorf("watch startup (%d/%d established): %w", w.established.Load(), w.cfg.WatchCount, err)
	}
	fmt.Printf("[watcher] Established %d logical watches (mode=%s, scope=%s, namespaces=%d, clients=%d)\n", w.established.Load(), w.cfg.WatchStreamMode, w.cfg.WatchScope, w.cfg.Namespaces, len(w.clients))
	return cancel, wg, nil
}

func (w *Watcher) runWatch(ctx context.Context, watcher clientv3.Watcher, prefix string, state *watchState, events *atomic.Int64, ready chan struct{}, recordFailure func(error)) {
	watchCh := watcher.Watch(ctx, prefix,
		clientv3.WithPrefix(), clientv3.WithProgressNotify(), clientv3.WithCreatedNotify())
	state.open.Store(true)
	defer state.open.Store(false)
	established := false
	for {
		select {
		case <-ctx.Done():
			w.local.Add(1)
			return
		case resp, ok := <-watchCh:
			if ok {
				state.lastResponse.Store(time.Now().UnixNano())
			}
			if ctx.Err() != nil {
				w.local.Add(1)
				return
			}
			if !ok {
				recordFailure(fmt.Errorf("watch %s channel closed unexpectedly", prefix))
				w.unexpected.Add(1)
				w.reporter.RecordError(OpWatch)
				return
			}
			if err := resp.Err(); err != nil || resp.Canceled {
				if err == nil {
					err = errors.New("server canceled watch")
				}
				// Publish before reporter locking or deferred cleanup can block.
				recordFailure(fmt.Errorf("watch %s terminated: %w", prefix, err))
				if resp.CompactRevision != 0 {
					w.compacted.Add(1)
				} else {
					w.terminal.Add(1)
				}
				w.reporter.RecordError(OpWatch)
				return
			}
			if resp.Created && !established {
				established = true
				if w.established.Add(1) == int64(w.cfg.WatchCount) {
					close(ready)
				}
			}
			if resp.IsProgressNotify() {
				w.progress.Add(1)
			}
			events.Add(int64(len(resp.Events)))
		}
	}
}

func (w *Watcher) Stats(now time.Time) WatchStats {
	w.statesMu.RLock()
	states := w.states
	w.statesMu.RUnlock()
	stats := WatchStats{
		Launched: w.launched.Load(), Established: w.established.Load(),
		Progress: w.progress.Load(), Events: w.reporter.Count(OpWatch),
		LocalCanceled: w.local.Load(), UnexpectedClosed: w.unexpected.Load(),
		Compacted: w.compacted.Load(), Terminal: w.terminal.Load(),
	}
	for i := range states {
		state := &states[i]
		last := state.lastResponse.Load()
		if last != 0 && (stats.LastResponse.IsZero() || last > stats.LastResponse.UnixNano()) {
			stats.LastResponse = time.Unix(0, last)
		}
		if !state.open.Load() {
			continue
		}
		stats.Open++
		if last == 0 {
			stats.Unknown++
		} else if now.Sub(time.Unix(0, last)) > w.cfg.WatchStaleAfter {
			stats.Stale++
		}
	}
	return stats
}

func (w *Watcher) printStats() {
	now := time.Now()
	s := w.Stats(now)
	age := "unknown"
	if !s.LastResponse.IsZero() {
		age = now.Sub(s.LastResponse).Round(time.Millisecond).String()
	}
	fmt.Printf("    [watcher] launched=%d ever_established=%d open_channels=%d stale=%d response_unknown=%d last_response_age=%s progress=%d events=%d local_canceled=%d unexpected_closed=%d compacted=%d terminal=%d\n",
		s.Launched, s.Established, s.Open, s.Stale, s.Unknown, age, s.Progress, s.Events,
		s.LocalCanceled, s.UnexpectedClosed, s.Compacted, s.Terminal)
}
