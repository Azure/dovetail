// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package main

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
)

type benchmarkFakeWatcher struct {
	watch  func(context.Context, string, ...clientv3.OpOption) clientv3.WatchChan
	closed atomic.Int64
}

func (f *benchmarkFakeWatcher) Watch(ctx context.Context, key string, opts ...clientv3.OpOption) clientv3.WatchChan {
	return f.watch(ctx, key, opts...)
}

func (f *benchmarkFakeWatcher) RequestProgress(context.Context) error { return nil }
func (f *benchmarkFakeWatcher) Close() error {
	f.closed.Add(1)
	return nil
}

func TestWatchConfig(t *testing.T) {
	t.Parallel()
	defaults := DefaultConfig()
	assert.Equal(t, "multiplexed", defaults.WatchStreamMode)
	assert.Equal(t, time.Minute, defaults.WatchStartupTimeout)
	assert.Equal(t, 30*time.Second, defaults.WatchStaleAfter)
	tests := []struct {
		name  string
		edit  func(*Config)
		valid bool
	}{
		{"defaults", func(*Config) {}, true},
		{"physical", func(c *Config) { c.WatchStreamMode = "physical" }, true},
		{"zero watches", func(c *Config) { c.WatchCount = 0 }, true},
		{"negative watches", func(c *Config) { c.WatchCount = -1 }, false},
		{"empty mode", func(c *Config) { c.WatchStreamMode = "" }, false},
		{"invalid mode", func(c *Config) { c.WatchStreamMode = "shared" }, false},
		{"zero startup", func(c *Config) { c.WatchStartupTimeout = 0 }, false},
		{"negative startup", func(c *Config) { c.WatchStartupTimeout = -time.Second }, false},
		{"zero stale", func(c *Config) { c.WatchStaleAfter = 0 }, false},
		{"negative stale", func(c *Config) { c.WatchStaleAfter = -time.Second }, false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			cfg := defaults
			test.edit(&cfg)
			err := validateWatchConfig(cfg)
			if test.valid {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
		})
	}
}

func TestWatchClientValidation(t *testing.T) {
	t.Parallel()
	for _, clients := range [][]*clientv3.Client{nil, {nil}, {{}, nil}} {
		t.Run(fmt.Sprintf("clients=%d", len(clients)), func(t *testing.T) {
			t.Parallel()
			w := NewWatcher(clients, DefaultConfig(), NewReporter())
			cancel, wg, err := w.Start(context.Background())
			require.Error(t, err)
			cancel()
			wg.Wait()
		})
	}
	for _, count := range []int{-1, 0} {
		_, err := createClients(DefaultConfig(), count)
		require.Error(t, err)
	}
}

func TestWatchModesAndExactCounts(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"multiplexed", "physical"} {
		for _, count := range []int{0, 1, 2, 9, 10, 37, 100, 101, 1001} {
			t.Run(fmt.Sprintf("%s/%d", mode, count), func(t *testing.T) {
				t.Parallel()
				cfg := DefaultConfig()
				cfg.WatchStreamMode, cfg.WatchCount = mode, count
				clients := []*clientv3.Client{{}, {}, {}}
				w := NewWatcher(clients, cfg, NewReporter())
				var mu sync.Mutex
				factories := make(map[*clientv3.Client]int)
				calls := make(map[string]int)
				var fakes []*benchmarkFakeWatcher
				var invalidOptions atomic.Bool
				w.newWatcher = func(cli *clientv3.Client) clientv3.Watcher {
					fake := &benchmarkFakeWatcher{watch: func(ctx context.Context, key string, opts ...clientv3.OpOption) clientv3.WatchChan {
						op := clientv3.OpWatch(key, opts...)
						_, deadline := ctx.Deadline()
						if !op.IsCreatedNotify() || !op.IsProgressNotify() || string(op.RangeBytes()) != clientv3.GetPrefixRangeEnd(key) || deadline {
							invalidOptions.Store(true)
						}
						mu.Lock()
						calls[key]++
						mu.Unlock()
						ch := make(chan clientv3.WatchResponse, 1)
						ch <- clientv3.WatchResponse{Created: true}
						return ch
					}}
					mu.Lock()
					factories[cli]++
					fakes = append(fakes, fake)
					mu.Unlock()
					return fake
				}
				cancel, wg, err := w.Start(context.Background())
				t.Cleanup(func() { cancel(); wg.Wait() })
				require.NoError(t, err)
				stats := w.Stats(time.Now())
				assert.Equal(t, int64(count), stats.Launched)
				assert.Equal(t, int64(count), stats.Established)
				assert.Equal(t, int64(count), stats.Open)
				assert.False(t, invalidOptions.Load())
				mu.Lock()
				if count == 0 {
					assert.Empty(t, fakes)
				} else if mode == "multiplexed" {
					assert.Len(t, fakes, len(clients))
					for _, cli := range clients {
						assert.Equal(t, 1, factories[cli])
					}
				} else {
					assert.Len(t, fakes, count)
					for i, cli := range clients {
						assert.Equal(t, (count+len(clients)-1-i)/len(clients), factories[cli])
					}
				}
				total := 0
				for _, n := range calls {
					total += n
				}
				assert.Equal(t, count, total)
				if count == 100 {
					assert.Equal(t, map[string]int{
						"/registry/pods/": 50, "/registry/events/": 15,
						"/registry/services/": 10, "/registry/endpointslices/": 10,
						"/registry/deployments/": 5, "/registry/replicasets/": 5,
						"/registry/configmaps/": 3, "/registry/secrets/": 2,
					}, calls)
				}
				mu.Unlock()
				cancel()
				wg.Wait()
				cancel()
				wg.Wait()
				for _, fake := range fakes {
					assert.Equal(t, int64(1), fake.closed.Load())
				}
				stats = w.Stats(time.Now())
				assert.Zero(t, stats.Open)
				assert.Equal(t, int64(count), stats.LocalCanceled)
				assert.Zero(t, w.reporter.ErrorCount(OpWatch))
			})
		}
	}
}

func TestWatchStartupFailures(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name                            string
		blocked, closed                 bool
		response                        clientv3.WatchResponse
		deadline                        bool
		compacted, terminal, unexpected int64
	}{
		{name: "blocked Watch", blocked: true, deadline: true},
		{name: "no Created", deadline: true},
		{name: "progress is not Created", response: clientv3.WatchResponse{Header: &pb.ResponseHeader{Revision: 1}}, deadline: true},
		{name: "closed channel", closed: true, unexpected: 1},
		{name: "compacted", response: clientv3.WatchResponse{Canceled: true, CompactRevision: 5}, compacted: 1},
		{name: "terminal", response: clientv3.WatchResponse{Canceled: true, CancelReason: "denied"}, terminal: 1},
	}
	for _, test := range tests {
		for _, mode := range []string{"multiplexed", "physical"} {
			t.Run(test.name+"/"+mode, func(t *testing.T) {
				t.Parallel()
				cfg := DefaultConfig()
				cfg.WatchCount, cfg.WatchStreamMode = 1, mode
				cfg.WatchStartupTimeout = 50 * time.Millisecond
				w := NewWatcher([]*clientv3.Client{{}}, cfg, NewReporter())
				fake := &benchmarkFakeWatcher{watch: func(ctx context.Context, _ string, _ ...clientv3.OpOption) clientv3.WatchChan {
					if test.blocked {
						<-ctx.Done()
					}
					ch := make(chan clientv3.WatchResponse, 1)
					if test.closed || test.blocked {
						close(ch)
					} else {
						ch <- test.response
					}
					return ch
				}}
				w.newWatcher = func(*clientv3.Client) clientv3.Watcher { return fake }
				start := time.Now()
				cancel, wg, err := w.Start(context.Background())
				require.Error(t, err)
				if test.deadline {
					require.ErrorIs(t, err, context.DeadlineExceeded)
				}
				assert.Less(t, time.Since(start), 5*time.Second)
				cancel()
				wg.Wait()
				assert.Equal(t, int64(1), fake.closed.Load())
				stats := w.Stats(time.Now())
				assert.Zero(t, stats.Established)
				assert.Zero(t, stats.Open)
				assert.Equal(t, test.compacted, stats.Compacted)
				assert.Equal(t, test.terminal, stats.Terminal)
				assert.Equal(t, test.unexpected, stats.UnexpectedClosed)
				assert.Equal(t, test.compacted+test.terminal+test.unexpected, w.reporter.ErrorCount(OpWatch))
			})
		}
	}
}

func TestWatchCreatedBarrierAndLifetime(t *testing.T) {
	t.Parallel()
	cfg := DefaultConfig()
	cfg.WatchCount = 2
	cfg.WatchStartupTimeout = 200 * time.Millisecond
	cfg.WatchStaleAfter = time.Millisecond
	w := NewWatcher([]*clientv3.Client{{}}, cfg, NewReporter())
	channels := make(chan chan clientv3.WatchResponse, 2)
	fake := &benchmarkFakeWatcher{watch: func(context.Context, string, ...clientv3.OpOption) clientv3.WatchChan {
		ch := make(chan clientv3.WatchResponse, 4)
		channels <- ch
		return ch
	}}
	w.newWatcher = func(*clientv3.Client) clientv3.Watcher { return fake }
	ctx, cancel := context.WithCancel(context.Background())
	var joined sync.WaitGroup
	t.Cleanup(func() { cancel(); joined.Wait() })
	started := make(chan error, 1)
	joined.Add(1)
	go func() {
		defer joined.Done()
		stop, wg, err := w.Start(ctx)
		started <- err
		<-ctx.Done()
		stop()
		wg.Wait()
	}()
	first, second := <-channels, <-channels
	first <- clientv3.WatchResponse{Created: true}
	require.Eventually(t, func() bool { return w.established.Load() == 1 }, time.Second, time.Millisecond)
	select {
	case err := <-started:
		t.Fatalf("Start returned before all Created responses: %v", err)
	default:
	}
	stats := w.Stats(time.Now())
	assert.Equal(t, int64(1), stats.Unknown)
	second <- clientv3.WatchResponse{Created: true}
	require.NoError(t, <-started)
	// Repeated Created responses do not inflate ever-established counts.
	first <- clientv3.WatchResponse{Created: true}
	first <- clientv3.WatchResponse{Header: &pb.ResponseHeader{Revision: 1}}
	first <- clientv3.WatchResponse{Events: []*clientv3.Event{{}, {}, {}}}
	require.Eventually(t, func() bool { return w.reporter.Count(OpWatch) == 3 }, time.Second, time.Millisecond)
	time.Sleep(2 * cfg.WatchStartupTimeout)
	stats = w.Stats(time.Now())
	assert.Equal(t, int64(2), stats.Established)
	assert.Equal(t, int64(2), stats.Open)
	assert.Equal(t, int64(2), stats.Stale)
	assert.Equal(t, int64(1), stats.Progress)
	assert.Equal(t, int64(3), stats.Events)
	assert.False(t, stats.LastResponse.IsZero())
	assert.Zero(t, fake.closed.Load())
	cancel()
	joined.Wait()
	assert.Equal(t, int64(1), fake.closed.Load())
	assert.Equal(t, int64(2), w.Stats(time.Now()).LocalCanceled)
}

func TestWatchParentCancellationDuringStartup(t *testing.T) {
	t.Parallel()
	cfg := DefaultConfig()
	cfg.WatchCount = 1
	w := NewWatcher([]*clientv3.Client{{}}, cfg, NewReporter())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	fake := &benchmarkFakeWatcher{watch: func(ctx context.Context, _ string, _ ...clientv3.OpOption) clientv3.WatchChan {
		cancel()
		<-ctx.Done()
		return nil
	}}
	w.newWatcher = func(*clientv3.Client) clientv3.Watcher { return fake }
	stop, wg, err := w.Start(ctx)
	require.ErrorIs(t, err, context.Canceled)
	stop()
	wg.Wait()
	assert.Equal(t, int64(1), fake.closed.Load())
	assert.True(t, w.Stats(time.Now()).LastResponse.IsZero())
}

func TestWatchOutcomesAfterCreated(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name                            string
		response                        clientv3.WatchResponse
		closed                          bool
		compacted, terminal, unexpected int64
	}{
		{name: "channel closed", closed: true, unexpected: 1},
		{name: "compacted", response: clientv3.WatchResponse{CompactRevision: 10}, compacted: 1},
		{name: "terminal", response: clientv3.WatchResponse{Canceled: true}, terminal: 1},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			cfg := DefaultConfig()
			cfg.WatchCount = 1
			w := NewWatcher([]*clientv3.Client{{}}, cfg, NewReporter())
			ch := make(chan clientv3.WatchResponse, 1)
			ch <- clientv3.WatchResponse{Created: true}
			fake := &benchmarkFakeWatcher{watch: func(context.Context, string, ...clientv3.OpOption) clientv3.WatchChan { return ch }}
			w.newWatcher = func(*clientv3.Client) clientv3.Watcher { return fake }
			cancel, wg, err := w.Start(context.Background())
			t.Cleanup(func() { cancel(); wg.Wait() })
			require.NoError(t, err)
			if test.closed {
				close(ch)
			} else {
				ch <- test.response
			}
			require.Eventually(t, func() bool { return w.Stats(time.Now()).Open == 0 }, time.Second, time.Millisecond)
			cancel()
			wg.Wait()
			stats := w.Stats(time.Now())
			assert.Equal(t, int64(1), stats.Established)
			assert.Zero(t, stats.LocalCanceled)
			assert.Equal(t, test.compacted, stats.Compacted)
			assert.Equal(t, test.terminal, stats.Terminal)
			assert.Equal(t, test.unexpected, stats.UnexpectedClosed)
			assert.Equal(t, int64(1), w.reporter.ErrorCount(OpWatch))
			assert.Equal(t, int64(1), fake.closed.Load())
		})
	}
}

func TestWatchStartupFailureWhileReporterBlocked(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		response clientv3.WatchResponse
		closed   bool
	}{
		{name: "terminal", response: clientv3.WatchResponse{Canceled: true, CancelReason: "denied"}},
		{name: "compacted", response: clientv3.WatchResponse{CompactRevision: 10}},
		{name: "closed", closed: true},
	}
	for _, test := range tests {
		for _, mode := range []string{"multiplexed", "physical"} {
			t.Run(test.name+"/"+mode, func(t *testing.T) {
				t.Parallel()
				cfg := DefaultConfig()
				cfg.WatchCount, cfg.WatchStreamMode = 2, mode
				w := NewWatcher([]*clientv3.Client{{}}, cfg, NewReporter())
				type subscription struct {
					ctx context.Context
					ch  chan clientv3.WatchResponse
				}
				subscriptions := make(chan subscription, 2)
				w.newWatcher = func(*clientv3.Client) clientv3.Watcher {
					return &benchmarkFakeWatcher{watch: func(ctx context.Context, _ string, _ ...clientv3.OpOption) clientv3.WatchChan {
						ch := make(chan clientv3.WatchResponse, 1)
						subscriptions <- subscription{ctx: ctx, ch: ch}
						return ch
					}}
				}
				ctx, cancel := context.WithCancel(context.Background())
				var joined sync.WaitGroup
				t.Cleanup(func() { cancel(); joined.Wait() })
				started := make(chan error, 1)
				joined.Add(1)
				go func() {
					defer joined.Done()
					stop, wg, err := w.Start(ctx)
					started <- err
					<-ctx.Done()
					stop()
					wg.Wait()
				}()
				first, last := <-subscriptions, <-subscriptions
				first.ch <- clientv3.WatchResponse{Created: true}
				require.Eventually(t, func() bool { return w.established.Load() == 1 }, time.Second, time.Millisecond)

				w.reporter.mu.Lock()
				var unlock sync.Once
				defer unlock.Do(w.reporter.mu.Unlock)
				if test.closed {
					close(first.ch)
				} else {
					first.ch <- test.response
				}
				// The outcome counter proves the consumer reached RecordError;
				// it cannot return or finish cleanup while we hold reporter.mu.
				require.Eventually(t, func() bool {
					return w.terminal.Load()+w.compacted.Load()+w.unexpected.Load() == 1
				}, time.Second, time.Millisecond)
				last.ch <- clientv3.WatchResponse{Created: true}
				select {
				case err := <-started:
					t.Fatalf("Start returned before failure cleanup could finish: %v", err)
				case <-first.ctx.Done():
					// Failure was published despite the reporter lock. The final
					// Created may be consumed or canceled, but cannot win startup.
				case <-time.After(5 * time.Second):
					t.Fatal("startup did not observe the failure while reporter was blocked")
				}
				unlock.Do(w.reporter.mu.Unlock)
				select {
				case err := <-started:
					require.Error(t, err)
					assert.NotErrorIs(t, err, context.DeadlineExceeded)
					assert.NotErrorIs(t, err, context.Canceled)
				case <-time.After(5 * time.Second):
					t.Fatal("startup cleanup did not finish")
				}
				assert.Equal(t, int64(1), w.reporter.ErrorCount(OpWatch))
			})
		}
	}
}

func TestWatchStatsConcurrentWithStart(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"multiplexed", "physical"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			for range 25 {
				cfg := DefaultConfig()
				cfg.WatchCount, cfg.WatchStreamMode = 2, mode
				// A literal exercises publication independently of NewWatcher.
				w := &Watcher{clients: []*clientv3.Client{{}}, cfg: cfg, reporter: NewReporter()}
				w.newWatcher = func(*clientv3.Client) clientv3.Watcher {
					return &benchmarkFakeWatcher{watch: func(context.Context, string, ...clientv3.OpOption) clientv3.WatchChan {
						ch := make(chan clientv3.WatchResponse, 1)
						ch <- clientv3.WatchResponse{Created: true}
						return ch
					}}
				}
				ctx, cancel := context.WithCancel(context.Background())
				var readers sync.WaitGroup
				firstStats := make(chan WatchStats, 1)
				readers.Add(1)
				go func() {
					defer readers.Done()
					firstStats <- w.Stats(time.Now())
					for ctx.Err() == nil {
						w.Stats(time.Now())
					}
				}()
				before := <-firstStats
				assert.Zero(t, before.Launched)
				assert.Zero(t, before.Open)
				stop, wg, err := w.Start(ctx)
				stop()
				wg.Wait()
				cancel()
				readers.Wait()
				require.NoError(t, err)
				assert.Equal(t, int64(2), w.Stats(time.Now()).Established)
			}
		})
	}
}
