// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package main

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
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
	assert.Equal(t, "namespace", defaults.WatchScope)
	assert.Equal(t, time.Minute, defaults.WatchStartupTimeout)
	assert.Equal(t, 30*time.Second, defaults.WatchStaleAfter)
	tests := []struct {
		name  string
		edit  func(*Config)
		valid bool
	}{
		{"defaults", func(*Config) {}, true},
		{"physical", func(c *Config) { c.WatchStreamMode = "physical" }, true},
		{"cluster", func(c *Config) { c.WatchScope = "cluster" }, true},
		{"empty scope", func(c *Config) { c.WatchScope = "" }, false},
		{"invalid scope", func(c *Config) { c.WatchScope = "resource" }, false},
		{"zero namespaces", func(c *Config) { c.Namespaces = 0 }, false},
		{"negative namespaces", func(c *Config) { c.Namespaces = -1 }, false},
		{"zero watches invalid namespaces", func(c *Config) { c.WatchCount, c.Namespaces = 0, 0 }, false},
		{"cluster zero namespaces", func(c *Config) { c.WatchScope, c.Namespaces = "cluster", 0 }, true},
		{"cluster negative namespaces", func(c *Config) { c.WatchScope, c.Namespaces = "cluster", -1 }, true},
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
				w := NewWatcher([]*clientv3.Client{{}}, cfg, NewReporter())
				w.newWatcher = func(*clientv3.Client) clientv3.Watcher {
					t.Error("invalid configuration created a watcher")
					return nil
				}
				cancel, wg, startErr := w.Start(context.Background())
				cancel()
				wg.Wait()
				require.EqualError(t, startErr, err.Error())
				assert.Zero(t, w.launched.Load())
			}
		})
	}
}

func TestWatchCLIValidation(t *testing.T) {
	if os.Getenv("ETCDBENCH_WATCH_VALIDATION_HELPER") == "1" {
		for i, arg := range os.Args {
			if arg == "--" {
				os.Args = append(os.Args[:1], os.Args[i+1:]...)
				break
			}
		}
		main()
		return
	}
	t.Parallel()
	for _, args := range [][]string{
		{"--watch-scope="}, {"--watch-scope=invalid"},
		{"--watch-scope=namespace", "--namespaces=0"},
		{"--watch-scope=namespace", "--namespaces=-1"},
	} {
		t.Run(fmt.Sprint(args), func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], append([]string{"-test.run=^TestWatchCLIValidation$", "--"}, args...)...)
			cmd.Env = append(os.Environ(), "ETCDBENCH_WATCH_VALIDATION_HELPER=1")
			output, err := cmd.CombinedOutput()
			var exit *exec.ExitError
			require.ErrorAs(t, err, &exit)
			assert.Equal(t, 2, exit.ExitCode())
			assert.Contains(t, string(output), "invalid watch configuration:")
			assert.NotContains(t, string(output), "Connecting to")
		})
	}
}

type benchmarkWatchRequest struct {
	client        int
	key, rangeEnd string
}

// Expected requests are keyed by client as well as prefix to catch accidental
// changes to global client assignment when namespace ordinals reset.
func expectedWatchRequests(cfg Config, clients int) map[benchmarkWatchRequest]int {
	requests := make(map[benchmarkWatchRequest]int)
	start := 0
	for i, resource := range []string{"pods", "events", "services", "endpointslices", "deployments", "replicasets", "configmaps", "secrets"} {
		end := cfg.WatchCount * []int{50, 65, 75, 85, 90, 95, 98, 100}[i] / 100
		for local := 0; local < end-start; local++ {
			prefix := "/registry/" + resource + "/"
			if cfg.WatchScope == "namespace" {
				prefix += fmt.Sprintf("ns-%d/", local%cfg.Namespaces)
			}
			requests[benchmarkWatchRequest{(start + local) % clients, prefix, clientv3.GetPrefixRangeEnd(prefix)}]++
		}
		start = end
	}
	return requests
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
	for _, scope := range []string{"namespace", "cluster"} {
		for _, mode := range []string{"multiplexed", "physical"} {
			for _, count := range []int{0, 1, 2, 9, 10, 37, 100, 101, 1001, 10000} {
				t.Run(fmt.Sprintf("%s/%s/%d", scope, mode, count), func(t *testing.T) {
					cfg := DefaultConfig()
					cfg.WatchScope = scope
					if count != 10000 {
						cfg.Namespaces = 7 // Non-divisible buckets expose global namespace modulo bugs.
					}
					cfg.Resources = "pods:100" // Dataset customization must not change watch shares.
					cfg.WatchStreamMode, cfg.WatchCount = mode, count
					clients := []*clientv3.Client{{}, {}, {}}
					w := NewWatcher(clients, cfg, NewReporter())
					var mu sync.Mutex
					factories := make(map[*clientv3.Client]int)
					calls := make(map[string]int)
					requests := make(map[benchmarkWatchRequest]int)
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
							requests[benchmarkWatchRequest{slices.Index(clients, cli), key, string(op.RangeBytes())}]++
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
					assert.Equal(t, expectedWatchRequests(cfg, len(clients)), requests)
					if count == 100 && scope == "cluster" {
						assert.Equal(t, map[string]int{
							"/registry/pods/": 50, "/registry/events/": 15,
							"/registry/services/": 10, "/registry/endpointslices/": 10,
							"/registry/deployments/": 5, "/registry/replicasets/": 5,
							"/registry/configmaps/": 3, "/registry/secrets/": 2,
						}, calls)
					}
					if count == 10000 && scope == "namespace" {
						assert.Len(t, calls, 800)
						for resource, perNS := range map[string]int{"pods": 50, "events": 15, "services": 10, "endpointslices": 10, "deployments": 5, "replicasets": 5, "configmaps": 3, "secrets": 2} {
							for ns := range 100 {
								assert.Equal(t, perNS, calls[fmt.Sprintf("/registry/%s/ns-%d/", resource, ns)])
							}
						}
					}
					if count == 37 && scope == "namespace" {
						for resource, bucketCount := range map[string]int{"pods": 18, "events": 6, "services": 3, "endpointslices": 4, "deployments": 2, "replicasets": 2, "configmaps": 1, "secrets": 1} {
							for ns := range cfg.Namespaces {
								assert.Equal(t, (bucketCount+cfg.Namespaces-1-ns)/cfg.Namespaces, calls[fmt.Sprintf("/registry/%s/ns-%d/", resource, ns)])
							}
						}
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
				// Only the deadline cases wait for the startup deadline. The
				// others already have their response queued; a short deadline
				// there races the watcher goroutine under CPU contention.
				cfg.WatchStartupTimeout = 10 * time.Second
				if test.deadline {
					cfg.WatchStartupTimeout = 50 * time.Millisecond
				}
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

// TestWatchCreatedBarrier checks that Start returns only once every watch has
// sent Created, and how later responses are counted. Its startup deadline is
// far beyond its waits, so CPU contention cannot expire it.
func TestWatchCreatedBarrier(t *testing.T) {
	t.Parallel()
	cfg := DefaultConfig()
	cfg.WatchCount = 2
	cfg.WatchStartupTimeout = time.Minute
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
	joined.Go(func() {
		stop, wg, err := w.Start(ctx)
		started <- err
		<-ctx.Done()
		stop()
		wg.Wait()
	})
	first, second := <-channels, <-channels
	first <- clientv3.WatchResponse{Created: true}
	// A channel arrives before runWatch marks its watch open, so wait for
	// both watches to be open as well as for the first to be established.
	require.Eventually(t, func() bool {
		return w.established.Load() == 1 && w.Stats(time.Now()).Open == 2
	}, 10*time.Second, time.Millisecond)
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
	require.Eventually(t, func() bool { return w.reporter.Count(OpWatch) == 3 }, 10*time.Second, time.Millisecond)
	require.Eventually(t, func() bool { return w.Stats(time.Now()).Stale == 2 }, 10*time.Second, time.Millisecond)
	stats = w.Stats(time.Now())
	assert.Equal(t, int64(2), stats.Established)
	assert.Equal(t, int64(2), stats.Open)
	assert.Equal(t, int64(1), stats.Progress)
	assert.Equal(t, int64(3), stats.Events)
	assert.False(t, stats.LastResponse.IsZero())
	assert.Zero(t, fake.closed.Load())
	cancel()
	joined.Wait()
	assert.Equal(t, int64(1), fake.closed.Load())
	assert.Equal(t, int64(2), w.Stats(time.Now()).LocalCanceled)
}

// TestWatchesOutliveStartupDeadline checks that established watches stay open
// after the startup deadline passes. It runs on synctest's virtual clock: the
// deadline cannot pass while the consumers can still read their queued
// Created responses, however the scheduler delays them.
func TestWatchesOutliveStartupDeadline(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		cfg := DefaultConfig()
		cfg.WatchCount = 2
		cfg.WatchStartupTimeout = 500 * time.Millisecond
		w := NewWatcher([]*clientv3.Client{{}}, cfg, NewReporter())
		fake := &benchmarkFakeWatcher{watch: func(context.Context, string, ...clientv3.OpOption) clientv3.WatchChan {
			ch := make(chan clientv3.WatchResponse, 1)
			ch <- clientv3.WatchResponse{Created: true}
			return ch
		}}
		w.newWatcher = func(*clientv3.Client) clientv3.Watcher { return fake }
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		stop, wg, err := w.Start(ctx)
		require.NoError(t, err)
		time.Sleep(2 * cfg.WatchStartupTimeout)
		stats := w.Stats(time.Now())
		assert.Equal(t, int64(2), stats.Established)
		assert.Equal(t, int64(2), stats.Open)
		assert.Zero(t, fake.closed.Load())
		cancel()
		stop()
		wg.Wait()
		assert.Equal(t, int64(1), fake.closed.Load())
		assert.Equal(t, int64(2), w.Stats(time.Now()).LocalCanceled)
	})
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
				joined.Go(func() {
					stop, wg, err := w.Start(ctx)
					started <- err
					<-ctx.Done()
					stop()
					wg.Wait()
				})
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
				readers.Go(func() {
					firstStats <- w.Stats(time.Now())
					for ctx.Err() == nil {
						w.Stats(time.Now())
					}
				})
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
