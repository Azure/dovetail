// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeClock is a race-safe manually advanced clock.
type fakeClock struct{ nanos atomic.Int64 }

func newFakeClock() *fakeClock {
	c := &fakeClock{}
	c.nanos.Store(time.Unix(1_700_000_000, 0).UnixNano())
	return c
}

func (c *fakeClock) Now() time.Time          { return time.Unix(0, c.nanos.Load()) }
func (c *fakeClock) Advance(d time.Duration) { c.nanos.Add(int64(d)) }

// fakeLookup counts calls and returns whatever its current handler returns.
type fakeLookup struct {
	calls   atomic.Int64
	mu      sync.Mutex
	handler func(ctx context.Context, host string) ([]string, error)
}

func (f *fakeLookup) set(h func(ctx context.Context, host string) ([]string, error)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.handler = h
}

func (f *fakeLookup) LookupHost(ctx context.Context, host string) ([]string, error) {
	f.calls.Add(1)
	f.mu.Lock()
	h := f.handler
	f.mu.Unlock()
	return h(ctx, host)
}

func returns(addrs ...string) func(context.Context, string) ([]string, error) {
	return func(context.Context, string) ([]string, error) { return addrs, nil }
}

func newTestResolver(t *testing.T, f *fakeLookup) (*hostResolver, *fakeClock) {
	t.Helper()
	clock := newFakeClock()
	r := newHostResolver(f.LookupHost)
	r.now = clock.Now
	r.lookupTimeout = 5 * time.Second
	return r, clock
}

const testHost = "db.example.internal"

func TestHostResolver_CoalescesConcurrentLookups(t *testing.T) {
	t.Parallel()

	f := &fakeLookup{}
	release := make(chan struct{})
	f.set(func(ctx context.Context, host string) ([]string, error) {
		<-release
		return []string{"10.0.0.1"}, nil
	})
	r, _ := newTestResolver(t, f)

	const callers = 64
	var started, done sync.WaitGroup
	results := make([][]string, callers)
	errs := make([]error, callers)
	for i := range callers {
		started.Add(1)
		done.Add(1)
		go func() {
			defer done.Done()
			started.Done()
			results[i], errs[i] = r.LookupHost(context.Background(), testHost)
		}()
	}
	started.Wait()
	require.Eventually(t, func() bool { return f.calls.Load() == 1 }, time.Second, time.Millisecond)
	// Give every caller time to reach the in-flight lookup before releasing it.
	time.Sleep(100 * time.Millisecond)
	close(release)
	done.Wait()

	assert.EqualValues(t, 1, f.calls.Load())
	for i := range callers {
		require.NoError(t, errs[i])
		assert.Equal(t, []string{"10.0.0.1"}, results[i])
	}
}

func TestHostResolver_TTLExpiry(t *testing.T) {
	t.Parallel()

	f := &fakeLookup{}
	f.set(returns("10.0.0.1"))
	r, clock := newTestResolver(t, f)
	ctx := context.Background()

	addrs, err := r.LookupHost(ctx, testHost)
	require.NoError(t, err)
	assert.Equal(t, []string{"10.0.0.1"}, addrs)

	f.set(returns("10.0.0.2"))
	clock.Advance(r.ttl - time.Second)
	addrs, err = r.LookupHost(ctx, testHost)
	require.NoError(t, err)
	assert.Equal(t, []string{"10.0.0.1"}, addrs, "fresh entry must be served from cache")
	assert.EqualValues(t, 1, f.calls.Load())

	clock.Advance(2 * time.Second)
	addrs, err = r.LookupHost(ctx, testHost)
	require.NoError(t, err)
	assert.Equal(t, []string{"10.0.0.2"}, addrs, "expired entry must be refreshed")
	assert.EqualValues(t, 2, f.calls.Load())
}

func TestHostResolver_StaleFallbackOnError(t *testing.T) {
	t.Parallel()

	f := &fakeLookup{}
	f.set(returns("10.0.0.1"))
	r, clock := newTestResolver(t, f)
	ctx := context.Background()

	_, err := r.LookupHost(ctx, testHost)
	require.NoError(t, err)

	f.set(func(context.Context, string) ([]string, error) {
		return nil, errors.New("resolver unavailable")
	})
	clock.Advance(r.ttl + time.Second)
	addrs, err := r.LookupHost(ctx, testHost)
	require.NoError(t, err)
	assert.Equal(t, []string{"10.0.0.1"}, addrs)
	assert.EqualValues(t, 2, f.calls.Load())

	// The failed refresh backs off instead of retrying on every connect.
	addrs, err = r.LookupHost(ctx, testHost)
	require.NoError(t, err)
	assert.Equal(t, []string{"10.0.0.1"}, addrs)
	assert.EqualValues(t, 2, f.calls.Load())

	// After the back-off a recovered resolver is picked up again.
	f.set(returns("10.0.0.2"))
	clock.Advance(r.retryAfter + time.Second)
	addrs, err = r.LookupHost(ctx, testHost)
	require.NoError(t, err)
	assert.Equal(t, []string{"10.0.0.2"}, addrs)
	assert.EqualValues(t, 3, f.calls.Load())
}

func TestHostResolver_StaleFallbackOnSlowRefresh(t *testing.T) {
	t.Parallel()

	f := &fakeLookup{}
	f.set(returns("10.0.0.1"))
	r, clock := newTestResolver(t, f)
	r.staleWait = 10 * time.Millisecond
	ctx := context.Background()

	_, err := r.LookupHost(ctx, testHost)
	require.NoError(t, err)

	release := make(chan struct{})
	f.set(func(context.Context, string) ([]string, error) {
		<-release
		return []string{"10.0.0.2"}, nil
	})
	clock.Advance(r.ttl + time.Second)

	start := time.Now()
	addrs, err := r.LookupHost(ctx, testHost)
	require.NoError(t, err)
	assert.Equal(t, []string{"10.0.0.1"}, addrs)
	assert.Less(t, time.Since(start), time.Second, "stale answer must not wait for the slow refresh")

	// Once the refresh lands, later callers see the new answer.
	close(release)
	require.Eventually(t, func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		e := r.entries[testHost]
		return len(e.addrs) == 1 && e.addrs[0] == "10.0.0.2"
	}, time.Second, time.Millisecond)
	addrs, err = r.LookupHost(ctx, testHost)
	require.NoError(t, err)
	assert.Equal(t, []string{"10.0.0.2"}, addrs)
	assert.EqualValues(t, 2, f.calls.Load())
}

func TestHostResolver_ErrorWithoutPriorSuccess(t *testing.T) {
	t.Parallel()

	errLookup := errors.New("no such host")
	tests := []struct {
		name    string
		handler func(context.Context, string) ([]string, error)
		check   func(t *testing.T, err error)
	}{
		{
			name: "lookup error is returned",
			handler: func(context.Context, string) ([]string, error) {
				return nil, errLookup
			},
			check: func(t *testing.T, err error) { assert.ErrorIs(t, err, errLookup) },
		},
		{
			name:    "empty answer is an error",
			handler: returns(),
			check:   func(t *testing.T, err error) { assert.ErrorContains(t, err, "no addresses") },
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			f := &fakeLookup{}
			f.set(tt.handler)
			r, _ := newTestResolver(t, f)

			addrs, err := r.LookupHost(context.Background(), testHost)
			require.Error(t, err)
			assert.Nil(t, addrs)
			tt.check(t, err)

			// Failures are not cached: the next connect tries again.
			f.set(returns("10.0.0.1"))
			addrs, err = r.LookupHost(context.Background(), testHost)
			require.NoError(t, err)
			assert.Equal(t, []string{"10.0.0.1"}, addrs)
			assert.EqualValues(t, 2, f.calls.Load())
		})
	}
}

func TestHostResolver_ContextCancellationOfWaitingCaller(t *testing.T) {
	t.Parallel()

	f := &fakeLookup{}
	release := make(chan struct{})
	f.set(func(ctx context.Context, host string) ([]string, error) {
		<-release
		return []string{"10.0.0.1"}, nil
	})
	r, _ := newTestResolver(t, f)

	// A patient caller that starts the shared lookup.
	type result struct {
		addrs []string
		err   error
	}
	patient := make(chan result, 1)
	go func() {
		addrs, err := r.LookupHost(context.Background(), testHost)
		patient <- result{addrs, err}
	}()
	require.Eventually(t, func() bool { return f.calls.Load() == 1 }, time.Second, time.Millisecond)

	// A caller that gives up while the lookup is still in flight.
	ctx, cancel := context.WithCancel(context.Background())
	impatient := make(chan error, 1)
	go func() {
		_, err := r.LookupHost(ctx, testHost)
		impatient <- err
	}()
	cancel()
	select {
	case err := <-impatient:
		assert.ErrorIs(t, err, context.Canceled)
	case <-time.After(time.Second):
		t.Fatal("cancelled caller did not return")
	}

	// The cancellation must not fail the shared lookup for others.
	close(release)
	res := <-patient
	require.NoError(t, res.err)
	assert.Equal(t, []string{"10.0.0.1"}, res.addrs)
	assert.EqualValues(t, 1, f.calls.Load())
}

func TestHostResolver_BypassesIPLiteralsAndUnixSockets(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		host string
	}{
		{name: "ipv4 literal", host: "192.0.2.10"},
		{name: "ipv6 literal", host: "2001:db8::1"},
		{name: "ipv6 literal with zone", host: "fe80::1%eth0"},
		{name: "unix socket directory", host: "/var/run/postgresql"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			f := &fakeLookup{}
			var seen atomic.Value
			f.set(func(_ context.Context, host string) ([]string, error) {
				seen.Store(host)
				return []string{host}, nil
			})
			r, _ := newTestResolver(t, f)

			for range 3 {
				addrs, err := r.LookupHost(context.Background(), tt.host)
				require.NoError(t, err)
				assert.Equal(t, []string{tt.host}, addrs)
			}
			assert.EqualValues(t, 3, f.calls.Load(), "bypassed hosts must not be cached")
			assert.Equal(t, tt.host, seen.Load())

			r.mu.Lock()
			assert.Empty(t, r.entries)
			r.mu.Unlock()
		})
	}
}

func TestHostResolver_ReturnsCopies(t *testing.T) {
	t.Parallel()

	f := &fakeLookup{}
	f.set(returns("10.0.0.1"))
	r, _ := newTestResolver(t, f)

	addrs, err := r.LookupHost(context.Background(), testHost)
	require.NoError(t, err)
	addrs[0] = "mutated"

	addrs, err = r.LookupHost(context.Background(), testHost)
	require.NoError(t, err)
	assert.Equal(t, []string{"10.0.0.1"}, addrs)
}
