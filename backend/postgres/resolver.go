// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"context"
	"net"
	"net/netip"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"golang.org/x/sync/singleflight"
)

const (
	// defaultResolverTTL is how long a successful lookup is served from cache
	// before the next connect triggers a refresh.
	defaultResolverTTL = 30 * time.Second
	// defaultResolverLookupTimeout bounds every underlying lookup. pgconn does
	// not apply connect_timeout to host resolution, so without this bound a
	// stuck resolver holds the shared lookup (and its goroutine) open for as
	// long as the slowest caller is willing to wait.
	defaultResolverLookupTimeout = 10 * time.Second
	// defaultResolverStaleWait is how long a caller that already has a cached
	// (expired) answer waits for a refresh before using the cached answer.
	defaultResolverStaleWait = time.Second
	// defaultResolverRetryAfter is how long a stale answer is reused after a
	// failed refresh before another refresh is attempted.
	defaultResolverRetryAfter = 5 * time.Second
)

// hostResolver is a pgconn.LookupFunc shared by all of the backend's pools.
//
// pgconn resolves the database host on every new connection. When a burst of
// clients grows the pools, hundreds of concurrent connects each issue their
// own lookup; a slow resolver then stalls every connect, and with it every
// transaction waiting on Acquire. hostResolver coalesces concurrent lookups
// of the same host into one, caches successful answers for ttl, and keeps
// serving the last good answer when a refresh fails or is slow. It returns an
// error only when a host has never resolved successfully.
//
// IP literals and Unix socket directories bypass the cache and go straight to
// the underlying lookup.
//
// hostResolver starts no background goroutines of its own. A shared lookup
// runs in a goroutine owned by singleflight.Group.DoChan, which exits when
// the underlying lookup returns; that lookup is bounded by lookupTimeout, so
// no lookup outlives the backend by more than lookupTimeout.
type hostResolver struct {
	lookup        pgconn.LookupFunc
	ttl           time.Duration
	lookupTimeout time.Duration
	staleWait     time.Duration
	retryAfter    time.Duration
	now           func() time.Time

	group singleflight.Group

	mu      sync.Mutex
	entries map[string]resolverEntry
}

type resolverEntry struct {
	addrs   []string
	expires time.Time
}

// newHostResolver returns a resolver backed by lookup with default timings.
func newHostResolver(lookup pgconn.LookupFunc) *hostResolver {
	return &hostResolver{
		lookup:        lookup,
		ttl:           defaultResolverTTL,
		lookupTimeout: defaultResolverLookupTimeout,
		staleWait:     defaultResolverStaleWait,
		retryAfter:    defaultResolverRetryAfter,
		now:           time.Now,
		entries:       make(map[string]resolverEntry),
	}
}

// bypassResolverCache reports whether host must not be cached: Unix socket
// directories (pgconn never resolves these, but be safe) and IP literals,
// including IPv6 literals with a zone.
func bypassResolverCache(host string) bool {
	if host == "" || strings.HasPrefix(host, "/") {
		return true
	}
	_, err := netip.ParseAddr(host)
	return err == nil
}

// LookupHost implements pgconn.LookupFunc.
func (r *hostResolver) LookupHost(ctx context.Context, host string) ([]string, error) {
	if bypassResolverCache(host) {
		return r.lookup(ctx, host)
	}

	r.mu.Lock()
	entry, ok := r.entries[host]
	r.mu.Unlock()
	if ok && r.now().Before(entry.expires) {
		return cloneAddrs(entry.addrs), nil
	}

	resultCh := r.group.DoChan(host, func() (any, error) {
		return r.refresh(host)
	})

	if !ok {
		// Never resolved: wait for the shared lookup or the caller's deadline.
		select {
		case res := <-resultCh:
			if res.Err != nil {
				return nil, res.Err
			}
			return cloneAddrs(res.Val.([]string)), nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	// A previous answer exists: give the refresh a short window, then fall
	// back to the previous answer so a slow resolver cannot stall connects.
	timer := time.NewTimer(r.staleWait)
	defer timer.Stop()
	select {
	case res := <-resultCh:
		if res.Err == nil {
			return cloneAddrs(res.Val.([]string)), nil
		}
	case <-timer.C:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return cloneAddrs(entry.addrs), nil
}

// refresh performs one underlying lookup and records its outcome. It uses its
// own context rather than a caller's so that one caller giving up does not
// fail the lookup for every other caller sharing it.
func (r *hostResolver) refresh(host string) ([]string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), r.lookupTimeout)
	defer cancel()

	addrs, err := r.lookup(ctx, host)
	if err == nil && len(addrs) == 0 {
		err = &net.DNSError{Err: "no addresses returned", Name: host, IsNotFound: true}
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if err != nil {
		// Keep serving the previous answer, but do not retry on every connect
		// while the resolver is failing.
		if prev, ok := r.entries[host]; ok {
			prev.expires = r.now().Add(r.retryAfter)
			r.entries[host] = prev
		}
		return nil, err
	}
	r.entries[host] = resolverEntry{addrs: cloneAddrs(addrs), expires: r.now().Add(r.ttl)}
	return addrs, nil
}

func cloneAddrs(addrs []string) []string {
	return append([]string(nil), addrs...)
}
