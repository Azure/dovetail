// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"maps"
	"sync"
	"sync/atomic"
)

// sqlRewriteCacheMax bounds each rewrite cache. The package's statement shapes
// are a small fixed set (constants plus placeholder-only Range builders), so the
// bound is never reached in practice; it only keeps an unexpected source of
// distinct SQL from growing a cache without limit.
const sqlRewriteCacheMax = 4096

// sqlRewriteCache memoizes a pure, deterministic SQL rewrite. Reads are
// lock-free against an immutable map; a miss computes the rewrite and
// publishes a copied map that includes it. Once full, misses are computed and
// not stored.
type sqlRewriteCache struct {
	rewrite func(string) string
	mu      sync.Mutex
	entries atomic.Pointer[map[string]string]
}

func newSQLRewriteCache(rewrite func(string) string) *sqlRewriteCache {
	return &sqlRewriteCache{rewrite: rewrite}
}

func (c *sqlRewriteCache) get(sql string) string {
	if m := c.entries.Load(); m != nil {
		if out, ok := (*m)[sql]; ok {
			return out
		}
	}
	out := c.rewrite(sql)
	c.mu.Lock()
	defer c.mu.Unlock()
	var next map[string]string
	if m := c.entries.Load(); m != nil {
		if _, ok := (*m)[sql]; ok || len(*m) >= sqlRewriteCacheMax {
			return out
		}
		next = make(map[string]string, len(*m)+1)
		maps.Copy(next, *m)
	} else {
		next = make(map[string]string, 16)
	}
	next[sql] = out
	c.entries.Store(&next)
	return out
}

func (c *sqlRewriteCache) len() int {
	if m := c.entries.Load(); m != nil {
		return len(*m)
	}
	return 0
}
