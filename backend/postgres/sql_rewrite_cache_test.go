// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package postgres

import (
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend"
)

// allRangeQueryShapes enumerates every distinct SQL text the Range builders
// can produce: each option that changes the SQL, in every combination.
func allRangeQueryShapes() []string {
	seen := map[string]struct{}{}
	var out []string
	add := func(q string) {
		if _, ok := seen[q]; !ok {
			seen[q] = struct{}{}
			out = append(out, q)
		}
	}
	targets := []backend.SortTarget{backend.SortByKey, backend.SortByCreate, backend.SortByMod, backend.SortByVersion, backend.SortByValue}
	orders := []backend.SortOrder{backend.SortAscend, backend.SortDescend}
	for _, end := range [][]byte{nil, []byte("b")} {
		for _, keysOnly := range []bool{false, true} {
			for filters := range 16 {
				for _, limit := range []int64{0, 10} {
					for _, target := range targets {
						for _, order := range orders {
							for _, safe := range []int64{0, 7} {
								opts := &backend.RangeQueryOptions{StartKey: []byte("a"), EndKey: end, KeysOnly: keysOnly, Limit: limit, SortTarget: target, SortOrder: order}
								if filters&1 != 0 {
									opts.MinModRevision = 1
								}
								if filters&2 != 0 {
									opts.MaxModRevision = 2
								}
								if filters&4 != 0 {
									opts.MinCreateRevision = 3
								}
								if filters&8 != 0 {
									opts.MaxCreateRevision = 4
								}
								q, _ := buildDirectLatestQuery(opts, safe)
								add(q)
								for _, ordered := range []bool{false, true} {
									q, _ = buildDirectLatestQueryWithBranchOrder(opts, safe, ordered)
									add(q)
								}
								q, _ = buildCountQuery(opts, safe)
								add(q)
							}
						}
					}
				}
			}
		}
	}
	return out
}

func TestRangeLookupSQLCacheMatchesRewrite(t *testing.T) {
	t.Parallel()
	shapes := allRangeQueryShapes()
	t.Logf("distinct Range SQL shapes: %d (cache bound %d)", len(shapes), sqlRewriteCacheMax)
	require.Less(t, len(shapes), sqlRewriteCacheMax, "every Range shape fits in the cache")
	for _, q := range shapes {
		want := rewriteRangeLookupSQL(q)
		require.Equal(t, want, rangeLookupSQL(true, q), "miss")
		require.Equal(t, want, rangeLookupSQL(true, q), "hit")
		require.Equal(t, q, rangeLookupSQL(false, q), "other layouts are unchanged")
	}
}

func TestSQLRewriteCacheBounded(t *testing.T) {
	t.Parallel()
	calls := 0
	c := newSQLRewriteCache(func(s string) string { calls++; return "<" + s + ">" })
	for i := range sqlRewriteCacheMax + 50 {
		in := fmt.Sprintf("q%d", i)
		require.Equal(t, "<"+in+">", c.get(in))
	}
	require.Equal(t, sqlRewriteCacheMax, c.len(), "the cache stops growing at its bound")
	before := calls
	require.Equal(t, "<q0>", c.get("q0"))
	require.Equal(t, before, calls, "a cached entry is not recomputed")
	last := fmt.Sprintf("q%d", sqlRewriteCacheMax+49)
	require.Equal(t, "<"+last+">", c.get(last))
	require.Equal(t, before+1, calls, "an entry beyond the bound is computed, not stored")
}

func TestSQLRewriteCacheConcurrent(t *testing.T) {
	t.Parallel()
	shapes := allRangeQueryShapes()[:200]
	want := make([]string, len(shapes))
	for i, q := range shapes {
		want[i] = rewriteRangeLookupSQL(q)
	}
	c := newSQLRewriteCache(rewriteRangeLookupSQL)
	var wg sync.WaitGroup
	for g := range 16 {
		wg.Go(func() {
			for i := range shapes {
				j := (i + g*13) % len(shapes)
				if got := c.get(shapes[j]); got != want[j] {
					t.Errorf("shape %d: got a different rewrite", j)
					return
				}
			}
		})
	}
	wg.Wait()
	require.Equal(t, len(shapes), c.len())
}

func TestWritePrevRevisionCachedMatchesRewrite(t *testing.T) {
	t.Parallel()
	for _, track := range []bool{false, true} {
		for _, n := range []int{1, fencedSetMinimum} {
			events := make([]backend.EventWrite, n)
			for i := range events {
				events[i] = backend.EventWrite{Key: fmt.Appendf(nil, "k%03d", i), Value: []byte("v"), Revision: int64(10 + i), PrevEventID: 3}
			}
			req := &backend.CommitBatchRequest{Events: events, TrackLiveTransitions: track}
			for range 2 {
				p, err := buildCommitPlanWithKeyLocks(req, true, false)
				require.NoError(t, err)
				orig := make([]string, len(p.statements))
				for i, s := range p.statements {
					orig[i] = s.query
				}
				require.NoError(t, p.writePrevRevision())
				for i, s := range p.statements {
					want := orig[i]
					if strings.Contains(want, "INSERT INTO kv_events") {
						want = prevRevisionRewriter.Replace(want)
					}
					require.Equal(t, want, s.query)
				}
			}
		}
	}
}

func BenchmarkRangeLookupSQLCached(b *testing.B) {
	opts := &backend.RangeQueryOptions{StartKey: []byte("/registry/pods/"), EndKey: []byte("/registry/pods0"), Limit: 500}
	list, _ := buildDirectLatestQuery(opts, 100)
	point := `
		SELECT l.event_id, l.revision, l.key, e.value, l.event_type,
		       COALESCE(l.lease_id, 0), l.create_revision, l.mod_revision, l.version, COALESCE(l.prev_event_id, 0)
		FROM kv_latest l
		JOIN kv_events e ON l.event_id = e.event_id
		WHERE l.key = $1
	`
	for _, c := range []struct{ name, sql string }{{"list", list}, {"point", point}} {
		b.Run(c.name+"/uncached", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				_ = rewriteRangeLookupSQL(c.sql)
			}
		})
		b.Run(c.name+"/cached", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				_ = rangeLookupSQL(true, c.sql)
			}
		})
		b.Run(c.name+"/cached-parallel", func(b *testing.B) {
			b.ReportAllocs()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					_ = rangeLookupSQL(true, c.sql)
				}
			})
		})
	}
}

func BenchmarkWritePrevRevisionCached(b *testing.B) {
	events := make([]backend.EventWrite, 16)
	for i := range events {
		events[i] = backend.EventWrite{Key: fmt.Appendf(nil, "/registry/pods/default/p%02d", i), Value: make([]byte, 1024), Revision: int64(100 + i), PrevEventID: 7}
	}
	req := &backend.CommitBatchRequest{Events: events}
	b.ReportAllocs()
	for b.Loop() {
		p, _ := buildCommitPlanWithKeyLocks(req, true, false)
		_ = p.writePrevRevision()
	}
}
