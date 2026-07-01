// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// matchAllPatterns is a test helper that wraps the trie's MatchAll API
// and returns the number of matched patterns for easy assertions.
func matchAllPatterns(trie *prefixTrie, key []byte) []WatchIndexKey {
	result := make([]WatchIndexKey, 0, 4)
	trie.MatchAll(key, &result)
	return result
}

func TestPrefixTrie_Insert_MatchAll(t *testing.T) {
	t.Parallel()

	trie := newPrefixTrie()

	patterns := []*WatchPattern{
		{Type: WatchPatternPrefix, Prefix: []byte("/registry/")},
		{Type: WatchPatternPrefix, Prefix: []byte("/registry/pods/")},
		{Type: WatchPatternPrefix, Prefix: []byte("/registry/pods/default/")},
		{Type: WatchPatternPrefix, Prefix: []byte("/registry/services/")},
	}

	for _, p := range patterns {
		p.indexKey = WatchIndexKey{PatternKey: "prefix:" + string(p.Prefix)}
		trie.Insert(p.Prefix, p)
	}

	tests := []struct {
		name     string
		key      []byte
		expected int
	}{
		{"matches all nested prefixes", []byte("/registry/pods/default/nginx"), 3},
		{"matches two prefixes", []byte("/registry/pods/kube-system/coredns"), 2},
		{"matches only root prefix", []byte("/registry/configmaps/default/cm1"), 1},
		{"matches services prefix", []byte("/registry/services/default/svc1"), 2},
		{"no match - different root", []byte("/other/path"), 0},
		{"no match - partial prefix", []byte("/reg"), 0},
		{"exact prefix key matches", []byte("/registry/pods/"), 2},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			matches := matchAllPatterns(trie, tc.key)
			assert.Equal(t, tc.expected, len(matches), "key=%s", tc.key)
		})
	}
}

func TestPrefixTrie_Remove(t *testing.T) {
	t.Parallel()

	trie := newPrefixTrie()

	p1 := &WatchPattern{Type: WatchPatternPrefix, Prefix: []byte("/foo/")}
	p2 := &WatchPattern{Type: WatchPatternPrefix, Prefix: []byte("/foo/bar/")}
	p3 := &WatchPattern{Type: WatchPatternPrefix, Prefix: []byte("/foo/baz/")}
	p1.indexKey = WatchIndexKey{PatternKey: "prefix:/foo/"}
	p2.indexKey = WatchIndexKey{PatternKey: "prefix:/foo/bar/"}
	p3.indexKey = WatchIndexKey{PatternKey: "prefix:/foo/baz/"}

	trie.Insert(p1.Prefix, p1)
	trie.Insert(p2.Prefix, p2)
	trie.Insert(p3.Prefix, p3)

	// Before removal: /foo/bar/qux matches p1 and p2
	matches := matchAllPatterns(trie, []byte("/foo/bar/qux"))
	require.Equal(t, 2, len(matches))

	// Remove p2
	trie.Remove(p2.Prefix)

	// After removal: /foo/bar/qux matches only p1
	matches = matchAllPatterns(trie, []byte("/foo/bar/qux"))
	require.Equal(t, 1, len(matches))
	assert.Equal(t, p1.indexKey.PatternKey, matches[0].PatternKey)

	// /foo/baz/x still matches p1 and p3
	matches = matchAllPatterns(trie, []byte("/foo/baz/x"))
	require.Equal(t, 2, len(matches))

	// Remove p1 (parent prefix)
	trie.Remove(p1.Prefix)
	matches = matchAllPatterns(trie, []byte("/foo/bar/qux"))
	assert.Equal(t, 0, len(matches))

	// p3 still intact
	matches = matchAllPatterns(trie, []byte("/foo/baz/x"))
	require.Equal(t, 1, len(matches))
	assert.Equal(t, p3.indexKey.PatternKey, matches[0].PatternKey)
}

func TestPrefixTrie_RemoveNonExistent(t *testing.T) {
	t.Parallel()

	trie := newPrefixTrie()
	p := &WatchPattern{Type: WatchPatternPrefix, Prefix: []byte("/foo/")}
	p.indexKey = WatchIndexKey{PatternKey: "prefix:/foo/"}
	trie.Insert(p.Prefix, p)

	// Remove a prefix that doesn't exist — should not panic or corrupt
	trie.Remove([]byte("/bar/"))
	trie.Remove([]byte("/foo/bar/"))

	// Original still works
	matches := matchAllPatterns(trie, []byte("/foo/x"))
	require.Equal(t, 1, len(matches))
}

func TestPrefixTrie_EmptyPrefix(t *testing.T) {
	t.Parallel()

	trie := newPrefixTrie()
	p := &WatchPattern{Type: WatchPatternPrefix, Prefix: []byte{}}
	p.indexKey = WatchIndexKey{PatternKey: "prefix:"}
	trie.Insert(p.Prefix, p)

	// Empty prefix matches everything
	matches := matchAllPatterns(trie, []byte("/anything"))
	require.Equal(t, 1, len(matches))
	assert.Equal(t, "prefix:", matches[0].PatternKey)

	matches = matchAllPatterns(trie, []byte(""))
	require.Equal(t, 1, len(matches))
}

func TestPrefixTrie_EmptyTrie(t *testing.T) {
	t.Parallel()

	trie := newPrefixTrie()
	matches := matchAllPatterns(trie, []byte("/foo/bar"))
	assert.Equal(t, 0, len(matches))
}

func TestPrefixTrie_RemovePrunesNodes(t *testing.T) {
	t.Parallel()

	trie := newPrefixTrie()
	p := &WatchPattern{Type: WatchPatternPrefix, Prefix: []byte("/a/b/c/d/e/")}
	p.indexKey = WatchIndexKey{PatternKey: "prefix:/a/b/c/d/e/"}
	trie.Insert(p.Prefix, p)

	// Verify it matches
	matches := matchAllPatterns(trie, []byte("/a/b/c/d/e/f"))
	require.Equal(t, 1, len(matches))

	// Remove and verify the branch is pruned
	trie.Remove(p.Prefix)
	matches = matchAllPatterns(trie, []byte("/a/b/c/d/e/f"))
	assert.Equal(t, 0, len(matches))

	// Root should have no children after pruning
	assert.False(t, trie.root.hasChild)
}

// kubernetesPatterns returns realistic K8s watch prefix patterns at the given scale.
func kubernetesPatterns(n int) [][]byte {
	// Base K8s resource types that generate prefix watches
	resources := []string{
		"pods", "services", "endpoints", "configmaps", "secrets",
		"serviceaccounts", "deployments", "replicasets", "statefulsets",
		"daemonsets", "jobs", "cronjobs", "nodes", "namespaces",
		"persistentvolumes", "persistentvolumeclaims", "storageclasses",
		"ingresses", "networkpolicies", "roles", "rolebindings",
		"clusterroles", "clusterrolebindings", "events", "leases",
	}
	namespaces := []string{
		"default", "kube-system", "kube-public", "kube-node-lease",
		"monitoring", "ingress-nginx", "cert-manager", "istio-system",
	}

	patterns := make([][]byte, 0, n)

	// First: resource-level prefixes /registry/<resource>/
	for _, r := range resources {
		if len(patterns) >= n {
			return patterns
		}
		patterns = append(patterns, []byte("/registry/"+r+"/"))
	}

	// Then: namespaced prefixes /registry/<resource>/<namespace>/
	for _, r := range resources {
		for _, ns := range namespaces {
			if len(patterns) >= n {
				return patterns
			}
			patterns = append(patterns, []byte("/registry/"+r+"/"+ns+"/"))
		}
	}

	// Fill remaining with synthetic patterns
	for i := len(patterns); i < n; i++ {
		patterns = append(patterns, []byte(fmt.Sprintf("/registry/custom%d/ns%d/", i, i%10)))
	}

	return patterns[:n]
}

// BenchmarkMatch_PrefixLinear benchmarks the current linear-scan approach.
func BenchmarkMatch_PrefixLinear(b *testing.B) {
	for _, numPatterns := range []int{10, 50, 100, 200} {
		b.Run(fmt.Sprintf("patterns=%d", numPatterns), func(b *testing.B) {
			prefixes := kubernetesPatterns(numPatterns)
			watchMap := make(map[string]*WatchPattern, numPatterns)
			for _, p := range prefixes {
				watchMap[string(p)] = &WatchPattern{
					Type:   WatchPatternPrefix,
					Prefix: p,
				}
			}

			// Key that matches ~2 patterns (resource + namespace level)
			key := []byte("/registry/pods/default/nginx-deployment-abc123")

			b.ResetTimer()
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				// Simulate the linear scan in current Match()
				for _, pattern := range watchMap {
					_ = bytes.HasPrefix(key, pattern.Prefix)
				}
			}
		})
	}
}

// BenchmarkMatch_PrefixTrie benchmarks the trie-based approach.
func BenchmarkMatch_PrefixTrie(b *testing.B) {
	for _, numPatterns := range []int{10, 50, 100, 200} {
		b.Run(fmt.Sprintf("patterns=%d", numPatterns), func(b *testing.B) {
			prefixes := kubernetesPatterns(numPatterns)
			trie := newPrefixTrie()
			for _, p := range prefixes {
				pattern := &WatchPattern{
					Type:   WatchPatternPrefix,
					Prefix: append([]byte{}, p...),
				}
				pattern.indexKey = WatchIndexKey{
					PatternKey: "prefix:" + string(p),
				}
				trie.Insert(p, pattern)
			}

			key := []byte("/registry/pods/default/nginx-deployment-abc123")

			b.ResetTimer()
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				result := make([]WatchIndexKey, 0, 4)
				trie.MatchAll(key, &result)
			}
		})
	}
}

// BenchmarkMatch_PrefixTrie_NoMatch benchmarks trie when key doesn't match any prefix.
func BenchmarkMatch_PrefixTrie_NoMatch(b *testing.B) {
	prefixes := kubernetesPatterns(100)
	trie := newPrefixTrie()
	for _, p := range prefixes {
		pattern := &WatchPattern{Type: WatchPatternPrefix, Prefix: append([]byte{}, p...)}
		pattern.indexKey = WatchIndexKey{PatternKey: "prefix:" + string(p)}
		trie.Insert(p, pattern)
	}

	key := []byte("/nonexistent/path/that/matches/nothing")

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		result := make([]WatchIndexKey, 0, 4)
		trie.MatchAll(key, &result)
	}
}

// BenchmarkMatchWatchPatternKeys_Batch benchmarks the full MatchWatchPatternKeys path
// with K keys × P patterns — the actual hot path during transaction commit.
func BenchmarkMatchWatchPatternKeys_Batch(b *testing.B) {
	for _, numPatterns := range []int{50, 100, 200} {
		for _, numKeys := range []int{10, 50, 100} {
			b.Run(fmt.Sprintf("patterns=%d/keys=%d", numPatterns, numKeys), func(b *testing.B) {
				registry := NewWatchRegistry(nil, nil, "bench-instance")
				prefixes := kubernetesPatterns(numPatterns)
				for _, p := range prefixes {
					registry.RegisterPrefix(p)
				}

				// Generate realistic keys that match patterns
				keys := make([]string, numKeys)
				for i := range keys {
					ns := []string{"default", "kube-system", "monitoring"}[i%3]
					keys[i] = fmt.Sprintf("/registry/pods/%s/pod-%d", ns, i)
				}

				b.ResetTimer()
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					// This calls Match() per key — the hot path
					for _, k := range keys {
						_ = registry.Match([]byte(k))
					}
				}
			})
		}
	}
}
