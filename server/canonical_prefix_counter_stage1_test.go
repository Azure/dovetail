// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"sort"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// This file is deliberately test-only. It evaluates compact representations
// before any canonical-prefix counter is allowed into the serving path.

var (
	errStage1InvalidConfig = errors.New("invalid canonical prefix configuration")
	errStage1Underflow     = errors.New("canonical prefix count underflow")
	errStage1Overflow      = errors.New("canonical prefix count overflow")
	errStage1Capacity      = errors.New("canonical prefix capacity exceeded")
)

type stage1PrefixConfig struct {
	roots      [][]byte
	separator  byte
	maxDepth   int
	maxCount   uint64
	maxEntries int
}

type stage1PrefixSnapshot interface {
	Count([]byte) (uint64, bool)
	ModeledBytes() uint64
}

type stage1PrefixBuilder struct {
	config   stage1PrefixConfig
	counts   map[string]*uint64
	complete bool
	scratch  [][]byte
}

func newStage1PrefixBuilder(config stage1PrefixConfig, complete bool) (*stage1PrefixBuilder, error) {
	if config.maxDepth < 0 || config.maxCount == 0 || config.maxEntries <= 0 || len(config.roots) == 0 {
		return nil, errStage1InvalidConfig
	}
	roots := make([][]byte, len(config.roots))
	for i, root := range config.roots {
		if len(root) == 0 || root[len(root)-1] != config.separator {
			return nil, errStage1InvalidConfig
		}
		roots[i] = bytes.Clone(root)
	}
	sort.Slice(roots, func(i, j int) bool { return bytes.Compare(roots[i], roots[j]) < 0 })
	for i := 1; i < len(roots); i++ {
		if bytes.HasPrefix(roots[i], roots[i-1]) {
			return nil, errStage1InvalidConfig
		}
	}
	config.roots = roots
	return &stage1PrefixBuilder{
		config:   config,
		counts:   make(map[string]*uint64),
		complete: complete,
		scratch:  make([][]byte, 0, config.maxDepth+1),
	}, nil
}

func (b *stage1PrefixBuilder) Apply(key []byte, delta int64) error {
	prefixes, ok := stage1PrefixesForKey(b.config, key, b.scratch[:0])
	if !ok {
		return nil
	}
	b.scratch = prefixes
	magnitude := uint64(delta)
	negative := delta < 0
	if negative {
		magnitude = uint64(-(delta + 1)) + 1
	}

	newEntries := 0
	for _, prefix := range prefixes {
		cell := b.counts[string(prefix)]
		var current uint64
		if cell != nil {
			current = *cell
		}
		if negative {
			if magnitude > current {
				return errStage1Underflow
			}
			continue
		}
		if magnitude > math.MaxUint64-current || magnitude > b.config.maxCount-current {
			return errStage1Overflow
		}
		if current == 0 && magnitude != 0 {
			newEntries++
		}
	}
	if len(b.counts)+newEntries > b.config.maxEntries {
		return errStage1Capacity
	}

	for _, prefix := range prefixes {
		cell := b.counts[string(prefix)]
		var current uint64
		if cell != nil {
			current = *cell
		}
		if negative {
			current -= magnitude
		} else {
			current += magnitude
		}
		if current == 0 {
			delete(b.counts, string(prefix))
		} else if cell != nil {
			*cell = current
		} else {
			key := string(prefix)
			value := current
			b.counts[key] = &value
		}
	}
	return nil
}

func stage1PrefixesForKey(config stage1PrefixConfig, key []byte, dst [][]byte) ([][]byte, bool) {
	root := stage1MatchingRoot(config.roots, key)
	if root == nil {
		return dst, false
	}
	dst = append(dst, key[:len(root)])
	depth := 0
	for i := len(root); i < len(key) && depth < config.maxDepth; i++ {
		if key[i] == config.separator {
			depth++
			dst = append(dst, key[:i+1])
		}
	}
	return dst, true
}

func stage1MatchingRoot(roots [][]byte, key []byte) []byte {
	for _, root := range roots {
		if bytes.HasPrefix(key, root) {
			return root
		}
	}
	return nil
}

func stage1StructurallyEligible(config stage1PrefixConfig, prefix []byte) bool {
	if len(prefix) == 0 {
		return false
	}
	root := stage1MatchingRoot(config.roots, prefix)
	if root == nil || prefix[len(prefix)-1] != config.separator {
		return false
	}
	depth := 0
	for _, value := range prefix[len(root):] {
		if value == config.separator {
			depth++
		}
	}
	return depth <= config.maxDepth
}

type stage1MapSnapshot struct {
	config   stage1PrefixConfig
	counts   map[string]uint64
	complete bool
	modeled  uint64
}

func (b *stage1PrefixBuilder) MapSnapshot() stage1PrefixSnapshot {
	counts := make(map[string]uint64, len(b.counts))
	var modeled uint64
	for key, count := range b.counts {
		counts[key] = *count
		modeled += uint64(len(key) + 24) // key bytes plus approximate map entry payload.
	}
	return &stage1MapSnapshot{config: b.config, counts: counts, complete: b.complete, modeled: modeled}
}

func (s *stage1MapSnapshot) Count(prefix []byte) (uint64, bool) {
	if !stage1StructurallyEligible(s.config, prefix) {
		return 0, false
	}
	count, present := s.counts[string(prefix)]
	return count, present || s.complete
}

func (s *stage1MapSnapshot) ModeledBytes() uint64 { return s.modeled }

type stage1SortedEntry struct {
	start uint32
	end   uint32
	count uint64
}

type stage1SortedSnapshot struct {
	config   stage1PrefixConfig
	blob     []byte
	entries  []stage1SortedEntry
	complete bool
}

func (b *stage1PrefixBuilder) SortedSnapshot() (stage1PrefixSnapshot, error) {
	keys := make([]string, 0, len(b.counts))
	var total int
	for key := range b.counts {
		keys = append(keys, key)
		total += len(key)
	}
	if uint64(total) > math.MaxUint32 {
		return nil, errStage1Capacity
	}
	sort.Strings(keys)
	s := &stage1SortedSnapshot{
		config:   b.config,
		blob:     make([]byte, 0, total),
		entries:  make([]stage1SortedEntry, 0, len(keys)),
		complete: b.complete,
	}
	for _, key := range keys {
		start := len(s.blob)
		s.blob = append(s.blob, key...)
		s.entries = append(s.entries, stage1SortedEntry{start: uint32(start), end: uint32(len(s.blob)), count: *b.counts[key]})
	}
	return s, nil
}

func (s *stage1SortedSnapshot) Count(prefix []byte) (uint64, bool) {
	if !stage1StructurallyEligible(s.config, prefix) {
		return 0, false
	}
	i := sort.Search(len(s.entries), func(i int) bool {
		entry := s.entries[i]
		return bytes.Compare(s.blob[entry.start:entry.end], prefix) >= 0
	})
	if i < len(s.entries) {
		entry := s.entries[i]
		if bytes.Equal(s.blob[entry.start:entry.end], prefix) {
			return entry.count, true
		}
	}
	return 0, s.complete
}

func (s *stage1SortedSnapshot) ModeledBytes() uint64 {
	return uint64(cap(s.blob)) + uint64(cap(s.entries))*16
}

type stage1TrieNode struct {
	labelStart uint32
	labelEnd   uint32
	edgeStart  uint32
	edgeCount  uint32
	count      uint64
	terminal   bool
}

type stage1TrieEdge struct {
	child uint32
	label byte
}

type stage1TrieSnapshot struct {
	config   stage1PrefixConfig
	nodes    []stage1TrieNode
	edges    []stage1TrieEdge
	labels   []byte
	complete bool
}

func (b *stage1PrefixBuilder) TrieSnapshot() (stage1PrefixSnapshot, error) {
	keys := make([]string, 0, len(b.counts))
	var labelCapacity int
	for key := range b.counts {
		keys = append(keys, key)
		labelCapacity += len(key)
	}
	if uint64(labelCapacity) > math.MaxUint32 {
		return nil, errStage1Capacity
	}
	sort.Strings(keys)
	s := &stage1TrieSnapshot{config: b.config, complete: b.complete}
	s.labels = make([]byte, 0, labelCapacity)
	if len(keys) == 0 {
		s.nodes = append(s.nodes, stage1TrieNode{})
		return s, nil
	}
	s.flattenTrie(keys, b.counts, 0)
	return s, nil
}

func (s *stage1TrieSnapshot) flattenTrie(keys []string, counts map[string]*uint64, depth int) uint32 {
	index := uint32(len(s.nodes))
	s.nodes = append(s.nodes, stage1TrieNode{})
	commonEnd := len(keys[0])
	for _, key := range keys[1:] {
		if len(key) < commonEnd {
			commonEnd = len(key)
		}
		for i := depth; i < commonEnd; i++ {
			if key[i] != keys[0][i] {
				commonEnd = i
				break
			}
		}
	}
	labelStart := len(s.labels)
	s.labels = append(s.labels, keys[0][depth:commonEnd]...)
	node := stage1TrieNode{labelStart: uint32(labelStart), labelEnd: uint32(len(s.labels))}
	firstChild := 0
	if len(keys[0]) == commonEnd {
		node.terminal = true
		node.count = *counts[keys[0]]
		firstChild = 1
	}
	edgeStart := len(s.edges)
	groups := 0
	for i := firstChild; i < len(keys); {
		groups++
		label := keys[i][commonEnd]
		i++
		for i < len(keys) && keys[i][commonEnd] == label {
			i++
		}
	}
	s.edges = append(s.edges, make([]stage1TrieEdge, groups)...)
	for i, group := firstChild, 0; i < len(keys); group++ {
		end := i + 1
		label := keys[i][commonEnd]
		for end < len(keys) && keys[end][commonEnd] == label {
			end++
		}
		child := s.flattenTrie(keys[i:end], counts, commonEnd)
		s.edges[edgeStart+group] = stage1TrieEdge{child: child, label: label}
		i = end
	}
	node.edgeStart = uint32(edgeStart)
	node.edgeCount = uint32(groups)
	s.nodes[index] = node
	return index
}

func (s *stage1TrieSnapshot) Count(prefix []byte) (uint64, bool) {
	if !stage1StructurallyEligible(s.config, prefix) {
		return 0, false
	}
	nodeIndex := uint32(0)
	position := 0
	for {
		node := s.nodes[nodeIndex]
		label := s.labels[node.labelStart:node.labelEnd]
		if len(prefix)-position < len(label) || !bytes.Equal(prefix[position:position+len(label)], label) {
			return 0, s.complete
		}
		position += len(label)
		if position == len(prefix) {
			if !node.terminal {
				return 0, s.complete
			}
			return node.count, true
		}
		edges := s.edges[node.edgeStart : node.edgeStart+node.edgeCount]
		next := prefix[position]
		i := sort.Search(len(edges), func(i int) bool { return edges[i].label >= next })
		if i == len(edges) || edges[i].label != next {
			return 0, s.complete
		}
		nodeIndex = edges[i].child
	}
}

func (s *stage1TrieSnapshot) ModeledBytes() uint64 {
	return uint64(cap(s.nodes))*32 + uint64(cap(s.edges))*8 + uint64(cap(s.labels))
}

func stage1Snapshots(t testing.TB, b *stage1PrefixBuilder) map[string]stage1PrefixSnapshot {
	t.Helper()
	sorted, err := b.SortedSnapshot()
	require.NoError(t, err)
	trie, err := b.TrieSnapshot()
	require.NoError(t, err)
	return map[string]stage1PrefixSnapshot{
		"map":    b.MapSnapshot(),
		"sorted": sorted,
		"trie":   trie,
	}
}

func TestStage1CanonicalPrefixCounterConfig(t *testing.T) {
	t.Parallel()
	valid := stage1PrefixConfig{roots: [][]byte{[]byte("/registry/")}, separator: '/', maxDepth: 2, maxCount: 100, maxEntries: 100}
	_, err := newStage1PrefixBuilder(valid, true)
	require.NoError(t, err)
	nulBuilder, err := newStage1PrefixBuilder(stage1PrefixConfig{
		roots: [][]byte{{'r', 0}}, separator: 0, maxDepth: 1, maxCount: 1, maxEntries: 2,
	}, true)
	require.NoError(t, err)
	require.NoError(t, nulBuilder.Apply([]byte{'r', 0, 'a', 0, 'b'}, 1))
	for name, snapshot := range stage1Snapshots(t, nulBuilder) {
		count, known := snapshot.Count([]byte{'r', 0, 'a', 0})
		require.Equal(t, uint64(1), count, name)
		require.True(t, known, name)
	}

	tests := []stage1PrefixConfig{
		{roots: nil, separator: '/', maxCount: 1, maxEntries: 1},
		{roots: [][]byte{[]byte("/registry")}, separator: '/', maxCount: 1, maxEntries: 1},
		{roots: [][]byte{[]byte("/registry/"), []byte("/registry/")}, separator: '/', maxCount: 1, maxEntries: 1},
		{roots: [][]byte{[]byte("/registry/"), []byte("/registry/pods/")}, separator: '/', maxCount: 1, maxEntries: 1},
	}
	for _, config := range tests {
		_, err := newStage1PrefixBuilder(config, true)
		require.ErrorIs(t, err, errStage1InvalidConfig)
	}
}

func TestStage1CanonicalPrefixCounterConformance(t *testing.T) {
	t.Parallel()
	b, err := newStage1PrefixBuilder(stage1PrefixConfig{
		roots: [][]byte{[]byte("/registry/")}, separator: '/', maxDepth: 3, maxCount: 100, maxEntries: 100,
	}, true)
	require.NoError(t, err)
	for _, key := range [][]byte{
		[]byte("/registry/"),
		[]byte("/registry/pods/default/pod-1"),
		[]byte("/registry/pods//pod-2"),
		[]byte("/registry/services/service-1"),
		[]byte("outside"),
	} {
		require.NoError(t, b.Apply(key, 1))
	}

	wants := map[string]struct {
		count uint64
		known bool
	}{
		"/registry/":                            {4, true},
		"/registry/pods/":                       {2, true},
		"/registry/pods/default/":               {1, true},
		"/registry/pods//":                      {1, true},
		"/registry/services/":                   {1, true},
		"/registry/pods/default/deeper/beyond/": {0, false},
		"/registry/missing/":                    {0, true},
		"/registry/pods":                        {0, false},
		"/outside/":                             {0, false},
	}
	for name, snapshot := range stage1Snapshots(t, b) {
		for prefix, want := range wants {
			count, known := snapshot.Count([]byte(prefix))
			require.Equal(t, want.count, count, "%s %s", name, prefix)
			require.Equal(t, want.known, known, "%s %s", name, prefix)
		}
	}
}

func TestStage1CanonicalPrefixCounterApplyAtomicity(t *testing.T) {
	t.Parallel()
	b, err := newStage1PrefixBuilder(stage1PrefixConfig{
		roots: [][]byte{[]byte("/registry/")}, separator: '/', maxDepth: 2, maxCount: 2, maxEntries: 3,
	}, true)
	require.NoError(t, err)
	key := []byte("/registry/pods/default/pod-1")
	require.NoError(t, b.Apply(key, 1))
	before := b.MapSnapshot()
	require.ErrorIs(t, b.Apply(key, -2), errStage1Underflow)
	require.ErrorIs(t, b.Apply(key, math.MinInt64), errStage1Underflow)
	require.ErrorIs(t, b.Apply(key, 2), errStage1Overflow)
	require.NoError(t, b.Apply(key, 0))
	for _, prefix := range [][]byte{[]byte("/registry/"), []byte("/registry/pods/"), []byte("/registry/pods/default/")} {
		want, _ := before.Count(prefix)
		got, _ := b.MapSnapshot().Count(prefix)
		require.Equal(t, want, got)
	}
	require.NoError(t, b.Apply(key, -1))
	for _, snapshot := range stage1Snapshots(t, b) {
		count, known := snapshot.Count([]byte("/registry/pods/default/"))
		require.Zero(t, count)
		require.True(t, known)
	}

	capacityBuilder, err := newStage1PrefixBuilder(stage1PrefixConfig{
		roots: [][]byte{[]byte("/registry/")}, separator: '/', maxDepth: 1, maxCount: 10, maxEntries: 1,
	}, true)
	require.NoError(t, err)
	require.ErrorIs(t, capacityBuilder.Apply([]byte("/registry/pods/item"), 1), errStage1Capacity)
	require.Empty(t, capacityBuilder.counts)
	emptyBuilder, err := newStage1PrefixBuilder(stage1PrefixConfig{
		roots: [][]byte{[]byte("/registry/")}, separator: '/', maxDepth: 1, maxCount: 10, maxEntries: 10,
	}, true)
	require.NoError(t, err)
	require.NoError(t, emptyBuilder.Apply([]byte("/registry/pods/item"), 0))
	require.Empty(t, emptyBuilder.counts)
}

func TestStage1CanonicalPrefixCounterUpdateRate(t *testing.T) {
	if testing.Short() {
		t.Skip("timing gate")
	}
	b := buildStage1KubernetesFixture(t, 65_536)
	keys := make([][]byte, 65_536)
	for i := range keys {
		keys[i] = []byte(fmt.Sprintf("/registry/pods/ns-%d/object-%d", i%1000, i))
		require.NoError(t, b.Apply(keys[i], 1))
	}
	const operations = 1_000_000
	started := time.Now()
	for i := range operations {
		key := keys[i%len(keys)]
		require.NoError(t, b.Apply(key, 1))
		require.NoError(t, b.Apply(key, -1))
	}
	rate := float64(operations*2) / time.Since(started).Seconds()
	t.Logf("canonical prefix update rate: %.0f events/s", rate)
	// Stage 0 measured less than 10K write events/s. Keep a deliberately
	// conservative 10x margin over the approved 2x production-rate gate.
	require.GreaterOrEqual(t, rate, 100_000.0)
}

func TestStage1CanonicalPrefixCounterCompleteness(t *testing.T) {
	t.Parallel()
	config := stage1PrefixConfig{
		roots: [][]byte{[]byte("/registry/"), []byte("/other/")}, separator: '/',
		maxDepth: 2, maxCount: 10, maxEntries: 10,
	}
	for _, complete := range []bool{false, true} {
		b, err := newStage1PrefixBuilder(config, complete)
		require.NoError(t, err)
		require.NoError(t, b.Apply([]byte("/other/widgets/ns/item"), 1))
		for name, snapshot := range stage1Snapshots(t, b) {
			count, known := snapshot.Count([]byte("/registry/missing/"))
			require.Zero(t, count, name)
			require.Equal(t, complete, known, name)
			count, known = snapshot.Count([]byte("/other/widgets/"))
			require.Equal(t, uint64(1), count, name)
			require.True(t, known, name)
			_, known = snapshot.Count([]byte("/unknown/"))
			require.False(t, known, name)
		}
	}
}

func TestStage1CanonicalPrefixCounterCountP99(t *testing.T) {
	b := buildStage1KubernetesFixture(t, 1_000_000)
	queries := [][]byte{
		[]byte("/registry/"),
		[]byte("/registry/pods/"),
		[]byte("/registry/pods/ns-123/"),
		[]byte("/registry/pods/ns-missing/"),
		[]byte("/outside/"),
	}
	const samples = 100_000
	for name, snapshot := range stage1Snapshots(t, b) {
		durations := make([]time.Duration, samples)
		for i := range durations {
			started := time.Now()
			stage1CountSink, stage1KnownSink = snapshot.Count(queries[i%len(queries)])
			durations[i] = time.Since(started)
		}
		sort.Slice(durations, func(i, j int) bool { return durations[i] < durations[j] })
		p99 := durations[(samples*99)/100]
		t.Logf("%s Count p99: %s", name, p99)
		require.Less(t, p99, 10*time.Microsecond, name)
	}
}

func TestStage1CanonicalPrefixCounterDifferential(t *testing.T) {
	t.Parallel()
	b, err := newStage1PrefixBuilder(stage1PrefixConfig{
		roots: [][]byte{[]byte("/registry/")}, separator: '/', maxDepth: 2, maxCount: math.MaxUint64, maxEntries: 5000,
	}, true)
	require.NoError(t, err)
	reference := map[string]uint64{}
	live := make([][]byte, 0, 10_000)
	for i := 0; i < 10_000; i++ {
		key := []byte(fmt.Sprintf("/registry/r-%02d/ns-%03d/object-%06d", i%17, i%101, i))
		require.NoError(t, b.Apply(key, 1))
		live = append(live, bytes.Clone(key))
		prefixes := stage1ReferencePrefixes(b.config, key)
		for _, prefix := range prefixes {
			reference[string(prefix)]++
		}
	}
	for i := 0; i < len(live); i += 3 {
		require.NoError(t, b.Apply(live[i], -1))
		for _, prefix := range stage1ReferencePrefixes(b.config, live[i]) {
			reference[string(prefix)]--
			if reference[string(prefix)] == 0 {
				delete(reference, string(prefix))
			}
		}
	}
	for name, snapshot := range stage1Snapshots(t, b) {
		for prefix, want := range reference {
			got, known := snapshot.Count([]byte(prefix))
			require.True(t, known, "%s %s", name, prefix)
			require.Equal(t, want, got, "%s %s", name, prefix)
		}
		for _, miss := range [][]byte{[]byte("/registry/r-missing/"), []byte("/registry/r-01/ns-missing/"), []byte("/outside/")} {
			got, known := snapshot.Count(miss)
			require.Zero(t, got, "%s %q", name, miss)
			require.Equal(t, bytes.HasPrefix(miss, []byte("/registry/")), known, "%s %q", name, miss)
		}
		for key := range b.counts {
			root := stage1MatchingRoot(b.config.roots, []byte(key))
			require.NotNil(t, root, "%s unexpected key %q", name, key)
			depth := bytes.Count([]byte(key[len(root):]), []byte{b.config.separator})
			require.LessOrEqual(t, depth, b.config.maxDepth, "%s unexpected deep prefix %q", name, key)
		}
	}
}

func stage1ReferencePrefixes(config stage1PrefixConfig, key []byte) [][]byte {
	var root []byte
	for _, candidate := range config.roots {
		if len(key) >= len(candidate) && bytes.Equal(key[:len(candidate)], candidate) {
			root = candidate
			break
		}
	}
	if root == nil {
		return nil
	}
	result := [][]byte{bytes.Clone(key[:len(root)])}
	depth := 0
	for position := len(root); position < len(key) && depth < config.maxDepth; position++ {
		if key[position] != config.separator {
			continue
		}
		depth++
		result = append(result, bytes.Clone(key[:position+1]))
	}
	return result
}

func FuzzStage1CanonicalPrefixCounter(f *testing.F) {
	f.Add([]byte("/registry/pods/default/pod-1"), int64(1))
	f.Add([]byte("/registry/pods//pod-2"), int64(3))
	f.Add([]byte{'/', 'r', 'e', 'g', 'i', 's', 't', 'r', 'y', '/', 0xff, '/', 0, '/'}, int64(2))
	f.Fuzz(func(t *testing.T, key []byte, delta int64) {
		if delta == 0 || delta == math.MinInt64 || delta > 1000 || delta < -1000 || len(key) > 256 {
			t.Skip()
		}
		b, err := newStage1PrefixBuilder(stage1PrefixConfig{
			roots: [][]byte{[]byte("/registry/")}, separator: '/', maxDepth: 3,
			maxCount: math.MaxUint64, maxEntries: 100,
		}, true)
		require.NoError(t, err)
		magnitude := delta
		if magnitude < 0 {
			magnitude = -magnitude
		}
		require.NoError(t, b.Apply(key, magnitude))
		if delta < 0 {
			require.NoError(t, b.Apply(key, delta))
		}
		expected := map[string]uint64{}
		if delta > 0 {
			for _, prefix := range stage1ReferencePrefixes(b.config, key) {
				expected[string(prefix)] = uint64(delta)
			}
		}
		for name, snapshot := range stage1Snapshots(t, b) {
			for _, prefix := range stage1ReferencePrefixes(b.config, key) {
				want := expected[string(prefix)]
				got, known := snapshot.Count(prefix)
				require.True(t, known, name)
				require.Equal(t, want, got, name)
			}
			got, known := snapshot.Count([]byte("/registry/missing/"))
			require.Zero(t, got, name)
			require.True(t, known, name)
		}
	})
}

var (
	stage1CountSink uint64
	stage1KnownSink bool
)

func TestStage1CanonicalPrefixCounterCountAllocs(t *testing.T) {
	b, err := newStage1PrefixBuilder(stage1PrefixConfig{
		roots: [][]byte{[]byte("/registry/")}, separator: '/', maxDepth: 2, maxCount: 100, maxEntries: 100,
	}, true)
	require.NoError(t, err)
	require.NoError(t, b.Apply([]byte("/registry/pods/default/pod-1"), 1))
	queries := [][]byte{[]byte("/registry/pods/default/"), []byte("/registry/missing/"), []byte("outside")}
	for name, snapshot := range stage1Snapshots(t, b) {
		for _, query := range queries {
			allocs := testing.AllocsPerRun(1000, func() { _, _ = snapshot.Count(query) })
			require.Zero(t, allocs, "%s query %q", name, query)
		}
	}
}
