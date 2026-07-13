// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"bytes"
	"errors"
	"math"
	"sort"
)

var (
	errCanonicalPrefixInvalidConfig = errors.New("invalid canonical prefix configuration")
	errCanonicalPrefixUnderflow     = errors.New("canonical prefix count underflow")
	errCanonicalPrefixOverflow      = errors.New("canonical prefix count overflow")
	errCanonicalPrefixCapacity      = errors.New("canonical prefix capacity exceeded")
)

type canonicalPrefixConfig struct {
	roots      [][]byte
	separator  byte
	maxDepth   int
	maxCount   uint64
	maxEntries int
}

type canonicalPrefixBuilder struct {
	config  canonicalPrefixConfig
	counts  map[string]*uint64
	scratch [][]byte
}

func newCanonicalPrefixBuilder(config canonicalPrefixConfig) (*canonicalPrefixBuilder, error) {
	if config.maxDepth < 0 || config.maxCount == 0 || config.maxEntries <= 0 || len(config.roots) == 0 {
		return nil, errCanonicalPrefixInvalidConfig
	}
	roots := make([][]byte, len(config.roots))
	for i, root := range config.roots {
		if len(root) == 0 || root[len(root)-1] != config.separator {
			return nil, errCanonicalPrefixInvalidConfig
		}
		roots[i] = bytes.Clone(root)
	}
	sort.Slice(roots, func(i, j int) bool { return bytes.Compare(roots[i], roots[j]) < 0 })
	for i := 1; i < len(roots); i++ {
		if bytes.HasPrefix(roots[i], roots[i-1]) {
			return nil, errCanonicalPrefixInvalidConfig
		}
	}
	config.roots = roots
	return &canonicalPrefixBuilder{
		config:  config,
		counts:  make(map[string]*uint64),
		scratch: make([][]byte, 0, config.maxDepth+1),
	}, nil
}

func (b *canonicalPrefixBuilder) Apply(key []byte, delta int64) error {
	prefixes, ok := canonicalPrefixesForKey(b.config, key, b.scratch[:0])
	if !ok || delta == 0 {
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
				return errCanonicalPrefixUnderflow
			}
			continue
		}
		if magnitude > math.MaxUint64-current || magnitude > b.config.maxCount-current {
			return errCanonicalPrefixOverflow
		}
		if current == 0 {
			newEntries++
		}
	}
	if len(b.counts)+newEntries > b.config.maxEntries {
		return errCanonicalPrefixCapacity
	}

	for _, prefix := range prefixes {
		key := string(prefix)
		cell := b.counts[key]
		var next uint64
		if cell != nil {
			next = *cell
		}
		if negative {
			next -= magnitude
		} else {
			next += magnitude
		}
		if next == 0 {
			delete(b.counts, key)
		} else if cell != nil {
			*cell = next
		} else {
			value := next
			b.counts[key] = &value
		}
	}
	return nil
}

func canonicalPrefixesForKey(config canonicalPrefixConfig, key []byte, dst [][]byte) ([][]byte, bool) {
	root := canonicalMatchingRoot(config.roots, key)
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

func canonicalMatchingRoot(roots [][]byte, key []byte) []byte {
	for _, root := range roots {
		if bytes.HasPrefix(key, root) {
			return root
		}
	}
	return nil
}

func canonicalStructurallyEligible(config canonicalPrefixConfig, prefix []byte) bool {
	if len(prefix) == 0 {
		return false
	}
	root := canonicalMatchingRoot(config.roots, prefix)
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

type canonicalPrefixEntry struct {
	start uint32
	end   uint32
	count uint64
}

// canonicalPrefixSnapshot is immutable and safe for lock-free concurrent reads.
type canonicalPrefixSnapshot struct {
	config          canonicalPrefixConfig
	blob            []byte
	entries         []canonicalPrefixEntry
	indexedRevision int64
	generation      uint64
}

func (b *canonicalPrefixBuilder) Snapshot(revision int64, generation uint64) (*canonicalPrefixSnapshot, error) {
	keys := make([]string, 0, len(b.counts))
	var total int
	for key := range b.counts {
		keys = append(keys, key)
		if len(key) > math.MaxInt-total {
			return nil, errCanonicalPrefixCapacity
		}
		total += len(key)
	}
	if uint64(total) > math.MaxUint32 {
		return nil, errCanonicalPrefixCapacity
	}
	sort.Strings(keys)
	snapshot := &canonicalPrefixSnapshot{
		config:          b.config,
		blob:            make([]byte, 0, total),
		entries:         make([]canonicalPrefixEntry, 0, len(keys)),
		indexedRevision: revision,
		generation:      generation,
	}
	for _, key := range keys {
		start := len(snapshot.blob)
		snapshot.blob = append(snapshot.blob, key...)
		snapshot.entries = append(snapshot.entries, canonicalPrefixEntry{
			start: uint32(start), end: uint32(len(snapshot.blob)), count: *b.counts[key],
		})
	}
	return snapshot, nil
}

func (s *canonicalPrefixSnapshot) Count(prefix []byte) (uint64, bool) {
	if s == nil || !canonicalStructurallyEligible(s.config, prefix) {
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
	// A complete baseline makes a structurally valid absent prefix an exact zero.
	return 0, true
}

func (s *canonicalPrefixSnapshot) ModeledBytes() uint64 {
	if s == nil {
		return 0
	}
	return uint64(cap(s.blob)) + uint64(cap(s.entries))*16
}
