// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

// prefixTrieNode is a node in a byte-level prefix trie.
// Uses a fixed [256] array for O(1) child lookup — eliminates map hashing overhead.
// At ~200 patterns with average prefix length 20, total node count is ~400,
// consuming ~800 KB (2 KB per node) — acceptable for the CPU savings.
type prefixTrieNode struct {
	children [256]*prefixTrieNode
	hasChild bool          // fast check to skip scanning empty children arrays
	pattern  *WatchPattern // non-nil means a prefix ends here
}

// prefixTrie is a byte-level trie for efficient prefix matching.
// Insert and Remove mutate the trie; MatchAll traverses it collecting
// all prefixes of the given key in O(len(key)) time.
type prefixTrie struct {
	root *prefixTrieNode
}

// newPrefixTrie creates an empty prefix trie.
func newPrefixTrie() *prefixTrie {
	return &prefixTrie{
		root: &prefixTrieNode{},
	}
}

// Insert adds a prefix pattern to the trie. If the prefix already exists,
// the pattern pointer is updated (caller ensures dedup via the map).
func (t *prefixTrie) Insert(prefix []byte, pattern *WatchPattern) {
	node := t.root
	for _, b := range prefix {
		child := node.children[b]
		if child == nil {
			child = &prefixTrieNode{}
			node.children[b] = child
			node.hasChild = true
		}
		node = child
	}
	node.pattern = pattern
}

// Remove deletes a prefix from the trie. It prunes empty ancestor nodes
// to avoid memory leaks from abandoned branches.
func (t *prefixTrie) Remove(prefix []byte) {
	t.remove(t.root, prefix, 0)
}

// remove recursively walks to the target node, clears its pattern, then
// prunes empty nodes on the way back up. Returns true if the node at this
// level can be deleted by its parent.
func (t *prefixTrie) remove(node *prefixTrieNode, prefix []byte, depth int) bool {
	if depth == len(prefix) {
		node.pattern = nil
		return !node.hasChild
	}

	b := prefix[depth]
	child := node.children[b]
	if child == nil {
		return false
	}

	if shouldDelete := t.remove(child, prefix, depth+1); shouldDelete {
		node.children[b] = nil
		// Check if node still has any children
		node.hasChild = false
		for _, c := range &node.children {
			if c != nil {
				node.hasChild = true
				break
			}
		}
	}

	return node.pattern == nil && !node.hasChild
}

// MatchAll walks the trie along the bytes of key, appending pre-computed
// WatchIndexKeys directly to the result slice for each matching prefix.
// Runs in O(len(key)) regardless of how many patterns are registered.
// Zero allocations when result has sufficient capacity.
func (t *prefixTrie) MatchAll(key []byte, result *[]WatchIndexKey) {
	node := t.root

	// Check if the empty prefix is registered (matches everything)
	if node.pattern != nil {
		*result = append(*result, node.pattern.indexKey)
	}

	for _, b := range key {
		if !node.hasChild {
			return
		}
		node = node.children[b]
		if node == nil {
			return
		}
		if node.pattern != nil {
			*result = append(*result, node.pattern.indexKey)
		}
	}
}
