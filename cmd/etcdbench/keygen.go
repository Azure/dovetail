// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package main

import (
	"crypto/rand"
	"fmt"
	mrand "math/rand/v2"
	"strconv"
	"strings"
)

// Value entropy modes.
const (
	entropyRandom       = "random"
	entropyPRNG         = "prng"
	entropyCompressible = "compressible"
)

// compressibleBlock is the repeating 64-byte block used by the "compressible"
// value entropy mode. It exercises Postgres TOAST/LZ4 compression in a way
// that random data does not.
var compressibleBlock = []byte("0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef")

// validEntropies lists the supported --value-entropy values.
var validEntropies = []string{entropyRandom, entropyPRNG, entropyCompressible}

// keyBatch describes a contiguous chunk of keys to create under a single
// resource-type prefix. Used by both load and full modes.
type keyBatch struct {
	prefix string
	count  int
}

// resourceWeight is a single entry of the parsed --resources flag.
type resourceWeight struct {
	prefix string
	weight float64
}

// defaultResourceBatches is the hard-coded K8s-shaped mix that ran inline in
// runner.go prior to this refactor. It must produce byte-identical batch
// counts when --resources is empty.
func defaultResourceBatches(totalKeys int) []keyBatch {
	return []keyBatch{
		{"pods", int(float64(totalKeys) * 0.60)},
		{"deployments", int(float64(totalKeys) * 0.05)},
		{"replicasets", int(float64(totalKeys) * 0.05)},
		{"events", int(float64(totalKeys) * 0.15)},
		{"services", int(float64(totalKeys) * 0.05)},
		{"endpointslices", int(float64(totalKeys) * 0.05)},
		{"configmaps", int(float64(totalKeys) * 0.03)},
		{"secrets", int(float64(totalKeys) * 0.02)},
	}
}

// parseResourceMix parses a --resources value of the form
// "pods:60,events:15,deployments:5". Weights are non-negative; the sum must
// be > 0. An empty input string returns (nil, nil), meaning "use defaults".
func parseResourceMix(s string) ([]resourceWeight, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return nil, nil
	}

	parts := strings.Split(s, ",")
	weights := make([]resourceWeight, 0, len(parts))
	var sum float64
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		colon := strings.Index(p, ":")
		if colon <= 0 || colon == len(p)-1 {
			return nil, fmt.Errorf("invalid resource entry %q: expected name:weight", p)
		}
		name := strings.TrimSpace(p[:colon])
		wStr := strings.TrimSpace(p[colon+1:])
		w, err := strconv.ParseFloat(wStr, 64)
		if err != nil {
			return nil, fmt.Errorf("invalid weight in resource entry %q: %w", p, err)
		}
		if w < 0 {
			return nil, fmt.Errorf("negative weight in resource entry %q", p)
		}
		weights = append(weights, resourceWeight{prefix: name, weight: w})
		sum += w
	}
	if len(weights) == 0 || sum <= 0 {
		return nil, fmt.Errorf("resource mix %q has zero total weight", s)
	}
	return weights, nil
}

// resourceBatches returns the per-resource batch counts for a total key
// budget. When cfg.Resources is empty, it returns defaultResourceBatches —
// byte-identical to the legacy inline mix in runner.go. Otherwise, it
// normalizes user-supplied weights and multiplies by totalKeys.
func resourceBatches(cfg Config, totalKeys int) []keyBatch {
	if strings.TrimSpace(cfg.Resources) == "" {
		return defaultResourceBatches(totalKeys)
	}
	// Validation is done at flag-parse time, so we ignore the error here.
	weights, err := parseResourceMix(cfg.Resources)
	if err != nil || len(weights) == 0 {
		return defaultResourceBatches(totalKeys)
	}
	var sum float64
	for _, w := range weights {
		sum += w.weight
	}
	batches := make([]keyBatch, 0, len(weights))
	for _, w := range weights {
		batches = append(batches, keyBatch{
			prefix: w.prefix,
			count:  int(float64(totalKeys) * (w.weight / sum)),
		})
	}
	return batches
}

// minKeyLength returns the length of makeKey output for keyLen=0 with the
// given resource and namespace and the maximum object index that will be
// written under this batch. It is used to validate --key-length at startup.
func minKeyLength(resource, ns string, maxObjIdx int) int {
	// Mirrors the format string in keyForIndex below.
	return len("/registry/") + len(resource) + len("/") + len(ns) +
		len("/obj-") + len(strconv.Itoa(maxObjIdx))
}

// keyForIndex returns the natural (unpadded) key for a given resource,
// namespace, and object index. This is the canonical legacy format used by
// the rest of etcdbench since before this change.
func keyForIndex(resource, ns string, objIdx int) string {
	return fmt.Sprintf("/registry/%s/%s/obj-%d", resource, ns, objIdx)
}

// makeKey returns a key for the given resource, namespace, and object index,
// optionally padded to keyLen bytes using a deterministic filler. When
// keyLen == 0, behavior is byte-identical to the legacy inline formatter.
// When keyLen is smaller than the natural key length, an error is returned.
func makeKey(resource, ns string, objIdx, keyLen int) (string, error) {
	natural := keyForIndex(resource, ns, objIdx)
	if keyLen == 0 {
		return natural, nil
	}
	if keyLen < len(natural) {
		return "", fmt.Errorf("--key-length=%d is smaller than natural key length %d for %q",
			keyLen, len(natural), natural)
	}
	if keyLen == len(natural) {
		return natural, nil
	}
	// Pad deterministically with "-xxxxx..." (a leading dash so it remains
	// part of a single path segment and does not introduce a new "/").
	padLen := keyLen - len(natural)
	var b strings.Builder
	b.Grow(keyLen)
	b.WriteString(natural)
	b.WriteByte('-')
	// padLen includes the dash we just wrote.
	for i := 1; i < padLen; i++ {
		b.WriteByte('x')
	}
	return b.String(), nil
}

// makeValue returns a value buffer of the requested size using the given
// entropy mode. The caller typically computes this once per CreateKeys call
// and reuses the buffer across all writes.
func makeValue(size int, entropy string) []byte {
	if size <= 0 {
		return nil
	}
	switch entropy {
	case entropyPRNG:
		b := make([]byte, size)
		// Deterministic seed: stable across runs so generated values are
		// reproducible. Speed matters more than unpredictability here.
		r := mrand.New(mrand.NewPCG(0xC0FFEE, 0xBADF00D))
		for i := range b {
			b[i] = byte(r.Uint32())
		}
		return b
	case entropyCompressible:
		b := make([]byte, size)
		for i := 0; i < size; i += len(compressibleBlock) {
			n := len(compressibleBlock)
			if i+n > size {
				n = size - i
			}
			copy(b[i:i+n], compressibleBlock[:n])
		}
		return b
	default:
		// "random" is the default path — matches the legacy randomValue().
		b := make([]byte, size)
		_, _ = rand.Read(b)
		return b
	}
}

// validateEntropy returns an error if the given --value-entropy value is not
// one of the supported modes.
func validateEntropy(s string) error {
	for _, v := range validEntropies {
		if s == v {
			return nil
		}
	}
	return fmt.Errorf("--value-entropy=%q must be one of %v", s, validEntropies)
}

// validateKeyLength checks that the configured key length, if non-zero, is
// large enough to hold the natural key for the largest object index across
// every batch. It must be called after batches are computed and namespaces
// are known.
func validateKeyLength(cfg Config, batches []keyBatch) error {
	if cfg.KeyLength == 0 {
		return nil
	}
	// Mirror writer.go's namespace formatter: "ns-<i>" where i in [0, Namespaces).
	maxNS := cfg.Namespaces - 1
	if maxNS < 0 {
		maxNS = 0
	}
	nsStr := fmt.Sprintf("ns-%d", maxNS)
	for _, b := range batches {
		if b.count <= 0 {
			continue
		}
		maxObjIdx := b.count - 1
		required := minKeyLength(b.prefix, nsStr, maxObjIdx)
		if cfg.KeyLength < required {
			return fmt.Errorf("--key-length=%d is smaller than natural key length %d required for resource %q (max obj idx %d)",
				cfg.KeyLength, required, b.prefix, maxObjIdx)
		}
	}
	return nil
}
