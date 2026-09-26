// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package main

import (
	"bytes"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMakeKey_Natural(t *testing.T) {
	t.Parallel()

	got, err := makeKey("pods", "ns-0", 0, 0)
	require.NoError(t, err)
	assert.Equal(t, "/registry/pods/ns-0/obj-0", got)

	got, err = makeKey("events", "ns-12", 345, 0)
	require.NoError(t, err)
	assert.Equal(t, "/registry/events/ns-12/obj-345", got)
}

func TestMakeKey_Padded(t *testing.T) {
	t.Parallel()

	const keyLen = 128
	got, err := makeKey("pods", "ns-0", 0, keyLen)
	require.NoError(t, err)
	assert.Len(t, got, keyLen)
	assert.True(t, strings.HasPrefix(got, "/registry/pods/ns-0/obj-0-"),
		"expected padded key to start with natural form followed by '-' filler, got %q", got)
	// Filler after the dash should be all 'x'.
	tail := got[len("/registry/pods/ns-0/obj-0-"):]
	for i, c := range tail {
		require.Equalf(t, byte('x'), byte(c), "filler byte %d not 'x': %q", i, got)
	}
}

func TestMakeKey_ExactNaturalLength(t *testing.T) {
	t.Parallel()

	natural := "/registry/pods/ns-0/obj-0"
	got, err := makeKey("pods", "ns-0", 0, len(natural))
	require.NoError(t, err)
	assert.Equal(t, natural, got)
}

func TestMakeKey_TooSmall(t *testing.T) {
	t.Parallel()

	_, err := makeKey("pods", "ns-0", 0, 5)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "smaller than natural key length")
}

func TestMakeValue_Sizes(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		size    int
		entropy string
	}{
		{"random_zero", 0, entropyRandom},
		{"random_small", 7, entropyRandom},
		{"random_block", 1024, entropyRandom},
		{"prng_small", 7, entropyPRNG},
		{"prng_block", 1024, entropyPRNG},
		{"compressible_small", 7, entropyCompressible},
		{"compressible_exact_block", 64, entropyCompressible},
		{"compressible_partial", 100, entropyCompressible},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := makeValue(tc.size, tc.entropy)
			assert.Len(t, got, tc.size)
		})
	}
}

func TestMakeValue_CompressibleDeterministic(t *testing.T) {
	t.Parallel()

	a := makeValue(256, entropyCompressible)
	b := makeValue(256, entropyCompressible)
	assert.True(t, bytes.Equal(a, b), "compressible values must be deterministic")

	// First 64 bytes must be the canonical block.
	assert.Equal(t, compressibleBlock, a[:64])
}

func TestMakeValue_PRNGDeterministic(t *testing.T) {
	t.Parallel()

	a := makeValue(256, entropyPRNG)
	b := makeValue(256, entropyPRNG)
	assert.True(t, bytes.Equal(a, b), "prng values must be deterministic given fixed seed")
}

func TestMakeValue_RandomNonDeterministic(t *testing.T) {
	t.Parallel()

	// Two crypto/rand buffers of length 256 colliding is astronomically
	// improbable; if this ever fails, suspect a real bug.
	a := makeValue(256, entropyRandom)
	b := makeValue(256, entropyRandom)
	assert.False(t, bytes.Equal(a, b), "random values must differ across calls")
}

func TestParseResourceMix(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		input   string
		wantErr bool
		want    []resourceWeight
	}{
		{"empty", "", false, nil},
		{"whitespace_only", "   ", false, nil},
		{"single", "pods:60", false, []resourceWeight{{"pods", 60}}},
		{"multi", "pods:60,events:15,deployments:5", false, []resourceWeight{
			{"pods", 60}, {"events", 15}, {"deployments", 5},
		}},
		{"trailing_comma", "pods:60,events:15,", false, []resourceWeight{
			{"pods", 60}, {"events", 15},
		}},
		{"whitespace_around_entries", "  pods : 60 , events : 15 ", false, []resourceWeight{
			{"pods", 60}, {"events", 15},
		}},
		{"missing_colon", "pods60,events:15", true, nil},
		{"empty_name", ":60", true, nil},
		{"empty_weight", "pods:", true, nil},
		{"multiple_colons", "pods:60:extra", true, nil},
		{"negative_weight", "pods:-5", true, nil},
		{"zero_sum", "pods:0,events:0", true, nil},
		{"non_numeric_weight", "pods:abc", true, nil},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := parseResourceMix(tc.input)
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestResourceBatches_DefaultMix(t *testing.T) {
	t.Parallel()

	// When --resources is empty, resourceBatches must produce the legacy
	// inline distribution byte-identical to what runner.go used to compute.
	cfg := Config{Resources: ""}
	got := resourceBatches(cfg, 1000)
	want := []keyBatch{
		{"pods", 600},
		{"deployments", 50},
		{"replicasets", 50},
		{"events", 150},
		{"services", 50},
		{"endpointslices", 50},
		{"configmaps", 30},
		{"secrets", 20},
	}
	assert.Equal(t, want, got)
}

func TestResourceBatches_CustomMix(t *testing.T) {
	t.Parallel()

	cfg := Config{Resources: "pods:75,events:25"}
	got := resourceBatches(cfg, 1000)
	want := []keyBatch{
		{"pods", 750},
		{"events", 250},
	}
	assert.Equal(t, want, got)
}

func TestResourceBatches_InvalidMixFallsBackToDefaults(t *testing.T) {
	t.Parallel()

	// Validation happens at flag-parse time; if a malformed string ever
	// reaches resourceBatches, it must fall back rather than crash.
	cfg := Config{Resources: "garbage"}
	got := resourceBatches(cfg, 1000)
	assert.Equal(t, defaultResourceBatches(1000), got)
}

func TestValidateEntropy(t *testing.T) {
	t.Parallel()

	for _, ok := range []string{entropyRandom, entropyPRNG, entropyCompressible} {
		require.NoError(t, validateEntropy(ok))
	}
	require.Error(t, validateEntropy(""))
	require.Error(t, validateEntropy("nope"))
}

func TestValidateKeyLength(t *testing.T) {
	t.Parallel()

	batches := defaultResourceBatches(1000)

	// 0 is always fine (natural length).
	require.NoError(t, validateKeyLength(Config{Namespaces: 10, KeyLength: 0}, batches))

	// A generous length passes.
	require.NoError(t, validateKeyLength(Config{Namespaces: 10, KeyLength: 256}, batches))

	// A tiny length fails.
	err := validateKeyLength(Config{Namespaces: 10, KeyLength: 5}, batches)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "smaller than natural key length")
}
