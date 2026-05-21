// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Azure/dovetail/backend/postgres"
	"github.com/Azure/dovetail/pkg/adminstore"
)

func TestNewPGHealthCollector_NilBackend(t *testing.T) {
	t.Parallel()
	// Nil backend should produce a collector whose Start is a no-op and Stop
	// does not deadlock or panic.
	c := NewPGHealthCollector(nil, nil)
	require.NotNil(t, c)
	c.Start(t.Context())
	c.Stop()
}

func TestWithTimestamp(t *testing.T) {
	t.Parallel()
	in := postgres.PGOverview{CacheHitRatio: 0.99}
	ts := withTimestamp(in)
	require.WithinDuration(t, time.Now(), ts.Timestamp, time.Second)

	// Snapshot field must round-trip through JSON cleanly so the UI can
	// pick fields by name.
	b, err := json.Marshal(ts)
	require.NoError(t, err)
	assert.Contains(t, string(b), `"cache_hit_ratio":0.99`)
	assert.Contains(t, string(b), `"snapshot"`)
	assert.Contains(t, string(b), `"ts"`)
}

func TestRecommendationsPayload_SuppressedOnNonVanilla(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	store, err := adminstore.Open(dir, 0)
	require.NoError(t, err)
	defer store.Close()

	c := NewPGHealthCollector(store, nil) // backend nil so Start is no-op
	// We invoke writeJSON directly to validate the envelope serialization
	// without spinning up postgres.
	c.store = store // sanity
	c.writeJSON(categoryPGRecommendations, recommendationsPayload{
		Timestamp:  time.Now(),
		Suppressed: true,
		Flavor:     string(postgres.PGFlavorCitus),
		Advisories: nil,
	})

	data, err := store.ReadLatest(categoryPGRecommendations)
	require.NoError(t, err)
	require.NotEmpty(t, data)
	var out recommendationsPayload
	require.NoError(t, json.Unmarshal(data, &out))
	assert.True(t, out.Suppressed)
	assert.Equal(t, "citus", out.Flavor)
}

func TestPGRecommender_SuppressedOnNonVanilla(t *testing.T) {
	t.Parallel()
	r := newPGRecommender()
	out := r.Evaluate(postgres.PGFeatures{Flavor: postgres.PGFlavorCockroach},
		&postgres.PGOverview{}, nil, nil, nil, nil, nil, nil, nil)
	assert.Nil(t, out)
}

func TestPGRecommender_VanillaEmptyByDefault(t *testing.T) {
	t.Parallel()
	// Stub Evaluate (Commit 2) returns nil for vanilla too. Commit 3 will
	// expand this test once real rules land.
	r := newPGRecommender()
	out := r.Evaluate(postgres.PGFeatures{Flavor: postgres.PGFlavorVanilla},
		&postgres.PGOverview{}, &postgres.PGLocks{}, nil, nil, nil, nil, nil, nil)
	assert.Empty(t, out)
}
