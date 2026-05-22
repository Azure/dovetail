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
		&postgres.PGOverview{}, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	assert.Nil(t, out)
}

func TestPGRecommender_VanillaEmptyByDefault(t *testing.T) {
	t.Parallel()
	// Stub Evaluate (Commit 2) returns nil for vanilla too. Commit 3 will
	// expand this test once real rules land.
	r := newPGRecommender()
	out := r.Evaluate(postgres.PGFeatures{Flavor: postgres.PGFlavorVanilla},
		&postgres.PGOverview{}, &postgres.PGLocks{}, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	assert.Empty(t, out)
}

func TestComputeHostRates(t *testing.T) {
	t.Parallel()
	c := &PGHealthCollector{}

	// First call records baseline and emits zero rates.
	t0 := time.Now()
	first := postgres.PGHost{
		SampledAt: t0,
		Available: true,
		Disk:      postgres.PGHostDisk{ReadSectors: 1000, WriteSectors: 500, ReadOps: 10, WriteOps: 5},
		Network:   postgres.PGHostNetwork{RXBytes: 1_000_000, TXBytes: 500_000},
	}
	got := c.computeHostRates(first)
	assert.Zero(t, got.Disk.ReadBytesPerSec)
	assert.Zero(t, got.Network.RXBytesPerSec)

	// Second call 5 seconds later — rates should be deltas / elapsed.
	t1 := t0.Add(5 * time.Second)
	second := postgres.PGHost{
		SampledAt: t1,
		Available: true,
		Disk:      postgres.PGHostDisk{ReadSectors: 2000, WriteSectors: 1500, ReadOps: 20, WriteOps: 15},
		Network:   postgres.PGHostNetwork{RXBytes: 2_000_000, TXBytes: 1_500_000},
	}
	got = c.computeHostRates(second)
	// 1000 sectors * 512 bytes / 5s = 102_400 B/s
	assert.InDelta(t, 102_400.0, got.Disk.ReadBytesPerSec, 0.1)
	assert.InDelta(t, 102_400.0, got.Disk.WriteBytesPerSec, 0.1)
	assert.InDelta(t, 2.0, got.Disk.ReadIOPS, 0.001)
	assert.InDelta(t, 2.0, got.Disk.WriteIOPS, 0.001)
	assert.InDelta(t, 200_000.0, got.Network.RXBytesPerSec, 0.1)
	assert.InDelta(t, 200_000.0, got.Network.TXBytesPerSec, 0.1)
}

func TestComputeHostRates_CounterReset(t *testing.T) {
	t.Parallel()
	c := &PGHealthCollector{}
	t0 := time.Now()
	_ = c.computeHostRates(postgres.PGHost{
		SampledAt: t0,
		Available: true,
		Disk:      postgres.PGHostDisk{ReadSectors: 10_000, ReadOps: 100},
		Network:   postgres.PGHostNetwork{RXBytes: 10_000_000},
	})
	// Counter reset (e.g. host rebooted): emit zero, do not produce negatives.
	got := c.computeHostRates(postgres.PGHost{
		SampledAt: t0.Add(5 * time.Second),
		Available: true,
		Disk:      postgres.PGHostDisk{ReadSectors: 500, ReadOps: 5},
		Network:   postgres.PGHostNetwork{RXBytes: 1_000},
	})
	assert.Zero(t, got.Disk.ReadBytesPerSec)
	assert.Zero(t, got.Network.RXBytesPerSec)
}

func TestComputeHostRates_UnavailablePassThrough(t *testing.T) {
	t.Parallel()
	c := &PGHealthCollector{}
	in := postgres.PGHost{Available: false, Hint: "no extension"}
	got := c.computeHostRates(in)
	assert.False(t, got.Available)
	assert.Equal(t, "no extension", got.Hint)
}
