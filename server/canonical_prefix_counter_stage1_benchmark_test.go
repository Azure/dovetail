// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package server

import (
	"fmt"
	"math"
	"runtime"
	"strconv"
	"testing"
	"time"
)

func buildStage1KubernetesFixture(tb testing.TB, objects int) *stage1PrefixBuilder {
	b, _ := buildStage1KubernetesFixtureMeasured(tb, objects, false)
	return b
}

func buildStage1KubernetesFixtureMeasured(tb testing.TB, objects int, measureHeap bool) (*stage1PrefixBuilder, uint64) {
	tb.Helper()
	b, err := newStage1PrefixBuilder(stage1PrefixConfig{
		roots: [][]byte{[]byte("/registry/")}, separator: '/', maxDepth: 2,
		maxCount: math.MaxUint64, maxEntries: 1_000_000,
	}, true)
	if err != nil {
		tb.Fatal(err)
	}
	resources := [...]string{"pods", "events", "deployments", "replicasets", "configmaps", "services", "endpointslices", "secrets"}
	buf := make([]byte, 0, 96)
	var peakHeap uint64
	for i := 0; i < objects; i++ {
		buf = buf[:0]
		buf = append(buf, "/registry/"...)
		buf = append(buf, resources[i%len(resources)]...)
		buf = append(buf, '/')
		buf = append(buf, "ns-"...)
		buf = strconv.AppendInt(buf, int64((i/len(resources))%10_000), 10)
		buf = append(buf, '/')
		buf = append(buf, "object-"...)
		buf = strconv.AppendInt(buf, int64(i), 10)
		if err := b.Apply(buf, 1); err != nil {
			tb.Fatal(err)
		}
		if measureHeap && i%65_536 == 0 {
			var stats runtime.MemStats
			runtime.ReadMemStats(&stats)
			if stats.HeapAlloc > peakHeap {
				peakHeap = stats.HeapAlloc
			}
		}
	}
	return b, peakHeap
}

func BenchmarkStage1CanonicalPrefixCounterApply(b *testing.B) {
	builder := buildStage1KubernetesFixture(b, 65_536)
	keys := make([][]byte, 65_536)
	for i := range keys {
		keys[i] = []byte(fmt.Sprintf("/registry/pods/ns-%d/object-%d", i%1000, i))
		if err := builder.Apply(keys[i], 1); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	started := time.Now()
	for i := 0; i < b.N; i++ {
		key := keys[i%len(keys)]
		if err := builder.Apply(key, 1); err != nil {
			b.Fatal(err)
		}
		if err := builder.Apply(key, -1); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(b.N*2)/time.Since(started).Seconds(), "events/s")
}

func BenchmarkStage1CanonicalPrefixCounterSnapshot(b *testing.B) {
	builder := buildStage1KubernetesFixture(b, 8_000_000)
	for _, engine := range []string{"map", "sorted", "trie"} {
		b.Run(engine, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				var snapshot stage1PrefixSnapshot
				var err error
				switch engine {
				case "map":
					snapshot = builder.MapSnapshot()
				case "sorted":
					snapshot, err = builder.SortedSnapshot()
				case "trie":
					snapshot, err = builder.TrieSnapshot()
				}
				if err != nil {
					b.Fatal(err)
				}
				b.ReportMetric(float64(snapshot.ModeledBytes()), "modeled-retained-B/op")
				runtime.KeepAlive(snapshot)
			}
		})
	}
}

func BenchmarkStage1CanonicalPrefixCounterCount(b *testing.B) {
	builder := buildStage1KubernetesFixture(b, 1_000_000)
	snapshots := stage1Snapshots(b, builder)
	queries := map[string][]byte{
		"root":            []byte("/registry/"),
		"resource":        []byte("/registry/pods/"),
		"namespace":       []byte("/registry/pods/ns-123/"),
		"eligible-miss":   []byte("/registry/pods/ns-missing/"),
		"ineligible-miss": []byte("/outside/"),
	}
	for engine, snapshot := range snapshots {
		for queryName, query := range queries {
			b.Run(engine+"/"+queryName, func(b *testing.B) {
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					stage1CountSink, stage1KnownSink = snapshot.Count(query)
				}
			})
		}
	}
}

func BenchmarkStage1CanonicalPrefixCounterBuildKubernetes(b *testing.B) {
	for _, objects := range []int{100_000, 1_000_000, 8_000_000} {
		for _, engine := range []string{"map", "sorted", "trie"} {
			b.Run(fmt.Sprintf("objects-%d/%s", objects, engine), func(b *testing.B) {
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					var before, built, snapshotted, retained runtime.MemStats
					runtime.GC()
					runtime.ReadMemStats(&before)
					builder, sampledPeak := buildStage1KubernetesFixtureMeasured(b, objects, true)
					runtime.ReadMemStats(&built)
					var snapshot stage1PrefixSnapshot
					var err error
					switch engine {
					case "map":
						snapshot = builder.MapSnapshot()
					case "sorted":
						snapshot, err = builder.SortedSnapshot()
					case "trie":
						snapshot, err = builder.TrieSnapshot()
					}
					if err != nil {
						b.Fatal(err)
					}
					runtime.ReadMemStats(&snapshotted)
					prefixes := len(builder.counts)
					builder = nil
					runtime.GC()
					runtime.ReadMemStats(&retained)
					peak := max(sampledPeak, built.HeapAlloc, snapshotted.HeapAlloc)
					b.ReportMetric(float64(prefixes), "prefixes/op")
					b.ReportMetric(float64(snapshot.ModeledBytes()), "modeled-retained-B/op")
					if peak >= before.HeapAlloc {
						b.ReportMetric(float64(peak-before.HeapAlloc), "observed-peak-live-B/op")
					}
					if retained.HeapAlloc >= before.HeapAlloc {
						b.ReportMetric(float64(retained.HeapAlloc-before.HeapAlloc), "heap-retained-B/op")
					}
					// TotalAlloc is a conservative upper bound on any unsampled transient
					// heap above the baseline during this single build.
					b.ReportMetric(float64(retained.TotalAlloc-before.TotalAlloc), "peak-upper-bound-B/op")
					runtime.KeepAlive(snapshot)
				}
			})
		}
	}
}
