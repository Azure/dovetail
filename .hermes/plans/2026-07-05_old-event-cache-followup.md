# Old-event EventCache follow-up after failed ordered-path optimization

## Current status

I reverted the failed `GetEventsOrdered` optimization and re-ran the focused old-event benchmarks.

Current numbers after revert-like state:
- `BenchmarkEventCache_GetEventsByIDs_OldWarm175`
  - `19652 ns/op`
  - `14515 B/op`
  - `17 allocs/op`
- `BenchmarkEventCache_GetEventsByIDs_OldMixed450`
  - `69381 ns/op`
  - `56128 B/op`
  - `21 allocs/op`
- `BenchmarkEventCache_GetEventsOrdered_OldMixed325`
  - `46082 ns/op`
  - `31357 B/op`
  - `20 allocs/op`

## What we learned

The attempted optimization that inlined cache probing and missing-set reconstruction in `GetEventsOrdered()` made things worse.

The pprof still points to map-heavy work:
- `EventCache.GetEventsByIDs`
- `EventCache.GetEventsOrdered`
- fetcher-side map building
- runtime `mapassign_fast64`, `mapaccess2_fast64`, map growth

This suggests the next-best path is **not** more ordered-path restructuring.

## Recommended next path

### 1. Benchmark deserialize-only cost directly
Add focused benchmarks for:
- `deserializeEvent(data)` repeated on cached old-event payloads
- `deserializeEvent` for realistic old-event payload sizes

Goal: determine whether hit-path time is dominated by deserialization rather than map lookups.

### 2. Split pure-hit path vs fetcher-map path more sharply
Add benchmarks for:
- pure cache-hit `GetEventsByIDs` using a real in-memory store/cache setup if possible
- pure fetcher-side map creation with old IDs
- pure ordered reconstruction from an existing `map[int64]*backend.Event`

Goal: isolate which of the three costs matters most:
- cache lookup + deserialize
- fetcher map creation
- ordered reconstruction

### 3. Only optimize after one cost dominates
If deserialize dominates:
- optimize serialized event format / decode path

If fetcher map creation dominates:
- optimize batch fetch result assembly

If ordered reconstruction dominates:
- optimize the ordered path with less map-heavy assembly, but only after that is clearly the winner

## Why I did not run a full benchmark
The last attempted optimization lost clearly in microbenchmarks, so it is not worth spending a full-system run on it.

## Files already relevant
- `server/event_cache.go`
- `server/event_cache_test.go`
- benchmark artifacts from old-event profiling are in `/tmp/event_cache_old_cpu.out`
