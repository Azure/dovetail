# Latest-range old-event coverage plan

> **For Hermes:** Use subagent-driven-development skill to implement this plan task-by-task.

**Goal:** Reduce latest-range tail latency by addressing the confirmed coverage mismatch where range reads miss on older cached event payloads, not recent writes.

**Architecture:** Keep the existing synchronous memcache + async Pebble write-behind design. Add a targeted prewarm/promotion strategy so latest-range reads stop depending on cold historical `kv_events` fetches for the same old latest-event IDs.

**Tech Stack:** Go, Dovetail server, Postgres backend, bitcache MemCache/Pebble, labenv full benchmark.

---

## Evidence summary

Direct evidence from `results/20260705-214935-direct-miss-seed-full/dovetail.log`:
- write-side seeding is active (`Event cache seed batch ... txnEntries=1 ...` repeatedly)
- miss batches are mostly old IDs relative to frontier, e.g.
  - `visibleRevision=20065052 minEventID=99705 maxEventID=145545 count=451`
  - `visibleRevision=20081667 minEventID=432472 maxEventID=449914 count=175`
- therefore the problem is **older cold latest-event coverage**, not missing synchronous seeding for fresh writes
- forced evictions remained `0`, utilization stayed low, so this is not a capacity/eviction issue

## Candidate direction

Best next implementation direction:
1. preserve current write-side seeding
2. promote/fill old latest-event payloads into memcache in a way that matches repeated latest-range access
3. avoid repeated batch fetches of the same old `kv_events` payloads

The narrowest first implementation is:
- improve read-side promotion and measurement for repeated old-ID access patterns
- then, if needed, prewarm latest-event payloads for dominant range windows

---

## Task 1: Clean up temporary direct logging before next implementation

**Objective:** Remove the noisy per-batch direct logs now that the root cause is known.

**Files:**
- Modify: `server/command.go`
- Modify: `server/event_cache.go`

**Step 1: Remove `Event cache seed batch` info log**
Delete the temporary `logger.Info("Event cache seed batch", ...)` block in `cacheEventEntries()`.

**Step 2: Remove `Event cache miss batch` info log**
Delete the temporary `logger.Info("Event cache miss batch", ...)` block in `EventCache.GetEventsByIDs()`.

**Step 3: Run focused test**
Run:
```bash
go test ./server -short -count=1
```
Expected: PASS

---

## Task 2: Add focused benchmarks for old-event cache access patterns

**Objective:** Create function-level benchmarks for repeated old-ID access in the event cache path.

**Files:**
- Modify or create: `server/event_cache_test.go`

**Step 1: Add benchmark for `GetEventsByIDs` with warm cache / repeated old IDs**
Create a benchmark that:
- seeds cache with a stable set of old event IDs
- repeatedly requests 175 / 325 / 450 old IDs
- measures allocs/op and ns/op

**Step 2: Add benchmark for mixed hit/miss pattern**
Create a benchmark that simulates:
- 60-70% hits
- 30-40% misses
- repeated old ranges similar to the production miss batches

**Step 3: Add benchmark for `GetEventsOrdered` over old latest entries**
Use ordered `LatestEntry` slices with repeated old IDs from the same bands observed in logs.

**Step 4: Run benchmarks**
Run:
```bash
go test ./server -run '^$' -bench 'EventCache' -benchmem -count=1
```
Expected: benchmark output captured for old-id hit and mixed hit/miss paths.

---

## Task 3: Profile the old-ID event cache path with pprof

**Objective:** Identify the hottest function inside old-event promotion/lookup.

**Files:**
- No code changes required

**Step 1: Run benchmark with CPU profile**
Run:
```bash
go test ./server -run '^$' -bench 'EventCache' -benchmem -cpuprofile /tmp/event_cache_old_cpu.out -count=1
```

**Step 2: Inspect top functions**
Run:
```bash
go tool pprof -top /tmp/event_cache_old_cpu.out
```

**Step 3: Record whether the hotspot is primarily**
- cache lookup / deserialize
- batch fetch / map assembly
- ordered reconstruction
- serialization / SetInCache on promotion

---

## Task 4: Implement one narrow optimization in the old-event read-side promotion path

**Objective:** Reduce repeated old-event miss cost without changing cache architecture.

**Files:**
- Likely modify: `server/event_cache.go`
- Possibly modify: `server/store.go`

**Likely first candidate:**
Optimize `GetEventsByIDs()` / `GetEventsOrdered()` for repeated old-ID access by minimizing per-call overhead in:
- dedupe / missing ID collection
- promotion back into memcache
- ordered result reconstruction

**Important constraint:**
Do NOT redesign Pebble or memcache write semantics in this step.

**Step 1: Make the smallest plausible optimization based on benchmark/pprof data**
Examples depending on findings:
- reduce temporary allocations in ordered reconstruction
- reduce repeated serialization/promotion overhead for fetched old events
- reduce map/slice churn for repeated miss batches

**Step 2: Re-run focused tests**
```bash
go test ./server -short -count=1
```
Expected: PASS

**Step 3: Re-run event cache benchmarks**
```bash
go test ./server -run '^$' -bench 'EventCache' -benchmem -count=1
```
Expected: measurable improvement in the target benchmark(s)

---

## Task 5: If microbench wins, validate with one full benchmark

**Objective:** Confirm the microbench improvement helps the full mixed benchmark.

**Files:**
- No new files required

**Step 1: Run full benchmark**
```bash
./run-bench.sh --repo /tmp/opencode/dovetail-kvlatest-no-value --deploy --label event-cache-old-coverage-opt-full
```

**Step 2: Compare against prior evidence**
Relevant baselines:
- `20260705-202740-cache-coverage-full`
- `20260705-214935-direct-miss-seed-full`

Focus on:
- range p95 / p99
- range `avgEventFetch` windows if instrumentation remains
- txn regressions (must not give back write-path gains)

---

## Task 6: If read-side optimization is insufficient, plan a targeted prewarm strategy

**Objective:** Prepare the next move only if the narrow read-side optimization is not enough.

**Files:**
- Planning only in this step

**Prewarm candidate:**
When latest-range returns old event IDs repeatedly, prewarm a bounded hot-old-ID working set in memcache using the same synchronous memory path, without changing write semantics.

Potential forms:
- bounded promotion window for repeatedly-missed old IDs
- range-driven hot-set retention/prewarm for latest-event payloads
- separate hot-old-ID admission policy if current cache policy under-admits them

Do NOT implement this unless Task 4 microbench + full-benchmark data show the simpler path is insufficient.

---

## Verification checklist

- [ ] noisy temporary logs removed
- [ ] old-ID event cache benchmarks added
- [ ] pprof collected for the benchmarked old-ID path
- [ ] one narrow optimization implemented based on benchmark evidence
- [ ] focused tests pass
- [ ] microbench improves target path
- [ ] full benchmark run if microbench win is real
- [ ] no regression to txn/delete improvements from commit-skew control
