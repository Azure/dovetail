# Backend event fetch batcher redesign plan

> **For Hermes:** Use subagent-driven-development skill to implement this plan task-by-task.

**Goal:** Redesign the backend Postgres event fetch batcher to avoid the current `allEvents map[int64]*backend.Event` first-stage assembly, which microbenchmarks have shown to be the dominant remaining old-event fetch cost.

**Architecture:** Replace the current map-first intermediate representation in `event_fetch_batcher.go` with a representation better aligned to request distribution. The redesign should preserve the external behavior for current callers while proving the new representation with backend-level microbenchmarks before any full-system validation.

**Tech Stack:** Go, Dovetail backend/postgres, EventFetchBatcher, server EventCache, focused benchmarks + pprof.

---

## Evidence summary

From backend benchmarks:
- `BenchmarkEventFetchBatcher_AllEventsMapBuild_450`
  - `~47–59 µs`
  - `~123 KB/op`
  - `903 allocs/op`
- `BenchmarkEventFetchBatcher_PerRequestResultMap_450`
  - `~14–16 µs`
  - `~18 KB/op`
  - `3 allocs/op`

From split server benchmarks:
- deserialize is cheap (`~422 ns/op`)
- ordered reconstruction is cheap (`~3.7 µs`)
- fetcher-side assembly dominates

From failed experiments:
- server-layer ordered fetch wrapper did not help enough
- scan-local-variable tweak did not help
- hybrid ordered+map response in backend batcher did not help

Conclusion:
- the dominant remaining cost is the backend batcher’s **map-first intermediate representation**
- the next meaningful optimization must change that representation, not micro-tune around it

---

## Redesign target

Current backend flow in `backend/postgres/event_fetch_batcher.go`:
1. query rows for all event IDs in the worker batch
2. build `allEvents map[int64]*backend.Event`
3. for each request, build a second per-request `map[int64]*backend.Event`

Target redesign principle:
- stop building the large shared `allEvents` pointer map as the first representation
- distribute scanned results to request-local outputs using a structure aligned to the requested IDs

The redesign should explicitly evaluate one of these two viable approaches:

### Option A: Request-index routing table (preferred first)
- Before query execution, build a worker-local routing table from `eventID -> []requestSlot`
- Each `requestSlot` identifies:
  - request index
  - position within that request
- Scan each row once and route the event directly into request-local result slices or maps
- This avoids the large shared `allEvents` map entirely

### Option B: Sorted ID + binary-search routing
- Precompute sorted unique event IDs and request ownership
- Scan rows and place them directly into request-local ordered slots
- Use this only if it is simpler/safer than A after inspection

Start with **Option A** unless code inspection shows an unexpected blocker.

---

## Task 1: Capture the current backend contract precisely

**Objective:** Document exactly what current callers require from `EventFetchBatcher.Lookup()` and worker responses.

**Files:**
- Read: `backend/postgres/event_fetch_batcher.go`
- Read: `backend/postgres/backend.go`
- Read: `server/store.go`
- Read: `server/event_cache.go`

**Step 1: Confirm the exact external contract**
Verify:
- whether callers require only `map[int64]*backend.Event`
- whether response order matters externally
- whether missing events are represented by absent map entries only

**Step 2: Write down invariants in comments or plan notes**
Required invariants likely include:
- each caller only receives its requested IDs
- missing IDs stay absent
- context cancellation behavior preserved
- no duplicate-event corruption

**Step 3: Do not change interfaces yet**
Keep the public return shape stable until the new internal routing model is proven.

---

## Task 2: Add backend-only microbenchmarks for a routing-table prototype

**Objective:** Benchmark the new representation in isolation before touching the worker logic.

**Files:**
- Modify or create: `backend/postgres/event_fetch_batcher_bench_test.go`

**Step 1: Add benchmark for request-index routing-table build**
Benchmark building:
- `eventID -> []requestSlot`
for realistic request patterns resembling the range workload:
- one worker batch with multiple requests
- overlapping / non-overlapping old ID ranges

**Step 2: Add benchmark for direct row-to-request distribution**
Given prebuilt request slots and scanned events, benchmark direct distribution into request-local outputs.

**Step 3: Compare against current map-first microbenchmarks**
Run:
```bash
go test ./backend/postgres -run '^$' -bench 'EventFetchBatcher_' -benchmem -count=1
```
Expected: routing-table/direct-distribution benchmarks are clearly better than `AllEventsMapBuild_450` if the redesign is worth implementing.

---

## Task 3: Implement worker-local routing-table distribution

**Objective:** Replace the shared `allEvents` map-first assembly path inside `eventFetchWorker.executeBatch()`.

**Files:**
- Modify: `backend/postgres/event_fetch_batcher.go`
- Test: `backend/postgres/event_fetch_batcher_test.go`

**Step 1: Add worker-local reusable routing scratch space**
Introduce reusable worker fields for:
- per-request result holders
- routing slots keyed by event ID
- any temporary slices needed for distribution

Keep reuse worker-local and single-threaded.

**Step 2: Build routing table before query**
From `w.activeRequests`, build a structure mapping each requested event ID to the set of request positions that need it.

**Step 3: Scan rows and route directly**
For each scanned row:
- materialize one `backend.Event`
- route it immediately to all interested request-local outputs
- do **not** insert it into a shared `allEvents` map first

**Step 4: Emit request responses from request-local outputs**
Preserve the current external response contract.

**Step 5: Keep cancellation/error semantics unchanged**
Do not regress:
- canceled request handling
- connection-error recovery
- missing-ID behavior

---

## Task 4: Validate backend behavior with tests

**Objective:** Prove the redesign preserves semantics.

**Files:**
- Modify/add tests in `backend/postgres/event_fetch_batcher_test.go`

**Step 1: Add/extend tests for**
- multiple requests with overlapping event IDs
- missing event IDs
- canceled requests
- response correctness per request

**Step 2: Run focused tests**
```bash
go test ./backend/postgres -count=1
```
Expected: PASS

---

## Task 5: Re-run backend microbenchmarks with pprof

**Objective:** Verify the redesign beats the current path at the backend layer.

**Files:**
- No additional files required

**Step 1: Run backend benchmarks**
```bash
go test ./backend/postgres -run '^$' -bench 'EventFetchBatcher_' -benchmem -cpuprofile /tmp/backend_event_fetch_redesign_cpu.out -count=1
```

**Step 2: Compare against prior baseline**
Baseline hotspot to beat:
- `BenchmarkEventFetchBatcher_AllEventsMapBuild_450`

Success criteria:
- lower `ns/op`
- lower `allocs/op`
- lower `B/op`
for the dominant backend assembly benchmark(s)

**Step 3: Inspect pprof**
```bash
go tool pprof -top /tmp/backend_event_fetch_redesign_cpu.out
```
Expect reduced time in:
- `runtime.mapassign_fast64`
- `runtime.mapaccess2_fast64`
- map growth / hashing

---

## Task 6: If backend microbench wins, validate server old-event path

**Objective:** Confirm backend improvements propagate upward.

**Files:**
- No new code required

**Step 1: Run focused server old-event benchmarks**
```bash
go test ./server -run '^$' -bench 'EventCache_(GetEventsByIDs_Old|GetEventsOrdered_Old)' -benchmem -count=1
```

**Step 2: Compare against prior server benchmarks**
If the backend redesign does not improve the server old-event path materially, stop before full benchmark.

---

## Task 7: If server microbench also wins, run one full benchmark

**Objective:** Validate range/event-fetch impact under the real workload.

**Files:**
- No new code required

**Step 1: Run full benchmark**
```bash
./run-bench.sh --repo /tmp/opencode/dovetail-kvlatest-no-value --deploy --label backend-event-fetch-redesign-full
```

**Step 2: Compare against known artifacts**
Relevant prior runs:
- `20260705-202740-cache-coverage-full`
- `20260705-214935-direct-miss-seed-full`
- any later old-event/range instrumentation run currently considered representative

Focus on:
- range p95 / p99
- any event-fetch stage metrics still present
- no unacceptable regressions in txn/delete

---

## Verification checklist

- [ ] backend contract/invariants documented
- [ ] routing-table microbench added
- [ ] worker no longer uses shared `allEvents` map-first assembly (if redesign proceeds)
- [ ] backend tests pass
- [ ] backend microbench improves dominant assembly cost
- [ ] server old-event microbench improves
- [ ] full benchmark only run if microbench wins are real
- [ ] no regression in correctness or cancellation semantics
