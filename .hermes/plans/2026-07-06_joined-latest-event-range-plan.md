# Joined latest-event range path experiment plan

> **For Hermes:** Execute directly and benchmark each step; this is an experiment branch, not commit-ready productization yet.

**Goal:** Test an alternative latest-range implementation that joins `kv_latest` directly to `kv_events` and returns full latest event payloads in one query, bypassing the current metadata-only latest query + event cache + event-fetch batcher path.

**Architecture:** Add a narrowly scoped experimental fast path for the dominant latest-range request shape. This path should fetch the full latest event row in a single SQL query (or multiplexed batch query) using a join from `kv_latest` to `kv_events`, build the final response directly, and skip event cache / event batcher for that path. Then compare benchmark results against the current setup.

**Tech Stack:** Go, Dovetail server, backend/postgres range multiplexer, labenv full benchmark.

---

## Motivation / current evidence

Current evidence says range misses are mostly older cold events, not fresh writes:
- direct miss logs showed old event IDs repeatedly missing while write-side seeding was active
- cache coverage logs ruled out eviction / flush backlog / capacity pressure
- server split benchmarks showed deserialize and ordered reconstruction are cheap relative to fetcher-side assembly
- backend event fetch batcher experiments did not yield wins

Therefore a strong alternative hypothesis is:
- the second hop (`kv_latest metadata` → `kv_events by event_id`) is the wrong shape for this workload
- directly fetching full latest event rows may beat the two-step pipeline even if it transfers more data per row

This plan tests that hypothesis experimentally.

---

## Success criteria

A successful experiment should show one or more of:
- improved range throughput
- improved range p95 / p99
- reduced `avgEventFetch` to near-zero for the fast-path windows
- no unacceptable regressions in txn/delete/lease

If the joined path loses materially, discard it.

---

## Scope guardrails

This is an experiment only.
Do NOT:
- remove the existing path
- commit broad cleanup/productization yet
- change non-latest range semantics
- change historical/revisioned reads

Only add a narrowly gated experimental path for the dominant latest-range shape.

---

## Task 1: Identify the exact dominant latest-range shape and gate conditions

**Objective:** Confirm the request shape for which the joined path will be enabled.

**Files:**
- Read: `server/range_query.go`
- Read: `backend/postgres/range_multiplexer.go`
- Read: prior benchmark artifacts under `~/Code/labenv/results/`

**Step 1: Confirm fast-path gate**
Gate should likely require all of:
- latest range only
- not count-only
- no historical revision path
- default key ordering
- no value sort / exotic filters

**Step 2: Write the gate down in code comments before implementation**
This experiment must be opt-in by request shape, not a silent broad behavior change.

---

## Task 2: Add a dedicated joined latest-event SQL builder

**Objective:** Create a SQL path that returns full latest event payloads in one query.

**Files:**
- Modify: `backend/postgres/range_multiplexer.go`
- Possibly modify: `backend/postgres/stateless_snapshot.go`
- Test: `backend/postgres/range_multiplexer_test.go`

**Step 1: Add a new query builder for joined latest events**
Query should conceptually do:
- `kv_latest l`
- join `kv_events e` on `l.event_id = e.event_id`
- select all fields needed to build final `backend.Event` / response
- preserve current latest-range filtering and limit behavior

**Step 2: Keep it separate from the existing metadata-only query builder**
This makes A/B reasoning easy.

**Step 3: Add/extend tests for query construction if test coverage already exists there**
Verify generated SQL/args for the dominant path.

---

## Task 3: Add a joined-path execution method in the range multiplexer

**Objective:** Execute the joined query and return full event rows directly.

**Files:**
- Modify: `backend/postgres/range_multiplexer.go`
- Test: `backend/postgres/range_multiplexer_test.go`

**Step 1: Add a worker-side execution path for joined latest rows**
This should scan directly into event-like structures, not `LatestEntry` metadata.

**Step 2: Keep stage metrics separate**
Add distinct aggregate counters/logging for:
- joined latest query calls
- scan time for joined path
- result counts

This prevents mixing current metadata-only and joined-path timings.

**Step 3: Preserve fallback behavior**
If the joined path is not eligible, continue using the current metadata-only path.

---

## Task 4: Thread the experiment into the server latest-range path

**Objective:** Use the joined path only for the gated dominant request shape.

**Files:**
- Modify: `server/range_query.go`
- Possibly modify: `server/read_batcher.go`
- Test: `server/range_query_test.go`

**Step 1: Add a feature gate / request-shape branch**
When the request matches the dominant latest-range shape:
- execute the joined latest-event path
- skip event cache / event fetch batcher for that request

**Step 2: Build the response directly from joined event rows**
This should bypass:
- `GetEventsOrderedStateless`
- old-event cache lookup/promotion path
for the joined fast path only.

**Step 3: Verify response parity**
Add tests to ensure returned KVs / headers match current semantics for the gated case.

---

## Task 5: Focused validation before benchmarking

**Objective:** Prove correctness and keep the experiment isolated.

**Files:**
- Existing tests plus any new ones from Tasks 2–4

**Step 1: Run focused tests**
```bash
go test ./server -short -count=1
go test ./backend/postgres -count=1
```
Expected: PASS

**Step 2: If there are targeted range tests, run those specifically**
Example:
```bash
go test ./server -run 'Range' -count=1
```

---

## Task 6: Run one full benchmark for the joined-path experiment

**Objective:** Compare the joined approach against the current setup.

**Files:**
- No new files required

**Step 1: Run full benchmark**
```bash
./run-bench.sh --repo /tmp/opencode/dovetail-kvlatest-no-value --deploy --label joined-latest-full
```

**Step 2: Compare against current representative baselines**
Relevant prior runs:
- `20260705-202740-cache-coverage-full`
- `20260705-214935-direct-miss-seed-full`
- recent range-mux instrumented runs used as current comparison points

Compare:
- range throughput / p50 / p95 / p99
- txn throughput / p95 / p99
- delete / lease regression risk
- joined-path specific stage logs vs prior `avgEventFetch`

---

## Task 7: Decide whether the joined path is worth keeping

**Objective:** Produce a clear go/no-go decision.

**Decision rules:**
- **Keep for further refinement** if range p95/p99 improves materially without unacceptable txn regressions.
- **Discard** if range improvement is marginal or comes with meaningful mixed-workload regressions.

**Output should explicitly state:**
- whether the one-query joined approach beats the current two-step path
- whether the gain, if any, is worth the extra SQL/query complexity

---

## Verification checklist

- [ ] dominant request-shape gate documented and enforced
- [ ] joined latest-event SQL builder added separately from current path
- [ ] joined path returns full event rows directly
- [ ] event cache / batch fetch path bypassed only for the gated experiment
- [ ] focused tests pass
- [ ] one full benchmark run completed
- [ ] result compared honestly against current setup
- [ ] experiment can be discarded cleanly if it loses
