# Option A: Single-hop latest reads via value-inclusive `kv_latest`

> **For Hermes:** Execute this plan task-by-task. Each task is designed to be independently testable and commitable.

**Goal:** Eliminate the two-stage metadata → event-fetch pipeline for latest reads by storing the current value directly in `kv_latest`, so the dominant Range/Get path becomes a single SQL query that returns complete serving data.

**Architecture:** Add a `value BYTEA` column to `kv_latest`. On every write (put/delete), the upsert already touches `kv_latest` — we add the value to that same upsert. On the read side, the range multiplexer's query returns full event-equivalent rows directly from `kv_latest`, bypassing `EventCache`, `EventFetchBatcher`, and the `GetEventsOrderedStateless` pipeline for the dominant latest path. Historical/revisioned reads continue using `kv_events`.

**Tech Stack:** Go, PostgreSQL 17, pgx/v5, Dovetail server/backend packages, labenv benchmark harness.

---

## Current state (for context)

### Schema
```sql
-- kv_latest (current)
CREATE TABLE kv_latest (
    key BYTEA PRIMARY KEY,
    event_id BIGINT NOT NULL,
    revision BIGINT NOT NULL,
    mod_revision BIGINT,
    create_revision BIGINT,
    lease_id BIGINT DEFAULT 0,
    version BIGINT,
    event_type SMALLINT DEFAULT 0,
    prev_event_id BIGINT DEFAULT 0
) WITH (fillfactor = 70);

-- kv_events (history, append-only)
CREATE TABLE kv_events (
    event_id BIGINT GENERATED ALWAYS AS IDENTITY,
    revision BIGINT NOT NULL,
    key BYTEA NOT NULL,
    value BYTEA,
    event_type SMALLINT NOT NULL,
    lease_id BIGINT,
    create_revision BIGINT NOT NULL DEFAULT 0,
    mod_revision BIGINT NOT NULL DEFAULT 0,
    version BIGINT NOT NULL DEFAULT 1,
    prev_event_id BIGINT NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (revision, event_id)
);
```

### Current latest-read flow
1. Range multiplexer queries `kv_latest` → returns `[]LatestEntry{Key, EventID, Revision}`
2. `GetEventsOrderedStateless` fetches full events:
   - check EventCache (memcache + pebble)
   - on miss → EventFetchBatcher → SQL batch from `kv_events`
3. Build response from fetched events

### Problem (proven by benchmarks)
- ~30–70% cache miss rate for range reads (cold old events)
- event-fetch batcher adds ~36–112ms per miss batch
- this is the dominant range-path latency contributor
- all attempted optimizations of this pipeline failed to beat it

---

## Success criteria

- [ ] Latest range/get reads no longer touch `kv_events` or `EventCache`
- [ ] Benchmark shows improved range p50/p95/p99 latency
- [ ] No regression in txn write throughput beyond write-amplification cost
- [ ] etcd API contract preserved (linearizable reads, correct revision semantics)
- [ ] Historical/revisioned reads still work via `kv_events`
- [ ] Watch path still functions correctly
- [ ] All existing tests pass

---

## Task 1: Add `value` column to `kv_latest` schema

**Objective:** Extend the `kv_latest` table to store the current value directly.

**Files:**
- Modify: `backend/postgres/schema.go` (line ~358, after existing ALTER TABLE migrations)

**Step 1: Add migration DDL**

Add after existing `ALTER TABLE kv_latest ADD COLUMN` statements:

```go
_, _ = pool.Exec(ddlCtx, `ALTER TABLE kv_latest ADD COLUMN IF NOT EXISTS value BYTEA`)
```

**Step 2: Run focused tests**

```bash
go test ./backend/postgres -count=1
```
Expected: PASS (migration is additive, nullable column, no breakage)

**Step 3: Commit**

```bash
git add backend/postgres/schema.go
git commit -m "schema: add value column to kv_latest for single-hop reads"
```

---

## Task 2: Include value in all `kv_latest` upsert paths

**Objective:** Every write that upserts `kv_latest` now also stores the current value.

**Files:**
- Modify: `backend/postgres/pipelined_txn.go` (lines ~326, ~373, ~826)
- Modify: `backend/postgres/transaction.go` (lines ~595, ~642, ~709)

**Step 1: Update each INSERT/UPSERT to include value**

For each `INSERT INTO kv_latest (key, event_id, revision, ...)` statement:
- Add `value` to the column list
- Add the value parameter to the VALUES clause
- Add `value = EXCLUDED.value` to the ON CONFLICT DO UPDATE SET clause

Example transformation (pipelined_txn.go Put path):
```sql
INSERT INTO kv_latest (key, event_id, revision, mod_revision, create_revision, lease_id, version, event_type, prev_event_id, value)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 0, $9)
ON CONFLICT (key)
DO UPDATE SET event_id = EXCLUDED.event_id, revision = EXCLUDED.revision,
              mod_revision = EXCLUDED.mod_revision, create_revision = EXCLUDED.create_revision,
              lease_id = EXCLUDED.lease_id, version = EXCLUDED.version, event_type = EXCLUDED.event_type,
              prev_event_id = kv_latest.event_id, value = EXCLUDED.value
```

For delete paths: set `value = NULL` (tombstone has no value).

**Step 2: Verify the value parameter is available at each call site**

At each upsert call site, the value bytes should already be in scope from the event being written. Thread it through if not.

**Step 3: Run focused tests**

```bash
go test ./backend/postgres -count=1
go test ./server -short -count=1
```
Expected: PASS

**Step 4: Commit**

```bash
git add backend/postgres/pipelined_txn.go backend/postgres/transaction.go
git commit -m "write: include value in kv_latest upserts"
```

---

## Task 3: Add a direct latest-read query that returns full serving data from `kv_latest`

**Objective:** Create a new query builder that selects all fields needed for a complete Range response directly from `kv_latest`, without joining `kv_events`.

**Files:**
- Modify: `backend/postgres/range_multiplexer.go`

**Step 1: Add a new response type for direct latest reads**

```go
// DirectLatestRow contains all fields needed to serve a latest Range response
// directly from kv_latest without fetching from kv_events.
type DirectLatestRow struct {
    Key            []byte
    Value          []byte
    EventID        int64
    Revision       int64
    ModRevision    int64
    CreateRevision int64
    LeaseID        int64
    Version        int64
    EventType      int16
}
```

**Step 2: Add a query builder for direct latest reads**

```go
func buildDirectLatestQuery(req *RangeRequest) (string, []interface{}) {
    args := []interface{}{req.StartKey}
    argNum := 2
    whereClause := "key >= $1 AND event_type = 0"
    if len(req.EndKey) > 0 {
        whereClause += fmt.Sprintf(" AND key < $%d", argNum)
        args = append(args, req.EndKey)
        argNum++
    }
    limitClause := ""
    if req.Limit > 0 {
        limitClause = fmt.Sprintf(" LIMIT $%d", argNum)
        args = append(args, req.Limit+1)
    }
    query := fmt.Sprintf(`
        SELECT key, value, event_id, revision, mod_revision, create_revision,
               COALESCE(lease_id, 0), COALESCE(version, 1), event_type
        FROM kv_latest
        WHERE %s
        ORDER BY key%s
    `, whereClause, limitClause)
    return query, args
}
```

**Step 3: Add a scan function**

```go
func scanDirectLatestRows(rows pgx.Rows) ([]DirectLatestRow, error) {
    result := make([]DirectLatestRow, 0, initialLatestEntryCapacity)
    for rows.Next() {
        var row DirectLatestRow
        if err := rows.Scan(
            &row.Key, &row.Value, &row.EventID, &row.Revision,
            &row.ModRevision, &row.CreateRevision, &row.LeaseID,
            &row.Version, &row.EventType,
        ); err != nil {
            return nil, err
        }
        result = append(result, row)
    }
    if err := rows.Err(); err != nil {
        return nil, err
    }
    return result, nil
}
```

**Step 4: Run focused tests**

```bash
go test ./backend/postgres -count=1
```
Expected: PASS

**Step 5: Commit**

```bash
git add backend/postgres/range_multiplexer.go
git commit -m "read: add direct latest query returning full data from kv_latest"
```

---

## Task 4: Integrate direct latest path into the range multiplexer batch execution

**Objective:** For eligible requests (default latest-range shape), use `buildDirectLatestQuery` in the batch and scan with `scanDirectLatestRows`, returning `DirectLatestRow` results.

**Files:**
- Modify: `backend/postgres/range_multiplexer.go` (executeBatch, RangeResponse)

**Step 1: Extend RangeResponse to carry direct latest rows**

```go
type RangeResponse struct {
    Entries    []LatestEntry
    DirectRows []DirectLatestRow  // populated when direct-latest path is used
    Count      int64
    HasMore    bool
    Error      error
}
```

**Step 2: Add eligibility check**

```go
func isDirectLatestEligible(req *RangeRequest) bool {
    return !req.CountOnly &&
        req.MinModRevision == 0 &&
        req.MaxModRevision == 0 &&
        req.MinCreateRevision == 0 &&
        req.MaxCreateRevision == 0 &&
        req.SortTarget == backend.SortByKey &&
        req.SortOrder == backend.SortAscend
}
```

**Step 3: In executeBatch, use direct query for eligible requests**

In the batch-building loop:
```go
if isDirectLatestEligible(req) {
    query, args := buildDirectLatestQuery(req)
    batch.Queue(query, args...)
    directFlags[i] = true
} else if req.CountOnly {
    // existing count path
} else {
    // existing metadata-only path
}
```

In the result-distribution loop, when `directFlags[i]` is true:
```go
rows, err := results.Query()
// ... error handling ...
directRows, err := scanDirectLatestRows(rows)
rows.Close()
// ... hasMore / count logic ...
req.ResultCh <- RangeResponse{DirectRows: directRows, Count: totalCount, HasMore: hasMore, Error: err}
```

**Step 4: Run focused tests**

```bash
go test ./backend/postgres -count=1
go test ./server -short -count=1
```
Expected: PASS

**Step 5: Commit**

```bash
git add backend/postgres/range_multiplexer.go
git commit -m "read: use direct latest query in range multiplexer for eligible requests"
```

---

## Task 5: Thread direct latest results through the server read path

**Objective:** When the range multiplexer returns `DirectLatestRow` results, build the gRPC response directly from them — bypassing `EventCache`, `EventFetchBatcher`, and `GetEventsOrderedStateless`.

**Files:**
- Modify: `server/range_query.go`
- Modify: `server/store.go` (add `RangeLatestDirect` method)
- Modify: `server/read_batcher.go` (handle DirectRows in Submit response)

**Step 1: Add Store.RangeLatestDirect method**

This method calls through the ReadBatcher/multiplexer and checks whether the response contains `DirectRows`. If so, it returns them directly.

```go
func (s *Store) RangeLatestDirect(ctx context.Context, opts *backend.RangeQueryOptions) ([]postgres.DirectLatestRow, int64, bool, error) {
    // Submit via ReadBatcher as before, but the multiplexer will return DirectRows
    // for eligible requests
    ...
}
```

**Step 2: In range_query.go, prefer direct path**

Before the current `GetEventsOrderedStateless` call:

```go
directRows, count, hasMore, err := store.RangeLatestDirect(ctx, opts)
if err != nil {
    return nil, err
}
if directRows != nil {
    // Build response directly from DirectLatestRow
    resp.Count = count
    resp.More = hasMore
    kvs := make([]*mvccpb.KeyValue, 0, len(directRows))
    for _, row := range directRows {
        if !s.isFollower() && responseRevision > 0 && row.ModRevision > responseRevision {
            // Historical fallback for concurrent writes beyond SafeRevision
            fallback, fbErr := store.GetEventAtRevisionStateless(ctx, row.Key, responseRevision)
            if fbErr != nil {
                return nil, fbErr
            }
            if fallback == nil || fallback.EventType == backend.EventTypeDelete {
                continue
            }
            // Use fallback event data
            kvs = append(kvs, &mvccpb.KeyValue{
                Key: fallback.Key, Value: fallback.Value,
                CreateRevision: fallback.CreateRevision, ModRevision: fallback.ModRevision,
                Version: fallback.Version, Lease: fallback.LeaseID,
            })
            continue
        }
        kv := &mvccpb.KeyValue{
            Key:            row.Key,
            Value:          row.Value,
            CreateRevision: row.CreateRevision,
            ModRevision:    row.ModRevision,
            Version:        row.Version,
            Lease:          row.LeaseID,
        }
        if request.KeysOnly {
            kv.Value = nil
        }
        kvs = append(kvs, kv)
    }
    resp.Kvs = kvs
    return resp, nil
}

// Fall through to existing metadata + event-fetch path for non-eligible requests
```

**Step 3: Run focused tests**

```bash
go test ./server -short -count=1
go test ./server -run 'Range' -count=1
```
Expected: PASS

**Step 4: Commit**

```bash
git add server/range_query.go server/store.go server/read_batcher.go
git commit -m "read: serve latest range directly from kv_latest, bypass event cache/batcher"
```

---

## Task 6: Handle ReadBatcher/Submit response shape for direct rows

**Objective:** The ReadBatcher Submit method currently returns `([]LatestEntry, count, hasMore, error)`. It needs to also be able to return `DirectLatestRow` results from the multiplexer.

**Files:**
- Modify: `server/read_batcher.go`

**Step 1: Extend the internal response channel / return type**

Option A: return both in a composite struct:
```go
type ReadBatcherResult struct {
    Entries    []backend.LatestEntry
    DirectRows []postgres.DirectLatestRow
    Count      int64
    HasMore    bool
}
```

Option B: have two Submit methods — one for legacy, one for direct. Whichever is cleaner.

The key requirement is that when the multiplexer returns `RangeResponse.DirectRows != nil`, the ReadBatcher propagates that to the caller without losing the data.

**Step 2: Run focused tests**

```bash
go test ./server -short -count=1
```
Expected: PASS

**Step 3: Commit**

```bash
git add server/read_batcher.go
git commit -m "read: propagate direct latest rows through ReadBatcher"
```

---

## Task 7: Backfill existing `kv_latest` rows with value from `kv_events`

**Objective:** For existing data that was written before the `value` column existed, backfill from `kv_events` at schema migration time.

**Files:**
- Modify: `backend/postgres/schema.go`

**Step 1: Add backfill query after the ADD COLUMN migration**

```go
_, _ = pool.Exec(ddlCtx, `
    UPDATE kv_latest l
    SET value = e.value
    FROM kv_events e
    WHERE l.event_id = e.event_id
      AND l.value IS NULL
`)
```

This is safe because:
- it only touches rows where value is NULL (not yet backfilled)
- it uses the event_id FK to find the correct current value
- it runs once at startup as a migration

**Step 2: Run focused tests**

```bash
go test ./backend/postgres -count=1
```
Expected: PASS

**Step 3: Commit**

```bash
git add backend/postgres/schema.go
git commit -m "schema: backfill kv_latest.value from kv_events for existing data"
```

---

## Task 8: Run focused validation

**Objective:** Verify complete system correctness with the new path active.

**Files:** No new files

**Step 1: Run full server tests**

```bash
go test ./server -count=1
go test ./backend/postgres -count=1
go test ./... -short -count=1
```
Expected: all PASS

**Step 2: Run etcdbench smoke test (short)**

```bash
MODE=load QPS=5000 WATCHES=100 CONCURRENCY=100 CLIENTS=5 KEYS=10000 VALUE_SIZE=256 DURATION_SECS=10 WARMUP_SECS=0 ./run-bench.sh --repo <REPO> --deploy --label direct-latest-smoke
```
Expected: completes with 0 errors

---

## Task 9: Run full benchmark comparison

**Objective:** Produce valid A/B data comparing the direct-latest path against main.

**Step 1: Run full benchmark**

```bash
./run-bench.sh --repo <REPO> --deploy --label direct-latest-full
```

**Step 2: Run load benchmark at multiple QPS levels**

```bash
MODE=load QPS=8000 WATCHES=100 ...  --label direct-latest-load-8k
MODE=load QPS=12000 WATCHES=100 ... --label direct-latest-load-12k
MODE=load QPS=16000 WATCHES=100 ... --label direct-latest-load-16k
```

**Step 3: Compare against main baselines**

Compare:
- range throughput / p50 / p95 / p99
- txn throughput / p95 / p99 (regression check for write amplification)
- delete latency
- errors

---

## Task 10: Decide and clean up

**Objective:** Based on benchmark data, decide keep/discard/refine.

**Decision rules:**
- **Keep** if range p95/p99 improves materially without unacceptable txn regression
- **Refine** if range improves but txn regresses more than ~5%: consider TOAST threshold tuning, `kv_latest` fillfactor adjustment, or value-size gating
- **Discard** if no meaningful improvement or txn regression is too large

**If keeping:**
- Remove dead code paths (event cache / event batcher usage from latest path)
- Clean up `RangeResponse` / `ReadBatcherResult` to remove dual-path complexity
- Update documentation / comments

---

## Risks and mitigations

### Risk: Large values bloat `kv_latest` table/index

**Mitigation:**
- PostgreSQL TOAST will automatically compress/out-of-line values > ~2KB
- `kv_latest` PK index only stores key (BYTEA), not the value column
- fillfactor is already set to 70 for HOT updates
- monitor table size in benchmarks

### Risk: Write amplification increases write latency

**Mitigation:**
- the upsert already touches `kv_latest` on every write
- adding one more column to the same upsert is minimal extra I/O
- TOAST handles large values efficiently
- benchmark txn throughput explicitly to verify

### Risk: Historical fallback path breaks

**Mitigation:**
- keep existing `kv_events` + event cache path intact
- direct latest path falls through to event-fetch path if not eligible
- `ModRevision > responseRevision` check still triggers historical fallback

### Risk: Watch path affected

**Mitigation:**
- watches are fed from the event stream / `kv_events`, not from `kv_latest`
- this change does not affect watch mechanics
- verify with existing watch tests

---

## Expected outcome

If this works:
- range reads become a single SQL query on `kv_latest` with no second hop
- event cache / event batcher become irrelevant for the dominant latest path
- range p95/p99 should improve dramatically (eliminating the ~36–112ms event-fetch miss cost)
- write path adds minimal overhead (one extra column in existing upsert)
- architecture becomes much simpler for the dominant serving path
