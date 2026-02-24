# Data Flow

This document describes how data flows through Dovetail for different operations.

## Write Path (Put/Delete/Txn)

Write operations go through the Command Queue for batching before being committed to PostgreSQL.

```
┌──────────────────────────────────────────────────────────────────────────┐
│                            CLIENT REQUEST                                 │
│                     (Put, Delete, or Txn)                                │
└────────────────────────────────┬─────────────────────────────────────────┘
                                 │
                                 ▼
┌──────────────────────────────────────────────────────────────────────────┐
│                            gRPC SERVER                                    │
│                                                                          │
│  • Validate request parameters                                           │
│  • Check lease validity (for Put with lease)                             │
│  • Create QueuedCommand                                                  │
└────────────────────────────────┬─────────────────────────────────────────┘
                                 │
                                 ▼
┌──────────────────────────────────────────────────────────────────────────┐
│                          COMMAND QUEUE                                    │
│                                                                          │
│  1. Route to Executor (hash of first key → executor)                     │
│  2. Add to batch group                                                   │
│  3. Wait for batch (max 1000 commands or 10ms timeout)                   │
│                                                                          │
│  ┌─────────────────────────────────────────────────────────────────┐    │
│  │                     BATCH GROUP                                  │    │
│  │  ┌─────────┐  ┌─────────┐  ┌─────────┐      ┌─────────┐        │    │
│  │  │ Cmd 1   │  │ Cmd 2   │  │ Cmd 3   │ .... │ Cmd N   │        │    │
│  │  │ key: a  │  │ key: b  │  │ key: c  │      │ key: z  │        │    │
│  │  └─────────┘  └─────────┘  └─────────┘      └─────────┘        │    │
│  └─────────────────────────────────────────────────────────────────┘    │
└────────────────────────────────┬─────────────────────────────────────────┘
                                 │
                                 ▼
┌──────────────────────────────────────────────────────────────────────────┐
│                          PREFETCH PHASE                                   │
│                                                                          │
│  1. Collect all keys from batch                                          │
│  2. Query kv_latest for all keys (single BatchGet)                       │
│  3. Get event_ids for existing keys                                      │
│  4. Check bitcache for event data                                        │
│  5. Fetch missing events from kv_events                                  │
│  6. Build prefetched data map                                            │
│                                                                          │
│  Result: PrefetchedData for each key                                     │
│  ┌──────────────────────────────────────────────────────────────────┐   │
│  │  key → { Version, CreateRevision, ModRevision, Lease, EventKey } │   │
│  └──────────────────────────────────────────────────────────────────┘   │
└────────────────────────────────┬─────────────────────────────────────────┘
                                 │
                                 ▼
┌──────────────────────────────────────────────────────────────────────────┐
│                        REVISION ALLOCATION                                │
│                                                                          │
│  1. Request revisions from RevisionSequencer                             │
│  2. Lock-free CAS from current block (fast path)                         │
│     - If block exhausted: swap to prefetched block                       │
│     - Background fetcher: SELECT nextval('revision_seq') for new blocks  │
│  3. Create in-memory Range record (status='allocated')                   │
│                                                                          │
│  Result: []int64 revisions, *Range for commit/abandon tracking           │
└────────────────────────────────┬─────────────────────────────────────────┘
                                 │
                                 ▼
┌──────────────────────────────────────────────────────────────────────────┐
│                      BEGIN TRANSACTION                                    │
│                   (REPEATABLE READ isolation)                            │
│                                                                          │
│  For each command in batch:                                              │
│  ┌────────────────────────────────────────────────────────────────┐     │
│  │  1. Calculate Version (prefetched + 1 or 1 for new key)        │     │
│  │  2. Set CreateRevision (prefetched or current revision)        │     │
│  │  3. Set ModRevision = current revision                         │     │
│  │  4. INSERT into kv_events                                       │     │
│  │  5. UPSERT into kv_latest                                       │     │
│  │  6. Update kv_key_leases if lease specified                     │     │
│  │  7. Queue watch index writes (deferred)                         │     │
│  └────────────────────────────────────────────────────────────────┘     │
│                                                                          │
│  COMMIT                                                                   │
└────────────────────────────────┬─────────────────────────────────────────┘
                                 │
                                 ▼
┌──────────────────────────────────────────────────────────────────────────┐
│                        POST-COMMIT ACTIONS                                │
│                                                                          │
│  1. Update Store.maxCommittedRevision                                    │
│  2. Cache event entries in bitcache (async)                              │
│  3. Commit revision range to RevisionSequencer (lock-free status update) │
│  4. Notify Broadcaster (triggers watch delivery)                         │
│  5. Queue watch index writes for async processing                        │
└────────────────────────────────┬─────────────────────────────────────────┘
                                 │
                                 ▼
┌──────────────────────────────────────────────────────────────────────────┐
│                         CLIENT RESPONSE                                   │
│                                                                          │
│  ResponseHeader { Revision, ClusterId, MemberId, RaftTerm }              │
└──────────────────────────────────────────────────────────────────────────┘
```

### Key Optimizations

| Optimization | Description |
|--------------|-------------|
| **Batch Prefetch** | Single query fetches metadata for all keys in batch |
| **Bitcache Lookup** | Checks disk cache before querying kv_events |
| **Deferred Watch Writes** | Watch index updates queued for background processing |
| **Overlapping Batch Detection** | Batches with overlapping keys wait for prior batches |

## Read Path (Range)

Read operations use snapshots for consistent isolation.

```
┌──────────────────────────────────────────────────────────────────────────┐
│                            CLIENT REQUEST                                 │
│              Range(key, rangeEnd, revision, limit, ...)                  │
└────────────────────────────────┬─────────────────────────────────────────┘
                                 │
                                 ▼
┌──────────────────────────────────────────────────────────────────────────┐
│                            gRPC SERVER                                    │
│                                                                          │
│  1. Validate request parameters                                          │
│  2. Check revision vs CompactedRevision                                  │
│     → If revision < compacted: return ErrCompacted                       │
│  3. Get SafeRevision from Store                                          │
└────────────────────────────────┬─────────────────────────────────────────┘
                                 │
                                 ▼
┌──────────────────────────────────────────────────────────────────────────┐
│                          CREATE SNAPSHOT                                  │
│                                                                          │
│  • Begin transaction with REPEATABLE READ isolation                      │
│  • Snapshot sees consistent state at transaction start                   │
└────────────────────────────────┬─────────────────────────────────────────┘
                                 │
                                 ▼
┌──────────────────────────────────────────────────────────────────────────┐
│                         EXECUTE QUERY                                     │
│                                                                          │
│  Query Type Selection:                                                   │
│  ┌─────────────────────────────────────────────────────────────────┐    │
│  │  key == rangeEnd     →  Point lookup (WHERE key = ?)            │    │
│  │  rangeEnd = key+"\0" →  Prefix scan (WHERE key LIKE ? || '%')   │    │
│  │  otherwise           →  Range scan (WHERE key >= ? AND key < ?) │    │
│  └─────────────────────────────────────────────────────────────────┘    │
│                                                                          │
│  Historical Query (revision specified):                                  │
│  ┌─────────────────────────────────────────────────────────────────┐    │
│  │  SELECT FROM kv_events WHERE revision <= ? AND ...              │    │
│  │  GROUP BY key HAVING max(revision)                              │    │
│  └─────────────────────────────────────────────────────────────────┘    │
│                                                                          │
│  Current Query (no revision):                                            │
│  ┌─────────────────────────────────────────────────────────────────┐    │
│  │  SELECT FROM kv_latest JOIN kv_events ...                       │    │
│  └─────────────────────────────────────────────────────────────────┘    │
└────────────────────────────────┬─────────────────────────────────────────┘
                                 │
                                 ▼
┌──────────────────────────────────────────────────────────────────────────┐
│                          FILTER RESULTS                                   │
│                                                                          │
│  Apply filters:                                                          │
│  • ModRevision range (min_mod_revision, max_mod_revision)                │
│  • CreateRevision range (min_create_revision, max_create_revision)       │
│  • Lease expiration (exclude keys with expired leases)                   │
│  • Event type (exclude DELETEs for current state queries)                │
│                                                                          │
│  Apply sorting (if specified):                                           │
│  • KEY (default), VERSION, CREATE, MOD, VALUE                            │
│                                                                          │
│  Apply limit (if specified)                                              │
└────────────────────────────────┬─────────────────────────────────────────┘
                                 │
                                 ▼
┌──────────────────────────────────────────────────────────────────────────┐
│                         CLIENT RESPONSE                                   │
│                                                                          │
│  RangeResponse {                                                         │
│    Header: { Revision },                                                 │
│    Kvs: [ { Key, Value, CreateRevision, ModRevision, Version } ],        │
│    More: bool,                                                           │
│    Count: int64                                                          │
│  }                                                                        │
└──────────────────────────────────────────────────────────────────────────┘
```

### Lease Filtering

Keys with expired leases are automatically filtered from results:

```
For each key in results:
  if key.Lease != 0:
    lookup lease in kv_leases
    if lease.expires_at < now():
      exclude key from results
```

## Watch Path

Watches receive real-time event notifications through the Broadcaster.

```
┌──────────────────────────────────────────────────────────────────────────┐
│                          CLIENT WATCH REQUEST                             │
│              Watch(key, rangeEnd, startRev, prevKv, ...)                 │
└────────────────────────────────┬─────────────────────────────────────────┘
                                 │
                                 ▼
┌──────────────────────────────────────────────────────────────────────────┐
│                          BROADCASTER                                      │
│                                                                          │
│  1. Create WatcherInfo with filter                                       │
│  2. Register watcher in watchers map                                     │
│  3. Ensure pattern worker exists for this pattern                        │
└────────────────────────────────┬─────────────────────────────────────────┘
                                 │
           ┌─────────────────────┴─────────────────────┐
           │                                           │
           ▼                                           ▼
┌──────────────────────────┐              ┌───────────────────────────────┐
│   HISTORICAL REPLAY      │              │      PATTERN WORKER           │
│   (if startRev > 0)      │              │      (real-time events)       │
│                          │              │                               │
│  1. Set cutoffRev        │              │  Loop every 100ms:            │
│  2. Scan kv_events from  │              │  1. Get snapshot (1s timeout) │
│     startRev             │              │  2. Get SafeRevision          │
│  3. Filter matching      │              │  3. Scan watch index          │
│     events               │              │  4. Filter events <= safeRev  │
│  4. Send in revision     │              │  5. Deliver to matching       │
│     order                │              │     watchers                  │
│  5. Mark historical      │              │  6. Advance lastCompleteRev   │
│     complete             │              │                               │
└────────────┬─────────────┘              └───────────────┬───────────────┘
             │                                            │
             │  Events <= cutoffRev                       │ Events > cutoffRev
             │                                            │
             └─────────────────────┬──────────────────────┘
                                   │
                                   ▼
┌──────────────────────────────────────────────────────────────────────────┐
│                         EVENT DELIVERY                                    │
│                                                                          │
│  For each event:                                                         │
│  1. Check filter (NOPUT, NODELETE)                                       │
│  2. Fetch previous value if prevKv=true                                  │
│  3. Send to watcher channel (non-blocking)                               │
│  4. Update lastDeliveredRevision                                         │
│                                                                          │
│  If channel full:                                                        │
│  → Unregister slow watcher                                               │
└────────────────────────────────┬─────────────────────────────────────────┘
                                 │
                                 ▼
┌──────────────────────────────────────────────────────────────────────────┐
│                          CLIENT STREAM                                    │
│                                                                          │
│  WatchResponse {                                                         │
│    Header: { Revision },                                                 │
│    Events: [ { Type, Kv, PrevKv } ],                                     │
│    Created: bool,                                                        │
│    CompactRevision: int64                                                │
│  }                                                                        │
└──────────────────────────────────────────────────────────────────────────┘
```

### Historical/Real-time Handoff

The cutoff mechanism ensures no duplicate or missed events:

```
Timeline:
─────────────────────────────────────────────────────────────────────►
     startRev                      cutoffRev                    now
         │                             │                          │
         │◄────── Historical ─────────►│◄───── Pattern Worker ───►│
         │                             │                          │
         │  Events scanned from        │  Events from watch       │
         │  kv_events table            │  index scan              │
```

1. When historical replay starts, `cutoffRev` is set to current SafeRevision
2. Historical sends events with revision ≤ cutoffRev
3. Pattern worker only delivers events with revision > cutoffRev
4. After historical completes, pattern worker handles all future events

### Pattern Worker Types

| Type | Pattern | Example |
|------|---------|---------|
| **Exact** | Single key | `/foo/bar` |
| **Prefix** | Keys with prefix | `/foo/` (matches `/foo/bar`, `/foo/baz`) |
| **Range** | Key range | `[/foo/a, /foo/z)` |

## Transaction Flow

Transactions combine multiple operations atomically with compare-and-swap semantics.

```
┌──────────────────────────────────────────────────────────────────────────┐
│                         CLIENT TXN REQUEST                                │
│                                                                          │
│  Txn {                                                                   │
│    Compare: [ { Key, Target, Result, Value/Version/... } ],              │
│    Success: [ RequestOp... ],                                            │
│    Failure: [ RequestOp... ]                                             │
│  }                                                                        │
└────────────────────────────────┬─────────────────────────────────────────┘
                                 │
                                 ▼
┌──────────────────────────────────────────────────────────────────────────┐
│                        COMPARE EVALUATION                                 │
│                                                                          │
│  For each Compare:                                                       │
│  1. Read current key state                                               │
│  2. Evaluate condition:                                                  │
│                                                                          │
│     Target      │ Compares                                               │
│     ────────────┼──────────────────────────────                          │
│     VERSION     │ key.Version vs compare.Version                         │
│     CREATE      │ key.CreateRevision vs compare.CreateRevision           │
│     MOD         │ key.ModRevision vs compare.ModRevision                 │
│     VALUE       │ key.Value vs compare.Value                             │
│     LEASE       │ key.Lease vs compare.Lease                             │
│                                                                          │
│  3. Check result (EQUAL, GREATER, LESS, NOT_EQUAL)                       │
│                                                                          │
│  All comparisons must pass → execute Success ops                         │
│  Any comparison fails → execute Failure ops                              │
└────────────────────────────────┬─────────────────────────────────────────┘
                                 │
                                 ▼
┌──────────────────────────────────────────────────────────────────────────┐
│                        EXECUTE OPERATIONS                                 │
│                                                                          │
│  Operations executed in order within single transaction:                 │
│                                                                          │
│  • RequestOp_Range  → Read query                                         │
│  • RequestOp_Put    → Write key-value                                    │
│  • RequestOp_Delete → Delete key(s)                                      │
│  • RequestOp_Txn    → Nested transaction (recursive)                     │
│                                                                          │
│  All operations share same revision                                      │
└────────────────────────────────┬─────────────────────────────────────────┘
                                 │
                                 ▼
┌──────────────────────────────────────────────────────────────────────────┐
│                         CLIENT RESPONSE                                   │
│                                                                          │
│  TxnResponse {                                                           │
│    Header: { Revision },                                                 │
│    Succeeded: bool,                                                      │
│    Responses: [ ResponseOp... ]                                          │
│  }                                                                        │
└──────────────────────────────────────────────────────────────────────────┘
```

### Transaction Isolation

- All operations within a transaction see the same snapshot
- Writes are visible to subsequent reads in the same transaction
- Transaction commits atomically (all or nothing)

## Source Code References

| Flow | Source File |
|------|-------------|
| Write Path | `server/command.go`, `server/transaction.go` |
| Read Path | `server/server.go:Range()`, `server/snapshot.go` |
| Watch Path | `server/broadcaster.go` |
| Transaction | `server/server.go:Txn()`, `server/transaction.go` |
