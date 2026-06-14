---
title: Data Model
sidebar_position: 8
---

# PostgreSQL Data Model

Dovetail translates etcd's key-value semantics into a small set of PostgreSQL tables. This page describes the storage model at a high level — how events are recorded, how the latest state is tracked, how background row-level compaction reclaims storage, and how performance optimizations reduce the cost of PostgreSQL operations.

## Event Log

The core of Dovetail's storage is an append-only event log table called `kv_events`. Every write operation — whether a Put or a Delete — is recorded as a new row in this table. Each event captures the key, value, revision, event type, and metadata like the create revision, modification revision, and key version counter.

This design mirrors etcd's multi-version concurrency model. Reads at a specific revision can be answered by scanning the event log, and watchers can stream changes by tailing it. The event log is the source of truth for all key-value data.

## Latest-Value Index

Range queries that read the current state of keys would be expensive if they had to scan the entire event log. Dovetail maintains a separate `kv_latest` table that acts as an index pointing to the most recent event for each key.

`kv_latest` has one row per key, storing the key and a pointer to its latest event in `kv_events`. When a new event is written, `kv_latest` is updated atomically in the same transaction using an upsert — inserting a new row if the key is new, or updating the pointer if the key already exists. This is done within a single SQL CTE (Common Table Expression) so the event insert and index update happen in one statement.

For point lookups, Dovetail joins `kv_latest` with `kv_events` to fetch the full event in a single query. For range scans, it queries `kv_latest` first to collect matching key pointers, then batch-fetches the full events from `kv_events` by their IDs.

## Local Value Cache

Since events in `kv_events` are immutable once written, their values never change. Dovetail takes advantage of this by maintaining a local value cache on each instance. When a range query runs, `kv_latest` returns event IDs for the matching keys — these are small, fast lookups. The actual event data (including the value payload, which is typically much larger) is then loaded from the local cache. On a cache miss, Dovetail falls back to PostgreSQL and caches the result for future reads.

This avoids transferring large values over the network from PostgreSQL on every read. Since values can be significantly larger than the keys and metadata that `kv_latest` stores, the cache saves substantial disk I/O and network bandwidth.

The cache has two tiers: an in-memory layer for hot data, and an optional on-disk layer for larger working sets that can be enabled with `--cache-enabled` and tuned via the `--cache-disk-*` flags (see [Configuration Reference](../admin-guide/configuration.md)). New events are written into the cache at commit time, so subsequent reads for recently written data are served locally without a database round-trip. The cache is keyed by event ID, which is safe because events are append-only — an event ID always maps to the same data.

## Compaction

The `kv_events` table is a regular (non-partitioned) table. Dovetail uses background row-level DELETE compaction to remove superseded events and reclaim storage.

A background worker runs every few seconds to advance the compaction point and delete old rows in three phases: (1) delete tombstones from `kv_latest`, (2) delete old events from `kv_events` using a NOT EXISTS anti-join against `kv_latest`, and (3) delete old watch index entries. Rows are deleted in configurable batches to limit lock contention and WAL pressure.

Autovacuum is tuned aggressively on `kv_events`, `kv_latest`, and `kv_watch_index` to reclaim space promptly after compaction deletes. A `kv_compaction` table (single row) tracks the current compaction watermark.

## Leases

Leases are stored in two tables. The `kv_leases` table tracks each lease's ID, TTL, and expiration timestamp. A separate `kv_key_leases` table maps keys to their associated leases.

When a lease is renewed via KeepAlive, the expiration timestamp is updated using the database server's clock (`now() + ttl`) to avoid clock skew between application instances. A background worker checks for expired leases every second — when a lease expires, all its associated keys are deleted by inserting Delete events into the event log, and the lease is removed.

At startup, all active leases are loaded into an in-memory map for fast expiration checks during reads, avoiding a database round-trip for every range query that encounters a leased key.

## Watch Index

Watches need to efficiently deliver events to clients that are observing specific keys or key prefixes. Rather than scanning the full event log for every watcher, Dovetail maintains a denormalized `kv_watch_index` table that pre-indexes events by watch pattern at write time.

When a key is written, Dovetail checks which active watch patterns match that key — exact key matches, prefix matches, or range matches. For each matching pattern, it writes a copy of the event data into the watch index, tagged with the pattern type and pattern key. This happens atomically in the same transaction as the event insert, so the watch index is always consistent with the event log.

Watchers poll the watch index by their pattern, scanning forward from their last-delivered revision. Because the index is pre-filtered by pattern, each watcher only reads the events it cares about rather than scanning all events and filtering client-side.

When multiple Dovetail instances serve the same namespace, watch patterns are shared across instances through a `kv_watch_registry` table. Each instance periodically heartbeats its active patterns and discovers patterns registered by other instances, ensuring that all instances write watch index entries for all active watchers regardless of which instance the watcher is connected to.

The watch index is cleaned up during compaction — when old events are deleted from `kv_events`, the corresponding watch index entries for those revisions are also deleted.

## Revision Allocation

Every write in Dovetail is assigned a monotonically increasing revision number. Since multiple Dovetail instances can serve the same namespace concurrently, revision allocation must be coordinated.

Dovetail uses a PostgreSQL sequence with block allocation. A single elected leader instance claims a block of revision numbers from the sequence in a single `nextval()` call, then allocates individual revisions from that block using a local atomic counter — no database call and no locking for each individual revision. A background goroutine monitors the remaining capacity and claims the next block before the current one is exhausted.

Only one instance handles revision allocation at a time. If the leader dies, a new leader is elected and acquires its own block from the sequence. The remainder of the previous leader's unused block is discarded — those revision numbers are simply never used, leaving a harmless gap in the revision history.

### Visibility Watermark

Because revisions are allocated ahead of time and committed asynchronously, a given revision may be allocated before an earlier revision has finished committing. Dovetail tracks a visibility watermark — the highest revision where all prior revisions are known to be committed. Watchers only see events up to the watermark, ensuring they observe a consistent, gap-free stream of changes. The watermark is advanced in-memory using a min-heap and periodically synced to a `revision_watermark` table in PostgreSQL.

## Performance Optimizations

:::tip Tuning these knobs
The defaults below work well for most workloads. For sizing guidance, PgBouncer formulas, and the full set of tunable flags, see the [PostgreSQL Backend Guide](../admin-guide/postgresql.md) and the [Configuration Reference](../admin-guide/configuration.md).
:::

### Write Batching

Client write requests (Put, Delete, Txn) are not executed one at a time. Instead, they are routed to a pool of write executors (default: 4) based on a hash of the key. Each executor accumulates incoming requests into batches — up to 1,000 commands or 10ms of wait time, whichever comes first — and then executes the entire batch in a single PostgreSQL transaction.

Before executing a batch, all keys in the batch are prefetched in a single query to populate the cache. This eliminates per-command database lookups during execution.

### Read Multiplexing

Range queries are batched in a similar way. A pool of read workers (default: 4) collects incoming range requests and combines them into a single PostgreSQL batch call. Multiple client queries are answered from a single database round-trip.

For higher throughput, Dovetail can use a range query multiplexer where each worker holds a dedicated long-lived database connection. This eliminates per-query connection acquisition overhead and improves PostgreSQL statement cache hit rates.

### Pipelining

Dovetail uses PostgreSQL's pipeline/batch protocol to combine multiple SQL statements into a single network round-trip. A write transaction that inserts events, updates the latest-value index, manages lease mappings, and writes watch index entries is built as a single pipelined batch — including the `BEGIN` and `COMMIT` — and sent to PostgreSQL in one call. This reduces what would otherwise be many sequential round-trips to a single exchange.

The same technique applies to reads: multiple range queries from different clients are assembled into a single `pgx.Batch` and sent together.

### Connection Pools

Dovetail maintains separate connection pools for reads and writes so that read-heavy workloads don't starve writers and vice versa. Both pools use statement caching to avoid repeated query parsing on the PostgreSQL side.
