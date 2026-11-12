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

## Single-Hop Latest Reads

`kv_latest` stores the current value inline alongside its metadata (revision,
create/mod revision, version, lease, event type). This lets Dovetail serve the
dominant read paths — single-key `Get` and latest `Range`/`List` — from a single
index lookup on `kv_latest`, returning complete serving data in one query with no
second hop to `kv_events` and no application-side cache. PostgreSQL's own shared
buffers keep the hot working set in memory.

`kv_events` remains the append-only history and is consulted only for
historical/revisioned reads and for materializing a watch event's `PrevKv`
(the previous version of a key, looked up by `prev_event_id`).

## Compaction

On PostgreSQL, `kv_events` is hash-partitioned by `event_id` into 8 partitions, so concurrent inserts spread across separate files instead of queueing to extend one. Partitioning is not used for retention: every partition holds events of every age, so old events are removed by compaction, not by dropping partitions. A database created by an earlier release with 32 partitions keeps them. On CockroachDB, YugabyteDB and other PostgreSQL-compatible databases `kv_events` is an ordinary table.

On vanilla PostgreSQL 16 or later, a new database gets the range-partitioned layout instead. `kv_events` is partitioned by tier into `kv_events_live`, itself partitioned into leaves by revision range, created ahead of writes, and `kv_events_retained`, which holds the events compaction keeps when a whole leaf below the compaction point is retired and dropped. Its indexes are the primary key `(revision, event_id, tier)` and `(key, revision)`, with no index on `event_id` alone: every lookup of an event carries the event's revision (`kv_latest.revision` for a key's latest event, `kv_events.prev_revision` for a previous value) and probes one leaf and the retained partition through the primary key. A database keeps the layout, and the indexes, it was created with.

Point reads join `kv_latest` to `kv_events` on `event_id`, which is not known when the query is planned, so each read locks every partition and its indexes. With 8 partitions that is about 50 relation locks, within PostgreSQL's 64 fast-path lock slots per backend at the default `max_locks_per_transaction`. A database that keeps 32 partitions takes about 200 locks per read, which overflow into PostgreSQL's shared lock table and contend under heavy read load (`LWLock:LockManager` waits); on PostgreSQL 18, setting `max_locks_per_transaction` to 256 or more keeps them on the fast path.

Dovetail uses background row-level DELETE compaction to remove superseded events and reclaim storage.

A background worker runs every few seconds to advance the compaction point and delete old rows in two phases: (1) delete tombstones from `kv_latest`, and (2) delete old events from `kv_events`. Phase 2 keeps every event `kv_latest` references, and each key's last event below the compaction point when the key's first retained event names it as its previous value, so watches and replays that ask for previous values still find them. Rows are deleted in configurable batches to limit lock contention and WAL pressure.

Autovacuum is tuned aggressively on `kv_events` and `kv_latest` to reclaim space promptly after compaction deletes. A `kv_compaction` table (single row) tracks the current compaction watermark.

## Leases

Leases are stored in two tables. The `kv_leases` table tracks each lease's ID, TTL, and expiration timestamp. A separate `kv_key_leases` table maps keys to their associated leases.

When a lease is renewed via KeepAlive, the expiration timestamp is updated using the database server's clock (`now() + ttl`) to avoid clock skew between application instances. A background worker checks for expired leases every second — when a lease expires, all its associated keys are deleted by inserting Delete events into the event log, and the lease is removed.

At startup, all active leases are loaded into an in-memory map for fast expiration checks during reads, avoiding a database round-trip for every range query that encounters a leased key.

## Watch Delivery

Each Dovetail instance delivers live watch events with a single tailer. The tailer reads every event after its position through the safe revision from `kv_events` in one query, in revision order, and matches each event against the watches registered on that instance in memory. With no watches registered it reads nothing.

A watch that starts in the past first replays history from `kv_events`, filtered by its key range, and then joins the tailer. A watch whose client falls behind leaves the tailer and catches up from history on its own, so a slow client never holds back the others. Because delivery reads the event log itself, a write reaches every matching watch on every instance without any coordination between instances at write time.

### Compaction acknowledgements

Each instance heartbeats a row in the `watch_registry_ack` table and records there the compacted revision it has applied. A compaction does not complete until every live instance has acknowledged it, so no instance keeps serving data that another has already compacted away.

## Revision Allocation

Every write in Dovetail is assigned a monotonically increasing revision number. Since multiple Dovetail instances can serve the same namespace concurrently, revision allocation must be coordinated.

Dovetail uses a PostgreSQL sequence with block allocation. A single elected leader instance claims a block of revision numbers from the sequence in a single `nextval()` call, then allocates individual revisions from that block using a local atomic counter — no database call and no locking for each individual revision. A background goroutine monitors the remaining capacity and claims the next block before the current one is exhausted.

Only one instance handles revision allocation at a time. If the leader dies, a new leader is elected and acquires its own block from the sequence. The remainder of the previous leader's unused block is discarded — those revision numbers are simply never used, leaving a harmless gap in the revision history.

### Visibility Watermark

Because revisions are allocated ahead of time and committed asynchronously, a given revision may be allocated before an earlier revision has finished committing. Dovetail tracks a visibility watermark — the highest revision where all prior revisions are known to be committed. Watchers only see events up to the watermark, ensuring they observe a consistent, gap-free stream of changes. The watermark is advanced in-memory using a min-heap and periodically synced to a `revision_watermark` table in PostgreSQL.

## Performance Optimizations

:::tip Tuning these knobs
The defaults below work well for most workloads. For sizing guidance, PgBouncer formulas, and the full set of tunable flags, see the [PostgreSQL Backend Guide](/admin-guide/postgresql) and the [Configuration Reference](/admin-guide/configuration).
:::

### Write Batching

Client write requests (Put, Delete, Txn) are not executed one at a time. Instead, they are routed to a pool of write executors (default: 4) based on a hash of the key. Each executor accumulates incoming requests into batches — up to 1,000 commands or 10ms of wait time, whichever comes first — and then executes the entire batch in a single PostgreSQL transaction.

Before executing a batch, the prior version of every key in the batch is prefetched in a single query against `kv_latest`. This eliminates per-command database lookups during execution.

### Read Multiplexing

Range queries are batched in a similar way. A pool of read workers (default: 4) collects incoming range requests and combines them into a single PostgreSQL batch call. Multiple client queries are answered from a single database round-trip.

For higher throughput, Dovetail can use a range query multiplexer where each worker holds a dedicated long-lived database connection. This eliminates per-query connection acquisition overhead and improves PostgreSQL statement cache hit rates.

### Pipelining

Dovetail uses PostgreSQL's pipeline/batch protocol to combine multiple SQL statements into a single network round-trip. A write transaction that inserts events, updates the latest-value index, and manages lease mappings is built as a single pipelined batch — including the `BEGIN` and `COMMIT` — and sent to PostgreSQL in one call. This reduces what would otherwise be many sequential round-trips to a single exchange.

The same technique applies to reads: multiple range queries from different clients are assembled into a single `pgx.Batch` and sent together.

### Connection Pools

Dovetail maintains separate connection pools for reads and writes so that read-heavy workloads don't starve writers and vice versa. Both pools use statement caching to avoid repeated query parsing on the PostgreSQL side.
