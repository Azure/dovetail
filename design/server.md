# Server Internals

This document describes how requests flow through the Dovetail server — from gRPC entry point through the write and read paths to watch delivery.

```
  gRPC Request
       │
       ├──── Read (Range) ──────► Store ──► Cache ──► PostgreSQL
       │
       ├──── Write (Put/Txn) ──► Command Queue ──► Executor ──► PostgreSQL
       │                                                  │
       │                                                  ▼
       └──── Watch ─────────────► Broadcaster ◄── Committed Events
                                      │
                                      ▼
                                  Watchers
```

## Connection Pooling

Dovetail maintains several isolated PostgreSQL connection pools, each sized for its workload — separate pools for writes, reads, watch polling, and lease operations. This isolation prevents one workload from starving another; a burst of watch activity cannot exhaust connections needed for client reads.

Within each pool, Dovetail aggressively multiplexes many concurrent requests onto a small number of connections through query batching. A fixed set of worker goroutines each hold a long-lived connection and accumulate incoming requests into a `pgx.Batch`, which sends multiple SQL statements to PostgreSQL in a single network round-trip. For example, range queries from many concurrent clients are funneled into a small number of multiplexer workers that batch them together, and individual key lookups are combined into `WHERE key = ANY(...)` queries. Write transactions use the same approach — the command queue batches multiple mutations into a single pipelined transaction.

This design means that hundreds of concurrent gRPC requests translate into a modest number of active PostgreSQL connections, each doing useful work on every round-trip. Connection acquire/release overhead is eliminated because workers hold their connections permanently, and per-query network latency is amortized across the batch.

## The Write Path

All mutations — puts, deletes, and compare-and-swap transactions — enter through the command queue. The queue hashes each key to one of several parallel executors, ensuring that writes to the same key are serialized while writes to different keys proceed concurrently.

Each executor accumulates a batch of pending writes and then executes them in a single PostgreSQL transaction. Within that transaction, the executor requests revisions from the leader's sequencer, persists events to the append-only event table, updates the latest-value index, and commits. After commit, the executor marks the revisions as complete so the leader can advance the watermark. If PostgreSQL reports a serialization conflict, the executor retries the entire batch transparently.

After a successful commit, the executor notifies the cache and broadcaster so that new data is immediately available for reads and watch delivery. This post-commit fanout is asynchronous — the client receives its response as soon as the transaction commits.

## The Read Path

Latest-revision reads (the common case) — single-key `Get` and latest `Range`/`List` — are served in a single index lookup on the `kv_latest` table, which stores each key's current value inline alongside its metadata. There is no application-side cache; PostgreSQL's shared buffers keep the hot working set in memory. Historical (point-in-time) range queries take a snapshot defined by a revision number and materialize older versions from the append-only `kv_events` table.

For latest-revision reads (the common case), the store uses the current watermark — the highest revision the leader has confirmed as fully committed. This ensures clients never read a revision that is still in the process of being written.

## Watch Delivery

The watch API lets clients subscribe to changes on a key or prefix starting from a given revision. Dovetail handles this in two phases.

First, if the requested start revision is in the past, the server replays historical events from the cache or database. Once replay catches up to the present, the watcher is handed off to the broadcaster.

The broadcaster runs a single tailer per instance. The tailer wakes on a watermark advance or a short timer fallback, reads every new event from `kv_events` once, in revision order, and fans each event out to the matching watchers entirely in memory. A watcher that falls behind leaves the tailer and catches up from history on its own, so a slow client never holds back the others.

This architecture completely decouples watcher count from database load. Any number of watchers result in one database query per tailer read, with the fan-out to individual watchers happening through in-memory channel writes. Adding more watchers increases CPU work for event matching and delivery, but adds zero additional PostgreSQL connections or queries. Because delivery reads the event log itself, a write made on one instance reaches matching watchers on every instance without any write-time coordination.

## Compaction Acknowledgement

In a multi-instance deployment, each instance heartbeats a row in `watch_registry_ack` and records the compacted revision it has applied. A compaction does not return until every instance with a fresh heartbeat has acknowledged it. A TTL-based cleanup removes rows of instances that have stopped heartbeating.

## Compare-and-Swap Transactions

etcd's transaction API (`Txn`) supports atomic compare-and-swap operations: a set of conditions are evaluated, and either the success or failure branch is executed atomically. Dovetail implements this within the command queue's batch transaction — conditions are checked and mutations applied inside the same PostgreSQL transaction, providing true atomicity without additional locking.
