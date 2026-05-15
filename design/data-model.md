# Data Model

Dovetail maps etcd's key-value semantics onto a set of PostgreSQL tables. The schema is designed around an append-only event log with supporting indexes for efficient point-in-time queries and watch delivery.

```
  ┌─────────────┐       ┌─────────────┐
  │  kv_events   │       │  kv_latest   │
  │ (event log)  │──────►│ (latest ver) │
  └──────┬───────┘       └─────────────┘
         │
         ├──► kv_watch_index (watch delivery)
         │
         ├──► kv_leases / kv_key_leases
         │
         ├──► kv_compaction
         │
         └──► revision_watermark / cluster_leader
```

## Event Log

The `kv_events` table is the core of the data model. Every put, delete, and transaction outcome is recorded as an immutable event with a monotonically increasing revision number. Events are never updated in place — deletes are recorded as tombstone events with an empty value. This append-only design simplifies caching (cached entries never go stale) and enables efficient watch replay from any historical revision.

Each event captures the key, value, event type, create revision, modification revision, version counter, lease association, and a back-pointer to the previous event for the same key. The create revision records when the key was first created; the version counter increments with each successive put and resets on delete-then-recreate.

## Latest-Value Index

The `kv_latest` table maintains one row per key with a denormalized copy of the key's current state — its latest event ID, revision, version, event type, and lease. This avoids joining back to the event log for the common case of reading the current value of a key. On each write, the corresponding row is upserted within the same transaction that inserts the event. The table uses a reduced fillfactor to encourage PostgreSQL HOT (Heap-Only Tuple) updates, minimizing index maintenance overhead for frequently updated keys.

## Watch Index

The `kv_watch_index` table is a denormalized materialized view of events organized by watch pattern. When events are committed, they are fan-out inserted into this table for each matching registered watch pattern. Each row contains the full event data — key, value, revision, event type, and version — so that watch delivery requires no joins.

Rows are ordered by pattern, revision, and a per-pattern sequence counter maintained in the `kv_watch_sequences` table. This ordering allows efficient cursor-based polling: a pattern worker simply reads forward from its last-seen sequence.

The `kv_watch_registry` table tracks which instances have active watchers for which patterns, with heartbeat-based cleanup of stale registrations. A global `watch_registry_version` counter is incremented when patterns change, and each instance records its acknowledged version in `watch_registry_ack` so it knows when to reload.

## Revision Sequence

Revisions are allocated from a PostgreSQL sequence in blocks. The leader claims a block of revision numbers and assigns them from an in-memory counter without further database round-trips until the block is nearly exhausted, at which point a background goroutine proactively extends the allocation. The sequence starts at zero. See [Consistency](consistency.md) for the full allocation and watermark protocol.

## Watermark Table

The `revision_watermark` table is a singleton row that persists the current visible revision — the highest revision known to be fully committed. The leader updates this periodically and on shutdown. On restart or leadership transition, the new leader reads this value to bootstrap its watermark state. See [Consistency](consistency.md) for details.

## Leader Election Table

The `cluster_leader` table is a singleton row that tracks the current leader's instance ID, gRPC address, and heartbeat timestamp. Instances attempt to claim leadership by upserting this row; the claim succeeds only if the row doesn't exist or the current leader's heartbeat has expired. See [Consistency](consistency.md) for the election protocol.

## Lease Tables

etcd supports time-limited leases that can be attached to keys. The `kv_leases` table stores active leases with their TTL, expiration time, and whether they have been expired. The `kv_key_leases` join table associates keys with leases. When a lease expires or is revoked, all associated keys are deleted in a single transaction.

## Compaction

Over time the event log grows unboundedly. Compaction deletes events older than a given revision while preserving the latest value for each key. The `kv_compaction` table is a singleton that records the most recent compaction revision, preventing clients from requesting watches or reads against already-compacted data.

## Cluster Metadata

The `cluster_metadata` table is a singleton that stores the cluster ID — a unique identifier generated when Dovetail initializes a fresh database. This ID is returned in the etcd API's cluster member responses and ensures clients can detect if they accidentally connect to a different cluster.

## Packed Revision Encoding

For cache storage, events are serialized into a compact binary format with a fixed-size header followed by variable-length key, value, and previous-value data. The header encodes all scalar fields (revision, version, lease, event type, etc.) as little-endian integers, enabling zero-copy access via slice indexing. This encoding avoids JSON overhead and allows efficient random access when scanning cached revision ranges.
