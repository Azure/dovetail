# Data Model

Dovetail maps etcd's key-value semantics onto a set of PostgreSQL tables. The schema is designed around an append-only event log with supporting indexes for efficient point-in-time queries; live watches tail the event log directly.

```
  ┌─────────────┐       ┌─────────────┐
  │  kv_events   │       │  kv_latest   │
  │ (event log)  │──────►│ (latest ver) │
  └──────┬───────┘       └─────────────┘
         │
         ├──► kv_leases / kv_key_leases
         │
         ├──► kv_compaction / watch_registry_ack
         │
         └──► revision_watermark / cluster_leader
```

## Event Log

The `kv_events` table is the core of the data model. Every put, delete, and transaction outcome is recorded as an immutable event with a monotonically increasing revision number. Events are never updated in place — deletes are recorded as tombstone events with an empty value. This append-only design simplifies caching (cached entries never go stale) and enables efficient watch replay from any historical revision.

Each event captures the key, value, event type, create revision, modification revision, version counter, lease association, and a back-pointer to the previous event for the same key. The create revision records when the key was first created; the version counter increments with each successive put and resets on delete-then-recreate.

## Latest-Value Index

The `kv_latest` table maintains one row per key with a denormalized copy of the key's current state — its latest event ID, revision, version, event type, and lease. This avoids joining back to the event log for the common case of reading the current value of a key. On each write, the corresponding row is upserted within the same transaction that inserts the event. The table uses a reduced fillfactor to encourage PostgreSQL HOT (Heap-Only Tuple) updates, minimizing index maintenance overhead for frequently updated keys.

## Watch Delivery

Live watch events are delivered by one tailer per instance that reads `kv_events` in (revision, event ID) order and fans each event out in memory to the matching watches. There is no per-pattern index; writers do not need to know which patterns are watched.

## Compaction Acknowledgements

The `watch_registry_ack` table has one row per instance. Each instance heartbeats its row and records the compacted revision it has applied; a compaction waits until every instance with a fresh heartbeat has acknowledged it. Rows of instances that stop heartbeating are removed after a TTL. (The table name and its legacy `acked_version` column predate the removal of the watch index.)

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
