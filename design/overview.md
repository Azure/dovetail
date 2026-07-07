# Overview

Dovetail is a drop-in replacement for etcd that stores all state in PostgreSQL. It speaks the etcd gRPC API so that Kubernetes and other etcd clients can connect without modification, while offloading durability and replication to a standard relational database.

```
  etcd clients (kubectl, kube-apiserver, ...)
                  │
                  ▼
        ┌──────────────────┐
        │   Dovetail gRPC  │
        │      Server      │
        └────────┬─────────┘
                 │
     ┌───────────┼───────────┐
     ▼           ▼           ▼
  Command     Store /     Broadcaster
   Queue      Cache         (Watch)
     │           │           │
     └───────────┼───────────┘
                 │
                 ▼
           ┌───────────┐
           │ PostgreSQL │
           └───────────┘
```

## Architecture at a Glance

The server is structured around three cooperating subsystems. The **command queue** serializes all writes through a set of parallel executors, each owning a hash-partitioned slice of keyspace. This gives strong ordering guarantees per key while allowing concurrent writes across different keys. Writes land in PostgreSQL inside a single transaction that allocates a revision, persists events, and updates the latest-value index atomically.

The **store** serves the dominant reads — single-key `Get` and latest `Range`/`List` — in a single index lookup on the `kv_latest` table, which holds each key's current value inline. There is no application-side cache; PostgreSQL's shared buffers keep the hot working set resident. Historical/revisioned reads and watch `PrevKv` lookups fall back to the append-only `kv_events` table.

The **broadcaster** powers the watch API. It picks up committed revisions and fans them out to connected watchers. A watch registry coordinates across multiple Dovetail instances so that every watcher — regardless of which instance it connects to — sees a consistent, ordered stream of events.

## Why PostgreSQL?

etcd uses an embedded key-value store (bbolt) and the Raft consensus protocol to replicate state. This works well at small scale but creates operational friction as clusters grow: backup tooling is bespoke, storage is limited, and the Raft membership lifecycle is delicate.

PostgreSQL replaces both the storage engine and the replication layer. It brings mature tooling for backup, point-in-time recovery, monitoring, and horizontal read replicas. Dovetail translates etcd's key-value semantics into relational operations, preserving the API contract while gaining the operational benefits of a general-purpose database.

## Multi-Instance Operation

Multiple Dovetail instances can run against the same PostgreSQL database for high availability. One instance is automatically elected leader using a PostgreSQL-based lease. The leader runs the revision sequencer — a centralized counter that assigns monotonically increasing revision numbers to all writes across the cluster. Followers request revisions from the leader via gRPC and report back when transactions complete. The leader advances a watermark that tracks the highest contiguous committed revision, broadcasting it to followers via PostgreSQL notifications. Clients can only observe revisions up to this watermark, ensuring they never see gaps in the revision sequence. See [Consistency](consistency.md) for details.

## Scalability Considerations

Dovetail's primary bottleneck is PostgreSQL write throughput, since every mutation must be durably committed. The caching layer absorbs the majority of read traffic, and the command queue's batching strategy amortizes the cost of small writes. For read-heavy workloads — which Kubernetes typically is — a single Dovetail instance with a well-sized cache can handle substantial traffic before PostgreSQL becomes the limiting factor.
