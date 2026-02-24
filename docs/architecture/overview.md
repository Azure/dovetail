# Architecture Overview

Dovetail is an etcd-compatible key-value store that uses PostgreSQL as its storage backend. This document provides a high-level overview of its architecture.

## Two-Tier Architecture

Dovetail uses a simple two-tier architecture:

```
                           ┌─────────────────────────────────────────┐
                           │              Clients                     │
                           │    (etcd clients, K3s, Kubernetes)       │
                           └───────────────┬─────────────────────────┘
                                           │ gRPC/HTTP
                           ┌───────────────┴─────────────────────────┐
                           │                                         │
        ┌──────────────────┼──────────────────┬──────────────────────┤
        │                  │                  │                      │
        ▼                  ▼                  ▼                      ▼
┌───────────────┐  ┌───────────────┐  ┌───────────────┐     ┌───────────────┐
│   Dovetail    │  │   Dovetail    │  │   Dovetail    │ ... │   Dovetail    │
│   Instance    │  │   Instance    │  │   Instance    │     │   Instance    │
└───────┬───────┘  └───────┬───────┘  └───────┬───────┘     └───────┬───────┘
        │                  │                  │                      │
        └──────────────────┼──────────────────┼──────────────────────┘
                           │                  │
                           ▼                  ▼
                    ┌─────────────────────────────────┐
                    │           PostgreSQL            │
                    │   (Primary + Read Replicas)     │
                    └─────────────────────────────────┘
```

**Tier 1: Stateless Application Servers**
- Multiple Dovetail instances can run concurrently
- Each instance is stateless (except for in-memory caches)
- Instances coordinate through PostgreSQL
- Horizontal scaling by adding more instances

**Tier 2: PostgreSQL Database**
- Stores all key-value data durably
- Provides ACID transactions
- Handles consistency and concurrency
- Can use PostgreSQL high-availability features (streaming replication, Patroni, etc.)

## Component Overview

Each Dovetail instance contains the following components:

```
┌─────────────────────────────────────────────────────────────────────┐
│                         Dovetail Instance                           │
│                                                                     │
│  ┌───────────────────────────────────────────────────────────────┐  │
│  │                      gRPC/HTTP Server                         │  │
│  │           (KV, Watch, Lease, Maintenance APIs)                │  │
│  └───────────────────────────┬───────────────────────────────────┘  │
│                              │                                      │
│         ┌────────────────────┼────────────────────┐                 │
│         │                    │                    │                 │
│         ▼                    ▼                    ▼                 │
│  ┌─────────────┐     ┌─────────────┐     ┌─────────────────┐       │
│  │  Command    │     │    Store    │     │   Broadcaster   │       │
│  │   Queue     │     │             │     │                 │       │
│  └──────┬──────┘     └──────┬──────┘     └────────┬────────┘       │
│         │                   │                     │                 │
│         │            ┌──────┴──────┐              │                 │
│         │            │             │              │                 │
│         │            ▼             ▼              │                 │
│         │     ┌──────────┐  ┌──────────────┐     │                 │
│         │     │  Watch   │  │  Revision    │     │                 │
│         │     │ Registry │  │  Sequencer   │     │                 │
│         │     └──────────┘  └──────────────┘     │                 │
│         │                                        │                 │
│         └────────────────────┬───────────────────┘                 │
│                              │                                      │
│  ┌───────────────────────────┴───────────────────────────────────┐  │
│  │                   PostgreSQL Backend                          │  │
│  │              (Connection Pool + Transactions)                 │  │
│  └───────────────────────────────────────────────────────────────┘  │
│                                                                     │
└─────────────────────────────────────────────────────────────────────┘
```

| Component | Responsibility |
|-----------|---------------|
| **gRPC/HTTP Server** | Handles etcd-compatible protocol, multiplexes gRPC and HTTP on same port |
| **Command Queue** | Batches write operations for efficient execution |
| **Store** | Manages revisions, snapshots, and coordinates backend operations |
| **Broadcaster** | Distributes watch events to subscribed clients |
| **Watch Registry** | Coordinates watch patterns across cluster instances |
| **RevisionSequencer** | Allocates revisions and ensures event visibility ordering |
| **PostgreSQL Backend** | Handles database connections, transactions, and queries |

For detailed component documentation, see [Server Components](server-components.md).

## Request Flow Overview

### Write Requests (Put/Delete/Txn)

```
Client Request
      │
      ▼
┌─────────────┐
│ gRPC Server │
└──────┬──────┘
       │
       ▼
┌─────────────┐     ┌─────────────────────────────────┐
│  Command    │────▶│ Batch Operations (up to 1000)   │
│   Queue     │     └─────────────────────────────────┘
└──────┬──────┘
       │
       ▼
┌─────────────┐
│   Store     │ ◀── Allocate Revision Range
└──────┬──────┘
       │
       ▼
┌─────────────┐
│ PostgreSQL  │
│ Transaction │
└──────┬──────┘
       │
       ▼
┌─────────────┐
│ Broadcaster │ ── Notify Watch Subscribers
└─────────────┘
```

### Read Requests (Range)

```
Client Request
      │
      ▼
┌─────────────┐
│ gRPC Server │
└──────┬──────┘
       │
       ▼
┌─────────────┐
│   Store     │ ◀── Get SafeRevision
└──────┬──────┘
       │
       ▼
┌─────────────┐
│  Snapshot   │ ◀── REPEATABLE READ
│   Query     │
└──────┬──────┘
       │
       ▼
   Response
```

### Watch Requests

```
Client Watch
      │
      ▼
┌─────────────┐
│ Broadcaster │ ── Register Watcher
└──────┬──────┘
       │
       ├──────────────────────────────┐
       │                              │
       ▼                              ▼
┌─────────────────┐          ┌───────────────────┐
│    Historical   │          │   Pattern Worker  │
│     Replay      │          │   (Real-time)     │
└─────────────────┘          └───────────────────┘
       │                              │
       └──────────────┬───────────────┘
                      │
                      ▼
              Event Stream
```

For detailed data flow documentation, see [Data Flow](data-flow.md).

## Scalability Model

### Horizontal Scaling

Dovetail scales horizontally by adding more application instances:

- **Write Scaling**: All instances can accept writes; batching reduces database load
- **Read Scaling**: Snapshots provide consistent reads without locks; can use read replicas
- **Watch Scaling**: Watch patterns are coordinated across instances via WatchRegistry

### Bottlenecks and Limits

| Resource | Scaling Strategy |
|----------|-----------------|
| **Write throughput** | Increase batch sizes, add PostgreSQL resources |
| **Read throughput** | Add PostgreSQL read replicas |
| **Watch connections** | Add more Dovetail instances |
| **Storage** | PostgreSQL table partitioning (kv_events is partitioned by revision) |

### Multi-Tenancy

Dovetail supports multiple independent namespaces within a single PostgreSQL database:

- Each namespace has isolated key-value data
- Namespaces share database infrastructure but not data
- Namespace is specified at server startup via `--namespace` flag

## Comparison with etcd

| Aspect | etcd | Dovetail |
|--------|------|----------|
| **Storage** | Embedded BoltDB | PostgreSQL |
| **Replication** | Raft consensus | PostgreSQL replication |
| **Cluster Size** | 3-7 nodes (Raft limit) | Unlimited instances |
| **Write Leader** | Single leader | Any instance |
| **Consistency** | Linearizable | Snapshot isolation |
| **Operations** | Self-contained | Requires PostgreSQL |

## Source Code References

| Component | Source File |
|-----------|-------------|
| Server | `server/server.go` |
| Store | `server/store.go` |
| Command Queue | `server/command.go` |
| Broadcaster | `server/broadcaster.go` |
| Watch Registry | `server/watch_registry.go` |
| RevisionSequencer | `server/revision_sequencer.go` |
| PostgreSQL Backend | `backend/postgres/backend.go` |
