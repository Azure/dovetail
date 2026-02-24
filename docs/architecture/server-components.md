# Server Components

This document describes the major components within a Dovetail server instance.

## Component Overview

```
┌─────────────────────────────────────────────────────────────────────────┐
│                         Dovetail Instance                               │
│                                                                         │
│  ┌───────────────────────────────────────────────────────────────────┐  │
│  │                      gRPC/HTTP Server                             │  │
│  │               KV │ Watch │ Lease │ Maintenance APIs               │  │
│  └───────────────────────────────────────────────────────────────────┘  │
│         │                    │                    │                     │
│         ▼                    ▼                    ▼                     │
│  ┌─────────────┐      ┌─────────────┐      ┌─────────────┐             │
│  │  Command    │      │    Store    │      │ Broadcaster │             │
│  │   Queue     │      │             │      │             │             │
│  └─────────────┘      └─────────────┘      └─────────────┘             │
│         │                    │                    │                     │
│         │             ┌──────┴──────┐             │                     │
│         │             ▼             ▼             │                     │
│         │      ┌──────────┐  ┌──────────────┐    │                     │
│         │      │  Watch   │  │  Revision    │    │                     │
│         │      │ Registry │  │  Sequencer   │    │                     │
│         │      └──────────┘  └──────────────┘    │                     │
│         │             │             │             │                     │
│         └─────────────┴─────────────┴─────────────┘                     │
│                              │                                          │
│  ┌───────────────────────────┴───────────────────────────────────────┐  │
│  │                     PostgreSQL Backend                            │  │
│  └───────────────────────────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────────────────┘
```

## gRPC Server

The gRPC server implements the etcd v3 API, providing compatibility with existing etcd clients.

**Source:** `server/server.go`

### Responsibilities

- Multiplexes gRPC and HTTP on the same port using cmux
- Handles TLS/mTLS configuration
- Implements etcd API endpoints (KV, Watch, Lease, Maintenance, Cluster)
- Routes write operations to Command Queue
- Routes read operations to Store snapshots
- Manages lease expiration checking

### Key APIs

| Service | Methods | Description |
|---------|---------|-------------|
| **KV** | Range, Put, DeleteRange, Txn | Key-value operations |
| **Watch** | Watch | Streaming event subscriptions |
| **Lease** | LeaseGrant, LeaseRevoke, LeaseKeepAlive, LeaseTimeToLive | TTL management |
| **Maintenance** | Status, Defragment, Hash | Cluster health |
| **Cluster** | MemberList | Membership info |

### HTTP Endpoints

| Endpoint | Description |
|----------|-------------|
| `/health` | Health check (returns "OK" or error) |
| `/version` | Returns etcd-compatible version info |

### Configuration

```go
type Options struct {
    Namespace    string   // Cluster identity
    PostgresDSN  string   // Database connection
    Port         int      // Listen port (default: 3379)
    CertFile     string   // TLS certificate
    KeyFile      string   // TLS private key
    TrustedCAFile string  // CA for client certs
    ClientCertAuth bool   // Require client certs
}
```

## Command Queue

The Command Queue batches write operations for efficient execution.

**Source:** `server/command.go`

### Responsibilities

- Routes commands to executors based on key hash
- Groups commands into non-conflicting batches
- Prefetches key metadata to eliminate N+1 queries
- Executes batches within single database transactions
- Retries on transient errors (serialization conflicts)

### Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                        Command Queue                             │
│                                                                 │
│  Incoming Commands                                              │
│       │                                                         │
│       ▼                                                         │
│  ┌─────────────────────────────────────────────────────────┐   │
│  │              Key Hash Router (FNV-1a)                    │   │
│  └────┬─────────────┬─────────────┬─────────────┬──────────┘   │
│       │             │             │             │               │
│       ▼             ▼             ▼             ▼               │
│  ┌─────────┐   ┌─────────┐   ┌─────────┐   ┌─────────┐        │
│  │Executor │   │Executor │   │Executor │   │Executor │        │
│  │   0     │   │   1     │   │   2     │   │   3     │        │
│  └────┬────┘   └────┬────┘   └────┬────┘   └────┬────┘        │
│       │             │             │             │               │
│       └─────────────┴─────────────┴─────────────┘               │
│                              │                                  │
│                              ▼                                  │
│                    ┌─────────────────┐                         │
│                    │  Batch Groups   │                         │
│                    └─────────────────┘                         │
└─────────────────────────────────────────────────────────────────┘
```

### Batching Parameters

| Parameter | Default | Description |
|-----------|---------|-------------|
| `maxBatchSize` | 1000 | Maximum commands per batch |
| `maxBatchWaitMs` | 10 | Maximum wait time before executing |
| `executors` | 4 | Number of parallel executors (configurable via `DOVETAIL_WRITE_EXECUTORS` env var) |

### Overlapping Batch Detection

Commands that touch the same keys are serialized:

```
Batch 1: keys [a, b, c]  ──────►  Execute
Batch 2: keys [d, e, f]  ──────►  Execute (parallel with Batch 1)
Batch 3: keys [a, x, y]  ──────►  Wait for Batch 1 (overlaps on 'a')
```

## Store

The Store manages revision allocation, snapshots, and coordinates backend operations.

**Source:** `server/store.go`

### Responsibilities

- Allocates revision ranges via Watermark Manager
- Creates consistent snapshots for reads
- Manages in-memory cache (L1) and disk cache (L2)
- Tracks compaction state
- Coordinates watch registry lifecycle

### Key Methods

| Method | Description |
|--------|-------------|
| `NextRevisions(count)` | Allocate a range of revisions |
| `GetSnapshot()` | Create read-only snapshot |
| `SafeRevision()` | Get highest safely visible revision |
| `BeginWithRevision()` | Start transaction with specific revision |

### Cache Layers

```
┌─────────────────────────────────────────────────────────────────┐
│                          Store                                   │
│                                                                 │
│  ┌───────────────────────────────────────────────────────────┐  │
│  │                    L1 Cache (partmap)                     │  │
│  │               In-memory, hot data, fast access            │  │
│  └────────────────────────────┬──────────────────────────────┘  │
│                               │ miss                            │
│                               ▼                                 │
│  ┌───────────────────────────────────────────────────────────┐  │
│  │                  L2 Cache (bitcache)                      │  │
│  │               Disk-backed, larger capacity                │  │
│  └────────────────────────────┬──────────────────────────────┘  │
│                               │ miss                            │
│                               ▼                                 │
│  ┌───────────────────────────────────────────────────────────┐  │
│  │                    PostgreSQL Backend                     │  │
│  │                   kv_events table                         │  │
│  └───────────────────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────────┘
```

## Broadcaster

The Broadcaster manages watch subscriptions and delivers events to clients.

**Source:** `server/broadcaster.go`

### Responsibilities

- Registers and unregisters watchers
- Manages pattern workers for real-time event scanning
- Replays historical events for watches with startRev
- Sends periodic progress notifications
- Filters events by SafeRevision for ordering guarantees

### Pattern Workers

Each unique watch pattern gets a dedicated worker:

```
┌─────────────────────────────────────────────────────────────────┐
│                        Broadcaster                               │
│                                                                 │
│  ┌───────────────────────────────────────────────────────────┐  │
│  │                    Watcher Registry                       │  │
│  │  watcher_1 → key="/foo", rangeEnd=""                      │  │
│  │  watcher_2 → key="/bar/", rangeEnd="/bar0" (prefix)       │  │
│  │  watcher_3 → key="/foo", rangeEnd=""                      │  │
│  └───────────────────────────────────────────────────────────┘  │
│                                                                 │
│  ┌───────────────────────────────────────────────────────────┐  │
│  │                    Pattern Workers                        │  │
│  │                                                           │  │
│  │  exactWorker["/foo"]    ─► scans for key=/foo             │  │
│  │  prefixWorker["/bar/"]  ─► scans for prefix=/bar/         │  │
│  │                                                           │  │
│  │  (watcher_1 and watcher_3 share the same exactWorker)     │  │
│  └───────────────────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────────┘
```

### Event Delivery Flow

1. Pattern worker scans watch index
2. Filter events by SafeRevision
3. For each matching watcher:
   - Check filter (NOPUT, NODELETE)
   - Fetch previous value if prevKv=true
   - Send to watcher channel (non-blocking)
4. Unregister slow watchers if channel full

### Historical Replay

When a watcher specifies `startRev`:

1. Set cutoff revision to current SafeRevision
2. Spawn goroutine to scan historical events
3. Historical sends events ≤ cutoffRev
4. Pattern worker sends events > cutoffRev
5. No duplicates or gaps at handoff

## Watch Registry

The Watch Registry coordinates watch patterns across cluster instances.

**Source:** `server/watch_registry.go`

### Responsibilities

- Tracks local watch pattern registrations
- Publishes patterns to PostgreSQL for cluster discovery
- Discovers patterns from other instances
- Manages pattern TTL and cleanup
- Notifies Broadcaster of cluster pattern changes

### Cluster Coordination

```
┌─────────────────┐     ┌─────────────────┐     ┌─────────────────┐
│   Instance A    │     │   Instance B    │     │   Instance C    │
│                 │     │                 │     │                 │
│ Watch: /foo     │     │ Watch: /bar     │     │                 │
│ Watch: /baz     │     │                 │     │                 │
└────────┬────────┘     └────────┬────────┘     └────────┬────────┘
         │                       │                       │
         │   publish             │   publish             │   discover
         ▼                       ▼                       ▼
┌─────────────────────────────────────────────────────────────────┐
│                         PostgreSQL                               │
│                                                                 │
│  /watch/exact/ns/foo  → instance_a, expires=T+1h                │
│  /watch/exact/ns/baz  → instance_a, expires=T+1h                │
│  /watch/exact/ns/bar  → instance_b, expires=T+1h                │
└─────────────────────────────────────────────────────────────────┘
```

### Lifecycle

| Interval | Action |
|----------|--------|
| 10 seconds | Heartbeat: Renew local pattern registrations and discover cluster patterns |
| 30 seconds | Cleanup: Remove stale registrations (>1 hour TTL) |

## RevisionSequencer

The RevisionSequencer manages revision allocation and visibility watermark using in-memory tracking with minimal database interaction.

**Source:** `server/revision_sequencer.go`

### Responsibilities

- Allocates revisions using lock-free atomic operations (fast path)
- Fetches blocks from PostgreSQL sequence infrequently (every 100,000 revisions)
- Tracks ranges in-memory using a min-heap for efficient watermark advancement
- Syncs watermark to database periodically for persistence
- Cleans up stale allocations from crashed transactions

### Architecture

```
┌─────────────────────────────────────────────────────────────────────────┐
│                       RevisionSequencer                                  │
│                                                                         │
│  Block Allocation (infrequent):                                         │
│  ┌────────────────────────────────────────────────────────────────────┐ │
│  │  SELECT nextval('revision_seq')  →  Block of 100,000 revisions     │ │
│  └────────────────────────────────────────────────────────────────────┘ │
│                                                                         │
│  Revision Sub-allocation (lock-free fast path):                         │
│  ┌────────────────────────────────────────────────────────────────────┐ │
│  │  Atomic CAS on currentBlock pointer                                │ │
│  │  Pre-fetched next block for instant swap on exhaustion             │ │
│  └────────────────────────────────────────────────────────────────────┘ │
│                                                                         │
│  In-Memory Range Tracking:                                              │
│  ┌────────────────────────────────────────────────────────────────────┐ │
│  │  rangeHeap: min-heap ordered by Start for O(log n) advancement     │ │
│  │  rangeIndex: map[start]Range for O(1) lookup during commit/abandon │ │
│  └────────────────────────────────────────────────────────────────────┘ │
│                                                                         │
│  Watermark Advancement (background, every 1ms when dirty):              │
│  ┌────────────────────────────────────────────────────────────────────┐ │
│  │  Walk heap, advance past contiguous committed/abandoned ranges     │ │
│  │  Notify subscribers on advancement                                 │ │
│  └────────────────────────────────────────────────────────────────────┘ │
│                                                                         │
│  DB Sync (background, every 100ms):                                     │
│  ┌────────────────────────────────────────────────────────────────────┐ │
│  │  UPDATE revision_watermark SET visible_revision = ...              │ │
│  └────────────────────────────────────────────────────────────────────┘ │
└─────────────────────────────────────────────────────────────────────────┘
```

### Watermark Advancement

The visibility watermark advances when ranges are contiguously committed or abandoned:

```
Timeline of allocations (in-memory):

Range:    [1-100]    [101-200]     [201-300]     [301-400]
Status:   committed   committed     allocated     committed
                                       ▲
Watermark: ─────────────────────► 200  │
           (cannot advance past allocated range)
```

### Configuration

| Parameter | Default | Description |
|-----------|---------|-------------|
| Block size | 100,000 | Revisions per database block allocation |
| Prefetch threshold | 20% | Block remaining before prefetch triggers |
| Watermark advancement | 1ms | Check frequency when ranges change |
| Watermark sync | 100ms | Database sync frequency |
| Stale timeout | 30s | Time before marking range abandoned |
| Cleanup interval | 5s | Stale range cleanup frequency |

## PostgreSQL Backend

The PostgreSQL backend handles database connections and queries.

**Source:** `backend/postgres/backend.go`

### Responsibilities

- Manages connection pool (pgxpool)
- Executes queries and transactions
- Creates schema on startup
- Handles partitioning for kv_events table
- Provides snapshot isolation

### Connection Pool

Uses `pgx` with connection pooling:

```go
pool, err := pgxpool.NewWithConfig(ctx, poolConfig)
```

Pool configuration is derived from the PostgreSQL DSN.

### Transaction Isolation

All transactions use `REPEATABLE READ` isolation level:

- Reads see a consistent snapshot
- No dirty reads or non-repeatable reads
- Serialization conflicts are retried

### Schema Management

On startup, the backend:

1. Creates all required tables (if not exists)
2. Creates initial kv_events partition
3. Creates revision_seq sequence for block allocation
4. Sets up indexes for efficient queries

## Component Interactions

```
┌─────────────────────────────────────────────────────────────────────────┐
│                           Request Flow                                   │
│                                                                         │
│  Write Request                          Read Request                    │
│       │                                      │                          │
│       ▼                                      ▼                          │
│  ┌─────────┐                           ┌─────────┐                      │
│  │ Server  │                           │ Server  │                      │
│  └────┬────┘                           └────┬────┘                      │
│       │                                      │                          │
│       ▼                                      ▼                          │
│  ┌─────────────┐                       ┌─────────┐                      │
│  │   Command   │                       │  Store  │──► SafeRevision      │
│  │    Queue    │                       └────┬────┘                      │
│  └──────┬──────┘                            │                           │
│         │                                   ▼                           │
│         │                            ┌───────────┐                      │
│         │                            │ Snapshot  │                      │
│         │                            └─────┬─────┘                      │
│         │                                  │                            │
│         ▼                                  ▼                            │
│  ┌────────────┐      commit          ┌──────────┐                       │
│  │ Transaction│─────────────────────►│PostgreSQL│                       │
│  └──────┬─────┘                      └──────────┘                       │
│         │                                                               │
│         │ notify                                                        │
│         ▼                                                               │
│  ┌─────────────┐      index scan     ┌──────────────┐                   │
│  │ Broadcaster │◄────────────────────│ Watch Index  │                   │
│  └──────┬──────┘                     └──────────────┘                   │
│         │                                                               │
│         ▼                                                               │
│  ┌─────────────┐                                                        │
│  │  Watchers   │                                                        │
│  └─────────────┘                                                        │
└─────────────────────────────────────────────────────────────────────────┘
```

## Source Code References

| Component | Source File |
|-----------|-------------|
| gRPC Server | `server/server.go` |
| Command Queue | `server/command.go` |
| Store | `server/store.go` |
| Broadcaster | `server/broadcaster.go` |
| Watch Registry | `server/watch_registry.go` |
| RevisionSequencer | `server/revision_sequencer.go` |
| PostgreSQL Backend | `backend/postgres/backend.go` |
| Transaction | `server/transaction.go` |
| Snapshot | `server/snapshot.go` |
