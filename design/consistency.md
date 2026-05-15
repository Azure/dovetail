# Consistency Model

Dovetail must present a consistent, linearizable view of key-value state to clients — even when multiple instances are writing concurrently to the same PostgreSQL database. A leader-based revision protocol is the mechanism that makes this work.

```
                    ┌────────────────┐
                    │     Leader     │
                    │  (sequencer +  │
                    │   watermark)   │
                    └───┬────────┬───┘
           gRPC alloc   │        │   pg_notify
           + complete   │        │   (watermark)
                ┌───────┘        └───────┐
                ▼                        ▼
         ┌────────────┐          ┌────────────┐
         │ Follower A  │          │ Follower B  │
         └────────────┘          └────────────┘
```

## Leader Election

One Dovetail instance is automatically elected leader using a PostgreSQL lease. The leader claims a singleton row in the `cluster_leader` table; other instances attempt to claim it periodically. If the leader stops heartbeating, its lease expires and another instance takes over. Leadership changes are broadcast to followers via `pg_notify` so they can reconnect promptly.

## Revision Allocation

All revision numbering flows through the leader. When any instance needs to write, it requests a revision from the leader's sequencer — followers do this via gRPC, while the leader allocates locally. The leader maintains a fast in-memory counter backed by a PostgreSQL sequence for durability. It proactively extends its allocation block in the background so that the hot path is a simple atomic increment with no database round-trip.

This centralized allocation guarantees a strict total ordering of revisions across all instances without requiring a consensus protocol like Raft.

## The Watermark

The watermark is the highest revision known to be fully committed — the point up to which clients can safely read. The leader owns the watermark and advances it as revisions are marked complete.

When a write transaction commits (or rolls back), the writing instance reports the revision back to the leader via `MarkComplete`. The leader tracks pending revisions in a min-heap and advances the watermark forward through each contiguous completed revision. This ensures no gaps: if revision 42 is complete but 41 is still in flight, the watermark stays at 40.

The leader broadcasts watermark advances to followers via `pg_notify` and periodically persists the watermark to PostgreSQL for crash recovery.

## Stuck Watermark Recovery

If a transaction is abandoned — say, a follower crashes mid-write — its allocated revision will never be marked complete, blocking the watermark. The leader detects this: if the watermark hasn't advanced for a timeout period and there are pending entries with a gap, it force-completes the missing revisions. This is safe because if the transaction never committed to PostgreSQL, no events exist at those revisions, so skipping over them is harmless.

## Snapshot Isolation

Read operations use the current watermark as their snapshot point. A range query returns all events up to the watermark revision, ensuring repeatable reads within a single request. Because the watermark only advances forward and events are immutable, there are no phantom reads or write skew issues.

## Conflict Handling

When two instances attempt conflicting writes — for example, both trying to update the same key — PostgreSQL's serialization checks detect the conflict. The losing transaction is rolled back and retried automatically by the command queue. Retries are bounded; if a write cannot succeed after multiple attempts, it returns an error to the client. In practice, conflicts are rare because the command queue's key-based hash partitioning means that writes to the same key typically route to the same executor.

## Leadership Transitions

When a new leader is elected, it reinitializes the sequencer: it queries the highest committed revision from PostgreSQL, resets the allocation counter, and drains any stale pending state from the previous leader. Followers detect the leadership change via `pg_notify` and reconnect their gRPC revision clients to the new leader. In-flight writes on followers may fail and be retried against the new leader.
