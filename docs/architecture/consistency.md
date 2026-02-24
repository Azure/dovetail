# Consistency Model

This document describes how Dovetail maintains consistency across multiple server instances.

## Overview

Dovetail provides **snapshot isolation** with ordered event delivery. Unlike etcd's linearizable consistency (achieved through Raft consensus), Dovetail uses PostgreSQL's transaction isolation and a watermark-based visibility system.

```
┌─────────────────────────────────────────────────────────────────────────┐
│                      Consistency Guarantees                              │
│                                                                         │
│  ┌─────────────────────────────────────────────────────────────────┐   │
│  │  Read Consistency                                                │   │
│  │  • Snapshot isolation (REPEATABLE READ)                          │   │
│  │  • Reads see consistent point-in-time view                       │   │
│  │  • No dirty reads, no phantom reads within transaction           │   │
│  └─────────────────────────────────────────────────────────────────┘   │
│                                                                         │
│  ┌─────────────────────────────────────────────────────────────────┐   │
│  │  Write Consistency                                               │   │
│  │  • Atomic transactions via PostgreSQL                            │   │
│  │  • Serialization conflict detection and retry                    │   │
│  │  • Total ordering via global revision counter                    │   │
│  └─────────────────────────────────────────────────────────────────┘   │
│                                                                         │
│  ┌─────────────────────────────────────────────────────────────────┐   │
│  │  Watch Consistency                                               │   │
│  │  • Events delivered in revision order                            │   │
│  │  • No out-of-order events via watermark gating                   │   │
│  │  • No missed events for connected watchers                       │   │
│  └─────────────────────────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────────────────────┘
```

## Watermark-Based Visibility

The watermark system ensures events are delivered in strict revision order, even when multiple server instances commit transactions concurrently.

### The Problem

With multiple instances committing independently:

```
Time ─────────────────────────────────────────────────────────────────────►

Instance A: allocate [1-10] ──────commit rev 5──────────────────────────────
Instance B: allocate [11-20] ─────────────────commit rev 15─────────────────
Instance C: allocate [21-30] ──────────────────────commit rev 22────────────

Without watermark: Watcher might see rev 15 before rev 5!
```

### The Solution

The visibility watermark tracks the highest contiguously committed revision:

```
Time ─────────────────────────────────────────────────────────────────────►

Ranges:     [1-10]         [11-20]        [21-30]
Status:     committed      pending        committed
                              │
Watermark: ────────────► 10  │  (cannot advance past pending range)
                              │
            When [11-20] commits:
            Watermark: ──────────────────────────────────────► 30
```

### Implementation

```
┌─────────────────────────────────────────────────────────────────────────┐
│                    RevisionSequencer Flow                                │
│                                                                         │
│  1. BLOCK ALLOCATION (infrequent - every 100,000 revisions):            │
│     ┌───────────────────────────────────────────────────────────────┐   │
│     │  SELECT nextval('revision_seq')  → returns block end          │   │
│     │  Block start = end - 100000 + 1                               │   │
│     └───────────────────────────────────────────────────────────────┘   │
│                                                                         │
│  2. REVISION ALLOCATION (lock-free fast path):                          │
│     ┌───────────────────────────────────────────────────────────────┐   │
│     │  Atomic CAS on currentBlock to claim N revisions              │   │
│     │  Create in-memory Range record (status=allocated)             │   │
│     └───────────────────────────────────────────────────────────────┘   │
│                                                                         │
│  3. COMMIT/ABANDON (lock-free):                                         │
│     ┌───────────────────────────────────────────────────────────────┐   │
│     │  Atomic status update: Range.Status → committed/abandoned     │   │
│     │  Mark watermarkDirty for background advancement               │   │
│     └───────────────────────────────────────────────────────────────┘   │
│                                                                         │
│  4. ADVANCE (background worker, every 1ms when dirty):                  │
│     ┌───────────────────────────────────────────────────────────────┐   │
│     │  Walk min-heap of ranges, advance past committed/abandoned    │   │
│     │  Update in-memory visibleRevision atomically                  │   │
│     └───────────────────────────────────────────────────────────────┘   │
│                                                                         │
│  5. SYNC TO DB (background worker, every 100ms):                        │
│     ┌───────────────────────────────────────────────────────────────┐   │
│     │  UPDATE revision_watermark SET visible_revision = M           │   │
│     └───────────────────────────────────────────────────────────────┘   │
│                                                                         │
│  6. QUERY: SafeRevision returns in-memory visibleRevision               │
│     ┌───────────────────────────────────────────────────────────────┐   │
│     │  Events with revision <= SafeRevision are safe to deliver     │   │
│     └───────────────────────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────────────────────┘
```

### SafeRevision Calculation

```go
func (s *Store) SafeRevision() int64 {
    watermark := s.watermarkManager.GetVisibleRevision()
    maxCommitted := s.maxCommittedRevision

    // Return the minimum - we can only deliver events up to
    // the point where we're certain all prior events exist
    if watermark < maxCommitted {
        return watermark
    }
    return maxCommitted
}
```

## Snapshot Isolation

All read operations use PostgreSQL's `REPEATABLE READ` isolation level.

### Transaction Isolation Levels

| Level | Dirty Reads | Non-repeatable Reads | Phantom Reads |
|-------|-------------|---------------------|---------------|
| READ UNCOMMITTED | Yes | Yes | Yes |
| READ COMMITTED | No | Yes | Yes |
| **REPEATABLE READ** | No | No | No* |
| SERIALIZABLE | No | No | No |

*PostgreSQL's REPEATABLE READ prevents phantom reads through MVCC.

### Snapshot Behavior

```
┌─────────────────────────────────────────────────────────────────────────┐
│                         Snapshot Timeline                                │
│                                                                         │
│  Time ──────────────────────────────────────────────────────────────►   │
│                                                                         │
│  T1: Snapshot created ───────────────────────────────────────────────   │
│         │                                                               │
│  T2:    │    Write: key=foo, value=bar1 (rev 100)                      │
│         │                                                               │
│  T3:    │    Write: key=foo, value=bar2 (rev 101)                      │
│         │                                                               │
│  T4:    │    Read: key=foo                                             │
│         │         │                                                     │
│         │         └──► Returns value at T1 (not bar1 or bar2)          │
│         │                                                               │
│  T5: Snapshot closed ────────────────────────────────────────────────   │
└─────────────────────────────────────────────────────────────────────────┘
```

### Read Consistency

For a given snapshot:
- All reads see data as of snapshot creation time
- Writes by other transactions are invisible
- The same query returns the same results

## Revision Ordering Guarantees

### Global Ordering

Every event gets a globally unique, monotonically increasing revision number:

```
Instance A: rev 1, rev 2, rev 3
Instance B: rev 4, rev 5
Instance A: rev 6, rev 7
Instance C: rev 8
...
```

Revisions are allocated in ranges to reduce contention:

```
Instance A: allocate [1-1000]     → uses revisions 1, 2, 3, ...
Instance B: allocate [1001-2000]  → uses revisions 1001, 1002, ...
Instance A: allocate [2001-3000]  → uses revisions 2001, 2002, ...
```

### Watch Event Ordering

Events are delivered to watchers in strict revision order:

```
┌─────────────────────────────────────────────────────────────────────────┐
│                     Watch Event Ordering                                 │
│                                                                         │
│  Committed Events:                                                      │
│  ┌─────┐ ┌─────┐ ┌─────┐ ┌─────┐ ┌─────┐ ┌─────┐                       │
│  │rev 1│ │rev 2│ │rev 3│ │rev 4│ │rev 5│ │rev 6│  ...                  │
│  └──┬──┘ └──┬──┘ └──┬──┘ └──┬──┘ └──┬──┘ └──┬──┘                       │
│     │       │       │       │       │       │                           │
│     │       │       │       │       │       │                           │
│  SafeRevision = 4   │       │       │       │                           │
│     │       │       │       ├───────┼───────┘                           │
│     │       │       │       │       │                                   │
│     ▼       ▼       ▼       ▼       │                                   │
│  ┌──────────────────────────────┐   │  (events 5,6 not yet visible)    │
│  │    Watcher receives:        │   │                                   │
│  │    rev 1 → rev 2 → rev 3 → rev 4│                                   │
│  └──────────────────────────────┘   │                                   │
│                                     │                                   │
│  When SafeRevision advances to 6:   │                                   │
│  ┌──────────────────────────────────┴────┐                              │
│  │    Watcher receives: rev 5 → rev 6    │                              │
│  └───────────────────────────────────────┘                              │
└─────────────────────────────────────────────────────────────────────────┘
```

### Within-Revision Ordering

When multiple keys are modified in the same transaction (same revision), they are ordered by key:

```
Transaction at rev 100 modifies: /c, /a, /b

Watch receives:
1. { rev: 100, key: /a }
2. { rev: 100, key: /b }
3. { rev: 100, key: /c }
```

## Multi-Instance Coordination

### Write Coordination

Multiple instances can write concurrently. PostgreSQL ensures:

1. **Atomic transactions**: Each batch commits atomically
2. **Serialization conflicts**: Detected and retried automatically
3. **Revision uniqueness**: Guaranteed by range allocation

```
┌───────────────┐     ┌───────────────┐     ┌───────────────┐
│  Instance A   │     │  Instance B   │     │  Instance C   │
│               │     │               │     │               │
│ Range [1-10]  │     │ Range [11-20] │     │ Range [21-30] │
└───────┬───────┘     └───────┬───────┘     └───────┬───────┘
        │                     │                     │
        │ Write rev 5         │ Write rev 15        │ Write rev 22
        │                     │                     │
        ▼                     ▼                     ▼
┌─────────────────────────────────────────────────────────────────────────┐
│                            PostgreSQL                                    │
│                                                                         │
│  All writes serialized via transactions                                 │
│  Conflicts detected and rolled back                                     │
│  Retry with new revision allocation                                     │
└─────────────────────────────────────────────────────────────────────────┘
```

### Watch Coordination

The Watch Registry coordinates patterns across instances:

```
┌───────────────┐     ┌───────────────┐     ┌───────────────┐
│  Instance A   │     │  Instance B   │     │  Instance C   │
│               │     │               │     │               │
│ Watchers:     │     │ Watchers:     │     │ Watchers:     │
│ - /foo        │     │ - /bar/*      │     │ - /baz        │
│ - /qux/*      │     │               │     │               │
└───────┬───────┘     └───────┬───────┘     └───────┬───────┘
        │                     │                     │
        │ register            │ register            │ discover
        ▼                     ▼                     ▼
┌─────────────────────────────────────────────────────────────────────────┐
│                         Watch Registry (PostgreSQL)                      │
│                                                                         │
│  Pattern: /foo     → Instance A, expires T+1h                           │
│  Pattern: /qux/*   → Instance A, expires T+1h                           │
│  Pattern: /bar/*   → Instance B, expires T+1h                           │
│  Pattern: /baz     → Instance C, expires T+1h                           │
│                                                                         │
│  All instances maintain watch indexes for discovered patterns           │
└─────────────────────────────────────────────────────────────────────────┘
```

## Failure Handling

### Transaction Failures

```
┌─────────────────────────────────────────────────────────────────────────┐
│                    Transaction Failure Handling                          │
│                                                                         │
│  1. Serialization Conflict                                              │
│     → Automatic retry (up to 10 times)                                  │
│     → New revision range allocated on retry                             │
│                                                                         │
│  2. Connection Error                                                    │
│     → Transaction rolled back                                           │
│     → Revision range marked as abandoned                                │
│     → Client receives error, can retry                                  │
│                                                                         │
│  3. Instance Crash                                                      │
│     → Uncommitted transactions rolled back by PostgreSQL                │
│     → Allocated ranges eventually marked abandoned (15s timeout)        │
│     → Watermark manager cleans up stale ranges                          │
└─────────────────────────────────────────────────────────────────────────┘
```

### Range Recovery

Abandoned ranges don't block watermark advancement:

```
Time ─────────────────────────────────────────────────────────────────────►

[1-10]: committed
[11-20]: abandoned (instance crashed)  ←── Marked abandoned after 15s
[21-30]: committed

Watermark advancement:
1. Ranges [1-10] committed → watermark = 10
2. Range [11-20] abandoned → skipped
3. Ranges [21-30] committed → watermark = 30
```

## Comparison with etcd Consistency

| Aspect | etcd | Dovetail |
|--------|------|----------|
| **Consistency Model** | Linearizable | Snapshot Isolation |
| **Write Ordering** | Raft log ordering | Revision counter + watermark |
| **Read Consistency** | Read from leader or serializable | Snapshot at query time |
| **Watch Ordering** | Strict revision order | Strict revision order (via watermark) |
| **Partition Tolerance** | Requires quorum | Depends on PostgreSQL availability |

### When Differences Matter

Dovetail's snapshot isolation vs etcd's linearizability:

- **Read-after-write on different instances**: Dovetail may see stale data until watermark advances
- **Compare-and-swap**: Both guarantee atomicity within a single transaction
- **Watch events**: Both deliver in revision order with no gaps

## Source Code References

| Component | Source File |
|-----------|-------------|
| RevisionSequencer | `server/revision_sequencer.go` |
| Snapshot | `server/snapshot.go` |
| SafeRevision | `server/store.go:SafeRevision()` |
| Transaction | `server/transaction.go` |
