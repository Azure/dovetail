---
title: Watches
sidebar_position: 3
---

# Watches

Watches provide real-time event notifications when keys are created, updated, or deleted. Instead of polling, clients open a long-lived gRPC stream to receive changes as they happen. Dovetail implements the [etcd Watch API](https://etcd.io/docs/v3.5/learning/api/#watch-api).

<img src="/dovetail/img/watch-flow.svg" alt="Watch Flow" style={{maxWidth: '100%', margin: '24px 0'}} />

## Watch Patterns

| Pattern | Description | etcdctl Example |
|---------|-------------|-----------------|
| **Exact key** | Watch a single key | `etcdctl watch /foo` |
| **Prefix** | Watch all keys sharing a prefix | `etcdctl watch --prefix /foo/` |
| **Range** | Watch a key interval | `etcdctl watch /foo/a /foo/z` |

## Watch Options

| Option | Description |
|--------|-------------|
| `start_revision` | Replay events starting from a specific [revision](/concepts/revisions). Useful for resuming after a disconnect. |
| `progress_notify` | Request periodic progress notifications from the server, even when no events occur. |
| `prev_kv` | Include the previous key-value pair in each event. |
| `filters` | Filter events by type: `NOPUT` (only deletions) or `NODELETE` (only puts). |

## Event Types

Every watch event is one of two types:

| Type | Description |
|------|-------------|
| **PUT** | A key was created or updated. |
| **DELETE** | A key was removed. |

## Resuming Watches

Because Dovetail tracks [revisions](/concepts/revisions), a client can resume a watch from the last revision it processed. This makes watches resilient to network interruptions — no events are lost as long as the start revision has not been [compacted](/concepts/compaction).

```bash
# Watch all changes to /foo from revision 100 onward
etcdctl --endpoints=localhost:3379 watch /foo --rev=100
```

If the requested `start_revision` has already been compacted, the watch will fail with an `ErrCompacted` error. See [Compaction](/concepts/compaction) for details.

See the [etcd Watch API documentation](https://etcd.io/docs/v3.5/learning/api/#watch-api) for full protocol details.
