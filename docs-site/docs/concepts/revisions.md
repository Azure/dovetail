---
title: Revisions
sidebar_position: 2
---

# Revisions

Every mutation in Dovetail receives a globally unique, monotonically increasing **revision number**. Revisions are the foundation for consistent reads, historical queries, and [watch](/concepts/watches) streams. This model follows [etcd's revision system](https://etcd.io/docs/v3.5/learning/data_model/), with one difference: revisions always increase, but they can skip numbers. Gaps appear when a new leader takes over revision allocation, or when an allocation fails. Don't assume revision N+1 exists.

<img src="/img/revision-timeline.svg" alt="Revision Timeline" style={{maxWidth: '100%', margin: '24px 0'}} />

## Revision Fields

Every key-value pair carries metadata that tracks its lifecycle through revisions:

| Field | Description |
|-------|-------------|
| **Revision** | The global store revision at which a specific event occurred. |
| **CreateRevision** | The revision when this key was created (resets if the key is deleted and re-created). |
| **ModRevision** | The revision of the most recent modification to this key. |
| **Version** | A per-key counter that starts at 1 on creation and increments with each update. Resets to 1 if the key is deleted and re-created. |

## Example

```text
Put /foo = "a"  (rev 1)
  → CreateRevision=1, ModRevision=1, Version=1

Put /foo = "b"  (rev 5)
  → CreateRevision=1, ModRevision=5, Version=2

Delete /foo     (rev 8)
  → key removed

Put /foo = "c"  (rev 10)
  → CreateRevision=10, ModRevision=10, Version=1   # reset on re-create
```

## Historical Reads

Revisions allow you to read the state of the store at any point in its history, as long as the revision has not been [compacted](/concepts/compaction).

```bash
# Current value
etcdctl --endpoints=localhost:3379 get /foo

# Value at revision 5
etcdctl --endpoints=localhost:3379 get /foo --rev=5
```

This matters for distributed systems that need consistent, point-in-time snapshots — for example, Kubernetes uses revision-based reads to implement its watch cache and list operations.

## Revisions and Watches

[Watches](/concepts/watches) use revisions as cursors. A client can start watching from a specific revision to receive all events that occurred after that point. If a client disconnects, it can resume from its last seen revision without missing events.

```bash
# Watch all changes from revision 5 onward
etcdctl --endpoints=localhost:3379 watch /foo --rev=5
```

## Revisions and Compaction

Over time, the revision history grows. [Compaction](/concepts/compaction) removes superseded revisions up to a specified point to reclaim storage. After compaction, historical reads at revisions before the compacted revision will fail.

See the [etcd revisions documentation](https://etcd.io/docs/v3.5/learning/data_model/) for more details on the revision model.
