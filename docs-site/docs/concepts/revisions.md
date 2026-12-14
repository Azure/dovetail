---
title: Revisions
sidebar_position: 2
---

# Revisions

A **revision** identifies a point in the history of a store. A transaction can change several keys at one revision. Revisions increase, but not every number has an event: a write can abort, a watch can allocate a start fence, or a new leader can retire unused numbers from a reservation. On a fresh database the initial revision is 1 and the first allocation starts at 2.

<img src="/img/revision-timeline.svg" alt="Revision Timeline" style={{maxWidth: '100%', margin: '24px 0'}} />

## Revision Fields

A range response has a header revision. Each key has its own creation and modification revisions, which can be older than that header.

| Field | Description |
|-------|-------------|
| **Header.Revision** | For a unary range read, the acquired store revision, even when the request asks for older data. |
| **CreateRevision** | The revision when this key was created (resets if the key is deleted and re-created). |
| **ModRevision** | The revision of the most recent modification to this key. |
| **Version** | A per-key counter that starts at 1 on creation and increments with each update. Resets to 1 if the key is deleted and re-created. |

## Example

```text
Put /foo = "a"  (rev 2)
  → CreateRevision=2, ModRevision=2, Version=1

Put /foo = "b"  (rev 5)
  → CreateRevision=2, ModRevision=5, Version=2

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

## Revisions and Watches

[Watches](/concepts/watches) use revisions as cursors. A positive start revision is **inclusive**: starting at 5 includes matching events at 5. After fully processing revision 5, resume at 6. If you processed only part of revision 5, restarting at 6 could skip events. If the required history is no longer available, take a fresh snapshot and start watching from the snapshot revision plus one.

```bash
# Watch all changes from revision 5 onward
etcdctl --endpoints=localhost:3379 watch /foo --rev=5
```

## Revisions and Compaction

Over time, the revision history grows. [Compaction](/concepts/compaction) sets a lower bound on history. Reads below the compacted revision fail; reads at the boundary are still allowed.

See the [etcd revisions documentation](https://etcd.io/docs/v3.5/learning/data_model/) for more details on the revision model.
