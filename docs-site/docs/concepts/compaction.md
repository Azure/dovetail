---
title: Compaction
sidebar_position: 6
---

# Compaction

Compaction removes superseded [revision](/concepts/revisions) history to reclaim storage. While Dovetail records every mutation as a new revision, keeping this history indefinitely would consume unbounded storage. Compaction permanently discards revisions up to a specified point.

<img src="/dovetail/img/compaction.svg" alt="Compaction" style={{maxWidth: '100%', margin: '24px 0'}} />

## Behavior

When you compact the store to a specific revision:

- All historical events at or before that revision are permanently removed.
- The **latest value** for every key is always preserved, even if its last modification was before the compaction point.
- [Historical reads](/concepts/revisions) at compacted revisions return `ErrCompacted`.
- [Watches](/concepts/watches) cannot start with a `start_revision` older than the compacted revision.

## Manual Compaction

Trigger compaction explicitly via `etcdctl` or the `Compact` API:

```bash
# Compact all revisions up to and including revision 1000
etcdctl --endpoints=localhost:3379 compact 1000
```

You can also compact via `dovetail-ctl`:

```bash
dovetail-ctl --postgres-dsn="..." compact --revision=1000
```

## Automatic Compaction

Dovetail supports automatic periodic compaction. When enabled, it compacts the store at regular intervals, retaining a configurable window of revision history. See the [Configuration](/admin-guide/configuration) guide for details.

## Best Practices

- **Compact regularly** to prevent unbounded revision history growth.
- **Retain enough history** for your watch consumers to reconnect. If a watch client disconnects and the revisions it needs have been compacted, it must re-list all keys instead of resuming from its last revision.
- **Kubernetes workloads** typically compact frequently (every 5 minutes) since the API server can recover from compaction via its watch cache.

See the [etcd Compaction documentation](https://etcd.io/docs/v3.5/op-guide/maintenance/#history-compaction-v3-api-key-value-database) for more details on compaction strategies.
