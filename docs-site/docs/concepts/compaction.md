---
title: Compaction
sidebar_position: 6
---

# Compaction

Compaction removes superseded [revision](/concepts/revisions) history to reclaim storage. While Dovetail records every mutation as a new revision, keeping this history indefinitely would consume unbounded storage. Compaction permanently discards revisions up to a specified point.

<img src="/img/compaction.svg" alt="Compaction" style={{maxWidth: '100%', margin: '24px 0'}} />

## Behavior

When you compact the store to a specific revision:

- [Historical reads](/concepts/revisions) below that revision return `ErrCompacted`. A read at exactly the compaction revision still works.
- The **latest value** for every key is always kept, even if its last change was before the compaction point. When a later change needs it for `prev_kv`, the value before that change is kept too.
- Old events are deleted later by a background worker, not during the `Compact` call. The call returns as soon as the new compaction point is saved. The `physical` option has no effect.
- [Watches](/concepts/watches) cannot start with a `start_revision` older than the compacted revision.

## Manual Compaction

Trigger compaction explicitly via `etcdctl` or the `Compact` API:

```bash
# Compact history below revision 1000
etcdctl --endpoints=localhost:3379 compact 1000
```

`dovetail-ctl` has no compact command. To see the current compaction state, read it from the database:

```bash
GOLANG_PROTOBUF_REGISTRATION_CONFLICT=warn dovetail-ctl db compaction status --dsn="..."
```

See the [dovetail-ctl reference](/developer-guide/dovetail-ctl) for why the environment variable is needed.

## Automatic Compaction

Automatic compaction is on by default. Every `--compaction-interval` (default `1s`), Dovetail moves the compaction point to the current revision minus `--compaction-gap` (default `100000`). Set `--compaction-interval` to a negative value to turn it off. This also stops the background deletion of old events, including after a manual `Compact`. See the [Configuration](/admin-guide/configuration) guide for details.

Automatic advancement also samples a **local active-watch delivery bound**. Each
registered watch has an inclusive certificate `S`, limited by the store's safe
revision, completed producer scanning, and outstanding queued or in-flight
deliveries. Dequeue alone does not complete a delivery. The automatic candidate
is capped at the minimum `S` across registered watches, without subtracting one.
An active bound of zero prevents advancement; no registered watches impose no
watcher cap. An already persisted compaction revision is never moved backward.

This accounting assumes a **complete and correctly selected event source**. It
does not fix watch registration races or index-coverage/selection defects. The
bound is local to this instance's active registrations, not a global
multi-instance retention guarantee, a client ACK, or proof of client processing.
It provides no guarantee after unregister (including a reconnect/retry window),
cannot restore already compacted history, does not constrain explicit `Compact`
requests, and does not certify `PrevKV` content correctness.

The admin `watcher_cap_revision` field reports the effective inclusive local cap,
not an enqueue cursor. Its existing numeric schema cannot distinguish an active
zero bound from no known cap; the dashboard labels zero accordingly. Custom
integrations without the optional delivery-bound callback retain the legacy
positive enqueue-cursor-minus-one fallback, not the delivery-certificate semantics.

## Best Practices

- **Compact regularly** to prevent unbounded revision history growth.
- **Retain enough history** for your watch consumers to reconnect. If a watch client disconnects and the revisions it needs have been compacted, it must re-list all keys instead of resuming from its last revision.
- **Kubernetes workloads** typically compact frequently (every 5 minutes) since the API server can recover from compaction via its watch cache.

See the [etcd Compaction documentation](https://etcd.io/docs/v3.5/op-guide/maintenance/#history-compaction-v3-api-key-value-database) for more details on compaction strategies.
