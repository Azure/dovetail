---
title: Compaction
sidebar_position: 6
---

# Compaction

Compaction sets the oldest [revision](/concepts/revisions) clients can read or replay. Background cleanup can then reclaim storage used by superseded events. A revision can contain several events, for example from one transaction or range delete.

<img src="/img/compaction.svg" alt="Compaction" style={{maxWidth: '100%', margin: '24px 0'}} />

## Behavior

When you compact the store to a specific revision:

- [Historical reads](/concepts/revisions) below that revision return `ErrCompacted`. A read at exactly the compaction revision still works.
- The **latest value** for every key is always kept, even if its last change was before the compaction point. When a later change needs it for `prev_kv`, the value before that change is kept too.
- The `Compact` call waits for logical compaction, not row deletion. The `physical` option has no effect.
- [Watches](/concepts/watches) cannot start with a `start_revision` older than the compacted revision.

## Manual Compaction

Choose a revision above the current compaction point and no higher than the current store revision. A nonpositive or already compacted target returns `ErrCompacted`; a future target returns `ErrFutureRev`.

```bash
# Compact history below revision 1000
etcdctl --endpoints=localhost:3379 compact 1000
```

Dovetail commits the marker, broadcasts the change, then waits for every live peer to report an applied compaction revision at least as high as the target. This includes instances without watches. Peers normally heartbeat every 10 seconds; a heartbeat less than an hour old counts as live. An acknowledgement confirms that the peer applied the marker, not that its watch clients processed their events.

The explicit operation has a 10-second budget, subject to the caller's deadline. **A wait timeout or peer-query error can occur after commit.** The marker stays advanced and retrying the same target may return `ErrCompacted`. To inspect the stored marker, use `dovetail-ctl` (it has no compact command):

```bash
GOLANG_PROTOBUF_REGISTRATION_CONFLICT=warn dovetail-ctl db compaction status --dsn="..."
```

See the [dovetail-ctl reference](/developer-guide/dovetail-ctl) for why the environment variable is needed.

## Automatic Compaction

Automatic compaction is on by default. Every `--compaction-interval` (default `1s`), the worker runs row cleanup and considers advancing the marker to the current revision minus `--compaction-gap` (default `100000`). A negative interval disables both automatic advancement and this worker's row cleanup, including after a manual `Compact`. See [Configuration](/admin-guide/configuration).

Automatic advancement also samples a **local active-watch delivery bound**. Each
registered watch has an inclusive certificate `S`, limited by the store's safe
revision, completed producer scanning, and outstanding queued or in-flight
deliveries. Dequeue alone does not complete a delivery. The automatic candidate
is capped at the minimum `S` across registered watches, without subtracting one.
An active bound of zero prevents advancement; no registered watches impose no
watcher cap. An already persisted compaction revision is never moved backward.

The cap covers only watches registered on the instance proposing the advance.
Peer acknowledgements do not combine these caps across instances. An explicit
`Compact`, an advance by another instance, or an advance during a reconnect
can therefore overtake a consumer. Server send completion does not confirm
client processing.

The admin `watcher_cap_revision` field reports the effective inclusive local cap,
not an enqueue cursor. Its existing numeric schema cannot distinguish an active
zero bound from no known cap; the dashboard labels zero accordingly. Custom
integrations without the optional delivery-bound callback retain the legacy
positive enqueue-cursor-minus-one fallback, not the delivery-certificate semantics.

## Best Practices

- **Compact regularly** to prevent unbounded revision history growth.
- **Retain enough history** for watch consumers to reconnect. If the next required revision has been compacted, re-list the watched range and [restart the watch](/concepts/watches#resuming-watches) from the list header revision plus one.

See the [etcd Compaction documentation](https://etcd.io/docs/v3.5/op-guide/maintenance/#history-compaction-v3-api-key-value-database) for more details on compaction strategies.
