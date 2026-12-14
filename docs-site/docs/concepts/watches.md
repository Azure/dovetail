---
title: Watches
sidebar_position: 3
---

# Watches

Watches provide real-time event notifications when keys are created, updated, or deleted. Instead of polling, clients open a long-lived gRPC stream to receive changes as they happen. Dovetail implements the [etcd Watch API](https://etcd.io/docs/v3.5/learning/api/#watch-api).

<img src="/img/watch-flow.svg" alt="Watch Flow" style={{maxWidth: '100%', margin: '24px 0'}} />

## Watch Patterns

Set `ETCDCTL_ENDPOINTS=localhost:3379` in your environment for a local plaintext server. For mTLS, use the [etcdctl configuration](/developer-guide/etcdctl#configuration).

| Pattern | Description | etcdctl Example |
|---------|-------------|-----------------|
| **Exact key** | Watch a single key | `etcdctl watch /foo` |
| **Prefix** | Watch all keys sharing a prefix | `etcdctl watch --prefix /foo/` |
| **Range** | Watch a key interval | `etcdctl watch /foo/a /foo/z` |

## Watch Options

| Option | Description |
|--------|-------------|
| `start_revision` | Zero starts a new live watch. A positive revision is an inclusive lower bound. |
| `progress_notify` | Request periodic progress notifications from the server, even when no events occur. |
| `prev_kv` | Request the previous key-value pair when available. A creation has no previous value. |
| `filters` | Filter events by type: `NOPUT` (only deletions) or `NODELETE` (only puts). |
| `fragment` | Allow large revisions to span multiple messages. An individual event is never split. |

Leave `watch_id` at `0` so the server picks the ID. A create request with a non-zero `watch_id` gets no response.

## Event Types

Every watch event is one of two types:

| Type | Description |
|------|-------------|
| **PUT** | A key was created or updated. |
| **DELETE** | A key was removed. |

## Start revision and replay

With `start_revision=0`, Dovetail allocates a revision fence ordered after writes already acknowledged across instances. The `Created` header reports the higher of the fence and the local safe revision. Delivery starts **after** that floor, even if the local instance is catching up. The fence can consume a revision without producing a key event.

With a positive start `R`, the watch includes matching events **at** `R`. `Created` confirms registration, not completion of replay. If `R` is already committed locally but not yet safe to read, replay waits for the safe revision to catch up. A future start joins live delivery with the lower bound still in effect.

Replay reads history in pages up to a fixed safe revision per pass. The cursor includes both revision and event ID so a page can end partway through a transaction. After catch-up, the live reader continues from that cursor. With `progress_notify`, Dovetail queues a progress marker behind replayed events. Progress reflects completed delivery and can lag the current store revision.

## Resuming Watches

For a list followed by a watch, read the current range and start at the **response header revision plus one**. For a reconnect, use the last fully processed revision plus one. This is a lower bound; the exact number need not exist.

Several events can share a revision. An event response header reports the highest `mod_revision` in the batch. With fragmentation enabled, wait for the final `fragment=false` response before checkpointing. If delivery stops mid-revision, replay that revision inclusively and handle repeated events.

```bash
# Watch all changes to /foo from revision 100 onward
etcdctl --endpoints=localhost:3379 watch /foo --rev=100
```

If the start is below the [compaction point](/concepts/compaction), the server sends `Created` followed by a cancellation with `CompactRevision` (reported as `ErrCompacted` by the Go client). Starting exactly at the compaction point is allowed.

## Slow Consumers and Stream Failures

One gRPC Watch stream can carry many logical subscriptions. A terminal live
delivery stall fails the owning RPC with `Unavailable`, rather than sending a
watch-local canceled response. This lets the etcd v3 client retry the stream and
resume its subscriptions from its tracked revisions while their contexts remain
active. Every subscription on that stream is affected, not only the stalled
watch. Custom clients must implement retry/resume themselves; recovery still
depends on the required history remaining available.

Compaction is different: a canceled response with `CompactRevision` is terminal
for that subscription. Retrying the same compacted revision cannot recover it.
Re-list the watched range and restart at the new header revision plus one.
Replay scan failures or delivery-capacity timeouts normally cancel only the
affected watch. Without fragmentation, a revision exceeding the watch response
limit (`--max-request-bytes` plus 512 KiB, normally 2 MiB) also cancels that
watch. Recreate it with fragmentation enabled. Once a partial fragment is sent,
canceling its watch before the final piece fails the stream with `Unavailable`.

An in-flight gRPC send that exceeds the server's five-second send deadline fails
the stream with `DeadlineExceeded`. The watchdog scans once per second, so this
is not an exact five-second wall-clock cutoff. An open partial revision also
has a 30-second completion deadline. Successful server send completion is not an acknowledgement of client
application receipt or processing.

While a watch remains registered, its inclusive local delivery certificate `S`
caps [automatic compaction](/concepts/compaction#automatic-compaction). The
certificate accounts for producer completion and queued/in-flight obligations,
and is limited by the store's safe revision. An enqueue cursor or an empty queue
alone is not delivery completion. Active zero is a real cap, distinct from no
registered watches.

This local cap does not cover reconnect gaps, explicit `Compact` requests or
automatic advances by other instances. Peer acknowledgements confirm application
of the compaction marker, not watch delivery.

See [watch metrics and benchmark options](/admin-guide/monitoring#watch-metrics)
for the distinction between active subscriptions, open streams, and stale client
response channels.

See the [etcd Watch API documentation](https://etcd.io/docs/v3.5/learning/api/#watch-api) for full protocol details.
