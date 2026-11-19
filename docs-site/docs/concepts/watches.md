---
title: Watches
sidebar_position: 3
---

# Watches

Watches provide real-time event notifications when keys are created, updated, or deleted. Instead of polling, clients open a long-lived gRPC stream to receive changes as they happen. Dovetail implements the [etcd Watch API](https://etcd.io/docs/v3.5/learning/api/#watch-api).

<img src="/img/watch-flow.svg" alt="Watch Flow" style={{maxWidth: '100%', margin: '24px 0'}} />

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
| `fragment` | Split very large responses into several messages. |

Leave `watch_id` at `0` so the server picks the ID. A create request with a non-zero `watch_id` gets no response.

## Event Types

Every watch event is one of two types:

| Type | Description |
|------|-------------|
| **PUT** | A key was created or updated. |
| **DELETE** | A key was removed. |

## Resuming Watches

Because Dovetail tracks [revisions](/concepts/revisions), a client can resume a watch from the appropriate revision after its last fully processed revision. Recovery requires the needed history to remain available and assumes a complete, correctly selected event source; an uncompacted start revision alone does not establish source or index coverage.

```bash
# Watch all changes to /foo from revision 100 onward
etcdctl --endpoints=localhost:3379 watch /foo --rev=100
```

If the requested `start_revision` has already been compacted, the watch will fail with an `ErrCompacted` error. See [Compaction](/concepts/compaction) for details.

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
Read a fresh snapshot and start a new watch from the appropriate revision instead.
Historical replay failures remain watch-local cancellations rather than live-stall
RPC failures.

An in-flight gRPC send that exceeds the server's five-second send deadline fails
the stream with `DeadlineExceeded`. The watchdog scans once per second, so this
is not an exact five-second wall-clock cutoff. This send deadline is distinct
from the live delivery stall detector and from a benchmark's watch startup
timeout. Successful server send completion is not an acknowledgement of client
application receipt or processing.

While a watch remains registered, its inclusive local delivery certificate `S`
caps [automatic compaction](/concepts/compaction#automatic-compaction). The
certificate accounts for producer completion and queued/in-flight obligations,
and is limited by the store's safe revision. An enqueue cursor or an empty queue
alone is not delivery completion. Active zero is a real cap, distinct from no
registered watches.

This mechanism assumes a complete and correctly selected event source; it does
not fix registration or index-coverage defects. It is not a client ACK, a global
multi-instance guarantee, or a guarantee of retention after unregister, including
the retry window before a watch reconnects. It cannot undo already persisted
compaction, constrain explicit `Compact` requests, or certify `PrevKV` content.
Successful recovery with compaction artificially held fixed during retry does
not demonstrate reconnect retention.

See [watch metrics and benchmark options](/admin-guide/monitoring#watch-metrics)
for the distinction between active subscriptions, open streams, and stale client
response channels.

See the [etcd Watch API documentation](https://etcd.io/docs/v3.5/learning/api/#watch-api) for full protocol details.
