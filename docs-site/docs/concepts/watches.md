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

See [watch metrics and benchmark options](/admin-guide/monitoring#watch-metrics)
for the distinction between active subscriptions, open streams, and stale client
response channels.

See the [etcd Watch API documentation](https://etcd.io/docs/v3.5/learning/api/#watch-api) for full protocol details.
