---
title: Key-Value Model
sidebar_position: 1
---

# Key-Value Model

Dovetail exposes a [subset of the etcd v3 gRPC API](/developer-guide/etcd-api) for key-value operations, watches, and leases. Point clients such as `etcdctl` at the Dovetail endpoint (default port `3379`).

<img src="/img/kv-store.svg" alt="Key-Value Store" style={{maxWidth: '100%', margin: '24px 0'}} />

Keys and values are byte sequences. A range includes its start key and excludes its end key in lexicographic byte order. `/` is a naming convention, not a directory separator: the prefix `/app/` matches `/app/config` but not `/application`.

A fresh store starts at [revision](/concepts/revisions) **1**, before any writes. An immediate first put gets revision **2**. Revisions can skip numbers, and multiple keys can share a revision: all writes in a transaction, all deletions in one `DeleteRange`, or all deletions for one revoked or expired lease. A key's `version` starts at 1, increases on update, and resets to 1 on re-creation.

## KV Service

The KV service provides operations for reading and writing key-value pairs. See the [etcd KV API documentation](https://etcd.io/docs/v3.5/learning/api/#key-value-api) for full details.

| Operation | Description |
|-----------|-------------|
| **Put** | Create or update a key-value pair. Supports attaching a [lease](/concepts/leases) to a key. |
| **Range** | Retrieve one or more keys. Supports prefix queries, key ranges, revision-based reads, sorting, limits, and count-only or keys-only modes. |
| **RangeStream** | Stream reads in ascending key order using the v3.7 API. See [stream limits](/developer-guide/etcd-api#rangestream). |
| **DeleteRange** | Remove a key or range, up to `--max-delete-range` keys per operation (default `100000`). |
| **Txn** | Atomic compare-and-swap [transactions](/concepts/transactions). Supports nested transactions. |
| **Compact** | Remove superseded [revisions](/concepts/revisions) to reclaim storage. See [Compaction](/concepts/compaction). |

## Watch Service

The Watch service provides event-driven notifications when keys change. See the [etcd Watch API documentation](https://etcd.io/docs/v3.5/learning/api/#watch-api) for full details.

| Operation | Description |
|-----------|-------------|
| **Watch** | Bidirectional stream that sends events for key changes. |
| **WatchCreate** | Start watching a key, prefix, or range from a specific [revision](/concepts/revisions). Supports event filters (`NOPUT`, `NODELETE`) and `PrevKv` to include the previous value. |
| **WatchCancel** | Stop an active watch. |
| **WatchProgress** | Request progress through a revision safe for the subscriptions on the stream. |

For more on how watches work, see [Watches](/concepts/watches).

## Lease Service

The Lease service manages time-to-live (TTL) based expiration for keys. See the [etcd Lease API documentation](https://etcd.io/docs/v3.5/learning/api/#lease-api) for full details.

| Operation | Description |
|-----------|-------------|
| **LeaseGrant** | Create a lease with a given TTL. |
| **LeaseRevoke** | Revoke a lease and delete all attached keys. |
| **LeaseKeepAlive** | Bidirectional stream to renew a lease's TTL. |
| **LeaseTimeToLive** | Query the remaining TTL and attached keys for a lease. |
| **LeaseLeases** | List all active leases. |

For more on leases, see [Leases](/concepts/leases).

## Compatibility Notes

Administrative APIs have the following limits:

- **Auth** — Authentication and role-based access control are not implemented. Use TLS client certificates for access control. See [TLS & Security](/admin-guide/tls-security).
- **Cluster** — `MemberList` reports only the current instance. Add, remove, update, and promote are unsupported.
- **Maintenance** — `Status`, `Snapshot`, and `Alarm` work. `Alarm` always returns an empty list. `Defragment`, `Hash`, `HashKV`, `MoveLeader`, and `Downgrade` return `Unimplemented`.
