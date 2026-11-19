---
title: Key-Value Model
sidebar_position: 1
---

# Key-Value Model

Dovetail implements the [etcd v3 gRPC API](https://etcd.io/docs/v3.5/learning/api/), providing compatible Key-Value, Watch, and Lease services. Clients built for etcd — including `etcdctl`, Kubernetes, and K3s — work with Dovetail without modification.

<img src="/img/kv-store.svg" alt="Key-Value Store" style={{maxWidth: '100%', margin: '24px 0'}} />

Keys and values are arbitrary byte sequences. Keys are stored in lexicographical order, which enables efficient prefix and range queries. Most applications use a hierarchical naming convention with `/` as a separator.

## KV Service

The KV service provides operations for reading and writing key-value pairs. See the [etcd KV API documentation](https://etcd.io/docs/v3.5/learning/api/#key-value-api) for full details.

| Operation | Description |
|-----------|-------------|
| **Put** | Create or update a key-value pair. Supports attaching a [lease](/concepts/leases) to a key. |
| **Range** | Retrieve one or more keys. Supports prefix queries, key ranges, revision-based reads, sorting, limits, and count-only or keys-only modes. |
| **DeleteRange** | Remove one or more keys by exact key or range. |
| **Txn** | Atomic compare-and-swap [transactions](/concepts/transactions). Supports nested transactions. |
| **Compact** | Remove superseded [revisions](/concepts/revisions) to reclaim storage. See [Compaction](/concepts/compaction). |

## Watch Service

The Watch service provides event-driven notifications when keys change. See the [etcd Watch API documentation](https://etcd.io/docs/v3.5/learning/api/#watch-api) for full details.

| Operation | Description |
|-----------|-------------|
| **Watch** | Bidirectional stream that sends events for key changes. |
| **WatchCreate** | Start watching a key, prefix, or range from a specific [revision](/concepts/revisions). Supports event filters (`NOPUT`, `NODELETE`) and `PrevKv` to include the previous value. |
| **WatchCancel** | Stop an active watch. |
| **WatchProgress** | Request a progress notification with the current revision. |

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

Dovetail aims for full compatibility with the etcd v3 API for KV, Watch, and Lease operations. The following etcd services are **not supported**:

- **Auth** — Authentication and role-based access control are not implemented. Use TLS client certificates for access control. See [TLS & Security](/admin-guide/tls-security).
- **Cluster** — `MemberList` returns the current instance. Member management operations (add, remove, update, promote) are not applicable since Dovetail instances are stateless.
- **Maintenance** — `Status`, `Snapshot`, and `Alarm` work. `Alarm` always returns an empty list. `Defragment`, `Hash`, `HashKV`, `MoveLeader`, and `Downgrade` return `Unimplemented`.
