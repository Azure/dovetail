---
sidebar_position: 1
title: "etcd API Reference"
---

# etcd API Reference

Dovetail implements the **Kubernetes-required subset of the etcd v3.6 gRPC API** on port 3379 by default (configurable via `--port`). It is not a complete implementation of etcd's administrative APIs. Standard etcd clients and `etcdctl` can use the supported operations described below. gRPC and HTTP are multiplexed on the same port.

## Compatibility Contract

| Category | Operations and limits |
| --- | --- |
| Kubernetes storage subset | KV reads and writes, conditional transactions, watches and revision resume, lease grant/renewal/revocation, compaction, and Maintenance Status |
| Additional tooling APIs | Snapshot export, lease inspection/listing, and single-member `MemberList` reporting; these are not all Kubernetes requirements |
| Stub behavior | `Alarm` returns an empty list; it does not provide etcd alarm management |
| Unsupported administrative APIs | Auth, cluster membership mutation, and the Maintenance operations listed below |
| Deferred etcd v3.7 functionality | `KV.RangeStream`; calls return gRPC `Unimplemented` |

The gRPC `Maintenance.Status` response advertises `3.6.12`. Updating upstream etcd Go dependencies does not change this server contract or automatically implement new RPCs. etcd 3.6 and 3.7 clients can use the supported v3.6 operations; a 3.7 client must not assume that `RangeStream` is available. Implementing streaming Range and advertising v3.7 support are separate future work.

The Kubernetes compatibility target is the upstream-supported minor-release window: the current release and the previous two (N through N-2). The pinned compatibility matrix currently exercises **v1.35.8, v1.36.4, and v1.37.0** using authenticated ConfigMap CRUD/watch, coordination Lease renewal, and persistence across API-server restart. Kubernetes coordination Lease objects are not etcd TTL leases. These checks validate the tested storage behavior, not every etcd API or Kubernetes deployment configuration.

:::note CLI protobuf workaround
`dovetail-ctl` links both local and upstream etcd protobuf definitions. It currently requires `GOLANG_PROTOBUF_REGISTRATION_CONFLICT=warn` to avoid a duplicate-registration startup panic. This is a CLI limitation, not a requirement for the main Dovetail server or standalone etcd clients. Snapshot save/status/verify are tested with the CLI workaround; the CLI is not claimed to work without it. Its gRPC snapshot-save command currently has no TLS credential flags, so it cannot authenticate directly to an mTLS endpoint.
:::

## Key-Value (KV) API

The KV API provides operations to manage key-value pairs stored in Dovetail.

### Put
Create or update a key-value pair.
* **Parameters**: `key`, `value`, `lease`, `prev_kv`

### Range (Get)
Retrieve keys and their associated values.
* **Parameters**: `key`, `range_end`, `limit`, `revision`, `sort_order`, `sort_target`, `keys_only`, `count_only`

### DeleteRange
Delete keys matching a key or range.
* **Parameters**: `key`, `range_end`, `prev_kv`

### Compact
Remove historical data up to a specific revision.
* **Parameters**: `revision`

## Watch API

The Watch API allows clients to monitor changes to keys via a bidirectional gRPC stream.

### WatchCreate
Start watching a key or range.
* **Parameters**: `key`, `range_end`, `start_revision`, `progress_notify`, `filters`, `prev_kv`

### WatchCancel
Stop an existing watch stream.

### WatchProgress
Request a progress notification on the watch stream.

### Event Types
* **PUT**: Triggered when a key is created or updated.
* **DELETE**: Triggered when a key is deleted.

## Lease API

The Lease API handles temporary key ownership with a Time-To-Live (TTL).

### LeaseGrant
Create a new lease with a specific TTL.

### LeaseRevoke
Delete a lease and all keys attached to it.

### LeaseKeepAlive
Refresh the TTL of an active lease (bidirectional stream).

### LeaseTimeToLive
Query the remaining TTL for a lease and optionally list attached keys.

### LeaseLeases
List all active leases.

## Transaction API

The Transaction API supports atomic conditional updates.

### Txn
Performs an atomic if/then/else operation.
* **Compare targets**: `VERSION`, `CREATE`, `MOD`, `VALUE`, `LEASE`
* **Compare operators**: `EQUAL`, `NOT_EQUAL`, `GREATER`, `LESS`

## Maintenance API

Administrative operations for querying the Dovetail instance.

### Status
Returns server information including the current revision, database size, and leader/member IDs.
The reported compatibility version is `3.6.12`, independently of the upstream Go client dependency version.

### Alarm
Stub implementation for alarm management. Returns an empty alarm list.

### Snapshot
Streams an etcd-compatible bbolt snapshot to the client. This enables `etcdctl snapshot save` to work directly against Dovetail. See [Backup & Recovery](/admin-guide/backup-recovery) for the full workflow.

:::note Unsupported Operations
The following Maintenance API operations are **not implemented** in Dovetail: `Defragment`, `Hash`, `HashKV`, `MoveLeader`, and `Downgrade`. Calls to these will return `Unimplemented`.
:::

## Cluster API

### MemberList
Returns a single-member cluster list with the current Dovetail instance. This provides compatibility with clients that expect a cluster membership response.

:::note Unsupported Operations
The following Cluster API operations are **not implemented**: `MemberAdd`, `MemberRemove`, `MemberUpdate`, and `MemberPromote`.
:::

## Auth API

:::note Not Implemented
The Auth API is **not registered** in Dovetail. Authentication and authorization should be handled at the network/TLS layer. See the [TLS & Security](/admin-guide/tls-security) guide for mTLS-based client authentication.
:::

## HTTP Endpoints

Dovetail provides HTTP endpoints on the same port as gRPC for health and version discovery.

### Health
`GET /health`
* **Response**: `{"health":"true"}`

### Version
`GET /version`
* **Response**: `{"etcdserver":"3.5.0","etcdcluster":"3.5.0"}`

This legacy HTTP value differs from gRPC Status (`3.6.12`). The discrepancy is known and remains unchanged; use the compatibility contract above rather than inferring additional capabilities from either version string.

## Protocol Notes

* **gRPC**: Default port is 3379, configurable via `--port`.
* **HTTP**: Available on the same port as gRPC (multiplexed via cmux).
* **Security**: Supports both TLS and mutual TLS (mTLS) for secure communication.
