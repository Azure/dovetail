---
sidebar_position: 1
title: "etcd API Reference"
---

# etcd API Reference

Dovetail implements the **Kubernetes-required subset of the etcd v3.6 gRPC API**, plus the v3.7 `KV.RangeStream` RPC, on port 3379 by default (configurable via `--port`). It is not a complete implementation of etcd's administrative APIs. Standard etcd clients and `etcdctl` can use the supported operations described below. gRPC and HTTP are multiplexed on the same port.

## Compatibility Contract

| Category | Operations and limits |
| --- | --- |
| Kubernetes storage subset | KV reads and writes, conditional transactions, watches and revision resume, lease grant/renewal/revocation, compaction, and Maintenance Status |
| Additional tooling APIs | Snapshot export, lease inspection/listing, and single-member `MemberList` reporting; these are not all Kubernetes requirements |
| Stub behavior | `Alarm` returns an empty list; it does not provide etcd alarm management |
| Unsupported administrative APIs | Auth, cluster membership mutation, and the Maintenance operations listed below |
| Additional etcd v3.7 capability | `KV.RangeStream` for server-streaming KV reads; see limits below |

The gRPC `Maintenance.Status` response still advertises `3.6.12`. That version does not hide or disable `KV.RangeStream`, nor does supporting `RangeStream` imply general etcd v3.7 support. etcd 3.6 and 3.7 clients can use the supported v3.6 operations, including unary `KV.Range`; clients with the v3.7 API can also call `KV.RangeStream` on the same gRPC connection.

The Kubernetes compatibility target is the upstream-supported minor-release window: the current release and the previous two (N through N-2). The pinned compatibility matrix is configured for **v1.35.8, v1.36.4, and v1.37.0**, with authenticated ConfigMap CRUD/watch, coordination Lease renewal, and persistence across API-server restart. On v1.37.0 it runs with `EtcdRangeStream` explicitly enabled and disabled. A storage-backed ConfigMap list must succeed and the API server's etcd request metrics must show the expected streaming or unary path both before and after restart. Kubernetes coordination Lease objects are not etcd TTL leases. These checks cover the tested storage behavior, not every etcd API or Kubernetes deployment configuration.

:::note CLI protobuf workaround
`dovetail-ctl` links both local and upstream etcd protobuf definitions. It currently requires `GOLANG_PROTOBUF_REGISTRATION_CONFLICT=warn` to avoid a duplicate-registration startup panic. This is a CLI limitation, not a requirement for the main Dovetail server or standalone etcd clients. Snapshot save/status/verify are tested with the CLI workaround; the CLI is not claimed to work without it. Its gRPC snapshot-save command currently has no TLS credential flags, so it cannot authenticate directly to an mTLS endpoint.
:::

## Key-Value (KV) API

The KV API provides operations to manage key-value pairs stored in Dovetail.

### Put
Create or update a key-value pair.
* **Parameters**: `key`, `value`, `lease`, `prev_kv`, `ignore_value`, `ignore_lease`
* **Size limit**: the key plus value can be at most `--max-request-bytes` (default 1.5 MiB). Larger requests fail with `InvalidArgument` ("request is too large").

### Range (Get)
Retrieve keys and their associated values.
* **Parameters**: `key`, `range_end`, `limit`, `revision`, `sort_order`, `sort_target`, `serializable`, `keys_only`, `count_only`, `min_mod_revision`, `max_mod_revision`, `min_create_revision`, `max_create_revision`
* **Response size limit**: set `--max-range-response-bytes` to cap the size of a Range response. The default is `0`, which means no limit. A response over the limit fails with `ResourceExhausted`.

### RangeStream
Reads a key or range as a stream of responses in ascending key order. It supports point and interval reads, `revision` (including historical reads), `limit`, `serializable`, `keys_only`, and `count_only`. Use unary `KV.Range` for custom sorts or nonzero min/max modification or creation revision filters; `RangeStream` returns `Unimplemented` for those options. A non-key sort target is a custom sort even with `sort_order=NONE`: etcd v3.7.3 accepts that combination but can reorder rows within a page, which is unsafe for a key-based continuation cursor and can cause dropped or duplicate results.

* **Completion**: the final response carries the header, count, and `more` flag. Clients should read through successful EOF; a stream can fail after delivering some rows.
* **Size and concurrency**: Dovetail targets 1 MiB per frame and enforces a 16 MiB hard maximum per frame. Reads share the existing database query admission limits, but slow receivers do not hold a query slot. There is no RangeStream-specific active-call or aggregate response size cap. The unary `--max-range-response-bytes` setting does not cap `RangeStream`.
* **Database reads**: each page uses its own database read timeout, not a timeout for the whole stream. The stream still observes client cancellation and deadlines. Dovetail reads pages at the same logical revision but never holds a PostgreSQL snapshot across a gRPC send. If compaction removes the pinned revision before a later page can read it, the stream fails.

### DeleteRange
Delete keys matching a key or range.
* **Parameters**: `key`, `range_end`, `prev_kv`
* **Limit**: one call deletes at most `--max-delete-range` keys (default 100000). If more keys match, only the first N in key order are deleted. The call still succeeds and `deleted` shows N. To delete more, repeat the call until `deleted` is 0. Set the flag to `0` for no limit.

### Compact
Remove historical data below a specific revision.
* **Parameters**: `revision`, `physical` (accepted but has no effect)

The call returns once the new compaction point is saved. Old events are deleted later in the background. See [Compaction](/concepts/compaction).

## Watch API

The Watch API allows clients to monitor changes to keys via a bidirectional gRPC stream.

### WatchCreate
Start watching a key or range.
* **Parameters**: `key`, `range_end`, `start_revision`, `progress_notify`, `filters`, `prev_kv`, `fragment`
* Leave `watch_id` at `0` so the server picks the ID. A create request with a non-zero `watch_id` gets no response.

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
Create a new lease with a specific TTL. The server always picks the lease ID. An ID set in the request is ignored.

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
* Each compare checks only its single `key`. A `range_end` on a compare is ignored.
* The Put operations in both branches count toward `--max-request-bytes` together (key plus value sizes).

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

The member's client URL is always `http://localhost:<port>`, not the address you connected to. Turn off endpoint auto-sync in your client (for the Go client, leave `AutoSyncInterval` at `0` and don't call `Sync`). Otherwise the client may replace your endpoints with `localhost`.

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
