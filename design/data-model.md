# PostgreSQL data model

The [schema](../backend/postgres/schema.go) separates key history from the
latest-key index. A namespace uses the relations resolved through the database
role's search path. [Fencing checks](../backend/postgres/revision_schema.go)
require protected tables to resolve in the same schema.

```text
kv_latest (key → event reference and metadata) → kv_events (versions and values)
kv_key_leases (key → lease ID)                → kv_leases (TTL and expiry)
kv_compaction (logical boundary)               → watch_registry_ack (peer progress)
```

These arrows describe lookups, not foreign-key constraints.

## Events and latest state

A put appends a version; a delete appends a tombstone. Events include a key,
value, type, create and modification revisions, version, lease ID and previous
event reference. Several events can share a revision. The pair `(revision,
event_id)` orders them for replay. Recreating a deleted key starts a new create
revision and version 1.

`kv_latest` stores an event reference and metadata, **not the value**. A write
updates it in the same transaction as the event insert. Reads can filter on
metadata before fetching values from `kv_events`. Historical queries need the
version at the requested boundary, not necessarily the one referenced by
`kv_latest`. A delete can leave a tombstone in the index until cleanup.

The server also uses [packed entries](../server/revision_encoding.go) when
[processing transaction operations](../server/txn_handlers.go). Accessors read
metadata and byte slices from an encoded entry. This is an in-process
representation, not the on-disk PostgreSQL schema.

## Layout and retention

The backend recognizes ordinary, hash-partitioned and range-partitioned event
tables. Existing databases keep their layout. New vanilla PostgreSQL databases
use the [range layout](../backend/postgres/events_partitions.go) from version
16 by default. The live tier has revision-range leaves. The retained tier holds
events that must survive [retirement](../backend/postgres/events_retirement.go)
of a leaf. The primary key includes `tier`; `prev_revision` accompanies the
previous event ID so a lookup can target its revision range.

`kv_compaction` records the logical history boundary. Each instance heartbeats
its `watch_registry_ack` row and reports the boundary it has applied. This is
peer progress, not an acknowledgement from each watch client. Background
cleanup removes obsolete rows while preserving current versions and previous
values needed by retained history. See [compaction](server.md#watch-delivery-and-compaction).

## Leases and cluster identity

`kv_leases` records lease IDs, TTLs and expiration state. `kv_key_leases`
associates keys with leases. Revoke and expiry processing use those mappings to
find keys to delete. `cluster_metadata` stores the cluster ID reported to
clients. These client leases are distinct from the leader's authority to
allocate revisions.

## Revision metadata

| Relation | Role in the [fencing protocol](consistency.md) |
| --- | --- |
| `cluster_leader` | Claim, instance address, heartbeat and readiness |
| `revision_epoch` | Current epoch and owner; coordinates activation with guarded writers |
| `revision_admission` | Claim and open/closed state for admission |
| `revision_allocator` | Floor and upper reservation bound for an epoch and owner |
| `revision_watermark` | Visible revision and the authority that published it |

Offline initialization accounts for existing high-water marks, including the
legacy `revision_seq`. Runtime reservations use `revision_allocator`, not
`nextval()` on that sequence.
