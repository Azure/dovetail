---
title: Data Model
sidebar_position: 8
---

# PostgreSQL Data Model

Dovetail stores key history and an index of the latest version separately. For
example, putting `/foo` twice creates two events but leaves a single index entry
for `/foo` pointing at the second event.

<img src="/img/storage-growth.svg" alt="Two puts of the same key leave one latest index entry. The event log holds both values until the older version is no longer needed." />

## Event Log

`kv_events` records puts and deletes. Each event carries the key, value, type,
revision, version and lease metadata, plus a reference to the previous event.
A delete records a tombstone. Events from one transaction can share a revision;
the event ID orders events within it.

## Latest-Value Index

`kv_latest` contains the latest event reference and metadata for each indexed
key, not the value. Writers update the index and append events in the same
PostgreSQL transaction. A read can use the index to filter keys and fetch their
values from `kv_events`. A historical read may need an older version instead.

For a paginated list, use the first response's header revision for subsequent
pages. If compaction overtakes that revision, discard the partial list and
start again. For supported queries, [RangeStream](/developer-guide/etcd-api#rangestream)
lets clients process results incrementally without holding the full list in memory.

## Revision Allocation

The leader reserves revision numbers in PostgreSQL. Committing an event is
separate from publishing the boundary through which clients can read. If a
later write finishes first, publication waits for earlier allocations to be
resolved. A new leader starts beyond the previous reservation, so unused
numbers can produce [gaps](/concepts/revisions).

## Watch Delivery

Each instance uses a shared event-log reader for live delivery. A [watch](/concepts/watches)
that starts in the past or needs to catch up can require additional reads.
Watchers requesting previous values rely on the stored event references.

## Compaction

`kv_compaction` records the oldest revision clients can request. Instances
report their applied boundary in `watch_registry_ack`. [Compaction](/concepts/compaction)
can make old history unavailable before physical cleanup removes the rows.
Cleanup preserves current values and previous versions still needed by retained
history.

New databases on vanilla PostgreSQL 16 or later use revision-range partitions
by default. When retiring an old partition, Dovetail moves events it still needs
to a retained partition. Existing databases keep their original layout, which
can also be hash-partitioned or unpartitioned.

## Leases

`kv_leases` tracks lease IDs, TTLs and expiration state. `kv_key_leases` maps
keys to their [leases](/concepts/leases). Expiration and revocation produce
delete events for keys still attached to the lease.
