---
sidebar_position: 9
title: Maintenance
---

# Maintenance Guide

This guide describes routine maintenance tasks to keep Dovetail running smoothly.

## Compaction

Compaction removes old revisions from the database to reclaim storage space. Dovetail does this on its own. You don't need to schedule it.

### How Compaction Works

A background worker runs every `--compaction-interval` (default `1s`). Each time, it moves the compaction point forward so that the most recent `--compaction-gap` revisions (default `100000`) are kept. Revisions older than that are no longer readable, and the rows are deleted in small batches in the background.

For each key, compaction keeps the current value and the value just before it, so watches and requests that ask for `prev_kv` still get the previous value.

Set `--compaction-interval` to a negative value to turn the background worker off. Only do this while you investigate a problem; without it, old revisions pile up.

### Manual Compaction

Manual compaction is optional. Use it if you want to drop history sooner than the background worker would. Use `etcdctl` to trigger a compaction.

```bash
# Get the current revision
current=$(etcdctl endpoint status --write-out=json | jq '.[0].Status.header.revision')

# Compact to current revision minus 10,000 to keep some history
compact_to=$((current - 10000))
etcdctl compact $compact_to
```

### Best Practices

| Setting | Recommendation |
|:---|:---|
| **Retention** | Set `--compaction-gap` so you keep enough history for clients to reconnect after a short disconnect. The default keeps 100,000 revisions. |
| **Manual compaction** | Not needed for normal operation. If you run it, do it during low-traffic periods. |

### Storage Reclamation

Compaction marks data for deletion, but PostgreSQL reclaims the disk space later. Autovacuum usually handles this automatically. If you need to free space immediately, you can run a manual vacuum.

```sql
-- Reclaim space for the events table
VACUUM FULL kv_events;
```

**Note**: `VACUUM FULL` locks the table. Don't run this on a live production instance if you need 100% availability.

## Automated PostgreSQL Maintenance

Dovetail includes a built-in maintenance worker that automatically runs VACUUM, ANALYZE, and REINDEX based on table statistics. It is on by default. To turn it off:

```bash
dovetail --pg-maintenance-enabled=false ...
```

The worker evaluates tables on a configurable interval (`--pg-maintenance-interval`, default 5m) and takes action when thresholds are exceeded:

- **VACUUM** fires when dead tuples exceed `--pg-dead-tuple-threshold` (default 10,000) **and** the dead/live ratio exceeds `--pg-dead-tuple-ratio` (default 0.05), respecting `--pg-vacuum-cooldown` (default 30m).
- **ANALYZE** fires when table statistics are stale, respecting `--pg-analyze-cooldown` (default 1h).
- **REINDEX** fires when estimated index bloat exceeds `--pg-index-bloat-threshold` (default 0.3), respecting `--pg-reindex-cooldown` (default 24h).

Each action type has a cooldown to prevent repeated operations on the same table or index. A time budget (`--pg-maintenance-time-budget`, default 60s) caps how long a single cycle can run.

To restrict maintenance to off-peak hours, set a maintenance window:

```bash
--pg-maintenance-window="02:00-06:00"
```

Times are in UTC. An empty value (default) means maintenance can run at any time.

Monitor maintenance status with `dovetail-ctl`:

```bash
GOLANG_PROTOBUF_REGISTRATION_CONFLICT=warn dovetail-ctl maintenance status
```

See the [Configuration Reference](configuration.md#postgresql-maintenance-flags) for the full list of flags.

## Database Maintenance

### Vacuuming and Analyzing
PostgreSQL needs regular maintenance to optimize query plans and clean up "dead" rows.

```sql
-- Update statistics for the query planner
ANALYZE;

-- Clean up dead rows
VACUUM;
```

### Reindexing
Rebuilding indexes can improve performance if they become bloated.

```sql
-- Reindex the entire database
REINDEX DATABASE dovetail;
```

On PostgreSQL 12 and newer, use `CONCURRENTLY` to avoid locking the table.

### Compaction Management
How `kv_events` is stored depends on the database it was created on:

| Database | `kv_events` layout | How compaction removes old events |
|:---|:---|:---|
| PostgreSQL 16 or newer (new databases) | Partitioned by revision, with a live tier and a retained tier | Events that must be kept move to the retained tier. Old partitions are then detached and dropped, instead of deleting rows one by one. |
| PostgreSQL older than 16, and Citus | Hash partitions (8 on new databases; databases created by older versions keep their count, such as 32) | Background row deletes in batches |
| CockroachDB, YugabyteDB, and other compatible databases | Plain table | Background row deletes in batches |

A database keeps the layout it was created with. Upgrading PostgreSQL does not change it, and there is no migration from one layout to another. To get the partitioned-by-revision layout, start with a new database on PostgreSQL 16 or newer.

Autovacuum is tuned aggressively on `kv_events` and `kv_latest` to reclaim space after row deletes. You can monitor compaction progress with:

```sql
SELECT compacted_revision, updated_at FROM kv_compaction;
```

## Log Management

### Log Rotation
Configure `logrotate` to prevent logs from filling up your disk.

```bash
/var/log/dovetail/*.log {
    daily
    rotate 7
    compress
    notifempty
    create 640 dovetail dovetail
}
```

### Retention
We recommend keeping application logs for at least 7 days and audit logs for 1 year, depending on your compliance needs.

## Upgrades

### Dovetail Upgrades
1.  **Backup**: Always perform a database backup before upgrading.
2.  **Check if the upgrade needs fencing setup**: Revision fencing is not set up automatically. If the new version needs it (for example, when upgrading from a version without revision fencing), plan downtime:
    1.  Stop all Dovetail instances, including any running the old version.
    2.  Run `GOLANG_PROTOBUF_REGISTRATION_CONFLICT=warn dovetail-ctl db fencing-init --dsn="..." --confirm-offline`.
    3.  Start the new version.

    Don't run old and new binaries against the same database at the same time. See [Revision Fencing](../operations/revision-fencing.md#offline-initialization).
3.  **Table layout**: An upgrade does not change the `kv_events` layout. A database keeps the layout it was created with (see [Compaction Management](#compaction-management)).

#### Upgrading to a version without the watch index

Versions that deliver live watches only by tailing `kv_events` drop the legacy watch-index tables (`kv_watch_index`, `kv_watch_sequences`, `kv_watch_registry`, and `watch_registry_version`) when they start. Older versions still use those tables, so this upgrade cannot be a mixed-version rolling upgrade: stop all instances of the older version before starting any instance of the new version. The `watch_registry_ack` table is kept and is still used to acknowledge compactions across instances. The drop is bounded by a short lock timeout; if it cannot take the lock (for example because an older instance is still running), startup continues and the next start retries it.

## Maintenance Schedule

| Task | Frequency |
|:---|:---|
| Review error logs | Daily |
| Check backup completion | Daily |
| Test backup restore | Weekly |
| Reindex database | Monthly |
| Disaster recovery test | Quarterly |

For namespace management, see the [Namespace Management](namespace-management.md) guide. For certificate rotation, see the [TLS & Security](tls-security.md) guide.
