---
sidebar_position: 9
title: Maintenance
---

# Maintenance Guide

This guide describes routine maintenance tasks to keep Dovetail running smoothly.

## Compaction

Compaction removes historical data from the database to reclaim storage space. You can trigger compaction manually via `etcdctl` or by sending `SIGUSR2` to the Dovetail process.

### How Compaction Works

When you compact to a specific revision, Dovetail deletes all previous versions of keys. It only keeps the version that was current at the compaction revision.

### Manual Compaction

Use `etcdctl` to trigger a compaction.

```bash
# Get the current revision
current=$(etcdctl endpoint status --write-out=json | jq '.[0].Status.header.revision')

# Compact to current revision minus 10,000 to keep some history
compact_to=$((current - 10000))
etcdctl compact $compact_to
```

Or send `SIGUSR2` to trigger an immediate compaction at the current revision:

```bash
kill -USR2 $(pidof dovetail)
```

### Best Practices

| Setting | Recommendation |
|:---|:---|
| **Frequency** | Daily, or more often if you have high write volume. |
| **Retention** | Keep at least 1 hour of history to allow clients to handle temporary disconnects. |
| **Timing** | Run during low-traffic periods to minimize impact. |

### Storage Reclamation

Compaction marks data for deletion, but PostgreSQL reclaims the disk space later. Autovacuum usually handles this automatically. If you need to free space immediately, you can run a manual vacuum.

```sql
-- Reclaim space for the events table
VACUUM FULL kv_events;
```

**Note**: `VACUUM FULL` locks the table. Don't run this on a live production instance if you need 100% availability.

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
The `kv_events` table is a regular (non-partitioned) table. Dovetail runs background row-level DELETE compaction to remove superseded events in batches. Autovacuum is tuned aggressively on `kv_events`, `kv_latest`, and `kv_watch_index` to reclaim space after compaction. You can monitor compaction progress with:

```sql
SELECT compacted_revision, compacted_event_id, updated_at
FROM kv_compaction;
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

## Cache Maintenance

### Cache Cleanup
The L2 disk cache directory can grow over time. You can safely clear it if needed.

```bash
# Check cache size
du -sh /var/lib/dovetail/cache/*

# Clear cache for a specific namespace
rm -rf /var/lib/dovetail/cache/my-namespace/*
```

Clearing the cache won't lose data, but performance will drop briefly while Dovetail rebuilds the cache from PostgreSQL.

## Upgrades

### Dovetail Upgrades
1.  **Backup**: Always perform a database backup before upgrading.
2.  **Rolling Restart**: Upgrade one instance at a time to maintain availability.
3.  **Schema Migrations**: Dovetail automatically applies any necessary schema changes when the new version starts.

## Maintenance Schedule

| Task | Frequency |
|:---|:---|
| Review error logs | Daily |
| Check backup completion | Daily |
| Compact revisions | Daily |
| Test backup restore | Weekly |
| Reindex database | Monthly |
| Disaster recovery test | Quarterly |

For namespace management, see the [Namespace Management](namespace-management.md) guide. For certificate rotation, see the [TLS & Security](tls-security.md) guide.
