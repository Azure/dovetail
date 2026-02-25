---
sidebar_position: 8
title: Backup & Recovery
---

# Backup & Recovery

Dovetail stores all its state in PostgreSQL. This means your backup and recovery strategy should center on standard PostgreSQL tools and best practices.

## Overview

A robust strategy combines periodic full backups with continuous logging of database changes.

## Backup Methods

### pg_dump (Logical Backup)
This tool creates a SQL script or a custom-format archive. It's useful for small to medium databases and for restoring to different PostgreSQL versions.

```bash
# Full backup of the dovetail database
pg_dump -Fc -f dovetail_backup.dump -h localhost -U dovetail dovetail
```

### pg_basebackup (Physical Backup)
This creates a binary copy of the entire data directory. It's faster for large databases and is required for setting up replication.

```bash
pg_basebackup -D /backup/base -h localhost -U replication -Fp -Xs -P
```

### WAL Archiving (Point-in-Time Recovery)
Continuous archiving of Write-Ahead Logs (WAL) allows you to restore your database to any specific second in the past.

**postgresql.conf:**
```ini
wal_level = replica
archive_mode = on
archive_command = 'cp %p /backup/wal/%f'
```

### Managed Service Backups
Cloud providers like AWS, Google Cloud, and Azure offer automated snapshots and point-in-time recovery. These are usually the easiest to manage.

## Backup Schedule

| Backup Type | Frequency | Retention |
|:---|:---|:---|
| Full dump | Daily | 7 days |
| WAL archiving | Continuous | 7 days |
| Base backup | Weekly | 4 weeks |

### Cron Example

```bash
# Daily logical backup at 2 AM
0 2 * * * /usr/bin/pg_dump -Fc -f /backup/dovetail_$(date +\%Y\%m\%d).dump dovetail

# Weekly base backup on Sunday at 3 AM
0 3 * * 0 /usr/bin/pg_basebackup -D /backup/base_$(date +\%Y\%m\%d) -h localhost -U replication

# Delete backups older than 7 days
0 4 * * * find /backup -name "dovetail_*.dump" -mtime +7 -delete
```

## Recovery Procedures

### Restore from pg_dump

```bash
# Create an empty database
createdb -h localhost -U postgres dovetail_restored

# Restore the data
pg_restore -d dovetail_restored -h localhost -U postgres dovetail_backup.dump
```

### Point-in-Time Recovery (PITR)
To recover to a specific time, you need a base backup and your archived WAL files.

1.  Restore the base backup.
2.  Configure `recovery_target_time` in `postgresql.conf`.
3.  Start PostgreSQL and wait for it to replay the logs.

## Disaster Recovery

### Recovery Objectives

*   **RTO (Recovery Time Objective)**: How long it takes to recover. For a full database restore, this depends on your data size.
*   **RPO (Recovery Point Objective)**: How much data you can afford to lose. With synchronous replication, your RPO is zero. With daily dumps, it could be up to 24 hours.

## Testing Backups

Don't assume your backups work until you've successfully restored them.

### Restore Test Script

```bash
#!/bin/bash
# Restore to a test database and check key table counts
pg_restore -d dovetail_test -h localhost -U postgres /backup/dovetail_latest.dump

psql -d dovetail_test -c "SELECT count(*) FROM kv_events;"
psql -d dovetail_test -c "SELECT max(revision) FROM kv_events;"

dropdb dovetail_test
```

## Best Practices

*   **Off-site Storage**: Keep copies of your backups in a different region or cloud provider.
*   **Encryption**: Encrypt your backup files at rest.
*   **Monitoring**: Alert if a backup job fails or if disk space for backups is low.
*   **Automation**: Use scripts or tools to handle the backup and rotation process.

## Dovetail-Specific Considerations

### Cache Recovery
Dovetail's L2 disk cache is ephemeral. You don't need to back it up. After a database restore, Dovetail will automatically rebuild the cache as it processes queries. Note that performance might be slightly lower immediately after a restore while the cache warms up.

### Namespace Data
Each namespace has its own PostgreSQL schema. A full database backup (`pg_dump` of the entire database) includes all namespaces. If you need to back up or restore a single namespace, you can use `pg_dump` with schema-specific options:

```bash
# Back up a single namespace schema
pg_dump -Fc -n tenant_prod -f prod_backup.dump dovetail

# Restore a single namespace schema
pg_restore -d dovetail -n tenant_prod prod_backup.dump
```

### Revision Continuity
After a restore, revision numbers continue from the point of the backup. Clients using watches might need to reconnect if they were tracking revisions that occurred after the backup point. They should handle `ErrCompacted` errors appropriately.
