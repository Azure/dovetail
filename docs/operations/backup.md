# Backup and Recovery

This document covers backup and recovery strategies for Dovetail.

## Overview

Dovetail stores all data in PostgreSQL. Backup and recovery use standard PostgreSQL tools and techniques.

```
┌─────────────────────────────────────────────────────────────────────────┐
│                        Backup Strategy                                   │
│                                                                         │
│   ┌─────────────┐     ┌─────────────────────────────────────────────┐  │
│   │  Dovetail   │────►│              PostgreSQL                      │  │
│   │  Instances  │     │                                              │  │
│   └─────────────┘     │  ┌─────────────────────────────────────────┐ │  │
│                       │  │           Data Tables                    │ │  │
│                       │  │  kv_events, kv_latest, kv_leases, etc.  │ │  │
│                       │  └─────────────────────────────────────────┘ │  │
│                       │                    │                         │  │
│                       │                    ▼                         │  │
│                       │  ┌─────────────────────────────────────────┐ │  │
│                       │  │           Backup Methods                 │ │  │
│                       │  │  • pg_dump (logical)                     │ │  │
│                       │  │  • pg_basebackup (physical)              │ │  │
│                       │  │  • WAL archiving (PITR)                  │ │  │
│                       │  │  • Managed service snapshots             │ │  │
│                       │  └─────────────────────────────────────────┘ │  │
│                       └─────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────────────────┘
```

## Backup Methods

### pg_dump (Logical Backup)

Creates a SQL script or custom-format archive of the database.

**Full Database Backup:**
```bash
pg_dump -Fc -f dovetail_backup.dump \
  -h localhost -U dovetail dovetail
```

**Schema Only:**
```bash
pg_dump --schema-only -f dovetail_schema.sql \
  -h localhost -U dovetail dovetail
```

**Single Namespace:**
```bash
# Export tables for a specific namespace (requires filtering)
pg_dump -Fc -f namespace_backup.dump \
  -h localhost -U dovetail dovetail \
  --table='kv_*'
```

### pg_basebackup (Physical Backup)

Creates a binary copy of the PostgreSQL data directory.

```bash
pg_basebackup -D /backup/base \
  -h localhost -U replication -Fp -Xs -P
```

Requirements:
- Replication user with `REPLICATION` privilege
- Sufficient disk space for full data directory

### WAL Archiving (Point-in-Time Recovery)

Enable WAL archiving for continuous backup:

**postgresql.conf:**
```
wal_level = replica
archive_mode = on
archive_command = 'cp %p /backup/wal/%f'
```

WAL segments can be used to restore to any point in time.

### Managed Service Backups

Most managed PostgreSQL services provide built-in backup:

| Service | Backup Type | Recovery |
|---------|-------------|----------|
| **AWS RDS** | Automated snapshots | Console/CLI restore |
| **Google Cloud SQL** | Automated backups | Console/CLI restore |
| **Azure Database** | Automated backups | Portal/CLI restore |
| **DigitalOcean** | Daily backups | Console restore |

## Backup Schedule

### Recommended Schedule

| Backup Type | Frequency | Retention |
|-------------|-----------|-----------|
| Full pg_dump | Daily | 7 days |
| WAL archiving | Continuous | 7 days |
| Base backup | Weekly | 4 weeks |
| Point-in-time | As needed | Per policy |

### Cron Example

```bash
# Daily logical backup at 2 AM
0 2 * * * /usr/bin/pg_dump -Fc -f /backup/dovetail_$(date +\%Y\%m\%d).dump dovetail

# Weekly base backup on Sunday at 3 AM
0 3 * * 0 /usr/bin/pg_basebackup -D /backup/base_$(date +\%Y\%m\%d) -h localhost -U replication

# Cleanup backups older than 7 days
0 4 * * * find /backup -name "dovetail_*.dump" -mtime +7 -delete
```

## Recovery Procedures

### Restore from pg_dump

```bash
# Create empty database
createdb -h localhost -U postgres dovetail_restored

# Restore from backup
pg_restore -d dovetail_restored -h localhost -U postgres \
  dovetail_backup.dump

# Verify restore
psql -h localhost -U postgres -d dovetail_restored \
  -c "SELECT count(*) FROM kv_events;"
```

### Restore from Base Backup

```bash
# Stop PostgreSQL
systemctl stop postgresql

# Replace data directory
rm -rf /var/lib/postgresql/data/*
cp -r /backup/base/* /var/lib/postgresql/data/

# Start PostgreSQL
systemctl start postgresql
```

### Point-in-Time Recovery

**recovery.conf (or postgresql.conf for PostgreSQL 12+):**
```
restore_command = 'cp /backup/wal/%f %p'
recovery_target_time = '2024-01-15 10:30:00'
recovery_target_action = 'promote'
```

Steps:
1. Restore base backup
2. Configure recovery settings
3. Start PostgreSQL
4. PostgreSQL replays WAL to target time
5. Promote to primary

## Disaster Recovery

### Recovery Time Objective (RTO)

| Scenario | Expected RTO |
|----------|--------------|
| Single Dovetail instance failure | < 5 minutes (restart) |
| PostgreSQL standby failover | < 1 minute |
| Full database restore | 15-60 minutes (depends on size) |
| Point-in-time recovery | 30-120 minutes |

### Recovery Point Objective (RPO)

| Configuration | RPO |
|---------------|-----|
| Synchronous replication | 0 (no data loss) |
| Asynchronous replication | Seconds |
| WAL archiving | Minutes |
| Daily pg_dump | Up to 24 hours |

### Disaster Recovery Plan

1. **Detection**: Monitor health endpoints and PostgreSQL
2. **Assessment**: Determine scope of failure
3. **Decision**: Choose recovery method based on RTO/RPO
4. **Execution**: Follow appropriate recovery procedure
5. **Verification**: Validate data integrity
6. **Communication**: Notify stakeholders

## Testing Backups

### Regular Restore Tests

Schedule regular restore tests:

```bash
#!/bin/bash
# test_restore.sh

# Restore to test database
pg_restore -d dovetail_test -h localhost -U postgres \
  /backup/dovetail_latest.dump

# Verify table counts
psql -h localhost -U postgres -d dovetail_test -c "
  SELECT
    (SELECT count(*) FROM kv_events) as events,
    (SELECT count(*) FROM kv_latest) as latest,
    (SELECT count(*) FROM kv_leases) as leases;
"

# Verify latest revision
psql -h localhost -U postgres -d dovetail_test -c "
  SELECT max(revision) FROM kv_events;
"

# Cleanup
dropdb -h localhost -U postgres dovetail_test
```

### Backup Integrity Checks

```bash
# Verify dump file
pg_restore --list dovetail_backup.dump > /dev/null 2>&1 \
  && echo "Backup valid" || echo "Backup corrupted"

# Check dump size (should be non-zero and reasonable)
ls -la dovetail_backup.dump
```

## Best Practices

### Backup Storage

- Store backups off-site (different region/cloud)
- Use encrypted storage for backups
- Implement backup rotation
- Monitor backup job completion

### Security

- Encrypt backup files at rest
- Use secure transfer (TLS/SSH) for backup copies
- Restrict access to backup files
- Audit backup access

### Documentation

Maintain documentation for:
- Backup procedures and schedules
- Recovery procedures (step-by-step)
- Contact information for escalation
- Test results and history

## Dovetail-Specific Considerations

### Cache Recovery

Dovetail's disk cache is not backed up—it's rebuilt from PostgreSQL:

- Cache is ephemeral and regenerated on demand
- No need to backup `--cache-dir` contents
- Performance temporarily reduced after restore until cache warms up

### Namespace Data

Each namespace's data is isolated but stored in shared tables:

```sql
-- Backup specific namespace (not directly supported)
-- All namespaces share the same tables with namespace-scoped keys
```

### Revision Continuity

After restore:
- Revision numbers continue from restored state
- Watches need to reconnect (revisions may have gaps)
- Clients should handle `ErrCompacted` for old revisions

## Next Steps

- [Maintenance](maintenance.md) - Routine maintenance
- [Troubleshooting](troubleshooting.md) - Common issues
- [PostgreSQL Requirements](postgresql.md) - Database configuration
