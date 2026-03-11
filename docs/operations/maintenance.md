# Maintenance

This document covers routine maintenance tasks for Dovetail.

## Compaction

Compaction removes historical data to reclaim storage space.

### How Compaction Works

```
Before Compaction:
┌────┬────┬────┬────┬────┬────┬────┬────┬────┬────┐
│ r1 │ r2 │ r3 │ r4 │ r5 │ r6 │ r7 │ r8 │ r9 │r10 │
└────┴────┴────┴────┴────┴────┴────┴────┴────┴────┘

Compact(revision=5)
─────────────────────

After Compaction:
┌─────────────────────────────┬────┬────┬────┬────┬────┐
│    COMPACTED (removed)      │ r6 │ r7 │ r8 │ r9 │r10 │
└─────────────────────────────┴────┴────┴────┴────┴────┘
```

### Manual Compaction

Using etcdctl:

```bash
# Get current revision
etcdctl endpoint status --write-out=json | jq '.[0].Status.header.revision'

# Compact to a specific revision (keeps recent data)
etcdctl compact 1000000

# Compact to current revision minus retention
current=$(etcdctl endpoint status --write-out=json | jq '.[0].Status.header.revision')
compact_to=$((current - 10000))
etcdctl compact $compact_to
```

### Compaction Best Practices

| Setting | Recommendation |
|---------|----------------|
| **Frequency** | Daily or when storage is 50% full |
| **Retention** | Keep at least 1 hour of history |
| **Timing** | During low-traffic periods |

### Storage Reclamation

Compaction marks data as deleted but doesn't immediately free disk space. PostgreSQL's autovacuum reclaims space over time.

Force immediate space reclamation:

```sql
-- Vacuum specific table
VACUUM FULL kv_events;

-- Vacuum entire database
VACUUM FULL;
```

**Note**: `VACUUM FULL` locks tables and may impact availability.

## Namespace Management

### Listing Namespaces

Query PostgreSQL directly:

```sql
-- Find distinct namespaces (from key prefixes)
SELECT DISTINCT substring(key::text, 1, position('/' in key::text) - 1)
FROM kv_events
LIMIT 100;
```

### Creating a Namespace

Namespaces are created implicitly when a Dovetail instance starts:

```bash
dovetail --namespace=new-namespace --postgres-dsn="..."
```

### Deleting a Namespace

**Warning**: This permanently deletes all data for the namespace.

Currently, namespace deletion requires direct PostgreSQL queries:

```sql
-- Delete all data for a namespace (BE CAREFUL!)
-- This affects all tables with namespace-scoped data

-- First, identify the namespace's data extent
SELECT min(revision), max(revision)
FROM kv_events
WHERE key LIKE '\x...'  -- namespace prefix
```

For safe namespace deletion, consider:
1. Stop all Dovetail instances for the namespace
2. Backup the data first
3. Delete via PostgreSQL
4. Verify deletion

## Certificate Rotation

### Generating New Certificates

Use dovetail-ctl to generate certificates:

```bash
# Generate new server certificate
dovetail-ctl tls server \
  --ca-cert=/etc/dovetail/pki/ca.crt \
  --ca-key=/etc/dovetail/pki/ca.key \
  --output-dir=/etc/dovetail/pki/new \
  --hosts=dovetail.example.com,localhost

# Generate new client certificates
dovetail-ctl tls client \
  --ca-cert=/etc/dovetail/pki/ca.crt \
  --ca-key=/etc/dovetail/pki/ca.key \
  --output-dir=/etc/dovetail/pki/new \
  --cn=client-name
```

### Rotation Process

1. **Generate new certificates** (with same CA)
2. **Deploy new certificates** to Dovetail instances
3. **Rolling restart** of Dovetail instances
4. **Update clients** with new certificates (if mTLS)
5. **Verify** connections are working

### Zero-Downtime Rotation

For zero-downtime certificate rotation with mTLS:

1. Add new CA to `--trusted-ca-file` (accept both old and new)
2. Rolling restart Dovetail
3. Update clients to use new certificates
4. Remove old CA from `--trusted-ca-file`
5. Rolling restart Dovetail

## Database Maintenance

### Vacuuming

PostgreSQL's autovacuum handles routine maintenance, but manual vacuum may be needed:

```sql
-- Analyze tables for query planning
ANALYZE;

-- Vacuum dead tuples
VACUUM;

-- Vacuum and reclaim space (blocks table)
VACUUM FULL kv_events;
```

### Reindexing

Rebuild indexes periodically to maintain performance:

```sql
-- Reindex specific index
REINDEX INDEX kv_events_revision_idx;

-- Reindex all indexes on a table
REINDEX TABLE kv_events;

-- Reindex entire database
REINDEX DATABASE dovetail;
```

**Note**: Reindex may take time and impact performance. Use `CONCURRENTLY` option in PostgreSQL 12+ for online reindexing:

```sql
REINDEX TABLE CONCURRENTLY kv_events;
```

### Compaction Management

The `kv_events` table is a regular (non-partitioned) table. Dovetail runs background row-level DELETE compaction in three phases: (1) delete tombstones from `kv_latest`, (2) delete old events from `kv_events` using a NOT EXISTS anti-join against `kv_latest`, and (3) delete old watch index entries. Rows are deleted in batches to limit lock contention and WAL pressure.

Autovacuum is tuned aggressively on `kv_events`, `kv_latest`, and `kv_watch_index` to reclaim space promptly after compaction deletes. You can monitor compaction progress with:

```sql
-- Check current compaction point
SELECT compacted_revision, compacted_event_id, updated_at
FROM kv_compaction;

-- Check table sizes
SELECT pg_size_pretty(pg_total_relation_size('kv_events')) AS kv_events_size,
       pg_size_pretty(pg_total_relation_size('kv_latest')) AS kv_latest_size,
       pg_size_pretty(pg_total_relation_size('kv_watch_index')) AS kv_watch_index_size;
```

## Log Management

### Log Rotation

Configure log rotation for Dovetail logs:

**logrotate.conf:**
```
/var/log/dovetail/*.log {
    daily
    rotate 7
    compress
    delaycompress
    notifempty
    create 640 dovetail dovetail
    postrotate
        systemctl reload dovetail > /dev/null 2>&1 || true
    endscript
}
```

### Log Retention

Recommended retention periods:

| Log Type | Retention |
|----------|-----------|
| Application logs | 7-30 days |
| Access logs | 30-90 days |
| Error logs | 90 days |
| Audit logs | 1 year |

## Cache Maintenance

### Cache Directory Cleanup

The cache directory can grow over time. Monitor and clean if needed:

```bash
# Check cache size
du -sh /var/lib/dovetail/cache/*

# Clear cache (safe during operation, but impacts performance)
rm -rf /var/lib/dovetail/cache/namespace/*
```

**Note**: Clearing the cache is safe but causes temporary performance degradation as the cache rebuilds.

### Cache Warming

After restart or cache clearing, performance may be reduced. The cache warms up automatically during normal operation.

To accelerate warming:
- Run common queries that populate the cache
- Schedule warming during low-traffic periods

## Upgrades

### Dovetail Upgrade Process

1. **Review changelog** for breaking changes
2. **Backup** PostgreSQL database
3. **Test** upgrade in non-production environment
4. **Rolling upgrade** (one instance at a time):
   - Stop instance
   - Deploy new binary
   - Start instance
   - Verify health
5. **Monitor** for issues after upgrade

### Database Schema Migrations

Dovetail manages schema migrations automatically on startup. No manual migration is required.

If schema changes fail:
1. Check logs for migration errors
2. Verify PostgreSQL user has required privileges
3. Contact support if issues persist

## Health Monitoring Maintenance

### Verify Monitoring

Periodically verify monitoring is working:

```bash
# Test health endpoint
curl -f http://localhost:3379/health

# Test metrics collection
curl http://localhost:6060/debug/pprof/

# Test alerting (trigger test alert)
```

### Update Alert Thresholds

Review and update alert thresholds based on:
- Historical data patterns
- Capacity changes
- SLA requirements

## Maintenance Schedule

### Daily Tasks

- Review error logs
- Check backup completion
- Monitor disk usage

### Weekly Tasks

- Review slow query logs
- Check PostgreSQL vacuum status
- Test backup restore

### Monthly Tasks

- Review and rotate logs
- Analyze performance trends
- Update documentation

### Quarterly Tasks

- Test disaster recovery procedure
- Review security configurations
- Capacity planning review

## Next Steps

- [Troubleshooting](troubleshooting.md) - Common issues
- [Monitoring](monitoring.md) - Observability setup
- [Backup and Recovery](backup.md) - Backup strategies
