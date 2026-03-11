# PostgreSQL Requirements

This document covers PostgreSQL configuration and requirements for Dovetail.

## Version Requirements

- **Minimum**: PostgreSQL 13
- **Recommended**: PostgreSQL 15+

## Database Setup

### Create Database and User

```sql
-- Create database
CREATE DATABASE dovetail;

-- Create user
CREATE USER dovetail WITH PASSWORD 'your-secure-password';

-- Grant privileges
GRANT ALL PRIVILEGES ON DATABASE dovetail TO dovetail;

-- Connect to database and grant schema privileges
\c dovetail
GRANT ALL ON SCHEMA public TO dovetail;
```

### Schema Creation

Dovetail automatically creates its schema on first connection. No manual schema setup is required.

## Recommended Settings

### For Development/Testing

```
max_connections = 100
shared_buffers = 256MB
work_mem = 16MB
```

### For Production

```
# Connection settings
max_connections = 500

# Memory settings
shared_buffers = 8GB              # 25% of system memory
effective_cache_size = 24GB       # 75% of system memory
work_mem = 64MB                   # Per-operation memory
maintenance_work_mem = 2GB        # For vacuum, index creation

# Write-ahead log
wal_buffers = 64MB
max_wal_size = 8GB
min_wal_size = 2GB
checkpoint_completion_target = 0.9

# Query planning
random_page_cost = 1.1            # For SSD storage
effective_io_concurrency = 200    # For SSD storage

# Parallelism
max_worker_processes = 8
max_parallel_workers_per_gather = 4
max_parallel_workers = 8
```

### Docker Compose Example

```yaml
services:
  postgres:
    image: postgres:15
    environment:
      POSTGRES_PASSWORD: postgres
      POSTGRES_DB: dovetail
    command: >
      postgres
      -c max_connections=500
      -c shared_buffers=256MB
      -c work_mem=16MB
      -c wal_buffers=16MB
      -c synchronous_commit=off
      -c checkpoint_completion_target=0.9
    volumes:
      - postgres-data:/var/lib/postgresql/data
```

## Connection Pooling

### PgBouncer

Dovetail works with PgBouncer, but requires **session pooling mode** due to its use of:
- Prepared statements
- Transaction isolation settings

```ini
[databases]
dovetail = host=localhost port=5432 dbname=dovetail

[pgbouncer]
pool_mode = session
max_client_conn = 1000
default_pool_size = 50
```

### Connection Pool Sizing

Calculate pool size based on:
- Number of Dovetail instances
- Write executors per instance (default: 4)
- Read workers per instance (default: 4)

Formula:
```
min_connections = instances × (write_executors + read_workers + 10)
```

Example for 3 instances:
```
min_connections = 3 × (4 + 4 + 10) = 54
```

Add headroom for maintenance operations:
```
recommended_connections = min_connections × 2 = 108
```

## High Availability

### Streaming Replication

Configure PostgreSQL streaming replication for high availability:

**Primary:**
```
wal_level = replica
max_wal_senders = 5
wal_keep_size = 1GB
```

**Standby:**
```
hot_standby = on
```

### Managed PostgreSQL Services

Dovetail works with managed PostgreSQL services:

| Service | Notes |
|---------|-------|
| **Amazon RDS** | Use Multi-AZ for HA. Enable `rds.logical_replication` if needed. |
| **Google Cloud SQL** | Enable high availability. Use regional instance. |
| **Azure Database** | Use flexible server with zone redundancy. |
| **DigitalOcean** | Use managed database clusters. |

### Failover Considerations

During PostgreSQL failover:
1. Dovetail connections are interrupted
2. Write operations return errors
3. Dovetail automatically reconnects
4. Resume normal operation

Client retry logic handles temporary unavailability.

## Storage Requirements

### Estimating Storage

Storage depends on:
- Number of keys
- Average key size
- Average value size
- History retention (compaction frequency)

Rough estimate:
```
storage = keys × (avg_key_size + avg_value_size + 100 bytes overhead) × history_depth
```

Example for 1M keys, 100 byte keys, 1KB values, 100 revisions:
```
storage = 1,000,000 × (100 + 1024 + 100) × 100 = 122 GB
```

### Index Storage

Indexes add approximately 50% overhead:
```
total_storage = data_storage × 1.5
```

### Storage Recommendations

| Workload | Recommended Storage |
|----------|---------------------|
| Small (<100K keys) | 10 GB |
| Medium (100K-1M keys) | 50 GB |
| Large (1M-10M keys) | 200 GB |
| Very Large (>10M keys) | 500+ GB |

## Performance Tuning

### Synchronous Commit

For higher write throughput, disable synchronous commit:

```
synchronous_commit = off
```

**Trade-off**: Recent transactions may be lost on crash (data in WAL buffer). Dovetail's consistency model tolerates this—clients will retry failed writes.

### Autovacuum

Tune autovacuum for the high-update `kv_latest` table:

```sql
ALTER TABLE kv_latest SET (
    autovacuum_vacuum_scale_factor = 0.01,
    autovacuum_analyze_scale_factor = 0.005,
    autovacuum_vacuum_cost_limit = 1000
);
```

### Statement Timeout

Set a reasonable statement timeout to prevent runaway queries:

```
statement_timeout = '30s'
```

## Monitoring PostgreSQL

### Key Metrics

| Metric | Description | Threshold |
|--------|-------------|-----------|
| Connection count | Active connections | < 80% of max_connections |
| Transaction rate | Commits per second | Varies by workload |
| Buffer hit ratio | Cache effectiveness | > 99% |
| Deadlock count | Transaction conflicts | 0 |
| Replication lag | Standby delay | < 1 second |

### Useful Queries

```sql
-- Connection count
SELECT count(*) FROM pg_stat_activity WHERE datname = 'dovetail';

-- Table sizes
SELECT relname, pg_size_pretty(pg_total_relation_size(relid))
FROM pg_stat_user_tables
ORDER BY pg_total_relation_size(relid) DESC;

-- Index usage
SELECT indexrelname, idx_scan, idx_tup_read, idx_tup_fetch
FROM pg_stat_user_indexes
WHERE schemaname = 'public'
ORDER BY idx_scan DESC;

-- Long-running queries
SELECT pid, now() - pg_stat_activity.query_start AS duration, query
FROM pg_stat_activity
WHERE state != 'idle' AND query_start < now() - interval '1 minute';

-- Vacuum status
SELECT relname, last_vacuum, last_autovacuum, n_dead_tup
FROM pg_stat_user_tables
ORDER BY n_dead_tup DESC;
```

## Security

### Network Security

- Use private network for PostgreSQL
- Enable SSL/TLS for connections
- Use firewall rules to restrict access

### Authentication

```
# pg_hba.conf
hostssl dovetail dovetail 10.0.0.0/8 scram-sha-256
```

### Encryption at Rest

Enable encryption at rest for sensitive data:
- Managed services: Enable encryption option
- Self-hosted: Use encrypted storage volumes

## Maintenance

### Regular Maintenance Tasks

| Task | Frequency | Command |
|------|-----------|---------|
| Analyze tables | Daily | `ANALYZE;` |
| Vacuum tables | As needed | `VACUUM;` |
| Reindex | Weekly | `REINDEX DATABASE dovetail;` |
| Check bloat | Weekly | `pgstattuple` extension |

### Compaction Management

The `kv_events` table is a regular (non-partitioned) table. Dovetail runs background row-level DELETE compaction to remove superseded events in batches. Autovacuum is tuned aggressively on `kv_events`, `kv_latest`, and `kv_watch_index` to reclaim space after compaction. You can monitor the compaction point with:

```sql
SELECT compacted_revision, compacted_event_id, updated_at
FROM kv_compaction;
```

## Troubleshooting

### Connection Errors

```
Error: failed to connect to postgres
```

- Verify PostgreSQL is running: `pg_isready`
- Check credentials in DSN
- Verify network connectivity
- Check `pg_hba.conf` rules

### Slow Queries

Check for missing indexes or bloat:

```sql
-- Check for sequential scans
SELECT relname, seq_scan, seq_tup_read
FROM pg_stat_user_tables
WHERE seq_scan > 0
ORDER BY seq_tup_read DESC;

-- Check table bloat
SELECT tablename, pg_size_pretty(pg_total_relation_size(schemaname||'.'||tablename))
FROM pg_tables WHERE schemaname = 'public';
```

### Lock Contention

```sql
-- Check for locks
SELECT relation::regclass, mode, granted
FROM pg_locks
WHERE relation IS NOT NULL AND NOT granted;
```

## Next Steps

- [Monitoring](monitoring.md) - Observability setup
- [Backup and Recovery](backup.md) - Backup strategies
- [Maintenance](maintenance.md) - Routine maintenance
