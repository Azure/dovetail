---
sidebar_position: 6
title: PostgreSQL
---

# PostgreSQL Guide

PostgreSQL is the durable storage engine for Dovetail. This guide covers setup, configuration, and optimization for your database.

## Version Requirements

*   **Minimum**: PostgreSQL 13
*   **Recommended**: PostgreSQL 15 or newer

## Database Setup

### Create Database and User

Run these SQL commands to prepare your environment. For multi-tenancy, create a separate schema and user per namespace (see [Namespace Management](namespace-management.md)).

```sql
-- Create database
CREATE DATABASE dovetail;

-- Create a user for a namespace
CREATE USER dovetail_default WITH PASSWORD 'your-secure-password';

-- Connect to database
\c dovetail

-- Create a schema for the namespace
CREATE SCHEMA tenant_default;

-- Grant privileges
GRANT USAGE, CREATE ON SCHEMA tenant_default TO dovetail_default;
ALTER DEFAULT PRIVILEGES IN SCHEMA tenant_default
  GRANT ALL PRIVILEGES ON TABLES TO dovetail_default;
ALTER DEFAULT PRIVILEGES IN SCHEMA tenant_default
  GRANT ALL PRIVILEGES ON SEQUENCES TO dovetail_default;

-- Set the user's default search_path
ALTER ROLE dovetail_default SET search_path TO tenant_default;
```

### Schema Creation

Dovetail manages its own tables. It will automatically create all necessary tables in the user's default schema on its first connection.

## Recommended Settings

### For Development and Testing

```ini
max_connections = 100
shared_buffers = 256MB
work_mem = 16MB
```

### For Production

These settings assume a dedicated database server with 32GB of RAM and SSD storage.

```ini
# Connection settings
max_connections = 500

# Memory settings
shared_buffers = 8GB              # 25% of system memory
effective_cache_size = 24GB       # 75% of system memory
work_mem = 64MB                   # Per-operation memory
maintenance_work_mem = 2GB        # For vacuum and index creation

# Write-ahead log
wal_buffers = 64MB
max_wal_size = 8GB
min_wal_size = 2GB
checkpoint_completion_target = 0.9

# Query planning for SSDs
random_page_cost = 1.1
effective_io_concurrency = 200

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
      -c checkpoint_completion_target=0.9
    volumes:
      - postgres-data:/var/lib/postgresql/data
```

## Connection Pooling

### PgBouncer

If you use PgBouncer, you must use **session pooling mode**. Dovetail uses prepared statements and specific transaction isolation settings that aren't compatible with transaction pooling.

```ini
[pgbouncer]
pool_mode = session
max_client_conn = 1000
default_pool_size = 50
```

### Connection Pool Sizing

Calculate your required connections based on the number of Dovetail instances and their worker counts.

**Formula:**
`min_connections = instances × (write_executors + read_workers + 10)`

For example, 3 instances using defaults (4 writers, 4 readers) need:
`3 × (4 + 4 + 10) = 54 connections`

We recommend doubling this number to allow for maintenance tasks and headroom.

## High Availability

### Streaming Replication

Configure streaming replication for a primary and at least one synchronous standby.

**Primary settings:**
```ini
wal_level = replica
max_wal_senders = 5
wal_keep_size = 1GB
```

**Standby settings:**
```ini
hot_standby = on
```

### Managed Services

Dovetail works well with managed offerings:
*   **AWS RDS**: Use Multi-AZ for high availability.
*   **Google Cloud SQL**: Use regional instances with HA enabled.
*   **Azure Database**: Use Flexible Server with zone redundancy.

During a failover, Dovetail connections will drop briefly. Dovetail will automatically reconnect once the database is available again.

## Storage Requirements

### Estimating Storage

Storage usage depends on your key count, average value size, and revision history depth.

**Rough formula:**
`storage = keys × (avg_key_size + avg_value_size + 100 bytes) × history_depth`

Indexes typically add another 50% overhead to this total.

### Recommendations

| Workload | Recommended Storage |
|:---|:---|
| Small (\<100K keys) | 10 GB |
| Medium (100K-1M keys) | 50 GB |
| Large (1M-10M keys) | 200 GB |
| Very Large (\>10M keys) | 500+ GB |

## Performance Tuning

### Autovacuum

Tune autovacuum for the high-update `kv_latest` table to prevent bloat.

```sql
ALTER TABLE kv_latest SET (
    autovacuum_vacuum_scale_factor = 0.01,
    autovacuum_analyze_scale_factor = 0.005,
    autovacuum_vacuum_cost_limit = 1000
);
```

### Statement Timeout

Set a timeout to prevent runaway queries from consuming resources.

```ini
statement_timeout = '30s'
```

## Monitoring PostgreSQL

### Key Metrics

| Metric | Description | Threshold |
|:---|:---|:---|
| Connection count | Active connections | \< 80% of max |
| Buffer hit ratio | Cache effectiveness | \> 99% |
| Replication lag | Standby delay | \< 1 second |
| Deadlock count | Conflicts | 0 |

### Useful Queries

```sql
-- Check connection count
SELECT count(*) FROM pg_stat_activity WHERE datname = 'dovetail';

-- Check table sizes (run as the namespace user to see only that namespace's tables)
SELECT relname, pg_size_pretty(pg_total_relation_size(relid))
FROM pg_stat_user_tables
ORDER BY pg_total_relation_size(relid) DESC;

-- Check long-running queries
SELECT pid, now() - query_start AS duration, query
FROM pg_stat_activity
WHERE state != 'idle' AND query_start < now() - interval '1 minute';
```

## Security

*   **Network**: Run PostgreSQL on a private network and use firewall rules.
*   **Encryption**: Use SSL/TLS for all connections and enable encryption at rest.
*   **Authentication**: Use strong authentication like `scram-sha-256`.

## Maintenance

| Task | Frequency | Command |
|:---|:---|:---|
| Analyze tables | Daily | `ANALYZE;` |
| Vacuum tables | As needed | `VACUUM;` |
| Reindex database | Weekly | `REINDEX DATABASE dovetail;` |

Dovetail runs background row-level DELETE compaction on the `kv_events` table to remove superseded events. Autovacuum is tuned aggressively on `kv_events`, `kv_latest`, and `kv_watch_index` to reclaim space after compaction. You can monitor the compaction point with:

```sql
SELECT compacted_revision, compacted_event_id, updated_at
FROM kv_compaction;
```

## Troubleshooting

### Connection Errors
If you see connection failures, verify that PostgreSQL is running with `pg_isready`. Check your DSN credentials and your `pg_hba.conf` rules.

### Slow Queries
Check for table bloat or missing indexes. Use `EXPLAIN ANALYZE` on slow queries to find bottlenecks.

### Lock Contention
Monitor locks if updates are slow. This query finds blocked processes:

```sql
SELECT relation::regclass, mode, granted
FROM pg_locks
WHERE relation IS NOT NULL AND NOT granted;
```
