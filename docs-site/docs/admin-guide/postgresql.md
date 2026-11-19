---
sidebar_position: 6
title: PostgreSQL
---

# PostgreSQL Guide

PostgreSQL is the durable storage engine for Dovetail. This guide covers setup, configuration, and optimization for your database.

## Overview

PostgreSQL is Dovetail's first-class, tier-1 backend. Both self-hosted PostgreSQL 16+ and managed offerings (Amazon RDS for PostgreSQL, Google Cloud SQL for PostgreSQL, Azure Database for PostgreSQL Flexible Server) are equally supported and recommended for production deployments. Managed PostgreSQL is typically the lowest-friction production path.

Other Postgres-wire-compatible engines (CockroachDB, YugabyteDB, Citus, etc.) can be used for development or as tier-2 backends with feature gaps that are documented under [Distributed PostgreSQL Compatibility](#distributed-postgresql-compatibility). For horizontal scale-out, Dovetail's recommended path is single-coordinator PostgreSQL with [Citus schema-based sharding](https://docs.citusdata.com/en/stable/get_started/concepts.html#schema-based-sharding), which composes cleanly with Dovetail's per-namespace schema model.

## Running on Kubernetes

For Kubernetes-native deployments, Dovetail integrates with two supported components:

- **[CloudNativePG](https://cloudnative-pg.io/)** is the recommended operator for managing PostgreSQL on Kubernetes. It handles primary/replica topology, streaming replication, failover, backups, and point-in-time recovery, and produces standard PostgreSQL clusters that Dovetail consumes via a plain DSN.
- **[dovetail-operator](https://github.com/Azure/dovetail-operator)** is the recommended way to manage one or more Dovetail instances on Kubernetes. It uses CloudNativePG internally to provision the PostgreSQL backend, so a single operator covers the full Dovetail-plus-Postgres lifecycle without requiring separate database tooling.

If you are running Dovetail on Kubernetes, the dovetail-operator + CloudNativePG combination is the most direct supported path.

## Version Requirements

*   **Minimum**: PostgreSQL 13
*   **Recommended**: PostgreSQL 16 or newer

On PostgreSQL 16 or newer, a new database stores `kv_events` in partitions by revision. Compaction can then drop whole old partitions instead of deleting rows one at a time. Older versions get a hash-partitioned table that compaction cleans up with row deletes. A database keeps the layout it was created with, even after you upgrade PostgreSQL. See [Maintenance > Compaction Management](maintenance.md#compaction-management).

## Required PostgreSQL Features

Dovetail relies on the following SQL surface. Any wire-compatible backend that supports all of these features is suitable as a drop-in replacement:

| Feature | Used For |
| --- | --- |
| `GENERATED ALWAYS AS IDENTITY` columns | Event IDs in the event log (`kv_events`) |
| `CREATE SEQUENCE` with monotonic `nextval` / `setval` | Revision allocation; **must be monotonic per-allocator** |
| `INSERT ... ON CONFLICT DO UPDATE` / `DO NOTHING` | Upsert semantics for KV, leases, compaction acknowledgements |
| `RETURNING` clause | Returning generated revisions and event IDs |
| Extended-query protocol with server-side prepared statements | Connection pool runs in `QueryExecModeCacheStatement` mode |
| `pgx.Batch` / pipelined commands | Write batching |
| `TIMESTAMPTZ` + interval arithmetic (`now() + interval '1 second' * X`) | Lease and heartbeat queries |
| `GREATEST()` | Monotonic watermark updates |
| `ALTER TABLE ... ADD COLUMN IF NOT EXISTS` | Idempotent schema migrations |
| `REPEATABLE READ` transaction isolation | Snapshot reads for consistent ranges |

## Optional Features and Fallbacks

Dovetail uses Postgres `LISTEN` / `NOTIFY` on four channels to propagate cross-instance wake-up signals:

| Channel | Purpose |
| --- | --- |
| `leader_change` | Leader election transitions |
| `watermark_advance` | Revision watermark advances |
| `watch_pattern_changed` | Compaction acknowledgement wake-ups (`ack:` payloads; the channel name is kept for compatibility) |
| `compaction_advance` | Compaction revision advances |

In single-instance deployments these signals are propagated in-process and `LISTEN` / `NOTIFY` is not on the critical path. In multi-instance deployments they reduce cross-instance propagation latency by avoiding short polling intervals.

When Dovetail starts it probes the backend with a `LISTEN` / `pg_notify` round-trip. If the probe fails (for example, on CockroachDB or YugabyteDB, which do not implement `LISTEN` / `NOTIFY`), Dovetail transparently falls back to a polling loop on the durable rows that back each channel: correctness is preserved, but follower watermark lag and compaction acknowledgement latency increase to the configured poll interval.

The probe and the resulting transport choice are controlled by `--notify-mode` (env `DOVETAIL_NOTIFY_MODE`):

| Value | Behaviour |
| --- | --- |
| `auto` *(default)* | Probe at startup; use `LISTEN` / `NOTIFY` when supported, otherwise poll. |
| `notify` | Force `LISTEN` / `NOTIFY`. Useful when probing is undesirable; will warn (but not fail) if the backend does not actually support it. |
| `poll` | Force polling. Use this on CockroachDB, YugabyteDB, or other backends that lack `LISTEN` / `NOTIFY` to suppress repeated connection-error log noise. |

The poll cadences are individually tunable via `--notify-poll-leader-interval`, `--notify-poll-watermark-interval`, `--notify-poll-pattern-interval`, `--notify-poll-ack-interval`, and `--notify-poll-compaction-interval`. See [Configuration](configuration.md#postgresql-notification-mode) for the full flag/env table.

## Distributed PostgreSQL Compatibility

Distributed Postgres-wire engines are attractive for global replication, multi-region active-active deployments, and horizontal scale-out. Dovetail's E2E test harness ships docker-compose files for CockroachDB, YugabyteDB, and Citus (`docker-compose.dovetail-cockroach.yml`, `docker-compose.dovetail-yugabyte.yml`, `docker-compose.dovetail-citus.yml`) so you can check startup, schema bootstrap, and kube-apiserver readiness against any of them.

These backends are **tier-2**: schema bootstrap and basic kube-apiserver readiness work, but performance is degraded, some Postgres-specific tuning is silently ignored, and they have not been certified under production load.

### CockroachDB

:::danger
Multi-node CockroachDB is **not supported** as a Dovetail production backend. CockroachDB sequences are cached per-node and are **not guaranteed to be monotonic across nodes**, which violates Dovetail's etcd-revision invariant. Single-node CockroachDB is acceptable for development and the E2E test harness only.
:::

Operational notes:

- `LISTEN` / `NOTIFY` is not implemented. With `--notify-mode=auto` Dovetail's probe detects this and engages the polling fallback automatically. Use `--notify-mode=poll` to skip the probe and suppress all related log noise.
- `REPEATABLE READ` is transparently upgraded to `SERIALIZABLE`, which can increase `40001` serialisation-failure retries under contention.
- Aggressive autovacuum / `lock_timeout` `ALTER TABLE` settings are accepted as no-ops; they don't break startup but they don't take effect either.

### YugabyteDB

YugabyteDB's YSQL is wire-compatible with PostgreSQL but, like CockroachDB, ships sequences that are cached-and-monotonic per-node rather than per-cluster. Cross-tablet HA of Dovetail's sequence allocator has not been tested; **treat multi-node YugabyteDB as you would multi-node CockroachDB until proven otherwise**.

Operational notes:

- `LISTEN` / `NOTIFY` is not implemented. Use `--notify-mode=poll` (or rely on the auto-probe) to suppress repeated `pgNotifier: failed to LISTEN` warnings.
- YSQL binds only to `advertise_address`; intra-cluster healthchecks must use that hostname rather than `127.0.0.1`.

### Citus

Citus is Postgres with a coordinator + worker topology. Because Citus runs full Postgres on the coordinator, `pg_notify` works end-to-end **when Dovetail's connection pool terminates at a single coordinator endpoint**. Cross-coordinator routing of `LISTEN` / `NOTIFY` traffic is not supported.

Operational notes:

- Dovetail's tables are **not distributed** by Citus; the extension is loaded but Dovetail's tables remain colocated on the coordinator.
- For horizontal scale across workers, use [schema-level sharding](namespace-management.md) by calling `citus_schema_distribute('tenant_<namespace>')` per Dovetail namespace. This uses Dovetail's existing per-namespace schema model rather than distributing individual tables. See the Citus documentation on [schema-based sharding](https://docs.citusdata.com/en/stable/get_started/concepts.html#schema-based-sharding) for the underlying model.
- Schema-level sharding via `citus_schema_distribute` has not been load-tested by the Dovetail project. Treat it as exploratory.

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

Dovetail manages its own tables in the user's default schema. Before the first start, set up the database with `fencing-init`. This creates the tables and the revision fencing metadata. Dovetail will not start until this has been done, even on an empty database.

```bash
GOLANG_PROTOBUF_REGISTRATION_CONFLICT=warn dovetail-ctl db fencing-init \
  --dsn="postgres://dovetail_default:your-secure-password@localhost:5432/dovetail" --confirm-offline
```

Run it while no Dovetail instance is running. See [Revision Fencing](../operations/revision-fencing.md#offline-initialization).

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
wal_compression = lz4             # Compress full-page images (see Performance Tuning)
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
    image: postgres:16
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

Use `--postgres-max-connections` (or `DOVETAIL_POSTGRES_MAX_CONNECTIONS`) to give each Dovetail instance its usable connection budget. Two of those connections go to a small control pool used for revision fencing. Dovetail divides the rest among its write, read, watch, and lease pools. For example, if PostgreSQL can spare 270 connections for three Dovetail instances, configure each instance with 90:

```bash
dovetail --postgres-max-connections=90
```

Reserve PostgreSQL capacity for administrative access, other applications, and reserved connection classes before dividing the remainder among instances. Do not give every instance the server-wide `max_connections` value.

Individual pool flags remain available for workload tuning. They override the automatically calculated value after sizing; Dovetail does not rebalance the remaining pools. Startup fails if the final write + read envelope + lease maxima, plus the 2 control connections, exceed the per-instance budget. The watch pool is carved from the read envelope and is not counted twice.

When the setting is zero, Dovetail detects PostgreSQL's limit and subtracts reserved connection classes. Explicitly setting a positive budget is recommended for shared and multi-instance databases because server-wide detection cannot determine how much capacity belongs to one process.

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

### Write-Ahead Log with a Synchronous Standby

On layouts where compaction deletes rows (hash-partitioned or plain `kv_events`), it deletes old
rows at roughly the write rate. On the PostgreSQL 16+ layout it moves the rows it keeps and drops
whole partitions instead. Either way, after every checkpoint,
the first change to each page writes a full-page image to the WAL; with data checksums on (the
default from PostgreSQL 18), so do hint-bit updates made by reads. A synchronous standby must
receive all of it before each commit returns. With the default `max_wal_size = 1GB`, checkpoints come often, and that WAL
volume costs write throughput.

```ini
wal_compression = lz4
max_wal_size = 8GB      # or more; larger values mean fewer checkpoints and longer crash recovery
```

Measured on a 64-core Dovetail host with PostgreSQL 18 and a synchronous standby: with the default
WAL settings, compacting every second cost 2–10% of write throughput against compacting hourly.
With `wal_compression = lz4` and `max_wal_size = 8GB`, compaction kept up with writes up to 32,768
clients, and throughput with compaction every second was 7–13% above compacting hourly on the
default settings. Both settings take effect on reload.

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

Unary Range RPCs also have an ingress deadline: `--range-request-timeout=30s`
is used only when the client supplies no deadline (`0` selects the same compiled
default). `--range-request-max-timeout=0` leaves client deadlines uncapped; a
positive value clamps the request deadline. Both settings reject negatives and
exclude Txn operations containing Range, Watch, and other streams.

On vanilla PostgreSQL and Citus, marked unary Range work uses a transaction-local
`statement_timeout` as a SQL backstop. Each statement's budget is recomputed from
the remaining request deadline and clamped to PostgreSQL's signed 32-bit
millisecond range, with a minimum positive value of 1 ms (never `0`, which would
disable the timeout). A stricter existing administrator-configured timeout is
preserved. The request context still bounds the whole operation, including
connection acquisition and multiple statements; the SQL timeout is not a fresh
whole-request budget.

CockroachDB, YugabyteDB, and other unsupported PostgreSQL forks use context-only
cancellation for this policy, without the SQL backstop. Cancellation effectiveness
therefore depends on the driver's and database's cancellation support.

PostgreSQL SQLSTATE `57014` with the exact message
`canceling statement due to statement timeout` maps to gRPC `DeadlineExceeded`;
other `57014` cancellations map to `Canceled`, unless the request context already
identifies the failure as a deadline or cancellation. Successful handler results
are preserved, even if the deadline races with completion.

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

Dovetail compacts `kv_events` in the background. How it removes old events depends on the table layout: on new PostgreSQL 16+ databases it drops old partitions, and on other layouts it deletes rows in batches. See [Maintenance > Compaction Management](maintenance.md#compaction-management). Autovacuum is tuned aggressively on `kv_events` and `kv_latest` to reclaim space after row deletes. You can monitor the compaction point with:

```sql
SELECT compacted_revision, updated_at FROM kv_compaction;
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
