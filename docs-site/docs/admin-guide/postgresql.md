---
sidebar_position: 6
title: PostgreSQL
---

# PostgreSQL Guide

PostgreSQL is the durable storage engine for Dovetail. This guide covers setup, configuration, and optimization for your database.

## Overview

Use `--backend=postgres` (the default) and point Dovetail at a writable PostgreSQL endpoint. On a managed service, check schema ownership, connection limits, available extensions, and failover behavior. Dovetail detects several [PostgreSQL flavors](#distributed-postgresql-compatibility) and adjusts some queries and schema choices. Wire compatibility alone does not establish that an engine can run Dovetail.

## Running on Kubernetes

For operator-managed PostgreSQL, such as [CloudNativePG](https://cloudnative-pg.io/), use the read/write Service in the DSN. Mount the DSN from a Secret and pass its path with `--postgres-dsn-file`. Complete [offline initialization](#schema-creation) before starting server replicas.

## Version Requirements

The repository's integration setup uses PostgreSQL 16. Version 16 is the cutoff for automatic revision-range partitioning on vanilla PostgreSQL, not a general minimum-version check. New databases use these `kv_events` layouts:

| Detected flavor | Default layout | Unary Range SQL timeout and compaction selection settings |
| --- | --- | --- |
| Vanilla PostgreSQL 16+ | Live tier and revision-range partitions | Applied |
| Earlier vanilla PostgreSQL | Hash partitions by `event_id` | Applied |
| Citus | Hash partitions by `event_id` | Applied |
| CockroachDB, YugabyteDB, unknown | Plain table | Skipped |

The range layout lets compaction retain needed events and drop whole old partitions. Other layouts use row deletes. An existing table keeps its layout across upgrades. See [Maintenance > Compaction Management](maintenance.md#compaction-management).

## Required PostgreSQL Features

Dovetail uses the following PostgreSQL features, among others. The revision protocol also depends on durable transactions, row locking, and consistent visibility across sessions.

| Feature | Used For |
| --- | --- |
| `GENERATED ALWAYS AS IDENTITY` columns | Event IDs in the event log (`kv_events`) |
| `CREATE SEQUENCE` | Schema setup includes `revision_seq`. The fenced writer reserves revisions through durable epoch metadata. |
| `INSERT ... ON CONFLICT DO UPDATE` / `DO NOTHING` | Upsert semantics for KV, leases, compaction acknowledgements |
| `RETURNING` clause | Returning generated revisions and event IDs |
| Extended-query protocol with server-side prepared statements | Connection pool runs in `QueryExecModeCacheStatement` mode |
| `pgx.Batch` / pipelined commands | Write batching |
| `TIMESTAMPTZ` + interval arithmetic (`now() + interval '1 second' * X`) | Lease and heartbeat queries |
| `GREATEST()` | Monotonic watermark updates |
| `ALTER TABLE ... ADD COLUMN IF NOT EXISTS` | Idempotent schema migrations |
| `REPEATABLE READ` transaction isolation | Snapshot reads for consistent ranges |

## Optional Features and Fallbacks

Dovetail can use PostgreSQL `LISTEN` / `NOTIFY` for these cross-instance wake-ups:

| Channel | Purpose |
| --- | --- |
| `revision_watermark` | Payload-free hint to refresh the fenced revision observer |
| `watch_pattern_changed` | Compaction acknowledgement wake-ups (`ack:` payloads; the channel name is kept for compatibility) |
| `compaction_advance` | Compaction revision advances |

Notifications are hints. The observer checks durable revision metadata even when notifications are enabled. The fenced controller handles leadership independently. In automatic mode a failed startup `LISTEN` / `pg_notify` probe selects polling; check the `Notify transport selected` startup log for the result.

The probe and the resulting transport choice are controlled by `--notify-mode` (env `DOVETAIL_NOTIFY_MODE`):

| Value | Behaviour |
| --- | --- |
| `auto` *(default)* | Probe at startup; use `LISTEN` / `NOTIFY` when supported, otherwise poll. |
| `notify` | Skip the probe and force `LISTEN` / `NOTIFY`. Listener failures are retried without automatically switching modes. |
| `poll` | Skip the probe and use polling, for example when the database or proxy lacks session notifications. |

`--watermark-sync-interval` controls durable discovery (default `20ms`). In poll mode `--notify-poll-watermark-interval` supplies the compaction listener tick (`250ms`), and `--notify-poll-ack-interval` controls the peer acknowledgement watcher (`500ms`). The separate leader, pattern, and compaction poll flags are parsed but unused. See [Configuration](configuration.md#postgresql-notification-mode).

## Distributed PostgreSQL Compatibility

The repository includes Compose examples and kubeadm/k3s E2E targets for these flavors. They exercise specific topologies, not production failover, multi-region operation, or arbitrary versions. Verify that the chosen engine supports the maintenance SQL and monitoring views you need. The leader's maintenance worker is enabled by default; use `--pg-maintenance-enabled=false` where those commands are unavailable.

### CockroachDB

`docker-compose.dovetail-cockroach.yml` runs an insecure single-node development database. It does not establish multi-node support. Dovetail avoids PostgreSQL hash partition syntax and uses separate tombstone-order probes during compaction.

### YugabyteDB

`docker-compose.dovetail-yugabyte.yml` connects to YSQL on `yugabyte:5433`. Dovetail uses a plain event table to avoid creating many distributed child tables and uses separate tombstone-order probes. The example does not demonstrate multi-node HA.

### Citus

`docker-compose.dovetail-citus.yml` registers a worker and points Dovetail at one coordinator. Dovetail does not distribute its tables or schemas to the worker. The example does not establish support for distributed tables, schema sharding, or cross-coordinator notification delivery.

## Database Setup

### Create Database and User

Create a database and role with permission to create and alter tables in `public`. For independent stores, use separate databases, roles and endpoints. The [data isolation guide](namespace-management.md#setting-up-a-tenant) includes the `psql` commands and explains why a separate `search_path` is not an access boundary.

### Schema Creation

Stop all Dovetail instances and other writers, then run [offline initialization](../operations/revision-fencing.md#offline-initialization) with the server's DSN. This creates the tables and revision fencing metadata. Even an empty database needs initialization before startup.

For a local PostgreSQL configuration see the [Docker Compose example](deployment.md#docker-compose). For settings used in a specific measured environment, see [Benchmarks](../benchmarks.mdx#environment). Check peak concurrency before increasing `work_mem`: multiple operations per query and multiple sessions can each use that amount.

## Connection Pooling

### PgBouncer

If you put PgBouncer in front of Dovetail, use **session pooling** to preserve `LISTEN` registrations and session settings. Check prepared statement behavior and ensure the proxy has enough server connections for long-lived clients.

### Connection Pool Sizing

Use `--postgres-max-connections` (or `DOVETAIL_POSTGRES_MAX_CONNECTIONS`) to size each instance's pools. Two connections in the budget go to revision control. Dovetail divides the rest among its write, read, watch, and lease pools. Range-partitioned databases also have a **separate pool of up to two connections per instance** for partition creation. For example, with 180 spare connections and two instances on this layout, reserve four for partition maintenance and divide the remaining 176 by two:

```bash
dovetail --postgres-max-connections=88
```

Reserve PostgreSQL capacity for administrative access, other applications, and reserved connection classes before dividing the remainder among instances. Do not give every instance the server-wide `max_connections` value.

Individual pool flags remain available for workload tuning. They override the automatically calculated value after sizing; Dovetail does not rebalance the remaining pools. Startup fails if the final write + read envelope + lease maxima, plus the 2 control connections, exceed the per-instance budget. The watch pool is carved from the read envelope and is not counted twice.

When the setting is zero, Dovetail detects PostgreSQL's limit and subtracts reserved connection classes. Explicitly setting a positive budget is recommended for shared and multi-instance databases because server-wide detection cannot determine how much capacity belongs to one process.

## High Availability

### Streaming Replication

For synchronous replication, configure a standby and include its replication `application_name` in `synchronous_standby_names`. The example assumes a standby named `standby1`. Commits that require synchronous replication can wait if no eligible standby is available.

**Primary settings:**
```ini
wal_level = replica
max_wal_senders = 5
wal_keep_size = 1GB
synchronous_standby_names = 'FIRST 1 (standby1)'
synchronous_commit = on
```

**Standby settings:**
```ini
hot_standby = on
```

### Managed Services

Point the DSN at the provider's writable endpoint. Failover can interrupt in-flight requests and leadership renewal. Verify endpoint resolution, reconnection, and revision continuity under failover before relying on a recovery time.

## Storage Requirements

For a growing store, [size PostgreSQL and Dovetail together](#database-and-process-sizing). For independent databases on a shared server, [measure aggregate demand](#size-a-fleet) before assigning per-process budgets.

### Estimating Storage

Estimate the event payload from the number of retained events times their average key and value size. Add space for `kv_latest` metadata, indexes, WAL, dead tuples, and maintenance operations. Revision history depends on write rate, compaction, and retained live versions; key count alone is a poor predictor.

To measure the database that Dovetail uses, connect to it and run:

```sql
SELECT current_database(), pg_database_size(current_database()) AS database_bytes;
```

This includes tables, indexes, unused space and other objects in the database. It excludes the server's WAL directory and backups. See [Monitoring PostgreSQL](#monitoring-postgresql) for per-table queries.

### Recommendations

Measure growth over several compaction and checkpoint cycles with representative writes. Include child partitions when measuring table sizes. Reserve additional space for replication lag, backups, and index rebuilds.

## Performance Tuning

### Database and process sizing

Use [monitoring](/admin-guide/monitoring) to identify the bottleneck. Check CPU and memory on both the Dovetail leader and PostgreSQL. For slow commits, check WAL flush times and synchronous standby latency. Change one resource at a time while keeping workload and durability settings constant.

### Size a fleet

Measure idle CPU and memory across all replicas and standbys, then repeat under peak load. Include overlapping replicas during upgrades in the [connection budget](#connection-pool-sizing). Check each store's p99 latency and errors during a burst from one tenant and during simultaneous reconnects.

### Write-Ahead Log with a Synchronous Standby

Row cleanup and partition retirement generate WAL. With `full_page_writes` enabled, the first change to a page after a checkpoint can add a full-page image. With synchronous replication and `synchronous_commit=on`, commits wait for standby WAL flush.

`--sync-commit` sets a session default, not the durability policy for fenced transactions. Even though the dedicated lease pool defaults to `off`, fenced leases require `on`, as do revision control and guarded metadata. Prepared revision writes use `off` locally, then wait for synchronous watermark publication before acknowledgement. PostgreSQL flushes WAL in order, so the publication flush covers the preceding writes.

When tuning `wal_compression` or `max_wal_size`, compare WAL volume, checkpoint frequency and commit latency before and after the change.

### Autovacuum

Schema setup attempts to set the following scale factors on the high-update `kv_latest` table. Check the actual settings before tuning them further.

```sql
ALTER TABLE kv_latest SET (
    autovacuum_vacuum_scale_factor = 0.01,
    autovacuum_analyze_scale_factor = 0.005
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

Track connections relative to the available budget, buffer hit ratio, replication lag and changes in cumulative counters such as deadlocks. Compare them with the workload's normal range and latency requirements.

### Useful Queries

```sql
-- Check connection count
SELECT count(*) FROM pg_stat_activity WHERE datname = 'dovetail';

-- Check table and partition sizes in the active namespace
SELECT relname, pg_size_pretty(pg_total_relation_size(relid))
FROM pg_stat_user_tables
WHERE schemaname = current_schema()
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

The leader evaluates `VACUUM`, `ANALYZE`, and `REINDEX` actions every five minutes by default. Review [maintenance thresholds and cooldowns](configuration.md#postgresql-maintenance-flags) before scheduling additional work. PostgreSQL autovacuum runs independently.

Dovetail compacts `kv_events` in the background, retiring old partitions on the range layout and deleting rows in batches on other layouts. See [Maintenance > Compaction Management](maintenance.md#compaction-management). Monitor the logical compaction point with:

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
