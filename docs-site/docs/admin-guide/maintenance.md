---
sidebar_position: 9
title: Maintenance
---

# Maintenance Guide

## Compaction

The leader checks whether to advance the compaction point every `--compaction-interval` (default `1s`). It targets the current revision minus `--compaction-gap` (default `100000`). Size the gap for the history your clients need to reconnect. A revision gap is not a time interval or a count of stored rows.

Once history is compacted, clients requesting unavailable revisions must read the current state and restart their watches. Physical cleanup follows separately. It preserves events needed for current values and previous values referenced by retained events.

A negative interval, such as `--compaction-interval=-1s`, disables the background compaction worker. Monitor storage growth if you disable it.

### Manual Compaction

Use `etcdctl` if you need to discard history sooner. Check the current revision and the existing compaction point first. For a local plaintext server and a PostgreSQL session using Dovetail's schema:

```bash
etcdctl --endpoints=http://localhost:3379 endpoint status --write-out=table
```

```sql
SELECT compacted_revision, updated_at FROM kv_compaction WHERE id = 1;
```

Set `COMPACT_TO` to a revision above the existing compaction point and no higher than the current revision. For example, if the current revision is 75000 and you want to retain the last 10000 revisions, use 65000 if it advances the point.

```bash
etcdctl --endpoints=http://localhost:3379 compact "${COMPACT_TO:?}"
```

Increasing the configured gap later cannot recover discarded history.

### Compaction Management

Each pass checks up to `--compaction-batch-size` keys in `kv_latest`, in key order.
It deletes tombstones older than the compaction point and skips rows locked by
writers. A sweep ends at the highest key seen when it began. The next sweep
starts at the beginning and revisits skipped rows. On large stores, a tombstone
can therefore remain in the index for many passes after logical compaction.

Tombstone cleanup uses a three-second SQL statement timeout. Within the normal
five-second metadata deadline, it reserves the last second for commit or rollback.
If cleanup fails, look for `operation=compact_latest_tombstones` and the `stage`
and `stage_elapsed` fields in the revision failure log.

The layout of `kv_events` determines how Dovetail removes old events:

| New database | Layout | Cleanup |
|:---|:---|:---|
| Vanilla PostgreSQL 16 or newer | Revision ranges with live and retained tiers | Preserve required events and retire old partitions. |
| Earlier PostgreSQL versions and Citus | Hash partitions | Delete rows in batches. |
| CockroachDB and YugabyteDB | Plain table | Delete rows in batches. |

Upgrading PostgreSQL does not convert an existing table. To change layouts, provision a new database and plan a [snapshot migration](backup-recovery.md#restoring-a-snapshot).

## Automated PostgreSQL Maintenance

The leader runs PostgreSQL maintenance by default. Set `--pg-maintenance-enabled=false` to disable it. The default evaluation interval is `5m` and the action budget is `60s` per cycle. Set `--pg-maintenance-window=02:00-06:00` to restrict cycle starts to that UTC window. An empty or unparseable window allows maintenance at any time.

| Action | Default criteria | Cooldown |
|:---|:---|:---|
| `VACUUM` | At least 10000 dead tuples **and** a dead/live ratio of at least 0.05 | 30 minutes per table |
| `ANALYZE` | Neither manual nor automatic analysis in the last two cooldown periods | 1 hour per table |
| `REINDEX INDEX CONCURRENTLY` | Invalid index or estimated bloat of at least 0.3 on two consecutive checks | 24 hours per index |

Index discovery targets `public`. Check indexes in other schemas separately. Dovetail can recommend `pg_repack` but does not run it. If you need optional extensions such as `pgstattuple` or `pg_repack`, provision them during offline maintenance. Feature discovery does not install them.

### Checking Maintenance Status

With the admin UI enabled and the pprof/admin listener reachable, query its HTTP endpoint, which defaults to loopback port 6060:

```bash
GOLANG_PROTOBUF_REGISTRATION_CONFLICT=warn dovetail-ctl maintenance status \
  --endpoints=http://localhost:6060
```

The admin endpoint can return `{"enabled":false}` when it has no worker status, even when the fenced leader is running maintenance. Check the leader's logs for completed or failed actions and consult PostgreSQL statistics:

```sql
SELECT schemaname, relname, n_live_tup, n_dead_tup,
       last_vacuum, last_autovacuum, last_analyze, last_autoanalyze
FROM pg_stat_user_tables
WHERE schemaname = current_schema() AND relname LIKE 'kv%';
```

See the [Configuration Reference](configuration.md#postgresql-maintenance-flags) for thresholds and cooldown flags.

## Database Maintenance

Ordinary vacuuming makes space left by deleted rows available for reuse in PostgreSQL. If autovacuum falls behind, run a targeted vacuum outside a transaction using a role with maintenance privileges:

```sql
VACUUM (ANALYZE) kv_latest;
```

`VACUUM FULL` rewrites the table, requires additional disk space and takes an exclusive lock. Schedule downtime if you need that operation. Review index size and validity before deciding to rebuild indexes.

## Upgrades

1. Take a [backup](backup-recovery.md) and confirm you can recover it. Check the target database, role and `search_path`.
2. When upgrading from a release without fencing or one that uses the legacy watch index, disable automatic restarts and stop all old instances and other writers **before opening the database with the new binaries**, including direct CLI commands. Schema setup can drop `kv_watch_index`, `kv_watch_sequences`, `kv_watch_registry` and `watch_registry_version`. `watch_registry_ack` is still used for compaction acknowledgments.
3. If fencing is not initialized, follow [Offline Initialization](../operations/revision-fencing.md#offline-initialization) while all writers remain stopped. Do not mix older, unfenced binaries with the new release.
4. Start the upgraded instances, check endpoint status and logs, then resume traffic and automatic restarts. Verify compaction progress and backup completion after the upgrade.

See also [Namespace Management](namespace-management.md) and [TLS & Security](tls-security.md).
