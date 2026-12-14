---
sidebar_position: 8
title: Backup & Recovery
---

# Backup & Recovery

Use a **bbolt snapshot** to transfer retained key events, leases and compaction metadata. Use a **PostgreSQL backup** to recover the database schema and Dovetail's own state, including fencing metadata. For point-in-time recovery, you need a physical base backup and the corresponding WAL archive, or a managed service with point-in-time recovery enabled.

## Snapshot Backup & Restore

Install [dovetail-ctl](../developer-guide/dovetail-ctl.md) on your `PATH`. For direct database commands, set `DOVETAIL_POSTGRES_DSN` to a writable connection string for the intended database and schema. The CLI opens the Dovetail backend, which can run schema setup even during export. Use a protected directory and a new filename for each backup.

```bash
export GOLANG_PROTOBUF_REGISTRATION_CONFLICT=warn
umask 077
```

### Creating a Snapshot

Choose one method. For a running server, use the etcd Maintenance API. These examples assume a local plaintext listener; for mTLS, use `etcdctl` with the endpoint's CA and client credentials.

```bash
etcdctl --endpoints=http://localhost:3379 snapshot save backup.db
```

Or use the Dovetail CLI:

```bash
dovetail-ctl snapshot save backup.db --endpoints=http://localhost:3379
```

For an offline export with Dovetail stopped, connect directly to PostgreSQL:

```bash
dovetail-ctl snapshot save backup.db --dsn="${DOVETAIL_POSTGRES_DSN:?}"
```

The gRPC stream includes a trailing SHA-256 checksum. Direct export writes the bbolt file without that trailer. Use the streamed format when the destination tooling requires the checksum. `dovetail-ctl` defaults to a `5m` timeout for save and restore; adjust `--timeout` for larger datasets.

### Inspecting a Snapshot

```bash
dovetail-ctl snapshot status backup.db
dovetail-ctl snapshot verify backup.db
dovetail-ctl snapshot restore backup.db --dry-run
```

`status` reports entry counts, revision range and metadata. The key count includes historical entries and tombstones, so it may exceed the live key count. `verify` checks for the `key`, `meta` and `lease` buckets, iterates keys and leases, checks main revision ordering and reads metadata. It does not verify the trailing checksum. The restore dry run summarizes the file without connecting to the target. Neither check proves that the target can import the snapshot.

### Restoring a Snapshot

1. Inspect the file and back up any existing target data. Stop all Dovetail processes and other writers and prevent automatic restarts. Verify the target DSN and `search_path`. For a new target, complete [offline initialization](../operations/revision-fencing.md#offline-initialization) and keep Dovetail stopped.
2. Restore directly to PostgreSQL. A running Dovetail server rejects `--endpoints` restore. `--confirm-offline` confirms that you stopped writers; the CLI does not check this for you.

   ```bash
   dovetail-ctl snapshot restore backup.db \
     --dsn="${DOVETAIL_POSTGRES_DSN:?}" --confirm-offline
   ```

   If `kv_events` contains rows, the command refuses to proceed. Only if you intend to **replace** that data, repeat the command with `--force`. This is not a merge.
3. If import fails, keep writers stopped and follow [Restore and Reset](../operations/revision-fencing.md#restore-and-reset). On success, start Dovetail and check the endpoint and representative keys before reconnecting workloads:

   ```bash
   etcdctl --endpoints=http://localhost:3379 endpoint status --write-out=table
   etcdctl --endpoints=http://localhost:3379 get / --prefix --keys-only --limit=10
   ```

4. Restart clients, refresh caches and recreate watches from a fresh read. The new revision floor may exceed the imported revisions. Restored lease expiry is calculated from each stored TTL at import time, so downtime after import consumes that TTL.

## Migrating from etcd to Dovetail

Rehearse the migration on an isolated target with your exact tool versions. The importer reads key history, leases and compaction metadata; configure membership, access controls and certificates separately.

1. Quiesce source writers, including Kubernetes API servers, before the final snapshot. Leave etcd running for the export. Select one source endpoint:

   ```bash
   etcdctl --endpoints=https://etcd-host:2379 \
     --cacert=/etc/etcd/ca.crt --cert=/etc/etcd/client.crt \
     --key=/etc/etcd/client.key snapshot save backup.db
   ```

2. Follow [Restoring a Snapshot](#restoring-a-snapshot) on a new Dovetail database. Compare representative keys with the source and verify the target's [TLS configuration](tls-security.md).
3. Point clients at the new endpoint. For Kubernetes, update `--etcd-servers` and the matching `--etcd-cafile`, `--etcd-certfile` and `--etcd-keyfile` settings before restarting the API servers. Check `kubectl get nodes` and `kubectl get pods -A` and verify a controlled write. Keep the old endpoint isolated from writers.

## Migrating from Dovetail to etcd

Stop client writes and take a **streamed** snapshot from Dovetail. Validate it with the target etcd release before cutover. For example, to stage a single local member in a new data directory:

```bash
etcdctl --endpoints=http://localhost:3379 snapshot save dovetail-backup.db
etcdutl snapshot status dovetail-backup.db --write-out=table
etcdutl snapshot restore dovetail-backup.db \
  --data-dir=./etcd-restored --name=etcd-node-1 \
  --initial-cluster=etcd-node-1=http://localhost:2380 \
  --initial-advertise-peer-urls=http://localhost:2380
```

Start etcd with the restored directory, member name and matching peer URLs. For multiple members, restore the same snapshot separately for each member with its own name, directory and peer URL and a shared cluster list. Verify reads and writes on the isolated cluster before switching clients. Do not use the raw snapshot as an etcd data directory.

## PostgreSQL-Native Backups

### pg_dump (Logical Backup)

This example backs up the whole `dovetail` database and restores to a separate database. Use PostgreSQL roles with the necessary privileges and provision any required roles and extensions on the destination first.

```bash
pg_dump -Fc -f dovetail_backup.dump -h localhost -U dovetail dovetail
createdb -h localhost -U postgres dovetail_restored
pg_restore --exit-on-error -h localhost -U postgres \
  -d dovetail_restored dovetail_backup.dump
```

Check the Dovetail role's `search_path` before starting it against the restored database.

### Physical Backup and Point-in-Time Recovery

For a self-managed PostgreSQL cluster, configure and verify continuous WAL archiving. With a replication role and an empty destination, take a base backup:

```bash
pg_basebackup -D /backup/base -h localhost -U replication -Fp -Xs -P
```

Keep the WAL needed from the base backup through the desired recovery point. Follow the [PostgreSQL recovery procedure](https://www.postgresql.org/docs/current/continuous-archiving.html) or your provider's restore procedure to recover into an isolated instance.

## Disaster Recovery

A native restore returns revision metadata to the backup's point in time. Unlike an offline snapshot import into an existing fenced database, it cannot account for revisions allocated after that backup. Prevent writes to the old database before cutover. Confirm the recovered database, role and schema, then start Dovetail against the recovered target and rebuild client caches and watches.

Keep encrypted backups off-site and monitor backup and WAL archive failures. Rehearse restores on isolated targets, compare known data and verify application reads and writes. Use the latest recoverable point and measured time to resume service to evaluate your recovery objectives.
