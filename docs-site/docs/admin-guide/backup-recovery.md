---
sidebar_position: 8
title: Backup & Recovery
---

# Backup & Recovery

Dovetail supports two complementary backup approaches:

| Approach | Format | Server Required | Use Case |
|:---|:---|:---|:---|
| **Snapshot** (etcd-compatible) | bbolt file | Optional | Migration, portability, cross-system restore |
| **PostgreSQL-native** | pg_dump / WAL | No | Full database backup, point-in-time recovery |

Dovetail snapshots use the **same bbolt file format** as etcd snapshots. This means:

- `etcdctl snapshot save` works against a running Dovetail server
- A snapshot taken from etcd can be restored into Dovetail
- A snapshot taken from Dovetail can be restored into etcd
- Standard etcd tooling (`etcdctl`, `etcdutl`) works with Dovetail snapshots

## Snapshot Backup & Restore

### Snapshot Format

Dovetail snapshots are binary [bbolt](https://github.com/etcd-io/bbolt) database files — the exact same format that etcd uses for its snapshots. The file contains:

- All key-value data (including revision history, create/mod revisions, versions)
- All active leases
- Cluster metadata (compacted revision, term, consistent index)
- Compatibility buckets (members, auth, alarm) for etcd interoperability

These files are portable between etcd and Dovetail in both directions.

### Creating a Snapshot

#### Using `etcdctl` (against a running Dovetail server)

```bash
# etcdctl works natively — Dovetail implements the Maintenance.Snapshot RPC
ETCDCTL_API=3 etcdctl --endpoints=http://localhost:3379 snapshot save backup.db
```

#### Using `dovetail-ctl` via gRPC (against a running server)

```bash
GOLANG_PROTOBUF_REGISTRATION_CONFLICT=warn dovetail-ctl snapshot save backup.db --endpoints=http://localhost:3379
```

#### Using `dovetail-ctl` via direct PostgreSQL (no running server needed)

```bash
GOLANG_PROTOBUF_REGISTRATION_CONFLICT=warn dovetail-ctl snapshot save backup.db \
  --dsn="postgres://user:pass@localhost:5432/dovetail?sslmode=disable"
```

This is useful for creating backups without a running Dovetail server — for example, from a PostgreSQL replica or during maintenance windows.

### Inspecting a Snapshot

#### Status (summary)

```bash
GOLANG_PROTOBUF_REGISTRATION_CONFLICT=warn dovetail-ctl snapshot status backup.db
```

Output:
```
Snapshot: backup.db
  Keys:              15234
  Leases:            3
  Min revision:      1
  Max revision:      48291
  Consistent index:  48291
  Compacted rev:     45000
  Term:              2
```

#### Verify (structure check)

```bash
GOLANG_PROTOBUF_REGISTRATION_CONFLICT=warn dovetail-ctl snapshot verify backup.db
```

Checks:
- Required bbolt buckets exist (`key`, `meta`, `lease`)
- All key entries are valid protobuf and correctly ordered by revision
- All lease entries are valid protobuf
- Metadata fields are readable

Reports any structural issues found.

### Restoring a Snapshot

Restores run offline. A running Dovetail server rejects restore requests, so you cannot restore over gRPC with `--endpoints`.

1. Stop every Dovetail instance and anything else that writes to the database. Turn off automatic restarts while you work.
2. Run the restore directly against PostgreSQL:

   ```bash
   GOLANG_PROTOBUF_REGISTRATION_CONFLICT=warn dovetail-ctl snapshot restore backup.db \
     --dsn="postgres://user:pass@localhost:5432/dovetail?sslmode=disable" \
     --force --confirm-offline
   ```

3. Start Dovetail again.

**Flags:**
- `--dsn` — PostgreSQL connection string to restore into.
- `--force` — Required when the database already contains data. Without this flag, restore fails if `kv_events` has any rows.
- `--confirm-offline` — Says that you have stopped all Dovetail processes and other writers. Dovetail cannot check this for you. On a database that has been set up with `fencing-init`, restore fails without it.
- `--timeout` — Maximum time to wait for the restore to complete (default: `5m`).

#### Dry-run mode

Preview what a restore would do without modifying the database:

```bash
GOLANG_PROTOBUF_REGISTRATION_CONFLICT=warn dovetail-ctl snapshot restore backup.db --dry-run
```

`--dry-run` does not require `--dsn` or `--endpoints` — it only reads the snapshot file locally.

### What Happens During Restore

The restore replaces all data in one transaction. If the import fails, nothing is replaced. Revision numbers never go backward: after the restore, new writes get revisions higher than both the old database and the snapshot.

**Important:** Watch history does not survive a restore. Restart clients and watches after the restore. See [Revision Fencing](../operations/revision-fencing.md#restore-and-reset) for details.

## Migrating from etcd to Dovetail

This procedure migrates a running etcd-backed Kubernetes cluster (or any etcd workload) to Dovetail.

### Prerequisites

- A running etcd cluster with data
- A PostgreSQL instance for Dovetail
- `etcdctl` (v3.4+) or `etcdutl`
- `dovetail-ctl`

### Step-by-Step

**1. Create a snapshot from etcd**

```bash
ETCDCTL_API=3 etcdctl --endpoints=https://etcd-host:2379 \
  --cacert=/etc/etcd/ca.crt \
  --cert=/etc/etcd/client.crt \
  --key=/etc/etcd/client.key \
  snapshot save etcd-backup.db
```

**2. (Optional) Verify the snapshot**

```bash
GOLANG_PROTOBUF_REGISTRATION_CONFLICT=warn dovetail-ctl snapshot verify etcd-backup.db
```

**3. Start PostgreSQL and set up the database**

Start PostgreSQL, but keep Dovetail stopped. Then set up the database. `fencing-init` creates the tables and the revision metadata Dovetail needs before it can start:

```bash
GOLANG_PROTOBUF_REGISTRATION_CONFLICT=warn dovetail-ctl db fencing-init \
  --dsn="postgres://dovetail:secret@localhost:5432/dovetail?sslmode=disable" --confirm-offline
```

**4. Restore the snapshot, then start Dovetail**

With Dovetail still stopped:

```bash
GOLANG_PROTOBUF_REGISTRATION_CONFLICT=warn dovetail-ctl snapshot restore etcd-backup.db \
  --dsn="postgres://dovetail:secret@localhost:5432/dovetail?sslmode=disable" \
  --force --confirm-offline
```

Then start Dovetail however you deploy it.

**5. Point your workload at Dovetail**

For Kubernetes, update the API server's etcd endpoint:

```yaml
# kube-apiserver flags
--etcd-servers=http://dovetail-host:3379
```

If switching from TLS-enabled etcd to plain Dovetail, remove the `--etcd-cafile`, `--etcd-certfile`, and `--etcd-keyfile` flags (or configure TLS on Dovetail — see [TLS & Security](tls-security.md)).

**6. Verify**

```bash
kubectl get nodes
kubectl get pods -A
```

All existing resources should be visible. New writes (creating pods, ConfigMaps, etc.) should work immediately.

### Kubernetes-Specific Considerations

- **Certificates**: If your Kubernetes cluster uses etcd client certificates, you can configure Dovetail with TLS using `dovetail-ctl tls` commands, or switch to plaintext for the etcd endpoint.
- **Revision continuity**: Revisions are preserved exactly. Kubernetes watch caches will see consistent revision numbers.
- **Leases**: etcd leases (used by Kubernetes for leader election, node heartbeats) are restored with their original TTLs. The expiry timer restarts from the moment of restore.

## Migrating from Dovetail to etcd

If you need to move data back to a standard etcd cluster.

### Step-by-Step

**1. Create a snapshot from Dovetail**

```bash
# Via etcdctl (against running Dovetail):
ETCDCTL_API=3 etcdctl --endpoints=http://dovetail-host:3379 snapshot save dovetail-backup.db

# Or via dovetail-ctl:
GOLANG_PROTOBUF_REGISTRATION_CONFLICT=warn dovetail-ctl snapshot save dovetail-backup.db --endpoints=http://dovetail-host:3379

# Or directly from PostgreSQL (no running server):
GOLANG_PROTOBUF_REGISTRATION_CONFLICT=warn dovetail-ctl snapshot save dovetail-backup.db \
  --dsn="postgres://dovetail:secret@localhost:5432/dovetail?sslmode=disable"
```

**2. Restore into etcd using `etcdutl`**

```bash
# etcdutl (v3.5+) creates the WAL and snap directories etcd needs
etcdutl snapshot restore dovetail-backup.db \
  --data-dir=/var/lib/etcd \
  --name=etcd-node-1 \
  --initial-cluster=etcd-node-1=http://localhost:2380 \
  --initial-advertise-peer-urls=http://localhost:2380

# For etcd v3.4, use etcdctl instead:
ETCDCTL_API=3 etcdctl snapshot restore dovetail-backup.db \
  --data-dir=/var/lib/etcd \
  --name=etcd-node-1 \
  --initial-cluster=etcd-node-1=http://localhost:2380 \
  --initial-advertise-peer-urls=http://localhost:2380
```

**3. Start etcd with the restored data directory**

```bash
etcd --data-dir=/var/lib/etcd \
  --name=etcd-node-1 \
  --listen-client-urls=http://0.0.0.0:2379 \
  --advertise-client-urls=http://localhost:2379 \
  --listen-peer-urls=http://0.0.0.0:2380 \
  --initial-advertise-peer-urls=http://localhost:2380 \
  --initial-cluster=etcd-node-1=http://localhost:2380 \
  --initial-cluster-state=existing
```

**4. Point your workload at etcd**

```yaml
--etcd-servers=http://etcd-host:2379
```

### Important Notes

- `etcdutl snapshot restore` wraps the bbolt file with the WAL and Raft state that etcd requires. You cannot simply place the raw bbolt file in etcd's data directory.
- The `--name` and `--initial-cluster` flags must match your target etcd cluster topology.
- For multi-node etcd clusters, run `etcdutl snapshot restore` on each node with appropriate `--name` and peer URL values.

## PostgreSQL-Native Backups

For production deployments, PostgreSQL-native backups complement snapshot-based backups. Use these when you need point-in-time recovery, continuous backup, or when using managed database services.

### pg_dump (Logical Backup)

```bash
# Full backup of the dovetail database
pg_dump -Fc -f dovetail_backup.dump -h localhost -U dovetail dovetail

# Restore
createdb -h localhost -U postgres dovetail_restored
pg_restore -d dovetail_restored -h localhost -U postgres dovetail_backup.dump
```

### pg_basebackup (Physical Backup)

```bash
pg_basebackup -D /backup/base -h localhost -U replication -Fp -Xs -P
```

### WAL Archiving (Point-in-Time Recovery)

**postgresql.conf:**
```ini
wal_level = replica
archive_mode = on
archive_command = 'cp %p /backup/wal/%f'
```

### Managed Service Backups

Most managed PostgreSQL services (AWS RDS, Azure Database, Google Cloud SQL) provide automated backups with configurable retention and point-in-time recovery built in.

### When to Use PostgreSQL Backups vs. Snapshots

| Scenario | Recommended Approach |
|:---|:---|
| Migrate between etcd and Dovetail | Snapshot |
| Portable backup for disaster recovery | Snapshot |
| Point-in-time recovery | PostgreSQL WAL |
| Continuous backup with minimal RPO | PostgreSQL WAL |
| Managed database service | Service-native backups |
| Full database backup including schema | pg_dump |

### Backup Schedule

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

## Disaster Recovery

### Recovery Time Objective (RTO)

| Scenario | Expected RTO |
|:---|:---|
| Single Dovetail instance failure | < 5 minutes (restart) |
| PostgreSQL standby failover | < 1 minute |
| Snapshot restore (offline, with Dovetail stopped) | 1–5 minutes (depends on data size) |
| Full PostgreSQL restore | 15–60 minutes (depends on size) |

### Recovery Point Objective (RPO)

| Configuration | RPO |
|:---|:---|
| Synchronous PostgreSQL replication | 0 (no data loss) |
| Asynchronous replication | Seconds |
| WAL archiving | Minutes |
| Scheduled snapshots | Time since last snapshot |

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

1. **Test restores regularly** — A backup that cannot be restored is worthless. Schedule periodic restore tests.
2. **Use both approaches** — Snapshot for portability and migration; PostgreSQL-native for continuous protection.
3. **Store backups off-site** — Different region or cloud provider.
4. **Encrypt backups** — Snapshot files contain all key-value data in plaintext.
5. **Monitor backup completion** — Alert on backup job failures.
6. **Document recovery procedures** — Step-by-step runbooks for your team.
7. **Verify after restore** — Always run basic queries (`kubectl get nodes`, key counts, revision checks) after any restore operation.

### Namespace Data

Each namespace has its own PostgreSQL schema. A full database backup (`pg_dump` of the entire database) includes all namespaces. If you need to back up or restore a single namespace, you can use `pg_dump` with schema-specific options:

```bash
# Back up a single namespace schema
pg_dump -Fc -n tenant_prod -f prod_backup.dump dovetail

# Restore a single namespace schema
pg_restore -d dovetail -n tenant_prod prod_backup.dump
```

### Revision Continuity

After restore:
- Revision numbers continue from the restored state
- New writes receive revisions higher than the snapshot's max revision
- Watches need to reconnect
- Clients should handle `ErrCompacted` for revisions below the compacted revision
