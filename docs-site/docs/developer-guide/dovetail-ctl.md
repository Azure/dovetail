---
sidebar_position: 4
title: "dovetail-ctl Reference"
---

# dovetail-ctl Reference

Use `snapshot` for bbolt files, `db` for direct PostgreSQL operations, `maintenance` for admin status and `tls` to generate certificates.

## Installation

From the repository root, build the CLI and add it to your shell's `PATH`:

```bash
make dovetail-ctl
export PATH="$PWD/bin:$PATH"
dovetail-ctl --help
```

The current source build uses one set of etcd protobuf definitions. If you use
the **v0.18.0** CLI, set `GOLANG_PROTOBUF_REGISTRATION_CONFLICT=warn` for that
process to avoid a startup panic. That version prints duplicate registration
warnings before running the command.

For direct PostgreSQL commands, set `DOVETAIL_POSTGRES_DSN` to a writable connection string for the intended database, role and `search_path`. Pass it explicitly with `--dsn`. Opening the backend can run schema setup even for inspection commands. Follow the [upgrade procedure](../admin-guide/maintenance.md#upgrades) before using a new binary against an old database.

## Snapshot Commands

See [Backup & Recovery](../admin-guide/backup-recovery.md) for migration and recovery procedures. Snapshot files contain key values; use a protected directory. Save and restore accept `--timeout` (default `5m`).

### snapshot save

Choose one source. `--endpoints` takes precedence over `--dsn`. The gRPC stream includes a trailing SHA-256 checksum; direct export writes just the bbolt file. For an mTLS endpoint use `etcdctl snapshot save` with client credentials; `dovetail-ctl snapshot save` has no client certificate flags.

```bash
# Running server, local plaintext listener
dovetail-ctl snapshot save backup.db --endpoints=http://localhost:3379

# Offline export directly from PostgreSQL
dovetail-ctl snapshot save offline.db --dsn="${DOVETAIL_POSTGRES_DSN:?}"
```

### snapshot restore

Preview the file locally with `--dry-run`. This skips the database connection and cannot validate the target.

```bash
dovetail-ctl snapshot restore backup.db --dry-run
```

Back up the target, stop all Dovetail processes and other writers, and prevent automatic restarts. Complete [offline initialization](../operations/revision-fencing.md#offline-initialization) on a new target. Keep writers stopped during import.

```bash
dovetail-ctl snapshot restore backup.db \
  --dsn="${DOVETAIL_POSTGRES_DSN:?}" --confirm-offline
```

`--confirm-offline` is required on fenced databases. Add `--force` only to replace existing data when `kv_events` contains rows. Omit `--endpoints`: it selects the rejected gRPC restore path even if `--dsn` is also set. After success, restart Dovetail and rebuild watches from fresh reads.

### snapshot status

```bash
dovetail-ctl snapshot status backup.db
```

Reports key and lease counts, revision range, consistent index, compacted revision and term. `Keys` counts stored entries, including historical revisions and tombstones.

### snapshot verify

```bash
dovetail-ctl snapshot verify backup.db
```

Checks for the `key`, `meta` and `lease` buckets, iterates key and lease records, checks for decreasing main revisions and reads metadata. This does not validate the trailing checksum or test a database import.

## DB Commands

Each `db` subcommand requires `--dsn` and accepts `--timeout` (default `30s`). Use `--json` for inspection results. Fencing initialization and fenced reset print text.

| Command | Result | Additional flags |
|:---|:---|:---|
| `db stats` | Cluster ID, keys, tombstones, event counts, revisions, leases and table sizes | |
| `db info` | Cluster ID, legacy revision sequence position and visible revision. The sequence does not track fenced reservations. | |
| `db keys count` | Key counts by range | `--prefix`, `--start`, `--end`, `--include-tombstones` |
| `db keys list` | Keys and metadata | `--prefix`, `--start`, `--end`, `--limit` (100), `--show-values`, `--value-max-len` (256) |
| `db keys delete` | Direct deletion is rejected on fenced databases, even offline. Use the KV API for selective deletes. | `--dry-run` counts matches for `--prefix`, `--start` or `--end` before the fencing check. |
| `db events count` | Event count | |
| `db events range` | Minimum and maximum revisions and event IDs | |
| `db compaction status` | Compaction point, update time, maximum revision and revision gap, not an event count | |
| `db leases count` | Active and expired lease counts | |
| `db leases list` | Lease details and TTLs | `--limit` (100), `--show-expired` |
| `db fencing-init` | Initialize fencing or check existing metadata | `--confirm-offline`, `--dry-run` |
| `db reset` | **Erase keys, events and leases.** Fenced reset preserves the cluster ID and revision floor. | `--force`, `--confirm-cluster-id`, `--confirm-offline`, `--dry-run` |

For key ranges, `--start` is inclusive and `--end` is exclusive. For example:

```bash
dovetail-ctl db keys list --dsn="${DOVETAIL_POSTGRES_DSN:?}" --prefix=/registry/ --limit=10
```

### Offline commands

Stop all Dovetail processes and other writers before initialization or reset. `--confirm-offline` is your attestation, not an automated check.

```bash
# Initialize a new database or check existing fencing metadata
dovetail-ctl db fencing-init --dsn="${DOVETAIL_POSTGRES_DSN:?}" --confirm-offline

# Inspect the cluster ID before considering a reset
dovetail-ctl db info --dsn="${DOVETAIL_POSTGRES_DSN:?}"
```

Both dry runs skip the database connection. `fencing-init --dry-run` still requires `--confirm-offline`; `reset --dry-run` requires `--force` and a nonzero cluster ID but cannot check that it matches. Both require `--dsn`. For the destructive command and restart procedure, see [Restore and Reset](../operations/revision-fencing.md#restore-and-reset).

## Maintenance Commands

### maintenance status

```bash
dovetail-ctl maintenance status --endpoints=http://localhost:6060 --timeout=10s
```

The example shows both defaults. The CLI queries `/admin/api/maintenance/status` on one instance over HTTP, even if given an HTTPS URL. The pprof listener and `--admin-ui` must be enabled. The endpoint can report `{"enabled":false}` when worker status is unavailable; check the leader's logs to confirm [maintenance activity](../admin-guide/maintenance.md#checking-maintenance-status).

## TLS Certificate Commands

Create the output directory first. The commands default to the current directory and can overwrite files with the same names. Keep the CA private key on the signing host. Both signing commands require explicit `--ca-file` and `--ca-key-file` paths.

### Generate CA

```bash
umask 077
mkdir certs
dovetail-ctl tls create-ca --output-dir=certs
```

Writes `ca.crt` and `ca.key`. Defaults: `--ca-name=dovetail-ca`, `--organization=Dovetail`, `--country=US`, `--valid-days=3650`.

### Generate Server Certificate

```bash
dovetail-ctl tls create-server-cert \
  --ca-file=certs/ca.crt --ca-key-file=certs/ca.key \
  --output-dir=certs --hostnames=dovetail.example.com,localhost
```

Writes `server.crt` and `server.key`. Set `--hostnames` and `--ips` to the DNS names and addresses clients use. Defaults: `--server-name=dovetail-server`, `--hostnames=localhost,dovetail`, `--ips=127.0.0.1,::1`, `--valid-days=365`.

### Generate Client Certificate

```bash
dovetail-ctl tls create-client-cert \
  --ca-file=certs/ca.crt --ca-key-file=certs/ca.key \
  --output-dir=certs --client-name=admin
```

`--client-name` sets the common name and output filenames (`admin.crt` and `admin.key` here). Defaults: `--client-name=dovetail-client`, `--organization="Dovetail Client"`, `--valid-days=365`.

## Examples

### Start a local server with mutual TLS

Generate the certificates above, install `dovetail` on your `PATH` and export `DOVETAIL_POSTGRES_DSN` for the server. Complete [offline initialization](../operations/revision-fencing.md#offline-initialization) before starting Dovetail:

```bash
dovetail --cert-file=certs/server.crt --key-file=certs/server.key \
  --trusted-ca-file=certs/ca.crt --client-cert-auth
```

From another shell with the client credentials, check the listener:

```bash
etcdctl --endpoints=https://localhost:3379 --cacert=certs/ca.crt \
  --cert=certs/admin.crt --key=certs/admin.key endpoint status
```
