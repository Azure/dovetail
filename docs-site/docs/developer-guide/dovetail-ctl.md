---
sidebar_position: 4
title: "dovetail-ctl Reference"
---

# dovetail-ctl Reference

`dovetail-ctl` is the management CLI for Dovetail. It provides administrative operations that are not part of the standard etcd API, including snapshot management, database inspection, maintenance monitoring, and TLS certificate generation.

## Overview

`dovetail-ctl` provides four command groups:

- **`snapshot`** — Save, restore, inspect, and verify etcd-compatible snapshots
- **`db`** — Inspect and manage the PostgreSQL database directly
- **`maintenance`** — Monitor PostgreSQL automated maintenance status
- **`tls`** — Generate CA, server, and client certificates for secure deployments

:::note Required environment variable
Run `dovetail-ctl` with `GOLANG_PROTOBUF_REGISTRATION_CONFLICT=warn` in its environment. Without it, the CLI panics at startup because of a known protobuf registration conflict. See [Revision Fencing](../operations/revision-fencing.md) for details. The easiest way is to export it once in your shell:

```bash
export GOLANG_PROTOBUF_REGISTRATION_CONFLICT=warn
```

The examples on this page assume you have done this.
:::

## Installation

`dovetail-ctl` is built alongside the main `dovetail` binary. If you are building from source:

```bash
make dovetail-ctl
# Binary is output to bin/dovetail-ctl
```

## Snapshot Commands

Manage etcd-compatible bbolt snapshots. Snapshots are portable between Dovetail and etcd in both directions. See [Backup & Recovery](../admin-guide/backup-recovery.md) for full usage guidance.

### snapshot save

Export data to an etcd-compatible bbolt snapshot file.

```bash
# Via gRPC (from a running server)
dovetail-ctl snapshot save backup.db --endpoints=localhost:3379

# Via direct PostgreSQL (no running server needed)
dovetail-ctl snapshot save backup.db --dsn="postgres://user:pass@host/db"
```

| Flag | Default | Description |
|:---|:---|:---|
| `--endpoints` | | Dovetail server endpoints (for gRPC export). |
| `--dsn` | | PostgreSQL connection string (for direct export). |
| `--timeout` | `5m` | Timeout for the save operation. |

### snapshot restore

Restore an etcd-compatible snapshot into Dovetail.

Stop all Dovetail processes before you restore. Then restore directly into PostgreSQL:

```bash
# Via direct PostgreSQL (all Dovetail processes stopped)
dovetail-ctl snapshot restore backup.db --dsn="postgres://user:pass@host/db" --force --confirm-offline

# Dry-run (no connection needed)
dovetail-ctl snapshot restore backup.db --dry-run
```

Restoring through a running server with `--endpoints` does not work. The server rejects it with "revision-fenced restore requires offline maintenance with all writers stopped". Use `--dsn` with `--force --confirm-offline` instead.

| Flag | Default | Description |
|:---|:---|:---|
| `--dsn` | | PostgreSQL connection string (for direct restore). |
| `--endpoints` | | Dovetail server endpoints (gRPC restore). Rejected by current servers. |
| `--force` | `false` | Clear existing data before restore. Required if the database already contains data. |
| `--confirm-offline` | `false` | Confirms that all Dovetail processes and other writers are stopped. Required on initialized databases. |
| `--dry-run` | `false` | Report what would be restored without modifying the database. |
| `--timeout` | `5m` | Timeout for the restore operation. |

### snapshot status

Display summary information about a snapshot file.

```bash
dovetail-ctl snapshot status backup.db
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

### snapshot verify

Check the structure and data of a snapshot file.

```bash
dovetail-ctl snapshot verify backup.db
```

Checks that:
- Required buckets exist (`key`, `meta`, `lease`)
- All revision keys are correctly encoded
- All key-value entries are valid protobuf
- All lease entries are valid protobuf
- Metadata fields are present and decodable

## DB Commands

Inspect and manage the PostgreSQL database directly, without a running server. Every `db` command takes these flags:

| Flag | Default | Description |
|:---|:---|:---|
| `--dsn` | | PostgreSQL connection string. Required. |
| `--json` | `false` | Print JSON output for scripting. |
| `--timeout` | `30s` | Command timeout. |

| Command | What it does | Useful flags |
|:---|:---|:---|
| `db stats` | Show cluster ID, key and tombstone counts, event count and revision range, compacted revision, leases, and table sizes. | |
| `db info` | Show cluster ID, revision sequence position, and visible revision. | |
| `db keys count` | Count keys in a range. | `--prefix`, `--start`, `--end`, `--include-tombstones` |
| `db keys list` | List keys with their metadata. | `--prefix`, `--start`, `--end`, `--limit` (`100`), `--show-values`, `--value-max-len` (`256`) |
| `db keys delete` | **Destructive.** Delete keys with direct SQL. Stop all Dovetail processes first. Needs at least one of `--prefix`, `--start`, or `--end`. | `--dry-run`, `--force` (skip the prompt), `--batch-size` (`1000`) |
| `db events count` | Count events in the event log. | |
| `db events range` | Show the lowest and highest revision and event ID. | |
| `db compaction status` | Show the compacted revision and how many events can be compacted. | |
| `db leases count` | Count active and expired leases. | |
| `db leases list` | List leases with TTL info. | `--limit` (`100`), `--show-expired` |
| `db reset` | **Destructive.** Delete all keys, events, and leases. Keeps the cluster ID and the revision floor. | `--force` and `--confirm-cluster-id` (both required), `--confirm-offline`, `--dry-run` |
| `db fencing-init` | Set up revision fencing on a database. See [Revision Fencing](../operations/revision-fencing.md). | `--confirm-offline` (required), `--dry-run` |

`db reset` and `db fencing-init` need `--confirm-offline`, and you must stop all Dovetail processes and other database writers before you run them. The flag only records that you did this; the tool cannot check it for you.

```bash
# Get the cluster ID, then reset
dovetail-ctl db info --dsn="postgres://user:pass@host/db"
dovetail-ctl db reset --dsn="postgres://user:pass@host/db" --force --confirm-cluster-id=1234567890 --confirm-offline
```

## Maintenance Commands

Monitor the built-in PostgreSQL maintenance worker. The maintenance worker is on by default (`--pg-maintenance-enabled` defaults to `true` on the Dovetail server). See [Maintenance](../admin-guide/maintenance.md) for configuration details.

### maintenance status

Display the current maintenance worker status including table stats, index stats, cooldowns, and recent actions.

```bash
dovetail-ctl maintenance status --endpoints=http://localhost:6060
```

| Flag | Default | Description |
|:---|:---|:---|
| `--endpoints` | `http://localhost:6060` | Address of the Dovetail admin/pprof server. |
| `--timeout` | `10s` | Request timeout. |

## TLS Certificate Commands

Dovetail includes built-in commands to help you generate the necessary certificates for secure communication.

### Generate CA

Generate a Certificate Authority (CA) certificate and private key.

```bash
dovetail-ctl tls create-ca --output-dir=certs
```

| Flag | Default | Description |
|:---|:---|:---|
| `--output-dir` | `.` | Directory to write CA files (`ca.crt`, `ca.key`). |
| `--ca-name` | `dovetail-ca` | Common Name for the CA certificate. |
| `--organization` | `Dovetail` | Organization name. |
| `--country` | `US` | Country code. |
| `--valid-days` | `3650` | Certificate validity in days (default 10 years). |

### Generate Server Certificate

Generate a server certificate signed by your CA.

```bash
dovetail-ctl tls create-server-cert \
  --ca-file=certs/ca.crt \
  --ca-key-file=certs/ca.key \
  --output-dir=certs \
  --hostnames=dovetail.example.com,localhost
```

| Flag | Default | Description |
|:---|:---|:---|
| `--output-dir` | `.` | Directory to write server files (`server.crt`, `server.key`). |
| `--ca-file` | | Path to the CA certificate. Required. |
| `--ca-key-file` | | Path to the CA private key. Required. |
| `--server-name` | `dovetail-server` | Common Name for the server certificate. |
| `--hostnames` | `localhost,dovetail` | DNS SANs for the certificate. |
| `--ips` | `127.0.0.1,::1` | IP SANs for the certificate. |
| `--valid-days` | `365` | Certificate validity in days. |

### Generate Client Certificate

Generate a client certificate for mTLS authentication.

```bash
dovetail-ctl tls create-client-cert \
  --ca-file=certs/ca.crt \
  --ca-key-file=certs/ca.key \
  --output-dir=certs \
  --client-name=admin
```

| Flag | Default | Description |
|:---|:---|:---|
| `--output-dir` | `.` | Directory to write client files (`<client-name>.crt`, `<client-name>.key`). |
| `--ca-file` | | Path to the CA certificate. Required. |
| `--ca-key-file` | | Path to the CA private key. Required. |
| `--client-name` | `dovetail-client` | Common Name (also used in output filenames). |
| `--organization` | `Dovetail Client` | Organization name. |
| `--valid-days` | `365` | Certificate validity in days. |

## Examples

### Complete Workflow: Setting up a Secure Deployment

1.  **Set up the database schema in PostgreSQL**:
    ```sql
    CREATE SCHEMA tenant_prod;
    CREATE USER dovetail_prod WITH PASSWORD 'secure-password';
    GRANT USAGE, CREATE ON SCHEMA tenant_prod TO dovetail_prod;
    ALTER DEFAULT PRIVILEGES IN SCHEMA tenant_prod
      GRANT ALL PRIVILEGES ON TABLES TO dovetail_prod;
    ALTER DEFAULT PRIVILEGES IN SCHEMA tenant_prod
      GRANT ALL PRIVILEGES ON SEQUENCES TO dovetail_prod;
    ALTER ROLE dovetail_prod SET search_path TO tenant_prod;
    ```

2.  **Generate certificates**:
    ```bash
    mkdir -p certs
    dovetail-ctl tls create-ca --output-dir=certs
    dovetail-ctl tls create-server-cert --ca-file=certs/ca.crt --ca-key-file=certs/ca.key --output-dir=certs --hostnames=localhost,dovetail.internal
    dovetail-ctl tls create-client-cert --ca-file=certs/ca.crt --ca-key-file=certs/ca.key --output-dir=certs --client-name=admin
    ```

3.  **Start Dovetail with these settings**:
    ```bash
    dovetail \
      --postgres-dsn="postgres://dovetail_prod:secure-password@localhost:5432/dovetail" \
      --cert-file=certs/server.crt \
      --key-file=certs/server.key \
      --trusted-ca-file=certs/ca.crt \
      --client-cert-auth
    ```
