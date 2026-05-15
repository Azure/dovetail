---
sidebar_position: 4
title: "dovetail-ctl Reference"
---

# dovetail-ctl Reference

`dovetail-ctl` is the management CLI for Dovetail. It provides administrative operations that are not part of the standard etcd API, including snapshot management, maintenance monitoring, and TLS certificate generation.

## Overview

`dovetail-ctl` provides three command groups:

- **`snapshot`** — Save, restore, inspect, and verify etcd-compatible snapshots
- **`maintenance`** — Monitor PostgreSQL automated maintenance status
- **`tls`** — Generate CA, server, and client certificates for secure deployments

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

```bash
# Via gRPC (to a running server)
dovetail-ctl snapshot restore backup.db --endpoints=localhost:3379 --force

# Via direct PostgreSQL (server must be stopped)
dovetail-ctl snapshot restore backup.db --dsn="postgres://user:pass@host/db" --force

# Dry-run (no connection needed)
dovetail-ctl snapshot restore backup.db --dry-run
```

| Flag | Default | Description |
|:---|:---|:---|
| `--endpoints` | | Dovetail server endpoints (for gRPC restore). |
| `--dsn` | | PostgreSQL connection string (for direct restore). |
| `--force` | `false` | Clear existing data before restore. Required if the database already contains data. |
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

Validate the structure and data integrity of a snapshot file.

```bash
dovetail-ctl snapshot verify backup.db
```

Checks that:
- Required buckets exist (`key`, `meta`, `lease`)
- All revision keys are correctly encoded
- All key-value entries are valid protobuf
- All lease entries are valid protobuf
- Metadata fields are present and decodable

## Maintenance Commands

Monitor the built-in PostgreSQL maintenance worker. The maintenance worker must be enabled with `--pg-maintenance-enabled` on the Dovetail server. See [Maintenance](../admin-guide/maintenance.md) for configuration details.

### maintenance status

Display the current maintenance worker status including table stats, index stats, cooldowns, and recent actions.

```bash
dovetail-ctl maintenance status --endpoint=localhost:6060
```

| Flag | Default | Description |
|:---|:---|:---|
| `--endpoint` | `localhost:6060` | Address of the Dovetail admin/pprof server. |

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
| `--ca-file` | `ca.crt` | Path to the CA certificate. |
| `--ca-key-file` | `ca.key` | Path to the CA private key. |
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
| `--ca-file` | `ca.crt` | Path to the CA certificate. |
| `--ca-key-file` | `ca.key` | Path to the CA private key. |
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
