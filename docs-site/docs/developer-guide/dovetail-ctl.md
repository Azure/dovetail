---
sidebar_position: 4
title: "dovetail-ctl Reference"
---

# dovetail-ctl Reference

`dovetail-ctl` is the management CLI for Dovetail. It provides administrative operations that are not part of the standard etcd API, such as TLS certificate generation.

## Overview

`dovetail-ctl` helps you set up TLS certificates for securing Dovetail deployments. It generates CA certificates, server certificates, and client certificates.

## Installation

`dovetail-ctl` is built alongside the main `dovetail` binary. If you are building from source:

```bash
make dovetail-ctl
# Binary is output to bin/dovetail-ctl
```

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

## Namespace Commands

The `namespace` subcommand group is reserved for future namespace management operations. Currently, namespace setup is performed using standard PostgreSQL tools. See the [Namespace Management](/admin-guide/namespace-management) guide for details.

## Examples

### Complete Workflow: Setting up a Secure Namespace

1.  **Set up the namespace in PostgreSQL**:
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
    dovetail --namespace=prod \
      --postgres-dsn="postgres://dovetail_prod:secure-password@localhost:5432/dovetail" \
      --cert-file=certs/server.crt \
      --key-file=certs/server.key \
      --trusted-ca-file=certs/ca.crt \
      --client-cert-auth
    ```
