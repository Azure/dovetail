---
sidebar_position: 5
title: Data Isolation & Multi-Tenancy
---

# Data Isolation & Multi-Tenancy

Use a separate PostgreSQL database, login and Dovetail endpoint for each independent store. This example creates `dovetail_prod` on a PostgreSQL server that can also host a staging database. Clients select a store by connecting to its endpoint. A key prefix or Kubernetes namespace does not restrict access to that endpoint.

## How It Works

Each Dovetail process uses one PostgreSQL DSN. Replicas of the same store share that DSN and coordinate revision ownership. Separate databases keep their tables, revision state and notification channels apart. They still share server resources.

`search_path` controls how PostgreSQL resolves unqualified table names. Revision fencing checks that protected relations resolve to the same schema, but some startup checks inspect `public` explicitly. Use `public` in each database rather than relying on separate schemas in one database for tenant isolation. See [Data Isolation](/concepts/namespaces).

## Setting Up a Tenant

### 1. Create a Database and User

In `psql`, connect as an administrator with permission to create roles and databases and to set the database owner. Run these statements outside a transaction. The `\password` prompt sets the login password without placing it in the SQL example.

```sql
CREATE ROLE dovetail_prod LOGIN;
\password dovetail_prod
CREATE DATABASE dovetail_prod OWNER dovetail_prod;
REVOKE CONNECT ON DATABASE dovetail_prod FROM PUBLIC;
GRANT CONNECT ON DATABASE dovetail_prod TO dovetail_prod;
\connect dovetail_prod
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
GRANT USAGE, CREATE ON SCHEMA public TO dovetail_prod;
ALTER ROLE dovetail_prod IN DATABASE dovetail_prod SET search_path TO public;
```

Review inherited role memberships and other grants. `search_path` sets name resolution, not permissions.

### 2. Set Up the Tenant's Tables

Save the DSN in a protected file readable by the service account, for example `/etc/dovetail/prod.dsn`. Replace the host, URL-encoded password and CA path with your own. Both the CLI and server need access to the PostgreSQL CA certificate.

```text
postgres://dovetail_prod:password@db.example.com:5432/dovetail_prod?sslmode=verify-full&sslrootcert=/etc/dovetail/db-ca.crt
```

Stop all Dovetail processes and other writers for this database before initializing it. Run once per database, not once per replica:

```bash
GOLANG_PROTOBUF_REGISTRATION_CONFLICT=warn dovetail-ctl db fencing-init \
  --dsn="$(cat /etc/dovetail/prod.dsn)" --confirm-offline
```

See [Revision Fencing](../operations/revision-fencing.md#offline-initialization) for offline requirements. Restart all instances after a role's search path or schema layout changes.

### 3. Start a Dovetail Instance

On an isolated development host, run the following command. For a network deployment, restrict client and peer access and configure [TLS](tls-security.md).

```bash
dovetail --postgres-dsn-file=/etc/dovetail/prod.dsn
```

### 4. Verify

Connect with `etcdctl` to confirm the instance is working.

```bash
etcdctl --endpoints=localhost:3379 put /test "hello"
etcdctl --endpoints=localhost:3379 get /test
```

## Managing Multiple Tenants

For a [managed fleet](/why-dovetail#sharing-postgresql-across-clusters), the intended model uses two Dovetail replicas per store. The commands below show one process per store to illustrate how to separate them on a development host. For redundancy, follow [Multi-Instance Deployment](deployment.md#multi-instance-deployment) for each database.

For staging, repeat steps 1 and 2 with `dovetail_staging` and `/etc/dovetail/staging.dsn`. Stop the example server from step 3 before starting the following two processes in separate terminals. Create writable, separate metrics directories for the service accounts.

If you run more than one instance on the same host, give each one its own ports. Besides `--port`, each instance opens an internal gRPC listener (`--grpc-address`, default `127.0.0.1:50051`) and a pprof/admin listener (`--pprof-port`, default `6060`). If two instances use the same `--grpc-address`, the second one fails to start. If they share `--pprof-port`, the second one starts but logs a `pprof server error` and has no pprof or admin endpoints. Also give each instance its own `--admin-metrics-dir`, or the second one runs without admin metrics.

```bash
# Production (port 3379)
dovetail \
  --postgres-dsn-file=/etc/dovetail/prod.dsn \
  --port=3379 \
  --grpc-address=127.0.0.1:50051 \
  --pprof-port=6060 \
  --admin-metrics-dir=/var/lib/dovetail/prod-admin-metrics

# Staging (port 3380)
dovetail \
  --postgres-dsn-file=/etc/dovetail/staging.dsn \
  --port=3380 \
  --grpc-address=127.0.0.1:50052 \
  --pprof-port=6061 \
  --admin-metrics-dir=/var/lib/dovetail/staging-admin-metrics
```

## Listing Tenants

List databases that follow the example naming convention. This is a PostgreSQL catalog query, not a tenant registry.

```sql
SELECT datname FROM pg_database WHERE starts_with(datname, 'dovetail_');
```

## Deleting a Tenant

Stop all instances and other connections to the tenant database. Verify the target and back up the database first. Dropping it permanently removes the keys, revision history and leases. As an administrator connected to a different database, run outside a transaction:

```sql
DROP DATABASE dovetail_old;
DROP ROLE dovetail_old;
```

Drop the role only if it is dedicated to this database and has no remaining dependencies.
