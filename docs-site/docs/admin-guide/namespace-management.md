---
sidebar_position: 5
title: Data Isolation & Multi-Tenancy
---

# Data Isolation & Multi-Tenancy

Dovetail supports multi-tenancy through PostgreSQL schema-level isolation. Each tenant maps to a separate PostgreSQL schema and database user, giving you strong data isolation while sharing the same database server.

## How It Works

Data isolation is enforced at the PostgreSQL level: each tenant uses a dedicated database user whose `search_path` points to its own schema. This means all tables (kv_events, kv_latest, kv_leases, etc.) exist independently in each schema.

### Isolation Model

*   **Schema isolation**: Each tenant has its own PostgreSQL schema containing a full set of Dovetail tables.
*   **User isolation**: Each tenant has a dedicated PostgreSQL user with access only to its schema.
*   **DSN-based configuration**: The `--postgres-dsn` for each Dovetail instance contains the credentials for the tenant's user.

Because each tenant maps to a schema and user, the same model composes with a range of scale-out options — Citus schema-based sharding, separate PostgreSQL databases per tenant, distributed Postgres-compatible engines, and the [dovetail-operator](https://github.com/Azure/dovetail-operator) for Kubernetes-managed lifecycle. See [Data Isolation > Scaling](/concepts/namespaces#scaling) for the full menu, and [PostgreSQL > Distributed PostgreSQL Compatibility](postgresql.md#distributed-postgresql-compatibility) for backend-specific caveats.

## Setting Up a Tenant

### 1. Create a Schema and User

Use standard PostgreSQL tools to create a schema and user for each tenant.

```sql
-- Create a schema for the tenant
CREATE SCHEMA tenant_prod;

-- Create a dedicated user
CREATE USER dovetail_prod WITH PASSWORD 'secure-password';

-- Grant schema access
GRANT USAGE ON SCHEMA tenant_prod TO dovetail_prod;
GRANT CREATE ON SCHEMA tenant_prod TO dovetail_prod;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA tenant_prod TO dovetail_prod;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA tenant_prod TO dovetail_prod;
ALTER DEFAULT PRIVILEGES IN SCHEMA tenant_prod
  GRANT ALL PRIVILEGES ON TABLES TO dovetail_prod;
ALTER DEFAULT PRIVILEGES IN SCHEMA tenant_prod
  GRANT ALL PRIVILEGES ON SEQUENCES TO dovetail_prod;

-- Set the user's default search_path
ALTER ROLE dovetail_prod SET search_path TO tenant_prod;
```

### 2. Set Up the Tenant's Tables

Before the first start, run `fencing-init` with the tenant's DSN. It creates the Dovetail tables in the user's default schema and sets up revision fencing. Dovetail will not start until this has been done.

```bash
GOLANG_PROTOBUF_REGISTRATION_CONFLICT=warn dovetail-ctl db fencing-init \
  --dsn="postgres://dovetail_prod:secure-password@localhost:5432/dovetail?sslmode=require" \
  --confirm-offline
```

Run it while no Dovetail instance is running for this tenant. See [Revision Fencing](../operations/revision-fencing.md#offline-initialization).

### 3. Start a Dovetail Instance

Start a Dovetail instance with the tenant's DSN.

```bash
dovetail \
  --postgres-dsn="postgres://dovetail_prod:secure-password@localhost:5432/dovetail?sslmode=require"
```

### 4. Verify

Connect with `etcdctl` to confirm the instance is working.

```bash
etcdctl --endpoints=localhost:3379 put /test "hello"
etcdctl --endpoints=localhost:3379 get /test
```

## Managing Multiple Tenants

Each tenant needs its own schema, user, and Dovetail instance(s).

```sql
-- Tenant: staging
CREATE SCHEMA tenant_staging;
CREATE USER dovetail_staging WITH PASSWORD 'staging-password';
GRANT USAGE, CREATE ON SCHEMA tenant_staging TO dovetail_staging;
ALTER DEFAULT PRIVILEGES IN SCHEMA tenant_staging
  GRANT ALL PRIVILEGES ON TABLES TO dovetail_staging;
ALTER DEFAULT PRIVILEGES IN SCHEMA tenant_staging
  GRANT ALL PRIVILEGES ON SEQUENCES TO dovetail_staging;
ALTER ROLE dovetail_staging SET search_path TO tenant_staging;

-- Tenant: dev
CREATE SCHEMA tenant_dev;
CREATE USER dovetail_dev WITH PASSWORD 'dev-password';
GRANT USAGE, CREATE ON SCHEMA tenant_dev TO dovetail_dev;
ALTER DEFAULT PRIVILEGES IN SCHEMA tenant_dev
  GRANT ALL PRIVILEGES ON TABLES TO dovetail_dev;
ALTER DEFAULT PRIVILEGES IN SCHEMA tenant_dev
  GRANT ALL PRIVILEGES ON SEQUENCES TO dovetail_dev;
ALTER ROLE dovetail_dev SET search_path TO tenant_dev;
```

Run `fencing-init` once for each tenant's DSN, as in step 2 above. Then start separate Dovetail instances for each tenant.

If you run more than one instance on the same host, give each one its own ports. Besides `--port`, each instance opens an internal gRPC listener (`--grpc-address`, default `127.0.0.1:50051`) and a pprof/admin listener (`--pprof-port`, default `6060`). If two instances use the same `--grpc-address`, the second one fails to start. If they share `--pprof-port`, the second one starts but logs a `pprof server error` and has no pprof or admin endpoints. Also give each instance its own `--admin-metrics-dir`, or the second one runs without admin metrics.

```bash
# Production (port 3379)
dovetail \
  --postgres-dsn="postgres://dovetail_prod:secure-password@db:5432/dovetail" \
  --port=3379 \
  --grpc-address=127.0.0.1:50051 \
  --pprof-port=6060 \
  --admin-metrics-dir=/var/lib/dovetail/prod-admin-metrics

# Staging (port 3380)
dovetail \
  --postgres-dsn="postgres://dovetail_staging:staging-password@db:5432/dovetail" \
  --port=3380 \
  --grpc-address=127.0.0.1:50052 \
  --pprof-port=6061 \
  --admin-metrics-dir=/var/lib/dovetail/staging-admin-metrics
```

## Listing Tenants

You can query PostgreSQL directly to see what schemas exist.

```sql
SELECT schema_name
FROM information_schema.schemata
WHERE schema_name LIKE 'tenant_%';
```

## Deleting a Tenant

Deleting a tenant is a destructive operation. Use standard PostgreSQL tools to drop the schema and user.

1.  **Stop all Dovetail instances** serving the tenant.
2.  **Back up the database** if needed.
3.  **Drop the schema and user**.

```sql
DROP SCHEMA tenant_old CASCADE;
DROP USER dovetail_old;
```

**Warning**: This permanently removes all key-value data, revision history, and leases for the tenant. The data cannot be recovered without a database backup.

## Isolation Properties

*   **Isolation**: One tenant cannot see or modify data in another, enforced by PostgreSQL schema and user ACLs.
*   **Performance**: Each tenant has its own tables, so table size and vacuum work are per tenant. Tenants on the same PostgreSQL server still share its CPU, memory, disk, and connections.
