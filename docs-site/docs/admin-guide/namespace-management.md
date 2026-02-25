---
sidebar_position: 5
title: Namespace Management
---

# Namespace Management

Dovetail supports namespaces to provide data isolation for multi-tenant environments. Each namespace maps to a separate PostgreSQL schema and database user, giving you strong tenant isolation while sharing the same database server.

## How Namespaces Work

Each Dovetail instance is configured to serve exactly one namespace via the `--namespace` flag. The data isolation is enforced at the PostgreSQL level: each namespace uses a dedicated database user whose `search_path` points to its own schema. This means all tables (kv_events, kv_latest, kv_leases, etc.) exist independently in each schema.

### Isolation Model

*   **Schema isolation**: Each namespace has its own PostgreSQL schema containing a full set of Dovetail tables.
*   **User isolation**: Each namespace has a dedicated PostgreSQL user with access only to its schema.
*   **DSN-based configuration**: The `--postgres-dsn` for each Dovetail instance contains the credentials for the namespace's user.

This architecture supports several scaling strategies:

*   **Schema-based sharding** — Compatible with [Citus](https://www.citusdata.com/), which can automatically distribute schemas across PostgreSQL nodes.
*   **Multiple PostgreSQL databases** — Namespaces can target separate PostgreSQL databases or servers for stronger resource isolation, each with its own connection pool and storage.
*   **CockroachDB** — Compatible with [CockroachDB](https://www.cockroachlabs.com/) as a PostgreSQL-compatible backend, providing built-in distributed storage, automatic replication, and geo-partitioning.
*   **Kubernetes operator** — The [dovetail-operator](https://github.com/Azure/dovetail-operator) automates namespace provisioning, schema creation, and lifecycle management on Kubernetes.

## Setting Up a Namespace

### 1. Create a Schema and User

Use standard PostgreSQL tools to create a schema and user for each namespace.

```sql
-- Create a schema for the namespace
CREATE SCHEMA tenant_prod;

-- Create a dedicated user
CREATE USER dovetail_prod WITH PASSWORD 'secure-password';

-- Grant schema access
GRANT USAGE ON SCHEMA tenant_prod TO dovetail_prod;
GRANT CREATE ON SCHEMA tenant_prod TO dovetail_prod;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA tenant_prod TO dovetail_prod;
ALTER DEFAULT PRIVILEGES IN SCHEMA tenant_prod
  GRANT ALL PRIVILEGES ON TABLES TO dovetail_prod;

-- Set the user's default search_path
ALTER ROLE dovetail_prod SET search_path TO tenant_prod;
```

### 2. Start a Dovetail Instance

Start a Dovetail instance with the namespace's DSN.

```bash
dovetail \
  --namespace=prod \
  --postgres-dsn="postgres://dovetail_prod:secure-password@localhost:5432/dovetail?sslmode=require"
```

Dovetail will automatically create all necessary tables in the user's default schema on first startup.

### 3. Verify the Namespace

Connect with `etcdctl` to confirm the instance is serving the namespace.

```bash
etcdctl --endpoints=localhost:3379 put /test "hello"
etcdctl --endpoints=localhost:3379 get /test
```

## Managing Multiple Namespaces

Each namespace needs its own schema, user, and Dovetail instance(s).

```sql
-- Namespace: staging
CREATE SCHEMA tenant_staging;
CREATE USER dovetail_staging WITH PASSWORD 'staging-password';
GRANT USAGE, CREATE ON SCHEMA tenant_staging TO dovetail_staging;
ALTER DEFAULT PRIVILEGES IN SCHEMA tenant_staging
  GRANT ALL PRIVILEGES ON TABLES TO dovetail_staging;
ALTER ROLE dovetail_staging SET search_path TO tenant_staging;

-- Namespace: dev
CREATE SCHEMA tenant_dev;
CREATE USER dovetail_dev WITH PASSWORD 'dev-password';
GRANT USAGE, CREATE ON SCHEMA tenant_dev TO dovetail_dev;
ALTER DEFAULT PRIVILEGES IN SCHEMA tenant_dev
  GRANT ALL PRIVILEGES ON TABLES TO dovetail_dev;
ALTER ROLE dovetail_dev SET search_path TO tenant_dev;
```

Start separate Dovetail instances for each namespace:

```bash
# Production (port 3379)
dovetail --namespace=prod \
  --postgres-dsn="postgres://dovetail_prod:secure-password@db:5432/dovetail" \
  --port=3379

# Staging (port 3380)
dovetail --namespace=staging \
  --postgres-dsn="postgres://dovetail_staging:staging-password@db:5432/dovetail" \
  --port=3380
```

## Listing Namespaces

You can query PostgreSQL directly to see what schemas exist.

```sql
SELECT schema_name
FROM information_schema.schemata
WHERE schema_name LIKE 'tenant_%';
```

## Deleting a Namespace

Deleting a namespace is a destructive operation. Use standard PostgreSQL tools to drop the schema and user.

1.  **Stop all Dovetail instances** serving the namespace.
2.  **Back up the database** if needed.
3.  **Drop the schema and user**.

```sql
DROP SCHEMA tenant_old CASCADE;
DROP USER dovetail_old;
```

**Warning**: This permanently removes all key-value data, revision history, and leases for the namespace. The data cannot be recovered without a database backup.

## Namespace Properties

*   **Isolation**: One namespace cannot see or modify data in another, enforced by PostgreSQL schema and user ACLs.
*   **Startup Configuration**: You must specify the namespace at server startup using the `--namespace` flag.
*   **Naming Rules**: The `--namespace` value must be alphanumeric and can include hyphens. It cannot be empty.
*   **Performance**: Each namespace has its own tables and its own independent L1/L2 caches.
