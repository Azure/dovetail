---
title: Data Isolation
sidebar_position: 7
---

# Data Isolation

Dovetail provides data isolation at the PostgreSQL level using schemas and database users. Each tenant or environment gets its own PostgreSQL schema and dedicated database user, giving it an isolated key-value store, revision history, leases, and watches within a shared PostgreSQL cluster.

## How Data Isolation Works

- **Schema-level isolation** — Each tenant uses a dedicated PostgreSQL schema. Tables, indexes, and data are completely separate from other tenants.
- **Separate database user** — Each tenant is configured with its own PostgreSQL user, providing access control at the database level. A tenant's user can only access its own schema.
- **DSN-based configuration** — Each Dovetail instance connects using a tenant-specific PostgreSQL DSN, which contains the credentials for that tenant's database user.
- **Shared PostgreSQL cluster** — All tenants run on the same PostgreSQL cluster, sharing compute and storage resources while maintaining strong isolation through schemas and users.

## Scaling

- **Scale out** — Add more Dovetail instances to support more tenants. Since each tenant uses a separate schema, this scales naturally without contention.
- **Scale up** — Increase Dovetail or PostgreSQL resources (CPU, memory, IOPS) to improve performance.
- **Multiple PostgreSQL databases** — Tenants can also be spread across separate PostgreSQL databases or servers for stronger resource isolation.
- **Distributed SQL** — Compatible with PostgreSQL-wire-compatible distributed engines such as [Citus](https://www.citusdata.com/), [CockroachDB](https://www.cockroachlabs.com/), [YugabyteDB](https://www.yugabyte.com/), and other Postgres-compatible backends. See [PostgreSQL > Distributed PostgreSQL Compatibility](/admin-guide/postgresql#distributed-postgresql-compatibility) for backend-specific caveats and [PostgreSQL > Required Features](/admin-guide/postgresql#required-postgresql-features) for the feature set Dovetail relies on.
- **Kubernetes operator** — The [dovetail-operator](https://github.com/Azure/dovetail-operator) automates tenant provisioning, schema creation, and lifecycle management on Kubernetes.

## Use Cases

- **Multi-cluster Kubernetes** — Each Kubernetes cluster uses its own schema, all backed by the same PostgreSQL cluster. Schema isolation ensures one cluster's data never leaks into another.
- **Environment isolation** — Separate `prod`, `staging`, and `dev` environments with strong isolation guarantees, without provisioning separate databases.
- **Multi-tenant services** — Provide independent etcd-compatible stores to different teams or applications with database-level access control per tenant.

For setup details, see the [Configuration](/admin-guide/configuration) and [Namespace Management](/admin-guide/namespace-management) guides.
