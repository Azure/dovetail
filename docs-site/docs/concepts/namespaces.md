---
title: Namespaces
sidebar_position: 7
---

# Namespaces

Namespaces provide strong data isolation for multi-tenancy. Each namespace maps to a separate PostgreSQL schema and database user, giving each tenant its own isolated key-value store, revision history, leases, and watches within a shared PostgreSQL cluster.

<img src="/dovetail/img/namespaces.svg" alt="Namespace Architecture" style={{maxWidth: '100%', margin: '24px 0'}} />

## How Namespaces Work

- **Schema-level isolation** — Each namespace uses a dedicated PostgreSQL schema. A namespace's tables, indexes, and data are completely separate from other namespaces.
- **Separate database user** — Each namespace is configured with its own PostgreSQL user, providing access control at the database level. A namespace's user can only access its own schema.
- **One namespace per instance** — Each Dovetail process serves exactly one namespace, configured at startup via the `--namespace` flag and a namespace-specific PostgreSQL DSN.
- **Shared PostgreSQL cluster** — All namespaces run on the same PostgreSQL cluster, sharing compute and storage resources while maintaining strong isolation through schemas and users.

## Scaling with Namespaces

Namespaces are the unit of scaling in Dovetail:

- **Scale out** — Add more Dovetail instances, each serving a different namespace, to support more tenants. Since each namespace uses a separate schema, this scales naturally without contention between tenants.
- **Scale up** — Increase Dovetail or PostgreSQL resources (CPU, memory, IOPS) to improve performance for individual namespaces.
- **Schema-based sharding** — Because each namespace is a separate PostgreSQL schema, Dovetail is compatible with schema-based sharding solutions like [Citus](https://www.citusdata.com/). This enables automatic distribution of namespace workloads across multiple PostgreSQL nodes.
- **Multiple PostgreSQL databases** — Namespaces can also be spread across separate PostgreSQL databases or servers for stronger resource isolation, giving each namespace its own connection pool and storage.
- **CockroachDB** — Dovetail is compatible with [CockroachDB](https://www.cockroachlabs.com/) as a PostgreSQL-compatible backend, providing built-in distributed storage, automatic replication, and geo-partitioning without a separate HA layer.
- **Kubernetes operator** — The [dovetail-operator](https://github.com/Azure/dovetail-operator) automates namespace provisioning, schema creation, and lifecycle management on Kubernetes.

## Use Cases

- **Multi-cluster Kubernetes** — Each Kubernetes cluster uses its own namespace, all backed by the same PostgreSQL cluster. Schema isolation ensures one cluster's data never leaks into another.
- **Environment isolation** — Separate `prod`, `staging`, and `dev` environments with strong isolation guarantees, without provisioning separate databases.
- **Multi-tenant services** — Provide independent etcd-compatible stores to different teams or applications with database-level access control per tenant.

For namespace configuration details, see the [Configuration](/admin-guide/configuration) and [Namespace Management](/admin-guide/namespace-management) guides.
