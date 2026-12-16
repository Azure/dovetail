---
title: Data Isolation
sidebar_position: 7
---

# Data Isolation

A Dovetail endpoint serves one keyspace backed by the PostgreSQL database selected by its DSN. Use separate stores for independent Kubernetes clusters, environments or teams. Keys such as `/prod/app` and `/dev/app` in one store share revision history and are accessible through the same API.

## How Data Isolation Works

- **Database** — Give each store its own database with Dovetail tables in `public`. Its keys, leases and revision state are independent of other databases.
- **Login** — Give each store a separate PostgreSQL role and restrict database connection and object privileges. A role's `search_path` selects where unqualified names resolve; it does not enforce access control.
- **Endpoint** — Run a separate set of Dovetail instances for each store. Route clients only to their intended set and restrict access with network policy and [mTLS](/admin-guide/tls-security). Dovetail does not implement etcd per-key authorization.

Revision fencing checks that protected tables resolve to a single schema. Some startup checks query the `public` schema explicitly, and PostgreSQL notification channels are database-wide. Separate schemas in one database should not be treated as independent tenant boundaries.

<img src="/img/namespaces.svg" alt="Production, staging and development use separate databases, roles and Dovetail instances on one PostgreSQL server" />

## Capacity and redundancy

- The intended pair of Dovetail replicas shares one database for redundancy, not as a way to increase throughput. Followers forward writes to the revision leader. See [Multi-Instance Deployment](/admin-guide/deployment#multi-instance-deployment).
- Size PostgreSQL for the aggregate workload. Databases on the same server share CPU, memory, I/O and connection capacity. Move busy stores to separate servers when they need independent resources.

## Use Cases

For example, run production and staging Kubernetes control planes against different Dovetail endpoints and databases. Each can use the same `/registry/` key prefix without overwriting the other's objects. The same pattern applies to teams that need independent etcd-compatible stores.

For setup details, see [Configuration](/admin-guide/configuration) and [Namespace Management](/admin-guide/namespace-management).
