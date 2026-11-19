---
slug: intro
sidebar_position: 1
title: Introduction
---

# Introduction

## What is Dovetail?

Dovetail is an etcd-compatible key-value store that uses PostgreSQL as its storage backend. It implements the etcd v3 gRPC API, allowing existing etcd clients — including Kubernetes API Server, K3s, and etcdctl — to connect without modification. Dovetail keeps no data of its own; all data lives in PostgreSQL.

<img src="/img/architecture.svg" alt="Architecture: etcd clients connect via gRPC to Dovetail, which stores data in PostgreSQL" width="620" />

## Scaling Large Kubernetes Clusters

At the scale of 100,000+ nodes or millions of resources, a single etcd cluster becomes a bottleneck. The standard mitigation is sharding etcd by API resource type — running separate etcd clusters for Events, custom resources, and core resources. This works, but it means managing multiple etcd clusters, each with its own backup schedule, monitoring, and capacity planning.

Dovetail replaces etcd with PostgreSQL, which is purpose-built for large datasets and high write throughput. A single PostgreSQL instance (or a managed service like Azure Database for PostgreSQL) can handle workloads that would require multiple sharded etcd clusters, without the operational overhead of managing them.

## Managing Many Kubernetes Clusters

Every Kubernetes control plane requires an etcd instance. At fleet scale — hundreds or thousands of clusters — provisioning, monitoring, and backing up all those etcd instances becomes a significant operational burden.

Dovetail allows multiple Kubernetes clusters to share managed PostgreSQL infrastructure. Each cluster gets its own namespace, which maps to a separate PostgreSQL schema and database user for strong tenant isolation. This consolidates etcd storage into a well-understood database that teams already know how to operate, backed by extensive community tooling and knowledge for PostgreSQL and PostgreSQL-compatible databases such as Citus and CockroachDB. On Kubernetes, the [dovetail-operator](https://github.com/Azure/dovetail-operator) manages this fleet declaratively, typically backed by a managed Postgres service or a [CloudNativePG](https://cloudnative-pg.io/) cluster &mdash; see [Kubernetes Integration](/admin-guide/kubernetes) for the recommended deployment path.

## How It Works

Dovetail is a translation layer that sits between etcd clients and PostgreSQL. It receives etcd gRPC requests, translates them into SQL operations, and returns etcd-compatible responses. When you run more than one Dovetail instance, one of them is the leader that assigns revisions. The others serve reads themselves and forward writes to the leader.

Namespaces provide tenant isolation. Each namespace uses a separate PostgreSQL schema and database user, so data from different tenants is kept apart at the database level.

## Next Steps

- [Getting Started](/getting-started) — Install Dovetail and run your first commands.
- [Key-Value Model](/concepts/key-value-model) — Understand how Dovetail stores and retrieves data.
- [Deployment](/admin-guide/deployment) — Plan a production deployment.
- [Kubernetes Integration](/admin-guide/kubernetes) — Use Dovetail as the backing store for Kubernetes.
