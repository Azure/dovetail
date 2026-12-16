---
slug: intro
sidebar_position: 1
title: Introduction
---

# Introduction

## What is Dovetail?

Dovetail is a PostgreSQL-backed key-value store. It implements the etcd v3 storage operations used by Kubernetes, including conditional transactions, leases and watches. It does not provide every etcd administrative operation. Check the [API reference](/developer-guide/etcd-api) before configuring a client.

To run a local instance, follow [Getting Started](/getting-started). For a comparison of storage layouts for one Kubernetes cluster or a managed fleet, see [Why Dovetail?](/why-dovetail).

## How it works

In this high-availability setup, the Kubernetes API server connects through a load balancer. Both Dovetail instances use the same PostgreSQL primary.

<img src="/img/architecture.svg" alt="The load balancer probes both Dovetail instances and routes client traffic only to the leader. Both use the PostgreSQL primary, which replicates synchronously to a standby that archives backups to blob storage." />

- **Load balancer:** The load balancer [checks `/readyz`](/admin-guide/deployment#load-balancer-configuration) on both instances and routes new connections only to the leader. After failover, it switches to the new leader when the probe succeeds.
- **Dovetail:** The leader handles client requests and assigns [revisions](/concepts/revisions). The follower can take over if the leader fails.
- **PostgreSQL:** The primary [replicates changes synchronously](/admin-guide/postgresql#streaming-replication) to the standby. Before acknowledging a synchronous commit, the primary waits for the standby to write the changes to disk.
- **Backups:** A separate process on the standby archives database backups to blob storage. The operator configures [backups and recovery](/admin-guide/backup-recovery#postgresql-native-backups) and database failover independently of Dovetail.

## Next Steps

- [Getting Started](/getting-started) — Install Dovetail and run your first commands.
- [Key-Value Model](/concepts/key-value-model) — Understand how Dovetail stores and retrieves data.
- [Deployment](/admin-guide/deployment) — Plan a production deployment.
- [Kubernetes Integration](/admin-guide/kubernetes) — Use Dovetail as the backing store for Kubernetes.
