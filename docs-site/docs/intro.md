---
slug: intro
sidebar_position: 1
title: Introduction
---

# Introduction

## What is Dovetail?

Dovetail is a PostgreSQL-backed key-value store. It implements the etcd v3 storage operations used by Kubernetes, including conditional transactions, leases and watches. It does not provide every etcd administrative operation. Check the [API reference](/developer-guide/etcd-api) before configuring a client.

<img src="/img/architecture.svg" alt="Architecture: etcd clients connect via gRPC to Dovetail, which stores data in PostgreSQL" width="620" />

## How it works

Dovetail records changes as events in PostgreSQL and maintains an index of the latest version of each key. A [revision](/concepts/revisions) identifies a point in this history. A client can read a snapshot and then watch for subsequent changes while that history remains available.

Multiple Dovetail instances can share the same tables. Followers forward key-value writes and certain Kubernetes prefix reads to the leader. Other reads and watch streams can run on the receiving instance. The leader coordinates which revisions clients can see.

## Sharing PostgreSQL

Independent stores can share a PostgreSQL server. Give each store a separate database, login and Dovetail endpoint. Initialize each database before starting its servers. See [Data Isolation](/concepts/namespaces) for the limits of schema-based separation.

## Next Steps

- [Getting Started](/getting-started) — Install Dovetail and run your first commands.
- [Key-Value Model](/concepts/key-value-model) — Understand how Dovetail stores and retrieves data.
- [Deployment](/admin-guide/deployment) — Plan a production deployment.
- [Kubernetes Integration](/admin-guide/kubernetes) — Use Dovetail as the backing store for Kubernetes.
