---
sidebar_position: 2
title: Getting Started
---

# Getting Started

Get Dovetail running in under a minute.

## Prerequisites

- **Docker** with [Docker Compose v2](https://docs.docker.com/compose/install/)
- **etcdctl** — for interacting with Dovetail via the CLI. Install it from the [etcd releases page](https://github.com/etcd-io/etcd/releases).

## 1. Start Dovetail

Download the compose file and start PostgreSQL:

```bash
curl -sL https://raw.githubusercontent.com/Azure/dovetail/main/docker-compose.quickstart.yml -o docker-compose.yml
docker compose up -d postgres
```

Set up the new database. Dovetail will not start until this has run once. It creates the schema and the revision state Dovetail needs:

```bash
docker compose run --rm -e GOLANG_PROTOBUF_REGISTRATION_CONFLICT=warn \
  --entrypoint /dovetail-ctl dovetail db fencing-init --confirm-offline \
  --dsn="postgres://postgres:postgres@postgres:5432/dovetail?sslmode=disable"
```

The `GOLANG_PROTOBUF_REGISTRATION_CONFLICT=warn` setting works around a known issue in `dovetail-ctl`. See [Revision Fencing](/operations/revision-fencing) for details.

Start Dovetail:

```bash
docker compose up -d
```

Dovetail will be available at `localhost:3379` once it starts.

## 2. Try It

```bash
# Write a key
etcdctl --endpoints=localhost:3379 put /hello world

# Read it back
etcdctl --endpoints=localhost:3379 get /hello

# List all keys
etcdctl --endpoints=localhost:3379 get --prefix /
```

## 3. Stop

```bash
docker compose down
```

## Next Steps

This quickstart is intended for local evaluation only; for production deployments &mdash; especially on Kubernetes &mdash; see [Kubernetes Integration](/admin-guide/kubernetes) and [Deployment](/admin-guide/deployment).

- [Key-Value Model](/concepts/key-value-model) — Learn how Dovetail stores and versions data.
- [Deployment](/admin-guide/deployment) — Deploy Dovetail for production use.
- [Configuration](/admin-guide/configuration) — See all configuration options.
- [Kubernetes Integration](/admin-guide/kubernetes) — Use Dovetail as the datastore for Kubernetes or K3s.
- [etcd API Reference](/developer-guide/etcd-api) — Full API compatibility details.
