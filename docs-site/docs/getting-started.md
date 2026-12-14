---
sidebar_position: 2
title: Getting Started
---

# Getting Started

Run a single Dovetail instance with PostgreSQL 19 on a trusted development host. The quickstart publishes the unauthenticated client API (`3379`) and pprof/admin listener (`6060`) on all host interfaces by default. For local-only access, change the port mappings in the downloaded file to `127.0.0.1:3379:3379` and `127.0.0.1:6060:6060` before starting the stack.

## Prerequisites

- **Docker** with [Docker Compose v2](https://docs.docker.com/compose/install/)
- **curl** to download the file, an empty working directory, and free host ports `3379` and `6060`.
- **etcdctl** (v3) — for interacting with Dovetail via the CLI. Install it from the [etcd releases page](https://github.com/etcd-io/etcd/releases).

## 1. Start Dovetail

Download the compose file and start PostgreSQL:

```bash
curl -fsSL https://raw.githubusercontent.com/Azure/dovetail/main/docker-compose.quickstart.yml -o docker-compose.yml
docker compose up -d --wait postgres
```

With all Dovetail instances and other writers stopped, set up the new database. Dovetail will not start until this has run once. It creates the schema and the revision state Dovetail needs:

```bash
docker compose run --rm -e GOLANG_PROTOBUF_REGISTRATION_CONFLICT=warn \
  --entrypoint /dovetail-ctl dovetail db fencing-init --confirm-offline \
  --dsn="postgres://postgres:postgres@postgres:5432/dovetail?sslmode=disable"
```

The `GOLANG_PROTOBUF_REGISTRATION_CONFLICT=warn` setting works around a known issue in `dovetail-ctl`. See the [CLI reference](/developer-guide/dovetail-ctl#installation) for the workaround and [Revision Fencing](/operations/revision-fencing) for initialization requirements.

Start Dovetail:

```bash
docker compose up -d dovetail
```

Dovetail will be available at `localhost:3379` once it starts.

## 2. Try It

```bash
# Write a key
etcdctl --endpoints=localhost:3379 put /hello world

# Read it back
etcdctl --endpoints=localhost:3379 get /hello

# List keys starting with /
etcdctl --endpoints=localhost:3379 get --prefix /
```

## 3. Stop

```bash
docker compose down
```

The quickstart has no named data volume. After `down`, expect a new database on the next `up` and repeat initialization.

## Next Steps

- [Key-Value Model](/concepts/key-value-model) — Learn how Dovetail stores and versions data.
- [Deployment](/admin-guide/deployment) — Configure single or multiple instances.
- [Configuration](/admin-guide/configuration) — See all configuration options.
- [Kubernetes Integration](/admin-guide/kubernetes) — Use Dovetail as the datastore for Kubernetes or K3s.
- [etcd API Reference](/developer-guide/etcd-api) — Check supported operations and limitations.
