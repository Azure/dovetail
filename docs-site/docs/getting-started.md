---
sidebar_position: 2
title: Getting Started
---

# Getting Started

Run a single Dovetail instance with PostgreSQL 19 on a development host. The quickstart binds the unauthenticated client API (`3379`) and admin listener (`6060`) to `127.0.0.1` only.

## Prerequisites

- **Docker** with a recent [Docker Compose](https://docs.docker.com/compose/install/) that supports Git URLs, and **Git** on your path.
- Free host ports `3379` and `6060`.
- [etcdctl v3](https://github.com/etcd-io/etcd/releases) for the client examples.

## 1. Start Dovetail

Compose fetches the quickstart file from GitHub. You don't need a local checkout or a Go toolchain.

```bash
docker compose -f https://github.com/Azure/dovetail.git#main:docker-compose.quickstart.yml up -d
```

Compose downloads the images and waits for PostgreSQL to accept connections. A one-time container initializes [revision fencing](/operations/revision-fencing) before Dovetail starts. Use this example only with a fresh demo database, never with an existing deployment.

## 2. Try It

Open [http://127.0.0.1:3379/readyz](http://127.0.0.1:3379/readyz) and wait for `ok`. To wait from the terminal with curl 7.71 or later:

```bash
curl -fsS --retry 30 --retry-all-errors --retry-delay 1 --max-time 2 http://127.0.0.1:3379/readyz
```

Write a key and read it back:

```bash
etcdctl --endpoints=127.0.0.1:3379 put /hello world
etcdctl --endpoints=127.0.0.1:3379 get /hello
```

The read prints `/hello` and `world` on separate lines. Open the [admin dashboard](http://127.0.0.1:6060/admin/) to see the requests.

If startup fails, inspect the logs. With the [v0.18.0 CLI](/developer-guide/dovetail-ctl#installation), protobuf registration warnings alone do not indicate an initialization failure.

```bash
docker compose -f https://github.com/Azure/dovetail.git#main:docker-compose.quickstart.yml logs fencing-init dovetail
```

## 3. Stop

Remove the quickstart containers and **delete the demo database**:

```bash
docker compose -f https://github.com/Azure/dovetail.git#main:docker-compose.quickstart.yml down -v
```

## Next Steps

- [Key-Value Model](/concepts/key-value-model) — Learn how Dovetail stores and versions data.
- [Deployment](/admin-guide/deployment) — Configure single or multiple instances.
- [Configuration](/admin-guide/configuration) — See all configuration options.
- [Kubernetes Integration](/admin-guide/kubernetes) — Use Dovetail as the datastore for Kubernetes or K3s.
- [etcd API Reference](/developer-guide/etcd-api) — Check supported operations and limitations.
