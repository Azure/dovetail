<!-- markdownlint-disable MD033 MD041 -->
<p align="center">
  <img src="docs-site/static/img/logo.svg" alt="Dovetail" width="120" height="120">
</p>

<h1 align="center">Dovetail</h1>

<p align="center">
  <strong>Scalable etcd-compatible key-value store built on PostgreSQL</strong>
</p>

<p align="center">
  <a href="https://github.com/Azure/dovetail/actions/workflows/ci.yml"><img src="https://github.com/Azure/dovetail/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
  <a href="https://github.com/Azure/dovetail/actions/workflows/e2e.yml"><img src="https://github.com/Azure/dovetail/actions/workflows/e2e.yml/badge.svg" alt="E2E"></a>
  <a href="https://github.com/Azure/dovetail/releases"><img src="https://img.shields.io/github/v/release/Azure/dovetail" alt="Release"></a>
  <a href="https://img.shields.io/github/go-mod/go-version/Azure/dovetail"><img src="https://img.shields.io/github/go-mod/go-version/Azure/dovetail" alt="Go"></a>
  <a href="https://goreportcard.com/report/github.com/Azure/dovetail"><img src="https://goreportcard.com/badge/github.com/Azure/dovetail" alt="Go Report Card"></a>
  <a href="https://github.com/Azure/dovetail/blob/main/LICENSE"><img src="https://img.shields.io/github/license/Azure/dovetail" alt="License"></a>
</p>

---

## What is Dovetail?

Dovetail is a drop-in replacement for etcd built on PostgreSQL. It serves the full etcd v3 API — so `etcdctl`, Kubernetes, and K3s work without modification — while leveraging PostgreSQL's proven reliability, tooling, and operational simplicity.

## Features

- **etcd v3 API Compatible** — Works with `etcdctl`, Kubernetes, and K3s out of the box.
- **PostgreSQL Powered** — ACID transactions, familiar tooling, and battle-tested reliability.
- **Scalable Architecture** — Supports 1000+ concurrent clients, 8 GB+ databases, and 100k+ node clusters.
- **Multi-Tenant** — Run multiple isolated namespaces in a single PostgreSQL database.

## Quick Start

**Prerequisites:** [Docker Compose v2](https://docs.docker.com/compose/install/) and [etcdctl](https://github.com/etcd-io/etcd/releases)

**Start Dovetail:**

```bash
curl -sL https://raw.githubusercontent.com/Azure/dovetail/main/docker-compose.quickstart.yml \
  -o docker-compose.yml && docker compose up -d
```

Dovetail is available at `localhost:3379` once PostgreSQL is healthy.

**Try it:**

```bash
etcdctl --endpoints=localhost:3379 put /hello world
etcdctl --endpoints=localhost:3379 get /hello
```

**Stop:**

```bash
docker compose down
```

## Kubernetes

Dovetail can replace etcd as the backing datastore for Kubernetes and K3s clusters. See the [Kubernetes Integration Guide](https://azure.github.io/dovetail/admin-guide/kubernetes) for setup instructions.

## Documentation

Full documentation is available at **[azure.github.io/dovetail](https://azure.github.io/dovetail/)**.

## Contributing

```bash
make build          # Build binaries
make test           # Run unit tests
make test-int       # Run integration tests
make vet            # Run go vet
```

See the full [contributor guide](AGENTS.md) for details.

## License

Dovetail is licensed under the [MIT License](LICENSE).
