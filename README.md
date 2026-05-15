<!-- markdownlint-disable MD033 MD041 -->
<p align="center">
  <img src="docs-site/static/img/logo.png" alt="Dovetail" width="120" height="120">
</p>

<h1 align="center">Dovetail</h1>

<p align="center">
  <strong>Scalable etcd-compatible key-value store built on PostgreSQL</strong>
</p>

<p align="center">
  <a href="https://github.com/Azure/dovetail/actions/workflows/ci.yml?query=branch%3Amain"><img src="https://github.com/Azure/dovetail/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <a href="https://github.com/Azure/dovetail/actions/workflows/e2e.yml?query=branch%3Amain"><img src="https://github.com/Azure/dovetail/actions/workflows/e2e.yml/badge.svg?branch=main" alt="E2E"></a>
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

For details on contributing to this repository, see the [contributing guide](AGENTS.md).

This project welcomes contributions and suggestions. Most contributions require you to agree to a
Contributor License Agreement (CLA) declaring that you have the right to, and actually do, grant us
the rights to use your contribution. For details, visit <https://cla.microsoft.com>.

When you submit a pull request, a CLA-bot will automatically determine whether you need to provide
a CLA and decorate the PR appropriately (e.g., label, comment). Simply follow the instructions
provided by the bot. You will only need to do this once across all repos using our CLA.

This project has adopted the [Microsoft Open Source Code of Conduct](https://opensource.microsoft.com/codeofconduct/).
For more information see the [Code of Conduct FAQ](https://opensource.microsoft.com/codeofconduct/faq/) or
contact [opencode@microsoft.com](mailto:opencode@microsoft.com) with any additional questions or comments.

## License

For internal design documentation, see [`design/`](design/).

Dovetail is licensed under the [MIT License](LICENSE).

## Trademarks

This project may contain trademarks or logos for projects, products, or services. Authorized use of Microsoft
trademarks or logos is subject to and must follow
[Microsoft's Trademark & Brand Guidelines](https://www.microsoft.com/en-us/legal/intellectualproperty/trademarks/usage/general).
Use of Microsoft trademarks or logos in modified versions of this project must not cause confusion or imply Microsoft
sponsorship. Any use of third-party trademarks or logos are subject to those third-party's policies.
