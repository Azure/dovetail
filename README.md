<!-- markdownlint-disable MD033 MD041 -->
<p align="center">
  <a href="https://azure.github.io/dovetail/"><img src="docs-site/static/img/logo.png" alt="Dovetail documentation" width="120" height="120"></a>
</p>

<h1 align="center">Dovetail</h1>

<p align="center">
  <strong>Scale Kubernetes with PostgreSQL.</strong>
</p>

<p align="center">
  <a href="https://github.com/Azure/dovetail/actions/workflows/ci.yml?query=branch%3Amain"><img src="https://github.com/Azure/dovetail/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <a href="https://github.com/Azure/dovetail/actions/workflows/e2e.yml?query=branch%3Amain"><img src="https://github.com/Azure/dovetail/actions/workflows/e2e.yml/badge.svg?branch=main" alt="E2E"></a>
  <a href="https://github.com/Azure/dovetail/releases"><img src="https://img.shields.io/github/v/release/Azure/dovetail" alt="Release"></a>
  <a href="https://img.shields.io/github/go-mod/go-version/Azure/dovetail"><img src="https://img.shields.io/github/go-mod/go-version/Azure/dovetail" alt="Go"></a>
  <a href="https://github.com/Azure/dovetail/blob/main/LICENSE.txt"><img src="https://img.shields.io/badge/license-MIT-blue.svg" alt="License: MIT"></a>
</p>

---

## What is Dovetail?

Dovetail is an open-source, etcd-compatible datastore for Kubernetes and K3s. It serves the etcd v3 storage API while PostgreSQL stores keys, revision history and leases.

For clusters growing beyond 5,000 nodes, Dovetail lets you scale up PostgreSQL instead of splitting Events and Leases across additional etcd clusters. For managed fleets, you can share PostgreSQL capacity while keeping each control plane’s data separate. See [Why Dovetail?](docs-site/docs/why-dovetail.md) for deployment trade-offs.

## Features

- **[High availability](docs-site/docs/intro.md#how-it-works)** — Run two Dovetail instances with leader election. Probe `/livez` for liveness and `/readyz` for leader-only routing. Configure PostgreSQL replication and failover separately.
- **Concurrent writes** — Batch writes into PostgreSQL transactions and execute independent work in parallel.
- **[Efficient watches](docs-site/docs/concepts/watches.md)** — Share a live event reader across subscriptions on each instance and replay changes from retained revisions.
- **[Independent stores](docs-site/docs/admin-guide/namespace-management.md)** — Give each cluster a separate database, role and endpoint on shared infrastructure.
- **[Built-in monitoring](docs-site/docs/admin-guide/monitoring.md)** — Inspect RPC latency, watch delivery, storage growth and database health in the dashboard or scrape Prometheus metrics without a separate exporter.
- **[PostgreSQL ecosystem](docs-site/docs/admin-guide/postgresql.md#distributed-postgresql-compatibility)** — Use familiar backup and recovery tools. We recommend PostgreSQL itself because compatible databases differ in partitioning and notification support.

In the [100-million-key benchmark](https://azure.github.io/dovetail/benchmarks#large-datasets), one PostgreSQL database held 95.37 GiB of values on a server with 16 vCPUs and 64 GiB of RAM.

## etcd compatibility

Dovetail implements the Kubernetes storage subset of etcd v3.6 plus the v3.7 `KV.RangeStream` RPC. It is not a complete etcd server.

| API | Support and limits |
| --- | --- |
| Key-value | `Range`, `Put`, `DeleteRange`, conditional `Txn` and `Compact`. Historical reads are available until compaction. Send the intended value explicitly rather than relying on `ignore_value`. |
| Streaming reads | `RangeStream` supports ascending key order and historical reads, not custom sorting or filters on creation and modification revisions. |
| Watch | Create, cancel, request progress and resume from a retained revision. |
| Lease | Grant, keep alive, revoke, list and inspect time to live. |
| Maintenance | `Status` and bbolt `Snapshot` export. `Alarm` returns an empty list. `Defragment`, `Hash`, `HashKV`, `MoveLeader` and `Downgrade` are unsupported. |
| Cluster | `MemberList` reports only the responding instance with a localhost URL. Disable endpoint auto-sync. Membership changes are unsupported. |
| Auth | No etcd Auth API. Use [mutual TLS and network restrictions](docs-site/docs/admin-guide/tls-security.md). |

Use `/readyz`, not the compatibility fields in `Maintenance.Status`, to identify the active leader. See the [API reference](https://azure.github.io/dovetail/developer-guide/etcd-api) for request limits and differences from etcd.

## Quick Start

Start Dovetail and PostgreSQL 19 locally with Git and a recent version of [Docker Compose](https://docs.docker.com/compose/install/). Compose fetches the [quickstart file](docker-compose.quickstart.yml) directly from GitHub.

```bash
docker compose -f https://github.com/Azure/dovetail.git#main:docker-compose.quickstart.yml up -d
```

Once [the readiness check](http://127.0.0.1:3379/readyz) returns `ok`, try [etcdctl](https://github.com/etcd-io/etcd/releases) v3:

```bash
etcdctl --endpoints=127.0.0.1:3379 put /hello world
etcdctl --endpoints=127.0.0.1:3379 get /hello
```

The read prints `/hello` and `world`. See [Getting Started](docs-site/docs/getting-started.md) for details.

**Remove the demo and its data:**

```bash
docker compose -f https://github.com/Azure/dovetail.git#main:docker-compose.quickstart.yml down -v
```

## Kubernetes

Dovetail can replace etcd as the backing datastore for Kubernetes and K3s clusters. See the [Kubernetes Integration Guide](https://azure.github.io/dovetail/admin-guide/kubernetes) for setup instructions.

## Admin Dashboard

Dovetail ships with an embedded admin dashboard served on the pprof port and
enabled by default (`--admin-ui=true`, `DOVETAIL_ADMIN_UI`). The dashboard
shows RPC and watch activity, connection pools, and PostgreSQL health.
Open `http://localhost:6060/admin/` with the quickstart configuration. Scrape
`http://localhost:6060/metrics` for Prometheus metrics. Keep this listener private.

The database view uses `/admin/api/pg/health`. Slow-query statistics require
`pg_stat_statements`; host resource metrics require `system_stats`. Dovetail
does not install these extensions. See [Monitoring](https://azure.github.io/dovetail/admin-guide/monitoring)
for available metrics and [Configuration](https://azure.github.io/dovetail/admin-guide/configuration)
for dashboard and collector settings.

## Documentation

For internal design documentation, see [`design/`](design/).

Full documentation is available at **[azure.github.io/dovetail](https://azure.github.io/dovetail/)**.

## Contributing

For details on contributing to this repository, see the [contributing guide](CONTRIBUTING.md).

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

Dovetail is licensed under the [MIT License](LICENSE.txt).

## Third-Party Code

This repository includes the following third-party code. Full license and copyright
notices for it, and for the Go modules Dovetail depends on, are in [NOTICE](NOTICE).

- `proto/etcd/` — etcd v3 API protobuf definitions derived from
  [etcd](https://github.com/etcd-io/etcd) and [etcd raft](https://github.com/etcd-io/raft)
  (Apache License 2.0), modified for Dovetail. The generated `*.pb.go` files in that
  directory are produced from these definitions.
- `server/admin/static/echarts.min.js` — [Apache ECharts](https://echarts.apache.org/) 5.6.0
  (Apache License 2.0), which bundles zrender and portions of d3.js (BSD 3-Clause).

## Trademarks

This project may contain trademarks or logos for projects, products, or services. Authorized use of Microsoft
trademarks or logos is subject to and must follow
[Microsoft's Trademark & Brand Guidelines](https://www.microsoft.com/en-us/legal/intellectualproperty/trademarks/usage/general).
Use of Microsoft trademarks or logos in modified versions of this project must not cause confusion or imply Microsoft
sponsorship. Any use of third-party trademarks or logos are subject to those third-party's policies.
