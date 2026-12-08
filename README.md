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
  <a href="https://github.com/Azure/dovetail/blob/main/LICENSE.txt"><img src="https://img.shields.io/badge/license-MIT-blue.svg" alt="License: MIT"></a>
</p>

---

## What is Dovetail?

Dovetail is a drop-in replacement for etcd built on PostgreSQL. It serves the full etcd v3 API — so `etcdctl`, Kubernetes, and K3s work without modification — and you keep PostgreSQL's reliability, tooling, and familiar operations.

## Features

- **etcd v3 API Compatible** — Works with `etcdctl`, Kubernetes, and K3s out of the box.
- **PostgreSQL Powered** — ACID transactions, familiar tooling, and battle-tested reliability.
- **Scalable Architecture** — Supports 1000+ concurrent clients, 8 GB+ databases, and 100k+ node clusters.
- **Multi-Tenant** — Run multiple isolated namespaces in a single PostgreSQL database.

## Quick Start

**Prerequisites:** [Docker Compose v2](https://docs.docker.com/compose/install/) and [etcdctl](https://github.com/etcd-io/etcd/releases)

**Start Dovetail:**

```bash
# Download the compose file and start PostgreSQL
curl -sL https://raw.githubusercontent.com/Azure/dovetail/main/docker-compose.quickstart.yml \
  -o docker-compose.yml
docker compose up -d postgres

# Set up the new database once (Dovetail will not start without this)
docker compose run --rm -e GOLANG_PROTOBUF_REGISTRATION_CONFLICT=warn \
  --entrypoint /dovetail-ctl dovetail db fencing-init --confirm-offline \
  --dsn="postgres://postgres:postgres@postgres:5432/dovetail?sslmode=disable"

# Start Dovetail
docker compose up -d
```

Dovetail is available at `localhost:3379` once it starts. The `fencing-init` step is only needed once per new database. See [Revision Fencing](https://azure.github.io/dovetail/operations/revision-fencing) for details.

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

## Admin Dashboard

Dovetail ships with an embedded admin dashboard served on the pprof port and
enabled by default (`--admin-ui=true`, `DOVETAIL_ADMIN_UI`). The dashboard
exposes RPC, watch, cache, keyspace, and Postgres health metrics.

### Database tab (Postgres health)

The Database tab is powered by the PG health collector and shows:

- Server version and detected flavor (vanilla, Citus, Cockroach, Yugabyte)
- Sizes & growth, vacuum & bloat, connections & activity
- Buffer cache hit ratio (with the standard 99% target)
- Top 10 slow queries from `pg_stat_statements`
- Database I/O: cumulative blocks hit/read, temp bytes, WAL bytes/sync time,
  and on PG16+ a per-backend-type breakdown from `pg_stat_io`
- Host Resources and Host I/O: CPU, memory, swap, load averages, disk
  throughput + IOPS, and network throughput (requires `system_stats`)
- BGWriter / checkpoint / WAL counters and replication lag (if any)
- Rule-based recommendations (suppressed on non-vanilla flavors)

Slow queries require the `pg_stat_statements` extension. Add it to
`shared_preload_libraries` in `postgresql.conf` and run
`CREATE EXTENSION pg_stat_statements;` in the Dovetail database. When the
extension is missing the Slow Queries panel renders a hint instead of data;
all other panels continue to work. The Dovetail role needs `pg_read_all_stats`
(or superuser) to read system catalogs and pg_stat_statements.

#### Host-level metrics (Layer 2)

The Host Resources and Host I/O panels read from EnterpriseDB's
[`system_stats`](https://github.com/EnterpriseDB/system_stats) extension.
It is not packaged by PGDG and must be built from source against the
matching PostgreSQL server-dev headers, then enabled with:

```
shared_preload_libraries = 'pg_stat_statements,system_stats'
CREATE EXTENSION system_stats;
```

When `system_stats` is absent the host panels are hidden and a banner
explains how to enable them. Layer 1 metrics (`pg_io`) require no extra
extension and work out of the box. A Prometheus node-exporter scrape
path (Layer 3) is not yet implemented.

Flags:

| Flag | Env | Default | Description |
| --- | --- | --- | --- |
| `--admin-ui` | `DOVETAIL_ADMIN_UI` | `true` | Enable the embedded dashboard |
| `--admin-metrics-dir` | `DOVETAIL_ADMIN_METRICS_DIR` | `/tmp/dovetail-admin-metrics` | Metrics store directory |
| `--admin-metrics-max-disk` | `DOVETAIL_ADMIN_METRICS_MAX_DISK` | `64MB` | Metrics store disk cap |
| `--pg-health-enabled` | `DOVETAIL_PG_HEALTH_ENABLED` | `true` | Enable the Postgres health collector |
| `--pg-host-metrics-enabled` | `DOVETAIL_PG_HOST_METRICS_ENABLED` | `true` | Enable Layer-2 host metrics via `system_stats` |

### Migration note

The internal admin metrics categories `database` and `database:indexes` have
been removed. Postgres metrics are now exposed under the `pg_*` namespace
(`pg_overview`, `pg_locks`, `pg_sizes`, `pg_vacuum`, `pg_indexes`,
`pg_slow_queries`, `pg_bgwriter_wal`, `pg_replication`, `pg_features`,
`pg_recommendations`) and via the new composite endpoint
`GET /admin/api/pg/health`. The maintenance worker still performs
VACUUM/ANALYZE/REINDEX and reports via `GET /admin/api/maintenance/status`.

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
