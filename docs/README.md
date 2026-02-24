# Dovetail Documentation

Dovetail is an etcd-compatible key-value store backed by PostgreSQL.

## Quick Links

- [Introduction](introduction.md) - What is Dovetail?
- [Getting Started](getting-started.md) - Installation and quick start
- [Architecture Overview](architecture/overview.md) - How it works

## Documentation Structure

### General

| Document | Description |
|----------|-------------|
| [Introduction](introduction.md) | What Dovetail is, problems it solves, key features |
| [Getting Started](getting-started.md) | Installation, Docker Compose, K3s integration |
| [Concepts](concepts.md) | Key-value model, revisions, watches, leases, namespaces |

### Architecture

Technical documentation for understanding Dovetail's internals.

| Document | Description |
|----------|-------------|
| [Overview](architecture/overview.md) | Two-tier architecture, component diagram, request flow |
| [Server Components](architecture/server-components.md) | gRPC server, Command Queue, Store, Broadcaster |
| [Data Model](architecture/data-model.md) | PostgreSQL schema, binary encoding format |
| [Data Flow](architecture/data-flow.md) | Write, read, and watch paths with diagrams |
| [Consistency Model](architecture/consistency.md) | Watermark system, snapshot isolation |
| [Caching](architecture/caching.md) | L1/L2 caches, cache warming, configuration |

### Operations

Guides for running Dovetail in production.

| Document | Description |
|----------|-------------|
| [Deployment](operations/deployment.md) | Single/multi-instance, Kubernetes, TLS |
| [Configuration](operations/configuration.md) | Command-line flags, environment variables |
| [PostgreSQL](operations/postgresql.md) | Database requirements, tuning, HA |
| [Monitoring](operations/monitoring.md) | Health endpoints, profiling, logging |
| [Backup](operations/backup.md) | Backup strategies, disaster recovery |
| [Maintenance](operations/maintenance.md) | Compaction, certificates, upgrades |
| [Troubleshooting](operations/troubleshooting.md) | Common issues and solutions |

## Architecture Overview

```
┌─────────────────────────────────────────────────────────────────────────┐
│                              Dovetail                                    │
│                                                                         │
│   ┌─────────────────┐                        ┌───────────────────────┐  │
│   │  etcd Clients   │                        │      PostgreSQL       │  │
│   │                 │◄────── gRPC/HTTP ─────►│                       │  │
│   │  K3s, kubectl,  │                        │   Durable storage     │  │
│   │  etcdctl, etc.  │                        │   ACID transactions   │  │
│   └─────────────────┘                        └───────────────────────┘  │
│                                                                         │
└─────────────────────────────────────────────────────────────────────────┘
```

## Quick Start

```bash
# Start with Docker Compose
docker compose -f docker-compose.dovetail.yml up -d

# Use etcdctl
export ETCDCTL_ENDPOINTS=localhost:3379
etcdctl put /hello world
etcdctl get /hello
```

See [Getting Started](getting-started.md) for complete instructions.

## Key Features

- **etcd API Compatible**: Works with existing etcd clients (etcdctl, K3s, Kubernetes)
- **PostgreSQL Backend**: Leverage existing PostgreSQL infrastructure
- **Horizontal Scaling**: Multiple stateless instances behind load balancer
- **Multi-Tenancy**: Multiple namespaces in a single database
- **Familiar Operations**: Use PostgreSQL tools for backup, monitoring, HA

## Source Code

Key source files for understanding Dovetail:

| Component | File |
|-----------|------|
| Server | `server/server.go` |
| Store | `server/store.go` |
| Command Queue | `server/command.go` |
| Broadcaster | `server/broadcaster.go` |
| RevisionSequencer | `server/revision_sequencer.go` |
| PostgreSQL Backend | `backend/postgres/backend.go` |

## Additional Resources

- Docker Compose files in repository root
- `cmd/dovetail/main.go` - Server entry point
- `cmd/dovetail-ctl/` - Management CLI
