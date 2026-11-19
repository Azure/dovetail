---
sidebar_position: 1
title: Deployment
---

# Deployment Guide

This guide covers **non-Kubernetes** deployment patterns for Dovetail — Docker, Docker Compose, systemd, and bare-metal load balancers. Dovetail is an API layer that translates etcd requests into PostgreSQL queries. All data lives in PostgreSQL.

:::tip Running on Kubernetes?
For Kubernetes, the [dovetail-operator](https://github.com/Azure/dovetail-operator) with [CloudNativePG](https://cloudnative-pg.io/) is the most direct supported path. See the [Kubernetes Integration](kubernetes.md) guide.
:::

## Single Instance Deployment

A simple deployment with one Dovetail instance. This works well for development, testing, or small workloads.

### Initialize the Database

A new database must be set up once before Dovetail will start. Without this
step Dovetail exits with `revision fencing startup requires offline
initialization with dovetail-ctl db fencing-init --confirm-offline`. The
command also creates the schema. Run it while no Dovetail processes are
running. Running it again on a database that is already set up is safe; it
only checks the state.

```bash
GOLANG_PROTOBUF_REGISTRATION_CONFLICT=warn dovetail-ctl db fencing-init \
  --dsn="postgres://user:pass@host:5432/dovetail?sslmode=disable" --confirm-offline
```

The container image also includes `dovetail-ctl`:

```bash
docker run --rm -e GOLANG_PROTOBUF_REGISTRATION_CONFLICT=warn \
  --entrypoint /dovetail-ctl ghcr.io/azure/dovetail:latest \
  db fencing-init --dsn="postgres://user:pass@host:5432/dovetail?sslmode=disable" --confirm-offline
```

`GOLANG_PROTOBUF_REGISTRATION_CONFLICT=warn` works around a known issue in
`dovetail-ctl`. See [Revision Fencing](../operations/revision-fencing.md) for
details.

### Docker

Run Dovetail as a container using the published image on GHCR. Pass the DSN
in the `DOVETAIL_POSTGRES_DSN` environment variable. The image has no shell,
so do not reference shell variables in the container arguments.

```bash
docker run -d \
  --name dovetail \
  -p 3379:3379 \
  -e DOVETAIL_POSTGRES_DSN="postgres://user:pass@host:5432/dovetail?sslmode=disable" \
  ghcr.io/azure/dovetail:latest
```

### Docker Compose

Use this configuration to start both PostgreSQL and Dovetail together.

```yaml
services:
  postgres:
    image: postgres:15
    environment:
      POSTGRES_PASSWORD: postgres
      POSTGRES_DB: dovetail
    volumes:
      - postgres-data:/var/lib/postgresql/data
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U postgres"]
      interval: 5s
      timeout: 3s
      retries: 5

  dovetail:
    image: ghcr.io/azure/dovetail:latest
    ports:
      - "3379:3379"
    command:
      - --postgres-dsn=postgres://postgres:postgres@postgres:5432/dovetail?sslmode=disable
    depends_on:
      postgres:
        condition: service_healthy

volumes:
  postgres-data:
```

On the first run, start PostgreSQL, initialize the database, then start
Dovetail:

```bash
docker compose up -d postgres
docker compose run --rm -e GOLANG_PROTOBUF_REGISTRATION_CONFLICT=warn \
  --entrypoint /dovetail-ctl dovetail db fencing-init --confirm-offline \
  --dsn="postgres://postgres:postgres@postgres:5432/dovetail?sslmode=disable"
docker compose up -d
```

### Systemd Service

Create `/etc/systemd/system/dovetail.service` for a native Linux deployment.

```ini
[Unit]
Description=Dovetail etcd-compatible server
After=network.target postgresql.service
Requires=postgresql.service

[Service]
Type=simple
User=dovetail
Group=dovetail
ExecStart=/usr/local/bin/dovetail \
    --postgres-dsn=postgres://dovetail:password@localhost:5432/dovetail?sslmode=disable
Restart=always
RestartSec=5
LimitNOFILE=65536

[Install]
WantedBy=multi-user.target
```

Before the first start, initialize the database once (see
[Initialize the Database](#initialize-the-database)). Then enable and start
the service with these commands.

```bash
sudo systemctl daemon-reload
sudo systemctl enable dovetail
sudo systemctl start dovetail
```

## Multi-Instance Deployment

When several Dovetail instances share one database, one of them is the leader
for revisions. Every instance serves reads. Followers forward writes to the
leader over the internal `--grpc-address` listener. For this to work:

- Initialize the database once with `dovetail-ctl db fencing-init` before
  starting any instance (see [Initialize the Database](#initialize-the-database)).
- Set `--grpc-address` on each instance to an address the other instances can
  reach, such as its host IP plus `:50051`. The default `127.0.0.1:50051` only
  works for a single instance.
- Open that port between Dovetail instances, and only between them. This
  listener has no authentication unless `--client-cert-auth` and
  `--trusted-ca-key` are both set. See
  [TLS & Security](tls-security.md#intra-cluster-tls).
- If you run two instances on the same host, give them different
  `--grpc-address` ports and different `--pprof-port` values.

```bash
dovetail --postgres-dsn-file=/etc/dovetail/dsn --grpc-address=10.0.0.1:50051
```

### Load Balancer Configuration

Dovetail uses gRPC, so it needs Layer 4 (TCP) load balancing. Multiple Dovetail instances can sit behind a load balancer on the client port. Any instance can accept any request; writes that reach a follower are forwarded to the leader.

#### HAProxy Example

```
frontend dovetail_front
    bind *:3379
    mode tcp
    default_backend dovetail_back

backend dovetail_back
    mode tcp
    balance roundrobin
    option tcp-check
    server dovetail1 10.0.0.1:3379 check
    server dovetail2 10.0.0.2:3379 check
    server dovetail3 10.0.0.3:3379 check
```

#### NGINX Example

```nginx
stream {
    upstream dovetail {
        server 10.0.0.1:3379;
        server 10.0.0.2:3379;
        server 10.0.0.3:3379;
    }

    server {
        listen 3379;
        proxy_pass dovetail;
        proxy_connect_timeout 1s;
    }
}
```

### Health Checks

Dovetail provides an HTTP `/health` endpoint on the same port as gRPC. It
always returns `{"health":"true"}` and does not check PostgreSQL, so it only
shows that the process is up and accepting connections.

```bash
# Without TLS
curl -f http://dovetail:3379/health
# {"health":"true"}
```

When TLS is on, port 3379 uses TLS for everything, including `/health`, so
use HTTPS. With `--client-cert-auth`, the check must also present a client
certificate:

```bash
curl -f --cacert ca.crt --cert client.crt --key client.key https://dovetail:3379/health
```

If your health checker cannot send a client certificate, use a plain TCP
check instead, like the HAProxy example above.

For Kubernetes deployments, see the [Kubernetes Integration](kubernetes.md) guide.

## Container Configuration

### Resource Recommendations

| Workload | CPU | Memory |
|:---|:---|:---|
| Light | 0.5 | 512 MB |
| Medium | 1-2 | 1-2 GB |
| Heavy | 2-4 | 2-4 GB |

Dovetail runs with `GOGC=800` by default and sets its own Go memory limit
(`--mem-limit`). The automatic limit is never lower than 6 GiB, even in a
smaller container. If the container has less memory than that, set
`--mem-limit` to about 80% of the container memory limit (for example
`--mem-limit=1717986918` for a 2 GiB container). Otherwise the process can
grow past the container limit and be killed. See
[Runtime Tuning Flags](configuration.md#runtime-tuning-flags).

For measured throughput and latency by VM size, with Dovetail and PostgreSQL
on the same host, see [Benchmarks](../benchmarks.mdx).

### Environment Variables

| Variable | Description |
|:---|:---|
| `DOVETAIL_WRITE_EXECUTORS` | Number of write executors (default: 8) |
| `DOVETAIL_PROGRESS_INTERVAL` | Interval for watch progress notifications (default: 5s) |
| `LOG_LEVEL` | Logging level (DEBUG, INFO, WARN, ERROR) |

## High Availability

### PostgreSQL HA

Dovetail depends on PostgreSQL for data durability. For most non-Kubernetes deployments, **managed PostgreSQL** ([Azure Database for PostgreSQL Flexible Server](https://learn.microsoft.com/en-us/azure/postgresql/), AWS RDS Multi-AZ, or Google Cloud SQL HA) is the simplest path to a highly-available backend. If you self-host, use one of these patterns:

*   **Streaming Replication**: Use a primary with a synchronous standby.
*   **Patroni**: Automate failover management.
*   **Managed Services**: Use [Azure Database for PostgreSQL](https://learn.microsoft.com/en-us/azure/postgresql/), AWS RDS Multi-AZ, or Google Cloud SQL HA.

For backend-specific compatibility notes (CockroachDB, YugabyteDB, Citus), see [PostgreSQL > Distributed PostgreSQL Compatibility](postgresql.md#distributed-postgresql-compatibility). For more database details, see the [PostgreSQL guide](postgresql.md).

### Dovetail HA

Deploy multiple Dovetail instances for redundancy. Every instance serves reads, and followers forward writes to the leader. Follow the setup in [Multi-Instance Deployment](#multi-instance-deployment), including `--grpc-address`.

A load balancer is **not required** but can be used. In Kubernetes, the API server maintains long-lived gRPC connections to etcd, and the total connection count is relatively low compared to the number of clients connecting to the API server itself.

### Failure Scenarios

| Failure | Impact | Recovery |
|:---|:---|:---|
| Single Dovetail instance | Minimal (other instances take over). If it was the leader, writes pause until another instance becomes leader. | Automatic |
| All Dovetail instances | Service unavailable | Restart instances |
| PostgreSQL primary | Service unavailable | PostgreSQL failover |

## Security

Secure your deployment with TLS. Dovetail supports both server-side TLS and mutual TLS (mTLS). Detailed instructions are in the [TLS & Security](tls-security.md) guide.

## Multi-Tenancy

Dovetail supports multi-tenancy through PostgreSQL schema-level isolation: each tenant gets a dedicated schema, database user, and its own set of Dovetail instances pointed at the appropriate `--postgres-dsn`. Tenants can share a PostgreSQL server or use dedicated databases for stronger isolation.

For the model, see [Data Isolation](/concepts/namespaces) (including [Scaling](/concepts/namespaces#scaling) for the full menu of scale-out options). For the operational how-to, see [Namespace Management](namespace-management.md).
