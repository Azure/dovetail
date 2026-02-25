---
sidebar_position: 1
title: Deployment
---

# Deployment Guide

This guide covers deployment patterns for Dovetail. Dovetail acts as a stateless API layer that translates etcd requests into PostgreSQL queries.

## Single Instance Deployment

A simple deployment with one Dovetail instance. This works well for development, testing, or small workloads.

### Docker

Run Dovetail as a container using the published image on GHCR.

```bash
docker run -d \
  --name dovetail \
  -p 3379:3379 \
  -e POSTGRES_DSN="postgres://user:pass@host:5432/dovetail?sslmode=disable" \
  ghcr.io/azure/dovetail:latest \
  --namespace=default \
  --postgres-dsn="$POSTGRES_DSN"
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
      - --namespace=default
      - --postgres-dsn=postgres://postgres:postgres@postgres:5432/dovetail?sslmode=disable
    depends_on:
      postgres:
        condition: service_healthy

volumes:
  postgres-data:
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
    --namespace=default \
    --postgres-dsn=postgres://dovetail:password@localhost:5432/dovetail?sslmode=disable \
    --cache-dir=/var/lib/dovetail/cache
Restart=always
RestartSec=5
LimitNOFILE=65536

[Install]
WantedBy=multi-user.target
```

Enable and start the service with these commands.

```bash
sudo systemctl daemon-reload
sudo systemctl enable dovetail
sudo systemctl start dovetail
```

## Multi-Instance Deployment

### Load Balancer Configuration

Dovetail uses gRPC, so it needs Layer 4 (TCP) load balancing. Multiple Dovetail instances for the same namespace can sit behind a load balancer. Since instances are stateless, any instance can handle any request for its assigned namespace.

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

Configure health checks to ensure instances are ready to serve traffic. Dovetail provides an HTTP `/health` endpoint on the same port as gRPC.

```bash
# HTTP health check (returns JSON)
curl -f http://dovetail:3379/health
# {"health":"true"}
```

For Kubernetes deployments, see the [Kubernetes Integration](kubernetes.md) guide.

## Container Configuration

### Resource Recommendations

| Workload | CPU | Memory | Cache Disk |
|:---|:---|:---|:---|
| Light | 0.5 | 512 MB | 5 GB |
| Medium | 1-2 | 1-2 GB | 10 GB |
| Heavy | 2-4 | 2-4 GB | 20 GB |

### Environment Variables

| Variable | Description |
|:---|:---|
| `DOVETAIL_WRITE_EXECUTORS` | Number of write executors (default: 4) |
| `DOVETAIL_READ_WORKERS` | Number of read workers (default: 4) |
| `DOVETAIL_RANGE_MULTIPLEXER_WORKERS` | Workers for range query multiplexer (default: 0, disabled) |
| `DOVETAIL_PROGRESS_INTERVAL` | Interval for watch progress notifications (default: 5s) |
| `LOG_LEVEL` | Logging level (DEBUG, INFO, WARN, ERROR) |

## High Availability

### PostgreSQL HA

Dovetail depends on PostgreSQL for data durability. Use one of these solutions for database high availability.

*   **Streaming Replication**: Use a primary with a synchronous standby.
*   **Patroni**: Automate failover management.
*   **Managed Services**: Use [Azure Database for PostgreSQL](https://learn.microsoft.com/en-us/azure/postgresql/), AWS RDS Multi-AZ, or Google Cloud SQL HA.

For more database details, see the [PostgreSQL guide](postgresql.md).

### Dovetail HA

Deploy multiple Dovetail instances for redundancy. Since Dovetail instances are stateless, any instance can handle any request for its assigned namespace.

A load balancer is **not required** but can be used. In Kubernetes, the API server maintains long-lived gRPC connections to etcd, and the total connection count is relatively low compared to the number of clients connecting to the API server itself.

### Failure Scenarios

| Failure | Impact | Recovery |
|:---|:---|:---|
| Single Dovetail instance | Minimal (other instances take over) | Automatic via health check |
| All Dovetail instances | Service unavailable | Restart instances |
| PostgreSQL primary | Service unavailable | PostgreSQL failover |

## Security

Secure your deployment with TLS. Dovetail supports both server-side TLS and mutual TLS (mTLS). Detailed instructions are in the [TLS & Security](tls-security.md) guide.

## Multi-Tenancy

Dovetail supports multi-tenancy through namespaces. Each namespace maps to a separate PostgreSQL schema and database user, providing strong data isolation.

Each namespace:
*   Has its own PostgreSQL schema and dedicated database user.
*   Needs its own set of Dovetail instances, each configured with the appropriate `--postgres-dsn` and `--namespace`.
*   Can share the same PostgreSQL server, or use a dedicated database for additional isolation.

This architecture supports several scaling strategies:

*   **Schema-based sharding** — Compatible with [Citus](https://www.citusdata.com/) for automatic distribution of namespace schemas across PostgreSQL nodes.
*   **Multiple PostgreSQL databases** — Namespaces can be spread across separate PostgreSQL databases or servers for stronger resource isolation.
*   **CockroachDB** — Compatible with [CockroachDB](https://www.cockroachlabs.com/) as a PostgreSQL-compatible backend, providing built-in distributed storage and automatic replication.
*   **Kubernetes operator** — The [dovetail-operator](https://github.com/Azure/dovetail-operator) automates namespace provisioning and lifecycle management on Kubernetes.

For more information, see the [Namespace Management](namespace-management.md) guide.
