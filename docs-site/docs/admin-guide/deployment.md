---
sidebar_position: 1
title: Deployment
---

# Deployment Guide

This guide covers **non-Kubernetes** deployment patterns for Dovetail — Docker, Docker Compose, systemd, and bare-metal load balancers. Dovetail is an API layer that translates etcd requests into PostgreSQL queries. PostgreSQL stores the keyspace and revision state.

:::tip Running on Kubernetes?
See [Kubernetes Integration](kubernetes.md) for control-plane flags, example manifests and local verification.
:::

## Single Instance Deployment

Start one Dovetail instance against an initialized PostgreSQL database.

### Initialize the Database

Create a PostgreSQL database and a login with permission to create and alter objects in `public`. Replace the example credentials and host below with your own. Use `sslmode=disable` only for isolated development; see [PostgreSQL Security](tls-security.md#postgresql-security).

A new database must be set up once before Dovetail will start. Without this
step Dovetail exits with `revision fencing startup requires offline
initialization with dovetail-ctl db fencing-init --confirm-offline`. The
command also creates the schema. Run it while no Dovetail processes are
running and all other writers are stopped. `--confirm-offline` attests to this; it does not stop writers. On an initialized database, the command validates existing fencing metadata without resetting it.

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
`dovetail-ctl`. See the [CLI reference](../developer-guide/dovetail-ctl.md#installation)
for details and [Revision Fencing](../operations/revision-fencing.md) for offline requirements.

### Docker

Run Dovetail as a container using the published image on GHCR. Pass the DSN
in the `DOVETAIL_POSTGRES_DSN` environment variable. The image has no shell,
so do not reference shell variables in the container arguments.

```bash
docker run -d \
  --name dovetail \
  -p 127.0.0.1:3379:3379 \
  -e DOVETAIL_POSTGRES_DSN="postgres://user:pass@host:5432/dovetail?sslmode=disable" \
  ghcr.io/azure/dovetail:latest
```

### Docker Compose

Save this local example as `compose.yaml` in an empty directory. Use Docker Compose v2 with `--wait` support.

```yaml
services:
  postgres:
    image: postgres:19
    environment:
      POSTGRES_PASSWORD: postgres
      POSTGRES_DB: dovetail
    volumes:
      - postgres-data:/var/lib/postgresql
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U postgres"]
      interval: 5s
      timeout: 3s
      retries: 5

  dovetail:
    image: ghcr.io/azure/dovetail:latest
    ports:
      - "127.0.0.1:3379:3379"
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
docker compose up -d --wait postgres
docker compose run --rm -e GOLANG_PROTOBUF_REGISTRATION_CONFLICT=warn \
  --entrypoint /dovetail-ctl dovetail db fencing-init --confirm-offline \
  --dsn="postgres://postgres:postgres@postgres:5432/dovetail?sslmode=disable"
docker compose up -d
```

### Systemd Service

Install `/usr/local/bin/dovetail`, create the `dovetail` system user and group, and put the DSN of the initialized local database in `/etc/dovetail/dsn`, readable only by the service account and root. This example assumes a local `postgresql.service`. Restrict access to the plaintext client port or add [mTLS](tls-security.md#mutual-tls-mtls). Create `/etc/systemd/system/dovetail.service`:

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
    --postgres-dsn-file=/etc/dovetail/dsn
KillSignal=SIGINT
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

The intended topology is two Dovetail processes per Kubernetes cluster for redundancy. To handle more load, [size PostgreSQL and Dovetail for the workload](/admin-guide/postgresql#database-and-process-sizing). More replicas have not been shown to increase throughput.

When several Dovetail instances share one database, one of them is the leader
for revisions. Followers forward `Put`, `DeleteRange`, `Txn`, `LeaseGrant`
and `LeaseRevoke` to the leader over the internal `--grpc-address` listener.
For canonical Kubernetes prefixes, they also forward unary `Range` requests
when the revision is zero and either `count_only` is set or the limit is
positive. Other range reads and watches can run locally.
For this to work:

- Initialize the database once with `dovetail-ctl db fencing-init` before
  starting any instance (see [Initialize the Database](#initialize-the-database)).
- Set `--grpc-address` on each instance to an address the other instances can
  reach, such as its host IP plus `:50051`. The default `127.0.0.1:50051`
  works only within the same network namespace.
- Budget PostgreSQL connections across all replicas. Set `--postgres-max-connections` to the share available to each process, leaving room for administration and other database clients.
- Open the internal gRPC port only between Dovetail instances. This
  listener has no authentication unless `--client-cert-auth` and
  `--trusted-ca-key` are both set. See
  [TLS & Security](tls-security.md#intra-cluster-tls).
- If you run two instances on the same host, give them different
  `--port`, `--grpc-address`, `--pprof-port` and `--admin-metrics-dir` values.

```bash
dovetail --postgres-dsn-file=/etc/dovetail/dsn --grpc-address=10.0.0.1:50051
```

### Load Balancer Configuration

For the [leader-only topology](/intro#how-it-works), probe `GET /readyz` directly on each Dovetail client port. Route new connections only to the instance returning HTTP 200. Followers return 503. Do not use [liveness checks](/admin-guide/monitoring#health-check) to select the leader.

If no instance passes the check, stop routing new connections until a leader passes. Existing gRPC connections do not move automatically. To enforce leader-only routing after a role change, close connections to the former leader so clients reconnect.

#### HAProxy Example

This example forwards gRPC over TCP and checks leadership over plaintext HTTP. It closes existing sessions when a backend fails the check.

```
frontend dovetail_front
    bind *:3379
    mode tcp
    default_backend dovetail_back

backend dovetail_back
    mode tcp
    option httpchk GET /readyz
    http-check expect status 200
    default-server inter 2s fall 1 rise 1 on-marked-down shutdown-sessions
    server dovetail1 10.0.0.1:3379 check
    server dovetail2 10.0.0.2:3379 check
```

#### NGINX Example

This alternative distributes traffic to both instances. It does not check leadership.

```nginx
stream {
    upstream dovetail {
        server 10.0.0.1:3379;
        server 10.0.0.2:3379;
    }

    server {
        listen 3379;
        proxy_pass dovetail;
        proxy_connect_timeout 1s;
    }
}
```

### Health Checks

Use `/livez` for process liveness and `/readyz` for leader selection on the gRPC client port. Neither probe runs a PostgreSQL query.

```bash
# Without TLS
curl -f http://dovetail:3379/livez
curl -f http://dovetail:3379/readyz
```

When TLS is on, port 3379 uses TLS for everything, including probes, so
use HTTPS. With `--client-cert-auth`, the check must also present a client
certificate:

```bash
curl -f --http1.1 --cacert ca.crt --cert client.crt --key client.key https://dovetail:3379/readyz
```

A TCP check can confirm that the port is open but cannot distinguish a leader from a follower.

For Kubernetes deployments, see the [Kubernetes Integration](kubernetes.md) guide.

## Container Configuration

### Memory sizing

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
| `DOVETAIL_LOG_LEVEL` | Logging level (DEBUG, INFO, WARN, ERROR) |

## High Availability

### PostgreSQL HA

Dovetail depends on the writable PostgreSQL primary. Plan replication and failover separately, for example with a synchronous standby and a failover manager or a managed PostgreSQL service. Configure all instances to reach the current primary after failover. See the [PostgreSQL guide](postgresql.md).

### Dovetail HA

Deploy multiple Dovetail instances for redundancy. Every instance serves reads, and followers forward writes to the leader. Follow the setup in [Multi-Instance Deployment](#multi-instance-deployment), including `--grpc-address`.

Provide clients with multiple reachable endpoints or a load balancer. If an instance fails, its clients must reconnect. If the leader fails, writes can be unavailable until another instance takes leadership. If all instances fail, restart them. If PostgreSQL fails, restore access to the writable database before relying on Dovetail again.

## Security

Secure your deployment with TLS. Dovetail supports both server-side TLS and mutual TLS (mTLS). Detailed instructions are in the [TLS & Security](tls-security.md) guide.

## Multi-Tenancy

Use separate databases, credentials and client endpoints for independent stores. All replicas of one store must share its database. See [Data Isolation](/concepts/namespaces) and [Namespace Management](namespace-management.md) for setup and the limitations of schema-based separation.
