# Getting Started

This guide walks through installing and running Dovetail.

## Prerequisites

- **PostgreSQL 15+**: For data storage
- **Go 1.26+**: If building from source
- **Docker**: For containerized deployment
- **etcdctl**: For interacting with Dovetail (optional)

## Installation Methods

### Docker (Recommended)

Pull or build the Docker image:

```bash
# Build from source
docker build -t dovetail .

# Or pull from registry (if published)
docker pull dovetail:latest
```

### From Source

```bash
# Clone the repository
git clone https://github.com/your-org/dovetail.git
cd dovetail

# Build
go build -o dovetail ./cmd/dovetail
go build -o dovetail-ctl ./cmd/dovetail-ctl

# Install (optional)
go install ./cmd/dovetail
go install ./cmd/dovetail-ctl
```

## Quick Start with Docker Compose

The easiest way to get started is using Docker Compose.

### 1. Start PostgreSQL and Dovetail

Create a `docker-compose.yml` or use the provided one:

```yaml
services:
  postgres:
    image: postgres:15
    container_name: dovetail-postgres
    ports:
      - "5432:5432"
    environment:
      - POSTGRES_USER=postgres
      - POSTGRES_PASSWORD=postgres
      - POSTGRES_DB=dovetail
    volumes:
      - postgres-data:/var/lib/postgresql/data
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U postgres"]
      interval: 5s
      timeout: 3s
      retries: 5

  dovetail:
    build: .
    container_name: dovetail-server
    ports:
      - "3379:3379"
    command:
      - --port=3379
      - --postgres-dsn=postgres://postgres:postgres@postgres:5432/dovetail?sslmode=disable
      - --namespace=default
    depends_on:
      postgres:
        condition: service_healthy

volumes:
  postgres-data:
```

Start the services:

```bash
docker compose up -d
```

### 2. Verify Dovetail is Running

```bash
# Check health endpoint
curl http://localhost:3379/health

# Check version
curl http://localhost:3379/version
```

### 3. Use etcdctl

```bash
# Set endpoint
export ETCDCTL_ENDPOINTS=localhost:3379

# Write a key
etcdctl put /hello world

# Read the key
etcdctl get /hello

# Watch for changes (in a separate terminal)
etcdctl watch /hello

# Update the key (triggers watch event)
etcdctl put /hello "new value"
```

## Running with K3s

Dovetail can serve as the datastore for K3s (lightweight Kubernetes).

### 1. Start Dovetail

First, start Dovetail with the Docker Compose setup above, or run it directly:

```bash
./dovetail \
  --port=3379 \
  --namespace=k3s \
  --postgres-dsn="postgres://postgres:postgres@localhost:5432/dovetail?sslmode=disable"
```

### 2. Start K3s

Use Docker Compose to run K3s with Dovetail as the datastore:

```bash
docker compose -f docker-compose.dovetail.yml up -d
docker compose -f docker-compose.k3s.yml up -d
```

Or run K3s directly:

```bash
# On Linux
curl -sfL https://get.k3s.io | sh -s - server \
  --datastore-endpoint="http://localhost:3379"

# Or with Docker
docker run -d --name k3s \
  --privileged \
  -p 6443:6443 \
  rancher/k3s:v1.28.8-k3s1 server \
  --datastore-endpoint="http://host.docker.internal:3379"
```

### 3. Access the Cluster

```bash
# Copy kubeconfig
export KUBECONFIG=$(pwd)/kubeconfig/config

# Verify cluster
kubectl get nodes
kubectl get pods -A
```

## Running Directly

### Basic Usage

```bash
./dovetail \
  --namespace=my-cluster \
  --postgres-dsn="postgres://user:pass@localhost:5432/dovetail?sslmode=disable"
```

### With TLS

```bash
./dovetail \
  --namespace=my-cluster \
  --postgres-dsn="postgres://user:pass@localhost:5432/dovetail?sslmode=disable" \
  --cert-file=/path/to/server.crt \
  --key-file=/path/to/server.key \
  --trusted-ca-file=/path/to/ca.crt \
  --client-cert-auth
```

### With Custom Port

```bash
./dovetail \
  --port=2379 \
  --namespace=my-cluster \
  --postgres-dsn="postgres://user:pass@localhost:5432/dovetail?sslmode=disable"
```

## Basic Configuration

### Required Flags

| Flag | Description | Example |
|------|-------------|---------|
| `--namespace` | Cluster identity (required) | `--namespace=prod` |
| `--postgres-dsn` | PostgreSQL connection string | `--postgres-dsn="postgres://..."` |

### Optional Flags

| Flag | Default | Description |
|------|---------|-------------|
| `--port` | 3379 | Listen port |
| `--cache-dir` | `/tmp/dovetail` | Cache directory |
| `--cert-file` | | TLS certificate |
| `--key-file` | | TLS private key |
| `--trusted-ca-file` | | CA for client verification |
| `--client-cert-auth` | false | Require client certificates |

### PostgreSQL DSN Format

```
postgres://user:password@host:port/database?sslmode=disable
```

Common parameters:
- `sslmode`: `disable`, `require`, `verify-ca`, `verify-full`
- `connect_timeout`: Connection timeout in seconds
- `application_name`: Application name for PostgreSQL logs

## Using etcdctl

Dovetail is compatible with etcdctl:

```bash
# Install etcdctl (if not already installed)
# macOS
brew install etcd

# Linux
ETCD_VER=v3.5.0
curl -L https://github.com/etcd-io/etcd/releases/download/${ETCD_VER}/etcd-${ETCD_VER}-linux-amd64.tar.gz | tar xz
sudo mv etcd-${ETCD_VER}-linux-amd64/etcdctl /usr/local/bin/

# Set endpoint
export ETCDCTL_ENDPOINTS=localhost:3379

# Basic operations
etcdctl put /key value
etcdctl get /key
etcdctl del /key
etcdctl get --prefix /
etcdctl watch /key
```

## Using dovetail-ctl

Dovetail includes a management CLI:

```bash
# List namespaces
./dovetail-ctl --postgres-dsn="postgres://..." namespace list

# Create namespace
./dovetail-ctl --postgres-dsn="postgres://..." namespace create my-namespace

# Delete namespace
./dovetail-ctl --postgres-dsn="postgres://..." namespace delete my-namespace

# Compact old revisions
./dovetail-ctl --postgres-dsn="postgres://..." compact --revision=1000
```

## Verifying the Installation

### Health Check

```bash
curl http://localhost:3379/health
# Expected: OK
```

### Version Check

```bash
curl http://localhost:3379/version
# Expected: {"etcdserver":"3.5.0","etcdcluster":"3.5.0"}
```

### Basic Operations

```bash
# Write
etcdctl put /test/key "hello world"

# Read
etcdctl get /test/key
# /test/key
# hello world

# Watch (in separate terminal)
etcdctl watch /test/key

# Update (triggers watch)
etcdctl put /test/key "updated value"

# Delete
etcdctl del /test/key
```

## Troubleshooting

### Connection Refused

```
Error: dial tcp 127.0.0.1:3379: connect: connection refused
```

- Verify Dovetail is running: `docker ps` or `ps aux | grep dovetail`
- Check logs: `docker logs dovetail-server`
- Verify port is correct

### PostgreSQL Connection Error

```
Error: failed to connect to postgres
```

- Verify PostgreSQL is running: `pg_isready -h localhost -p 5432`
- Check DSN credentials
- Verify database exists
- Check network connectivity

### Permission Denied

```
Error: permission denied
```

- Check TLS configuration if using client certificates
- Verify file permissions on certificates

## Next Steps

- [Concepts](concepts.md) - Key concepts and terminology
- [Architecture Overview](architecture/overview.md) - How Dovetail works
- [Configuration Reference](operations/configuration.md) - All configuration options
- [Deployment Guide](operations/deployment.md) - Production deployment patterns
