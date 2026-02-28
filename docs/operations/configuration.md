# Configuration Reference

This document provides a complete reference for Dovetail configuration options.

Every CLI flag can also be set via a `DOVETAIL_*` environment variable. Precedence:
**explicit CLI flag > environment variable > compiled default**.

When running as a systemd service, all configuration is typically done through
`/etc/default/dovetail`. See [Deployment](deployment.md) for details.

## Command-Line Flags

### Required Flags

| Flag | Environment Variable | Description |
|------|---------------------|-------------|
| `--namespace` | `DOVETAIL_NAMESPACE` | Namespace identifier for this instance. Must contain only letters, numbers, and hyphens. |
| `--postgres-dsn` | `DOVETAIL_POSTGRES_DSN` | PostgreSQL connection string (visible in `ps` — use DSN file in production) |
| `--postgres-dsn-file` | `DOVETAIL_POSTGRES_DSN_FILE` | Path to file containing PostgreSQL connection string (recommended for production) |

> **Note:** Setting both a DSN string and a DSN file (by any combination of flags
> and environment variables) is a configuration error — the service will refuse to start.

### Network Flags

| Flag | Environment Variable | Default | Description |
|------|---------------------|---------|-------------|
| `--port` | `DOVETAIL_PORT` | `3379` | Port for gRPC/HTTP server |
| `--pprof-port` | `DOVETAIL_PPROF_PORT` | `6060` | Port for pprof server (localhost only). Set empty to disable. |

### Backend Flags

| Flag | Environment Variable | Default | Description |
|------|---------------------|---------|-------------|
| `--backend` | `DOVETAIL_BACKEND` | `postgres` | Backend type. Currently only `postgres` is supported. |

### TLS Flags

| Flag | Environment Variable | Default | Description |
|------|---------------------|---------|-------------|
| `--cert-file` | `DOVETAIL_CERT_FILE` | | Path to TLS certificate file |
| `--key-file` | `DOVETAIL_KEY_FILE` | | Path to TLS private key file |
| `--trusted-ca-file` | `DOVETAIL_TRUSTED_CA_FILE` | | Path to CA certificate for client verification |
| `--client-cert-auth` | `DOVETAIL_CLIENT_CERT_AUTH` | `false` | Enable client certificate authentication |

### Cache Flags

| Flag | Environment Variable | Default | Description |
|------|---------------------|---------|-------------|
| `--cache-dir` | `DOVETAIL_CACHE_DIR` | `/tmp/dovetail-cache` | Directory for disk cache storage |
| `--cache-memory-size` | `DOVETAIL_CACHE_MEMORY_SIZE` | `0` | Maximum memory for cache in bytes (0 = unlimited) |
| `--cache-segment-size` | `DOVETAIL_CACHE_SEGMENT_SIZE` | `67108864` | Cache segment size in bytes (64 MB) |

### Request Limit Flags

| Flag | Environment Variable | Default | Description |
|------|---------------------|---------|-------------|
| `--max-request-bytes` | `DOVETAIL_MAX_REQUEST_BYTES` | `1572864` | Maximum size of any request in bytes (1.5 MiB) |
| `--max-delete-range` | `DOVETAIL_MAX_DELETE_RANGE` | `100000` | Maximum keys to delete in a single DeleteRange (0 = unlimited) |

### Connection Pool Flags

| Flag | Environment Variable | Default | Description |
|------|---------------------|---------|-------------|
| `--write-pool-max-conns` | `DOVETAIL_WRITE_POOL_MAX_CONNS` | `30` | Maximum connections in write pool |
| `--write-pool-min-conns` | `DOVETAIL_WRITE_POOL_MIN_CONNS` | `10` | Minimum connections in write pool |
| `--read-pool-max-conns` | `DOVETAIL_READ_POOL_MAX_CONNS` | `30` | Maximum connections in read pool |
| `--read-pool-min-conns` | `DOVETAIL_READ_POOL_MIN_CONNS` | `10` | Minimum connections in read pool |

### Batching Flags

| Flag | Environment Variable | Default | Description |
|------|---------------------|---------|-------------|
| `--write-batch-size` | `DOVETAIL_WRITE_BATCH_SIZE` | `1000` | Maximum commands per write batch |
| `--write-batch-wait-ms` | `DOVETAIL_WRITE_BATCH_WAIT_MS` | `10` | Maximum wait time (ms) before flushing write batch |
| `--read-batch-size` | `DOVETAIL_READ_BATCH_SIZE` | `500` | Maximum queries per read batch |
| `--read-batch-wait-ms` | `DOVETAIL_READ_BATCH_WAIT_MS` | `5` | Maximum wait time (ms) before flushing read batch |

### Leader Election Flags

| Flag | Environment Variable | Default | Description |
|------|---------------------|---------|-------------|
| `--leader-heartbeat-interval` | `DOVETAIL_LEADER_HEARTBEAT_INTERVAL` | `1s` | Interval between leader heartbeats |
| `--leader-lease-timeout` | `DOVETAIL_LEADER_LEASE_TIMEOUT` | `5s` | Timeout before leader lease expires |
| `--grpc-address` | `DOVETAIL_GRPC_ADDRESS` | `:50051` | Address for gRPC server (leader coordination) |

### Logging Flags

| Flag | Environment Variable | Default | Description |
|------|---------------------|---------|-------------|
| `--json-logs` | `DOVETAIL_JSON_LOGS` | `false` | Output logs as JSON instead of human-readable format |

## Environment-Only Variables

These variables are read directly by internal packages and have no corresponding
CLI flags. They are documented in `/etc/default/dovetail`.

### Performance Tuning

| Variable | Default | Description |
|----------|---------|-------------|
| `DOVETAIL_WRITE_EXECUTORS` | `8` | Number of parallel write executors |
| `DOVETAIL_READ_WORKERS` | `4` | Number of read batch workers |
| `DOVETAIL_RANGE_MULTIPLEXER_WORKERS` | `4` | Workers for range query multiplexer |
| `DOVETAIL_PROGRESS_INTERVAL` | `5s` | Interval for watch progress notifications |

### PostgreSQL Tuning

| Variable | Default | Description |
|----------|---------|-------------|
| `DOVETAIL_SYNC_COMMIT` | _(unset — PostgreSQL default)_ | PostgreSQL `synchronous_commit` setting: `on`, `off`, or `local` |

### Logging

| Variable | Default | Description |
|----------|---------|-------------|
| `DOVETAIL_LOG_LEVEL` | `INFO` | Logging level (DEBUG, INFO, WARN, ERROR). Takes precedence over `LOG_LEVEL`. |
| `LOG_LEVEL` | `INFO` | Logging level (legacy; use `DOVETAIL_LOG_LEVEL` for new deployments) |

## PostgreSQL DSN Format

The PostgreSQL connection string follows the standard format:

```
postgres://[user[:password]@][host][:port][/dbname][?param=value&...]
```

### DSN Examples

```bash
# Basic connection
postgres://user:password@localhost:5432/dovetail

# With SSL disabled
postgres://user:password@localhost:5432/dovetail?sslmode=disable

# With SSL required
postgres://user:password@db.example.com:5432/dovetail?sslmode=require

# With SSL and certificate verification
postgres://user:password@db.example.com:5432/dovetail?sslmode=verify-full&sslrootcert=/path/to/ca.crt

# With connection pooling parameters
postgres://user:password@localhost:5432/dovetail?pool_max_conns=50&pool_min_conns=10
```

### DSN Parameters

| Parameter | Description |
|-----------|-------------|
| `sslmode` | SSL mode: `disable`, `require`, `verify-ca`, `verify-full` |
| `sslrootcert` | Path to CA certificate file |
| `sslcert` | Path to client certificate file |
| `sslkey` | Path to client private key file |
| `connect_timeout` | Connection timeout in seconds |
| `application_name` | Application name for PostgreSQL logs |
| `pool_max_conns` | Maximum connections in pool |
| `pool_min_conns` | Minimum connections in pool |

## TLS Configuration

### Server TLS Only

Enable TLS encryption for client connections:

```bash
dovetail \
  --namespace=default \
  --postgres-dsn="postgres://..." \
  --cert-file=/etc/dovetail/server.crt \
  --key-file=/etc/dovetail/server.key
```

Clients connect with:
```bash
etcdctl --endpoints=https://dovetail:3379 --cacert=/path/to/ca.crt get /key
```

### Mutual TLS (mTLS)

Require client certificates:

```bash
dovetail \
  --namespace=default \
  --postgres-dsn="postgres://..." \
  --cert-file=/etc/dovetail/server.crt \
  --key-file=/etc/dovetail/server.key \
  --trusted-ca-file=/etc/dovetail/ca.crt \
  --client-cert-auth
```

Clients connect with:
```bash
etcdctl \
  --endpoints=https://dovetail:3379 \
  --cacert=/path/to/ca.crt \
  --cert=/path/to/client.crt \
  --key=/path/to/client.key \
  get /key
```

## Cache Configuration

### Cache Directory

The cache directory stores the disk-backed L2 cache. Each namespace gets a subdirectory:

```
/var/lib/dovetail/cache/
├── namespace1/
│   ├── segment_0001.dat
│   ├── segment_0002.dat
│   └── ...
└── namespace2/
    ├── segment_0001.dat
    └── ...
```

### Cache Sizing

| Workload | Memory Size | Disk Size | Segment Size |
|----------|-------------|-----------|--------------|
| Small | 256 MB | 1 GB | 32 MB |
| Medium | 1 GB | 5 GB | 64 MB |
| Large | 4 GB | 20 GB | 128 MB |

### Cache Memory Limit

The `--cache-memory-size` flag limits memory usage for the cache index. Set to `0` for unlimited:

```bash
# Limit to 1GB
--cache-memory-size=1073741824

# Unlimited (default)
--cache-memory-size=0
```

## Performance Tuning

### Write Executors

Control parallelism for write operations:

```bash
# Serialize writes (debugging)
export DOVETAIL_WRITE_EXECUTORS=1

# High parallelism
export DOVETAIL_WRITE_EXECUTORS=8
```

### Read Workers

Control parallelism for read batching:

```bash
# Fewer workers (less memory)
export DOVETAIL_READ_WORKERS=2

# More workers (higher throughput)
export DOVETAIL_READ_WORKERS=8
```

## Example Configurations

### Development

```bash
dovetail \
  --port=3379 \
  --namespace=dev \
  --postgres-dsn="postgres://postgres:postgres@localhost:5432/dovetail?sslmode=disable" \
  --cache-dir=/tmp/dovetail-cache
```

### Production (Single Instance)

```bash
dovetail \
  --port=3379 \
  --namespace=prod \
  --postgres-dsn="postgres://dovetail:secret@db.internal:5432/dovetail?sslmode=require" \
  --cert-file=/etc/dovetail/server.crt \
  --key-file=/etc/dovetail/server.key \
  --cache-dir=/var/lib/dovetail/cache \
  --cache-memory-size=4294967296
```

### Production (With mTLS)

```bash
dovetail \
  --port=3379 \
  --namespace=prod \
  --postgres-dsn="postgres://dovetail:secret@db.internal:5432/dovetail?sslmode=verify-full&sslrootcert=/etc/dovetail/db-ca.crt" \
  --cert-file=/etc/dovetail/server.crt \
  --key-file=/etc/dovetail/server.key \
  --trusted-ca-file=/etc/dovetail/client-ca.crt \
  --client-cert-auth \
  --cache-dir=/var/lib/dovetail/cache \
  --cache-memory-size=4294967296
```

### K3s Datastore

```bash
dovetail \
  --port=3379 \
  --namespace=k3s-cluster \
  --postgres-dsn="postgres://dovetail:secret@localhost:5432/dovetail?sslmode=disable" \
  --cache-dir=/var/lib/dovetail/cache
```

## dovetail-ctl Configuration

The management CLI uses the same PostgreSQL DSN:

```bash
# Namespace operations
dovetail-ctl namespace list \
  --postgres-dsn="postgres://..."

# TLS certificate generation
dovetail-ctl tls ca --output-dir=/etc/dovetail/pki
dovetail-ctl tls server \
  --ca-cert=/etc/dovetail/pki/ca.crt \
  --ca-key=/etc/dovetail/pki/ca.key \
  --output-dir=/etc/dovetail/pki
```

## Runtime Configuration Changes

### Log Level

Change log level at runtime by sending a signal:

```bash
# Increase verbosity (to DEBUG)
kill -USR1 $(pidof dovetail)

# Decrease verbosity (to INFO)
kill -USR2 $(pidof dovetail)
```

### Profiling

Access pprof endpoints at the configured port:

```bash
# CPU profile
go tool pprof http://localhost:6060/debug/pprof/profile

# Heap profile
go tool pprof http://localhost:6060/debug/pprof/heap

# Goroutine dump
curl http://localhost:6060/debug/pprof/goroutine?debug=2
```

## Configuration Validation

### Namespace Validation

Namespace must:
- Not be empty
- Contain only letters (a-z, A-Z), numbers (0-9), and hyphens (-)

Invalid namespaces:
- `my_namespace` (underscore not allowed)
- `my.namespace` (dot not allowed)
- `` (empty)

### DSN Validation

The PostgreSQL DSN is validated at startup. Common errors:
- Missing host or database name
- Invalid SSL mode
- Certificate file not found

## Next Steps

- [PostgreSQL Requirements](postgresql.md) - Database configuration
- [Monitoring](monitoring.md) - Observability setup
- [Troubleshooting](troubleshooting.md) - Common issues
