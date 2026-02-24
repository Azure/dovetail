# Configuration Reference

This document provides a complete reference for Dovetail configuration options.

## Command-Line Flags

### Required Flags

| Flag | Description |
|------|-------------|
| `--namespace` | Namespace identifier for this instance. Must contain only letters, numbers, and hyphens. |
| `--postgres-dsn` | PostgreSQL connection string (required when using postgres backend) |

### Network Flags

| Flag | Default | Description |
|------|---------|-------------|
| `--port` | `3379` | Port for gRPC/HTTP server |
| `--pprof-port` | `6060` | Port for pprof server (localhost only). Set empty to disable. |

### Backend Flags

| Flag | Default | Description |
|------|---------|-------------|
| `--backend` | `postgres` | Backend type. Currently only `postgres` is supported. |
| `--postgres-dsn` | | PostgreSQL connection string |

### TLS Flags

| Flag | Default | Description |
|------|---------|-------------|
| `--cert-file` | | Path to TLS certificate file |
| `--key-file` | | Path to TLS private key file |
| `--trusted-ca-file` | | Path to CA certificate for client verification |
| `--client-cert-auth` | `false` | Enable client certificate authentication |

### Cache Flags

| Flag | Default | Description |
|------|---------|-------------|
| `--cache-dir` | `/tmp/dovetail-cache` | Directory for disk cache storage |
| `--cache-memory-size` | `0` | Maximum memory for cache in bytes (0 = unlimited) |
| `--cache-segment-size` | `67108864` | Cache segment size in bytes (64 MB) |

## Environment Variables

### Performance Tuning

| Variable | Default | Description |
|----------|---------|-------------|
| `DOVETAIL_WRITE_EXECUTORS` | `4` | Number of parallel write executors |
| `DOVETAIL_READ_WORKERS` | `4` | Number of read batch workers |
| `DOVETAIL_RANGE_MULTIPLEXER_WORKERS` | `0` | Workers for range query multiplexer (0 = disabled) |
| `DOVETAIL_PROGRESS_INTERVAL` | `5s` | Interval for watch progress notifications |

**Note:** For numeric environment variables, a value of `0` means "use default" or "disabled" depending on the variable. Explicitly setting a value overrides the default behavior.

### Logging

| Variable | Default | Description |
|----------|---------|-------------|
| `LOG_LEVEL` | `INFO` | Logging level (DEBUG, INFO, WARN, ERROR) |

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
