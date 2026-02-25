---
sidebar_position: 2
title: Configuration Reference
---

# Configuration Reference

This page lists all configuration options for Dovetail. You can configure Dovetail using command-line flags and environment variables.

## Command-Line Flags

### Required Flags

| Flag | Description |
|:---|:---|
| `--namespace` | Logical identifier for this instance. Only letters, numbers, and hyphens are allowed. |
| `--postgres-dsn` | PostgreSQL connection string. |

### Network Flags

| Flag | Default | Description |
|:---|:---|:---|
| `--port` | `3379` | Port for gRPC and HTTP server (multiplexed on the same port). |
| `--pprof-port` | `6060` | Port for pprof server (localhost only). Set to empty to disable. |

### Backend Flags

| Flag | Default | Description |
|:---|:---|:---|
| `--backend` | `postgres` | Backend type. Currently, only `postgres` is supported. |

### Cache Flags

| Flag | Default | Description |
|:---|:---|:---|
| `--cache-dir` | `/tmp/dovetail-cache` | Directory for disk-backed L2 cache storage. A subdirectory is created per namespace. |
| `--cache-memory-size` | `0` | Maximum memory for cache index in bytes. Use `0` for unlimited. |
| `--cache-segment-size` | `67108864` | Size of each cache segment file in bytes (default is 64 MB). |

### TLS Flags

Dovetail supports TLS for secure communication. For setup instructions and details, see the [TLS & Security](tls-security.md) guide.

| Flag | Default | Description |
|:---|:---|:---|
| `--cert-file` | | Path to the TLS certificate file. |
| `--key-file` | | Path to the TLS private key file. |
| `--trusted-ca-file` | | Path to the CA certificate for client verification. |
| `--client-cert-auth` | `false` | Enable client certificate authentication (mTLS). |

### Logging Flags

| Flag | Default | Description |
|:---|:---|:---|
| `--json-logs` | `false` | Output logs as JSON instead of human-readable format. |

## Environment Variables

### Performance Tuning

| Variable | Default | Description |
|:---|:---|:---|
| `DOVETAIL_WRITE_EXECUTORS` | `4` | Number of parallel write executors. |
| `DOVETAIL_READ_WORKERS` | `4` | Number of read batch workers. |
| `DOVETAIL_RANGE_MULTIPLEXER_WORKERS` | `0` | Workers for range query multiplexer. |
| `DOVETAIL_PROGRESS_INTERVAL` | `5s` | Interval for watch progress notifications. |

Setting a variable to `0` usually keeps the default or disables the feature. Explicitly setting a value overrides internal defaults.

### Logging

| Variable | Default | Description |
|:---|:---|:---|
| `LOG_LEVEL` | `INFO` | Logging level (DEBUG, INFO, WARN, ERROR). |

## PostgreSQL DSN Format

The connection string uses the standard PostgreSQL URI format.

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
postgres://user:password@db.internal:5432/dovetail?sslmode=require

# With certificate verification
postgres://user:password@db.internal:5432/dovetail?sslmode=verify-full&sslrootcert=/path/to/ca.crt

# With connection pooling parameters
postgres://user:password@localhost:5432/dovetail?pool_max_conns=50&pool_min_conns=10
```

### DSN Parameters

| Parameter | Description |
|:---|:---|
| `sslmode` | SSL mode: `disable`, `require`, `verify-ca`, `verify-full`. |
| `sslrootcert` | Path to CA certificate file. |
| `sslcert` | Path to client certificate file. |
| `sslkey` | Path to client private key file. |
| `connect_timeout` | Connection timeout in seconds. |
| `application_name` | Name shown in PostgreSQL logs. |
| `pool_max_conns` | Maximum connections in the pool. |
| `pool_min_conns` | Minimum connections in the pool. |

## Cache Configuration

### Cache Directory

Dovetail uses the cache directory for its disk-backed L2 cache. Each namespace has its own subdirectory.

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
|:---|:---|:---|:---|
| Small | 256 MB | 1 GB | 32 MB |
| Medium | 1 GB | 5 GB | 64 MB |
| Large | 4 GB | 20 GB | 128 MB |

### Cache Memory Limit

The `--cache-memory-size` flag limits the memory used by the cache index.

```bash
# Limit to 1 GB
--cache-memory-size=1073741824

# Unlimited (default)
--cache-memory-size=0
```

## Performance Tuning

### Write Executors

Control how many writes Dovetail processes in parallel.

```bash
# Serialize writes for debugging
export DOVETAIL_WRITE_EXECUTORS=1

# Use high parallelism for busy clusters
export DOVETAIL_WRITE_EXECUTORS=8
```

### Read Workers

Control the parallelism for batching read operations.

```bash
# Use fewer workers to save memory
export DOVETAIL_READ_WORKERS=2

# Use more workers for higher throughput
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
  --postgres-dsn="postgres://dovetail_prod:secret@db.internal:5432/dovetail?sslmode=require" \
  --cache-dir=/var/lib/dovetail/cache \
  --cache-memory-size=4294967296
```

### K3s Datastore

```bash
dovetail \
  --port=3379 \
  --namespace=k3s-cluster \
  --postgres-dsn="postgres://dovetail_k3s:secret@localhost:5432/dovetail?sslmode=disable" \
  --cache-dir=/var/lib/dovetail/cache
```

## Runtime Signals

Dovetail responds to Unix signals for runtime behavior changes.

| Signal | Effect |
|:---|:---|
| `SIGUSR1` | Toggle log level between INFO and DEBUG. |
| `SIGUSR2` | Trigger an immediate compaction at the current revision. |
| `SIGINT` | Graceful shutdown. |

```bash
# Toggle debug logging
kill -USR1 $(pidof dovetail)

# Trigger compaction
kill -USR2 $(pidof dovetail)
```

## Profiling

Access pprof endpoints at the port specified by `--pprof-port` (localhost only).

```bash
# Capture a CPU profile
go tool pprof http://localhost:6060/debug/pprof/profile

# Capture a heap profile
go tool pprof http://localhost:6060/debug/pprof/heap
```

## Configuration Validation

### Namespace Validation

Namespaces must follow these rules:
*   Cannot be empty.
*   Must only contain letters (a-z, A-Z), numbers (0-9), and hyphens (-).

**Invalid examples:** `my_namespace` (underscore), `my.namespace` (dot).

### DSN Validation

Dovetail validates the PostgreSQL DSN at startup. It checks for:
*   Correct host and database name.
*   Valid SSL mode.
*   Accessible certificate files if specified.
