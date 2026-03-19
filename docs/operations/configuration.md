# Configuration Reference

This document provides a complete reference for Dovetail configuration options.

Every CLI flag has a corresponding `DOVETAIL_*` environment variable. Precedence:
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
| `--pprof-address` | `DOVETAIL_PPROF_ADDRESS` | `localhost` | Address for pprof/admin server to bind to |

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

### Admin Dashboard Flags

| Flag | Environment Variable | Default | Description |
|------|---------------------|---------|-------------|
| `--admin-ui` | `DOVETAIL_ADMIN_UI` | `true` | Enable the embedded admin dashboard on the pprof port |
| `--admin-metrics-dir` | `DOVETAIL_ADMIN_METRICS_DIR` | `/tmp/dovetail-admin-metrics` | Directory for admin metrics storage |
| `--admin-metrics-max-disk` | `DOVETAIL_ADMIN_METRICS_MAX_DISK` | `67108864` | Maximum disk usage for admin metrics store in bytes (64 MB) |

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
| `--read-pool-max-conns` | `DOVETAIL_READ_POOL_MAX_CONNS` | `50` | Maximum connections in read pool |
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
| `--log-level` | `DOVETAIL_LOG_LEVEL` | `INFO` | Log level: DEBUG, INFO, WARN, ERROR |

### Worker Tuning Flags

| Flag | Environment Variable | Default | Description |
|------|---------------------|---------|-------------|
| `--write-executors` | `DOVETAIL_WRITE_EXECUTORS` | `4` | Number of parallel write executors |
| `--read-workers` | `DOVETAIL_READ_WORKERS` | `4` | Number of read batcher worker goroutines |
| `--range-mux-workers` | `DOVETAIL_RANGE_MULTIPLEXER_WORKERS` | `4` | Number of range query multiplexer workers |
| `--progress-interval` | `DOVETAIL_PROGRESS_INTERVAL` | `5s` | Interval for watch progress notifications |
| `--sync-commit` | `DOVETAIL_SYNC_COMMIT` | _(unset)_ | PostgreSQL `synchronous_commit` setting: `on`, `off`, or `local` |

### gRPC Server Tuning Flags

| Flag | Environment Variable | Default | Description |
|------|---------------------|---------|-------------|
| `--slow-operation-threshold` | `DOVETAIL_SLOW_OPERATION_THRESHOLD` | `250ms` | Threshold for logging slow gRPC operations |
| `--grpc-initial-window-size` | `DOVETAIL_GRPC_INITIAL_WINDOW_SIZE` | `65536` | Per-stream gRPC flow control window size in bytes (64 KB) |
| `--grpc-initial-conn-window-size` | `DOVETAIL_GRPC_INITIAL_CONN_WINDOW_SIZE` | `524288` | Per-connection gRPC flow control window size in bytes (512 KB) |
| `--grpc-stream-workers` | `DOVETAIL_GRPC_STREAM_WORKERS` | `64` | Number of goroutines for processing gRPC streams |
| `--grpc-keepalive-max-idle` | `DOVETAIL_GRPC_KEEPALIVE_MAX_IDLE` | `15m` | Max idle time before gRPC server sends GoAway |
| `--grpc-keepalive-max-age` | `DOVETAIL_GRPC_KEEPALIVE_MAX_AGE` | `30m` | Max connection age before forced close |
| `--grpc-keepalive-max-age-grace` | `DOVETAIL_GRPC_KEEPALIVE_MAX_AGE_GRACE` | `5m` | Grace period for in-flight RPCs after max age |
| `--grpc-keepalive-time` | `DOVETAIL_GRPC_KEEPALIVE_TIME` | `5s` | Interval between server keepalive pings |
| `--grpc-keepalive-timeout` | `DOVETAIL_GRPC_KEEPALIVE_TIMEOUT` | `1s` | Timeout waiting for keepalive ping ack |
| `--grpc-keepalive-enforcement-min-time` | `DOVETAIL_GRPC_KEEPALIVE_ENFORCEMENT_MIN_TIME` | `5s` | Minimum interval between client pings |

### Command Queue Tuning Flags

| Flag | Environment Variable | Default | Description |
|------|---------------------|---------|-------------|
| `--write-max-retries` | `DOVETAIL_WRITE_MAX_RETRIES` | `10` | Max retries for write conflicts |
| `--write-max-inflight-batches` | `DOVETAIL_WRITE_MAX_INFLIGHT_BATCHES` | `5` | Max concurrent in-flight batches per executor |
| `--write-batch-timeout` | `DOVETAIL_WRITE_BATCH_TIMEOUT` | `30s` | Context timeout for executing a single batch group |
| `--cache-channel-buffer-size` | `DOVETAIL_CACHE_CHANNEL_BUFFER_SIZE` | `10000` | Capacity of the async cache write channel |

### Watch System Tuning Flags

| Flag | Environment Variable | Default | Description |
|------|---------------------|---------|-------------|
| `--watcher-event-buffer-size` | `DOVETAIL_WATCHER_EVENT_BUFFER_SIZE` | `10240` | Capacity of each watcher's event channel |
| `--watcher-poll-interval` | `DOVETAIL_WATCHER_POLL_INTERVAL` | `100ms` | How often a watcher polls for new events |
| `--watcher-historical-timeout` | `DOVETAIL_WATCHER_HISTORICAL_TIMEOUT` | `5s` | Timeout for historical event snapshot acquisition |
| `--watcher-replay-delivery-timeout` | `DOVETAIL_WATCHER_REPLAY_DELIVERY_TIMEOUT` | `30s` | Per-event delivery timeout during historical replay |
| `--max-replay-concurrency` | `DOVETAIL_MAX_REPLAY_CONCURRENCY` | `10` | Max concurrent replay goroutines holding read-pool connections |
| `--max-live-poll-concurrency` | `DOVETAIL_MAX_LIVE_POLL_CONCURRENCY` | `10` | Max concurrent live-poll goroutines holding read-pool connections |
| `--watch-flush-interval` | `DOVETAIL_WATCH_FLUSH_INTERVAL` | `250ms` | How often watch responses flush accumulated events |
| `--max-watch-batch-size` | `DOVETAIL_MAX_WATCH_BATCH_SIZE` | `1000` | Maximum events per watch response message |

### Watch Registry Tuning Flags

| Flag | Environment Variable | Default | Description |
|------|---------------------|---------|-------------|
| `--registry-heartbeat-interval` | `DOVETAIL_REGISTRY_HEARTBEAT_INTERVAL` | `10s` | How often each instance heartbeats watch patterns |
| `--registry-cleanup-interval` | `DOVETAIL_REGISTRY_CLEANUP_INTERVAL` | `30s` | How often the registry scans for stale patterns |
| `--registry-ttl` | `DOVETAIL_REGISTRY_TTL` | `1h` | How long a pattern registration remains valid |

### Revision Sequencer Tuning Flags

| Flag | Environment Variable | Default | Description |
|------|---------------------|---------|-------------|
| `--sequence-bump-size` | `DOVETAIL_SEQUENCE_BUMP_SIZE` | `100000` | How much to increment the sequence when bumping |
| `--sequence-bump-threshold` | `DOVETAIL_SEQUENCE_BUMP_THRESHOLD` | `50000` | How close to upperBound before triggering a bump |
| `--watermark-sync-interval` | `DOVETAIL_WATERMARK_SYNC_INTERVAL` | `100ms` | How often the watermark is synced to the database |
| `--stuck-watermark-threshold` | `DOVETAIL_STUCK_WATERMARK_THRESHOLD` | `100` | Pending heap size above which we check for stuck watermark |
| `--stuck-watermark-timeout` | `DOVETAIL_STUCK_WATERMARK_TIMEOUT` | `5s` | How long the watermark must be stuck before recovery |

### Compaction Tuning Flags

| Flag | Environment Variable | Default | Description |
|------|---------------------|---------|-------------|
| `--compaction-interval` | `DOVETAIL_COMPACTION_INTERVAL` | `3s` | How often the background compaction worker runs |
| `--compaction-gap` | `DOVETAIL_COMPACTION_GAP` | `100000` | Revisions behind current at which compacted revision is auto-advanced |

### Lease Management Flags

| Flag | Environment Variable | Default | Description |
|------|---------------------|---------|-------------|
| `--max-lease-ttl` | `DOVETAIL_MAX_LEASE_TTL` | `9000000000` | Maximum lease TTL in seconds |
| `--max-expired-leases-per-cycle` | `DOVETAIL_MAX_EXPIRED_LEASES_PER_CYCLE` | `1000` | Max expired leases processed per expiry cycle |

### RPC Timeout Flags

| Flag | Environment Variable | Default | Description |
|------|---------------------|---------|-------------|
| `--put-timeout` | `DOVETAIL_PUT_TIMEOUT` | `10s` | Context timeout for Put RPC |
| `--txn-timeout` | `DOVETAIL_TXN_TIMEOUT` | `10s` | Context timeout for Txn RPC |

### Profiling & Logging Flags

| Flag | Environment Variable | Default | Description |
|------|---------------------|---------|-------------|
| `--profile-rate` | `DOVETAIL_PROFILE_RATE` | `100` | Sampling rate for block/mutex/CPU profiling |
| `--slow-request-log-rate` | `DOVETAIL_SLOW_REQUEST_LOG_RATE` | `100` | Log every Nth slow request to reduce log volume |

### Connection Pool Lifetime & Health Flags

| Flag | Environment Variable | Default | Description |
|------|---------------------|---------|-------------|
| `--pool-max-conn-lifetime` | `DOVETAIL_POOL_MAX_CONN_LIFETIME` | `30m` | Max lifetime of a connection before replacement |
| `--pool-max-conn-lifetime-jitter` | `DOVETAIL_POOL_MAX_CONN_LIFETIME_JITTER` | `5m` | Randomness added to conn lifetimes to prevent thundering herd |
| `--pool-max-conn-idle-time` | `DOVETAIL_POOL_MAX_CONN_IDLE_TIME` | `10m` | Max idle time before a connection is closed |
| `--pool-health-check-period` | `DOVETAIL_POOL_HEALTH_CHECK_PERIOD` | `30s` | Interval between health checks on idle connections |
| `--write-pool-statement-cache` | `DOVETAIL_WRITE_POOL_STATEMENT_CACHE` | `256` | Prepared statements cached per write connection |
| `--read-pool-statement-cache` | `DOVETAIL_READ_POOL_STATEMENT_CACHE` | `512` | Prepared statements cached per read connection |

### Range Multiplexer Tuning Flags

| Flag | Environment Variable | Default | Description |
|------|---------------------|---------|-------------|
| `--range-mux-batch-size` | `DOVETAIL_RANGE_MUX_BATCH_SIZE` | `500` | Max queries per range multiplexer batch before flush |
| `--range-mux-batch-wait` | `DOVETAIL_RANGE_MUX_BATCH_WAIT` | `2ms` | Max time to wait before flushing range multiplexer batch |
| `--range-mux-input-buffer` | `DOVETAIL_RANGE_MUX_INPUT_BUFFER` | `1000` | Input channel buffer size per range multiplexer worker |

### Key Lookup Batcher Tuning Flags

| Flag | Environment Variable | Default | Description |
|------|---------------------|---------|-------------|
| `--key-lookup-workers` | `DOVETAIL_KEY_LOOKUP_WORKERS` | `8` | Number of dedicated key lookup workers |
| `--key-lookup-batch-size` | `DOVETAIL_KEY_LOOKUP_BATCH_SIZE` | `500` | Max keys per key lookup batch before flush |
| `--key-lookup-batch-wait` | `DOVETAIL_KEY_LOOKUP_BATCH_WAIT` | `2ms` | Max time to wait before flushing key lookup batch |
| `--key-lookup-input-buffer` | `DOVETAIL_KEY_LOOKUP_INPUT_BUFFER` | `10000` | Input channel buffer size per key lookup worker |

### Sequencer Tuning Flags

| Flag | Environment Variable | Default | Description |
|------|---------------------|---------|-------------|
| `--sequencer-batch-size` | `DOVETAIL_SEQUENCER_BATCH_SIZE` | `1000` | Sequence IDs allocated per batch from PostgreSQL |

### Cache Tuning Flags

| Flag | Environment Variable | Default | Description |
|------|---------------------|---------|-------------|
| `--cache-max-disk-usage` | `DOVETAIL_CACHE_MAX_DISK_USAGE` | `10737418240` | Maximum disk space for on-disk cache in bytes (10 GB) |
| `--cache-shard-count` | `DOVETAIL_CACHE_SHARD_COUNT` | `128` | Number of shards in in-memory cache (must be power of 2) |

### Cache Toggle + Pebble Disk Cache Tuning Flags

| Flag | Environment Variable | Default | Description |
|------|---------------------|---------|-------------|
| `--cache-enabled` | `DOVETAIL_CACHE_ENABLED` | `true` | Enable event cache (both memory and disk layers). Set to `false` to disable caching entirely. |
| `--cache-disk-memtable-size` | `DOVETAIL_CACHE_DISK_MEMTABLE_SIZE` | `33554432` | Pebble memtable size in bytes (32 MB) |
| `--cache-disk-memtable-stop-writes-threshold` | `DOVETAIL_CACHE_DISK_MEMTABLE_STOP_WRITES_THRESHOLD` | `4` | Number of memtables before Pebble stalls writes (must be ≥ 2) |
| `--cache-disk-max-concurrent-compactions` | `DOVETAIL_CACHE_DISK_MAX_CONCURRENT_COMPACTIONS` | `2` | Maximum concurrent Pebble compaction operations |
| `--cache-disk-l0-compaction-threshold` | `DOVETAIL_CACHE_DISK_L0_COMPACTION_THRESHOLD` | `8` | L0 file count that triggers Pebble compaction |
| `--cache-disk-l0-stop-writes-threshold` | `DOVETAIL_CACHE_DISK_L0_STOP_WRITES_THRESHOLD` | `0` | L0 file count that triggers write stall (0 = auto: L0CompactionThreshold × 3) |
| `--cache-disk-cache-size` | `DOVETAIL_CACHE_DISK_CACHE_SIZE` | `268435456` | Pebble block cache size in bytes (256 MB) |

### Maintenance Tuning Flags

| Flag | Environment Variable | Default | Description |
|------|---------------------|---------|-------------|
| `--db-size-quota` | `DOVETAIL_DB_SIZE_QUOTA` | `8589934592` | Database size quota reported in Status RPC in bytes (8 GB) |
| `--snapshot-chunk-size` | `DOVETAIL_SNAPSHOT_CHUNK_SIZE` | `65536` | Size of each chunk when streaming snapshots in bytes (64 KB) |

### Compaction Tuning Flags

| Flag | Environment Variable | Default | Description |
|------|---------------------|---------|-------------|
| `--revision-block-size` | `DOVETAIL_REVISION_BLOCK_SIZE` | `10000` | Number of revisions per compaction block (minimum: 100) |
| `--compaction-batch-size` | `DOVETAIL_COMPACTION_BATCH_SIZE` | `1000` | Maximum rows deleted per compaction batch (minimum: 100) |

## Configuration Validation

### Cross-Field Validations

Dovetail validates flag combinations at startup and rejects invalid configurations
with clear error messages:

| Constraint | Rule |
|-----------|------|
| Sequence bump | `--sequence-bump-threshold` must be less than `--sequence-bump-size` |
| Watch registry | `--registry-ttl` must be greater than `--registry-heartbeat-interval` |
| Revision block size | `--revision-block-size` must be ≥ 100 |
| Compaction batch size | `--compaction-batch-size` must be ≥ 100 |
| Cache shards | `--cache-shard-count` must be a power of 2 |
| DSN exclusivity | `--postgres-dsn` and `--postgres-dsn-file` are mutually exclusive |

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

The cache directory stores the Pebble-backed disk cache. Each namespace gets a subdirectory:

```
/var/lib/dovetail/cache/
├── namespace1/
│   └── (Pebble LSM data files)
└── namespace2/
    └── (Pebble LSM data files)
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
dovetail --write-executors=1 ...

# High parallelism
dovetail --write-executors=8 ...
```

### Read Workers

Control parallelism for read batching:

```bash
# Fewer workers (less memory)
dovetail --read-workers=2 ...

# More workers (higher throughput)
dovetail --read-workers=8 ...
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

## Next Steps

- [PostgreSQL Requirements](postgresql.md) - Database configuration
- [Monitoring](monitoring.md) - Observability setup
- [Troubleshooting](troubleshooting.md) - Common issues
