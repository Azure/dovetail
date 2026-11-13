---
sidebar_position: 2
title: Configuration Reference
---

# Configuration Reference

Every CLI flag has a corresponding `DOVETAIL_*` environment variable. Precedence:
**explicit CLI flag > environment variable > compiled default**.

When running as a systemd service, configure via `/etc/default/dovetail`.
See [Deployment](deployment.md) for details.

## Command-Line Flags

### Required Flags

| Flag | Environment Variable | Description |
|:---|:---|:---|
| `--postgres-dsn` | `DOVETAIL_POSTGRES_DSN` | PostgreSQL connection string (visible in `ps` — use DSN file in production). |
| `--postgres-dsn-file` | `DOVETAIL_POSTGRES_DSN_FILE` | Path to file containing PostgreSQL connection string (recommended for production). |

> Setting both a DSN string and a DSN file is a configuration error — the service will refuse to start.

### Network Flags

| Flag | Environment Variable | Default | Description |
|:---|:---|:---|:---|
| `--port` | `DOVETAIL_PORT` | `3379` | Port for gRPC/HTTP server. |
| `--pprof-port` | `DOVETAIL_PPROF_PORT` | `6060` | Port for pprof server (localhost only). Set empty to disable. |
| `--pprof-address` | `DOVETAIL_PPROF_ADDRESS` | `localhost` | Address for pprof/admin server to bind to. |

### Backend Flags

| Flag | Environment Variable | Default | Description |
|:---|:---|:---|:---|
| `--backend` | `DOVETAIL_BACKEND` | `postgres` | Backend type. Currently only `postgres` is supported. |

### TLS Flags

For setup instructions, see the [TLS & Security](tls-security.md) guide.

| Flag | Environment Variable | Default | Description |
|:---|:---|:---|:---|
| `--cert-file` | `DOVETAIL_CERT_FILE` | | Path to TLS certificate file. |
| `--key-file` | `DOVETAIL_KEY_FILE` | | Path to TLS private key file. |
| `--trusted-ca-file` | `DOVETAIL_TRUSTED_CA_FILE` | | Path to CA certificate for client verification. |
| `--trusted-ca-key` | `DOVETAIL_TRUSTED_CA_KEY` | | Path to the trusted CA private key (PEM, PKCS8) used to issue intra-cluster peer certificates. |
| `--client-cert-auth` | `DOVETAIL_CLIENT_CERT_AUTH` | `false` | Enable client certificate authentication. |
| `--client-cert-expected-uri-san` | `DOVETAIL_CLIENT_CERT_EXPECTED_URI_SAN` | | Require this exact URI SAN in verified client certificates. Requires `--client-cert-auth`. |

### Admin Dashboard Flags

| Flag | Environment Variable | Default | Description |
|:---|:---|:---|:---|
| `--admin-ui` | `DOVETAIL_ADMIN_UI` | `true` | Enable the embedded admin dashboard on the pprof port. |
| `--admin-metrics-dir` | `DOVETAIL_ADMIN_METRICS_DIR` | `/tmp/dovetail-admin-metrics` | Directory for admin metrics storage. |
| `--admin-metrics-max-disk` | `DOVETAIL_ADMIN_METRICS_MAX_DISK` | `67108864` | Maximum disk for admin metrics store in bytes (64 MB). |

### Request Limit Flags

| Flag | Environment Variable | Default | Description |
|:---|:---|:---|:---|
| `--max-request-bytes` | `DOVETAIL_MAX_REQUEST_BYTES` | `1572864` | Maximum size of any request in bytes (1.5 MiB). |
| `--max-delete-range` | `DOVETAIL_MAX_DELETE_RANGE` | `100000` | Maximum keys to delete in a single DeleteRange (0 = unlimited). |
| `--max-restore-bytes` | `DOVETAIL_MAX_RESTORE_BYTES` | `107374182400` | Maximum total upload size in bytes for a single Restore RPC (100 GiB; 0 = unlimited). |

### Connection Pool Flags

| Flag | Environment Variable | Default | Description |
|:---|:---|:---|:---|
| `--postgres-max-connections` | `DOVETAIL_POSTGRES_MAX_CONNECTIONS` | `0` | Total usable PostgreSQL connections for this Dovetail instance. `0` detects the server limit; detection failure uses compiled defaults. |
| `--write-pool-max-conns` | `DOVETAIL_WRITE_POOL_MAX_CONNS` | auto (`100` with fallback budget) | Maximum connections in write pool. |
| `--write-pool-min-conns` | `DOVETAIL_WRITE_POOL_MIN_CONNS` | auto (up to `10`) | Minimum connections in write pool. |
| `--read-pool-max-conns` | `DOVETAIL_READ_POOL_MAX_CONNS` | auto (`149` with fallback budget) | Read-side connection envelope before the watch pool is carved out. |
| `--read-pool-min-conns` | `DOVETAIL_READ_POOL_MIN_CONNS` | auto (up to `10`) | Minimum connections in the shared read pool. |
| `--read-pool-shards` | `DOVETAIL_READ_POOL_SHARDS` | `0` (auto) | Independent pools the read pool's max and min connections are split across evenly, so request-path reads do not contend on one pool lock. Auto uses about one shard per 32 connections, keeping at least 8 connections per shard (1 shard below 48 connections). An explicit value is capped at the read pool's max connections. Diagnostics use the first shard. The connection budget is unchanged. |
| `--lease-pool-max-conns` | `DOVETAIL_LEASE_POOL_MAX_CONNS` | auto (`127` with fallback budget) | Maximum connections in dedicated lease pool (0 = use write pool). |
| `--lease-pool-min-conns` | `DOVETAIL_LEASE_POOL_MIN_CONNS` | auto (up to `5`) | Minimum connections kept warm in lease pool. |
| `--pool-acquire-timeout` | `DOVETAIL_POOL_ACQUIRE_TIMEOUT` | `30s` | Max time to wait for a pool connection when caller has no deadline. |

:::tip Automatic connection-pool sizing
Set one per-instance budget and let Dovetail size the write, read, watch, and lease pools:

```
dovetail --postgres-max-connections=90
```

This value is the capacity available to **one Dovetail instance**, not necessarily PostgreSQL's raw `max_connections`. Reserve slots for administrators, other applications, and other Dovetail instances before choosing it. A positive value bypasses detection. With zero, Dovetail detects `max_connections`, subtracts PostgreSQL's reserved connection classes, and falls back to the compiled 378-connection profile if detection fails.

Pool defaults are calculated first. Explicit pool flags or environment variables then replace individual calculated values without rebalancing the others:

```
dovetail --postgres-max-connections=120 --lease-pool-max-conns=20
```

Two connections are reserved inside the total for revision control (minimum warm connections: zero). If write + read envelope + lease + control maxima exceed 120, startup fails with a breakdown. A lower override leaves capacity unused. The dedicated watch pool is carved from the read envelope, so it is not counted a second time. See [revision fencing](../operations/revision-fencing.md) for required offline initialization.

Keep `--write-pool-max-conns` near `--write-executors × --write-max-inflight-batches` when the database budget permits it. Dovetail logs a warning when the resolved write pool is smaller.
:::

### Batching Flags

| Flag | Environment Variable | Default | Description |
|:---|:---|:---|:---|
| `--write-batch-size` | `DOVETAIL_WRITE_BATCH_SIZE` | `1000` | Maximum commands per write batch. |
| `--write-batch-wait-ms` | `DOVETAIL_WRITE_BATCH_WAIT_MS` | `10` | Safety timeout in default mode; accumulation window in timer mode. |
| `--write-flush-mode-timer` | `DOVETAIL_WRITE_FLUSH_MODE_TIMER` | `false` | Opt in to intentional write accumulation until the batch wait expires. |
| `--read-batch-size` | `DOVETAIL_READ_BATCH_SIZE` | `500` | Maximum queries per read batch. |
| `--read-batch-wait-ms` | `DOVETAIL_READ_BATCH_WAIT_MS` | `5` | Max wait time (ms) before flushing read batch. |

### Leader Election Flags

| Flag | Environment Variable | Default | Description |
|:---|:---|:---|:---|
| `--leader-heartbeat-interval` | `DOVETAIL_LEADER_HEARTBEAT_INTERVAL` | `5s` | Interval between leader heartbeats. |
| `--leader-lease-timeout` | `DOVETAIL_LEADER_LEASE_TIMEOUT` | `15s` | Timeout before leader lease expires. |
| `--grpc-address` | `DOVETAIL_GRPC_ADDRESS` | `127.0.0.1:50051` | Address for the internal revision-service gRPC listener. Defaults to loopback; override with a routable host:port for multi-instance deployments. Requires mTLS when `--client-cert-auth` is enabled. |

### Logging Flags

| Flag | Environment Variable | Default | Description |
|:---|:---|:---|:---|
| `--json-logs` | `DOVETAIL_JSON_LOGS` | `false` | Output logs as JSON. |
| `--log-level` | `DOVETAIL_LOG_LEVEL` | `INFO` | Log level: DEBUG, INFO, WARN, ERROR. |

### Worker Tuning Flags

| Flag | Environment Variable | Default | Description |
|:---|:---|:---|:---|
| `--write-executors` | `DOVETAIL_WRITE_EXECUTORS` | `8` | Number of parallel write executors. |
| `--read-workers` | `DOVETAIL_READ_WORKERS` | `4` | Number of read batcher worker goroutines. |
| `--range-mux-workers` | `DOVETAIL_RANGE_MULTIPLEXER_WORKERS` | `0` | Number of range query multiplexer workers (0 = auto-size from read pool). |
| `--progress-interval` | `DOVETAIL_PROGRESS_INTERVAL` | `5s` | Interval for watch progress notifications. |
| `--sync-commit` | `DOVETAIL_SYNC_COMMIT` | _(unset)_ | PostgreSQL `synchronous_commit` setting: `on`, `off`, or `local`. |

### gRPC Server Tuning Flags

| Flag | Environment Variable | Default | Description |
|:---|:---|:---|:---|
| `--slow-operation-threshold` | `DOVETAIL_SLOW_OPERATION_THRESHOLD` | `250ms` | Threshold for logging slow gRPC operations. |
| `--grpc-initial-window-size` | `DOVETAIL_GRPC_INITIAL_WINDOW_SIZE` | `65536` | Per-stream flow control window in bytes (64 KB). |
| `--grpc-initial-conn-window-size` | `DOVETAIL_GRPC_INITIAL_CONN_WINDOW_SIZE` | `524288` | Per-connection flow control window in bytes (512 KB). |
| `--grpc-stream-workers` | `DOVETAIL_GRPC_STREAM_WORKERS` | `0` | Goroutines for processing gRPC streams (0 = auto: `runtime.NumCPU`). |
| `--grpc-max-concurrent-streams` | `DOVETAIL_GRPC_MAX_CONCURRENT_STREAMS` | `256` | Max concurrent gRPC streams per connection (0 = unlimited). |
| `--grpc-keepalive-time` | `DOVETAIL_GRPC_KEEPALIVE_TIME` | `30s` | Interval between server keepalive pings. |
| `--grpc-keepalive-timeout` | `DOVETAIL_GRPC_KEEPALIVE_TIMEOUT` | `5s` | Timeout waiting for keepalive ping ack. |
| `--grpc-keepalive-enforcement-min-time` | `DOVETAIL_GRPC_KEEPALIVE_ENFORCEMENT_MIN_TIME` | `5s` | Minimum interval between client pings. |
| `--grpc-max-connection-age` | `DOVETAIL_GRPC_MAX_CONNECTION_AGE` | `1h` | Max age of a gRPC connection before graceful close (0 = disabled). |
| `--grpc-max-connection-age-grace` | `DOVETAIL_GRPC_MAX_CONNECTION_AGE_GRACE` | `5m` | Grace period after `--grpc-max-connection-age` before forceful close. |

### Command Queue Tuning Flags

| Flag | Environment Variable | Default | Description |
|:---|:---|:---|:---|
| `--write-max-retries` | `DOVETAIL_WRITE_MAX_RETRIES` | `10` | Max retries for write conflicts. |
| `--write-max-inflight-batches` | `DOVETAIL_WRITE_MAX_INFLIGHT_BATCHES` | `10` | Max concurrent in-flight batches per executor. A batch frees its slot once it commits, before its revisions are visible; up to four times this many committed batches per executor may wait for visibility. |
| `--write-batch-timeout` | `DOVETAIL_WRITE_BATCH_TIMEOUT` | `30s` | Context timeout for executing a single batch group. |

`--write-commit-skew-window` (`DOVETAIL_WRITE_COMMIT_SKEW_WINDOW`), `--write-commit-skew-max-wait` (`DOVETAIL_WRITE_COMMIT_SKEW_MAX_WAIT`) and `--stuck-watermark-threshold` (`DOVETAIL_STUCK_WATERMARK_THRESHOLD`) are deprecated: the fenced write path never read them. They are still accepted, with any value, so existing configurations start, but they are hidden from `--help` and ignored.

### Watch System Tuning Flags

| Flag | Environment Variable | Default | Description |
|:---|:---|:---|:---|
| `--watcher-event-buffer-size` | `DOVETAIL_WATCHER_EVENT_BUFFER_SIZE` | `512` | Capacity of each watcher's event channel (~80 B/slot, ~40 KB/watcher at 512). Higher values absorb larger bursts on hot prefixes at the cost of more per-watcher memory. |
| `--watcher-poll-interval` | `DOVETAIL_WATCHER_POLL_INTERVAL` | `100ms` | How often a watcher polls for new events. |
| `--watcher-historical-timeout` | `DOVETAIL_WATCHER_HISTORICAL_TIMEOUT` | `5s` | Timeout for historical event snapshot acquisition. |
| `--watcher-replay-delivery-timeout` | `DOVETAIL_WATCHER_REPLAY_DELIVERY_TIMEOUT` | `30s` | Per-event delivery timeout during historical replay. |
| `--range-max-inflight` | `DOVETAIL_RANGE_MAX_INFLIGHT` | `-1` | Max concurrent range responses being materialized. `-1` auto-sizes conservatively from the read pool (max 8); `0` is unbounded. Waiting requests remain cancellable. |
| `--range-count-max-inflight` | `DOVETAIL_RANGE_COUNT_MAX_INFLIGHT` | `-1` | Max concurrent count-only ranges. `-1` auto-sizes from the read pool (max 16); `0` is unbounded. |
| `--max-range-response-bytes` | `DOVETAIL_MAX_RANGE_RESPONSE_BYTES` | `0` | Maximum protobuf-serialized size of a unary Range response. `0` disables the limit; oversized responses fail with `ResourceExhausted` and are never truncated. |
| `--latest-direct-range-max-inflight` | `DOVETAIL_LATEST_DIRECT_RANGE_MAX_INFLIGHT` | `0` | Max latest direct PostgreSQL Range responses admitted across query, direct chunk encoding, and gRPC codec handoff. Responses at or below gRPC's 1 KiB pooling threshold use a bounded typed fallback. `0` disables direct encoding. When enabled, it must be at least `--range-max-inflight`. |
| `--latest-direct-range-encoded-budget-bytes` | `DOVETAIL_LATEST_DIRECT_RANGE_ENCODED_BUDGET_BYTES` | `0` | Capacity budget for directly encoded Range chunks retained until gRPC releases every final buffer reference. Each request reserves its 4 KiB first chunk before querying PostgreSQL, then each 1 MiB chunk as its response grows, so concurrent responses are limited by the bytes they encode, not by the response maximum. A response that outgrows the free budget is discarded and read again holding the worst case (the response maximum, rounded to the same chunks), so the budget must be at least that rounded maximum; `range_encoding_budget_retries` on the admin read-pipeline snapshot counts these retries. Requires a finite `--max-range-response-bytes`; framing, allocator overhead, typed small responses, and GC-delayed objects are excluded. Direct responses use identity compression and expose an internal payload wrapper to gRPC stats handlers. Enable gRPC binary logging only with direct encoding disabled. |
| `--canonical-prefix-shadow` | `DOVETAIL_CANONICAL_PREFIX_SHADOW` | `false` | Build a non-serving in-memory canonical-prefix count shadow from authoritative local mutation commits and periodically SQL-audit it. It never changes Range responses and is exact only under the documented single-instance writer assumption. |
| `--canonical-prefix-shadow-page-size` | `DOVETAIL_CANONICAL_PREFIX_SHADOW_PAGE_SIZE` | `10000` | Deprecated compatibility setting; mutation-fed shadows perform no event replay and ignore this value. |
| `--canonical-prefix-shadow-verify-interval` | `DOVETAIL_CANONICAL_PREFIX_SHADOW_VERIFY_INTERVAL` | `30s` | Authoritative current-state SQL audit cadence for the canonical-prefix shadow. |
| `--max-replay-concurrency` | `DOVETAIL_MAX_REPLAY_CONCURRENCY` | `0` | Max concurrent replay goroutines holding read-pool connections (0 = auto-size from read pool). |
| `--watch-pool-max-conns` | `DOVETAIL_WATCH_POOL_MAX_CONNS` | `0` | Max connections in dedicated watch pool (0 = auto-size from read pool). |
| `--watch-flush-interval` | `DOVETAIL_WATCH_FLUSH_INTERVAL` | `250ms` | How often watch responses flush accumulated events. |
| `--max-watch-batch-size` | `DOVETAIL_MAX_WATCH_BATCH_SIZE` | `1000` | Maximum events per watch response message. |
| `--watch-index-scan-limit` | `DOVETAIL_WATCH_INDEX_SCAN_LIMIT` | `0` | Max events per live watch tailer page and historical replay page (0 = default 5000). |

Live watch events are always delivered by tailing `kv_events`. The flags of the removed watch-index polling path, `--watch-index-polling` (`DOVETAIL_WATCH_INDEX_POLLING`) and `--watch-sync-timeout` (`DOVETAIL_WATCH_SYNC_TIMEOUT`), are deprecated: they are still accepted, with any value, so existing configurations start, but they are hidden from `--help` and ignored.

### Compaction Acknowledgement Tuning Flags

Every instance heartbeats a row in `watch_registry_ack`, whether or not it serves watches, and records the compacted revision it has applied there. A compaction does not return until every live peer (an instance whose heartbeat is younger than `--registry-ttl`) has acknowledged it.

| Flag | Environment Variable | Default | Description |
|:---|:---|:---|:---|
| `--registry-heartbeat-interval` | `DOVETAIL_REGISTRY_HEARTBEAT_INTERVAL` | `10s` | How often each instance refreshes its liveness heartbeat. |
| `--registry-cleanup-interval` | `DOVETAIL_REGISTRY_CLEANUP_INTERVAL` | `30s` | How often acknowledgement rows of instances that stopped heartbeating are removed. |
| `--registry-ttl` | `DOVETAIL_REGISTRY_TTL` | `1h` | How long an instance counts as a live peer after its last heartbeat. |

### Revision Sequencer Tuning Flags

| Flag | Environment Variable | Default | Description |
|:---|:---|:---|:---|
| `--sequence-bump-size` | `DOVETAIL_SEQUENCE_BUMP_SIZE` | `100000` | Increment size when bumping the sequence. |
| `--sequence-bump-threshold` | `DOVETAIL_SEQUENCE_BUMP_THRESHOLD` | `50000` | How close to upperBound before triggering a bump. |
| `--watermark-sync-interval` | `DOVETAIL_WATERMARK_SYNC_INTERVAL` | `20ms` | Durable revision discovery poll interval. |
| `--stuck-watermark-timeout` | `DOVETAIL_STUCK_WATERMARK_TIMEOUT` | `5s` | How long the watermark must be stuck before recovery. |

### Compaction Tuning Flags

| Flag | Environment Variable | Default | Description |
|:---|:---|:---|:---|
| `--compaction-interval` | `DOVETAIL_COMPACTION_INTERVAL` | `3s` | How often the background compaction worker runs. |
| `--compaction-gap` | `DOVETAIL_COMPACTION_GAP` | `100000` | Revisions behind current at which compacted revision is auto-advanced. |
| `--revision-block-size` | `DOVETAIL_REVISION_BLOCK_SIZE` | `10000` | Number of revisions per compaction block (minimum: 100). |
| `--compaction-batch-size` | `DOVETAIL_COMPACTION_BATCH_SIZE` | `10000` | Maximum rows deleted per compaction batch (minimum: 100). |
| `--compaction-statement-timeout` | `DOVETAIL_COMPACTION_STATEMENT_TIMEOUT` | `60s` | Bounds a single compaction DELETE statement to prevent long lock holds; `0` disables. |
| `--compaction-lock-timeout` | `DOVETAIL_COMPACTION_LOCK_TIMEOUT` | `5s` | Max time a compaction statement waits for a lock before aborting, preventing long lock holds; `0` disables. |

### PostgreSQL Notification Mode

Controls how Dovetail propagates cross-instance wake-up signals (leader changes, watermark advances, watch pattern changes, compaction advances) over the Postgres backend. See [PostgreSQL > Optional Features and Fallbacks](postgresql.md#optional-features-and-fallbacks).

| Flag | Environment Variable | Default | Description |
|:---|:---|:---|:---|
| `--notify-mode` | `DOVETAIL_NOTIFY_MODE` | `auto` | Transport selection: `auto` (probe at startup), `notify` (force `LISTEN`/`NOTIFY`), or `poll` (force polling, recommended on CockroachDB / YugabyteDB). |
| `--notify-probe-timeout` | `DOVETAIL_NOTIFY_PROBE_TIMEOUT` | `500ms` | Timeout for the startup `LISTEN`/`NOTIFY` probe used by `--notify-mode=auto`. |
| `--notify-poll-leader-interval` | `DOVETAIL_NOTIFY_POLL_LEADER_INTERVAL` | `1s` | Poll cadence for leader changes when notify mode is poll. |
| `--notify-poll-watermark-interval` | `DOVETAIL_NOTIFY_POLL_WATERMARK_INTERVAL` | `250ms` | Poll cadence for watermark advances when notify mode is poll. |
| `--notify-poll-pattern-interval` | `DOVETAIL_NOTIFY_POLL_PATTERN_INTERVAL` | `1s` | Poll cadence for watch-pattern changes when notify mode is poll. |
| `--notify-poll-ack-interval` | `DOVETAIL_NOTIFY_POLL_ACK_INTERVAL` | `500ms` | Poll cadence for peer compaction acknowledgements when notify mode is poll. |
| `--notify-poll-compaction-interval` | `DOVETAIL_NOTIFY_POLL_COMPACTION_INTERVAL` | `2s` | Poll cadence for compaction advances when notify mode is poll. |

### Lease Management Flags

| Flag | Environment Variable | Default | Description |
|:---|:---|:---|:---|
| `--max-lease-ttl` | `DOVETAIL_MAX_LEASE_TTL` | `9000000000` | Maximum lease TTL in seconds. |
| `--max-expired-leases-per-cycle` | `DOVETAIL_MAX_EXPIRED_LEASES_PER_CYCLE` | `200` | Max expired leases processed per expiry cycle. |

### RPC Timeout Flags

| Flag | Environment Variable | Default | Description |
|:---|:---|:---|:---|
| `--put-timeout` | `DOVETAIL_PUT_TIMEOUT` | `10s` | Context timeout for Put RPC. |
| `--txn-timeout` | `DOVETAIL_TXN_TIMEOUT` | `10s` | Context timeout for Txn RPC. |
| `--range-request-timeout` | `DOVETAIL_RANGE_REQUEST_TIMEOUT` | `30s` | Fallback timeout for unary Range RPCs without a client deadline. `0` resolves to the compiled `30s` default; negatives are rejected. |
| `--range-request-max-timeout` | `DOVETAIL_RANGE_REQUEST_MAX_TIMEOUT` | `0` | Optional maximum duration for unary Range RPCs, including client deadlines. `0` disables the maximum; negatives are rejected. |

The Range policy applies only to `/etcdserverpb.KV/Range` on both public and
internal listeners, before leader forwarding and Range encoding. A supplied
client deadline is preserved, even when longer than the fallback. A positive
maximum clamps either the fallback or client deadline but never extends it.
The same request context governs admission waits, forwarding, backend queries,
and cancellation-aware in-handler encoding. Cancellation is cooperative rather
than preemption of CPU-only work. Database rollback/release uses a separate
bounded cleanup allowance (up to five seconds per transaction), so handler and
resource cleanup can finish after the request deadline. It does not impose a separate transport-send
timeout, change successful handler results, or apply to Txn operations containing
Range or to streams such as Watch.

Deadline failures return gRPC `DeadlineExceeded`; cancellation returns `Canceled`.
See [Statement Timeout](postgresql.md#statement-timeout) for the PostgreSQL SQL
backstop and compatibility limitations.

### Profiling & Logging Flags

| Flag | Environment Variable | Default | Description |
|:---|:---|:---|:---|
| `--block-profile-rate` | `DOVETAIL_BLOCK_PROFILE_RATE` | `0` | Nanosecond threshold for block profiling; events shorter than this are not recorded. `0` disables it. Enable it (for example `1000000`, 1ms) only while debugging: under heavy write load it costs a few percent of CPU. |
| `--mutex-profile-fraction` | `DOVETAIL_MUTEX_PROFILE_FRACTION` | `0` | 1-in-N sampling rate for mutex contention profiling. `0` disables it. Enable it (for example `100`) only while debugging: under heavy write load it costs a few percent of CPU. |
| `--slow-request-log-rate` | `DOVETAIL_SLOW_REQUEST_LOG_RATE` | `100` | Log every Nth slow request to reduce log volume. |

### Runtime Tuning Flags

| Flag | Environment Variable | Default | Description |
|:---|:---|:---|:---|
| `--gc-percent` | `DOVETAIL_GC_PERCENT` | `800` | Target GC percentage (`GOGC`). Higher values reduce GC frequency at the cost of more memory; `--mem-limit` bounds the heap. Go's own default is `100`. Precedence: `--gc-percent` / `DOVETAIL_GC_PERCENT` > the native `GOGC` env var > the `800` default. `GOGC=off` disables GC. |
| `--mem-limit` | `DOVETAIL_MEM_LIMIT` | `-1` (auto) | Soft memory limit in bytes (`GOMEMLIMIT`). `-1` = auto-derive a tiered fraction of `min(host RAM, cgroup limit)` — 70% ≤ 8 GiB, 75% ≤ 32 GiB, 80% above — floored at 6 GiB and **capped at 64 GiB**; `0` = disabled; `>0` = explicit bytes. Precedence: `--mem-limit` / `DOVETAIL_MEM_LIMIT` > the native `GOMEMLIMIT` env var (accepts `1GiB`, `512MiB`, `off`, or plain bytes) > auto-derivation. Set explicitly to ~80–90% of the container memory limit if you want to override auto-sizing, and set it explicitly when Dovetail shares its host with PostgreSQL: auto-sizing does not account for PostgreSQL's memory. |

:::tip `--gc-percent` and `--mem-limit` under heavy write load
At tens of thousands of concurrent writers, garbage collection becomes the largest limit on write
throughput: tracing the stacks of hundreds of thousands of request goroutines and mark assists in
the write path take most of the CPU the server spends. The `800` default trades memory for
throughput, and `--mem-limit` (auto-derived by default) keeps the heap bounded by forcing collection
as it approaches the limit. A low limit overrides a high `--gc-percent`: with an 8 GiB limit,
`--gc-percent` values from `400` to `3200` all gave the same write throughput.

Measured on a 48-core Dovetail host at 131,072 clients (CAS writes, PostgreSQL 18 with a synchronous
standby, 64 GiB limit): `--gc-percent` `400` gave 353k ops/s at about 12 GiB of Dovetail memory, `800`
gave 383k at about 25 GiB, and `1600` gave 387k at about 48 GiB. With an 8 GiB limit it gave 306k.

Earlier, on a 64-core Dovetail host (CAS writes, PostgreSQL 18 with a synchronous standby):

| `--gc-percent` | Writes at 32,768 clients | Writes at 262,144 clients | Dovetail memory at 262,144 clients |
|:---|:---|:---|:---|
| `100` (default) | 184k ops/s | 142k ops/s | about 7 GiB |
| `200` | 213k ops/s | 186k ops/s | about 12 GiB |
| `400` | 225k ops/s | 201k ops/s | about 19 GiB |
| `800` | 235k ops/s | 212k ops/s | about 36 GiB |

Memory grows roughly in proportion to the setting and to the number of concurrent requests, so
size the container for it, or set `--mem-limit` explicitly below the container limit. On a small
host, or one shared with PostgreSQL, set `--mem-limit` explicitly or lower `--gc-percent` (for
example to `100`); clusters with few concurrent clients see little benefit from a high setting.
:::

### Connection Pool Lifetime & Health Flags

| Flag | Environment Variable | Default | Description |
|:---|:---|:---|:---|
| `--pool-max-conn-lifetime` | `DOVETAIL_POOL_MAX_CONN_LIFETIME` | `30m` | Max lifetime of a connection before replacement. |
| `--pool-max-conn-lifetime-jitter` | `DOVETAIL_POOL_MAX_CONN_LIFETIME_JITTER` | `5m` | Randomness added to conn lifetimes to prevent thundering herd. |
| `--pool-max-conn-idle-time` | `DOVETAIL_POOL_MAX_CONN_IDLE_TIME` | `10m` | Max idle time before a connection is closed. |
| `--pool-health-check-period` | `DOVETAIL_POOL_HEALTH_CHECK_PERIOD` | `30s` | Interval between health checks on idle connections. |
| `--write-pool-statement-cache` | `DOVETAIL_WRITE_POOL_STATEMENT_CACHE` | `256` | Prepared statements cached per write connection. |
| `--read-pool-statement-cache` | `DOVETAIL_READ_POOL_STATEMENT_CACHE` | `512` | Prepared statements cached per read connection. |

### Range Multiplexer Tuning Flags

| Flag | Environment Variable | Default | Description |
|:---|:---|:---|:---|
| `--range-mux-batch-size` | `DOVETAIL_RANGE_MUX_BATCH_SIZE` | `500` | Max queries per range multiplexer batch. |
| `--range-mux-batch-wait` | `DOVETAIL_RANGE_MUX_BATCH_WAIT` | `2ms` | Max time to wait before flushing range mux batch. |
| `--range-mux-input-buffer` | `DOVETAIL_RANGE_MUX_INPUT_BUFFER` | `1000` | Input channel buffer size per range mux worker. |

### Legacy Read-Pool Budget Knobs

The key-lookup and event-fetch batchers were removed; latest reads (single-key
and range) are served in a single hop directly from `kv_latest`. Only the
`*-workers` flags remain, and solely as read-pool connection-budget
contributions. The `*-batch-size`, `*-batch-wait`, and `*-input-buffer` flags
are accepted for backward compatibility but ignored.

| Flag | Environment Variable | Default | Description |
|:---|:---|:---|:---|
| `--key-lookup-workers` | `DOVETAIL_KEY_LOOKUP_WORKERS` | `0` | Read-pool budget contribution (0 = auto). |
| `--event-fetch-workers` | `DOVETAIL_EVENT_FETCH_WORKERS` | `0` | Read-pool budget contribution (0 = auto). |

### Sequencer Tuning Flags

| Flag | Environment Variable | Default | Description |
|:---|:---|:---|:---|
| `--sequencer-batch-size` | `DOVETAIL_SEQUENCER_BATCH_SIZE` | `1000` | Sequence IDs allocated per batch from PostgreSQL. |

### PostgreSQL Maintenance Flags

| Flag | Environment Variable | Default | Description |
|:---|:---|:---|:---|
| `--pg-maintenance-enabled` | `DOVETAIL_PG_MAINTENANCE_ENABLED` | `false` | Enable automatic PostgreSQL maintenance (VACUUM, ANALYZE, REINDEX). |
| `--pg-maintenance-interval` | `DOVETAIL_PG_MAINTENANCE_INTERVAL` | `5m` | How often to evaluate maintenance actions. |
| `--pg-vacuum-cooldown` | `DOVETAIL_PG_VACUUM_COOLDOWN` | `30m` | Minimum time between VACUUM on the same table. |
| `--pg-analyze-cooldown` | `DOVETAIL_PG_ANALYZE_COOLDOWN` | `1h` | Minimum time between ANALYZE on the same table. |
| `--pg-reindex-cooldown` | `DOVETAIL_PG_REINDEX_COOLDOWN` | `24h` | Minimum time between REINDEX on the same index. |
| `--pg-dead-tuple-threshold` | `DOVETAIL_PG_DEAD_TUPLE_THRESHOLD` | `10000` | Dead tuples before VACUUM is considered. |
| `--pg-dead-tuple-ratio` | `DOVETAIL_PG_DEAD_TUPLE_RATIO` | `0.05` | Dead/live tuple ratio above which VACUUM fires. |
| `--pg-index-bloat-threshold` | `DOVETAIL_PG_INDEX_BLOAT_THRESHOLD` | `0.3` | Estimated index bloat ratio above which REINDEX fires. |
| `--pg-vacuum-parallel-workers` | `DOVETAIL_PG_VACUUM_PARALLEL_WORKERS` | `0` | VACUUM parallel workers (0 = omit PARALLEL clause, use PG default). |
| `--pg-maintenance-time-budget` | `DOVETAIL_PG_MAINTENANCE_TIME_BUDGET` | `60s` | Maximum time per maintenance cycle for executing actions. |
| `--pg-maintenance-window` | `DOVETAIL_PG_MAINTENANCE_WINDOW` | _(empty)_ | Maintenance window in UTC (HH:MM-HH:MM, empty = always). |
| `--pg-maintenance-log-retention` | `DOVETAIL_PG_MAINTENANCE_LOG_RETENTION` | `24h` | How long maintenance log entries are kept. |

### Maintenance Tuning Flags

| Flag | Environment Variable | Default | Description |
|:---|:---|:---|:---|
| `--db-size-quota` | `DOVETAIL_DB_SIZE_QUOTA` | `8589934592` | Database size quota reported in Status RPC in bytes (8 GB). |
| `--snapshot-chunk-size` | `DOVETAIL_SNAPSHOT_CHUNK_SIZE` | `65536` | Size of each chunk when streaming snapshots in bytes (64 KB). |

## Configuration Validation

### Cross-Field Validations

Dovetail validates flag combinations at startup and rejects invalid configurations:

| Constraint | Rule |
|:---|:---|
| Sequence bump | `--sequence-bump-threshold` must be less than `--sequence-bump-size` |
| Compaction acknowledgement | `--registry-ttl` must be greater than `--registry-heartbeat-interval` |
| Revision block size | `--revision-block-size` must be &ge; 100 |
| Compaction batch size | `--compaction-batch-size` must be &ge; 100 |
| DSN exclusivity | `--postgres-dsn` and `--postgres-dsn-file` are mutually exclusive |

### DSN Validation

The PostgreSQL DSN is validated at startup. Common errors:
- Missing host or database name
- Invalid SSL mode
- Certificate file not found

## PostgreSQL DSN Format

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

## Performance Tuning

### Write Executors

```bash
# Serialize writes (debugging)
dovetail --write-executors=1 ...

# High parallelism
dovetail --write-executors=8 ...
```

### Read Workers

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
  --postgres-dsn="postgres://postgres:postgres@localhost:5432/dovetail?sslmode=disable"
```

### Production (Single Instance)

```bash
dovetail \
  --port=3379 \
  --postgres-dsn="postgres://dovetail:secret@db.internal:5432/dovetail?sslmode=require" \
  --cert-file=/etc/dovetail/server.crt \
  --key-file=/etc/dovetail/server.key
```

### K3s Datastore

```bash
dovetail \
  --port=3379 \
  --postgres-dsn="postgres://dovetail:secret@localhost:5432/dovetail?sslmode=disable"
```

## Runtime Signals

| Signal | Effect |
|:---|:---|
| `SIGUSR1` | Toggle log level between INFO and DEBUG. |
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
# CPU profile
go tool pprof http://localhost:6060/debug/pprof/profile

# Heap profile
go tool pprof http://localhost:6060/debug/pprof/heap

# Goroutine dump
curl http://localhost:6060/debug/pprof/goroutine?debug=2
```
