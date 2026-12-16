---
sidebar_position: 2
title: Configuration Reference
---

# Configuration Reference

For the `dovetail` server settings below, the usual precedence is
**explicit CLI flag > nonempty environment variable > compiled default**.
Duration values use Go syntax (for example `250ms`, `5s`, or `1h`).

Log level uses **`DOVETAIL_LOG_LEVEL` > `LOG_LEVEL` > `--log-level` > `INFO`**. See also the special handling of DSNs, pool sizing, and Go runtime settings below.

When running as a systemd service, configure via `/etc/default/dovetail`.
See [Deployment](deployment.md) for details.

## Command-Line Flags

### Required Flags

| Flag | Environment Variable | Description |
|:---|:---|:---|
| `--postgres-dsn` | `DOVETAIL_POSTGRES_DSN` | PostgreSQL connection string (visible in `ps` — use DSN file in production). |
| `--postgres-dsn-file` | `DOVETAIL_POSTGRES_DSN_FILE` | Path to file containing PostgreSQL connection string (recommended for production). |

Supply exactly one source. Each empty DSN flag falls back to its own environment variable, so a DSN in the environment conflicts with a file on the command line. File contents are trimmed and must be nonempty. Before serving a new database, run [offline fencing initialization](../operations/revision-fencing.md#offline-initialization) with the same database and schema.

### Network Flags

| Flag | Environment Variable | Default | Description |
|:---|:---|:---|:---|
| `--port` | `DOVETAIL_PORT` | `3379` | Public gRPC/HTTP port. The CLI listens on all interfaces (`:port`). |
| `--pprof-port` | `DOVETAIL_PPROF_PORT` | `6060` | HTTP port for pprof, admin and `/metrics`. Use `--pprof-port=` to disable this listener; an empty environment variable is ignored. |
| `--pprof-address` | `DOVETAIL_PPROF_ADDRESS` | `localhost` | Address for pprof/admin server to bind to. |

### Backend Flags

| Flag | Environment Variable | Default | Description |
|:---|:---|:---|:---|
| `--backend` | `DOVETAIL_BACKEND` | `postgres` | Backend type. Currently only `postgres` is supported. |

### TLS Flags

For setup instructions, see the [TLS & Security](tls-security.md) guide.

Supply both `--cert-file` and `--key-file` to enable public TLS. If either is missing, the public listener normally runs in plaintext. With TLS enabled, client certificate authentication requires `--trusted-ca-file`.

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
| `--admin-ui` | `DOVETAIL_ADMIN_UI` | `true` | Enable admin collection, the dashboard and the [Prometheus endpoint](monitoring.md#prometheus-and-grafana) on the pprof port. |
| `--pg-health-enabled` | `DOVETAIL_PG_HEALTH_ENABLED` | `true` | Collect PostgreSQL health data for the dashboard and `/metrics`. |
| `--pg-host-metrics-enabled` | `DOVETAIL_PG_HOST_METRICS_ENABLED` | `true` | Collect host CPU, memory, disk, and network metrics through the PostgreSQL `system_stats` extension. Ignored when `--pg-health-enabled=false`. |
| `--admin-metrics-dir` | `DOVETAIL_ADMIN_METRICS_DIR` | `/tmp/dovetail-admin-metrics` | Directory for admin metrics storage. |
| `--admin-metrics-max-disk` | `DOVETAIL_ADMIN_METRICS_MAX_DISK` | `67108864` | Maximum disk for admin metrics store in bytes (64 MB). |

### Request Limit Flags

| Flag | Environment Variable | Default | Description |
|:---|:---|:---|:---|
| `--max-request-bytes` | `DOVETAIL_MAX_REQUEST_BYTES` | `1572864` | Maximum key plus value bytes in a Put, summed across top-level Puts in **both** Txn branches (1.5 MiB). Larger requests fail with `request is too large`. Watch response sizing adds 512 KiB to this limit. |
| `--max-delete-range` | `DOVETAIL_MAX_DELETE_RANGE` | `100000` | Maximum keys to delete in a single DeleteRange (0 = unlimited). If a DeleteRange matches more keys than this, only the first N keys in key order are deleted and the call still succeeds. Run it again to delete the rest. |
| `--max-restore-bytes` | `DOVETAIL_MAX_RESTORE_BYTES` | `107374182400` | Restore RPC upload cap (100 GiB). The fenced server rejects online restores before upload; this flag does not limit offline `dovetail-ctl` restores. |

### Connection Pool Flags

| Flag | Environment Variable | Default | Description |
|:---|:---|:---|:---|
| `--postgres-max-connections` | `DOVETAIL_POSTGRES_MAX_CONNECTIONS` | `0` | Per-instance pool sizing budget. `0` detects the server limit; detection failure uses compiled defaults. The partition pool is separate. |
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

Leave room **outside** this budget for up to two additional connections per instance on the range-partitioned layout (`dovetail-partitions`). The read envelope must accommodate watch and replay capacity plus at least eight connections of headroom. Pool minima cannot exceed their effective maxima.

Keep `--write-pool-max-conns` near `--write-executors × --write-max-inflight-batches` when the database budget permits it. Dovetail logs a warning when the resolved write pool is smaller.
:::

### Batching Flags

| Flag | Environment Variable | Default | Description |
|:---|:---|:---|:---|
| `--write-batch-size` | `DOVETAIL_WRITE_BATCH_SIZE` | `1000` | Maximum commands per write batch. |
| `--write-batch-wait-ms` | `DOVETAIL_WRITE_BATCH_WAIT_MS` | `10` | Safety timeout in default mode; accumulation window in timer mode. |
| `--write-flush-mode-timer` | `DOVETAIL_WRITE_FLUSH_MODE_TIMER` | `false` | Opt in to intentional write accumulation until the batch wait expires. |

### Leader Election Flags

| Flag | Environment Variable | Default | Description |
|:---|:---|:---|:---|
| `--leader-heartbeat-interval` | `DOVETAIL_LEADER_HEARTBEAT_INTERVAL` | `5s` | Interval between leader heartbeats. |
| `--leader-lease-timeout` | `DOVETAIL_LEADER_LEASE_TIMEOUT` | `15s` | Timeout before leader lease expires. |
| `--grpc-address` | `DOVETAIL_GRPC_ADDRESS` | `127.0.0.1:50051` | Internal gRPC listener between Dovetail instances. Followers send writes to the leader at this address. It also serves the etcd KV, Lease, and Watch APIs. The default only works for a single instance. With more than one instance, set it on each one to an address the others can reach. It uses mutual TLS only when both `--client-cert-auth` and `--trusted-ca-key` are set; otherwise it is plain text with no authentication. See [TLS & Security](tls-security.md#intra-cluster-tls). |

### Logging Flags

| Flag | Environment Variable | Default | Description |
|:---|:---|:---|:---|
| `--json-logs` | `DOVETAIL_JSON_LOGS` | `false` | Output logs as JSON. |
| `--log-level` | `DOVETAIL_LOG_LEVEL` | `INFO` | Log level: DEBUG, INFO, WARN, ERROR. |

### Worker Tuning Flags

| Flag | Environment Variable | Default | Description |
|:---|:---|:---|:---|
| `--write-executors` | `DOVETAIL_WRITE_EXECUTORS` | `8` | Number of parallel write executors. |
| `--progress-interval` | `DOVETAIL_PROGRESS_INTERVAL` | `5s` | Interval for watch progress notifications. |
| `--sync-commit` | `DOVETAIL_SYNC_COMMIT` | _(unset)_ | Set the write pool's session default for `synchronous_commit`. Fenced transactions override it locally: prepared writes use `off`, while watermark publication, guarded metadata, and fenced leases require `on`. |

### gRPC Server Tuning Flags

| Flag | Environment Variable | Default | Description |
|:---|:---|:---|:---|
| `--slow-operation-threshold` | `DOVETAIL_SLOW_OPERATION_THRESHOLD` | `250ms` | gRPC calls slower than this are logged as slow. See also `--slow-request-log-rate`. |
| `--grpc-initial-window-size` | `DOVETAIL_GRPC_INITIAL_WINDOW_SIZE` | `262144` | Per-stream flow control window in bytes (256 KB). |
| `--grpc-initial-conn-window-size` | `DOVETAIL_GRPC_INITIAL_CONN_WINDOW_SIZE` | `2097152` | Per-connection flow control window in bytes (2 MB). |
| `--grpc-stream-workers` | `DOVETAIL_GRPC_STREAM_WORKERS` | `0` | Public gRPC stream workers (0 = the larger of `runtime.NumCPU()` and 4). |
| `--grpc-max-concurrent-streams` | `DOVETAIL_GRPC_MAX_CONCURRENT_STREAMS` | `256` | Max concurrent gRPC streams per connection (0 = unlimited). |
| `--grpc-keepalive-time` | `DOVETAIL_GRPC_KEEPALIVE_TIME` | `30s` | Interval between server keepalive pings. |
| `--grpc-keepalive-timeout` | `DOVETAIL_GRPC_KEEPALIVE_TIMEOUT` | `5s` | Timeout waiting for keepalive ping ack. |
| `--grpc-keepalive-enforcement-min-time` | `DOVETAIL_GRPC_KEEPALIVE_ENFORCEMENT_MIN_TIME` | `5s` | Minimum interval between client pings. |
| `--grpc-max-connection-age` | `DOVETAIL_GRPC_MAX_CONNECTION_AGE` | `1h` | Max age of a gRPC connection before graceful close (0 = disabled). |
| `--grpc-max-connection-age-grace` | `DOVETAIL_GRPC_MAX_CONNECTION_AGE_GRACE` | `5m` | Grace period after `--grpc-max-connection-age` before forceful close. |

### Command Queue Tuning Flags

| Flag | Environment Variable | Default | Description |
|:---|:---|:---|:---|
| `--write-max-retries` | `DOVETAIL_WRITE_MAX_RETRIES` | `10` | Maximum attempts in the fenced batch retry loop, including the first attempt. |
| `--write-max-inflight-batches` | `DOVETAIL_WRITE_MAX_INFLIGHT_BATCHES` | `10` | Max concurrent in-flight batches per executor. A batch frees its slot once it commits, before its revisions are visible; up to four times this many committed batches per executor may wait for visibility. |
| `--write-batch-timeout` | `DOVETAIL_WRITE_BATCH_TIMEOUT` | `30s` | Context timeout for executing a single batch group. |

`--write-commit-skew-window` (`DOVETAIL_WRITE_COMMIT_SKEW_WINDOW`), `--write-commit-skew-max-wait` (`DOVETAIL_WRITE_COMMIT_SKEW_MAX_WAIT`) and `--stuck-watermark-threshold` (`DOVETAIL_STUCK_WATERMARK_THRESHOLD`) are deprecated: the fenced write path never read them. They are still accepted, with any value, so existing configurations start, but they are hidden from `--help` and ignored.

### Watch System Tuning Flags

| Flag | Environment Variable | Default | Description |
|:---|:---|:---|:---|
| `--watcher-event-buffer-size` | `DOVETAIL_WATCHER_EVENT_BUFFER_SIZE` | `512` | Capacity of each watcher's event channel (~80 B/slot, ~40 KB/watcher at 512). Higher values absorb larger bursts on hot prefixes at the cost of more per-watcher memory. |
| `--watch-send-workers` | `DOVETAIL_WATCH_SEND_WORKERS` | `0` | Size of the worker pool that sends watch events. `0` sizes it from `GOMAXPROCS`. A negative value turns the pool off and uses one goroutine per watch. |
| `--watcher-poll-interval` | `DOVETAIL_WATCHER_POLL_INTERVAL` | `100ms` | Fallback polling interval for the shared live event tailer. |
| `--watcher-historical-timeout` | `DOVETAIL_WATCHER_HISTORICAL_TIMEOUT` | `5s` | Timeout for historical event snapshot acquisition. |
| `--watcher-replay-delivery-timeout` | `DOVETAIL_WATCHER_REPLAY_DELIVERY_TIMEOUT` | `30s` | Per-event delivery timeout during historical replay. |
| `--range-max-inflight` | `DOVETAIL_RANGE_MAX_INFLIGHT` | `-1` | Max concurrent range responses being materialized. `-1` auto-sizes conservatively from the read pool (max 8); `0` is unbounded. Waiting requests remain cancellable. |
| `--range-count-max-inflight` | `DOVETAIL_RANGE_COUNT_MAX_INFLIGHT` | `-1` | Max concurrent count-only ranges. `-1` auto-sizes from the read pool (max 16); `0` is unbounded. |
| `--max-range-response-bytes` | `DOVETAIL_MAX_RANGE_RESPONSE_BYTES` | `0` | Maximum protobuf-serialized size of a unary Range response. `0` disables the limit; oversized responses fail with `ResourceExhausted` and are never truncated. |
| `--latest-direct-range-max-inflight` | `DOVETAIL_LATEST_DIRECT_RANGE_MAX_INFLIGHT` | `0` | Max latest direct PostgreSQL Range responses admitted across query, direct chunk encoding, and gRPC codec handoff. Responses at or below gRPC's 1 KiB pooling threshold use a bounded typed fallback. `0` disables direct encoding. When enabled, it must be at least `--range-max-inflight`. |
| `--latest-direct-range-encoded-budget-bytes` | `DOVETAIL_LATEST_DIRECT_RANGE_ENCODED_BUDGET_BYTES` | `0` | Capacity budget for directly encoded Range chunks retained until gRPC releases every final buffer reference. Each request reserves its 4 KiB first chunk before querying PostgreSQL, then each 1 MiB chunk as its response grows, so concurrent responses are limited by the bytes they encode, not by the response maximum. A response that outgrows the free budget is discarded and read again holding the worst case (the response maximum, rounded to the same chunks), so the budget must be at least that rounded maximum; `range_encoding_budget_retries` on the admin read-pipeline snapshot counts these retries. Requires a finite `--max-range-response-bytes`; framing, allocator overhead, typed small responses, and GC-delayed objects are excluded. Direct responses use identity compression and expose an internal payload wrapper to gRPC stats handlers. Enable gRPC binary logging only with direct encoding disabled. |
| `--canonical-prefix-shadow` | `DOVETAIL_CANONICAL_PREFIX_SHADOW` | `false` | Serve eligible latest `/registry/.../` prefix counts and list totals from a mutation-fed, SQL-audited in-memory snapshot on the leader. Use with a single writer. A revision mismatch or miss falls back to SQL; list rows still come from PostgreSQL. |
| `--canonical-prefix-shadow-page-size` | `DOVETAIL_CANONICAL_PREFIX_SHADOW_PAGE_SIZE` | `10000` | Deprecated compatibility setting; mutation-fed shadows perform no event replay and ignore this value. |
| `--canonical-prefix-shadow-verify-interval` | `DOVETAIL_CANONICAL_PREFIX_SHADOW_VERIFY_INTERVAL` | `30s` | Authoritative current-state SQL audit cadence for the canonical-prefix shadow. |
| `--max-replay-concurrency` | `DOVETAIL_MAX_REPLAY_CONCURRENCY` | `0` | Concurrent replay page limit, shared by historical replay and watch catch-up. `0` sizes it from the effective read pool. |
| `--watch-pool-max-conns` | `DOVETAIL_WATCH_POOL_MAX_CONNS` | `0` | Max connections in dedicated watch pool (0 = auto-size from read pool). |
| `--watch-pool-min-conns` | `DOVETAIL_WATCH_POOL_MIN_CONNS` | auto | Omit for half the watch maximum, rounded down. Explicit `0` keeps no minimum. |
| `--watch-flush-interval` | `DOVETAIL_WATCH_FLUSH_INTERVAL` | `100ms` | Parsed but unused by the current watch sender. |
| `--max-watch-batch-size` | `DOVETAIL_MAX_WATCH_BATCH_SIZE` | `100` | Messages drained per watch processing pass. A revision can span passes; this is not a hard event limit per response. |
| `--watch-index-scan-limit` | `DOVETAIL_WATCH_INDEX_SCAN_LIMIT` | `0` | Max events per live watch tailer page and historical replay page (0 = default 5000). |

Live watch events are always delivered by tailing `kv_events`. The flags of the removed watch-index polling path, `--watch-index-polling` (`DOVETAIL_WATCH_INDEX_POLLING`) and `--watch-sync-timeout` (`DOVETAIL_WATCH_SYNC_TIMEOUT`), are deprecated: they are still accepted, with any value, so existing configurations start, but they are hidden from `--help` and ignored.

### Compaction Acknowledgement Tuning Flags

Every instance heartbeats a row in `watch_registry_ack`, whether or not it serves watches, and records the compacted revision it has applied there. After advancing the durable marker, Dovetail waits up to 10 seconds for every live peer (heartbeat younger than `--registry-ttl`) to acknowledge it. A timeout can return an error after the marker has advanced.

| Flag | Environment Variable | Default | Description |
|:---|:---|:---|:---|
| `--registry-heartbeat-interval` | `DOVETAIL_REGISTRY_HEARTBEAT_INTERVAL` | `10s` | How often each instance refreshes its liveness heartbeat. |
| `--registry-cleanup-interval` | `DOVETAIL_REGISTRY_CLEANUP_INTERVAL` | `30s` | How often acknowledgement rows of instances that stopped heartbeating are removed. |
| `--registry-ttl` | `DOVETAIL_REGISTRY_TTL` | `1h` | How long an instance counts as a live peer after its last heartbeat. |

### Revision Sequencer Tuning Flags

| Flag | Environment Variable | Default | Description |
|:---|:---|:---|:---|
| `--sequence-bump-size` | `DOVETAIL_SEQUENCE_BUMP_SIZE` | `100000` | Initial revision reservation at epoch activation and reservation block for the fenced sequencer. |
| `--sequence-bump-threshold` | `DOVETAIL_SEQUENCE_BUMP_THRESHOLD` | `50000` | Checked against the bump size at startup, but does not trigger reservations on the fenced path. |
| `--watermark-sync-interval` | `DOVETAIL_WATERMARK_SYNC_INTERVAL` | `20ms` | Durable revision discovery poll interval. |
| `--stuck-watermark-timeout` | `DOVETAIL_STUCK_WATERMARK_TIMEOUT` | `5s` | How long the watermark must be stuck before recovery. |

### Compaction Tuning Flags

| Flag | Environment Variable | Default | Description |
|:---|:---|:---|:---|
| `--compaction-interval` | `DOVETAIL_COMPACTION_INTERVAL` | `1s` | Interval for background row cleanup and automatic marker advancement. A negative duration disables this worker. |
| `--compaction-gap` | `DOVETAIL_COMPACTION_GAP` | `100000` | Target revisions behind current for automatic compaction. Active watches can cap advancement. Explicit compaction can advance further. |
| `--revision-block-size` | `DOVETAIL_REVISION_BLOCK_SIZE` | `10000` | Schema increment for the legacy `revision_seq` sequence (minimum: 100). Does not size compaction batches or fenced reservations. |
| `--compaction-batch-size` | `DOVETAIL_COMPACTION_BATCH_SIZE` | `10000` | Maximum rows deleted per batch (minimum: 100). For `kv_latest`, this limits keys examined per pass, including live keys. See [tombstone cleanup](maintenance.md#compaction-management). |
| `--compaction-work-mem` | `DOVETAIL_COMPACTION_WORK_MEM` | `256MB` | Transaction-local `work_mem` for fenced event selection on vanilla PostgreSQL and Citus. |
| `--compaction-statement-timeout` | `DOVETAIL_COMPACTION_STATEMENT_TIMEOUT` | `60s` | Optional statement bound. Fenced event selection on vanilla PostgreSQL and Citus has a separate 5s ceiling even at `0`; a smaller positive value tightens it. |
| `--compaction-lock-timeout` | `DOVETAIL_COMPACTION_LOCK_TIMEOUT` | `5s` | Local lock timeout for fenced event selection on vanilla PostgreSQL and Citus; `0` omits the override. |

### PostgreSQL Notification Mode

Controls cross-instance wake-ups for revision discovery, compaction, and peer acknowledgements. See [PostgreSQL > Optional Features and Fallbacks](postgresql.md#optional-features-and-fallbacks).

| Flag | Environment Variable | Default | Description |
|:---|:---|:---|:---|
| `--notify-mode` | `DOVETAIL_NOTIFY_MODE` | `auto` | Transport selection: `auto` (probe at startup), `notify` (force `LISTEN`/`NOTIFY`), or `poll` (force polling, recommended on CockroachDB / YugabyteDB). |
| `--notify-probe-timeout` | `DOVETAIL_NOTIFY_PROBE_TIMEOUT` | `500ms` | Timeout for the startup `LISTEN`/`NOTIFY` probe used by `--notify-mode=auto`. |
| `--notify-poll-leader-interval` | `DOVETAIL_NOTIFY_POLL_LEADER_INTERVAL` | `1s` | Parsed but unused by the fenced revision controller. |
| `--notify-poll-watermark-interval` | `DOVETAIL_NOTIFY_POLL_WATERMARK_INTERVAL` | `250ms` | Poll notifier tick used by the compaction listener. Durable revision discovery uses `--watermark-sync-interval`. |
| `--notify-poll-pattern-interval` | `DOVETAIL_NOTIFY_POLL_PATTERN_INTERVAL` | `1s` | Parsed but unused; live watches tail `kv_events`. |
| `--notify-poll-ack-interval` | `DOVETAIL_NOTIFY_POLL_ACK_INTERVAL` | `500ms` | Poll cadence for peer compaction acknowledgements when notify mode is poll. |
| `--notify-poll-compaction-interval` | `DOVETAIL_NOTIFY_POLL_COMPACTION_INTERVAL` | `2s` | Parsed but unused; see `--notify-poll-watermark-interval`. |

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
| `--block-profile-rate` | `DOVETAIL_BLOCK_PROFILE_RATE` | `0` | Target one sample per N nanoseconds spent blocked. `0` disables it; `1` records every blocking event. |
| `--mutex-profile-fraction` | `DOVETAIL_MUTEX_PROFILE_FRACTION` | `0` | 1-in-N sampling rate for mutex contention profiling. `0` disables it. Enable it (for example `100`) only while debugging: under heavy write load it costs a few percent of CPU. |
| `--slow-request-log-rate` | `DOVETAIL_SLOW_REQUEST_LOG_RATE` | `100` | Sample slow server-handler warnings at roughly 1 in N for N greater than 1. `1` suppresses these warnings; see [Slow Operations](monitoring.md#slow-operations). |

### Runtime Tuning Flags

| Flag | Environment Variable | Default | Description |
|:---|:---|:---|:---|
| `--gc-percent` | `DOVETAIL_GC_PERCENT` | `800` | Target GC percentage. Higher values generally reduce GC frequency at the cost of more memory. Go's own default is `100`. `GOGC=off` disables percentage-triggered GC; the soft limit can still trigger collection. |
| `--mem-limit` | `DOVETAIL_MEM_LIMIT` | `-1` (auto) | Soft Go memory limit in bytes. Auto-sizing uses the smaller of host RAM and the detected cgroup limit: 70% up to 8 GiB, 75% up to 32 GiB, 80% above. The result has a 6 GiB floor and a 64 GiB cap. Positive values set explicit bytes; `0` skips setting a limit. |

For these two settings the current resolver checks an explicit CLI flag first, then a valid native `GOGC` or `GOMEMLIMIT`, then the `DOVETAIL_*` value or default. `GOMEMLIMIT` accepts values such as `1GiB`, `512MiB`, `off`, or plain bytes. Explicit `--mem-limit=-1` forces auto-sizing; `--mem-limit=0` does not clear a limit already installed by the Go runtime.

:::tip `--gc-percent` and `--mem-limit` under heavy write load
The soft limit can trigger GC before the percentage target is reached. It is not a hard process memory cap. In a small container the 6 GiB floor can exceed available RAM, and on a shared host auto-sizing does not account for PostgreSQL. Set `--mem-limit` explicitly with headroom in either case. Compare memory, GC CPU, and throughput under representative concurrency before raising `--gc-percent`.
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

### Sequencer Tuning Flags

| Flag | Environment Variable | Default | Description |
|:---|:---|:---|:---|
| `--sequencer-batch-size` | `DOVETAIL_SEQUENCER_BATCH_SIZE` | `10000` | Legacy sequence manager batch size. Fenced revision allocation uses `--sequence-bump-size` instead. |

### PostgreSQL Maintenance Flags

| Flag | Environment Variable | Default | Description |
|:---|:---|:---|:---|
| `--pg-maintenance-enabled` | `DOVETAIL_PG_MAINTENANCE_ENABLED` | `true` | Enable leader-side PostgreSQL maintenance (VACUUM, ANALYZE, REINDEX). Independent of the admin dashboard. |
| `--pg-maintenance-interval` | `DOVETAIL_PG_MAINTENANCE_INTERVAL` | `5m` | How often to evaluate maintenance actions. |
| `--pg-vacuum-cooldown` | `DOVETAIL_PG_VACUUM_COOLDOWN` | `30m` | Minimum time between VACUUM on the same table. |
| `--pg-analyze-cooldown` | `DOVETAIL_PG_ANALYZE_COOLDOWN` | `1h` | Minimum time between ANALYZE on the same table. |
| `--pg-reindex-cooldown` | `DOVETAIL_PG_REINDEX_COOLDOWN` | `24h` | Minimum time between REINDEX on the same index. |
| `--pg-dead-tuple-threshold` | `DOVETAIL_PG_DEAD_TUPLE_THRESHOLD` | `10000` | Dead tuples before VACUUM is considered. |
| `--pg-dead-tuple-ratio` | `DOVETAIL_PG_DEAD_TUPLE_RATIO` | `0.05` | VACUUM requires both the dead/live ratio and dead tuple count to meet their thresholds. |
| `--pg-index-bloat-threshold` | `DOVETAIL_PG_INDEX_BLOAT_THRESHOLD` | `0.3` | REINDEX requires two consecutive readings at or above this ratio for a valid index. Invalid indexes bypass this check. |
| `--pg-vacuum-parallel-workers` | `DOVETAIL_PG_VACUUM_PARALLEL_WORKERS` | `0` | VACUUM parallel workers (0 = omit PARALLEL clause, use PG default). |
| `--pg-maintenance-time-budget` | `DOVETAIL_PG_MAINTENANCE_TIME_BUDGET` | `60s` | Cumulative action time checked between operations. Does not interrupt an operation already running. |
| `--pg-maintenance-window` | `DOVETAIL_PG_MAINTENANCE_WINDOW` | _(empty)_ | UTC window for starting a cycle (`HH:MM-HH:MM`, including across midnight). Empty or unparseable values allow cycles at any time. |
| `--pg-maintenance-log-retention` | `DOVETAIL_PG_MAINTENANCE_LOG_RETENTION` | `24h` | Retention for the worker's in-memory action history. |

### Maintenance Tuning Flags

| Flag | Environment Variable | Default | Description |
|:---|:---|:---|:---|
| `--db-size-quota` | `DOVETAIL_DB_SIZE_QUOTA` | `8589934592` | Quota reported by Status (8 GiB). Does not enforce a PostgreSQL storage limit. |
| `--snapshot-chunk-size` | `DOVETAIL_SNAPSHOT_CHUNK_SIZE` | `65536` | Size of each chunk when streaming snapshots in bytes (64 KB). |

## Startup Checks

### Flag Combinations

Dovetail checks flag combinations at startup and refuses to start if they conflict:

| Constraint | Rule |
|:---|:---|
| Sequence bump | `--sequence-bump-threshold` must be less than `--sequence-bump-size` |
| Compaction acknowledgement | `--registry-ttl` must be greater than `--registry-heartbeat-interval` |
| Revision block size | `--revision-block-size` must be &ge; 100 |
| Compaction batch size | `--compaction-batch-size` must be &ge; 100 |
| DSN exclusivity | `--postgres-dsn` and `--postgres-dsn-file` are mutually exclusive |
| Direct Range encoding | Enable both `--latest-direct-range-*` limits together. The resolved `--range-max-inflight` must be positive, and `--max-range-response-bytes` must be between 1 and 2147483647. See the chunk budget above. |

### DSN Errors

The PostgreSQL driver parses the DSN and can supply defaults for omitted fields. Common startup failures include:
- Unreachable host or nonexistent database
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
```

### DSN Parameters

| Parameter | Description |
|:---|:---|
| `sslmode` | SSL mode: `disable`, `require`, `verify-ca`, `verify-full`. |
| `sslrootcert` | Path to CA certificate file. |
| `sslcert` | Path to client certificate file. |
| `sslkey` | Path to client private key file. |
| `connect_timeout` | Connection timeout in seconds. |
| `application_name` | Dovetail overrides this per pool, for example `dovetail-write` and `dovetail-read`. |

Do not set `pool_max_conns` or `pool_min_conns` in the DSN. Dovetail ignores them and sizes its pools from its own flags. Use `--postgres-max-connections` and the [connection pool flags](#connection-pool-flags) instead.

## Performance Tuning

### Write Executors

```bash
# Limit the write queue to one executor and one in-flight batch
dovetail --write-executors=1 --write-max-inflight-batches=1 ...

# High parallelism
dovetail --write-executors=8 ...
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
  --postgres-dsn-file=/etc/dovetail/postgres.dsn \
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
| `SIGUSR1` | Change INFO to DEBUG, or any other level to INFO. |
| `SIGINT` | Graceful shutdown. |

```bash
# Toggle debug logging
kill -USR1 $(pidof dovetail)
```

## Profiling

Access pprof endpoints at the port specified by `--pprof-port`. The server binds to `--pprof-address`, which is `localhost` by default.

```bash
# CPU profile
go tool pprof http://localhost:6060/debug/pprof/profile

# Heap profile
go tool pprof http://localhost:6060/debug/pprof/heap

# Goroutine dump
curl http://localhost:6060/debug/pprof/goroutine?debug=2
```
