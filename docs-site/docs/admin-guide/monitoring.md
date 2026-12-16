---
sidebar_position: 7
title: Monitoring
---

# Monitoring Guide

Dovetail serves Prometheus metrics at **`GET /metrics`** on the admin listener
(default `localhost:6060`), separate from the etcd client port.

```bash
curl -fsS http://localhost:6060/metrics
```

See [Key Metrics](#key-metrics) for common measurements and their admin JSON
fields, or [Prometheus and Grafana](#prometheus-and-grafana) for scrape
configuration and PromQL examples.

## Health Endpoints

### Health Check

Dovetail serves HTTP probes on the gRPC client port, not the admin listener.

| GET path | HTTP 200 | HTTP 503 |
| --- | --- | --- |
| `/livez` or `/healthz` | Process responds (`ok`) | Not role-dependent |
| `/readyz` or `/health/leader` | Active leader (`ok`) | Follower, no active leadership, or shutdown (`not ready`) |
| `/health` | Legacy liveness response (`{"health":"true"}`) | Not role-dependent |

```bash
curl -fsS http://localhost:3379/livez
curl -fsS http://localhost:3379/readyz
```

`/readyz` checks local leadership state, not database connectivity. Without leader election, a running instance is considered the leader. For an end-to-end check, issue a bounded, linearizable etcd read. For TLS listeners use HTTPS with `curl --http1.1` and the required certificates.

### Version Endpoint

Get the fixed etcd API compatibility versions. Use `dovetail --version` for the installed binary's build information.

```
GET /version
```

```bash
curl http://localhost:3379/version
# {"etcdcluster":"3.5.0","etcdserver":"3.5.0"}
```

## Profiling

Dovetail exposes Go pprof endpoints on a separate port, set with `--pprof-port` (default: 6060). It binds to `--pprof-address`, which defaults to `localhost`, so you can only reach it from the same host unless you change that.

| Endpoint | Description |
|:---|:---|
| `/debug/pprof/profile` | CPU profile (default 30s) |
| `/debug/pprof/heap` | Memory allocation profile |
| `/debug/pprof/goroutine` | Current goroutine stack traces |
| `/debug/pprof/goroutineleak` | Goroutines the runtime detects as permanently blocked |
| `/debug/pprof/mutex` | Mutex contention analysis |
| `/debug/pprof/block` | Time goroutines spend blocked |

The mutex and block profiles are empty by default. Turn them on with `--mutex-profile-fraction` (for example `100` to sample 1 in 100 events) and `--block-profile-rate` (in nanoseconds). Both default to `0`, which means off. They add some overhead, so turn them on only while you investigate.

### Usage Examples

```bash
# Capture a 30-second CPU profile
go tool pprof http://localhost:6060/debug/pprof/profile?seconds=30

# Download a heap profile
curl -o heap.pprof http://localhost:6060/debug/pprof/heap

# Inspect detected goroutine leaks
go tool pprof -top http://localhost:6060/debug/pprof/goroutineleak
```

The goroutine-leak profile detects blocked goroutines whose synchronization
primitives are unreachable from runnable goroutines. It does not detect every
kind of leak, including some involving globally reachable state. Keep profiling
endpoints restricted to trusted access.

## Logging

### Log Levels
Set `DOVETAIL_LOG_LEVEL`, `LOG_LEVEL`, or `--log-level`, in that order of precedence. Supported levels are `DEBUG`, `INFO` (default), `WARN`, and `ERROR`.

### Log Format
By default, Dovetail outputs human-readable structured logs. Use `--json-logs` to switch to JSON format.

```json
{"level":"info","port":"3379","time":"2024-01-15T10:30:00.000000Z","message":"Server listening"}
```

Each line has `level` (lowercase: `debug`, `info`, `warn`, `error`), `time`, and `message`, plus the key/value fields for that message.

### Runtime Level Changes
`SIGUSR1` changes INFO to DEBUG and any other level to INFO.

```bash
# Toggle between INFO and DEBUG
kill -USR1 $(pidof dovetail)
```

## Key Metrics

### Application Metrics
`GET /metrics` on the admin port returns [Prometheus text](#prometheus-and-grafana).
The dashboard and Prometheus use the same samples.

| Measurement | Prometheus | Admin JSON |
|:---|:---|:---|
| RPC latency by method | `dovetail_rpc_duration_seconds{method="Range",quantile="0.99"}` | `rpc.methods[].p99_ms` (milliseconds) |
| Completed RPCs and errors | `dovetail_rpc_requests_total`, `dovetail_rpc_errors_total` | `rpc.methods[].count`, `rpc.methods[].errors` |
| Public gRPC connections | `dovetail_grpc_active_connections` | `grpcconn.active_conns` |
| Acquired read connections | `dovetail_pool_connections{pool="read",state="acquired"}` | `pool.read.acquired_conns` |
| Goroutines | `dovetail_process_goroutines` | `process.goroutines` |
| Watch subscriptions | `dovetail_watch_active_watchers` | `watch.active_watchers` |
| Blocked subscriptions | `dovetail_watch_blocked_watchers` | `watch.blocked_watchers` |

### Admin API

The admin dashboard and JSON API use the separate plain HTTP pprof listener (default `localhost:6060`). `--admin-ui=false` disables the dashboard, API, and collectors. `--pprof-port=` disables the entire HTTP listener, but does not itself stop collection. Keep this listener on a trusted interface.

| Endpoint | Description |
|:---|:---|
| `/metrics` | Latest samples in Prometheus text format 0.0.4 |
| `/admin/` | Admin dashboard (web UI) |
| `/admin/api/metrics` | Current metrics snapshot |
| `/admin/api/metrics/history?category=rpc&duration=5m` | Recent snapshots. `category` is required; `duration` defaults to 5 minutes and is capped at 24 hours. |
| `/admin/api/pg/health` | Latest stored PostgreSQL snapshots by category |
| `/admin/api/maintenance/status` | Returns `{"enabled":false}` when no worker status is exposed. The fenced leader starts a worker separately, so this response does not prove maintenance is disabled. |
| `/admin/api/compaction/pending-count` | On-demand count of `kv_events` rows below the local compacted revision, with a five-second query timeout. Includes retained rows that cannot yet be removed. |

```bash
curl http://localhost:6060/admin/api/pg/health
```

Both snapshot APIs depend on the admin store opening successfully in `--admin-metrics-dir`. Missing categories are omitted; HTTP 200 with `{}` is possible. PostgreSQL collection also requires `--pg-health-enabled=true` (default). Categories refresh at different rates (5 or 30 seconds, with features detected at startup). Check sample timestamps (`ts`) for freshness.

Check `pg_features` when database metrics are missing. Slow-query statistics depend on `pg_stat_statements`, host statistics require `--pg-host-metrics-enabled=true` and `system_stats`, and detailed bloat measurements depend on access to `pgstatindex` and `pgstattuple_approx`. For maintenance activity, check the leader's `maintenance cycle starting` and action completion or failure logs.

### Watch Metrics

When admin collection is enabled, `GET /admin/api/metrics` includes a `watch`
snapshot sampled every five seconds. These are server-side observations, not
acknowledgements that a client application received or processed events.

| Field | Meaning |
|:---|:---|
| `active_watchers` | Currently registered logical subscriptions across this instance's streams. |
| `active_streams` | Open gRPC Watch handlers, including streams with no registered subscriptions. Not TCP connections. |
| `watchers_per_stream` | `active_watchers / active_streams`, or zero when there are no streams. A sampled multiplexing ratio, not a delivery-health score. |
| `channel_full_episodes` | Broadcaster-lifetime cumulative transitions into blocked delivery episodes. Repeated observations of one episode do not increment it. |
| `channel_recovered` | Broadcaster-lifetime cumulative episodes ended by a drain before terminal cancellation. Not client reconnects or confirmed client receipt. |
| `blocked_watchers` | Current gauge of blocked episodes not yet cleared by a drain or cancellation. Not a lifetime counter. |
| `delivery_stalls` | Broadcaster-lifetime cumulative terminal live-delivery stalls, counted once per watch whose stall signal wins. Not failed streams, blocked episodes, or client reconnects. |
| `stream_failure_delivery_stall` | Server-lifetime cumulative RPC failures whose winning terminal cause was a live delivery stall. |
| `stream_failure_send_timeout` | Server-lifetime cumulative RPC failures whose winning terminal cause was the send watchdog deadline. |
| `stream_failure_send_error` | Server-lifetime cumulative RPC failures attributed to the send-error path, including `SendMsg` errors, transport cancellation during send, and request backlog during fragmentation. |
| `replay_errors` | Broadcaster-lifetime cumulative non-timeout historical replay failures. |
| `replay_delivery_timeouts` | Broadcaster-lifetime cumulative stalled historical replay deliveries. |
| `events_delivered` | Sum of successful send event counts for currently registered watches, not client receipt. |
| `delivery_errors` | Sum of delivery failures for currently registered watches, not distinct failed RPC streams. |
| `events_dropped` | Sum of events filtered for currently registered watches, not transport loss. |

The last three fields retain their existing names and accounting: each watch's
values accumulate while registered, but the aggregates can decrease when watches
unregister. Do not treat them as monotonic process counters. The lifetime episode,
recovery, stall, and replay counters survive watch removal but reset when the
broadcaster is recreated. Optional broadcaster implementations without the
corresponding stats provider report zero; zero alone does not establish diagnostic
support. Stream-failure counters are independent of that provider, survive
collector recreation and broadcaster removal, and reset with a new Server.

Several logical watches can stall on one stream, and failing one multiplexed
stream affects its other subscriptions. Consequently, `delivery_stalls` must not
be relabeled as stream failures. Each RPC increments at most one of the three
stream-failure counters: the first terminal cause wins. A losing cleanup send
error after a stall or watchdog timeout is not counted again. Causes reflect the
failure path, not just the gRPC status code; a `DeadlineExceeded` error returned
by `SendMsg` is a send error, not a watchdog timeout. These are not counts of all
stream closures or client reconnects.

Episode and recovery counters come from producer transitions, not reconstruction
from five-second health samples. Cancellation clears a blocked episode without
counting it as recovered, so `blocked_watchers` is not simply
`channel_full_episodes - channel_recovered`. Keep exported aggregate metrics
fixed-cardinality; do not use watch IDs, keys, or client addresses as counter labels.

Counts are collected separately and can transiently disagree during registration
or teardown. An active server watch, an open client response channel, and a
recently responding client are different observations. See
[watch recovery behavior](/concepts/watches#slow-consumers-and-stream-failures).

### Benchmark Watch Options

`cmd/etcdbench` uses these options in `full` and `delete` modes:

| Flag | Default | Meaning |
|:---|:---|:---|
| `--watches` | `10000` (`10` in delete mode) | Logical subscriptions, not physical streams. Zero disables subscriptions. |
| `--clients` | `10` | Configured etcd client pool size. |
| `--watch-stream-mode` | `multiplexed` | Share one `clientv3.Watcher` per client. `physical` creates a separate Watcher per logical subscription. |
| `--watch-scope` | `namespace` | Watch one resource/namespace prefix per subscription. `cluster` watches the resource prefix across all namespaces, independently of stream mode. |
| `--watch-startup-timeout` | `1m` | `WatchStartupTimeout`: deadline for all watch creation acknowledgements, including blocked creation calls. Not the established watch lifetime. |
| `--watch-stale-after` | `30s` | Response-age threshold for observational stale counts. Never cancels a watch or proves disconnection. |

Startup succeeds only after every requested subscription has received a `Created`
response. A startup failure cancels and joins the benchmark's watch consumers.
Successful watches remain under the workload context, not the startup timer.
Watch count must be non-negative; client count and both timeouts must be positive.
Scope must be `namespace` or `cluster` (empty is invalid); namespace scope also
requires a positive `--namespaces`, even with zero watches. These checks run before
CLI client creation and on direct watcher startup.

Namespace scope is an operational default change from the previous cluster-wide
resource prefixes. Within each resource bucket, logical subscriptions are assigned
round-robin from `ns-0` through `ns-(namespaces-1)`, restarting at `ns-0` for every
resource. Prefixes include the trailing slash: `/registry/pods/ns-1/` matches
neither `/registry/pods/ns-10/` nor another resource. Cluster scope retains the
previous prefixes byte-for-byte, such as `/registry/pods/`. Scope does not change
the global round-robin client assignment or stream topology.

The fixed watch shares are pods 50%, events 15%, services 10%, endpointslices 10%,
deployments 5%, replicasets 5%, configmaps 3%, and secrets 2%. Cumulative integer
bucket boundaries preserve the exact requested subscription count, including
small or non-divisible counts. Within each resource, namespace counts differ by
at most one. With 10,000 watches and 100 namespaces there are 800 distinct prefixes:
each namespace has 50 pod, 15 event, 10 service, 10 endpointslice, 5 deployment,
5 replicaset, 3 configmap, and 2 secret subscriptions. `--resources` customizes
the dataset only; it does not adjust these hard-coded watch shares. Resource
distribution, watch scope, and stream mode are separate dimensions.

The watcher report distinguishes `launched`, `ever_established` (ever observed a
creation response), and `open_channels` (returned channels still being consumed,
including ones awaiting creation). `response_unknown` counts open channels with
no response yet. `stale` counts open channels whose last known response exceeds
the threshold; a quiet healthy watch can be stale. Periodic reports and progress
notifications are observations, not proof that every watch is live or caught up.
`last_response_age` is the age
of the most recent response across subscriptions, not the oldest watch's age.
`progress` and `events` count client-observed notifications and events;
`local_canceled`, `unexpected_closed`, `compacted`, and `terminal` distinguish
consumer exit reasons. Internal client retries are not counted as reconnects.

For historical benchmark comparisons, explicitly select
**both** `--watch-stream-mode=physical --watch-scope=cluster` to reproduce the
previous physical-stream, cluster-wide workload. Physical stream mode alone no
longer reproduces its scope or event fan-out.
Physical mode isolates gRPC Watch streams, not TCP connections: subscriptions
still share the configured client pool. A default multiplexed run is not directly
comparable to an old physical-stream run with the same `--watches`: stream count,
flow-control contention, event fan-out, and failure fan-out differ. Record the mode,
scope, namespace count, client count, logical watch count, startup threshold, and
stale threshold with results; startup logs include scope and namespace count.
Use server metrics to observe actual stream counts. These watch flags do not
configure the separate `slowwatch` mode.

#### Representative Scoped Run

This is an explicit workload example, not a list of CLI defaults: 150,000 keys,
100 namespaces, 2 KiB values, 10,000 logical watches, 10 clients per configured
write/watch pool, 500 worker concurrency, and a ten-minute steady phase after
seeding and watch attachment. It leaves the lease count unchanged while explicitly
selecting a 60-second lease TTL and a five-minute watch startup deadline.

```bash
etcdbench --mode=full --endpoints=localhost:3379 \
  --keys=150000 --namespaces=100 --value-size=2048 \
  --watches=10000 --clients=10 --concurrency=500 \
  --watch-stream-mode=multiplexed --watch-scope=namespace \
  --watch-startup-timeout=5m --duration=10m \
  --qps=500 --churn-ratio=1 --range-qps=50 --lease-ttl=60
```

Rate headroom depends on the server, transport, and successful mutation rate;
`--qps` is not a total RPC or watch-delivery cap. This example targets 500 single-key
CAS updates/s plus 50 two-key transactions/s during steady state, or approximately
600 key mutations/s if all succeed. CAS reads, list traffic, and lease maintenance
add work. With the unchanged dataset mix and mutations uniformly sampled across
its keys and namespaces, mean fan-out is approximately **33.88** subscriptions per
mutation for namespace scope, versus **3,388** for cluster scope. At 600 successful
mutations/s that implies about 20,328 versus 2,032,800 event deliveries/s, before
protocol overhead, bursts, and other traffic. This conditional estimate explains
the scoped workload's lower delivery demand; it is not a throughput guarantee.
Custom resource mixes, namespace skew, failed writes, or different rates change
the estimate. No write-QPS, churn, read, or lease defaults are changed by watch scope.

### PostgreSQL Metrics
The PostgreSQL health collector supplies these metrics when `--pg-health-enabled=true`.

| Measurement | Prometheus | Source |
|:---|:---|:---|
| Connections to the current database | `dovetail_postgres_connections` | `pg_stat_activity` filtered by database |
| Committed transactions | `dovetail_postgres_transactions_committed_total` | `pg_stat_database.xact_commit` for the current database |
| Database size | `dovetail_postgres_database_size_bytes` | `pg_database_size(current_database())` |
| Table size including indexes | `dovetail_postgres_table_size_bytes{table="kv_latest"}` | `pg_total_relation_size` summed over leaf relations |

Dovetail replicas using the same database can report the same PostgreSQL counters.
Use one target per database for these queries rather than summing across replicas.
WAL and checkpoint counters apply to the PostgreSQL server as a whole.

## Monitoring Stack

### Prometheus and Grafana

To list the names, types and descriptions of the metrics available on a running
instance, filter the `HELP` and `TYPE` lines:

```bash
curl -fsS http://localhost:6060/metrics | grep -E '^# (HELP|TYPE) '
```

For Prometheus running on the same host:

```yaml
scrape_configs:
  - job_name: dovetail
    scrape_interval: 15s
    metrics_path: /metrics
    static_configs:
      - targets: ['localhost:6060']
```

The endpoint shares the unauthenticated HTTP listener with pprof and the dashboard.
For remote scraping, restrict access to that listener. It is not the etcd client port.
`--admin-ui=false` removes the route. If the admin store cannot open, requests
return HTTP 503. On startup the first scrape may have no samples yet.

The collectors format the latest samples in memory. Scraping does not run SQL,
read the admin store or reset the RPC sampling window. Most application statistics
and PostgreSQL activity refresh every five seconds. Keyspace scans and table sizes
run every 30 seconds. A slow query can delay the next update. The timestamp gauge
reports when each category was sampled, not the time of the HTTP request.

| PromQL | Meaning |
|:---|:---|
| `rate(dovetail_rpc_requests_total[5m])` | Completed RPCs per second by method and instance |
| `dovetail_pool_connections{state="acquired"} / ignoring(state) dovetail_pool_max_connections` | Fraction of each pool's connection limit in use |
| `rate(dovetail_watch_stream_failures_total[5m])` | Failed watch streams per second by reason |
| `time() - dovetail_metrics_snapshot_timestamp_seconds{category="watch"}` | Age of the watch sample in seconds |

**Latency:** The collector calculates the mean and p50, p95 and p99 from at most
1,024 new observations per method per collection. These are gauges in seconds,
not cumulative histogram buckets. Idle methods omit latency samples. Do not use
`histogram_quantile()` or average percentiles across replicas. Scraping less often
than collection can miss individual windows.

**Counters and gauges:** Use `rate()` on counters ending in `_total`. RPC counts
can resume from a stored snapshot after restart. Counts for currently registered
watches, such as `dovetail_watch_events_delivered`, can decrease when watches close.
See [Watch Metrics](#watch-metrics) for their meaning.

The endpoint also reports command queue, revision, compaction, partition, range,
keyspace, process and PostgreSQL health statistics. The `HELP` and `TYPE` lines
describe each metric. Labels do not contain keys, SQL, client addresses, individual
partition names or watch IDs. Use the dashboard for those details.

### Log Aggregation
Send your logs to a central system like ELK or Loki.

**Fluent Bit Example:**
```ini
[INPUT]
    Name              tail
    Path              /var/log/dovetail/*.log
    Parser            json
    # Dovetail JSON logs use "time", "level", and "message".
    # Use --json-logs so each line is JSON.

[OUTPUT]
    Name              es
    Host              elasticsearch
    Index             dovetail
```

## Health Checks

### Kubernetes Probes
Use `/livez` for liveness. Never restart a healthy follower because it returns 503 on `/readyz`. See [Kubernetes probes](/admin-guide/kubernetes#kubernetes-probes) for rollout considerations.

```yaml
livenessProbe:
  httpGet:
    path: /livez
    port: 3379
  initialDelaySeconds: 10
  periodSeconds: 10
```

### Load Balancer Checks
Probe `/readyz` on each instance and route to the one returning 200. See the [HAProxy configuration](/admin-guide/deployment#haproxy-example).

## Alerting Recommendations

### Critical Alerts
*   **Health check failing**: Server is unresponsive.
*   **Sustained PostgreSQL connection errors**: Check database availability, network reachability, credentials, and connection limits.
*   **High error rate**: Sudden spike in failed requests.
*   **Out of memory**: Process is approaching memory limits.

### Warning Alerts
*   **Slow requests**: Latency consistently over 1 second.
*   **High goroutine count**: Indicates a potential leak.
*   **Connection pool full**: Database connections are nearing the limit.

## Debugging

### Slow Operations
Server handlers such as Put can emit WARN messages like `Put (sampled 1/100)` when they take longer than `--slow-operation-threshold` (default `250ms`). Range and Txn install this handler logger only at DEBUG. Slow successful non-Watch streams have a separate `gRPC slow stream request` warning.

The handler sampler uses a shared counter and logs when the remainder after division by `--slow-request-log-rate` is 1. The default is `100`; use `2` for more frequent samples. **Setting `1` suppresses these warnings** because the remainder is always zero. Nonpositive values fall back to `100`.

### Memory Analysis
If memory usage is high, capture a heap profile and analyze it with `pprof`.

```bash
go tool pprof -top heap.pprof
```

### Connection Issues
Check logs for "connection refused" or "postgres" errors. Check that your DSN is correct and the database is reachable from the Dovetail instance.
