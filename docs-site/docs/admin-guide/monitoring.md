---
sidebar_position: 7
title: Monitoring
---

# Monitoring Guide

This guide covers how to monitor Dovetail for health, performance, and reliability.

## Health Endpoints

### Health Check

Dovetail provides an HTTP health check endpoint on the same port as gRPC (multiplexed).

```
GET /health
```

It returns a JSON response when the server is running.

```bash
curl http://localhost:3379/health
# {"health":"true"}
```

Use this for load balancers and Kubernetes probes.

### Version Endpoint

Get version information in JSON format.

```
GET /version
```

```bash
curl http://localhost:3379/version
# {"etcdcluster":"3.5.0","etcdserver":"3.5.0"}
```

## Profiling

Dovetail exposes Go pprof endpoints on a separate port (default: 6060, accessible only via localhost).

| Endpoint | Description |
|:---|:---|
| `/debug/pprof/profile` | CPU profile (default 30s) |
| `/debug/pprof/heap` | Memory allocation profile |
| `/debug/pprof/goroutine` | Current goroutine stack traces |
| `/debug/pprof/mutex` | Mutex contention analysis |

### Usage Examples

```bash
# Capture a 30-second CPU profile
go tool pprof http://localhost:6060/debug/pprof/profile?seconds=30

# Download a heap profile
curl -o heap.pprof http://localhost:6060/debug/pprof/heap
```

## Logging

### Log Levels
Set the log level using the `LOG_LEVEL` environment variable. Supported levels are `DEBUG`, `INFO`, `WARN`, and `ERROR`.

### Log Format
By default, Dovetail outputs human-readable structured logs. Use `--json-logs` to switch to JSON format.

```json
{"time":"2024-01-15T10:30:00.000Z","level":"INFO","msg":"Server listening","port":"3379","namespace":"default"}
```

### Runtime Level Changes
You can toggle the log level between INFO and DEBUG without restarting the process.

```bash
# Toggle between INFO and DEBUG
kill -USR1 $(pidof dovetail)
```

## Key Metrics

### Application Metrics
Monitor these indicators to track Dovetail's health.

| Metric | Source |
|:---|:---|
| Request Latency | Logs (look for "slow operation" \> 250ms) |
| Active Connections | Process inspection |
| Goroutine Count | pprof endpoint |
| Watch Subscriptions | Application state |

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
| `stream_failure_send_error` | Server-lifetime cumulative RPC failures whose winning terminal cause was a `SendMsg` error, including transport cancellation. |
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
| `--watch-startup-timeout` | `1m` | `WatchStartupTimeout`: deadline for all watch creation acknowledgements, including blocked creation calls. Not the established watch lifetime. |
| `--watch-stale-after` | `30s` | Response-age threshold for observational stale counts. Never cancels a watch or proves disconnection. |

Startup succeeds only after every requested subscription has received a `Created`
response. A startup failure cancels and joins the benchmark's watch consumers.
Successful watches remain under the workload context, not the startup timer.
Watch count must be non-negative; client count and both timeouts must be positive.

The watcher report distinguishes `launched`, `ever_established` (ever observed a
creation response), and `open_channels` (returned channels still being consumed,
including ones awaiting creation). `response_unknown` counts open channels with
no response yet. `stale` counts open channels whose last known response exceeds
the threshold; a quiet healthy watch can be stale. `last_response_age` is the age
of the most recent response across subscriptions, not the oldest watch's age.
`progress` and `events` count client-observed notifications and events;
`local_canceled`, `unexpected_closed`, `compacted`, and `terminal` distinguish
consumer exit reasons. Internal client retries are not counted as reconnects.

For historical benchmark comparisons, explicitly select
`--watch-stream-mode=physical` to reproduce the old separate-Watcher topology.
Physical mode isolates gRPC Watch streams, not TCP connections: subscriptions
still share the configured client pool. A default multiplexed run is not directly
comparable to an old physical-stream run with the same `--watches`: stream count,
flow-control contention, and failure fan-out differ. Record the mode, client
count, logical watch count, startup threshold, and stale threshold with results;
use server metrics to observe actual stream counts. These topology flags do not
configure the separate `slowwatch` mode.

### PostgreSQL Metrics
Database health is critical for Dovetail performance.

| Metric | Query |
|:---|:---|
| Connection Count | `SELECT count(*) FROM pg_stat_activity` |
| Transaction Rate | `pg_stat_database.xact_commit` |
| Table Size | `pg_total_relation_size()` |

## Monitoring Stack

### Prometheus and Grafana
We recommend using exporters to feed data into Prometheus.

1.  **PostgreSQL Exporter**: Monitor database performance.
2.  **Process Exporter**: Track CPU and memory for the Dovetail process.
3.  **Blackbox Exporter**: Probe the `/health` endpoint to ensure availability.

### Log Aggregation
Send your logs to a central system like ELK or Loki.

**Fluent Bit Example:**
```ini
[INPUT]
    Name              tail
    Path              /var/log/dovetail/*.log
    Parser            json

[OUTPUT]
    Name              elasticsearch
    Host              elasticsearch
    Index             dovetail
```

## Health Checks

### Kubernetes Probes
Configure liveness and readiness probes in your pod spec.

```yaml
livenessProbe:
  httpGet:
    path: /health
    port: 3379
  initialDelaySeconds: 10
  periodSeconds: 10
readinessProbe:
  httpGet:
    path: /health
    port: 3379
  initialDelaySeconds: 5
  periodSeconds: 5
```

### Load Balancer Checks
Use HTTP checks if possible. For HAProxy:

```
backend dovetail
    option httpchk GET /health
    http-check expect string true
    server dovetail1 10.0.0.1:3379 check
```

## Alerting Recommendations

### Critical Alerts
*   **Health check failing**: Server is unresponsive.
*   **PostgreSQL connection error**: Database is unavailable.
*   **High error rate**: Sudden spike in failed requests.
*   **Out of memory**: Process is approaching memory limits.

### Warning Alerts
*   **Slow requests**: Latency consistently over 1 second.
*   **High goroutine count**: Indicates a potential leak.
*   **Connection pool full**: Database connections are nearing the limit.

## Debugging

### Slow Operations
Dovetail logs any operation taking longer than 250ms with a "slow operation" message.

### Memory Analysis
If memory usage is high, capture a heap profile and analyze it with `pprof`.

```bash
go tool pprof -top heap.pprof
```

### Connection Issues
Check logs for "connection refused" or "postgres" errors. Ensure your DSN is correct and the database is reachable from the Dovetail instance.
