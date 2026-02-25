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

Sending `SIGUSR2` triggers an immediate compaction at the current revision (see [Maintenance](maintenance.md)).

## Key Metrics

### Application Metrics
Monitor these indicators to track Dovetail's health.

| Metric | Source |
|:---|:---|
| Request Latency | Logs (look for "slow operation" \> 250ms) |
| Active Connections | Process inspection |
| Goroutine Count | pprof endpoint |
| Watch Subscriptions | Application state |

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
