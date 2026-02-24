# Monitoring

This document covers monitoring and observability for Dovetail.

## Health Endpoints

### Health Check

```
GET /health
```

Returns `OK` if the server is healthy, or an error message if not.

```bash
curl http://localhost:3379/health
# OK
```

Use for:
- Load balancer health checks
- Kubernetes liveness probes
- Container orchestration health checks

### Version Endpoint

```
GET /version
```

Returns version information in JSON format:

```bash
curl http://localhost:3379/version
# {"etcdserver":"3.5.0","etcdcluster":"3.5.0"}
```

## Profiling

Dovetail exposes pprof endpoints on a separate port (default: 6060, localhost only).

### Available Profiles

| Endpoint | Description |
|----------|-------------|
| `/debug/pprof/profile` | CPU profile (30s default) |
| `/debug/pprof/heap` | Memory allocation profile |
| `/debug/pprof/goroutine` | Goroutine stack traces |
| `/debug/pprof/block` | Blocking operations |
| `/debug/pprof/mutex` | Mutex contention |
| `/debug/pprof/threadcreate` | Thread creation |

### Usage

```bash
# Interactive CPU profile
go tool pprof http://localhost:6060/debug/pprof/profile?seconds=30

# Download heap profile
curl -o heap.pprof http://localhost:6060/debug/pprof/heap
go tool pprof heap.pprof

# View goroutines in browser
curl http://localhost:6060/debug/pprof/goroutine?debug=2

# Flame graph (requires graphviz)
go tool pprof -http=:8080 http://localhost:6060/debug/pprof/profile
```

## Logging

### Log Levels

| Level | Description |
|-------|-------------|
| `DEBUG` | Detailed debugging information |
| `INFO` | Normal operational messages |
| `WARN` | Warning conditions |
| `ERROR` | Error conditions |

### Log Format

Logs are output in structured JSON format:

```json
{"time":"2024-01-15T10:30:00.000000Z","level":"INFO","msg":"Server listening","port":"3379","namespace":"default"}
```

### Runtime Log Level Change

Change log level without restarting:

```bash
# Increase verbosity (to DEBUG)
kill -USR1 $(pidof dovetail)

# Decrease verbosity (to INFO)
kill -USR2 $(pidof dovetail)
```

### Log Configuration

Set initial log level via environment variable:

```bash
export LOG_LEVEL=DEBUG
dovetail --namespace=default --postgres-dsn="..."
```

## Key Metrics

### Application Metrics

Monitor these key aspects of Dovetail:

| Metric | Description | Source |
|--------|-------------|--------|
| Request latency | Time to process requests | Logs (slow ops > 250ms) |
| Active connections | gRPC connections | Process inspection |
| Goroutine count | Running goroutines | pprof |
| Memory usage | Heap allocation | pprof |
| Watch count | Active watch subscriptions | Application state |

### PostgreSQL Metrics

| Metric | Description | Query |
|--------|-------------|-------|
| Connection count | Active connections | `SELECT count(*) FROM pg_stat_activity` |
| Transaction rate | Commits per second | `pg_stat_database.xact_commit` |
| Query duration | Query execution time | `pg_stat_statements` |
| Table size | Data storage | `pg_total_relation_size()` |
| Index usage | Index effectiveness | `pg_stat_user_indexes` |

### System Metrics

| Metric | Description |
|--------|-------------|
| CPU usage | Process CPU consumption |
| Memory usage | RSS and heap size |
| Disk I/O | Cache read/write operations |
| Network I/O | gRPC traffic |

## Monitoring Stack

### Prometheus + Grafana

While Dovetail doesn't expose native Prometheus metrics, you can monitor via:

1. **PostgreSQL Exporter**: Monitor database metrics
2. **Process Exporter**: Monitor Dovetail process metrics
3. **Blackbox Exporter**: Monitor health endpoint

Example Prometheus configuration:

```yaml
scrape_configs:
  # PostgreSQL metrics
  - job_name: 'postgres'
    static_configs:
      - targets: ['postgres-exporter:9187']

  # Process metrics
  - job_name: 'process'
    static_configs:
      - targets: ['process-exporter:9256']

  # Health endpoint probe
  - job_name: 'dovetail-health'
    metrics_path: /probe
    params:
      module: [http_2xx]
    static_configs:
      - targets:
        - http://dovetail:3379/health
    relabel_configs:
      - source_labels: [__address__]
        target_label: __param_target
      - source_labels: [__param_target]
        target_label: instance
      - target_label: __address__
        replacement: blackbox-exporter:9115
```

### Log Aggregation

Send logs to a centralized logging system:

**Docker/Kubernetes:**
```yaml
services:
  dovetail:
    logging:
      driver: "json-file"
      options:
        max-size: "100m"
        max-file: "5"
```

**Fluent Bit:**
```ini
[INPUT]
    Name              tail
    Path              /var/log/dovetail/*.log
    Parser            json

[OUTPUT]
    Name              elasticsearch
    Host              elasticsearch
    Port              9200
    Index             dovetail
```

## Health Checks

### Kubernetes Probes

```yaml
apiVersion: v1
kind: Pod
spec:
  containers:
  - name: dovetail
    livenessProbe:
      httpGet:
        path: /health
        port: 3379
      initialDelaySeconds: 10
      periodSeconds: 10
      failureThreshold: 3
    readinessProbe:
      httpGet:
        path: /health
        port: 3379
      initialDelaySeconds: 5
      periodSeconds: 5
      failureThreshold: 3
```

### Load Balancer Health Check

Configure TCP or HTTP health checks:

**HAProxy:**
```
backend dovetail
    option httpchk GET /health
    http-check expect string OK
    server dovetail1 10.0.0.1:3379 check
```

**AWS ALB:**
```
Health check path: /health
Expected response: 200
Interval: 30 seconds
Timeout: 5 seconds
```

## Alerting Recommendations

### Critical Alerts

| Condition | Description | Action |
|-----------|-------------|--------|
| Health check failing | Server unresponsive | Investigate immediately |
| PostgreSQL connection error | Database unavailable | Check PostgreSQL status |
| High error rate | Many failed requests | Check logs for errors |
| Out of memory | Process killed | Increase resources |

### Warning Alerts

| Condition | Description | Action |
|-----------|-------------|--------|
| Slow requests | Latency > 1s | Investigate bottleneck |
| High goroutine count | > 10,000 goroutines | Check for leaks |
| PostgreSQL connection pool full | Near max connections | Increase pool size |
| Disk cache full | Cache directory full | Increase cache size |

### Example Alert Rules (Prometheus)

```yaml
groups:
- name: dovetail
  rules:
  - alert: DovetailHealthCheckFailing
    expr: probe_success{job="dovetail-health"} == 0
    for: 1m
    labels:
      severity: critical
    annotations:
      summary: "Dovetail health check failing"

  - alert: PostgreSQLConnectionsHigh
    expr: pg_stat_activity_count > 400
    for: 5m
    labels:
      severity: warning
    annotations:
      summary: "PostgreSQL connections approaching limit"
```

## Debugging

### Slow Operations

Dovetail logs operations that take longer than 250ms:

```json
{"level":"WARN","msg":"slow operation","duration":"523ms","operation":"Range","key":"/foo"}
```

### Connection Issues

Check for connection-related errors in logs:

```bash
grep -i "connection" /var/log/dovetail/server.log
grep -i "postgres" /var/log/dovetail/server.log
```

### Memory Analysis

Capture and analyze heap profile:

```bash
# Capture profile
curl -o heap.pprof http://localhost:6060/debug/pprof/heap

# Analyze top memory consumers
go tool pprof -top heap.pprof

# Generate flame graph
go tool pprof -http=:8080 heap.pprof
```

## Next Steps

- [Backup and Recovery](backup.md) - Backup strategies
- [Maintenance](maintenance.md) - Routine maintenance
- [Troubleshooting](troubleshooting.md) - Common issues
