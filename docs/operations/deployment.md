# Deployment

This guide covers deployment patterns for Dovetail.

## Deployment Architecture

### Single Instance

The simplest deployment with one Dovetail instance:

```
┌─────────────┐     ┌─────────────┐     ┌─────────────┐
│   Clients   │────►│  Dovetail   │────►│ PostgreSQL  │
└─────────────┘     └─────────────┘     └─────────────┘
```

Suitable for:
- Development and testing
- Small-scale deployments
- Low-traffic workloads

### Multi-Instance with Load Balancer

Multiple Dovetail instances behind a load balancer:

```
                    ┌─────────────────────┐
                    │    Load Balancer    │
                    │  (TCP port 3379)    │
                    └──────────┬──────────┘
                               │
         ┌─────────────────────┼─────────────────────┐
         │                     │                     │
         ▼                     ▼                     ▼
  ┌─────────────┐       ┌─────────────┐       ┌─────────────┐
  │  Dovetail   │       │  Dovetail   │       │  Dovetail   │
  │  Instance 1 │       │  Instance 2 │       │  Instance 3 │
  └──────┬──────┘       └──────┬──────┘       └──────┬──────┘
         │                     │                     │
         └─────────────────────┼─────────────────────┘
                               │
                               ▼
                    ┌─────────────────────┐
                    │     PostgreSQL      │
                    │  (Primary/Replica)  │
                    └─────────────────────┘
```

Suitable for:
- Production deployments
- High availability requirements
- Horizontal scaling needs

## Single Instance Deployment

### Docker

```bash
docker run -d \
  --name dovetail \
  -p 3379:3379 \
  -e POSTGRES_DSN="postgres://user:pass@host:5432/dovetail?sslmode=disable" \
  dovetail \
  --namespace=default \
  --postgres-dsn="$POSTGRES_DSN"
```

### Docker Compose

```yaml
version: '3.8'
services:
  postgres:
    image: postgres:15
    environment:
      POSTGRES_PASSWORD: postgres
      POSTGRES_DB: dovetail
    volumes:
      - postgres-data:/var/lib/postgresql/data
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U postgres"]
      interval: 5s
      timeout: 3s
      retries: 5

  dovetail:
    image: dovetail:latest
    ports:
      - "3379:3379"
    command:
      - --namespace=default
      - --postgres-dsn=postgres://postgres:postgres@postgres:5432/dovetail?sslmode=disable
    depends_on:
      postgres:
        condition: service_healthy

volumes:
  postgres-data:
```

### Systemd Service

Dovetail ships with a systemd unit and environment file when installed from the
deb/rpm package. All configuration is via `/etc/default/dovetail`:

```bash
# 1. Edit the environment file (at minimum: DOVETAIL_NAMESPACE and DSN)
sudo vim /etc/default/dovetail

# 2. Enable and start
sudo systemctl enable dovetail
sudo systemctl start dovetail

# 3. Check status
sudo systemctl status dovetail
journalctl -u dovetail -f
```

The unit file lives at `/usr/lib/systemd/system/dovetail.service` (vendor
location). To override specific directives without editing the vendor file:

```bash
sudo systemctl edit dovetail
# This creates /etc/systemd/system/dovetail.service.d/override.conf
```

Example override — increase the file descriptor limit:

```ini
[Service]
LimitNOFILE=131072
```

## Multi-Instance Deployment

### Load Balancer Configuration

Dovetail uses gRPC, requiring Layer 4 (TCP) load balancing.

#### HAProxy Example

```
frontend dovetail_front
    bind *:3379
    mode tcp
    default_backend dovetail_back

backend dovetail_back
    mode tcp
    balance roundrobin
    option tcp-check
    server dovetail1 10.0.0.1:3379 check
    server dovetail2 10.0.0.2:3379 check
    server dovetail3 10.0.0.3:3379 check
```

#### NGINX Example

```nginx
stream {
    upstream dovetail {
        server 10.0.0.1:3379;
        server 10.0.0.2:3379;
        server 10.0.0.3:3379;
    }

    server {
        listen 3379;
        proxy_pass dovetail;
        proxy_connect_timeout 1s;
    }
}
```

### Health Checks

Configure health checks to verify instance availability:

```bash
# HTTP health check
curl -f http://dovetail:3379/health

# gRPC health check (using grpcurl)
grpcurl -plaintext dovetail:3379 grpc.health.v1.Health/Check
```

## Kubernetes Deployment

### Deployment Manifest

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: dovetail
  labels:
    app: dovetail
spec:
  replicas: 3
  selector:
    matchLabels:
      app: dovetail
  template:
    metadata:
      labels:
        app: dovetail
    spec:
      containers:
      - name: dovetail
        image: dovetail:latest
        args:
          - --namespace=k8s-datastore
          - --postgres-dsn=$(POSTGRES_DSN)
        ports:
        - containerPort: 3379
          name: client
        env:
        - name: POSTGRES_DSN
          valueFrom:
            secretKeyRef:
              name: dovetail-secrets
              key: postgres-dsn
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
        resources:
          requests:
            cpu: 100m
            memory: 256Mi
          limits:
            cpu: 1000m
            memory: 1Gi
        volumeMounts:
        - name: cache
          mountPath: /var/lib/dovetail/cache
      volumes:
      - name: cache
        emptyDir:
          sizeLimit: 10Gi
```

### Service Manifest

```yaml
apiVersion: v1
kind: Service
metadata:
  name: dovetail
spec:
  selector:
    app: dovetail
  ports:
  - port: 3379
    targetPort: 3379
    name: client
  type: ClusterIP
```

### Secret for PostgreSQL DSN

```yaml
apiVersion: v1
kind: Secret
metadata:
  name: dovetail-secrets
type: Opaque
stringData:
  postgres-dsn: postgres://user:password@postgres-host:5432/dovetail?sslmode=require
```

## Container Configuration

### Resource Recommendations

| Workload | CPU | Memory | Cache Disk |
|----------|-----|--------|------------|
| Light | 0.5 | 512 MB | 5 GB |
| Medium | 1-2 | 1-2 GB | 10 GB |
| Heavy | 2-4 | 2-4 GB | 20 GB |

### Environment Variables

| Variable | Description |
|----------|-------------|
| `DOVETAIL_WRITE_EXECUTORS` | Number of write executors (default: 8) |
| `DOVETAIL_READ_WORKERS` | Number of read workers (default: 4) |
| `DOVETAIL_RANGE_MULTIPLEXER_WORKERS` | Workers for range query multiplexer (default: 4) |
| `DOVETAIL_PROGRESS_INTERVAL` | Interval for watch progress notifications (default: 5s) |
| `DOVETAIL_LOG_LEVEL` | Logging level: DEBUG, INFO, WARN, ERROR (default: INFO) |
| `LOG_LEVEL` | Logging level (legacy; `DOVETAIL_LOG_LEVEL` takes precedence) |

## TLS Configuration

### Server TLS

```bash
dovetail \
  --namespace=default \
  --postgres-dsn="..." \
  --cert-file=/etc/dovetail/server.crt \
  --key-file=/etc/dovetail/server.key
```

### Mutual TLS (mTLS)

```bash
dovetail \
  --namespace=default \
  --postgres-dsn="..." \
  --cert-file=/etc/dovetail/server.crt \
  --key-file=/etc/dovetail/server.key \
  --trusted-ca-file=/etc/dovetail/ca.crt \
  --client-cert-auth
```

### Generating Certificates

Use `dovetail-ctl` to generate TLS certificates:

```bash
# Generate CA
dovetail-ctl tls ca \
  --output-dir=/etc/dovetail/pki

# Generate server certificate
dovetail-ctl tls server \
  --ca-cert=/etc/dovetail/pki/ca.crt \
  --ca-key=/etc/dovetail/pki/ca.key \
  --output-dir=/etc/dovetail/pki \
  --hosts=dovetail.example.com,localhost

# Generate client certificate
dovetail-ctl tls client \
  --ca-cert=/etc/dovetail/pki/ca.crt \
  --ca-key=/etc/dovetail/pki/ca.key \
  --output-dir=/etc/dovetail/pki \
  --cn=my-client
```

## Load Balancing Considerations

### Sticky Sessions

Dovetail does not require sticky sessions—all instances are equivalent.

### Connection Draining

When removing an instance:
1. Remove from load balancer
2. Wait for active connections to complete
3. Stop the instance

### Watch Connections

Watch connections are long-lived. Load balancer timeouts should accommodate this:
- Idle timeout: 1 hour (minimum)
- Connection timeout: 10 seconds

## High Availability

### PostgreSQL HA

Dovetail relies on PostgreSQL for durability. Use PostgreSQL HA solutions:

- **Streaming Replication**: Primary + synchronous standby
- **Patroni**: Automatic failover management
- **Amazon RDS**: Managed PostgreSQL with Multi-AZ
- **Google Cloud SQL**: Managed PostgreSQL with HA

### Dovetail HA

For Dovetail high availability:
1. Deploy multiple instances
2. Use a load balancer with health checks
3. Ensure PostgreSQL is highly available

### Failure Scenarios

| Failure | Impact | Recovery |
|---------|--------|----------|
| Single Dovetail instance | Minimal (other instances serve) | Automatic via health check |
| All Dovetail instances | Service unavailable | Restart instances |
| PostgreSQL primary | Service unavailable | PostgreSQL failover |

## Multi-Tenancy

Deploy multiple namespaces for different workloads:

```
┌─────────────────────────────────────────────────────────────────┐
│                      Load Balancer                               │
└───────────────────────────┬─────────────────────────────────────┘
                            │
    ┌───────────────────────┼───────────────────────────────┐
    │                       │                               │
    ▼                       ▼                               ▼
┌─────────────┐       ┌─────────────┐               ┌─────────────┐
│  Dovetail   │       │  Dovetail   │               │  Dovetail   │
│ namespace:  │       │ namespace:  │               │ namespace:  │
│   prod      │       │  staging    │               │   dev       │
└──────┬──────┘       └──────┬──────┘               └──────┬──────┘
       │                     │                             │
       └─────────────────────┼─────────────────────────────┘
                             │
                             ▼
                    ┌─────────────────┐
                    │   PostgreSQL    │
                    │  (shared DB)    │
                    └─────────────────┘
```

Each namespace:
- Has isolated data
- Requires separate Dovetail instance(s)
- Shares PostgreSQL infrastructure

## Next Steps

- [Configuration Reference](configuration.md) - All configuration options
- [PostgreSQL Requirements](postgresql.md) - Database configuration
- [Monitoring](monitoring.md) - Observability setup
