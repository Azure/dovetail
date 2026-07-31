---
sidebar_position: 3
title: Kubernetes Integration
---

# Kubernetes Integration

Dovetail is designed to act as the etcd-compatible backend for Kubernetes clusters. On Kubernetes, the recommended path is the [dovetail-operator](https://github.com/Azure/dovetail-operator) running against a PostgreSQL backend &mdash; either a managed service or a [CloudNativePG](https://cloudnative-pg.io/) cluster in the same Kubernetes cluster. This is the most direct supported path for production.

A hand-rolled `Deployment` is also supported and is documented as an advanced fallback at the end of this page.

## Overview

The operator-first model is built around two custom resources:

- **`DovetailCluster`** &mdash; one per tenant. Each tenant gets its own set of Dovetail pods and (optionally) its own schema/user on a shared PostgreSQL backend.
- **`PostgresInstance`** &mdash; a reference to an existing PostgreSQL endpoint (for example, a CloudNativePG `Cluster` Service, or a managed Postgres server) that one or more `DovetailCluster`s can share.

For backend choice and trade-offs (managed Postgres, CloudNativePG, distributed Postgres-wire engines), see [PostgreSQL > Overview](/admin-guide/postgresql) and [PostgreSQL > Distributed PostgreSQL Compatibility](/admin-guide/postgresql#distributed-postgresql-compatibility).

## Prerequisites

- A Kubernetes cluster (any conformant distribution).
- `cert-manager` installed, if you want the operator to issue TLS certificates automatically.
- A PostgreSQL backend reachable from the cluster. The simplest options are:
  - **Managed PostgreSQL** &mdash; Azure Database for PostgreSQL Flexible Server, AWS RDS, or Google Cloud SQL.
  - **CloudNativePG** &mdash; a Kubernetes-native PostgreSQL operator.

## Installing CloudNativePG (optional)

If you do not have a managed Postgres backend, install CloudNativePG and create a `Cluster` resource. See the [CloudNativePG documentation](https://cloudnative-pg.io/documentation/) for the canonical install and `Cluster` examples. The resulting Service (typically `<cluster>-rw.<ns>.svc`) is what `DovetailCluster` will connect to.

## Installing dovetail-operator

Follow the install instructions in the [dovetail-operator README](https://github.com/Azure/dovetail-operator#installation). Once the operator is running, you can create `PostgresInstance` and `DovetailCluster` resources.

## Skeleton Manifests

The samples below are illustrative only &mdash; refer to the operator's [`config/samples/`](https://github.com/Azure/dovetail-operator/tree/main/config/samples) directory for the authoritative, up-to-date schema and additional fields.

### Shared PostgresInstance

Define a reusable backend that multiple tenants can share. The admin secret lives in the operator namespace (default `dovetail-system`).

```yaml
apiVersion: dovetail.azure.com/v1alpha1
kind: PostgresInstance
metadata:
  name: shared-pg
spec:
  host: my-pg-cluster-rw.cnpg.svc   # CNPG Service or managed-PG hostname
  port: 5432
  sslMode: require
  adminCredentialsRef: shared-pg-admin-creds
  defaultDatabase: postgres
```

### Per-tenant DovetailCluster (shared backend)

One `DovetailCluster` per tenant; the operator provisions the per-tenant schema and user on the shared `PostgresInstance`.

```yaml
apiVersion: dovetail.azure.com/v1alpha1
kind: DovetailCluster
metadata:
  name: tenant-acme
  namespace: dovetail
spec:
  image: ghcr.io/azure/dovetail:latest
  postgres:
    provider: shared
    shared:
      instanceRef: shared-pg
  tls:
    mode: auto
  expose:
    serviceType: ClusterIP
```

### Per-tenant DovetailCluster (external/dedicated backend)

For strongest blast-radius isolation, give a tenant its own backend (managed PG, dedicated CNPG cluster, etc.) via `provider: external`. See the [external sample](https://github.com/Azure/dovetail-operator/blob/main/config/samples/dovetailcluster_sample.yaml) for the full spec.

## Per-Tenant Isolation Patterns

Dovetail's per-namespace schema model (see [Data Isolation](/concepts/namespaces)) composes naturally with `DovetailCluster`:

- **Shared backend, schema-per-tenant** &mdash; one `PostgresInstance`, one `DovetailCluster` per tenant. Lowest cost, light isolation. The operator owns schema/user lifecycle.
- **Dedicated backend per tenant** &mdash; one `PostgresInstance` (or `provider: external`) per tenant. Strongest blast-radius isolation; appropriate for noisy-neighbor-sensitive or regulated tenants.
- **Schema-based sharding** &mdash; for very large tenants, see [Data Isolation > Scaling](/concepts/namespaces#scaling) and the Citus notes in [Distributed PostgreSQL Compatibility](/admin-guide/postgresql#distributed-postgresql-compatibility).

## Pointing kube-apiserver and K3s at Dovetail

The operator exposes each `DovetailCluster` via a Service. Point your Kubernetes control plane at that Service on port `3379`.

**kubeadm:**

```bash
kube-apiserver \
  --etcd-servers="http://<dovetailcluster-service>.<namespace>.svc:3379" \
  ...
```

**K3s:**

```bash
curl -sfL https://get.k3s.io | sh -s - server \
  --datastore-endpoint="http://<dovetailcluster-service>.<namespace>.svc:3379"
```

For TLS, configure the appropriate `--etcd-cafile`/`--etcd-certfile`/`--etcd-keyfile` flags (kubeadm) using the certs issued by the operator. See [TLS & Security](/admin-guide/tls-security).

## Kubernetes Probes

Dovetail exposes a `/health` HTTP endpoint on the same port as gRPC (multiplexed). It returns `{"health":"true"}` when the server is running.

```yaml
livenessProbe:
  httpGet: { path: /health, port: 3379 }
  initialDelaySeconds: 10
  periodSeconds: 10
readinessProbe:
  httpGet: { path: /health, port: 3379 }
  initialDelaySeconds: 5
  periodSeconds: 5
```

The operator wires these probes into the managed Pods automatically.

## Manual Deployment (advanced)

If you cannot run the operator &mdash; for example, restricted-cluster environments or air-gapped clusters &mdash; you can deploy Dovetail with plain manifests. This path is supported but is not the recommended production posture: you are responsible for schema bootstrap, tenant lifecycle, and certificate rotation.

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

### Deployment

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
        image: ghcr.io/azure/dovetail:latest
        args:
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
          httpGet: { path: /health, port: 3379 }
          initialDelaySeconds: 10
          periodSeconds: 10
        readinessProbe:
          httpGet: { path: /health, port: 3379 }
          initialDelaySeconds: 5
          periodSeconds: 5
        resources:
          requests: { cpu: 100m, memory: 256Mi }
          limits:   { cpu: 1000m, memory: 1Gi }
```

### Service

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

For multi-tenant manual setups, deploy one such `Deployment`+`Service` per tenant with a tenant-specific `--postgres-dsn`, and provision the schema/user manually following [Namespace Management](/admin-guide/namespace-management).

## Local Verification

You can test these integrations locally using the provided Docker Compose files. **Pick one** Kubernetes flavor &mdash; only K3s _or_ kubeadm may run against Dovetail at a time, since both publish a control plane on the same shared `dovetail-net` network.

1.  **Start Dovetail**: `docker compose -f docker-compose.dovetail.yml up -d`
2.  **Start Kubernetes (choose one)**:
    - K3s: `docker compose -f docker-compose.k3s.yml up -d`
    - kubeadm: `docker compose -f docker-compose.k8s.yml up -d`

Once started, use the generated kubeconfig to access your cluster.

```bash
export KUBECONFIG=$(pwd)/kubeconfig/config
kubectl get nodes
```

Tear down with `docker compose -f <file> down -v` (always pass `-v` to remove volumes) before switching flavors or re-running.

## Diagnosing gRPC connection-age NotReady

Dovetail gracefully retires each client gRPC connection after
`--grpc-max-connection-age` (default `1h`, see
[Configuration](/admin-guide/configuration)). When the `kube-apiserver` etcd
client's connection is rotated, its watches are re-established. If that
reconnection misbehaves at scale, nodes can drift to `NotReady`.

To reproduce and investigate this locally, a **manual, opt-in** diagnostic boots
a real kubeadm control plane plus three worker kubelets backed by Dovetail with a
**shortened** connection age (minutes instead of an hour), then soaks the cluster
across several rotation windows while monitoring node readiness and Dovetail's
connection/watch metrics:

```bash
# Short-age reproduction (default: age=2m, grace=30s, ~12m soak)
make e2e-kubeadm-watch-rotation

# A/B: short-age run followed by a control run with rotation disabled
MODE=both make e2e-kubeadm-watch-rotation

# Strict A/B acceptance: both scenarios must pass all health assertions
STRICT=1 MODE=both make e2e-kubeadm-watch-rotation
```

The harness (`scripts/test-kubeadm-watch-rotation.sh`) pins the Dovetail source
revision (`HEAD`, expected to equal `origin/main`), requires a minimum number of
observed connection rotations before drawing a conclusion, and reports
`REPRODUCED`, `NOT_REPRODUCED`, or `INCONCLUSIVE`. A machine-readable summary and
diagnostics (node descriptions, leases, events, Dovetail metrics, and per-node
logs) are written under `./.kubeadm-watch-out/`.

With `STRICT=1`, `MODE=both` is required and both the short-age and control
scenarios must report `NOT_REPRODUCED`; `REPRODUCED` and `INCONCLUSIVE` both fail
the command. The short-age run must observe at least `MIN_ROTATIONS` rotations
(the rotation-disabled control is exempt), with no sustained `NotReady`, API
failure threshold, unexpected monitored-container exit, or zero active-watcher
sample.
After the final observed rotation, active watchers must return to at least their
post-readiness baseline for three consecutive polls within 30 seconds. Each JSON
summary records the active-watcher baseline, minimum, final value, and recovery
duration (`watch_recovery_seconds`, or `null` when no rotation occurred or
recovery was not established).

Tunable via environment variables — for example `AGE`, `GRACE`, `SOAK_DURATION`,
`POLL_INTERVAL`, `SUSTAINED_NOTREADY`, and `MIN_ROTATIONS`. This test is heavy and
privileged (containerd + kubelet run inside the node containers), requires a Linux
host, and is **not** part of the standard e2e suite. It does not change Dovetail's
shipped default connection age; the short value is applied only through the
`docker-compose.dovetail-watch.yml` overlay.
