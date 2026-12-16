---
sidebar_position: 3
title: Kubernetes Integration
---

# Kubernetes Integration

Use Dovetail as an external etcd-compatible endpoint for kube-apiserver or K3s. The repository's `docker-compose.k8s.yml` and `docker-compose.k3s.yml` show how each control plane connects over mTLS. The [local verification](#local-verification) steps run these stacks with PostgreSQL.

## Pointing kube-apiserver and K3s at Dovetail

Start PostgreSQL and Dovetail before the control plane. The endpoint must be reachable and resolvable during bootstrap, before the new cluster has DNS or Service routing. The Compose examples use `dovetail-server` on the shared Docker network. Elsewhere, substitute a reachable address covered by the server certificate and mount the CA certificate, client certificate and client key in the control-plane container.

Add these arguments to **kube-apiserver**:

```text
--etcd-servers=https://dovetail-server:3379
--etcd-cafile=/etc/dovetail/certs/ca.crt
--etcd-certfile=/etc/dovetail/certs/client.crt
--etcd-keyfile=/etc/dovetail/certs/client.key
```

For **K3s**, add these arguments to `k3s server`:

```text
--datastore-endpoint=https://dovetail-server:3379
--datastore-cafile=/etc/dovetail/certs/ca.crt
--datastore-certfile=/etc/dovetail/certs/client.crt
--datastore-keyfile=/etc/dovetail/certs/client.key
```

See [TLS & Security](tls-security.md) for server configuration. Use an independent store for each Kubernetes cluster.

## Kubernetes Probes

Use `/livez` for process liveness. For [leader-only routing](/admin-guide/deployment#load-balancer-configuration), have the load balancer probe `/readyz` on each pod directly. A healthy follower returns 503 on `/readyz`. Using it as Pod readiness in a two-replica Deployment leaves one replica NotReady and can stall rolling updates.

The plaintext example below uses listener availability for Pod readiness so the Service can route to both replicas. Followers forward writes to the leader.

```yaml
livenessProbe:
  httpGet: { path: /livez, port: 3379 }
  initialDelaySeconds: 10
  periodSeconds: 10
readinessProbe:
  httpGet: { path: /livez, port: 3379 }
  initialDelaySeconds: 5
  periodSeconds: 5
```

With TLS on, port 3379 uses TLS for everything, so add `scheme: HTTPS` to `httpGet`. With `--client-cert-auth`, the kubelet cannot present a client certificate and the TLS handshake fails, so use a `tcpSocket` probe instead:

```yaml
livenessProbe:
  tcpSocket: { port: 3379 }
  initialDelaySeconds: 10
  periodSeconds: 10
readinessProbe:
  tcpSocket: { port: 3379 }
  initialDelaySeconds: 5
  periodSeconds: 5
```

Neither probe establishes database readiness. Check actual API operations separately.

## Manual Deployment

These example manifests run Dovetail in an **existing** hosting cluster. Use `kubectl` with permission to create the resources in one namespace. Provide a reachable PostgreSQL database, a role with DDL privileges in `public`, and an image containing both `/dovetail` and `/dovetail-ctl`. Pin the same image version for the Job and Deployment.

The example uses plaintext client and peer listeners on an isolated IPv4 network. Restrict access to both ports before deploying. To use the HTTPS control-plane flags above, mount certificates, add the [mTLS flags](tls-security.md#mutual-tls-mtls), and switch to the TCP probes above. A `ClusterIP` is reachable only where the hosting cluster's Service network is routed.

### Secret for PostgreSQL DSN

Replace the connection details and apply this Secret first. The example requires PostgreSQL to accept TLS connections.

```yaml
apiVersion: v1
kind: Secret
metadata:
  name: dovetail-secrets
type: Opaque
stringData:
  postgres-dsn: postgres://user:password@postgres-host:5432/dovetail?sslmode=require
```

### Initialize the Database

A new database must be set up once before Dovetail will start. Run
`dovetail-ctl db fencing-init` as a one-off Job before the first deploy. Do
not run it as an initContainer: it must run with every Dovetail process and other writer stopped. `--confirm-offline` is your confirmation, not a check. Existing fencing metadata is validated rather than reset. See
[Revision Fencing](../operations/revision-fencing.md) for details.

```yaml
apiVersion: batch/v1
kind: Job
metadata:
  name: dovetail-fencing-init
spec:
  backoffLimit: 0
  template:
    spec:
      restartPolicy: Never
      containers:
      - name: fencing-init
        image: ghcr.io/azure/dovetail:latest
        command: ["/dovetail-ctl"]
        args:
          - db
          - fencing-init
          - --confirm-offline
          - --dsn=$(DOVETAIL_POSTGRES_DSN)
        env:
        - name: GOLANG_PROTOBUF_REGISTRATION_CONFLICT
          value: warn
        - name: DOVETAIL_POSTGRES_DSN
          valueFrom:
            secretKeyRef:
              name: dovetail-secrets
              key: postgres-dsn
```

Apply the Job, then wait for successful completion before creating the Deployment:

```bash
kubectl wait --for=condition=complete job/dovetail-fencing-init --timeout=5m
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
  replicas: 2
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
          - --grpc-address=$(POD_IP):50051
          - --mem-limit=858993459   # about 80% of the 1Gi memory limit
        ports:
        - containerPort: 3379
          name: client
        - containerPort: 50051
          name: peer
        env:
        - name: POD_IP
          valueFrom:
            fieldRef:
              fieldPath: status.podIP
        - name: DOVETAIL_POSTGRES_DSN
          valueFrom:
            secretKeyRef:
              name: dovetail-secrets
              key: postgres-dsn
        livenessProbe:
          httpGet: { path: /livez, port: 3379 }
          initialDelaySeconds: 10
          periodSeconds: 10
        readinessProbe:
          httpGet: { path: /livez, port: 3379 }
          initialDelaySeconds: 5
          periodSeconds: 5
        resources:
          requests: { cpu: 100m, memory: 256Mi }
          limits:   { cpu: 1000m, memory: 1Gi }
```

Notes on this manifest:

- The two replicas provide redundancy, not independent write capacity. Plan [PostgreSQL availability](/admin-guide/postgresql#high-availability) separately. One pod is the leader for revisions and the other forwards KV writes to it on `--grpc-address`. Each pod uses its own IP because the default `127.0.0.1:50051` is unreachable from other pods.
- Set `--postgres-max-connections` per pod to fit the database connection budget, including extra pods during a rolling update.
- Port 50051 has no authentication unless both `--client-cert-auth` and `--trusted-ca-key` are set. Use a NetworkPolicy so only Dovetail pods can reach it. See [TLS & Security](/admin-guide/tls-security#intra-cluster-tls).
- The automatic Go memory limit is never lower than 6 GiB. In a smaller container, set `--mem-limit` to about 80% of the container memory limit, as shown. Otherwise the pod can be OOM-killed.
- The probes above are for a server without TLS. See [Kubernetes Probes](#kubernetes-probes) for TLS.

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

For separate stores, give each its own database, Secret, Job, Deployment and Service. Use distinct namespaces or unique names and selectors. See [Namespace Management](namespace-management.md).

## Local Verification

From a repository checkout, use a disposable Linux Docker environment with Compose v2 (`--wait`), Make, Go 1.27.2 or later to build `dovetail-ctl`, curl and standard shell tools. K3s requires privileged containers. Install `kubectl` for the manual checks. Free host ports `3379`, `50051`, `5432`, `6060` and the control-plane ports (`6444` for kubeadm or `6443` and `6444` for K3s). Run only one control plane against the database at a time.

Run `make e2e-kubeadm` or `make e2e-k3s` to generate certificates, build the image, start the stacks, check the API and tear down. These targets remove test volumes. The separate `.github/workflows/kubernetes-compat.yml` matrix targets kubeadm v1.35.8, v1.36.4 and v1.37.0, with `EtcdRangeStream` both enabled and disabled on v1.37.0.

To leave the cluster running for inspection, start with fresh test volumes:

```bash
mkdir -p kubeconfig
make _e2e-certs
docker compose -f docker-compose.dovetail.yml up -d --build --wait
curl -fsS --http1.1 --cacert ./certs/ca.crt --cert ./certs/client.crt \
  --key ./certs/client.key https://localhost:3379/health
```

`make _e2e-certs` skips generation if `./certs/ca.crt` exists. Check for matching `ca`, `server` and `client` certificate/key pairs. The Dovetail stack runs the offline `fencing-init` service before starting the server.

Choose one file, start the control plane and wait for `./kubeconfig/config` to be written and the API to respond:

```bash
stack=docker-compose.k8s.yml  # or docker-compose.k3s.yml
docker compose -f "$stack" up -d
kubectl --kubeconfig=./kubeconfig/config get ns default
```

The kubeadm stack runs control-plane components without worker nodes. For K3s, also run `kubectl --kubeconfig=./kubeconfig/config get nodes`. Before switching flavors or repeating the run, remove both stacks and their test data:

```bash
docker compose -f "$stack" down -v
docker compose -f docker-compose.dovetail.yml down -v
```

## Diagnosing gRPC connection-age NotReady

Dovetail configures gRPC connection rotation with `--grpc-max-connection-age`
(default `1h`) and `--grpc-max-connection-age-grace` (default `5m`; see
[Configuration](/admin-guide/configuration)). The diagnostic below checks
whether watches recover and nodes stay ready across rotations.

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
