---
sidebar_position: 3
title: Kubernetes Integration
---

# Kubernetes Integration

Dovetail can act as the backend datastore for Kubernetes clusters. This guide shows how to deploy Dovetail on Kubernetes and integrate it with clusters like K3s or those built with kubeadm.

## Dovetail Operator

The [dovetail-operator](https://github.com/Azure/dovetail-operator) provides a Kubernetes-native model for managing Dovetail and PostgreSQL instances. It automates namespace provisioning, schema creation, and lifecycle management using Custom Resources.

## Kubernetes Deployment

Use these manifests to run Dovetail as a stateless deployment in your cluster.

### Secret for PostgreSQL DSN

Store your database connection string in a Secret.

```yaml
apiVersion: v1
kind: Secret
metadata:
  name: dovetail-secrets
type: Opaque
stringData:
  postgres-dsn: postgres://user:password@postgres-host:5432/dovetail?sslmode=require
```

### Deployment Manifest

This deployment runs three replicas of Dovetail. It uses an `emptyDir` volume for the L2 cache.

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

Expose Dovetail to other components in the cluster.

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

## Kubernetes Probes

Dovetail provides a `/health` HTTP endpoint on the same port as gRPC (multiplexed). It returns `{"health":"true"}` when the server is running.

*   **Liveness Probe**: Restarts the container if the server becomes unresponsive.
*   **Readiness Probe**: Ensures traffic only flows to instances that are ready.

Example probe configuration:

```yaml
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

## Using Dovetail with K3s

K3s can use Dovetail as its external datastore. Start K3s with the `--datastore-endpoint` flag pointing to your Dovetail instance.

```bash
curl -sfL https://get.k3s.io | sh -s - server \
  --datastore-endpoint="http://dovetail-service:3379"
```

The repository includes a `docker-compose.k3s.yml` file that demonstrates this setup.

## Using Dovetail with kubeadm

For kubeadm-based clusters, configure the kube-apiserver to use Dovetail instead of etcd by setting the `--etcd-servers` flag.

```bash
kube-apiserver \
  --etcd-servers="http://dovetail-service:3379" \
  ...
```

You can find a complete control plane example in `docker-compose.k8s.yml`.

## Local Verification

You can test these integrations locally using the provided Docker Compose files. **Pick one** Kubernetes flavor — only K3s _or_ kubeadm may run against Dovetail at a time, since both publish a control plane on the same shared `dovetail-net` network.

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
