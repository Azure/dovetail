dovetail  ![License MIT](https://img.shields.io/badge/license-MIT-blue.svg)
=============

Dovetail is a scalable, multi-tenant, Etcd compatible key/value store built on top of PostgreSQL.

It is a replacement for Etcd that allows for hosting multiple etcd instances within the same cluster and/or scaling past
the current limits of Etcd.

It currently supports:

* Etcd v3 API compatible for Key Value, Watch and Lease APIs.
* Supports larger number of etcd clients (Get/Put/Txn/Watch) (1000+)
* Larger database sizes (8 GB+)
* Large Kubernetes clusters (100k nodes, Millions of resources)
* Higher throughput per cluster (scales with PostgreSQL capacity)
* TLS Auth with client, server and CA certificates

### Why Dovetail?

Dovetail was created to address the complexity of running and scaling thousands of etcd clusters. Kubernetes depends on
Etcd for control plane operations. While Etcd has been highly tuned to scale to tens of thousands of transactions per
second,
it can still struggle with larger Kubernetes clusters (5000+ nodes, 100k+ resources, many watchers, etc.). This
sometimes requires separating events, leases, CRDs, etc.. into separate cluster, utilizing faster Disks, and adjusting
other tuning knobs
in Etcd.

Running large Kubernetes clusters is one area where Etcd limits are stressed, but other problems stem from having to run
many Kubernetes clusters (thousands). Running thousands of clusters requires significant automation to ensure peers can
be replaced, backup/restore is handled correctly as well as adequate monitoring and tuning to ensure nodes have
sufficient CPU and Disk IOPS available. Since Etcd requires at least 3 nodes, and 5 is preferred for production
workloads, there can be a lot of wasted CPU, Memory and Disk IOPS if every cluster is given dedicated resources.

Dovetail aims to address these issues by providing an Etcd compatible API on top of PostgreSQL. PostgreSQL is a mature,
well-understood database that supports snapshot isolation and is designed to be easy to operate. By utilizing a
multi-tenant design, large-scale efficiencies can be obtained more easily than running many single-tenant instances.

Finally, dovetail will hopefully allow organizations to stand up their own internal "Etcd Service" to allow other
services to take advantage of Etcds well-known API without having to run etcd themselves.

### How Does It Work?

There are two architectural layers to dovetail. The first is a PostgreSQL database that stores underlying state. The
second is a stateless set of dovetail processes. The dovetail process serves the Etcd API using a combination of
in-memory data structures (radix tree, b-tree), lock-free update protocols and various in-memory and on-disk caching
to achieve high performance and consistent resource usage.

Dovetail uses PostgreSQL for:

1. Storing Key/Value data ordered by Key
2. Storing revision history
3. Watching notifications

Dovetail processes handle the Etcd API to clients.

Operationally, the PostgreSQL tier is sized and scaled to support higher transaction workloads and/or data sizes. The
dovetail layer is scaled to support more Etcd clients. The current implementation leverages a leader model that already
exceeds current performance targets, but changes are planned to support a scale out model where all peers can serve
strongly-consistent reads and writes.

## Contributing

To ensure compatibilty with etcd, we run the same tests against etcd and dovetail.

```bash
# Run the unit tests
$ go test -short .

# Run the E2E tests with local dovetail/postgres cluster
$ go test .

# Run the E2E tests against a local etcd cluster
$ ETCD=1 go test .
```

## Running Dovetail

Dovetail provides Docker Compose configurations for different use cases:

### 1. Standalone Dovetail Cluster (`docker-compose.dovetail.yml`)

This configuration runs a complete Dovetail cluster with PostgreSQL backend for testing and development.

**Services:**

- **PostgreSQL**: Database backend (port 5432)
- **Dovetail**: Etcd-compatible API server (port 3379)

**To run:**

```bash
$ docker-compose -f docker-compose.dovetail.yml up -d
```

**Access Dovetail:**

```bash
# Using etcdctl
$ etcdctl --endpoints 127.0.0.1:3379 put mykey myvalue
$ etcdctl --endpoints 127.0.0.1:3379 get mykey

# Using curl
$ curl -X PUT http://127.0.0.1:3379/v3/kv/put -d '{"key":"bXlrZXk=","value":"bXl2YWx1ZQ=="}'
```

**Stop the cluster:**

```bash
$ docker-compose -f docker-compose.dovetail.yml down
```

### 2. K3s with Dovetail Backend (`docker-compose.k3s.yml`)

This configuration demonstrates using Dovetail as the etcd replacement for a K3s Kubernetes cluster.

**Requirements:** First run the Dovetail cluster (see above).

**Services:**

- **K3s Server**: Kubernetes control plane using Dovetail as datastore (ports 6443, 6444)
- **K3s Agent**: Optional worker node
- **Kubeconfig Setup**: Generates kubeconfig files for external access

**To run:**

```bash
# Start Dovetail first
$ docker-compose -f docker-compose.dovetail.yml up -d

# Then start K3s cluster
$ docker-compose -f docker-compose.k3s.yml up -d
```

**Access the Kubernetes cluster:**

```bash
# Wait for kubeconfig generation (may take 1-2 minutes)
$ ls kubeconfig/
config  config-alt  kubeconfig.yaml

# Use kubectl with generated kubeconfig
$ kubectl --kubeconfig=kubeconfig/config get nodes
$ kubectl --kubeconfig=kubeconfig/config get pods -A

# Or set KUBECONFIG environment variable
$ export KUBECONFIG=$(pwd)/kubeconfig/config
$ kubectl get nodes
```

**Kubeconfig files:**

- `kubeconfig/config`: Uses localhost:6443 (standard port)
- `kubeconfig/config-alt`: Uses localhost:6444 (alternative port)
- `kubeconfig/kubeconfig.yaml`: Original from K3s (internal networking)

**Stop the cluster:**

```bash
$ docker-compose -f docker-compose.k3s.yml down
$ docker-compose -f docker-compose.dovetail.yml down
```

### 3. Full Kubernetes with Dovetail Backend (`docker-compose.k8s.yml`)

This configuration runs a complete Kubernetes control plane using Dovetail as the etcd replacement, demonstrating
enterprise-grade Kubernetes with Dovetail.

**Requirements:** First run the Dovetail cluster (see above).

**Services:**

- **K8s Init**: Certificate generation and kubeconfig setup
- **Kube API Server**: Kubernetes API server (port 6444)
- **Kube Controller Manager**: Kubernetes controller manager (port 10257)
- **Kube Scheduler**: Kubernetes scheduler (port 10259)

**To run:**

```bash
# Start Dovetail first
$ docker-compose -f docker-compose.dovetail.yml up -d

# Then start Kubernetes control plane
$ docker-compose -f docker-compose.k8s.yml up -d
```

**Access the Kubernetes cluster:**

```bash
# Wait for initialization to complete (may take 2-3 minutes)
$ docker-compose -f docker-compose.k8s.yml logs k8s-init

# Use kubectl with generated kubeconfig
$ kubectl --kubeconfig=kubeconfig/config get componentstatuses
$ kubectl --kubeconfig=kubeconfig/config get nodes

# Or set KUBECONFIG environment variable
$ export KUBECONFIG=$(pwd)/kubeconfig/config
$ kubectl get componentstatuses
```

**Note:** This setup provides only the control plane. To run workloads, you'll need to add worker nodes (kubelets)
separately.

**Stop the cluster:**

```bash
$ docker-compose -f docker-compose.k8s.yml down
$ docker-compose.dovetail.yml down
```

## Quick Start

For a simple test setup:

```bash
# 1. Start Dovetail
$ docker-compose -f docker-compose.dovetail.yml up -d

# 2. Test etcd compatibility
$ etcdctl --endpoints 127.0.0.1:3379 put test-key test-value
$ etcdctl --endpoints 127.0.0.1:3379 get test-key

# 3. (Optional) Start K3s with Dovetail backend
$ docker-compose -f docker-compose.k3s.yml up -d

# 4. (Optional) Test Kubernetes
$ kubectl --kubeconfig=kubeconfig/config get nodes

# 5. Cleanup
$ docker-compose -f docker-compose.k3s.yml down  # if started
$ docker-compose -f docker-compose.dovetail.yml down
```

To run a local dovetail cluster, run the following commands:

```bash
$ ./test/run-local.sh
```

You can then access it via:

```bash
$ etcdctl --endpoints 127.0.0.1:3379 ...
```
