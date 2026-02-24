# Introduction

## What is Dovetail?

Dovetail is an etcd-compatible key-value store that uses PostgreSQL as its storage backend. It provides the same gRPC API as etcd, allowing existing etcd clients (including Kubernetes and K3s) to work without modification.

```
┌─────────────────────────────────────────────────────────────────────────┐
│                           Dovetail                                       │
│                                                                         │
│   ┌─────────────────┐                      ┌─────────────────────────┐  │
│   │  etcd Clients   │                      │       PostgreSQL        │  │
│   │                 │◄────── gRPC ────────►│                         │  │
│   │  K3s, kubectl,  │                      │   Durable, scalable     │  │
│   │  etcdctl, etc.  │                      │   storage backend       │  │
│   └─────────────────┘                      └─────────────────────────┘  │
│                                                                         │
│         etcd API compatible              PostgreSQL for persistence     │
└─────────────────────────────────────────────────────────────────────────┘
```

## Problems Dovetail Solves

### etcd Scaling Limitations

etcd is designed for small-scale coordination workloads:

| Limitation | etcd | Dovetail |
|------------|------|----------|
| **Cluster size** | 3-7 nodes (Raft quorum) | Unlimited instances |
| **Storage** | Single machine disk | PostgreSQL (any size) |
| **Write throughput** | Single leader | Any instance can write |
| **Operations** | Embedded database | Leverage PostgreSQL tooling |

### Use Cases

Dovetail is well-suited for:

- **Large-scale Kubernetes**: Clusters with many nodes or objects
- **Multi-tenant platforms**: Multiple namespaces sharing infrastructure
- **Existing PostgreSQL infrastructure**: Organizations already running PostgreSQL
- **Simplified operations**: Teams familiar with PostgreSQL but not etcd

## Key Features

### etcd API Compatibility

Dovetail implements the etcd v3 gRPC API:

- **KV operations**: Put, Get, Delete, Range, Txn
- **Watch**: Real-time event subscriptions with filters
- **Leases**: TTL-based key expiration
- **Transactions**: Compare-and-swap operations

### PostgreSQL Backend

All data is stored in PostgreSQL:

- **ACID transactions**: Full transactional guarantees
- **Familiar tooling**: Use standard PostgreSQL tools
- **Replication**: Leverage PostgreSQL HA solutions
- **Backup/restore**: Use existing PostgreSQL backup strategies

### Horizontal Scaling

```
                     ┌─────────────────────────────────────┐
                     │            Load Balancer            │
                     └───────────────┬─────────────────────┘
                                     │
           ┌─────────────────────────┼─────────────────────────┐
           │                         │                         │
           ▼                         ▼                         ▼
    ┌─────────────┐           ┌─────────────┐           ┌─────────────┐
    │  Dovetail   │           │  Dovetail   │           │  Dovetail   │
    │  Instance   │           │  Instance   │           │  Instance   │
    └──────┬──────┘           └──────┬──────┘           └──────┬──────┘
           │                         │                         │
           └─────────────────────────┼─────────────────────────┘
                                     │
                                     ▼
                           ┌─────────────────┐
                           │   PostgreSQL    │
                           └─────────────────┘
```

- Add more Dovetail instances for capacity
- All instances are stateless and equivalent
- PostgreSQL handles consistency and durability

### Multi-Tenancy

Run multiple independent clusters in a single PostgreSQL database:

```
┌─────────────────────────────────────────────────────────────────────────┐
│                         PostgreSQL Database                              │
│                                                                         │
│  ┌─────────────────┐  ┌─────────────────┐  ┌─────────────────┐         │
│  │   Namespace A   │  │   Namespace B   │  │   Namespace C   │         │
│  │                 │  │                 │  │                 │         │
│  │  K3s Cluster 1  │  │  K3s Cluster 2  │  │  K3s Cluster 3  │         │
│  └─────────────────┘  └─────────────────┘  └─────────────────┘         │
│                                                                         │
│  Isolated data, shared infrastructure                                   │
└─────────────────────────────────────────────────────────────────────────┘
```

## etcd Compatibility

### Supported Operations

| Category | Operations |
|----------|------------|
| **KV** | Put, Range (Get), DeleteRange, Txn, Compact |
| **Watch** | Watch with filters, progress notify, prev_kv |
| **Lease** | LeaseGrant, LeaseRevoke, LeaseKeepAlive, LeaseTimeToLive |
| **Maintenance** | Status, Defragment, Hash |
| **Cluster** | MemberList |

### Protocol Compatibility

- gRPC protocol on port 3379 (configurable)
- HTTP endpoints for health and version
- TLS/mTLS support
- etcdctl works out of the box

### Version Compatibility

Dovetail reports as etcd 3.5.0 for client compatibility:

```bash
$ etcdctl --endpoints=localhost:3379 version
etcdctl version: 3.5.0
API version: 3.5
```

## When to Use Dovetail vs etcd

### Choose Dovetail When:

- You need more than 3-7 cluster nodes
- You want to leverage existing PostgreSQL infrastructure
- You're running multiple Kubernetes clusters
- Your team is more familiar with PostgreSQL operations
- You need larger storage capacity

### Choose etcd When:

- You need strict linearizable consistency
- Your workload fits within etcd's limits
- You're running a standard Kubernetes deployment
- You want a self-contained solution

## Consistency Differences

| Aspect | etcd | Dovetail |
|--------|------|----------|
| **Consistency** | Linearizable (Raft) | Snapshot isolation |
| **Read guarantee** | Read-your-writes (serializable) | Point-in-time snapshot |
| **Watch ordering** | Strict revision order | Strict revision order |

For most Kubernetes workloads, these differences are not observable.

## Quick Example

```bash
# Start Dovetail with PostgreSQL
docker run -d --name postgres \
  -e POSTGRES_PASSWORD=secret \
  postgres:15

docker run -d --name dovetail \
  --link postgres \
  dovetail --namespace=default \
  --postgres-dsn="postgres://postgres:secret@postgres/postgres"

# Use etcdctl
export ETCDCTL_ENDPOINTS=localhost:3379

etcdctl put /foo bar
etcdctl get /foo
etcdctl watch /foo &
etcdctl put /foo baz  # Watch receives update
```

## Next Steps

- [Getting Started](getting-started.md) - Installation and quick start
- [Concepts](concepts.md) - Key concepts and terminology
- [Architecture Overview](architecture/overview.md) - How Dovetail works
