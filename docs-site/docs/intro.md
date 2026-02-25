---
slug: intro
sidebar_position: 1
title: Introduction
---

# Introduction

## What is Dovetail?

Dovetail is an etcd-compatible key-value store that uses PostgreSQL as its storage backend. It provides the same gRPC API as etcd. This allows existing etcd clients, including Kubernetes and K3s, to work without modification.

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
│└─────────────────────────────────────────────────────────────────────────┘
```

## Problems Dovetail Solves

### etcd Scaling Limitations

etcd is designed for small-scale coordination workloads. It has several limits that Dovetail addresses.

| Limitation | etcd | Dovetail |
|------------|------|----------|
| **Cluster size** | 3-7 nodes (Raft quorum) | Unlimited instances |
| **Storage** | Single machine disk | PostgreSQL (any size) |
| **Write throughput** | Single leader | Any instance can write |
| **Operations** | Embedded database | Leverage PostgreSQL tooling |

### Use Cases

Dovetail works well for:
- **Large-scale Kubernetes**: Clusters with many nodes or objects.
- **Multi-tenant platforms**: Multiple namespaces that share infrastructure.
- **Existing PostgreSQL infrastructure**: Organizations that already run PostgreSQL.
- **Simplified operations**: Teams that know PostgreSQL but not etcd.

## Key Features

### etcd API Compatibility

Dovetail implements the etcd v3 gRPC API. This includes:
- **KV operations**: Put, Get, Delete, Range, and Txn.
- **Watch**: Real-time event subscriptions with filters.
- **Leases**: TTL-based key expiration.
- **Transactions**: Compare-and-swap operations.

### PostgreSQL Backend

All data stays in PostgreSQL. This brings several benefits:
- **ACID transactions**: Full transactional guarantees.
- **Familiar tooling**: Use standard PostgreSQL tools.
- **Replication**: Use PostgreSQL HA solutions.
- **Backup and restore**: Use existing PostgreSQL backup strategies.

### Horizontal Scaling

Add more Dovetail instances to increase capacity. All instances are stateless and equivalent. PostgreSQL handles consistency and durability.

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

### Multi-Tenancy

Run multiple independent clusters in a single PostgreSQL database using namespaces.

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

- gRPC protocol on port 3379 by default.
- HTTP endpoints for health and version info.
- Full TLS and mTLS support.
- etcdctl works out of the box.
- Reports as etcd 3.5.0 for client compatibility.

## When to Use Dovetail vs etcd

### Choose Dovetail When:
- You need more than 3 to 7 cluster nodes.
- You want to use existing PostgreSQL infrastructure.
- You run multiple Kubernetes clusters.
- Your team knows PostgreSQL operations better than etcd.
- You need larger storage capacity.

### Choose etcd When:
- You need strict linearizable consistency.
- Your workload fits within the limits of etcd.
- You run a standard Kubernetes deployment.
- You want a self-contained solution.

## Consistency Differences

| Aspect | etcd | Dovetail |
|--------|------|----------|
| **Consistency** | Linearizable (Raft) | Snapshot isolation |
| **Read guarantee** | Read-your-writes (serializable) | Point-in-time snapshot |
| **Watch ordering** | Strict revision order | Strict revision order |

Most Kubernetes workloads don't observe these differences.

## Quick Example

Start Dovetail with PostgreSQL using Docker.

```bash
# Start PostgreSQL
docker run -d --name postgres \
  -e POSTGRES_PASSWORD=secret \
  postgres:15

# Start Dovetail
docker run -d --name dovetail \
  --link postgres \
  dovetail --namespace=default \
  --postgres-dsn="postgres://postgres:secret@postgres/postgres"

# Use etcdctl
export ETCDCTL_ENDPOINTS=localhost:3379
etcdctl put /foo bar
etcdctl get /foo
```

## Next Steps

- [Getting Started](/getting-started) - Installation and quick start.
- [Key-Value Model](/concepts/key-value-model) - Learn about the data model.
