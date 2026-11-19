---
title: Leases
sidebar_position: 4
---

# Leases

Leases provide TTL-based (Time-To-Live) key expiration. When a lease expires or is revoked, all keys attached to it are automatically deleted. Dovetail implements the [etcd Lease API](https://etcd.io/docs/v3.5/learning/api/#lease-api).

<img src="/img/lease-lifecycle.svg" alt="Lease Lifecycle" style={{maxWidth: '100%', margin: '24px 0'}} />

## Lease Operations

| Operation | Description |
|-----------|-------------|
| **LeaseGrant** | Create a lease with a specified TTL in seconds. Returns a lease ID. The server always picks the ID; an ID set in the request is ignored. |
| **LeaseRevoke** | Immediately revoke a lease and delete all attached keys. |
| **LeaseKeepAlive** | Bidirectional stream that refreshes a lease's TTL before it expires. |
| **LeaseTimeToLive** | Query the remaining TTL and optionally list all attached keys. |
| **LeaseLeases** | List all active leases in the current namespace. |

## Example

```bash
# Grant a 60-second lease
lease=$(etcdctl --endpoints=localhost:3379 lease grant 60 | awk '{print $2}')

# Attach keys to the lease
etcdctl --endpoints=localhost:3379 put /session/client-1 "alive" --lease=$lease
etcdctl --endpoints=localhost:3379 put /session/client-1/meta "data" --lease=$lease

# Keep the lease alive (runs in foreground, sends keep-alives periodically)
etcdctl --endpoints=localhost:3379 lease keep-alive $lease

# Query remaining TTL
etcdctl --endpoints=localhost:3379 lease timetolive --keys $lease

# Revoke the lease (deletes all attached keys immediately)
etcdctl --endpoints=localhost:3379 lease revoke $lease
```

## Use Cases

- **Session management** — Track active client sessions via heartbeats. If a client stops sending keep-alives, its session keys are automatically cleaned up.
- **Service discovery** — Register services with a lease. Unhealthy services that stop renewing are automatically removed from the registry.
- **Distributed locks** — Locks are released if the holder crashes, preventing deadlocks.
- **Ephemeral configuration** — Store temporary state that should not persist beyond a session.

See the [etcd Lease API documentation](https://etcd.io/docs/v3.5/learning/api/#lease-api) for full protocol details.
